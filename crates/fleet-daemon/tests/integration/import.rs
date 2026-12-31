//! Import from Canopy, end to end through a real kernel and real git.
//!
//! The Canopy data root is the synthetic one of `fleet-import`'s fixtures
//! (`current`), copied into a temporary home with its paths and URLs pointed
//! at repositories the test builds locally, so nothing touches the network
//! or a real Canopy install.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::WorktreeId;
use fleet_core::import::{
    ImportItem, ImportItemKind, ImportOptions, ImportOutcome, ImportPlan, ImportReport,
    ImportSourceKind, ImportState, MAX_IMPORT_ITEMS,
};
use fleet_core::mcp_servers::{
    McpAuth, McpServerConfig, McpServerEntry, McpServerName, McpServerSource, McpServerStatus,
    McpServerTransport, SecretSlot,
};
use fleet_core::model::{CreatedVia, CreationKind, ProjectSource, Worktree, WorktreeCreation};
use fleet_core::plugins::{PluginEntry, PluginSource};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_import::DetectEnv;
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::handshake::{ClientInfo, ClientKind};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::RequestBody;
use fleet_protocol::response::ResponseBody;
use tempfile::TempDir;

use crate::common;

const CANOPY: ImportSourceKind = ImportSourceKind::Canopy;

// ---- git and file helpers ------------------------------------------------------

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "protocol.file.allow=always",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} in {}: {}",
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn make_repo(dir: &Path, files: &[(&str, &str)]) {
    std::fs::create_dir_all(dir).unwrap();
    git(dir, &["init", "-q", "-b", "main"]);
    for (rel, text) in files.iter().chain(&[("README", "hello\n")]) {
        let path = dir.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "initial"]);
}

fn copy_tree(from: &Path, to: &Path, replacements: &[(String, String)]) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target, replacements);
        } else if entry.path().extension().is_some_and(|e| e == "json") {
            let mut text = std::fs::read_to_string(entry.path()).unwrap();
            for (from, to) in replacements {
                text = text.replace(from, to);
            }
            std::fs::write(&target, text).unwrap();
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            walk(&path, out);
        } else if entry.file_type().is_ok_and(|t| t.is_file()) {
            out.push(path);
        }
    }
}

fn assert_no_secret(root: &Path, skip_vanished: bool) {
    let mut files = Vec::new();
    walk(root, &mut files);
    assert!(files.len() > 20);
    for file in &files {
        let bytes = match std::fs::read(file) {
            Err(error) if skip_vanished && error.kind() == std::io::ErrorKind::NotFound => continue,
            result => result.unwrap(),
        };
        assert!(
            !bytes
                .windows(b"FAKE-SECRET".len())
                .any(|w| w == b"FAKE-SECRET"),
            "a secret reached {}",
            file.display()
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SnapshotEntry {
    Directory,
    File(Vec<u8>),
    Symlink(PathBuf),
}

fn tree_snapshot(root: &Path) -> BTreeMap<PathBuf, SnapshotEntry> {
    fn visit(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, SnapshotEntry>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path.strip_prefix(root).unwrap().to_owned();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                out.insert(relative, SnapshotEntry::Directory);
                visit(root, &path, out);
            } else if kind.is_symlink() {
                out.insert(
                    relative,
                    SnapshotEntry::Symlink(std::fs::read_link(path).unwrap()),
                );
            } else {
                out.insert(relative, SnapshotEntry::File(std::fs::read(path).unwrap()));
            }
        }
    }

    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

// ---- the environment -------------------------------------------------------------

struct Env {
    _tmp: TempDir,
    root: PathBuf,
    home: PathBuf,
    paths: Paths,
    kernel: Arc<Kernel>,
}

fn config() -> DaemonConfig {
    DaemonConfig {
        fetch_interval: Duration::from_hours(24),
        // Never look at the real `$HOME/.canopy` for worktree labels.
        canopy_roots: Some(Vec::new()),
        ..DaemonConfig::default()
    }
}

impl Env {
    /// A Canopy install (the `current` fixture) whose repositories exist.
    async fn new() -> Self {
        Self::with_config(config()).await
    }

    /// [`Self::new`] with a daemon configured as `daemon_config`.
    async fn with_config(daemon_config: DaemonConfig) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let home = root.join("home");
        let remotes = root.join("remotes");
        let url = |name: &str| format!("file://{}", remotes.join(name).display());

        let replacements = vec![
            ("@HOME@".to_owned(), home.display().to_string()),
            (
                "https://builder:not-a-real-token@example.test/org/svc-b.git".to_owned(),
                url("svc-b-gone.git"),
            ),
            (
                "https://example.test/org/example-market".to_owned(),
                url("example-market"),
            ),
            (
                "https://example.test/org/remote-tool.git".to_owned(),
                url("remote-tool"),
            ),
            (
                "https://example.test/org/second".to_owned(),
                url("second-missing"),
            ),
            (
                "\"name\": \"Search Tool\"".to_owned(),
                "\"name\": \"Search\"".to_owned(),
            ),
        ];
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../fleet-import/tests/fixtures/canopy/current");
        copy_tree(&fixture, &home.join(".canopy"), &replacements);
        // This fixture exercises successful managed imports. Credential
        // arguments are covered by the reader's unavailable-item tests.
        let search_path = home.join(".canopy/mcp-servers/server-search-tool.json");
        let mut search: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&search_path).unwrap()).unwrap();
        search["server"]["configs"][0]["extraArgs"] = serde_json::json!([]);
        std::fs::write(search_path, serde_json::to_vec(&search).unwrap()).unwrap();

        // The user's checkout, with two linked worktrees Canopy created.
        let alpha = home.join("code/alpha");
        make_repo(&alpha, &[]);
        for (name, branch) in [("hare", "hare-1"), ("owl", "owl-3")] {
            let dir = home.join(format!(".canopy/workspaces/alpha/worktrees/{name}"));
            git(
                &alpha,
                &["worktree", "add", "-q", "-b", branch, dir.to_str().unwrap()],
            );
        }
        // A second user checkout, used in a multi-repo workspace.
        let svc_a = home.join("code/svc-a");
        make_repo(&svc_a, &[]);
        let wt = home.join(".canopy/workspaces/gamma/worktrees/wt1/repos/svc-a");
        std::fs::create_dir_all(wt.parent().unwrap()).unwrap();
        git(
            &svc_a,
            &["worktree", "add", "-q", "-b", "wt1-1", wt.to_str().unwrap()],
        );
        // A clone Canopy keeps in its own data directory, with a remote.
        let beta = home.join(".canopy/repos/beta-service");
        make_repo(&beta, &[]);
        std::fs::create_dir_all(&remotes).unwrap();
        git(
            &remotes,
            &[
                "clone",
                "-q",
                "--bare",
                beta.to_str().unwrap(),
                "beta-service",
            ],
        );
        git(
            &beta,
            &[
                "remote",
                "add",
                "origin",
                remotes.join("beta-service").to_str().unwrap(),
            ],
        );

        // The marketplace and the plugin repositories the cache points at.
        make_repo(
            &remotes.join("example-market"),
            &[
                (
                    ".claude-plugin/marketplace.json",
                    r#"{"name":"example-market","plugins":[{"name":"helper","source":"./plugins/helper"}]}"#,
                ),
                (
                    "plugins/helper/.claude-plugin/plugin.json",
                    r#"{"name":"helper","description":"Helps"}"#,
                ),
                (
                    "plugins/helper/skills/assist/SKILL.md",
                    "---\nname: assist\ndescription: Assist\n---\nBody\n",
                ),
            ],
        );
        let tool = remotes.join("remote-tool");
        make_repo(
            &tool,
            &[
                (
                    "plugins/tool/.claude-plugin/plugin.json",
                    r#"{"name":"remote-tool"}"#,
                ),
                ("plugins/tool/skills/run/SKILL.md", "---\nname: run\n---\n"),
            ],
        );
        git(&tool, &["tag", "v1.2.0"]);

        let paths = Paths::new(root.join("fleet"));
        let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())));
        let kernel = fleet_daemon::test_support::open(
            paths.clone(),
            daemon_config,
            drivers,
            Supervisor::default(),
        )
        .await
        .unwrap();
        Self {
            _tmp: tmp,
            root,
            home,
            paths,
            kernel,
        }
    }

    fn canopy(&self) -> PathBuf {
        self.home.join(".canopy")
    }

    /// Restarts the daemon with Canopy's data directory named as the place to
    /// find worktree labels (what `$HOME/.canopy` is for a real user).
    async fn lookup_canopy(&mut self) {
        self.kernel.shutdown().await;
        let config = DaemonConfig {
            canopy_roots: Some(vec![self.canopy()]),
            ..config()
        };
        let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())));
        self.kernel = fleet_daemon::test_support::open(
            self.paths.clone(),
            config,
            drivers,
            Supervisor::default(),
        )
        .await
        .unwrap();
    }

    async fn scan(&self) -> ImportPlan {
        self.kernel
            .imports
            .scan(CANOPY, &self.canopy())
            .await
            .unwrap()
    }

    async fn apply(&self, ids: &[&str], options: ImportOptions) -> ImportReport {
        self.apply_with_ctx(&RequestCtx::internal(), ids, options)
            .await
    }

    async fn apply_with_ctx(
        &self,
        ctx: &RequestCtx,
        ids: &[&str],
        options: ImportOptions,
    ) -> ImportReport {
        self.kernel
            .imports
            .apply(
                ctx,
                CANOPY,
                &self.canopy(),
                ids.iter().map(|id| (*id).into()).collect(),
                options,
            )
            .await
            .unwrap()
    }

    async fn plugins(&self) -> BTreeMap<String, PluginEntry> {
        self.kernel
            .deps
            .plugins
            .list()
            .await
            .unwrap()
            .into_iter()
            // Import assertions concern the user-managed catalog.
            .filter(|p| !p.builtin)
            .map(|p| (p.name.to_string(), p))
            .collect()
    }

    async fn mcp_servers(&self) -> BTreeMap<String, McpServerEntry> {
        self.kernel
            .deps
            .mcp_servers
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|entry| (entry.config.name.to_string(), entry))
            .collect()
    }

    async fn projects(&self) -> Vec<fleet_core::model::Project> {
        self.kernel
            .projects
            .list(PageRequest::default())
            .await
            .unwrap()
            .items
    }
}

async fn next_worktree_upsert(sub: &mut Subscription, id: WorktreeId) -> Worktree {
    tokio::time::timeout(common::EVENT_WAIT, async {
        loop {
            match sub.next().await {
                Some(Delivery::Event(event)) => {
                    if let EventBody::WorktreeUpserted(row) = &*event.body
                        && row.id == id
                    {
                        return row.clone();
                    }
                }
                Some(Delivery::Deltas { .. }) => {}
                Some(Delivery::Lagged) => panic!("worktree event subscription lagged"),
                None => panic!("worktree event bus closed"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for worktree upsert"))
}

async fn persisted_worktree(kernel: &Kernel, id: WorktreeId) -> Worktree {
    kernel
        .deps
        .store
        .read(move |conn| fleet_store::worktrees::get(conn, id))
        .await
        .unwrap()
        .unwrap()
}

fn item<'a>(plan: &'a ImportPlan, id: &str) -> &'a ImportItem {
    plan.item(&id.into()).unwrap_or_else(|| {
        panic!(
            "no item {id} in {:?}",
            plan.items.iter().map(|i| i.id.as_str()).collect::<Vec<_>>()
        )
    })
}

fn outcomes(report: &ImportReport) -> BTreeMap<String, ImportOutcome> {
    report
        .results
        .iter()
        .map(|r| (r.id.to_string(), r.outcome))
        .collect()
}

fn selected_ids(plan: &ImportPlan) -> Vec<String> {
    plan.items
        .iter()
        .filter(|i| i.selected)
        .map(|i| i.id.to_string())
        .collect()
}

fn all(ids: &[String]) -> Vec<&str> {
    ids.iter().map(String::as_str).collect()
}

// ---- detection and the plan --------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn detection_reports_the_install_with_counts() {
    let env = Env::new().await;
    let installs = env
        .kernel
        .imports
        .detect_with(
            Some(CANOPY),
            DetectEnv {
                home: Some(env.home.clone()),
                ..DetectEnv::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(installs.len(), 1);
    assert_eq!(installs[0].label, "Canopy");
    assert_eq!(installs[0].root, env.canopy());
    assert_eq!(installs[0].counts.mcp_servers, 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fresh_plan_marks_what_is_new_and_what_cannot_be_imported() {
    let env = Env::new().await;
    let plan = env.scan().await;

    let alpha = item(&plan, "project:alpha");
    assert_eq!(alpha.state, ImportState::New);
    assert_eq!(alpha.worktrees, 0, "Canopy's own worktrees are not offered");
    assert!(alpha.notes.iter().any(|n| n.text.contains("without them")));
    assert_eq!(
        alpha.fact("Imported as"),
        Some(format!("Mirror of {}", env.home.join("code/alpha").display()).as_str())
    );

    // A clone Canopy keeps privately becomes a remote project, built from
    // that clone (nothing is downloaded).
    let beta = item(&plan, "project:beta");
    let remote = env.root.join("remotes/beta-service");
    assert_eq!(
        beta.fact("Imported as"),
        Some(
            format!(
                "Seeded from Canopy's clone (no download); remote {}",
                remote.display()
            )
            .as_str()
        )
    );
    assert!(
        beta.notes
            .iter()
            .any(|n| n.text.contains("nothing is downloaded")),
        "{:?}",
        beta.notes
    );

    assert_eq!(
        item(&plan, "project:vanished").state,
        ImportState::Unavailable
    );
    assert_eq!(
        item(&plan, "plugin:codex-local/codex-only").state,
        ImportState::Unavailable
    );
    assert!(!item(&plan, "marketplace:example-market").selected);
    assert!(item(&plan, "mcp:search-tool/default").selected);
    assert!(!item(&plan, "mcp:headers-demo/off").selected);
    assert!(
        plan.items
            .iter()
            .filter(|i| i.state.is_importable())
            .count()
            > 10
    );
    assert!(
        plan.notes
            .iter()
            .any(|n| n.text.contains("temporary multi-repo"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn what_fleet_already_has_is_flagged() {
    let env = Env::new().await;
    // The same checkout, added by hand before the import.
    let project = env
        .kernel
        .projects
        .add(
            &RequestCtx::internal(),
            None,
            ProjectSource::Local {
                path: env.home.join("code/alpha"),
            },
            None,
        )
        .await
        .unwrap();
    // A plugin of the same name as a skill wrapper, from elsewhere.
    env.kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: foreign_plugin(&env.root, "canopy-custom-skills"),
            root: None,
        })
        .await
        .unwrap();

    let plan = env.scan().await;
    let alpha = item(&plan, "project:alpha");
    assert_eq!(alpha.state, ImportState::AlreadyImported);
    assert_eq!(alpha.fleet_ref.as_deref(), Some(project.slug.as_str()));
    assert!(!alpha.selected, "nothing to do for it");

    let notes = item(&plan, "skill:custom:app/notes-helper");
    assert_eq!(notes.state, ImportState::Conflict);
    assert!(
        notes
            .reason
            .as_deref()
            .unwrap()
            .contains("was not made by an import")
    );
    // Skills of another source are unaffected.
    assert_eq!(
        item(&plan, "skill:github:example:skills-repo/lint-rules").state,
        ImportState::New
    );
}

fn foreign_plugin(root: &Path, name: &str) -> PathBuf {
    let dir = root.join("foreign").join(name);
    std::fs::create_dir_all(dir.join(".claude-plugin")).unwrap();
    std::fs::write(
        dir.join(".claude-plugin/plugin.json"),
        format!(r#"{{"name":"{name}","description":"made by hand"}}"#),
    )
    .unwrap();
    dir
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_server_name_conflict_is_skipped_without_replacement() {
    let env = Env::new().await;
    let name = McpServerName::new("search").unwrap();
    let user = env
        .kernel
        .deps
        .mcp_servers
        .put(
            McpServerConfig {
                name,
                description: Some("owned by user".into()),
                transport: McpServerTransport::Stdio {
                    command: "node-user".into(),
                    args: Vec::new(),
                    env: Vec::new(),
                },
                auth: McpAuth::None,
                source: McpServerSource::User,
            },
            None,
        )
        .await
        .unwrap();

    let plan = env.scan().await;
    assert_eq!(
        item(&plan, "mcp:search-tool/default").state,
        ImportState::Conflict
    );
    let report = env
        .apply(&["mcp:search-tool/default"], ImportOptions::default())
        .await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
    assert!(
        report.results[0]
            .message
            .as_deref()
            .unwrap()
            .contains("not replaced")
    );
    let after = env
        .kernel
        .deps
        .mcp_servers
        .get(&user.config.name)
        .await
        .unwrap();
    assert_eq!(after.config, user.config);
    assert!(matches!(after.config.source, McpServerSource::User));
}

// ---- apply -----------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn importing_the_selection_is_partial_idempotent_and_leaks_no_secret() {
    let env = Env::new().await;
    let canopy_before = tree_snapshot(&env.canopy());
    let plan = env.scan().await;
    assert!(!format!("{plan:?}").contains("FAKE-SECRET"));
    let ids = selected_ids(&plan);
    assert!(
        ids.contains(&"project:gamma/svc-b".to_owned()),
        "a project whose clone will fail"
    );

    let report = env.apply(&all(&ids), ImportOptions::default()).await;
    let got = outcomes(&report);
    for imported in [
        "project:alpha",
        "project:beta",
        "project:gamma/svc-a",
        "plugin:example-market/helper",
        "plugin:example-market/remote-tool",
        "skill:custom:app/notes-helper",
        "skill:custom:app/quick-fix",
        "skill:github:example:skills-repo/lint-rules",
        "mcp:search-tool/default",
        "mcp:remote-oauth/default",
        "mcp:headers-demo/work",
    ] {
        assert_eq!(
            got[imported],
            ImportOutcome::Imported,
            "{imported}: {:?}",
            report.results.iter().find(|r| r.id.as_str() == imported)
        );
    }
    // The one that cannot be cloned fails alone, with a reason.
    assert_eq!(got["project:gamma/svc-b"], ImportOutcome::Failed);
    let failed = report
        .results
        .iter()
        .find(|r| r.id.as_str() == "project:gamma/svc-b")
        .unwrap();
    assert!(
        failed
            .message
            .as_deref()
            .unwrap()
            .contains("could not clone"),
        "{failed:?}"
    );
    assert!(report.has_failures());

    // Projects: the user's checkout is mirrored, Canopy's private clone is cloned from its remote.
    let projects = env.projects().await;
    assert_eq!(projects.len(), 3);
    let by_name: BTreeMap<_, _> = projects.iter().map(|p| (p.name.to_string(), p)).collect();
    let alpha = by_name["Alpha App"];
    assert_eq!(
        alpha.source,
        ProjectSource::Local {
            path: env.home.join("code/alpha")
        }
    );
    assert_eq!(
        alpha.local_repo.as_deref(),
        Some(env.home.join("code/alpha").as_path())
    );
    let beta = by_name["Beta Service"];
    assert_eq!(
        beta.source,
        ProjectSource::Remote {
            url: env.root.join("remotes/beta-service").display().to_string()
        }
    );
    // Seeded from Canopy's clone, which is not kept: it is Canopy's.
    assert_eq!(beta.local_repo, None);
    assert_eq!(
        by_name["Service A"].source,
        ProjectSource::Local {
            path: env.home.join("code/svc-a")
        }
    );

    // Plugins: catalog entries with the right content.
    let plugins = env.plugins().await;
    assert_eq!(
        plugins.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "canopy-custom-skills",
            "canopy-skills-example-skills-repo",
            "helper",
            "remote-tool"
        ]
    );
    let skills: BTreeSet<_> = plugins["canopy-custom-skills"]
        .inventory
        .skills
        .iter()
        .map(|s| s.name.as_str())
        .collect();
    assert_eq!(skills, BTreeSet::from(["notes-helper", "renamed-in-file"]));
    // A selected plugin pinned to a tag is cloned at that tag.
    assert!(
        matches!(&plugins["remote-tool"].source, PluginSource::Git { rev: Some(r), subdir: Some(s), .. } if r == "v1.2.0" && s == "plugins/tool")
    );

    // Skip a file if the running daemon removes it after the listing.
    // Any other read error fails the test.
    assert_no_secret(&env.paths.home, true);

    let servers = env.mcp_servers().await;
    assert_eq!(servers.len(), 3);
    let search = &servers["search"];
    assert!(matches!(
        &search.config.source,
        McpServerSource::Import { tool, item }
            if tool == "canopy" && item == "mcp:search-tool/default"
    ));
    assert!(matches!(search.status, McpServerStatus::NeedsValue { .. }));
    let McpServerTransport::Stdio { env: slots, .. } = &search.config.transport else {
        panic!("search is a stdio server")
    };
    assert!(
        slots
            .iter()
            .any(|(key, slot)| key == "API_KEY" && slot == &SecretSlot::Unset)
    );
    let oauth = servers
        .values()
        .find(|entry| {
            matches!(
                &entry.config.source,
                McpServerSource::Import { item, .. } if item == "mcp:remote-oauth/default"
            )
        })
        .unwrap();
    assert!(matches!(oauth.config.auth, McpAuth::OAuth { .. }));
    assert_eq!(oauth.status, McpServerStatus::NeedsSignIn);
    assert_eq!(tree_snapshot(&env.canopy()), canopy_before);

    // Applying the same selection again changes nothing, and retries the failure.
    let again = env.apply(&all(&ids), ImportOptions::default()).await;
    let got = outcomes(&again);
    assert_eq!(got["project:alpha"], ImportOutcome::AlreadyImported);
    assert_eq!(
        got["skill:custom:app/quick-fix"],
        ImportOutcome::AlreadyImported
    );
    assert_eq!(
        got["mcp:search-tool/default"],
        ImportOutcome::AlreadyImported
    );
    assert_eq!(
        got["plugin:example-market/helper"],
        ImportOutcome::AlreadyImported
    );
    assert_eq!(got["project:gamma/svc-b"], ImportOutcome::Failed);
    assert_eq!(env.projects().await.len(), 3);
    assert_eq!(env.plugins().await.len(), 4);

    // And the plan now says so.
    let plan = env.scan().await;
    assert_eq!(
        item(&plan, "project:beta").state,
        ImportState::AlreadyImported
    );
    assert_eq!(
        item(&plan, "mcp:search-tool/default").fleet_ref.as_deref(),
        Some("search")
    );
    assert_eq!(item(&plan, "project:gamma/svc-b").state, ImportState::New);

    env.kernel.shutdown().await;
    assert_no_secret(&env.paths.home, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn skills_selected_later_join_their_plugin_without_losing_the_first() {
    let env = Env::new().await;
    let first = env
        .apply(&["skill:custom:app/notes-helper"], ImportOptions::default())
        .await;
    assert_eq!(first.results[0].outcome, ImportOutcome::Imported);
    let second = env
        .apply(&["skill:custom:app/quick-fix"], ImportOptions::default())
        .await;
    assert_eq!(second.results[0].outcome, ImportOutcome::Imported);
    let plugins = env.plugins().await;
    let skills: BTreeSet<_> = plugins["canopy-custom-skills"]
        .inventory
        .skills
        .iter()
        .map(|s| s.name.as_str())
        .collect();
    assert_eq!(skills, BTreeSet::from(["notes-helper", "renamed-in-file"]));
    // The first skill's content is the source's, byte for byte.
    let staged = env
        .paths
        .home
        .join("imports/canopy/canopy-custom-skills/plugin/skills/notes-helper");
    let source = env.canopy().join("skills/custom%3Aapp/notes-helper");
    for rel in ["SKILL.md", "references/guide.md"] {
        assert_eq!(
            std::fs::read(staged.join(rel)).unwrap(),
            std::fs::read(source.join(rel)).unwrap(),
            "{rel}"
        );
    }
    // The source was not touched.
    assert!(!source.join(".fleet-import.json").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn first_wrapper_import_can_retry_after_catalog_conflict() {
    let env = Env::new().await;
    let plugins = &env.kernel.deps.plugins;
    let other = "Canopy-custom-skills";
    plugins
        .add(PluginSource::Path {
            path: foreign_plugin(&env.root, other),
            root: None,
        })
        .await
        .unwrap();
    let before = env.plugins().await;
    let ids = ["skill:custom:app/notes-helper"];
    let first = env.apply(&ids, ImportOptions::default()).await;
    let result = &first.results[0];
    assert_eq!(result.outcome, ImportOutcome::Failed);
    assert!(result.message.as_deref().unwrap().contains("letter case"));
    assert_eq!(env.plugins().await, before);
    let wrapper = env.paths.home.join("imports/canopy/canopy-custom-skills");
    assert_eq!(
        std::fs::symlink_metadata(&wrapper).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );

    plugins.remove(other).await.unwrap();
    let retry = env.apply(&ids, ImportOptions::default()).await;
    assert_eq!(retry.results[0].outcome, ImportOutcome::Imported);
    assert!(wrapper.join("import.json").is_file());
    assert!(env.plugins().await.contains_key("canopy-custom-skills"));
}

#[tokio::test(flavor = "multi_thread")]
async fn wrapper_removal_restores_on_failure_and_allows_reimport() {
    let env = Env::new().await;
    let plugins = &env.kernel.deps.plugins;
    let name = "canopy-custom-skills";
    let ids = ["skill:custom:app/notes-helper"];
    let first = env.apply(&ids, ImportOptions::default()).await;
    assert_eq!(first.results[0].outcome, ImportOutcome::Imported);
    let staging = env.paths.home.join("imports/canopy");
    let wrapper = staging.join(name);
    std::fs::write(wrapper.join("sentinel"), "keep").unwrap();
    let before = tree_snapshot(&wrapper);
    let catalog = env.plugins().await;
    let db = rusqlite::Connection::open(&env.paths.db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse BEFORE DELETE ON plugins BEGIN SELECT RAISE(ABORT, 'stop'); END;",
    )
    .unwrap();
    assert!(plugins.remove(name).await.is_err());
    assert_eq!(env.plugins().await, catalog);
    assert_eq!(tree_snapshot(&wrapper), before);
    db.execute_batch("DROP TRIGGER refuse").unwrap();

    plugins.remove(name).await.unwrap();
    let retry = env.apply(&ids, ImportOptions::default()).await;
    assert_eq!(retry.results[0].outcome, ImportOutcome::Imported);
    assert!(!wrapper.join("sentinel").exists());
    let retired = std::fs::read_dir(staging)
        .unwrap()
        .map(Result::unwrap)
        .find(|entry| entry.file_name().to_string_lossy().starts_with(".retired-"))
        .unwrap();
    assert_eq!(tree_snapshot(&retired.path()), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn wrapper_removal_refuses_a_different_catalog_source() {
    let env = Env::new().await;
    let plugins = &env.kernel.deps.plugins;
    let name = "canopy-custom-skills";
    let staging = env.paths.home.join("imports/canopy");
    std::fs::create_dir_all(staging.join(name)).unwrap();
    plugins
        .add(PluginSource::Path {
            path: foreign_plugin(&env.root, name),
            root: None,
        })
        .await
        .unwrap();
    let before = (env.plugins().await, tree_snapshot(&staging));
    assert!(plugins.remove(name).await.is_err());
    assert_eq!((env.plugins().await, tree_snapshot(&staging)), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn wrapper_refuses_uncatalogued_directory() {
    let env = Env::new().await;
    let staging = env.paths.home.join("imports/canopy");
    let wrapper = staging.join("canopy-custom-skills");
    std::fs::create_dir_all(&wrapper).unwrap();
    let ids = ["skill:custom:app/quick-fix"];
    for ledgered in [false, true] {
        if ledgered {
            std::fs::create_dir_all(wrapper.join(".tmp-keep")).unwrap();
            std::fs::write(wrapper.join("sentinel"), "keep").unwrap();
            std::fs::write(
                wrapper.join("import.json"),
                r#"{"version":1,"source":"canopy","items":[]}"#,
            )
            .unwrap();
        }
        let catalog = env.plugins().await;
        let snapshot = || (tree_snapshot(&staging), tree_snapshot(&env.canopy()));
        let before = snapshot();
        let plan = env.scan().await;
        let skill = item(&plan, ids[0]);
        assert_eq!(skill.state, ImportState::Conflict);
        let reason = skill.reason.as_deref().unwrap();
        assert!(reason.contains("canopy-custom-skills") && reason.contains("rescan"));
        for dry_run in [true, false] {
            let options = ImportOptions {
                dry_run,
                ..ImportOptions::default()
            };
            let report = env.apply(&ids, options).await;
            assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
            assert_eq!(report.results[0].message, skill.reason);
        }
        assert_eq!(env.plugins().await, catalog);
        assert_eq!(snapshot(), before);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wrapper_refuses_linked_skills() {
    let env = Env::new().await;
    let first = env
        .apply(&["skill:custom:app/notes-helper"], ImportOptions::default())
        .await;
    assert_eq!(first.results[0].outcome, ImportOutcome::Imported);
    let staging = env.paths.home.join("imports/canopy");
    let tree = staging.join("canopy-custom-skills/plugin");
    let outside = env.root.join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("sentinel"), "keep").unwrap();
    let link = tree.join("skills/notes-helper/linked");
    std::os::unix::fs::symlink(&outside, link).unwrap();
    assert_wrapper_refusal(&env, &staging, &outside).await;
    std::fs::rename(tree.join("skills"), env.root.join("previous")).unwrap();
    std::os::unix::fs::symlink(&outside, tree.join("skills")).unwrap();
    assert_wrapper_refusal(&env, &staging, &outside).await;
}

async fn assert_wrapper_refusal(env: &Env, staging: &Path, outside: &Path) {
    let catalog = env.plugins().await;
    let before = tree_snapshot(staging);
    let external = tree_snapshot(outside);
    let report = env
        .apply(&["skill:custom:app/quick-fix"], ImportOptions::default())
        .await;
    assert_eq!(tree_snapshot(outside), external);
    assert_eq!(tree_snapshot(staging), before);
    assert_eq!(env.plugins().await, catalog);
    assert_eq!(report.results[0].outcome, ImportOutcome::Failed);
}

#[tokio::test(flavor = "multi_thread")]
async fn foreign_plugin_name_does_not_conflict_with_managed_mcp_server_name() {
    let env = Env::new().await;
    for name in ["canopy-custom-skills", "search"] {
        env.kernel
            .deps
            .plugins
            .add(PluginSource::Path {
                path: foreign_plugin(&env.root, name),
                root: None,
            })
            .await
            .unwrap();
    }
    let report = env
        .apply(
            &["skill:custom:app/notes-helper", "mcp:search-tool/default"],
            ImportOptions::default(),
        )
        .await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
    assert!(
        report.results[0]
            .message
            .as_deref()
            .unwrap()
            .contains("was not made by an import")
    );
    assert_eq!(report.results[1].outcome, ImportOutcome::Imported);
    assert_eq!(report.results[1].fleet_ref.as_deref(), Some("search"));
    // The foreign skill plugin and same-named plugin are untouched.
    let plugins = env.plugins().await;
    assert_eq!(
        plugins["search"].description.as_deref(),
        Some("made by hand")
    );
    assert_eq!(
        env.mcp_servers().await["search"].config.name.as_str(),
        "search"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn worktrees_inside_canopys_data_directory_are_never_attached() {
    // Canopy made two worktrees of alpha under its own data directory. A
    // session there would write into Canopy's data, so asking to attach them
    // does nothing, the project is imported, and the plan says why.
    let env = Env::new().await;
    let options = ImportOptions {
        attach_worktrees: true,
        ..ImportOptions::default()
    };
    let report = env.apply(&["project:alpha"], options).await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    assert!(report.results[0].worktrees.is_none());
    let listed = env
        .kernel
        .worktrees
        .list(None, PageRequest::default())
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 0);
    // Asking again, now that the project exists, changes nothing.
    let again = env.apply(&["project:alpha"], options).await;
    assert_eq!(again.results[0].outcome, ImportOutcome::AlreadyImported);
    assert!(again.results[0].worktrees.is_none());
}

/// A worktree of the user's checkout that Canopy made **outside** its own data
/// directory (here, linked into it) is offered by the import, and takes the
/// name Canopy's user gave it. Canopy's files are only read, a worktree inside
/// Canopy's directory is still left alone, and a name the user later sets in
/// fleet is never replaced by a repeat import.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_imported_worktree_outside_canopys_directory_keeps_its_name() {
    let env = Env::new().await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    ctx.client = ClientInfo {
        kind: ClientKind::McpHttp,
        name: "import-integration".into(),
        version: "9.8.7".into(),
    };
    let expected_creation = WorktreeCreation {
        via: CreatedVia::Mcp,
        kind: CreationKind::Import,
        client: Some("import-integration 9.8.7".into()),
        session: None,
        worktree: None,
        agent: false,
        reused_from: None,
        reused_branch: None,
    };
    let alpha = env.home.join("code/alpha");
    let link = env.canopy().join("workspaces/alpha/worktrees/hare");
    // `hare` lives elsewhere; Canopy's directory only links to it.
    git(
        &alpha,
        &["worktree", "remove", "--force", link.to_str().unwrap()],
    );
    let outside = env.home.join("elsewhere/hare");
    std::fs::create_dir_all(outside.parent().unwrap()).unwrap();
    git(
        &alpha,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "hare-outside",
            outside.to_str().unwrap(),
        ],
    );
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    let rows = env.canopy().join("workspaces/alpha/worktrees.json");
    let canopy_before = std::fs::read(&rows).unwrap();

    let options = ImportOptions {
        attach_worktrees: true,
        ..ImportOptions::default()
    };
    let mut events = env
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let report = env.apply_with_ctx(&ctx, &["project:alpha"], options).await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    let stats = report.results[0].worktrees.as_ref().expect("attached");
    assert_eq!((stats.found, stats.attached, stats.failed), (1, 1, 0));

    let listed = env
        .kernel
        .worktrees
        .list(None, PageRequest::default())
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 1, "owl is Canopy's own, not attached");
    let hare = &listed.items[0].worktree;
    assert_eq!(hare.path, outside.canonicalize().unwrap());
    assert_eq!(
        hare.label.as_ref().map(fleet_core::WorktreeLabel::as_str),
        Some("Redesign onboarding")
    );
    let hare_id = hare.id;
    let hare_event = next_worktree_upsert(&mut events, hare_id).await;
    let hare_persisted = persisted_worktree(&env.kernel, hare_id).await;
    assert_eq!(hare_event.created_by.as_ref(), Some(&expected_creation));
    assert_eq!(hare_persisted, hare_event);
    assert_eq!(std::fs::read(&rows).unwrap(), canopy_before, "read-only");

    // The existing-project path can attach a new external checkout too.
    env.kernel
        .worktrees
        .update(hare_id, fleet_core::Change::Set("Mine".into()))
        .await
        .unwrap();

    let fox_link = env.canopy().join("workspaces/alpha/worktrees/fox");
    let fox_outside = env.home.join("elsewhere/fox");
    git(
        &alpha,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "fox-outside",
            fox_outside.to_str().unwrap(),
        ],
    );
    std::os::unix::fs::symlink(&fox_outside, &fox_link).unwrap();
    let mut fixture: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&rows).unwrap()).unwrap();
    let fox = fixture["worktrees"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["id"] == "fox")
        .expect("fox fixture row");
    fox["setupPhase"] = serde_json::Value::String("git-ready".into());
    fox["creation"]["state"] = serde_json::Value::String("complete".into());
    std::fs::write(&rows, serde_json::to_vec_pretty(&fixture).unwrap()).unwrap();
    let canopy_before_existing = std::fs::read(&rows).unwrap();
    let refreshed = env.scan().await;
    assert_eq!(item(&refreshed, "project:alpha").worktrees, 2);

    let mut existing_ctx = RequestCtx::internal();

    existing_ctx.caller = fleet_daemon::ctx::Caller::Person;
    existing_ctx.client = ClientInfo {
        kind: ClientKind::Cli,
        name: "existing-import".into(),
        version: "2.0".into(),
    };
    let expected_fox_creation = WorktreeCreation {
        via: CreatedVia::Cli,
        kind: CreationKind::Import,
        client: Some("existing-import 2.0".into()),
        session: None,
        worktree: None,
        agent: false,
        reused_from: None,
        reused_branch: None,
    };
    let existing = env
        .apply_with_ctx(&existing_ctx, &["project:alpha"], options)
        .await;
    assert_eq!(existing.results[0].outcome, ImportOutcome::AlreadyImported);
    let stats = existing.results[0]
        .worktrees
        .as_ref()
        .expect("looked at existing project worktrees");
    assert_eq!((stats.attached, stats.already), (1, 1));
    assert_eq!(
        std::fs::read(&rows).unwrap(),
        canopy_before_existing,
        "read-only"
    );

    let listed = env
        .kernel
        .worktrees
        .list(None, PageRequest::default())
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 2);
    let fox_id = listed
        .items
        .iter()
        .find(|item| item.worktree.path == fox_outside.canonicalize().unwrap())
        .expect("fox attached through existing-project import")
        .worktree
        .id;
    let fox_event = next_worktree_upsert(&mut events, fox_id).await;
    let fox_persisted = persisted_worktree(&env.kernel, fox_id).await;
    assert_eq!(fox_event.created_by.as_ref(), Some(&expected_fox_creation));
    assert_eq!(fox_persisted, fox_event);

    // Re-import leaves the first attribution and the user's fleet label intact.
    let mut repeat_ctx = RequestCtx::internal();
    repeat_ctx.caller = fleet_daemon::ctx::Caller::Person;
    repeat_ctx.client = ClientInfo {
        kind: ClientKind::Gui,
        name: "repeat-import".into(),
        version: "1.0".into(),
    };
    let again = env
        .apply_with_ctx(&repeat_ctx, &["project:alpha"], options)
        .await;
    assert_eq!(again.results[0].outcome, ImportOutcome::AlreadyImported);
    let stats = again.results[0].worktrees.as_ref().expect("looked again");
    assert_eq!((stats.attached, stats.already), (0, 2));
    let kept = persisted_worktree(&env.kernel, hare_id).await;
    assert_eq!(
        kept.label.as_ref().map(fleet_core::WorktreeLabel::as_str),
        Some("Mine")
    );
    assert_eq!(kept.created_by.as_ref(), Some(&expected_creation));
    assert_eq!(kept.created_by, hare_event.created_by);
    let fox_kept = persisted_worktree(&env.kernel, fox_id).await;
    assert_eq!(fox_kept.created_by.as_ref(), Some(&expected_fox_creation));
    assert_eq!(fox_kept.created_by, fox_event.created_by);
}

/// The case that matters most day to day: Canopy created its worktrees from the
/// user's own checkout, so they show up in that checkout's `git worktree list`
/// and in a scan. Attaching one of them (not the import) takes its name from
/// Canopy, because Canopy knows the path.
#[tokio::test(flavor = "multi_thread")]
async fn attaching_what_canopy_made_from_the_users_checkout_takes_canopys_names() {
    let mut env = Env::new().await;
    env.lookup_canopy().await;
    let report = env
        .apply(&["project:alpha"], ImportOptions::default())
        .await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    let project = env.projects().await.pop().expect("alpha");
    let candidates = env.kernel.worktrees.discover(project.id).await.unwrap();
    let paths: Vec<PathBuf> = candidates
        .iter()
        .filter(|c| !c.is_main_checkout)
        .map(|c| c.path.clone())
        .collect();
    assert_eq!(paths.len(), 2, "hare and owl: {candidates:?}");

    let ctx = RequestCtx::internal();
    let results = env
        .kernel
        .worktrees
        .attach_many(&ctx, project.id, paths)
        .await
        .unwrap();
    let named: BTreeMap<String, Option<String>> = results
        .iter()
        .map(|r| {
            let w = &r.outcome.entry().expect("attached").worktree;
            (
                w.path.file_name().unwrap().to_string_lossy().into_owned(),
                w.label.as_ref().map(ToString::to_string),
            )
        })
        .collect();
    assert_eq!(
        named,
        BTreeMap::from([
            ("hare".to_owned(), Some("Redesign onboarding".to_owned())),
            // Control and bidirectional characters fitted away.
            ("owl".to_owned(), Some("Ship it now".to_owned())),
        ])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remote_imported_project_does_not_take_canopys_worktrees_either() {
    let env = Env::new().await;
    let beta = env.home.join(".canopy/repos/beta-service");
    let wt = env.canopy().join("workspaces/beta/worktrees/stoat");
    git(
        &beta,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "stoat-1",
            wt.to_str().unwrap(),
        ],
    );
    std::fs::write(
        env.canopy().join("workspaces/beta/worktrees.json"),
        r#"{"version":1,"worktrees":[{"id":"stoat","branchName":"stoat-1","setupPhase":"git-ready"}]}"#,
    )
    .unwrap();
    let options = ImportOptions {
        attach_worktrees: true,
        ..ImportOptions::default()
    };
    let before = git(&beta, &["worktree", "list", "--porcelain"]);
    let report = env.apply(&["project:beta"], options).await;
    assert_eq!(
        report.results[0].outcome,
        ImportOutcome::Imported,
        "{:?}",
        report.results[0]
    );
    assert!(report.results[0].worktrees.is_none());
    assert_eq!(
        git(&beta, &["worktree", "list", "--porcelain"]),
        before,
        "Canopy's clone is only read"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_managed_clone_is_added_as_a_remote_project_seeded_from_the_clone() {
    let env = Env::new().await;
    let clone = env.home.join(".canopy/repos/beta-service");
    let remote = env.root.join("remotes/beta-service");
    let before = git(&clone, &["for-each-ref"]);
    // The remote stops answering: only Canopy's clone can make the mirror, so
    // nothing is downloaded.
    std::fs::remove_dir_all(&remote).unwrap();

    let report = env.apply(&["project:beta"], ImportOptions::default()).await;
    let result = &report.results[0];
    assert_eq!(result.outcome, ImportOutcome::Imported, "{result:?}");
    assert!(
        result
            .notes
            .iter()
            .all(|n| !n.text.contains("could not be used")),
        "{:?}",
        result.notes
    );

    let projects = env.projects().await;
    assert_eq!(projects.len(), 1);
    let beta = &projects[0];
    assert!(beta.is_ready());
    assert_eq!(
        beta.source,
        ProjectSource::Remote {
            url: remote.display().to_string()
        }
    );
    // The clone is Canopy's: it built the mirror and is not kept, so nothing
    // in fleet can list, attach or run anything in it.
    assert_eq!(beta.local_repo, None);
    assert_eq!(beta.default_branch, "main");
    // The mirror belongs to the remote, not to Canopy's folder.
    assert_eq!(
        git(&beta.mirror_path, &["config", "--get", "remote.origin.url"]),
        remote.display().to_string()
    );
    git(
        &beta.mirror_path,
        &["rev-parse", "--verify", "refs/remotes/origin/main"],
    );
    // Canopy's clone was only read.
    assert_eq!(git(&clone, &["for-each-ref"]), before);

    // Importing again changes nothing.
    let again = env.apply(&["project:beta"], ImportOptions::default()).await;
    assert_eq!(again.results[0].outcome, ImportOutcome::AlreadyImported);
    assert_eq!(env.projects().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_import_stores_no_key_of_the_clones_address() {
    let env = Env::new().await;
    let clone = env.home.join(".canopy/repos/beta-service");
    let import = async |url: &str| {
        git(&clone, &["remote", "set-url", "origin", url]);
        let report = env.apply(&["project:beta"], ImportOptions::default()).await;
        report.results[0].clone()
    };
    let refused = import("http://127.0.0.1:1/r.git?made-up-key").await;
    assert_eq!(refused.outcome, ImportOutcome::Failed, "{refused:?}");
    let text = refused.message.unwrap();
    assert!(text.contains("give the plain address"), "{text}");
    assert!(!text.contains("made-up-key"), "{text}");
    assert_eq!(env.projects().await.len(), 0);

    // A user part is left out, and the import goes on.
    let made = import("http://u:made-up-key@127.0.0.1:1/r.git").await;
    assert_eq!(made.outcome, ImportOutcome::Imported, "{made:?}");
    let project = &env.projects().await[0];
    let url = "http://127.0.0.1:1/r.git";
    assert_eq!(project.source, ProjectSource::Remote { url: url.into() });
    let origin = ["config", "--get", "remote.origin.url"];
    assert_eq!(git(&project.mirror_path, &origin), url);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_managed_clone_that_cannot_seed_is_cloned_from_its_remote_and_says_so() {
    let env = Env::new().await;
    let plan = env.scan().await;
    assert!(
        item(&plan, "project:beta")
            .fact("Imported as")
            .is_some_and(|how| how.starts_with("Seeded from Canopy's clone")),
    );
    // A clone that borrows its objects from another repository cannot stand
    // in for the remote: the mirror would depend on a folder fleet does not
    // own.
    let clone = env.home.join(".canopy/repos/beta-service");
    let borrowed = env.root.join("remotes/beta-service/objects");
    std::fs::write(
        clone.join(".git/objects/info/alternates"),
        format!("{}\n", borrowed.display()),
    )
    .unwrap();

    let report = env.apply(&["project:beta"], ImportOptions::default()).await;
    let result = &report.results[0];
    assert_eq!(result.outcome, ImportOutcome::Imported, "{result:?}");
    assert!(
        result
            .notes
            .iter()
            .any(|n| n.text.contains("cloned from its remote")),
        "{:?}",
        result.notes
    );
    let projects = env.projects().await;
    assert_eq!(projects.len(), 1);
    assert!(projects[0].is_ready());
    // Not a checkout of anything now: no local repository.
    assert_eq!(projects[0].local_repo, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_marketplace_adds_all_of_its_plugins() {
    let env = Env::new().await;
    let plan = env.scan().await;
    assert_eq!(
        item(&plan, "marketplace:example-market").state,
        ImportState::New
    );
    let report = env
        .apply(&["marketplace:example-market"], ImportOptions::default())
        .await;
    assert_eq!(
        report.results[0].outcome,
        ImportOutcome::Imported,
        "{:?}",
        report.results[0]
    );
    assert!(env.plugins().await.contains_key("helper"));
    let plan = env.scan().await;
    assert_eq!(
        item(&plan, "marketplace:example-market").state,
        ImportState::AlreadyImported
    );
    // `helper` came with it, so the selected plugin item is settled too.
    assert_eq!(
        item(&plan, "plugin:example-market/helper").state,
        ImportState::AlreadyImported
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn applies_reuse_the_latest_scan_until_the_root_changes() {
    let env = Env::new().await;
    let server = env.canopy().join("mcp-servers/server-search-tool.json");
    let other = env.canopy().join("mcp-servers/server-headers-demo.json");
    env.scan().await;

    // A file edited in place (the structural files and directories are
    // untouched) is not seen by an apply that follows a scan: a stepwise
    // import of hundreds of items must not read the root once per item.
    let edited = std::fs::read_to_string(&server)
        .unwrap()
        .replace("search-mcp", "search-mcp-EDITED");
    std::fs::write(&server, edited).unwrap();
    let report = env
        .apply(&["mcp:search-tool/default"], ImportOptions::default())
        .await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    let search = &env.mcp_servers().await["search"];
    let McpServerTransport::Stdio { args, .. } = &search.config.transport else {
        panic!("search is a stdio server")
    };
    assert!(args.iter().any(|arg| arg == "search-mcp"));
    assert!(!args.iter().any(|arg| arg.contains("EDITED")));

    // A scan always reads afresh, and the applies after it see the edit.
    let edited = std::fs::read_to_string(&other)
        .unwrap()
        .replace("mcp.example.test/v2", "mcp.example.test/v3");
    std::fs::write(&other, edited).unwrap();
    env.scan().await;
    let report = env
        .apply(&["mcp:headers-demo/work"], ImportOptions::default())
        .await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    let servers = env.mcp_servers().await;
    let headers = servers
        .values()
        .find(|entry| {
            matches!(
                &entry.config.source,
                McpServerSource::Import { item, .. } if item == "mcp:headers-demo/work"
            )
        })
        .unwrap();
    let McpServerTransport::Http { url, .. } = &headers.config.transport else {
        panic!("headers demo is an HTTP server")
    };
    assert!(url.contains("/v3"), "{url}");

    // A structural change (a new server in the index) is noticed at once.
    let index_path = env.canopy().join("mcp-servers/index.json");
    let index = std::fs::read_to_string(&index_path).unwrap().replace(
        r#""servers": ["#,
        r#""servers": [{"id":"fresh","name":"fresh","type":"command","configs":[],"updatedAt":"x"},"#,
    );
    std::fs::write(&index_path, index).unwrap();
    std::fs::write(
        env.canopy().join("mcp-servers/server-fresh.json"),
        r#"{"version":1,"server":{"definition":{"id":"fresh","name":"Fresh","type":"command","command":"x"},"configs":[{"id":"default","name":"default","enabled":true}]}}"#,
    )
    .unwrap();
    let report = env
        .apply(&["mcp:fresh/default"], ImportOptions::default())
        .await;
    assert_eq!(
        report.results[0].outcome,
        ImportOutcome::Imported,
        "{:?}",
        report.results[0]
    );
    assert!(env.mcp_servers().await.contains_key("fresh"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dry_run_reports_and_changes_nothing() {
    let env = Env::new().await;
    let plan = env.scan().await;
    let ids = selected_ids(&plan);
    let options = ImportOptions {
        dry_run: true,
        ..ImportOptions::default()
    };
    let report = env.apply(&all(&ids), options).await;
    assert!(report.dry_run);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.outcome == ImportOutcome::WouldImport)
    );
    assert_eq!(env.projects().await.len(), 0);
    assert_eq!(env.plugins().await.len(), 0);
    assert!(!env.paths.home.join("imports").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn items_that_cannot_be_imported_or_no_longer_exist_are_skipped_not_failed() {
    let env = Env::new().await;
    let report = env
        .apply(
            &[
                "project:vanished",
                "plugin:codex-local/codex-only",
                "project:nope",
                "project:vanished",
            ],
            ImportOptions::default(),
        )
        .await;
    let got: Vec<_> = report.results.iter().map(|r| r.outcome).collect();
    assert_eq!(got, [ImportOutcome::Skipped; 4]);
    assert!(
        report.results[0]
            .message
            .as_deref()
            .unwrap()
            .contains("no longer exists")
    );
    assert!(
        report.results[2]
            .message
            .as_deref()
            .unwrap()
            .contains("no longer in canopy")
    );
    assert!(
        report.results[3]
            .message
            .as_deref()
            .unwrap()
            .contains("more than once")
    );
    assert!(!report.has_failures());
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_are_validated() {
    let env = Env::new().await;
    let ctx = RequestCtx::internal();
    let too_many: Vec<_> = (0..=MAX_IMPORT_ITEMS)
        .map(|i| format!("project:p{i}").as_str().into())
        .collect();
    let err = env
        .kernel
        .imports
        .apply(
            &ctx,
            CANOPY,
            &env.canopy(),
            too_many,
            ImportOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    let err = env
        .kernel
        .imports
        .apply(
            &ctx,
            CANOPY,
            &env.canopy(),
            vec!["bad\nid".into()],
            ImportOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    let err = env
        .kernel
        .imports
        .scan(CANOPY, Path::new("relative/path"))
        .await
        .unwrap_err();
    assert!(err.message.contains("relative"), "{}", err.message);
    let err = env
        .kernel
        .imports
        .scan(CANOPY, &env.home.join("code"))
        .await
        .unwrap_err();
    assert!(
        err.message.contains("does not look like"),
        "{}",
        err.message
    );
    let err = env
        .kernel
        .imports
        .scan(ImportSourceKind::Unknown, &env.canopy())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_protocol_requests_reach_the_service() {
    let env = Env::new().await;
    let ctx = RequestCtx::internal();
    let ResponseBody::ImportInstalls(installs) = env
        .kernel
        .handle(
            &ctx,
            RequestBody::DetectImports {
                source: Some(CANOPY),
                extra_roots: vec![env.canopy()],
            },
        )
        .await
        .unwrap()
    else {
        panic!("detect_imports answers ImportInstalls")
    };
    assert!(installs.iter().any(|i| i.root == env.canopy()));
    let ResponseBody::ImportPlan(plan) = env
        .kernel
        .handle(
            &ctx,
            RequestBody::ScanImport {
                source: CANOPY,
                root: env.canopy(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("scan_import answers ImportPlan")
    };
    assert_eq!(plan.install.counts.skills, 3);
    let ResponseBody::ImportReport(report) = env
        .kernel
        .handle(
            &ctx,
            RequestBody::ApplyImport {
                source: CANOPY,
                root: env.canopy(),
                items: vec!["skill:github:example:skills-repo/lint-rules".into()],
                options: ImportOptions::default(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("apply_import answers ImportReport")
    };
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    assert_eq!(report.results[0].kind, ImportItemKind::Skill);
    assert_eq!(
        report.results[0].fleet_ref.as_deref(),
        Some("canopy-skills-example-skills-repo")
    );
}

// ---- catalog announcements ---------------------------------------------------

/// Items that each add to the plugin catalog: a marketplace, a plugin and
/// skill wrappers. Managed MCP servers announce their own catalog.
const PLUGIN_ITEMS: [&str; 5] = [
    "marketplace:example-market",
    "plugin:example-market/remote-tool",
    "skill:custom:app/notes-helper",
    "skill:custom:app/quick-fix",
    "skill:github:example:skills-repo/lint-rules",
];

/// A daemon whose catalog announcements wait `quiet` for more.
fn config_quiet(quiet: Duration) -> DaemonConfig {
    DaemonConfig {
        limits: fleet_daemon::config::Limits {
            catalog_quiet: quiet,
            catalog_cap: quiet * 10,
            ..fleet_daemon::config::Limits::default()
        }
        .into(),
        ..config()
    }
}

/// A daemon serving `env`'s kernel, and a client connected to it.
async fn serve(env: &Env) -> (fleet_client::Client, tokio_util::sync::CancellationToken) {
    use fleet_daemon::server::{Server, ServerOptions};

    let server = Server::bind(Arc::clone(&env.kernel), ServerOptions::default())
        .await
        .unwrap();
    let stop = server.stop_token();
    tokio::spawn(server.run());
    let client = fleet_client::Client::connect_with(
        &fleet_client::Paths::new(&env.paths.home),
        &fleet_client::ConnectOptions::default(),
    )
    .await
    .unwrap();
    (client, stop)
}

/// The import an MCP host or a script sends: every item in one request. It
/// announces the plugin catalog once, when the request is done, not once per
/// plugin; a subscription that did not ask for catalog changes gets none.
#[tokio::test(flavor = "multi_thread")]
async fn a_one_request_import_announces_the_plugin_catalog_once() {
    use fleet_daemon::bus::{Delivery, Subscription};
    use fleet_protocol::event::{Catalog, EventBody, SubscriptionFilter};

    let quiet = Duration::from_millis(50);
    let env = Env::with_config(config_quiet(quiet)).await;
    let bus = env.kernel.deps.bus.clone();
    let mut asking = bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    let mut older = bus.subscribe(SubscriptionFilter::default(), None).unwrap();
    let ResponseBody::ImportReport(report) = env
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ApplyImport {
                source: CANOPY,
                root: env.canopy(),
                items: PLUGIN_ITEMS.iter().map(|id| (*id).into()).collect(),
                options: ImportOptions::default(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("not an import report")
    };
    let imported = report
        .results
        .iter()
        .filter(|r| r.outcome == ImportOutcome::Imported)
        .count();
    assert_eq!(imported, PLUGIN_ITEMS.len(), "{report:?}");

    // The request held its announcements to its end; one window later they
    // are out.
    tokio::time::sleep(quiet * 20).await;
    let catalogs = |sub: &mut Subscription| {
        let mut out = Vec::new();
        while let Some(Some(delivery)) = futures::FutureExt::now_or_never(sub.next()) {
            if let Delivery::Event(entry) = delivery
                && let EventBody::CatalogChanged(catalog) = &*entry.body
            {
                out.push(*catalog);
            }
        }
        out
    };
    assert_eq!(catalogs(&mut asking), [Catalog::Plugins]);
    assert_eq!(catalogs(&mut older), []);
}

/// A stepwise import delivers a plugin catalog invalidation to the client.
/// A pause between steps can let an earlier request's announcement flush.
#[tokio::test(flavor = "multi_thread")]
async fn a_stepwise_import_through_the_client_announces_the_plugin_catalog() {
    use fleet_client::SubscriptionItem;
    use fleet_protocol::event::Catalog;

    let env = Env::new().await;
    let (client, stop) = serve(&env).await;
    let mut sub = client
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await
        .unwrap();
    let plan = client.scan_import(CANOPY, env.canopy()).await.unwrap();
    let items: Vec<_> = plan
        .items
        .iter()
        .filter(|item| PLUGIN_ITEMS.contains(&item.id.as_str()))
        .cloned()
        .collect();
    assert_eq!(items.len(), PLUGIN_ITEMS.len());
    let mut steps = 0;
    let report = client
        .apply_import_stepwise(
            CANOPY,
            &env.canopy(),
            &items,
            ImportOptions::default(),
            |_| {
                steps += 1;
            },
        )
        .await;
    assert_eq!(steps, 3, "marketplace, plugin, then grouped skills");
    let imported = report
        .results
        .iter()
        .filter(|r| r.outcome == ImportOutcome::Imported)
        .count();
    assert_eq!(imported, PLUGIN_ITEMS.len(), "{report:?}");
    env.kernel.deps.catalogs.flush_now();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let item = tokio::time::timeout_at(deadline, sub.next())
            .await
            .expect("timed out waiting for the plugin catalog invalidation")
            .expect("subscription closed before the plugin catalog invalidation");
        match item {
            SubscriptionItem::Event(envelope)
                if matches!(envelope.body, EventBody::CatalogChanged(Catalog::Plugins)) =>
            {
                break;
            }
            SubscriptionItem::SnapshotRequired(reason) => {
                panic!("subscription reset before the plugin catalog invalidation: {reason:?}");
            }
            _ => {}
        }
    }
    stop.cancel();
}
