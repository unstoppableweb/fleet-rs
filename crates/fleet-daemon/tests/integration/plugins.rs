//! Dynamic per-session plugins (6.3), end to end through `Kernel` with a
//! recording wrapper around the fake harness: what the harness is opened
//! with, what it is switched to, and what it can see on disk at the moment
//! each turn starts.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::wait;

use wait::turn_ended;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::event::{EventKind, TurnInput};
use fleet_core::mcp_servers::{McpAuth, McpServerConfig, McpServerSource, McpServerTransport};
use fleet_core::model::{HarnessKind, HarnessRef, ProjectSource, Session, SessionState};
use fleet_core::plugins::PluginInventory;
use fleet_core::plugins::{
    CatalogEffect, MAX_USAGE_SESSIONS, MarketplacePreview, PluginEntry, PluginPatch,
    PluginSelection, PluginSource, SelectionRecord, SessionPluginsInfo, SkillRef,
};
use fleet_core::{Capabilities, ProjectId, RequestId, SessionId, TurnId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::plugins::SelectionChange;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessSession, McpServerSpec, McpTransport,
    PluginSet, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::CreateSession;
use futures::FutureExt as _;
use parking_lot::Mutex;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
const CODEWORD: &str = "fleet-codeword";
const SLOW: &str = "fake:chunks=40,interval_ms=25";

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../fleet-plugins/tests/fixtures")
}

fn codeword_dir(layout: &str) -> PathBuf {
    fixtures().join("codeword").join(layout)
}

// ---- the recording harness ---------------------------------------------------

/// What a session's plugin roots look like on disk: `plugin:skill` for every
/// skill directory and command file visible through the roots right now.
fn view_of(roots: &[PathBuf]) -> Vec<String> {
    let mut out = Vec::new();
    for root in roots {
        let manifest = [".claude-plugin/plugin.json", ".codex-plugin/plugin.json"]
            .iter()
            .find_map(|m| std::fs::read(root.join(m)).ok());
        let name = manifest
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .and_then(|v| v["name"].as_str().map(str::to_owned))
            .unwrap_or_else(|| "?".to_owned());
        for (dir, files) in [("skills", false), ("commands", true)] {
            if let Ok(entries) = std::fs::read_dir(root.join(dir)) {
                for entry in entries.flatten() {
                    let n = entry.file_name().to_string_lossy().into_owned();
                    let n = if files {
                        n.trim_end_matches(".md").to_owned()
                    } else {
                        n
                    };
                    out.push(format!("{name}:{n}"));
                }
            }
        }
    }
    out.sort();
    out
}

#[derive(Debug, Clone)]
struct OpenRec {
    roots: Vec<PathBuf>,
    fingerprint: Option<String>,
    model: Option<String>,
    effort: Option<String>,
    mcp: Vec<McpServerSpec>,
    resumed: bool,
    view: Vec<String>,
}

#[derive(Debug, Clone)]
struct ApplyRec {
    set: PluginSet,
}

#[derive(Debug, Clone)]
struct TurnRec {
    view: Vec<String>,
}

#[derive(Debug, Default)]
struct LogInner {
    opens: Vec<OpenRec>,
    during_apply: Vec<Vec<String>>,
    applies: Vec<ApplyRec>,
    turns: Vec<TurnRec>,
    install: u64,
    install_checks: usize,
    install_hangs: bool,
    park_blocked: bool,
}

#[derive(Debug, Clone, Default)]
struct Log(Arc<Mutex<LogInner>>);

impl Log {
    fn opens(&self) -> Vec<OpenRec> {
        self.0.lock().opens.clone()
    }
    fn applies(&self) -> Vec<ApplyRec> {
        self.0.lock().applies.clone()
    }
    fn turns(&self) -> Vec<TurnRec> {
        self.0.lock().turns.clone()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Switch {
    /// `apply_plugins` succeeds in place.
    InPlace,
    /// `apply_plugins` is unsupported: the daemon must restart + resume.
    Restart,
    Deferred,
    Failed,
    Timeout,
}

struct RecDriver {
    inner: FakeDriver,
    log: Log,
    kind: HarnessKind,
    switch: Switch,
    plugins: bool,
}

#[async_trait]
impl HarnessDriver for RecDriver {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            plugins: self.plugins,
            ..self.inner.capabilities(agent)
        }
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.log.0.lock().opens.push(OpenRec {
            roots: spec.plugin_roots.clone(),
            fingerprint: spec.plugin_fingerprint.clone(),
            model: spec.model.as_deref().map(str::to_owned),
            effort: spec.reasoning_effort.as_deref().map(str::to_owned),
            mcp: spec.mcp_servers.clone(),
            resumed: spec.resume.is_some(),
            view: view_of(&spec.plugin_roots),
        });
        let roots = Mutex::new(spec.plugin_roots.clone());
        let inner = self.inner.open(spec, sink).await?;
        Ok(Arc::new(RecSession {
            install: self.log.0.lock().install,
            inner,
            roots,
            log: self.log.clone(),
            switch: self.switch,
        }))
    }
}

#[derive(Debug)]
struct RecSession {
    install: u64,
    inner: Arc<dyn HarnessSession>,
    roots: Mutex<Vec<PathBuf>>,
    log: Log,
    switch: Switch,
}

#[async_trait]
impl HarnessSession for RecSession {
    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        self.inner.history_fork_point(turn)
    }

    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        let view = view_of(&self.roots.lock());
        self.log.0.lock().turns.push(TurnRec { view });
        self.inner.start_turn(turn, input).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.inner.interrupt().await
    }

    async fn respond(
        &self,
        request: RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    async fn apply_plugins(&self, set: PluginSet) -> Result<(), HarnessError> {
        self.log.0.lock().during_apply.push(view_of(&set.roots));
        match self.switch {
            Switch::Restart | Switch::Deferred => {
                return Err(HarnessError::Unsupported("apply_plugins"));
            }
            Switch::Failed => return Err(HarnessError::Protocol("reload refused".into())),
            Switch::Timeout => return Err(HarnessError::Timeout("apply_plugins")),
            Switch::InPlace => {}
        }
        self.log
            .0
            .lock()
            .applies
            .push(ApplyRec { set: set.clone() });
        *self.roots.lock() = set.roots;
        Ok(())
    }

    fn parkable(&self) -> bool {
        self.switch != Switch::Deferred && !self.log.0.lock().park_blocked
    }

    async fn close(&self, mode: CloseMode) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.inner.close(mode).await
    }

    async fn install_changed(&self) -> bool {
        let (hangs, changed) = {
            let mut log = self.log.0.lock();
            log.install_checks += 1;
            (log.install_hangs, log.install != self.install)
        };
        if hangs {
            std::future::pending::<()>().await;
        }
        changed
    }
}

// ---- rig --------------------------------------------------------------------

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

struct Rig {
    kernel: Arc<Kernel>,
    log: Log,
    home: PathBuf,
    cwd: PathBuf,
    config: DaemonConfig,
    _tmp: TempDir,
}

struct Options {
    kind: HarnessKind,
    switch: Switch,
    plugins: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            kind: HarnessKind::Fake,
            switch: Switch::InPlace,
            plugins: true,
        }
    }
}

fn registry(log: &Log, o: &Options) -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(RecDriver {
        inner: FakeDriver::default(),
        log: log.clone(),
        kind: o.kind,
        switch: o.switch,
        plugins: o.plugins,
    }))
}

async fn rig_with(o: Options) -> Rig {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let home = root.join("fleet");
    let config = DaemonConfig {
        limits: Limits {
            idle_park_after: Duration::from_hours(1),
            ..Limits::default()
        }
        .into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    let log = Log::default();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&home),
        config.clone(),
        registry(&log, &o),
        Supervisor::new(),
    )
    .await
    .expect("kernel opens");
    Rig {
        kernel,
        log,
        home,
        cwd,
        config,
        _tmp: tmp,
    }
}

async fn rig() -> Rig {
    rig_with(Options::default()).await
}

impl Rig {
    fn req(&self, agent: &str, plugins: Option<Vec<&str>>, off: &[&str]) -> CreateSession {
        CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            speed: None,
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: Some(agent.into()),
            },
            worktree: None,
            cwd: Some(self.cwd.clone()),
            model: None,
            permission_mode: None,
            endpoint: None,
            title: None,
            no_endpoint: false,
            reasoning_effort: None,
            plugins: plugins.map(|p| p.into_iter().map(Into::into).collect()),
            mcp_servers: None,
            disabled_skills: off
                .iter()
                .map(|s| s.parse().expect("plugin:skill"))
                .collect(),
            initial_prompt: None,
        }
    }

    async fn add(&self, layout: &str) -> PluginEntry {
        self.kernel
            .deps
            .plugins
            .add(PluginSource::Path {
                path: codeword_dir(layout),
                root: None,
            })
            .await
            .expect("add plugin")
            .0
    }

    async fn create(&self, plugins: Option<Vec<&str>>, off: &[&str]) -> Session {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), self.req("fake", plugins, off))
            .await
            .expect("create")
    }

    async fn create_slow(&self, plugins: Option<Vec<&str>>, off: &[&str]) -> Session {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), self.req(SLOW, plugins, off))
            .await
            .expect("create")
    }

    async fn send(&self, id: SessionId) -> Result<TurnId, ServiceError> {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text("hi"))
            .await
    }

    async fn info(&self, id: SessionId) -> SessionPluginsInfo {
        self.kernel
            .sessions
            .plugins(id)
            .await
            .expect("plugins info")
    }

    async fn patch(&self, id: SessionId, patch: PluginPatch) -> SessionPluginsInfo {
        self.kernel
            .sessions
            .change_plugins(id, SelectionChange::Patch(patch))
            .await
            .expect("change plugins")
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.unwrap().state
    }

    async fn wait_idle(&self, id: SessionId) {
        let start = Instant::now();
        loop {
            if self.state(id).await == SessionState::Idle {
                return;
            }
            assert!(start.elapsed() < WAIT, "timed out waiting for idle");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn wait_running(&self, id: SessionId) {
        let start = Instant::now();
        while !matches!(self.state(id).await, SessionState::Running { .. }) {
            assert!(
                start.elapsed() < WAIT,
                "timed out waiting for a running turn"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Sends a turn and waits for the session to be idle again.
    async fn turn(&self, id: SessionId) {
        let turn = self.send(id).await.expect("send");
        turn_ended(&self.kernel, id, turn).await;
        self.wait_idle(id).await;
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }
}

async fn next_body(sub: &mut Subscription) -> EventBody {
    loop {
        let delivery = tokio::time::timeout(WAIT, sub.next())
            .await
            .expect("timed out waiting for an event")
            .expect("bus closed");
        match delivery {
            Delivery::Event(e) => return (*e.body).clone(),
            Delivery::Deltas { .. } => {}
            Delivery::Lagged => panic!("subscription lagged"),
        }
    }
}

async fn until(sub: &mut Subscription, mut pred: impl FnMut(&EventBody) -> bool) -> Vec<EventBody> {
    let mut out = Vec::new();
    loop {
        let body = next_body(sub).await;
        let done = pred(&body);
        out.push(body);
        if done {
            return out;
        }
    }
}

fn notice_code(body: &EventBody) -> Option<&str> {
    match body {
        EventBody::Session { event, .. } => match &event.kind {
            EventKind::Notice { notice } => Some(notice.code.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// Report the resume status, fingerprint, and skills for each open.
/// An open has no skills if plugin preparation fails.
/// Read only notices that the subscription already has.
fn opens_report(opens: &[OpenRec], sub: &mut Subscription) -> String {
    let mut out = String::new();
    for (i, open) in opens.iter().enumerate() {
        write!(
            out,
            "\nopen {i}: resumed {}, fingerprint {:?}, view {:?}",
            open.resumed, open.fingerprint, open.view
        )
        .unwrap();
    }
    while let Some(Some(delivery)) = sub.next().now_or_never() {
        match delivery {
            Delivery::Event(e) => {
                if let EventBody::Session { event, .. } = &*e.body
                    && let EventKind::Notice { notice } = &event.kind
                {
                    write!(out, "\nnotice {}: {}", notice.code, notice.message).unwrap();
                }
            }
            Delivery::Deltas { .. } => {}
            Delivery::Lagged => {
                out.push_str("\n(the subscription lagged)");
                break;
            }
        }
    }
    out
}

fn count_notices(sub: &mut Subscription, code: &str) -> usize {
    std::iter::from_fn(|| sub.next().now_or_never().flatten())
        .filter(|d| matches!(d, Delivery::Event(e) if notice_code(&e.body) == Some(code)))
        .count()
}

fn names(view: &[String]) -> Vec<&str> {
    view.iter().map(String::as_str).collect()
}

fn sel(enabled: &[&str], off: &[&str]) -> PluginSelection {
    let mut s = PluginSelection {
        enabled: enabled.iter().map(|p| (*p).into()).collect(),
        disabled_skills: off.iter().map(|s| s.parse().unwrap()).collect(),
        ..Default::default()
    };
    s.normalize();
    s
}

const ALL: [&str; 4] = [
    "fleet-codeword:codeword-alpha",
    "fleet-codeword:codeword-beta",
    "fleet-codeword:codeword-cmd",
    "fleet-codeword:codeword-gamma",
];

#[tokio::test]
async fn claude_plugin_build_failure_does_not_block_an_empty_managed_selection() {
    let rig = rig_with(Options {
        kind: HarnessKind::Claude,
        ..Options::default()
    })
    .await;
    let source = fleet_plugins_ref(&rig.add("claude").await);
    let mut req = rig.req("fake", Some(vec![CODEWORD]), &[]);
    req.harness = HarnessRef::new(HarnessKind::Claude);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let opens = rig.log.opens();
    assert_native_command(&opens[0].roots[0]);
    let root = rig.kernel.deps.plugins.store().root_path(&source);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::rename(root, rig.home.join("saved-source")).unwrap();
    let mut sub = rig.subscribe();
    let info = rig
        .patch(
            session.id,
            PluginPatch {
                disable_skills: vec![SkillRef::new(CODEWORD, "codeword-alpha")],
                ..PluginPatch::default()
            },
        )
        .await;
    assert_eq!(info.selection.mcp_servers.len(), 0);
    assert!(info.pending);
    let result = rig.send(session.id).await;
    until(&mut sub, |body| notice_code(body) == Some("plugins_failed")).await;
    let turn = result
        .expect("a plugin build failure must not block a Claude turn with no managed servers");
    turn_ended(&rig.kernel, session.id, turn).await;
    assert!(rig.info(session.id).await.pending);
}

// ---- catalog ------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_layout_ingests_into_the_catalog_with_its_inventory() {
    let rig = rig().await;
    for (layout, has_command) in [("claude", true), ("codex", false), ("source", true)] {
        let entry = rig.add(layout).await;
        assert_eq!(entry.name, CODEWORD, "{layout}");
        assert_eq!(entry.version.as_deref(), Some("1.0.0"));
        let skills: Vec<_> = entry
            .inventory
            .skills
            .iter()
            .map(|m| m.name.as_str())
            .collect();
        assert_eq!(
            skills,
            ["codeword-alpha", "codeword-beta", "codeword-gamma"],
            "{layout}"
        );
        assert_eq!(
            entry.inventory.commands.len(),
            usize::from(has_command),
            "{layout}"
        );
        assert_eq!(entry.inventory.mcp_servers.len(), 1, "{layout}");
        assert_eq!(entry.inventory.mcp_servers[0].transport, "stdio");
        // The catalog never exposes MCP commands, env or headers.
        let json = serde_json::to_string(&entry).unwrap();
        assert!(!json.contains("s3cr3t"), "{layout}");
    }
    // Same name: one entry, replaced.
    let list = rig.kernel.deps.plugins.list().await.unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].layouts.len(), 1, "the last add (source) wins");

    let ud = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: fixtures().join("agent-plugins/claude-plugins/ud-perf"),
            root: None,
        })
        .await
        .unwrap()
        .0;
    assert_eq!(ud.name, "ud-perf");
    assert!(
        ud.inventory
            .skills
            .iter()
            .any(|s| s.name == "react-memory-patterns")
    );
    assert_eq!(rig.kernel.deps.plugins.list().await.unwrap().len(), 3);
    rig.kernel.deps.plugins.remove("ud-perf").await.unwrap();
    assert_eq!(rig.kernel.deps.plugins.list().await.unwrap().len(), 2);
    assert!(rig.kernel.deps.plugins.get("ud-perf").await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_agy_selection_is_materialized_only_for_antigravity() {
    let rig = rig_with(Options {
        kind: HarnessKind::Acp,
        ..Options::default()
    })
    .await;
    rig.add("claude").await;
    let marketplace = rig.home.join("marketplace");
    let native = marketplace.join("plugins/native");
    std::fs::create_dir_all(native.join(".antigravity-plugin")).unwrap();
    std::fs::create_dir_all(native.join("skills/upper")).unwrap();
    std::fs::create_dir_all(native.join("skills/lower")).unwrap();
    std::fs::write(
        native.join(".antigravity-plugin/plugin.json"),
        r#"{"name":"native","skills":["skills/upper","skills/lower"],"mcpServers":{"native":{"command":"synthetic-missing-command"}}}"#,
    )
    .unwrap();
    std::fs::write(
        native.join("skills/upper/SKILL.md"),
        "---\nname: upper\n---\n",
    )
    .unwrap();
    std::fs::write(
        native.join("skills/lower/skill.md"),
        "---\nname: lower\n---\n",
    )
    .unwrap();
    let preview = rig
        .kernel
        .deps
        .plugins
        .preview_marketplace(path_source(&marketplace))
        .await
        .unwrap();
    assert_eq!(effects(&preview), [("native", CatalogEffect::New)]);
    let json = serde_json::to_value(&preview.plugins[0]).unwrap();
    assert_eq!(json["layouts"], serde_json::json!([]));
    assert_eq!(json["agy_layout"], true);
    let (entry, _) = rig
        .kernel
        .deps
        .plugins
        .add(path_source(&native))
        .await
        .unwrap();
    let json = serde_json::to_value(&entry).unwrap();
    assert_eq!(json["layouts"], serde_json::json!([]));
    assert_eq!(json["agy_layout"], true);
    assert_eq!(rig.kernel.deps.plugins.get("native").await.unwrap(), entry);
    assert_eq!(entry.inventory.skills[0].name, "lower");
    assert_eq!(json["inventory"]["mcp_servers"], serde_json::json!([]));

    let create = |agent| {
        let mut req = rig.req(agent, Some(vec![CODEWORD, "native"]), &[]);
        req.harness.kind = HarnessKind::Acp;
        req
    };
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create("antigravity"))
        .await
        .unwrap();
    rig.kernel
        .sessions
        .create(&RequestCtx::internal(), create("claude-acp"))
        .await
        .unwrap();
    let opens = rig.log.opens();
    assert_eq!(opens[0].roots.len(), 2);
    assert!(
        opens[0]
            .roots
            .iter()
            .any(|root| root.join("skills/lower/skill.md").is_file())
    );
    assert!(
        opens[0]
            .mcp
            .iter()
            .all(|server| server.name != "plugin-native--native")
    );
    assert_eq!(opens[1].roots.len(), 1);
    assert_eq!(names(&opens[1].view), ALL);
    assert_native_command(&opens[1].roots[0]);

    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new("native", "lower")],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    let applies = rig.log.applies();
    let roots = &applies[0].set.roots;
    assert_eq!(roots.len(), 2);
    let native = roots
        .iter()
        .find(|root| root.join(".antigravity-plugin/plugin.json").is_file())
        .unwrap();
    assert!(native.join("skills/upper/SKILL.md").is_file());
    assert!(!native.join("skills/lower").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_native_candidate_does_not_hide_a_top_level_plugin() {
    let rig = rig().await;
    let marketplace = rig.home.join("marketplace");
    let broken = marketplace.join("plugins/broken");
    let native = marketplace.join("plugins/native");
    let top = marketplace.join("top/.claude-plugin");
    std::fs::create_dir_all(&broken).unwrap();
    std::fs::create_dir_all(&native).unwrap();
    std::fs::create_dir_all(&top).unwrap();
    std::fs::write(broken.join("plugin.json"), "{}").unwrap();
    std::fs::write(native.join("plugin.json"), r#"{"name":"native"}"#).unwrap();
    std::fs::write(top.join("plugin.json"), r#"{"name":"top"}"#).unwrap();
    let preview = rig
        .kernel
        .deps
        .plugins
        .preview_marketplace(path_source(&marketplace))
        .await
        .unwrap();
    assert_eq!(
        effects(&preview),
        [("top", CatalogEffect::New), ("native", CatalogEffect::New)]
    );
    assert_eq!(preview.skipped[0].path, "plugins/broken");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn marketplace_name_collisions_leave_the_recorded_entry_unchanged() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    for (market, other) in [
        ("mixed-native", "plugins/other/plugin.json"),
        (
            "mixed-legacy",
            "codex-plugins/other/.codex-plugin/plugin.json",
        ),
    ] {
        let marketplace = rig.home.join(market);
        let chosen = marketplace.join("claude-plugins/chosen");
        let chosen_manifest = chosen.join(".claude-plugin/plugin.json");
        let other_manifest = marketplace.join(other);
        for (manifest, description) in [(&chosen_manifest, "chosen"), (&other_manifest, "other")] {
            std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
            std::fs::write(
                manifest,
                serde_json::json!({"name": market, "description": description}).to_string(),
            )
            .unwrap();
        }
        let (recorded, _) = plugins.add(path_source(&chosen)).await.unwrap();
        for only in [vec![], vec![market.into()]] {
            let result = plugins
                .add_marketplace(path_source(&marketplace), &only)
                .await;
            assert_eq!(plugins.get(market).await.unwrap(), recorded);
            let error = result.expect_err("the add must report the collision");
            assert!(error.message.contains("more than one"), "{error:?}");
            assert!(error.message.contains(market), "{error:?}");
        }
        let preview = plugins
            .preview_marketplace(path_source(&marketplace))
            .await
            .unwrap();
        assert_eq!(effects(&preview), []);
        assert_eq!(preview.skipped.len(), 2);
        assert!(
            preview
                .skipped
                .iter()
                .all(|item| item.reason.contains("more than one"))
        );

        plugins.remove(market).await.unwrap();
        let unrecorded = plugins
            .preview_marketplace(path_source(&marketplace))
            .await
            .unwrap();
        assert_eq!(unrecorded.plugins.len(), 0);
        assert_eq!(unrecorded.skipped.len(), 2);
        assert!(
            plugins
                .add_marketplace(path_source(&marketplace), &[])
                .await
                .is_err()
        );
        assert_eq!(
            plugins.get(market).await.unwrap_err().code,
            ErrorCode::NotFound
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn marketplace_discovery_includes_top_level_native_plugins() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    for (market, other, manifest) in [
        (
            "source",
            "plugins/source/plugin.yaml",
            "name: source\nversion: 1.0.0\n",
        ),
        (
            "explicit",
            "entries/explicit/.claude-plugin/plugin.json",
            r#"{"name":"explicit"}"#,
        ),
        (
            "claude",
            "claude-plugins/claude/.claude-plugin/plugin.json",
            r#"{"name":"claude"}"#,
        ),
        (
            "codex",
            "codex-plugins/codex/.codex-plugin/plugin.json",
            r#"{"name":"codex"}"#,
        ),
    ] {
        let marketplace = rig.home.join(market);
        let other = marketplace.join(other);
        let native = marketplace.join("native/plugin.json");
        for (path, content) in [(&other, manifest), (&native, r#"{"name":"native"}"#)] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
        if market == "explicit" {
            let listing = marketplace.join(".claude-plugin/marketplace.json");
            std::fs::create_dir_all(listing.parent().unwrap()).unwrap();
            std::fs::write(
                listing,
                r#"{"plugins":[{"source":"./entries/explicit"},{"source":"./native"}]}"#,
            )
            .unwrap();
        }
        let preview = plugins
            .preview_marketplace(path_source(&marketplace))
            .await
            .unwrap();
        assert_eq!(
            effects(&preview),
            [(market, CatalogEffect::New), ("native", CatalogEffect::New)]
        );
        let (entries, _) = plugins
            .add_marketplace(path_source(&marketplace), &["native".into()])
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].agy_layout);
        plugins.remove("native").await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_marketplace_discovery_is_limited_to_listed_sources() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let marketplace = rig.home.join("marketplace");
    let saved = rig.home.join("saved");
    for (path, content) in [
        (
            saved.join(".claude-plugin/plugin.json"),
            r#"{"name":"saved"}"#,
        ),
        (
            marketplace.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[{"source":"./listed"}]}"#,
        ),
        (
            marketplace.join("listed/plugin.json"),
            r#"{"name":"listed"}"#,
        ),
        (
            marketplace.join("plugins/other/plugin.json"),
            r#"{"name":"saved"}"#,
        ),
        (marketplace.join("top/plugin.json"), r#"{"name":"top"}"#),
        (
            marketplace.join("plugins/source/plugin.yaml"),
            "name: source\nversion: 1.0.0\n",
        ),
    ] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    let (recorded, _) = plugins.add(path_source(&saved)).await.unwrap();
    rig.create(Some(vec!["saved"]), &[]).await;
    let source = path_source(&marketplace);
    let preview = plugins.preview_marketplace(source.clone()).await.unwrap();
    assert_eq!(
        effects(&preview),
        [
            ("source", CatalogEffect::New),
            ("listed", CatalogEffect::New)
        ]
    );
    assert!(
        plugins
            .add_marketplace(source.clone(), &["saved".into()])
            .await
            .is_err()
    );
    let (added, _) = plugins.add_marketplace(source, &[]).await.unwrap();
    assert_eq!(
        added
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["source", "listed"]
    );
    assert_eq!(plugins.get("saved").await.unwrap(), recorded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readding_a_generated_marketplace_preserves_source_roots() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let marketplace = rig.home.join("marketplace");
    copy_tree(&fixtures().join("agent-plugins"), &marketplace);
    let source = path_source(&marketplace);
    let (original, _) = plugins.add_marketplace(source.clone(), &[]).await.unwrap();
    assert_eq!(original.len(), 3);
    let list = marketplace.join(".claude-plugin/marketplace.json");
    std::fs::create_dir_all(list.parent().unwrap()).unwrap();
    std::fs::write(
        list,
        r#"{"plugins":[{"source":"./claude-plugins/ud-perf"}]}"#,
    )
    .unwrap();
    let preview = plugins.preview_marketplace(source.clone()).await.unwrap();
    assert_eq!(preview.plugins.len(), original.len());
    assert!(
        preview
            .plugins
            .iter()
            .all(|plugin| plugin.effect == CatalogEffect::Unchanged)
    );
    let (updated, _) = plugins.add_marketplace(source, &[]).await.unwrap();
    let identities = |entries: Vec<PluginEntry>| {
        entries
            .into_iter()
            .map(|entry| (entry.name, entry.root, entry.source))
            .collect::<Vec<_>>()
    };
    assert_eq!(identities(updated), identities(original));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readding_a_hybrid_marketplace_preserves_source_roots() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let marketplace = rig.home.join("hybrid-marketplace");
    let source = path_source(&marketplace);
    for (relative, content) in [
        (
            "plugins/authored/plugin.yaml",
            "name: kit\nversion: 1.0.0\n",
        ),
        ("plugins/authored/plugin.json", r#"{"name":"kit"}"#),
        (
            "claude-plugins/generated/.claude-plugin/plugin.json",
            r#"{"name":"kit"}"#,
        ),
        (
            ".claude-plugin/marketplace.json",
            r#"{"plugins":[{"source":"./claude-plugins/generated"}]}"#,
        ),
    ] {
        let path = marketplace.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    let (original, _) = plugins.add_marketplace(source.clone(), &[]).await.unwrap();
    std::fs::write(
        marketplace.join("claude-plugins/generated/plugin.json"),
        r#"{"name":"kit"}"#,
    )
    .unwrap();
    let preview = plugins.preview_marketplace(source.clone()).await.unwrap();
    assert_eq!(effects(&preview), [("kit", CatalogEffect::Unchanged)]);
    let (reimported, _) = plugins
        .add_marketplace(source, &["kit".into()])
        .await
        .unwrap();
    assert_eq!(reimported.len(), 1);
    assert_eq!(reimported[0].root, original[0].root);
    assert_eq!(reimported[0].source, original[0].source);
    let generated = fleet_plugins::read_dir(
        &marketplace.join("claude-plugins/generated"),
        &fleet_plugins::ReadDirOptions::default(),
    )
    .unwrap();
    assert!(
        !plugins
            .store()
            .contains(&fleet_plugins::PluginRef::for_files(&generated))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_plugin_marketplace_imports_the_root_not_its_manifest_folder() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    for (marker, name) in [
        (".claude-plugin/plugin.json", "single-claude"),
        (".codex-plugin/plugin.json", "single-codex"),
        (".antigravity-plugin/plugin.json", "single-native"),
    ] {
        let root = rig.home.join(name);
        let manifest = root.join(marker);
        let skills = root.join("skills/kit");
        std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&skills).unwrap();
        std::fs::write(&manifest, serde_json::json!({"name": name}).to_string()).unwrap();
        std::fs::write(skills.join("SKILL.md"), "A skill.").unwrap();
        let source = path_source(&root);
        let (original, _) = plugins.add(source.clone()).await.unwrap();
        assert_eq!(original.inventory.skills.len(), 1);
        let result = plugins.add_marketplace(source, &[]).await;
        assert_eq!(
            plugins.get(name).await.unwrap().root,
            original.root,
            "{marker}"
        );
        let (entries, _) = result.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].source, original.source);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_rejects_case_variants_of_the_reserved_name() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::DeletePlugin("fleet-tools".into()))
        .await
        .unwrap();
    assert_eq!(
        plugins.get("fleet-tools").await.unwrap_err().code,
        ErrorCode::NotFound
    );

    for (layout, marker) in [
        ("native", "plugin.json"),
        ("claude", ".claude-plugin/plugin.json"),
    ] {
        let root = rig.home.join(layout);
        let manifest = root.join(marker);
        std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
        std::fs::write(manifest, r#"{"name":"Fleet-tools"}"#).unwrap();
        let error = plugins.add(path_source(&root)).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        assert!(error.message.contains("is reserved"), "{error}");
    }
    assert_eq!(
        plugins.get("Fleet-tools").await.unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_rejects_case_variants_of_recorded_names() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let marketplace = rig.home.join("marketplace");
    let mut paths = Vec::new();
    for (subdir, marker, name) in [
        ("original", "plugin.json", "Kit"),
        ("variant", "plugin.json", "kit"),
        ("unrelated", "plugin.json", "unrelated"),
    ] {
        let root = marketplace.join(subdir);
        let manifest = root.join(marker);
        std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
        std::fs::write(&manifest, serde_json::json!({"name": name}).to_string()).unwrap();
        paths.push(path_source(&root));
    }
    let (original, _) = plugins.add(paths[0].clone()).await.unwrap();
    assert_eq!(
        plugins.add(paths[1].clone()).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    assert!(
        plugins
            .add_marketplace(
                path_source(&marketplace),
                &["kit".into(), "unrelated".into()]
            )
            .await
            .is_err()
    );
    assert_eq!(plugins.get("Kit").await.unwrap(), original);
    assert_eq!(
        plugins.get("unrelated").await.unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disabling_a_skipped_native_plugin_does_not_reopen_codex() {
    let rig = rig_with(Options {
        kind: HarnessKind::Codex,
        switch: Switch::Restart,
        ..Options::default()
    })
    .await;
    let native = rig.home.join("native");
    std::fs::create_dir_all(&native).unwrap();
    std::fs::write(native.join("plugin.json"), r#"{"name":"native"}"#).unwrap();
    rig.kernel
        .deps
        .plugins
        .add(path_source(&native))
        .await
        .unwrap();
    let mut req = rig.req("fake", Some(vec!["native"]), &[]);
    req.harness.kind = HarnessKind::Codex;
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    assert_eq!(rig.log.opens()[0].roots, [] as [std::path::PathBuf; 0]);
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec!["native".into()],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    let opens = rig.log.opens();
    assert_eq!(
        opens.len(),
        1,
        "the empty plugin set must not reopen the harness"
    );
    assert!(opens[0].fingerprint.is_none());
    assert!(!rig.info(session.id).await.pending);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adding_a_non_plugin_or_a_bad_path_is_refused_and_a_marketplace_lists_its_plugins() {
    let rig = rig().await;
    let err = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: rig.cwd.clone(),
            root: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    let err = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: rig.cwd.join("missing"),
            root: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");

    // A marketplace directory points the user at add-marketplace.
    let err = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: fixtures().join("agent-plugins"),
            root: None,
        })
        .await
        .unwrap_err();
    assert!(err.message.contains("marketplace"), "{err}");
    // The message is shown by every client, so it names no CLI command.
    assert!(!err.message.contains("`fleet "), "{err}");

    let (added, _) = rig
        .kernel
        .deps
        .plugins
        .add_marketplace(
            PluginSource::Path {
                path: fixtures().join("agent-plugins"),
                root: None,
            },
            &[],
        )
        .await
        .unwrap();
    let names: Vec<&str> = added.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, ["ud-canopy-data", "ud-internal-mcps", "ud-perf"]);
    let by_name = |n: &str| added.iter().find(|e| e.name == n).unwrap();
    assert_ne!(by_name("ud-perf").inventory.skills.len(), 0);
    assert_ne!(by_name("ud-canopy-data").inventory.skills.len(), 0);
    assert_ne!(by_name("ud-internal-mcps").inventory.mcp_servers.len(), 0);
}

// ---- selection model ---------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_selection_made_at_create_is_persisted_reported_and_survives_a_restart() {
    let rig = rig().await;
    rig.add("claude").await;
    let session = rig
        .create(Some(vec![CODEWORD]), &["fleet-codeword:codeword-beta"])
        .await;
    let info = rig.info(session.id).await;
    assert_eq!(
        info.selection,
        sel(&[CODEWORD], &["fleet-codeword:codeword-beta"])
    );
    assert_eq!(info.generation, 0);
    assert!(!info.pending, "the harness opened with the selection");
    assert!(info.supported);

    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.plugins.unwrap().selection, info.selection);

    // Opened with the effective root: beta is gone from it.
    let open = rig.log.opens().pop().unwrap();
    assert_eq!(
        names(&open.view),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma"
        ]
    );

    // A new kernel on the same home still has it (and the catalog).
    rig.kernel.shutdown().await;
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        rig.config.clone(),
        registry(&rig.log, &Options::default()),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let info = kernel.sessions.plugins(session.id).await.unwrap();
    assert_eq!(
        info.selection,
        sel(&[CODEWORD], &["fleet-codeword:codeword-beta"])
    );
    assert_eq!(kernel.deps.plugins.list().await.unwrap().len(), 2);
}

/// The start keeps an unreadable plugin row and selection, and says what is missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_daemon_starts_with_unreadable_plugin_rows() {
    use fleet_protocol::{request::RequestBody as R, response::ResponseBody as S};
    const BAD: &str = r#"{"name":"stored-marker","root":false}"#;
    let mut rig = rig().await;
    rig.add("claude").await;
    let digest = install_notes(&rig.kernel, &rig.cwd.join("notes")).await;
    let approved = rig.create(Some(vec!["notes", CODEWORD]), &[]).await.id;
    rig.patch(approved, notes_patch(&digest, "declared")).await;
    let unselected = rig.create(Some(vec![CODEWORD]), &[]).await.id;
    let ctx = RequestCtx::internal();
    let db = Paths::new(&rig.home).db;
    for build in ["first", "second"] {
        rig.kernel.shutdown().await;
        if build == "first" {
            let sql = rusqlite::Connection::open(&db).unwrap();
            let names = "UPDATE plugins SET data = ?1 WHERE name IN ('notes', 'fleet-tools')";
            assert_eq!(sql.execute(names, [BAD]).unwrap(), 2);
            let selection =
                "UPDATE plugin_selections SET data = '{pending_from' WHERE scope_id = ?1";
            assert_eq!(sql.execute(selection, [unselected.as_bytes()]).unwrap(), 1);
        }
        rig.config.build_id = build.into();
        rig.kernel = fleet_daemon::test_support::open(
            Paths::new(&rig.home),
            rig.config.clone(),
            registry(&rig.log, &Options::default()),
            Supervisor::new(),
        )
        .await
        .unwrap();
        let S::Plugins(shown) = rig.kernel.handle(&ctx, R::ListPlugins).await.unwrap() else {
            panic!("plugins expected");
        };
        let versions: Vec<_> = shown
            .iter()
            .map(|p| (&*p.name, p.version.as_deref()))
            .collect();
        assert_eq!(versions.len(), 3);
        assert_eq!(versions[2], ("notes", Some("unreadable")));
        assert!(versions[1].1.unwrap().ends_with(build), "{versions:?}");
        assert!(!format!("{shown:?}").contains("stored-marker"));
    }
    let plugins = &rig.kernel.deps.plugins;
    let source = path_source(&rig.cwd.join("notes"));
    let request = rig.req("fake", Some(vec!["notes"]), &[]);
    let created = rig.kernel.sessions.create(&ctx, request).await;
    for (error, text) in [
        (plugins.get("notes").await.unwrap_err(), "cannot decode"),
        (plugins.remove("notes").await.unwrap_err(), "cannot decode"),
        (plugins.update("notes").await.unwrap_err(), "cannot decode"),
        (
            plugins.add(source).await.unwrap_err(),
            "`notes` is unreadable",
        ),
        (created.unwrap_err(), "`notes` is unreadable"),
    ] {
        assert_ne!(error.code, ErrorCode::NotFound);
        assert!(error.message.contains(text), "{}", error.message);
        assert!(!error.message.contains("stored-marker"));
    }
    for (session, text, loaded) in [
        (
            approved,
            "`notes` is unreadable; this session runs WITHOUT it",
            4,
        ),
        (unselected, "this session runs WITHOUT its plugins", 0),
    ] {
        let mut sub = rig.subscribe();
        // Each turn start clears the notices in the app, so each one says it again.
        for _ in 0..2 {
            rig.turn(session).await;
            until(&mut sub, |body| {
                matches!(body, EventBody::Session { event, .. }
                    if matches!(event.kind, EventKind::TurnStarted { .. }))
            })
            .await;
            let report = opens_report(&[], &mut sub);
            assert!(report.contains(text), "{report}");
        }
        assert_eq!(rig.log.opens().pop().unwrap().view.len(), loaded);
    }
    let sql = rusqlite::Connection::open(&db).unwrap();
    let kept = "SELECT (SELECT data FROM plugins WHERE name = 'notes'), data FROM plugin_selections
        WHERE scope_id = ?1";
    let kept: (String, String) = sql
        .query_row(kept, [unselected.as_bytes()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(kept, (BAD.into(), "{pending_from".into()));
}

/// The person removes an unreadable plugin by its exact name; its stored files stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_person_removes_an_unreadable_plugin_and_its_files_stay() {
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    use fleet_protocol::request::RequestBody as R;
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;
    let remove = |name: &str| {
        serde_json::from_value::<R>(
            serde_json::json!({"method":"remove_plugin","params":{"name":name}}),
        )
        .unwrap()
    };
    // The readable round shows that its removal still releases the files.
    for unreadable in [true, false] {
        let root = install_notes(&rig.kernel, &rig.cwd.join("notes")).await;
        let session = rig.create(Some(vec!["notes"]), &[]).await.id;
        if unreadable {
            let sql = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            let bad = "UPDATE plugins SET data = '{}' WHERE name = 'notes'";
            assert_eq!(sql.execute(bad, []).unwrap(), 1);
        }
        let store = &rig.kernel.deps.store;
        store
            .write(fleet_store::WriteCmd::SaveExtensionState(
                session,
                "notes".into(),
                fleet_store::plugins::ExtensionState {
                    data: b"private-list".to_vec(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        let mut agent = person.clone();
        agent.caller = Caller::Session(SessionCaller {
            session: Some(session),
            harness: None,
            evidence: Evidence::Tree,
        });
        for (ctx, name, code) in [
            (&agent, "notes", ErrorCode::Unauthorized),
            (&person, "Notes", ErrorCode::NotFound),
        ] {
            let refused = rig.kernel.handle(ctx, remove(name)).await.unwrap_err();
            assert_eq!(refused.code, code);
        }
        assert_eq!(rig.info(session).await.selection, sel(&["notes"], &[]));
        let refusal = rig
            .kernel
            .handle(&person, remove("notes"))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, ErrorCode::Conflict);
        // The desktop app reads the number from this text.
        let text = "Removing notes deletes 1 saved list.";
        assert!(refusal.message.starts_with(text));
        assert!(
            refusal
                .message
                .contains("`fleet plugin rm notes --delete-lists`")
        );
        assert!(!refusal.message.contains("private-list"));
        assert_eq!(rig.info(session).await.selection, sel(&["notes"], &[]));
        let confirmed = serde_json::from_value::<R>(serde_json::json!({"method":"remove_plugin","params":{"name":"notes","delete_lists":true}})).unwrap();
        let denied = rig
            .kernel
            .handle(&agent, confirmed.clone())
            .await
            .unwrap_err();
        assert_eq!(denied.code, ErrorCode::Unauthorized);
        rig.kernel.handle(&person, confirmed).await.unwrap();
        assert!(
            store
                .read(move |conn| fleet_store::plugins::extension_state(conn, session, "notes"))
                .await
                .unwrap()
                .is_none()
        );
        let gone = plugins.get("notes").await.unwrap_err();
        assert_eq!(gone.code, ErrorCode::NotFound);
        assert_eq!(rig.info(session).await.selection, sel(&[], &[]));
        plugins.gc_older_than(Duration::ZERO).await.unwrap();
        let roots = plugins.store().list().unwrap();
        let kept = roots.iter().any(|id| id.to_hex() == root);
        assert_eq!(kept, unreadable);
    }
}

pub(super) async fn install_notes(kernel: &Kernel, dir: &Path) -> String {
    std::fs::create_dir_all(dir.join(".claude-plugin")).unwrap();
    std::fs::write(
        dir.join(".claude-plugin/plugin.json"),
        r#"{"name":"notes"}"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("fleet-extension.toml"),
        "api='0.1'\ngrants=['tools','ui.session_panel']",
    )
    .unwrap();
    std::fs::write(dir.join("extension.wasm"), b"\0asm\x0d\0\x01\0").unwrap();
    kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: dir.to_owned(),
            root: None,
        })
        .await
        .unwrap()
        .0
        .root
}

pub(super) fn notes_patch(digest: &str, mode: &str) -> PluginPatch {
    serde_json::from_value(serde_json::json!({
        "extensions":[{"op":"enable","id":"notes","digest":digest,
            "grants":["tools","ui.session_panel"],"mode":mode}]
    }))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approval_project_scope() {
    use fleet_daemon::test_support::selection_project;
    let rig = rig().await;
    let kernel = &rig.kernel;
    let digest = install_notes(kernel, &rig.cwd.join("notes")).await;
    let service = &kernel.deps.plugins;
    let first = selection_project(kernel).await.unwrap();
    let other = selection_project(kernel).await.unwrap();
    let mut patch = notes_patch(&digest, "declared");
    patch.enable.push("notes".into());
    let saved = service
        .change_project_selection(first, SelectionChange::Patch(patch))
        .await
        .unwrap();
    let copied = service
        .change_project_selection(other, SelectionChange::Replace(saved.selection))
        .await
        .unwrap();
    assert!(copied.selection.consent("notes").is_none());
    assert!(copied.selection.is_enabled("notes"));
}

async fn approvals(kernel: &Kernel, person: &RequestCtx) -> fleet_core::plugins::ApprovalPage {
    let request = fleet_protocol::RequestBody::ListExtensionApprovals { after: None };
    let fleet_protocol::ResponseBody::ExtensionApprovals(page) =
        kernel.handle(person, request).await.unwrap()
    else {
        panic!()
    };
    page
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approval_switch_on() {
    use fleet_core::plugins::{ApprovalAction, ApprovalPage};
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    use fleet_protocol::RequestBody as Request;
    let rig = rig().await;
    let kernel = &rig.kernel;
    let digest = install_notes(kernel, &rig.cwd.join("notes")).await;
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;
    let mut request = rig.req("fake", Some(vec![]), &[]);
    request.title = Some("Notes \u{202e}editor".into());
    request.permission_mode = Some(fleet_core::model::PermissionMode::Plan);
    let session = kernel.sessions.create(&person, request).await.unwrap().id;
    let mut agent = person.clone();
    agent.caller = Caller::Session(SessionCaller {
        session: Some(session),
        harness: None,
        evidence: Evidence::Tree,
    });
    let patch = notes_patch(&digest, "declared");
    let enable = Request::UpdateSessionPlugins { session, patch };
    kernel.handle(&person, enable).await.unwrap();
    let toggle = |enabled_plugins| Request::SetSessionPlugins {
        session,
        enabled_plugins,
        disabled_skills: vec![],
        mcp_servers: None,
    };
    let start = fleet_core::Timestamp::now();
    let on = toggle(vec!["notes".into()]);
    kernel.handle(&agent, on.clone()).await.unwrap();
    let page = approvals(kernel, &person).await;
    assert_eq!(page.unseen, 1);
    let row = &page.rows[0];
    assert!(row.enabled && row.scope_label.contains("Notes editor"));
    assert_eq!(row.requester.as_deref(), Some("Notes editor"));
    let stamp = &row.approval.stamp;
    assert!(stamp.changed_at.unwrap() >= start);
    assert_eq!(stamp.changed_by.as_deref(), Some("session"));
    assert_eq!(stamp.session, Some(session));
    let edit = |action| Request::EditExtensionApproval {
        key: row.key.clone(),
        action,
    };
    let mark = edit(ApprovalAction::Seen);
    kernel.handle(&person, mark).await.unwrap();
    let seen = approvals(kernel, &person).await;
    assert_eq!((seen.unseen, seen.rows.len()), (0, 1));
    kernel.handle(&agent, toggle(vec![])).await.unwrap();
    let ApprovalPage { mut rows, .. } = approvals(kernel, &person).await;
    let off = rows.pop().expect("the off approval must still be listed");
    assert!(!off.enabled);
    kernel.handle(&agent, on).await.unwrap();
    for action in [ApprovalAction::Seen, ApprovalAction::Disable] {
        let key = off.key.clone();
        let request = Request::EditExtensionApproval { key, action };
        assert_eq!(
            kernel.handle(&person, request).await.unwrap_err().code,
            ErrorCode::Conflict
        );
    }
    let mut saved = approvals(kernel, &person).await;
    assert_eq!(saved.unseen, 1);
    let mark = Request::EditExtensionApproval {
        key: saved.rows[0].key.clone(),
        action: ApprovalAction::Seen,
    };
    kernel.handle(&person, mark).await.unwrap();
    saved.rows[0].approval.stamp.seen = true;
    saved.unseen = 0;
    kernel.shutdown().await;
    let reopened = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        rig.config.clone(),
        registry(&rig.log, &Options::default()),
        Supervisor::new(),
    )
    .await
    .unwrap();
    assert_eq!(approvals(&reopened, &person).await, saved);
    check_approval_pages(&reopened, &person, session).await;
    let title = format!("\"Notes editor\" {session}");
    assert_eq!(row.to_string().matches(&title).count(), 2);
}

async fn check_approval_pages(kernel: &Kernel, person: &RequestCtx, session: SessionId) {
    use fleet_core::plugins::ApprovalScope;
    use fleet_protocol::RequestBody::{ListExtensionApprovals as List, SetSessionPlugins};
    use fleet_protocol::{Codec, Frame, MAX_FRAME_LEN, Response, ResponseBody, ServerMessage};
    use fleet_store::{SelectionScope, WriteCmd};
    let mut source = kernel.sessions.get(session).await.unwrap();
    let plugins = &kernel.deps.plugins;
    let record = plugins.session_selection(session).await.unwrap().unwrap();
    let store = &kernel.deps.store;
    source.title = "x".repeat(140_000).into();
    let project = fleet_daemon::test_support::selection_project(kernel)
        .await
        .unwrap();
    let mut switches = Vec::new();
    for index in 0..31 {
        let mut copy = source.clone();
        copy.id = SessionId::new();
        copy.root = copy.id;
        if index < 2 {
            copy.project_id = (index == 0).then_some(project);
        }
        let scope = SelectionScope::Session(copy.id);
        switches.push(scope);
        store.write(WriteCmd::UpsertSession(copy)).await.unwrap();
        let record = record.clone();
        let write = WriteCmd::PutPluginSelection { scope, record };
        store.write(write).await.unwrap();
    }
    for title in ["x", "\u{1f332}"] {
        source.title = title.repeat(140_000).into();
        let write = WriteCmd::UpsertSession(source.clone());
        store.write(write).await.unwrap();
        let page = approvals(kernel, person).await;
        let wire = serde_json::to_value(&page).unwrap();
        assert_eq!(wire["session_totals"], serde_json::json!([32, 0]));
        let count = page.rows.len();
        let more = page.next.is_some();
        let body = ResponseBody::ExtensionApprovals(page);
        let reply = ServerMessage::Response(Response::ok(u64::MAX, body));
        for codec in [Codec::MessagePack, Codec::Json] {
            assert!(Frame::encode_message(codec, &reply).unwrap().payload.len() < MAX_FRAME_LEN);
        }
        assert!(count > 0);
        assert_eq!(more, title != "x");
        assert_eq!(count < 32, more);
    }
    source.title = "Before".into();
    let before = WriteCmd::UpsertSession(source.clone());
    store.write(before).await.unwrap();
    let mut off = record.clone();
    off.selection.enabled.clear();
    let put = |scope, record| store.write(WriteCmd::PutPluginSelection { scope, record });
    let owner = SelectionScope::Project(project);
    put(switches[1], off.clone()).await.unwrap();
    put(owner, record.clone()).await.unwrap();
    let first = approvals(kernel, person).await;
    assert_eq!(first.rows.len(), 32);
    assert_eq!(first.session_totals, Some((31, 1)));
    let mut other = person.clone();
    other.conn = 1;
    assert!(approvals(kernel, &other).await.next.is_some());
    let ordinary = SetSessionPlugins {
        session,
        enabled_plugins: record.selection.enabled.clone(),
        disabled_skills: vec![],
        mcp_servers: None,
    };
    let reply = tokio::time::timeout(WAIT, kernel.handle(person, ordinary)).await;
    reply.unwrap().unwrap();
    off.selection.extensions[0].stamp.pending_from = Some(project);
    put(switches[0], off).await.unwrap();
    put(switches[1], record.clone()).await.unwrap();
    source.title = "After".into();
    store.write(WriteCmd::UpsertSession(source)).await.unwrap();
    let legacy: (Option<fleet_core::Timestamp>, ApprovalScope, String) =
        serde_json::from_value(serde_json::to_value(first.next).unwrap()).unwrap();
    let after = serde_json::from_value(serde_json::to_value(legacy).unwrap()).unwrap();
    let request = List { after };
    let foreign = kernel.handle(&other, request.clone()).await.unwrap_err();
    assert_eq!(foreign.code, ErrorCode::Conflict);
    assert!(foreign.message.contains("list is no longer open"));
    let read = async |request| match kernel.handle(person, request).await.unwrap() {
        ResponseBody::ExtensionApprovals(page) => page,
        _ => panic!(),
    };
    let last = read(request.clone()).await;
    assert!(last.next.is_none());
    assert_eq!(last.session_totals, first.session_totals);
    assert_eq!(last.unseen, first.unseen);
    assert_eq!(last.rows.len(), 1);
    assert_eq!(last.rows[0].key.scope, ApprovalScope::Project(project));
    assert_eq!(last.rows[0].session_copies.as_deref(), Some("1 on, 0 off"));
    assert_eq!(last.rows[0].requester.as_deref(), Some("Before"));
    let replay = kernel.handle(person, request).await.unwrap_err();
    assert_eq!(replay.code, ErrorCode::Conflict);
    let fresh = approvals(kernel, person).await;
    let last = read(List { after: fresh.next }).await;
    assert_eq!(
        last.rows[0].session_copies.as_deref(),
        Some("0 on, 1 off (1 pending)")
    );
    assert_eq!(last.rows[0].requester.as_deref(), Some("After"));
    let mut stale = record.clone();
    stale.selection.extensions[0].stale = true;
    for scope in &switches[..6] {
        put(*scope, stale.clone()).await.unwrap();
    }
    let page = approvals(kernel, person).await;
    assert_eq!(page.stale_count, Some(6));
    let wire = serde_json::to_value(&page).unwrap();
    assert_eq!(wire["stale_labels"].as_array().unwrap().len(), 5);
    assert!(page.stale_notice().unwrap().contains("1 more"));
    let mut oversized = record;
    oversized.selection.extensions[0].stamp.origin = Some("x".repeat(65_536).into());
    put(owner, oversized).await.unwrap();
    let request = List { after: None };
    let error = kernel.handle(person, request).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::ResourceExhausted);
    assert!(error.message.contains("65536 bytes per row"));
    assert!(error.message.contains("--disable-extension"));
    assert!(error.message.contains("fleet plugin rm"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consent_scope() {
    use fleet_core::plugins::{ApprovalAction, ApprovalScope};
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    use fleet_protocol::RequestBody as Request;
    use serde_json::json;

    let rig = rig().await;
    let kernel = &rig.kernel;
    let service = &kernel.deps.plugins;
    let digest = install_notes(kernel, &rig.cwd.join("notes")).await;
    let mut person = RequestCtx::internal();
    person.caller = fleet_daemon::ctx::Caller::Person;
    git(&rig.cwd, &["init", "-q", "-b", "main"]);
    git(&rig.cwd, &["commit", "--allow-empty", "-qm", "initial"]);
    let source = ProjectSource::Local {
        path: rig.cwd.clone(),
    };
    let project = kernel
        .projects
        .add(&person, None, source, None)
        .await
        .unwrap()
        .id;
    let worktree = kernel
        .worktrees
        .create(&person, project, None, None, None)
        .await
        .unwrap()
        .worktree;
    let mut req = rig.req("fake", None, &[]);
    req.worktree = Some(worktree.id);
    req.cwd = None;
    let source = kernel.sessions.create(&person, req.clone()).await.unwrap();
    let session = source.id;
    let mode = |selection: PluginSelection| {
        json!(selection.consent("notes").map(|item| item.mode.as_str()))
    };
    let ordinary = PluginPatch {
        enable: vec!["notes".into()],
        ..Default::default()
    };
    assert!(mode(rig.patch(session, ordinary).await.selection).is_null());
    let enable = Request::UpdateSessionPlugins {
        session,
        patch: notes_patch(&digest, "tools_only"),
    };
    kernel.handle(&person, enable).await.unwrap();
    let replace = |enabled_plugins| Request::SetSessionPlugins {
        session,
        enabled_plugins,
        disabled_skills: vec![],
        mcp_servers: None,
    };
    for names in [vec![], vec!["notes".into()]] {
        kernel.handle(&person, replace(names)).await.unwrap();
        assert_eq!(mode(rig.info(session).await.selection), "tools_only");
    }
    let project_patch = |mode| Request::UpdateProjectPlugins {
        project,
        patch: notes_patch(&digest, mode),
    };
    kernel
        .handle(&person, project_patch("declared"))
        .await
        .unwrap();
    let stored = service.project_selection(project).await.unwrap();
    let set = |selection| Request::SetProjectPlugins {
        project,
        selection,
        mcp_servers: None,
    };
    kernel
        .handle(&person, set(rig.info(session).await.selection))
        .await
        .unwrap();
    kernel
        .handle(&person, set(PluginSelection::none()))
        .await
        .unwrap();
    assert_eq!(
        service.project_selection(project).await.unwrap().selection,
        stored.selection
    );
    let duplicate = json!({"op":"disable","id":"notes"});
    let mixed = Request::UpdateSessionPlugins {
        session,
        patch: serde_json::from_value(json!({
            "disable":["notes"], "extensions":[duplicate,duplicate]
        }))
        .unwrap(),
    };
    assert!(kernel.handle(&person, mixed).await.is_err());
    assert!(rig.info(session).await.selection.is_enabled("notes"));
    req.permission_mode = Some(fleet_core::model::PermissionMode::Plan);
    let inherited = kernel.sessions.create(&person, req.clone()).await.unwrap();
    let initial = rig.info(inherited.id).await;
    assert_eq!(initial.generation, 0);
    assert_eq!(initial.selection.enabled.len(), 0);
    assert_eq!(mode(initial.selection), "declared");
    req.plugins = Some(vec![]);
    let empty = kernel.sessions.create(&person, req).await.unwrap();
    assert_eq!(mode(rig.info(empty.id).await.selection), "declared");
    let mut cwd_only = rig.req("fake", None, &[]);
    cwd_only.cwd = Some(worktree.path.join("nested"));
    std::fs::create_dir(worktree.path.join("nested")).unwrap();
    let outside = kernel.sessions.create(&person, cwd_only).await.unwrap();
    assert_eq!(outside.checkout, Some(worktree.id));
    assert!(outside.project_id.is_none());
    assert!(mode(rig.info(outside.id).await.selection).is_null());
    let (settled, release) = kernel.sessions.turn_idle_pause().arm(session);
    rig.send(session).await.unwrap();
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    release.send(()).unwrap();
    let (admitted, release) = kernel.sessions.fork_admitted_pause().arm(session);
    let (copied, publish) = kernel.sessions.fork_copy_pause().arm(session);
    let fork = kernel.sessions.fork(&person, session);
    let change = async {
        tokio::time::timeout(WAIT, admitted).await.unwrap().unwrap();
        kernel
            .handle(&person, project_patch("panel_only"))
            .await
            .unwrap();
        release.send(()).unwrap();
        tokio::time::timeout(WAIT, copied).await.unwrap().unwrap();
        publish.send(()).unwrap();
    };
    let (fork, ()) = tokio::join!(fork, change);
    let fork = rig.info(fork.unwrap().id).await.selection;
    assert!(fork.is_enabled("notes"));
    assert_eq!(mode(fork), "panel_only");
    kernel.sessions.park(session).await.unwrap();
    let (settled, release) = kernel.sessions.turn_idle_pause().arm(session);
    rig.turn(session).await;
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    release.send(()).unwrap();
    assert_eq!(mode(rig.info(session).await.selection), "tools_only");
    assert_eq!(mode(rig.info(inherited.id).await.selection), "declared");
    let stale_review = Request::UpdateProjectPlugins {
        project,
        patch: notes_patch(&"0".repeat(64), "tools_only"),
    };
    assert!(kernel.handle(&person, stale_review).await.is_err());
    assert_eq!(
        mode(service.project_selection(project).await.unwrap().selection),
        "panel_only"
    );
    for pause in [
        kernel.sessions.fork_copy_pause(),
        kernel.sessions.fork_held_pause(),
    ] {
        kernel
            .handle(&person, project_patch("panel_only"))
            .await
            .unwrap();
        let rows = approvals(kernel, &person).await.rows;
        let project_row = |row: &fleet_core::plugins::ApprovalRow| {
            row.key.scope == ApprovalScope::Project(project)
        };
        let default = rows.into_iter().find(project_row).unwrap();
        assert!(!default.enabled && default.to_string().contains("off"));
        let key = default.key;
        let action = ApprovalAction::Disable;
        let request = Request::EditExtensionApproval { key, action };
        let (held, resume) = pause.arm(session);
        let mut pending = Box::pin(kernel.sessions.fork(&person, session));
        tokio::select! {
            biased;
            result = &mut pending => panic!("fork ended before pause: {:?}", result.map(|child| child.id)),
            reached = tokio::time::timeout(WAIT, held) =>
                reached.expect("fork pause timed out: fork still pending").unwrap(),
        }
        let result = kernel.handle(&person, request).await.unwrap();
        resume.send(()).unwrap();
        let child = rig.info(pending.await.unwrap().id).await.selection;
        assert!(child.is_enabled("notes"));
        assert!(child.consent("notes").is_none());
        let fleet_protocol::ResponseBody::ExtensionApprovalEdited(message) = result else {
            panic!()
        };
        assert!(
            message.contains("2 on, 2 off") && message.contains("fleet plugin approvals"),
            "{message}"
        );
        let rows = approvals(kernel, &person).await.rows;
        assert_eq!(rows.len(), 4);
        assert_eq!(rows.iter().filter(|row| row.enabled).count(), 2);
    }
    let rows = approvals(kernel, &person).await.rows;
    let session = inherited.id;
    let scope = ApprovalScope::Session(session);
    let copy = rows.into_iter().find(|row| row.key.scope == scope).unwrap();
    let key = copy.key;
    let action = ApprovalAction::Disable;
    let disable = Request::EditExtensionApproval { key, action };
    kernel.handle(&person, disable).await.unwrap();
    let mut agent = person.clone();
    agent.caller = Caller::Session(SessionCaller {
        session: Some(session),
        harness: None,
        evidence: Evidence::Tree,
    });
    let patch = serde_json::from_value(json!({"enable":["notes"]})).unwrap();
    let on = Request::UpdateSessionPlugins { session, patch };
    kernel.handle(&agent, on).await.unwrap();
    let selection = rig.info(session).await.selection;
    assert!(selection.is_enabled("notes") && selection.consent("notes").is_none());
    kernel.handle(&person, set(stored.selection)).await.unwrap();
    assert!(mode(service.project_selection(project).await.unwrap().selection).is_null());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_start_from_the_project_default_unless_overridden() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let source = root.join("src");
    std::fs::create_dir_all(&source).unwrap();
    git(&source, &["init", "-q", "-b", "main"]);
    std::fs::write(source.join("README"), "hello\n").unwrap();
    git(&source, &["add", "."]);
    git(&source, &["commit", "-q", "-m", "initial"]);

    let log = Log::default();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(root.join("fleet")),
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        registry(&log, &Options::default()),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let ctx = RequestCtx::internal();
    let project = kernel
        .projects
        .add(&ctx, None, ProjectSource::Local { path: source }, None)
        .await
        .unwrap();
    let worktree = kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await
        .unwrap();
    kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: codeword_dir("claude"),
            root: None,
        })
        .await
        .unwrap();

    // Unknown plugins are refused; known ones stored.
    let err = kernel
        .deps
        .plugins
        .change_project_selection(project.id, SelectionChange::Replace(sel(&["nope"], &[])))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    let record = kernel
        .deps
        .plugins
        .change_project_selection(
            project.id,
            SelectionChange::Patch(PluginPatch {
                enable: vec![CODEWORD.into()],
                disable_skills: vec![SkillRef::new(CODEWORD, "codeword-alpha")],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        record.selection,
        sel(&[CODEWORD], &["fleet-codeword:codeword-alpha"])
    );

    let create = |plugins: Option<Vec<&str>>, off: Vec<SkillRef>| CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some("fake".into()),
        },
        worktree: Some(worktree.worktree.id),
        cwd: None,
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        reasoning_effort: None,
        plugins: plugins.map(|p| p.into_iter().map(Into::into).collect()),
        mcp_servers: None,
        disabled_skills: off,
        initial_prompt: None,
    };
    // Inherits the default, skill choices included.
    let inherit = kernel
        .sessions
        .create(&ctx, create(None, vec![]))
        .await
        .unwrap();
    assert_eq!(
        kernel.sessions.plugins(inherit.id).await.unwrap().selection,
        sel(&[CODEWORD], &["fleet-codeword:codeword-alpha"])
    );
    // `disabled_skills` alone adds to the inherited choices.
    let more = kernel
        .sessions
        .create(
            &ctx,
            create(None, vec![SkillRef::new(CODEWORD, "codeword-beta")]),
        )
        .await
        .unwrap();
    assert_eq!(
        kernel.sessions.plugins(more.id).await.unwrap().selection,
        sel(
            &[CODEWORD],
            &[
                "fleet-codeword:codeword-alpha",
                "fleet-codeword:codeword-beta"
            ]
        )
    );
    // An explicit list replaces the default plugins and its skill choices.
    let none = kernel
        .sessions
        .create(&ctx, create(Some(vec![]), vec![]))
        .await
        .unwrap();
    assert_eq!(
        kernel.sessions.plugins(none.id).await.unwrap().selection,
        PluginSelection::none()
    );
    let own = kernel
        .sessions
        .create(&ctx, create(Some(vec![CODEWORD]), vec![]))
        .await
        .unwrap();
    assert_eq!(
        kernel.sessions.plugins(own.id).await.unwrap().selection,
        sel(&[CODEWORD], &[])
    );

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
    kernel.deps.mcp_servers.put(server, None).await.unwrap();
    let defaults = kernel
        .deps
        .plugins
        .change_project_selection(
            project.id,
            SelectionChange::Patch(PluginPatch {
                enable_mcp: vec!["docs".into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    assert_eq!(defaults.selection.mcp_servers, ["docs"]);
    let nested = worktree.worktree.path.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let mut by_cwd = create(None, vec![]);
    by_cwd.worktree = None;
    by_cwd.cwd = Some(nested);
    let sessions = &kernel.sessions;
    let root = sessions.create(&ctx, by_cwd.clone()).await.unwrap();
    let child = sessions.create_child(&ctx, root.id, by_cwd).await.unwrap();
    for session in [root, child] {
        assert!(session.project_id.is_none() && session.worktree_id.is_none());
        assert_eq!(session.checkout, Some(worktree.worktree.id));
        let info = sessions.plugins(session.id).await.unwrap();
        assert_eq!(info.selection.mcp_servers.len(), 0);
        assert_eq!(info.selection, record.selection);
    }

    // Existing sessions are not touched by a later default change.
    kernel
        .deps
        .plugins
        .change_project_selection(
            project.id,
            SelectionChange::Replace(PluginSelection::none()),
        )
        .await
        .unwrap();
    assert_eq!(
        kernel.sessions.plugins(inherit.id).await.unwrap().selection,
        sel(&[CODEWORD], &["fleet-codeword:codeword-alpha"])
    );
    assert_eq!(
        kernel
            .deps
            .plugins
            .project_selection(ProjectId::new())
            .await
            .unwrap()
            .selection,
        PluginSelection::none()
    );
    let opens = log.opens();
    assert_eq!(
        names(&opens[0].view),
        [
            "fleet-codeword:codeword-beta",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma"
        ]
    );
}

// ---- settle at the boundary ----------------------------------------------------

#[tokio::test]
async fn claude_reads_additions_during_reload_and_reopens_for_replacements() {
    let rig = rig_with(Options {
        kind: HarnessKind::Claude,
        ..Options::default()
    })
    .await;
    rig.add("claude").await;
    let mut req = rig.req("fake", Some(vec![CODEWORD]), &[]);
    req.harness = HarnessRef::new(HarnessKind::Claude);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let add = PluginPatch {
        enable: vec!["fleet-tools".into()],
        ..PluginPatch::default()
    };
    rig.patch(session.id, add.clone()).await;
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec!["fleet-tools".into()],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    assert_eq!(rig.log.0.lock().during_apply.len(), 0);

    rig.patch(session.id, add).await;
    rig.turn(session.id).await;
    let turns = rig.log.turns();
    assert!(turns[1].view.len() > turns[0].view.len());
    assert_eq!(rig.log.0.lock().during_apply[0], turns[1].view);

    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    assert_eq!(rig.log.0.lock().during_apply.len(), 1);
    assert!(rig.log.opens()[1].resumed);
    assert!(!names(&rig.log.turns()[2].view).contains(&"fleet-codeword:codeword-beta"));
}

#[tokio::test]
async fn a_claude_skill_path_outlives_its_process() {
    let rig = rig_with(Options {
        kind: HarnessKind::Claude,
        ..Options::default()
    })
    .await;
    let source = fleet_plugins_ref(&rig.add("claude").await);
    let (sessions, store) = (&rig.kernel.sessions, rig.kernel.deps.plugins.store());
    let mut req = rig.req("fake", Some(vec![CODEWORD]), &[]);
    req.harness = HarnessRef::new(HarnessKind::Claude);
    let created = sessions.create(&RequestCtx::internal(), req).await;
    let id = created.unwrap().id;
    let first = rig.log.opens()[0].roots.clone();
    let loaded = effective_roots(&rig, store, &source)[0];
    assert_eq!(store.pins(&loaded).unwrap().len(), 1);
    sessions.park(id).await.unwrap();
    let start = Instant::now();
    while !store.pins(&loaded).unwrap().is_empty() {
        assert!(start.elapsed() < WAIT, "the old pin stays");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let skill = first[0].join("skills/codeword-alpha/SKILL.md");
    assert!(skill.is_file(), "the chat still names this path");
    rig.turn(id).await;
    assert_eq!(rig.log.opens()[1].roots, first, "same path after resume");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_toggle_while_idle_applies_right_before_the_next_turn() {
    let rig = rig().await;
    rig.add("claude").await;
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    let mut sub = rig.subscribe();
    assert_eq!(names(&rig.log.opens()[0].view), ALL);

    // Switch a skill off while idle: stored and announced at once, applied later.
    let info = rig
        .patch(
            session.id,
            PluginPatch {
                disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
                ..PluginPatch::default()
            },
        )
        .await;
    assert!(info.pending);
    assert_eq!(info.generation, 1);
    assert!(
        rig.log.applies().is_empty(),
        "nothing is applied between turns"
    );
    let announced = until(&mut sub, |b| matches!(b, EventBody::SessionPlugins(_))).await;
    let EventBody::SessionPlugins(event) = announced.last().unwrap() else {
        unreachable!()
    };
    assert!(event.pending && event.generation == 1);

    rig.turn(session.id).await;
    let applies = rig.log.applies();
    assert_eq!(applies.len(), 1, "applied exactly once, at the boundary");
    assert_eq!(
        names(&view_of(&applies[0].set.roots)),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma"
        ]
    );
    // The turn started with the new view.
    let turns = rig.log.turns();
    assert_eq!(
        names(&turns[0].view),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma"
        ]
    );
    assert!(!rig.info(session.id).await.pending);
    // The stable path the harness knows is the same link, now re-pointed.
    assert_eq!(applies[0].set.roots, rig.log.opens()[0].roots);

    // Another turn changes nothing.
    rig.turn(session.id).await;
    assert_eq!(rig.log.applies().len(), 1);

    // Switch the whole plugin off, then back on: the link is stubbed, then restored.
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec![CODEWORD.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    assert_eq!(rig.log.turns().last().unwrap().view, Vec::<String>::new());
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec![CODEWORD.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    assert_eq!(
        names(&rig.log.turns().last().unwrap().view),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma"
        ],
        "the skill choice survived switching the plugin off and on"
    );
    assert_eq!(rig.log.opens().len(), 1, "never restarted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_toggle_while_a_turn_runs_applies_after_it_ends() {
    let rig = rig().await;
    rig.add("claude").await;
    let session = rig.create_slow(Some(vec![CODEWORD]), &[]).await;
    let link = rig.log.opens()[0].roots[0].clone();

    rig.send(session.id).await.unwrap();
    rig.wait_running(session.id).await;
    let info = rig
        .patch(
            session.id,
            PluginPatch {
                disable_skills: vec![SkillRef::new(CODEWORD, "codeword-alpha")],
                ..PluginPatch::default()
            },
        )
        .await;
    assert!(info.pending);
    // Mid-turn: neither applied nor visible on disk.
    assert!(rig.log.applies().is_empty());
    assert!(
        view_of(std::slice::from_ref(&link)).contains(&"fleet-codeword:codeword-alpha".to_owned()),
        "the running turn keeps its skills"
    );
    // A second turn cannot start while one runs.
    let err = rig.send(session.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(rig.log.applies().is_empty());

    rig.wait_idle(session.id).await;
    assert!(
        rig.info(session.id).await.pending,
        "ending a turn does not apply it by itself"
    );
    rig.turn(session.id).await;
    assert_eq!(rig.log.applies().len(), 1);
    assert!(!rig.info(session.id).await.pending);
    let turns = rig.log.turns();
    assert!(
        turns[0]
            .view
            .contains(&"fleet-codeword:codeword-alpha".to_owned())
    );
    assert!(
        !turns[1]
            .view
            .contains(&"fleet-codeword:codeword-alpha".to_owned())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_harness_that_cannot_switch_in_place_is_restarted_and_resumed() {
    let rig = rig_with(Options {
        switch: Switch::Restart,
        ..Options::default()
    })
    .await;
    // Read the subscription for the install notice, or if an open count is incorrect.
    let mut sub = rig.subscribe();
    rig.add("claude").await;
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    rig.turn(session.id).await;
    let opens = rig.log.opens();
    assert_eq!(opens.len(), 1, "{}", opens_report(&opens, &mut sub));
    rig.log.0.lock().install += 1;

    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    assert!(rig.info(session.id).await.pending);
    rig.turn(session.id).await;

    let opens = rig.log.opens();
    assert_eq!(
        opens.len(),
        2,
        "park + resume{}",
        opens_report(&opens, &mut sub)
    );
    assert!(
        opens[1].resumed,
        "resumed from the same native conversation"
    );
    assert_eq!(
        names(&opens[1].view),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma"
        ]
    );
    assert_ne!(opens[0].fingerprint, opens[1].fingerprint);
    assert!(rig.log.applies().is_empty());
    let info = rig.info(session.id).await;
    assert!(!info.pending, "{info:?}");
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
    // The reopen starts the current install, so the send gives no install warning.
    assert_eq!(count_notices(&mut sub, "harness_install_stale"), 0);
    // The turn that triggered the restart ran on the new harness.
    assert_eq!(
        names(&rig.log.turns().last().unwrap().view),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-cmd",
            "fleet-codeword:codeword-gamma"
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_send_restarts_an_idle_session_with_a_pending_plugin_update() {
    use fleet_protocol::SessionStateKind;
    use fleet_protocol::request::SendOptions;

    let rig = rig_with(Options {
        switch: Switch::Restart,
        ..Options::default()
    })
    .await;
    let source = rig.cwd.join("plugin");
    copy_tree(&codeword_dir("claude"), &source);
    let catalog = &rig.kernel.deps.plugins;
    catalog.add(path_source(&source)).await.unwrap();
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    rig.turn(session.id).await;

    for (index, (conditional, steer)) in
        [(true, false), (true, true), (false, false), (false, true)]
            .into_iter()
            .enumerate()
    {
        append(&source.join("skills/codeword-alpha/SKILL.md"), "\nMore.\n");
        let (update, change) = catalog.update(CODEWORD).await.unwrap();
        assert!(update.changed);
        rig.kernel
            .sessions
            .plugins_catalog_changed(change.affected_sessions)
            .await;
        assert!(rig.info(session.id).await.pending);
        assert_eq!(rig.state(session.id).await, SessionState::Idle);

        let turn = rig
            .kernel
            .sessions
            .send_turn_with_options(
                &RequestCtx::internal(),
                session.id,
                TurnInput::text("use the updated plugin"),
                SendOptions {
                    if_state: conditional.then(|| vec![SessionStateKind::Idle]),
                    steer,
                },
                None,
            )
            .await
            .expect("the idle send must apply the pending plugin update");
        turn_ended(&rig.kernel, session.id, turn).await;
        rig.wait_idle(session.id).await;

        let opens = rig.log.opens();
        assert_eq!(opens.len(), index + 2);
        assert!(opens[index + 1].resumed);
        assert_ne!(opens[index].fingerprint, opens[index + 1].fingerprint);
        assert_eq!(rig.log.turns().len(), index + 2);
        assert!(!rig.info(session.id).await.pending);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_send_restarts_an_idle_session_with_a_pending_model() {
    pending_settings_restart(Some("fake-deep"), None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_send_restarts_an_idle_session_with_a_pending_effort() {
    pending_settings_restart(None, Some("high")).await;
}

async fn pending_settings_restart(model: Option<&str>, effort: Option<&str>) {
    use fleet_core::Change;
    use fleet_protocol::SessionStateKind;
    use fleet_protocol::request::SendOptions;

    let rig = rig().await;
    let session = rig.create(None, &[]).await;
    rig.turn(session.id).await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            model.map_or(Change::Keep, |value| Change::Set(value.into())),
            effort.map_or(Change::Keep, |value| Change::Set(value.into())),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(rig.log.opens().len(), 1);
    assert_eq!(rig.state(session.id).await, SessionState::Idle);

    let turn = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("use the updated setting"),
            SendOptions {
                if_state: Some(vec![SessionStateKind::Idle]),
                steer: false,
            },
            None,
        )
        .await
        .expect("the idle send must apply the pending setting");
    turn_ended(&rig.kernel, session.id, turn).await;
    rig.wait_idle(session.id).await;
    let opens = rig.log.opens();
    assert_eq!(opens.len(), 2);
    assert!(opens[1].resumed);
    assert_eq!(opens[1].model.as_deref(), model);
    assert_eq!(opens[1].effort.as_deref(), effort);
    assert_eq!(rig.log.turns().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_session_resumes_with_the_current_selection() {
    let rig = rig().await;
    rig.add("claude").await;
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-cmd")],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    let opens = rig.log.opens();
    assert_eq!(opens.len(), 2);
    assert_eq!(
        names(&opens[1].view),
        [
            "fleet-codeword:codeword-alpha",
            "fleet-codeword:codeword-beta",
            "fleet-codeword:codeword-gamma"
        ]
    );
    assert!(!rig.info(session.id).await.pending);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enabling_a_plugin_on_a_session_that_started_without_one_adds_its_link() {
    use std::os::unix::fs::MetadataExt as _;

    let rig = rig().await;
    rig.add("claude").await;
    let session = rig.create(Some(vec![]), &[]).await;
    assert_eq!(rig.log.opens()[0].roots, Vec::<PathBuf>::new());
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec![CODEWORD.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    let applies = rig.log.applies();
    assert_eq!(applies.len(), 1);
    assert_eq!(applies[0].set.roots.len(), 1);
    assert_eq!(names(&rig.log.turns()[0].view), ALL);

    // One more plugin does not touch the link that is there.
    let link = &applies[0].set.roots[0];
    let original = link.symlink_metadata().unwrap().ino();
    let add = PluginPatch {
        enable: vec!["fleet-tools".into()],
        ..PluginPatch::default()
    };
    rig.patch(session.id, add).await;
    rig.turn(session.id).await;
    assert_eq!(rig.log.applies()[1].set.roots.len(), 2);
    assert_eq!(link.symlink_metadata().unwrap().ino(), original);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_harness_without_plugin_support_keeps_the_selection_and_says_so() {
    let rig = rig_with(Options {
        plugins: false,
        ..Options::default()
    })
    .await;
    rig.add("claude").await;
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    assert!(rig.log.opens()[0].roots.is_empty(), "nothing is injected");
    let info = rig.info(session.id).await;
    assert!(!info.supported);
    assert_eq!(info.selection, sel(&[CODEWORD], &[]));

    let mut sub = rig.subscribe();
    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.send(session.id).await.unwrap();
    let events = until(&mut sub, |b| notice_code(b) == Some("plugins_unsupported")).await;
    assert!(
        events
            .iter()
            .any(|b| notice_code(b) == Some("plugins_unsupported"))
    );
    rig.wait_idle(session.id).await;
    assert!(!rig.info(session.id).await.pending, "nothing left to apply");
}

// ---- projection per harness ---------------------------------------------------

fn assert_native_command(root: &Path) {
    assert!(root.join("commands/codeword-cmd.md").is_file());
    assert!(!root.join("skills/codeword-cmd").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claude_layout_plugin_enabled_on_a_codex_session_is_projected_to_codex_roots() {
    let rig = rig_with(Options {
        kind: HarnessKind::Codex,
        ..Options::default()
    })
    .await;
    rig.add("claude").await;
    let mut req = rig.req(
        "fake",
        Some(vec![CODEWORD]),
        &["fleet-codeword:codeword-beta"],
    );
    req.harness.kind = HarnessKind::Codex;
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let open = rig.log.opens().pop().unwrap();
    assert_eq!(open.roots.len(), 1);
    let root = &open.roots[0];
    // A content-addressed root (no link): the Codex adapter takes its name as the capability id.
    assert!(
        root.starts_with(rig.home.join("plugins/roots")),
        "{}",
        root.display()
    );
    assert!(root.join(".codex-plugin/plugin.json").is_file());
    assert!(root.join("skills/codeword-alpha/SKILL.md").is_file());
    assert!(!root.join("commands/codeword-cmd.md").exists());
    let command = std::fs::read_to_string(root.join("skills/codeword-cmd/SKILL.md")).unwrap();
    assert!(command.contains("DELTA-5150"));
    assert!(!command.contains("only through explicit"));
    assert!(!root.join("skills/codeword-beta").exists());
    assert!(!root.join(".mcp.json").exists());
    assert!(open.fingerprint.is_some());
    let _ = session;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plugin_mcp_servers_are_run_through_the_spec_with_the_root_substituted_and_no_secret_in_harness_visible_roots()
 {
    let rig = rig().await;
    let entry = rig.add("claude").await;
    let stored_root = rig.home.join("plugins/roots").join(&entry.root);
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    let open = rig.log.opens().pop().unwrap();
    assert_eq!(open.mcp.len(), 1);
    let server = &open.mcp[0];
    assert_eq!(server.name, "plugin-fleet-codeword--codeword-mcp");
    let McpTransport::Stdio { command, args, env } = &server.transport else {
        panic!("stdio expected");
    };
    // `${CLAUDE_PLUGIN_ROOT}` is the plugin as authored (the catalog's stored
    // root), so it does not move when skills are switched on and off.
    assert!(
        command.starts_with(stored_root.to_str().unwrap()),
        "{command}"
    );
    assert!(command.ends_with("/bin/codeword-mcp.sh"));
    assert_eq!(args, &["--serve"]);
    assert_eq!(
        env,
        &[(
            "CODEWORD_TOKEN".to_owned(),
            "s3cr3t-token-do-not-leak".to_owned()
        )]
    );
    // The catalog keeps a verbatim copy of the source (inside the 0700 data
    // root, read only by the daemon); every root a harness can see — and the
    // link farm that points at them — is secret-free.
    let stored = rig.home.join("plugins/roots").join(&entry.root);
    let mut stack = vec![rig.home.join("plugins")];
    let mut scanned = 0;
    while let Some(dir) = stack.pop() {
        for item in std::fs::read_dir(&dir).unwrap().flatten() {
            let path = item.path();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            if path == stored
                || path.starts_with(rig.home.join("plugins/live")) && meta.is_symlink()
            {
                continue;
            }
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                scanned += 1;
                let text = std::fs::read_to_string(&path).unwrap_or_default();
                assert!(!text.contains("s3cr3t"), "secret in {}", path.display());
            }
        }
    }
    assert!(scanned > 0, "the effective root was scanned");
    assert!(open.fingerprint.is_some());

    // A skill toggle leaves the MCP set (and so the in-place switch) alone.
    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    let applies = rig.log.applies();
    assert_eq!(applies.len(), 1, "switched in place");
    assert_eq!(applies[0].set.mcp_servers, open.mcp);
    assert_ne!(Some(applies[0].set.fingerprint.clone()), open.fingerprint);
}

// ---- pins and gc ----------------------------------------------------------------

#[tokio::test]
async fn default_gc_keeps_recent_and_pinned_roots() {
    use fleet_plugins::{FileMap, FileMapExt as _};
    use std::time::SystemTime;

    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let store = plugins.store();
    let now = SystemTime::now();
    let cases = [
        ("recent", 2, false),
        ("expired", 25, false),
        ("pinned", 25, true),
    ];
    let [recent, expired, pinned] = cases.map(|(name, hours, pinned)| {
        let mut files = FileMap::new();
        files
            .insert_text(
                ".claude-plugin/plugin.json",
                format!("{{\"name\":\"{name}\"}}"),
            )
            .unwrap();
        let root = if pinned {
            store.ingest_map_pinned(&files, "test-owner").unwrap()
        } else {
            store.ingest_map(&files).unwrap()
        };
        std::fs::File::open(store.root_path(&root))
            .unwrap()
            .set_modified(now - Duration::from_hours(hours))
            .unwrap();
        root
    });

    plugins.gc().await.unwrap();
    assert!(store.contains(&recent), "the 2-hour-old root must stay");
    assert!(!store.contains(&expired), "GC must collect the old root");
    assert!(store.contains(&pinned), "the pinned root must stay");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_switch_keeps_the_running_harness_links_and_pins() {
    for switch in [Switch::Deferred, Switch::Failed] {
        check_unaccepted_switch(switch).await;
    }
}

async fn check_unaccepted_switch(switch: Switch) {
    let rig = rig_with(Options {
        switch,
        ..Options::default()
    })
    .await;
    let source = fleet_plugins_ref(&rig.add("claude").await);
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    let opened = &rig.log.opens()[0];
    let original = opened.roots[0].canonicalize().unwrap();
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec!["fleet-tools".into()],
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    assert!(rig.info(session.id).await.pending);
    assert_eq!(rig.log.0.lock().during_apply[0], opened.view);
    assert_eq!(rig.log.turns()[0].view, opened.view);
    assert!(!opened.roots[0].with_file_name("fleet-tools").is_symlink());
    let plugins = &rig.kernel.deps.plugins;
    plugins.gc_older_than(Duration::ZERO).await.unwrap();
    assert_eq!(opened.roots[0].canonicalize().unwrap(), original);
    assert_eq!(effective_roots(&rig, plugins.store(), &source).len(), 1);
}

#[tokio::test]
async fn a_reload_timeout_requires_resume_before_dispatch() {
    for blocked in [false, true] {
        let rig = rig_with(Options {
            switch: Switch::Timeout,
            ..Options::default()
        })
        .await;
        let source = fleet_plugins_ref(&rig.add("claude").await);
        let session = rig.create(Some(vec![CODEWORD]), &[]).await;
        rig.turn(session.id).await;
        rig.patch(
            session.id,
            PluginPatch {
                disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
                ..PluginPatch::default()
            },
        )
        .await;
        if blocked {
            rig.log.0.lock().park_blocked = true;
            for _ in 0..2 {
                let error = rig.send(session.id).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::Conflict);
                assert!(error.message.contains("stop and resume"), "{error}");
            }
            assert_eq!(rig.log.turns().len(), 1);
            assert!(rig.info(session.id).await.pending);
            let plugins = &rig.kernel.deps.plugins;
            plugins.gc_older_than(Duration::ZERO).await.unwrap();
            assert_eq!(effective_roots(&rig, plugins.store(), &source).len(), 2);
            let opened = &rig.log.opens()[0];
            assert_eq!(view_of(&opened.roots), opened.view);
            rig.log.0.lock().park_blocked = false;
        }
        rig.turn(session.id).await;
        let opens = rig.log.opens();
        assert_eq!(opens.len(), 2);
        assert!(opens[1].resumed);
        assert_ne!(opens[0].view, opens[1].view);
        assert_eq!(rig.log.0.lock().during_apply.len(), 1);
        assert_eq!(rig.log.0.lock().during_apply[0], opens[0].view);
        assert_eq!(rig.log.turns().len(), 2);
        assert_eq!(rig.log.turns()[1].view, opens[1].view);
        assert!(!rig.info(session.id).await.pending);
    }
}

#[tokio::test]
async fn a_partial_link_publish_keeps_both_roots_and_refuses_the_turn() {
    let rig = rig().await;
    let source = fleet_plugins_ref(&rig.add("claude").await);
    let request = rig.req("fake:resume=0", Some(vec![CODEWORD]), &[]);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let link = &rig.log.opens()[0].roots[0];
    std::fs::create_dir(link.with_file_name("fleet-tools")).unwrap();
    rig.patch(
        session.id,
        PluginPatch {
            enable: vec!["fleet-tools".into()],
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    for _ in 0..2 {
        let error = rig.send(session.id).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Conflict);
        assert!(error.message.contains("new session"), "{error}");
    }
    assert_eq!(rig.log.applies().len(), 1);
    assert_eq!(rig.log.turns().len(), 0);
    let plugins = &rig.kernel.deps.plugins;
    plugins.gc_older_than(Duration::ZERO).await.unwrap();
    assert!(link.is_dir());
    assert_eq!(effective_roots(&rig, plugins.store(), &source).len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_pins_its_effective_roots_releases_them_on_change_and_stop_and_gc_collects() {
    let rig = rig().await;
    let entry = rig.add("claude").await;
    let store = rig.kernel.deps.plugins.store().clone();
    let source = fleet_plugins_ref(&entry);

    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    let first = effective_roots(&rig, &store, &source);
    assert_eq!(first.len(), 1, "one effective root besides the stored one");
    assert_eq!(store.pins(&first[0]).unwrap().len(), 1);
    let owner = store.pins(&first[0]).unwrap().pop().unwrap();
    assert!(
        owner.starts_with(&format!("session:{}", session.id)),
        "{owner}"
    );

    // A change pins the new root and releases the old one at the boundary.
    rig.patch(
        session.id,
        PluginPatch {
            disable_skills: vec![SkillRef::new(CODEWORD, "codeword-beta")],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    let all = effective_roots(&rig, &store, &source);
    assert_eq!(all.len(), 2);
    let pinned: Vec<_> = all
        .iter()
        .filter(|r| !store.pins(r).unwrap().is_empty())
        .collect();
    assert_eq!(pinned.len(), 1, "only the current root is pinned");
    assert_eq!(store.pins(&first[0]).unwrap(), Vec::<String>::new());

    // GC (any age) collects the unpinned effective root, never the catalog's.
    let report = rig
        .kernel
        .deps
        .plugins
        .gc_older_than(Duration::ZERO)
        .await
        .unwrap();
    assert!(report.removed.contains(&first[0].id()), "{report:?}");
    assert!(store.contains(&source));
    assert!(store.contains(pinned[0]));

    // Stopping the session releases its pin; the link directory goes away too.
    let live_dir = rig.home.join("plugins/live");
    assert!(std::fs::read_dir(&live_dir).unwrap().count() >= 1);
    rig.kernel.sessions.stop(session.id).await.unwrap();
    let start = Instant::now();
    while !store.pins(pinned[0]).unwrap().is_empty()
        || std::fs::read_dir(&live_dir).unwrap().count() > 0
    {
        assert!(
            start.elapsed() < WAIT,
            "pin or link directory outlived the session"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let report = rig
        .kernel
        .deps
        .plugins
        .gc_older_than(Duration::ZERO)
        .await
        .unwrap();
    assert!(report.removed.contains(&pinned[0].id()));
    assert!(
        store.contains(&source),
        "the catalog pin keeps the stored root"
    );
}

fn fleet_plugins_ref(entry: &PluginEntry) -> fleet_plugins::PluginRef {
    let mut layouts = fleet_plugins::LayoutSet::EMPTY;
    for l in &entry.layouts {
        layouts = layouts.with(match l {
            fleet_core::plugins::PluginLayoutKind::Claude => fleet_plugins::Layout::Claude,
            fleet_core::plugins::PluginLayoutKind::Codex => fleet_plugins::Layout::Codex,
            fleet_core::plugins::PluginLayoutKind::Source => fleet_plugins::Layout::Source,
        });
    }
    if entry.agy_layout {
        layouts = layouts.with(fleet_plugins::Layout::Agy);
    }
    fleet_plugins::PluginRef::from_parts(entry.root.parse().unwrap(), layouts)
}

/// Published roots other than the catalog's stored one.
fn effective_roots(
    rig: &Rig,
    store: &fleet_plugins::PluginStore,
    source: &fleet_plugins::PluginRef,
) -> Vec<fleet_plugins::PluginRef> {
    let _ = rig;
    store
        .list()
        .unwrap()
        .into_iter()
        .filter(|id| *id != source.id())
        .filter_map(|id| {
            let files = fleet_plugins::read_dir(
                &store.base().join("roots").join(id.to_hex()),
                &fleet_plugins::ReadDirOptions::default(),
            )
            .unwrap();
            (fleet_plugins::Plugin::detect(&files).unwrap().manifest.name == CODEWORD).then(|| {
                fleet_plugins::PluginRef::from_parts(id, fleet_plugins::detect_layouts(&files))
            })
        })
        .collect()
}

// ---- catalog changes ----------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_a_plugin_scrubs_selections_and_replacing_it_marks_sessions_pending() {
    let rig = rig().await;
    rig.add("claude").await;
    let session = rig
        .create(Some(vec![CODEWORD]), &["fleet-codeword:codeword-beta"])
        .await;
    assert!(!rig.info(session.id).await.pending);

    // Re-adding changed content: same selection, new root -> pending until the next turn.
    let (_, change) = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: codeword_dir("source"),
            root: None,
        })
        .await
        .unwrap();
    assert_eq!(change.affected_sessions, [session.id]);
    rig.kernel
        .sessions
        .plugins_catalog_changed(change.affected_sessions)
        .await;
    assert!(rig.info(session.id).await.pending);
    rig.turn(session.id).await;
    assert!(!rig.info(session.id).await.pending);
    assert_eq!(rig.log.applies().len(), 1);

    // Removing it takes it out of the selection (and bumps the generation).
    let change = rig.kernel.deps.plugins.remove(CODEWORD).await.unwrap();
    assert_eq!(change.affected_sessions, [session.id]);
    rig.kernel
        .sessions
        .plugins_catalog_changed(change.affected_sessions)
        .await;
    let info = rig.info(session.id).await;
    assert_eq!(info.selection, PluginSelection::none());
    assert!(info.pending);
    rig.turn(session.id).await;
    assert_eq!(rig.log.turns().last().unwrap().view, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_selections_are_refused_without_touching_the_session() {
    let rig = rig().await;
    rig.add("claude").await;
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;
    for patch in [
        PluginPatch {
            enable: vec!["ghost".into()],
            ..PluginPatch::default()
        },
        PluginPatch {
            disable_skills: vec![SkillRef::new(CODEWORD, "no-such-skill")],
            ..PluginPatch::default()
        },
        PluginPatch {
            disable_skills: vec![SkillRef::new("ghost", "x")],
            ..PluginPatch::default()
        },
    ] {
        let err = rig
            .kernel
            .sessions
            .change_plugins(session.id, SelectionChange::Patch(patch))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    }
    let err = rig
        .kernel
        .sessions
        .change_plugins(
            SessionId::new(),
            SelectionChange::Patch(PluginPatch::default()),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    let info = rig.info(session.id).await;
    assert_eq!(info.generation, 0);
    assert!(!info.pending);
    // A no-op patch does not move the generation either.
    let same = rig
        .patch(
            session.id,
            PluginPatch {
                enable: vec![CODEWORD.into()],
                ..PluginPatch::default()
            },
        )
        .await;
    assert_eq!(same.generation, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_wire_requests_reach_the_same_state() {
    use fleet_protocol::request::RequestBody as R;
    use fleet_protocol::response::ResponseBody as S;
    let rig = rig().await;
    let ctx = RequestCtx::internal();
    let S::Plugin(entry) = rig
        .kernel
        .handle(
            &ctx,
            R::AddPlugin {
                source: PluginSource::Path {
                    path: codeword_dir("codex"),
                    root: None,
                },
            },
        )
        .await
        .unwrap()
    else {
        panic!("plugin expected");
    };
    assert_eq!(entry.name, CODEWORD);
    let S::Plugins(list) = rig.kernel.handle(&ctx, R::ListPlugins).await.unwrap() else {
        panic!("plugins expected");
    };
    assert_eq!(list.len(), 2);
    let session = rig.create(Some(vec![]), &[]).await;
    let S::SessionPlugins(info) = rig
        .kernel
        .handle(
            &ctx,
            R::SetSessionPlugins {
                mcp_servers: None,
                session: session.id,
                enabled_plugins: vec![CODEWORD.into()],
                disabled_skills: vec![SkillRef::new(CODEWORD, "codeword-alpha")],
            },
        )
        .await
        .unwrap()
    else {
        panic!("session plugins expected");
    };
    assert!(info.pending);
    let S::SessionDetail(detail) = rig
        .kernel
        .handle(&ctx, R::GetSessionDetail { id: session.id })
        .await
        .unwrap()
    else {
        panic!("detail expected");
    };
    assert_eq!(
        detail.plugins.unwrap().selection,
        sel(&[CODEWORD], &["fleet-codeword:codeword-alpha"])
    );
    let err = rig
        .kernel
        .handle(
            &ctx,
            R::GetProjectPlugins {
                project: ProjectId::new(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    assert!(matches!(
        rig.kernel
            .handle(
                &ctx,
                R::RemovePlugin {
                    delete_lists: false,
                    name: CODEWORD.into()
                }
            )
            .await
            .unwrap(),
        S::Ok
    ));
}

// ---- management: preview, filtered add, update, usage -------------------------

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn append(path: &Path, text: &str) {
    let mut body = std::fs::read_to_string(path).unwrap();
    body.push_str(text);
    std::fs::write(path, body).unwrap();
}

fn commit_all(repo: &Path, message: &str) {
    git(repo, &["add", "."]);
    git(repo, &["commit", "-q", "-m", message]);
}

/// Turns `dir` into a repository with one commit on `main`.
fn init_repo(dir: &Path) {
    git(dir, &["init", "-q", "-b", "main"]);
    commit_all(dir, "initial");
}

fn file_url(dir: &Path) -> String {
    format!("file://{}", dir.display())
}

fn repo_source(dir: &Path, subdir: Option<&str>) -> PluginSource {
    PluginSource::Git {
        url: file_url(dir),
        rev: None,
        subdir: subdir.map(Into::into),
    }
}

fn path_source(dir: &Path) -> PluginSource {
    PluginSource::Path {
        path: dir.to_path_buf(),
        root: None,
    }
}

/// `(name, effect)` of every previewed plugin.
fn effects(preview: &MarketplacePreview) -> Vec<(&str, CatalogEffect)> {
    preview
        .plugins
        .iter()
        .map(|p| (p.name.as_str(), p.effect))
        .collect()
}

/// Scratch clones left behind under the plugin store (there should be none
/// once a request has finished).
fn scratch_clones(rig: &Rig) -> Vec<String> {
    let tmp = rig.kernel.deps.plugins.store().base().join("tmp");
    std::fs::read_dir(tmp)
        .map(|entries| {
            entries
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("clone-"))
                .collect()
        })
        .unwrap_or_default()
}

async fn external_catalog_names(rig: &Rig) -> Vec<String> {
    rig.kernel
        .deps
        .plugins
        .list()
        .await
        .unwrap()
        .into_iter()
        .filter(|e| !e.builtin)
        .map(|e| e.name.to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marketplace_preview_stores_nothing_and_reports_its_effect_on_the_catalog() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let market = fixtures().join("agent-plugins").canonicalize().unwrap();
    let roots_before = plugins.store().list().unwrap();

    let preview = plugins
        .preview_marketplace(path_source(&market))
        .await
        .unwrap();
    assert_eq!(
        effects(&preview),
        [
            ("ud-canopy-data", CatalogEffect::New),
            ("ud-internal-mcps", CatalogEffect::New),
            ("ud-perf", CatalogEffect::New),
        ]
    );
    assert!(preview.skipped.is_empty() && !preview.truncated);
    let perf = &preview.plugins[2];
    assert_eq!(perf.version.as_deref(), Some("1.0.1"));
    assert_eq!(perf.inventory.skills.len(), 1);
    assert_eq!(perf.inventory.commands.len(), 1);
    assert_eq!(perf.inventory.agents.len(), 1);
    // The source is what `add_marketplace` would record: the plugin's own
    // directory, below the marketplace root (checked again on update).
    assert_eq!(
        perf.source,
        PluginSource::Path {
            path: market.join("plugins/ud-perf"),
            root: Some(market.clone()),
        }
    );
    // A preview is read-only: no catalog entry, no published root.
    assert_eq!(plugins.list().await.unwrap().len(), 1);
    assert_eq!(plugins.store().list().unwrap(), roots_before);

    // After adding one plugin the preview calls it unchanged, and its
    // inventory agrees with the entry.
    let (entry, _) = plugins
        .add(path_source(&market.join("plugins/ud-perf")))
        .await
        .unwrap();
    let roots_after_add = plugins.store().list().unwrap();
    let preview = plugins
        .preview_marketplace(path_source(&market))
        .await
        .unwrap();
    assert_eq!(
        effects(&preview),
        [
            ("ud-canopy-data", CatalogEffect::New),
            ("ud-internal-mcps", CatalogEffect::New),
            ("ud-perf", CatalogEffect::Unchanged),
        ]
    );
    assert_eq!(preview.plugins[2].inventory, entry.inventory);
    assert_eq!(plugins.store().list().unwrap(), roots_after_add);

    // A modified copy replaces; a directory that is not a plugin is skipped
    // with the reason `add` would give.
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let copy = root.join("market");
    copy_tree(&market, &copy);
    append(
        &copy.join("plugins/ud-perf/skills/react-memory-patterns/SKILL.md"),
        "\nOne more rule.\n",
    );
    let broken = copy.join("plugins/broken");
    std::fs::create_dir_all(&broken).unwrap();
    std::fs::write(
        broken.join("plugin.yaml"),
        "name: \"not a valid name\"\nversion: 1.0.0\n",
    )
    .unwrap();
    let preview = plugins
        .preview_marketplace(path_source(&copy))
        .await
        .unwrap();
    assert_eq!(
        effects(&preview),
        [
            ("ud-canopy-data", CatalogEffect::New),
            ("ud-internal-mcps", CatalogEffect::New),
            ("ud-perf", CatalogEffect::Replaces),
        ]
    );
    assert_eq!(preview.skipped.len(), 1, "{:?}", preview.skipped);
    assert_eq!(preview.skipped[0].path, "plugins/broken");
    assert!(
        preview.skipped[0].reason.contains("not a valid name"),
        "{}",
        preview.skipped[0].reason
    );
    assert_eq!(
        plugins.get("ud-perf").await.unwrap().root,
        entry.root,
        "the catalog entry is untouched"
    );

    // Nothing to preview is the error `add_marketplace` gives.
    let empty = root.join("empty");
    std::fs::create_dir_all(&empty).unwrap();
    let err = plugins
        .preview_marketplace(path_source(&empty))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.message.contains("no plugins found"), "{err}");
    let err = plugins
        .preview_marketplace(path_source(&root.join("missing")))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marketplace_adds_a_chosen_subset_or_nothing() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let market = fixtures().join("agent-plugins");
    let roots_before = plugins.store().list().unwrap();

    // One unknown name: nothing is added, nothing is published, and the
    // message names what is missing and what the marketplace has.
    let err = plugins
        .add_marketplace(
            path_source(&market),
            &["ud-perf".into(), "ghost".into(), "phantom".into()],
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(
        err.message.contains("`ghost`") && err.message.contains("`phantom`"),
        "{err}"
    );
    assert!(
        !err.message.contains("`ud-perf`"),
        "a found name is not reported missing: {err}"
    );
    assert!(err.message.contains("ud-internal-mcps"), "{err}");
    assert_eq!(external_catalog_names(&rig).await.len(), 0);
    assert_eq!(plugins.store().list().unwrap(), roots_before);

    // A subset, in the marketplace's order, whatever order it was asked in.
    let (added, _) = plugins
        .add_marketplace(
            path_source(&market),
            &["ud-perf".into(), "ud-canopy-data".into(), "ud-perf".into()],
        )
        .await
        .unwrap();
    let names: Vec<&str> = added.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, ["ud-canopy-data", "ud-perf"]);
    assert_eq!(
        external_catalog_names(&rig).await,
        ["ud-canopy-data", "ud-perf"]
    );

    // No filter still adds everything (the third one now).
    let (added, _) = plugins
        .add_marketplace(path_source(&market), &[])
        .await
        .unwrap();
    assert_eq!(added.len(), 3);
    assert_eq!(external_catalog_names(&rig).await.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn updating_rereads_the_recorded_source_and_marks_sessions_only_when_it_changed() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let source_parent = root.join("actual");
    let alias = root.join("alias");
    copy_tree(&codeword_dir("claude"), &source_parent.join("plug"));
    std::os::unix::fs::symlink(&source_parent, &alias).unwrap();
    let dir = alias.join("plug");
    let (entry, _) = plugins.add(path_source(&dir)).await.unwrap();
    let session = rig.create(Some(vec![CODEWORD]), &[]).await;

    // Nothing changed: same content, no session is touched.
    let (update, change) = plugins.update(CODEWORD).await.unwrap();
    assert!(!update.changed);
    assert_eq!(update.plugin.root, entry.root);
    assert_eq!(change.affected_sessions.len(), 0);
    assert!(!rig.info(session.id).await.pending);

    // The source changed: new content, the session that enabled it is marked.
    append(&dir.join("skills/codeword-alpha/SKILL.md"), "\nMore.\n");
    let (update, change) = plugins.update(CODEWORD).await.unwrap();
    assert!(update.changed);
    assert_ne!(update.plugin.root, entry.root);
    assert_eq!(change.affected_sessions, [session.id]);
    assert_eq!(
        plugins.get(CODEWORD).await.unwrap().root,
        update.plugin.root
    );
    rig.kernel
        .sessions
        .plugins_catalog_changed(change.affected_sessions)
        .await;
    assert!(rig.info(session.id).await.pending);

    // The source now provides another plugin: refused, the entry is kept.
    let manifest = dir.join(".claude-plugin/plugin.json");
    let original = std::fs::read_to_string(&manifest).unwrap();
    std::fs::write(&manifest, original.replace(CODEWORD, "renamed-plugin")).unwrap();
    let err = plugins.update(CODEWORD).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(
        err.message.contains("renamed-plugin") && err.message.contains(CODEWORD),
        "{err}"
    );
    assert_eq!(external_catalog_names(&rig).await, [CODEWORD]);
    assert_eq!(
        plugins.get(CODEWORD).await.unwrap().root,
        update.plugin.root
    );

    // The source is gone: the error says which plugin and what failed.
    std::fs::remove_dir_all(&dir).unwrap();
    let err = plugins.update(CODEWORD).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(
        err.message
            .starts_with(&format!("could not update plugin `{CODEWORD}`")),
        "{err}"
    );

    // Unknown plugins are not found.
    let err = plugins.update("ghost").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_extension_after_catalog_update() {
    let rig = rig().await;
    let (updated, inventory) = update_with_refused_extension(&rig).await;
    let catalog = &rig.kernel.deps.plugins;
    let entry = catalog.get(CODEWORD).await.unwrap();
    assert_eq!(entry, updated);
    assert_refused_extension(&rig.kernel, &entry, &inventory);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_extension_after_daemon_restart() {
    let rig = rig().await;
    let (updated, inventory) = update_with_refused_extension(&rig).await;
    rig.kernel.shutdown().await;
    std::fs::write(rig.cwd.join("plugin/fleet-extension.toml"), "api='0.1'").unwrap();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        rig.config.clone(),
        registry(&rig.log, &Options::default()),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let entry = kernel.deps.plugins.get(CODEWORD).await.unwrap();
    assert_eq!(entry.root, updated.root);
    assert_refused_extension(&kernel, &entry, &inventory);
    kernel.shutdown().await;
}

async fn update_with_refused_extension(rig: &Rig) -> (PluginEntry, PluginInventory) {
    let source = rig.cwd.join("plugin");
    copy_tree(&codeword_dir("claude"), &source);
    let manifest = source.join("fleet-extension.toml");
    std::fs::write(&manifest, "api='0.1'").unwrap();
    std::fs::write(source.join("extension.wasm"), b"\0asm\x0d\0\x01\0").unwrap();
    let catalog = &rig.kernel.deps.plugins;
    let (mut initial, _) = catalog.add(path_source(&source)).await.unwrap();
    assert!(initial.inventory.extension.take().unwrap().executable);
    std::fs::write(manifest, "api='0.2'").unwrap();
    let (updated, _) = catalog.update(CODEWORD).await.unwrap();
    assert!(updated.changed);
    (updated.plugin, initial.inventory)
}

fn assert_refused_extension(kernel: &Kernel, entry: &PluginEntry, inventory: &PluginInventory) {
    assert_eq!(
        entry.warnings,
        ["extension ignored [unsupported_api]: Expected extension API 0.1."]
    );
    assert_eq!(&entry.inventory, inventory);
    let root = fleet_plugins_ref(entry);
    let files = kernel.deps.plugins.store().read_root(&root).unwrap();
    assert!(!files.contains_key("fleet-extension.toml"));
    assert!(!files.contains_key("extension.wasm"));
    assert!(files.contains_key("skills/codeword-alpha/SKILL.md"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_counts_the_projects_and_sessions_that_enable_each_plugin() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    rig.add("claude").await;
    for name in ["ud-perf", "ud-canopy-data"] {
        plugins
            .add(path_source(
                &fixtures().join("agent-plugins/plugins").join(name),
            ))
            .await
            .unwrap();
    }
    let live = |id: SessionId| rig.kernel.sessions.is_live(id);
    assert!(
        plugins.usage(live).await.unwrap().is_empty(),
        "nothing selects anything yet"
    );

    let on = rig.create(Some(vec![CODEWORD]), &[]).await;
    let skills = rig
        .create(Some(vec![CODEWORD]), &["fleet-codeword:codeword-beta"])
        .await;
    // Only a switched-off skill of a plugin that is not enabled: no usage.
    rig.create(Some(vec![]), &["fleet-codeword:codeword-beta"])
        .await;
    let p1 = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    let p2 = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    for (project, enabled) in [(p1, vec![CODEWORD]), (p2, vec![CODEWORD, "ud-perf"])] {
        plugins
            .change_project_selection(
                project,
                SelectionChange::Replace(sel(&enabled, &["fleet-codeword:codeword-alpha"])),
            )
            .await
            .unwrap();
    }

    let usage = plugins.usage(live).await.unwrap();
    let listed: Vec<&str> = usage.iter().map(|u| u.plugin.as_str()).collect();
    assert_eq!(
        listed,
        [CODEWORD, "ud-perf"],
        "sorted by name; ud-canopy-data is selected nowhere"
    );
    let mut projects = vec![p1, p2];
    projects.sort_unstable();
    let mut sessions = vec![on.id, skills.id];
    sessions.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(usage[0].projects, projects);
    assert_eq!(usage[0].sessions, sessions, "newest first");
    assert_eq!(usage[0].sessions_total, 2);
    assert_eq!(usage[0].sessions_live, 2);
    assert!(usage[0].is_used());
    assert_eq!(usage[1].projects, [p2]);
    assert_eq!(usage[1].sessions.len(), 0);
    assert_eq!(usage[1].sessions_total, 0);

    // A stopped session still counts, but no longer as live.
    rig.kernel.sessions.stop(skills.id).await.unwrap();
    let start = Instant::now();
    while rig.kernel.sessions.is_live(skills.id) {
        assert!(
            start.elapsed() < WAIT,
            "the session never left the live set"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let usage = plugins.usage(live).await.unwrap();
    assert_eq!(usage[0].sessions_total, 2);
    assert_eq!(usage[0].sessions_live, 1);

    // Ids are bounded, the total is not.
    let mut all = sessions.clone();
    for _ in 0..(MAX_USAGE_SESSIONS + 6) {
        let id = SessionId::new();
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::PutPluginSelection {
                scope: fleet_store::SelectionScope::Session(id),
                record: SelectionRecord {
                    selection: sel(&[CODEWORD], &[]),
                    generation: 0,
                },
            })
            .await
            .unwrap();
        all.push(id);
    }
    all.sort_unstable_by(|a, b| b.cmp(a));
    let usage = plugins.usage(live).await.unwrap();
    assert_eq!(usage[0].sessions.len(), MAX_USAGE_SESSIONS);
    assert_eq!(usage[0].sessions_total as usize, all.len());
    assert_eq!(usage[0].sessions, all[..MAX_USAGE_SESSIONS]);
    assert_eq!(usage[0].sessions_live, 1);

    // Removing a plugin takes it out of every usage (ud-perf is still
    // enabled by the second project).
    plugins.remove(CODEWORD).await.unwrap();
    let usage = plugins.usage(live).await.unwrap();
    assert_eq!(
        usage.iter().map(|u| u.plugin.as_str()).collect::<Vec<_>>(),
        ["ud-perf"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repository_sources_are_added_updated_and_leave_no_clone_behind() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();

    // A repository whose root is the plugin.
    let repo = root.join("repo");
    copy_tree(&codeword_dir("claude"), &repo);
    init_repo(&repo);
    let source = repo_source(&repo, None);
    let (entry, _) = plugins.add(source.clone()).await.unwrap();
    assert_eq!(entry.name, CODEWORD);
    assert_eq!(entry.source, source, "the recorded source is the one given");
    assert_eq!(entry.inventory.skills.len(), 3);

    // Nothing new upstream.
    let (update, change) = plugins.update(CODEWORD).await.unwrap();
    assert!(!update.changed && change.affected_sessions.is_empty());

    // A new commit upstream.
    append(&repo.join("skills/codeword-beta/SKILL.md"), "\nMore.\n");
    commit_all(&repo, "tweak beta");
    let (update, _) = plugins.update(CODEWORD).await.unwrap();
    assert!(update.changed);
    assert_ne!(update.plugin.root, entry.root);

    // The same repository pinned to a branch lands on the same content.
    let pinned = PluginSource::Git {
        url: file_url(&repo),
        rev: Some("main".into()),
        subdir: None,
    };
    let (again, _) = plugins.add(pinned.clone()).await.unwrap();
    assert_eq!(again.root, update.plugin.root);
    assert_eq!(again.source, pinned);

    // A revision that does not exist, and a sub-directory that escapes the
    // clone, are refused with a message that does not show the scratch path.
    let err = plugins
        .add(PluginSource::Git {
            url: file_url(&repo),
            rev: Some("no-such-branch".into()),
            subdir: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.message.starts_with("cloning file://"), "{err}");
    assert!(err.message.contains("no-such-branch"), "{err}");
    assert!(!err.message.contains("clone-"), "{err}");
    let err = plugins
        .add(repo_source(&repo, Some("../elsewhere")))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.message.contains("relative path"), "{err}");

    // A directory that is not a plugin is named by its place in the
    // repository, not by the scratch clone.
    let err = plugins
        .add(repo_source(&repo, Some("skills")))
        .await
        .unwrap_err();
    assert!(err.message.contains("`skills`"), "{err}");
    assert!(!err.message.contains("clone-"), "{err}");

    assert!(
        scratch_clones(&rig).is_empty(),
        "{:?}",
        scratch_clones(&rig)
    );
}

/// A plugin from before the refusal: its stored address still goes to Git.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_does_not_refuse_a_stored_address_with_a_key() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let source = path_source(&codeword_dir("claude"));
    let (mut entry, _) = plugins.add(source).await.unwrap();
    entry.source = PluginSource::Git {
        url: "http://u:made-up-key@127.0.0.1:1/r".into(),
        rev: None,
        subdir: None,
    };
    let row = fleet_store::WriteCmd::UpsertPlugin(entry);
    rig.kernel.deps.store.write(row).await.unwrap();
    let text = plugins.update(CODEWORD).await.unwrap_err().message;
    let shown = "cloning http://***@127.0.0.1:1/r: ";
    assert!(text.contains(shown), "{text}");
    assert!(!text.contains("made-up-key"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marketplace_repository_is_previewed_added_and_updated_through_its_subdirectory() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();

    // The marketplace lives in `catalog/` of the repository.
    let repo = root.join("market");
    copy_tree(&fixtures().join("agent-plugins"), &repo.join("catalog"));
    std::fs::write(repo.join("README.md"), "a repository with a catalog\n").unwrap();
    init_repo(&repo);
    let source = repo_source(&repo, Some("catalog"));
    let roots_before = plugins.store().list().unwrap();

    let preview = plugins.preview_marketplace(source.clone()).await.unwrap();
    assert_eq!(
        effects(&preview),
        [
            ("ud-canopy-data", CatalogEffect::New),
            ("ud-internal-mcps", CatalogEffect::New),
            ("ud-perf", CatalogEffect::New),
        ]
    );
    // Each plugin is recorded under the marketplace's sub-directory joined
    // with its own.
    assert_eq!(
        preview.plugins[2].source,
        repo_source(&repo, Some("catalog/plugins/ud-perf"))
    );
    assert_eq!(plugins.store().list().unwrap(), roots_before);
    assert_eq!(external_catalog_names(&rig).await.len(), 0);

    let err = plugins
        .add_marketplace(source.clone(), &["ghost".into()])
        .await
        .unwrap_err();
    assert!(err.message.contains("`ghost`"), "{err}");
    assert_eq!(external_catalog_names(&rig).await.len(), 0);

    let (added, _) = plugins
        .add_marketplace(source.clone(), &["ud-perf".into()])
        .await
        .unwrap();
    assert_eq!(added.len(), 1);
    assert_eq!(
        added[0].source,
        repo_source(&repo, Some("catalog/plugins/ud-perf"))
    );

    // The recorded source is enough to update it later.
    let (update, _) = plugins.update("ud-perf").await.unwrap();
    assert!(!update.changed);
    append(
        &repo.join("catalog/plugins/ud-perf/skills/react-memory-patterns/SKILL.md"),
        "\nOne more rule.\n",
    );
    commit_all(&repo, "tweak ud-perf");
    let (update, _) = plugins.update("ud-perf").await.unwrap();
    assert!(update.changed);
    let preview = plugins.preview_marketplace(source).await.unwrap();
    assert_eq!(
        effects(&preview)[2],
        ("ud-perf", CatalogEffect::Unchanged),
        "the preview sees the updated entry"
    );

    // A plugin on its own, from the same repository.
    let (one, _) = plugins
        .add(repo_source(&repo, Some("catalog/plugins/ud-canopy-data")))
        .await
        .unwrap();
    assert_eq!(one.name, "ud-canopy-data");
    assert!(
        scratch_clones(&rig).is_empty(),
        "{:?}",
        scratch_clones(&rig)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_marketplace_catalog_update_rejects_a_redirected_source() {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let market = root.join("market");
    let dir = market.join("plugins/codeword");
    let skill = "skills/codeword-alpha/SKILL.md";
    copy_tree(&codeword_dir("claude"), &dir);
    std::fs::create_dir(market.join(".claude-plugin")).unwrap();
    std::fs::write(
        market.join(".claude-plugin/marketplace.json"),
        r#"{"plugins":[{"source":"./plugins/codeword"}]}"#,
    )
    .unwrap();

    let (added, _) = plugins
        .add_marketplace(path_source(&market), &[CODEWORD.into()])
        .await
        .unwrap();
    let [added] = added.as_slice() else {
        panic!("one marketplace plugin expected");
    };
    assert_eq!(
        added.source,
        PluginSource::Path {
            path: dir.clone(),
            root: Some(market.clone()),
        }
    );

    append(&dir.join(skill), "\nChanged in the marketplace.\n");
    let (update, _) = plugins.update(CODEWORD).await.unwrap();
    assert!(update.changed);
    assert_ne!(update.plugin.root, added.root);
    assert_eq!(plugins.get(CODEWORD).await.unwrap(), update.plugin);

    let mut legacy = update.plugin;
    legacy.source = path_source(&dir);
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertPlugin(legacy))
        .await
        .unwrap();
    let (update, _) = plugins.update(CODEWORD).await.unwrap();
    assert!(!update.changed);

    let outside = root.join("outside");
    copy_tree(&codeword_dir("claude"), &outside.join("codeword"));
    append(&outside.join("codeword").join(skill), "\nFrom outside.\n");
    std::fs::rename(market.join("plugins"), root.join("saved-plugins")).unwrap();
    std::os::unix::fs::symlink(&outside, market.join("plugins")).unwrap();
    let roots = plugins.store().list().unwrap();

    for (marketplace_root, message) in [(Some(market), "symlink"), (None, "re-add this plugin")] {
        let mut previous = update.plugin.clone();
        previous.source = PluginSource::Path {
            path: dir.clone(),
            root: marketplace_root,
        };
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertPlugin(previous.clone()))
            .await
            .unwrap();
        let error = plugins.update(CODEWORD).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        assert!(error.message.contains(message), "{error}");
        assert_eq!(plugins.get(CODEWORD).await.unwrap(), previous);
        assert_eq!(plugins.store().list().unwrap(), roots);
    }
}

async fn assert_marketplace_refresh_keeps_recorded_root(standalone: bool) {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let parent = root.join("original");
    let market = parent.join("market");
    let relative = if standalone { "" } else { "plugins/codeword" };
    copy_tree(&codeword_dir("claude"), &market.join(relative));
    if !standalone {
        std::fs::create_dir(market.join(".claude-plugin")).unwrap();
        std::fs::write(
            market.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[{"source":"./plugins/codeword"}]}"#,
        )
        .unwrap();
    }
    let (added, _) = plugins
        .add_marketplace(path_source(&market), &[])
        .await
        .unwrap();
    let [recorded] = added.as_slice() else {
        panic!("one marketplace plugin expected");
    };
    assert_eq!(
        recorded.source,
        PluginSource::Path {
            path: market.join(relative),
            root: Some(market.clone())
        }
    );
    let roots = plugins.store().list().unwrap();

    let replacement = root.join("replacement");
    let replacement_plugin = replacement.join("market").join(relative);
    copy_tree(&codeword_dir("claude"), &replacement_plugin);
    append(
        &replacement_plugin.join("skills/codeword-alpha/SKILL.md"),
        "\nUpdated fixture.\n",
    );
    std::fs::rename(&parent, root.join("saved")).unwrap();
    std::os::unix::fs::symlink(&replacement, &parent).unwrap();

    let error = plugins.update(CODEWORD).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(error.message.contains("re-add this plugin"), "{error}");
    assert_eq!(&plugins.get(CODEWORD).await.unwrap(), recorded);
    assert_eq!(plugins.store().list().unwrap(), roots);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn marketplace_refresh_keeps_recorded_root() {
    assert_marketplace_refresh_keeps_recorded_root(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_marketplace_refresh_keeps_recorded_root() {
    assert_marketplace_refresh_keeps_recorded_root(true).await;
}

async fn assert_legacy_catalog_update_suggests_readd(link: &str, target: &str) {
    let rig = rig().await;
    let plugins = &rig.kernel.deps.plugins;
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let fixture = root.join("fixture");
    copy_tree(&codeword_dir("claude"), &fixture);
    let (mut entry, _) = plugins.add(path_source(&fixture)).await.unwrap();
    entry.source = path_source(&root.join("plugins/codeword"));
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertPlugin(entry))
        .await
        .unwrap();

    let link = root.join(link);
    std::fs::create_dir_all(link.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(root.join(target), link).unwrap();

    let error = plugins.update(CODEWORD).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(
        error
            .message
            .ends_with("re-add this plugin from a verified source"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_catalog_update_suggests_readd_for_a_symlinked_directory() {
    assert_legacy_catalog_update_suggests_readd("plugins/codeword", "fixture").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_catalog_update_suggests_readd_for_a_dangling_ancestor_redirect() {
    assert_legacy_catalog_update_suggests_readd("plugins", "missing").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_management_requests_reach_the_same_state() {
    use fleet_protocol::request::RequestBody as R;
    use fleet_protocol::response::ResponseBody as S;
    let rig = rig().await;
    let ctx = RequestCtx::internal();
    let market = fixtures().join("agent-plugins");

    let S::MarketplacePreview(preview) = rig
        .kernel
        .handle(
            &ctx,
            R::PreviewMarketplace {
                source: path_source(&market),
            },
        )
        .await
        .unwrap()
    else {
        panic!("preview expected");
    };
    assert_eq!(preview.plugins.len(), 3);
    let S::Plugins(listed) = rig.kernel.handle(&ctx, R::ListPlugins).await.unwrap() else {
        panic!("plugins expected");
    };
    assert!(
        listed.len() == 1 && listed[0].builtin,
        "a preview adds nothing beyond the built-in"
    );

    let S::Plugins(added) = rig
        .kernel
        .handle(
            &ctx,
            R::AddMarketplace {
                source: path_source(&market),
                only: vec!["ud-perf".into()],
            },
        )
        .await
        .unwrap()
    else {
        panic!("plugins expected");
    };
    assert_eq!(added.len(), 1);
    assert_eq!(added[0].name, "ud-perf");

    let session = rig.create(Some(vec!["ud-perf"]), &[]).await;
    let S::PluginUsage(usage) = rig.kernel.handle(&ctx, R::ListPluginUsage).await.unwrap() else {
        panic!("usage expected");
    };
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].plugin, "ud-perf");
    assert_eq!(usage[0].sessions, [session.id]);
    assert_eq!((usage[0].sessions_total, usage[0].sessions_live), (1, 1));

    let S::PluginUpdated(update) = rig
        .kernel
        .handle(
            &ctx,
            R::UpdatePlugin {
                name: "ud-perf".into(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("update expected");
    };
    assert!(!update.changed);
    assert_eq!(update.plugin.name, "ud-perf");

    let err = rig
        .kernel
        .handle(
            &ctx,
            R::UpdatePlugin {
                name: "ghost".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    let err = rig
        .kernel
        .handle(
            &ctx,
            R::AddMarketplace {
                source: path_source(&market),
                only: vec!["ghost".into()],
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);

    // A client finds the new methods in the welcome manifest.
    let manifest = fleet_protocol::Manifest::current();
    for method in ["preview_marketplace", "update_plugin", "list_plugin_usage"] {
        assert!(manifest.serves_method(method), "{method}");
    }
}

// Built-in payload and opt-in behavior are a shipping contract, not a live harness test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn builtin_fleet_skills_are_verbatim_and_off_by_default() {
    let options = fleet_plugins::ReadDirOptions::default();
    let rig = rig().await;
    let entry = rig.kernel.deps.plugins.get("fleet-tools").await.unwrap();
    let root = rig.home.join("plugins/roots").join(&entry.root);
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../skills");
    for skill in ["fleet-cli", "fleet-mcp"] {
        let authored = fleet_plugins::read_dir(&source.join(skill), &options).unwrap();
        let shipped = fleet_plugins::read_dir(&root.join("skills").join(skill), &options).unwrap();
        assert_eq!(
            shipped, authored,
            "{skill} must ship byte for byte, including references"
        );
    }
    assert_eq!(entry.inventory.skills.len(), 2);
    for layout in [fleet_plugins::Layout::Claude, fleet_plugins::Layout::Codex] {
        let effective = fleet_plugins::build_effective(
            rig.kernel.deps.plugins.store(),
            &fleet_plugins_ref(&entry),
            layout,
            &std::collections::BTreeSet::new(),
        )
        .unwrap();
        let effective_root = rig.kernel.deps.plugins.store().root_path(&effective.plugin);
        for skill in ["fleet-cli", "fleet-mcp"] {
            assert_eq!(
                fleet_plugins::read_dir(&effective_root.join("skills").join(skill), &options)
                    .unwrap(),
                fleet_plugins::read_dir(&source.join(skill), &options).unwrap(),
                "{layout}: {skill}"
            );
        }
    }
    let session = rig.create(None, &[]).await;
    assert_eq!(
        rig.info(session.id).await.selection.enabled,
        Vec::<compact_str::CompactString>::new()
    );
    assert!(
        rig.log.opens()[0].roots.is_empty(),
        "built-ins require explicit selection"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_session_warns_once_and_keeps_its_process() {
    let rig = rig().await;
    let session = rig.create(None, &[]).await;
    rig.turn(session.id).await;
    rig.log.0.lock().install += 1;

    // No subscriber watches: the warning must stay in the transcript.
    rig.turn(session.id).await;
    rig.turn(session.id).await;
    assert_eq!((rig.log.opens().len(), rig.log.turns().len()), (1, 3));
    let page = fleet_protocol::page::PageRequest::first(100);
    let items = rig
        .kernel
        .sessions
        .transcript(session.id, page)
        .await
        .unwrap()
        .items;
    let stale = items.iter().filter(|item| {
        matches!(&item.body,
        fleet_core::event::ItemBody::Notice(notice) if notice.code == "harness_install_stale")
    });
    assert_eq!(stale.count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_to_an_idle_question_goes_through_on_a_stale_install() {
    use fleet_core::question::{Answer, Reply};
    let rig = rig().await;
    let session = rig.create(None, &[]).await;
    let ask = r#"!ask-async [{"id": "1", "prompt": "Go?", "input": {"kind": "text"}}]"#;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let turn = sessions
        .send_turn(&ctx, session.id, TurnInput::text(ask))
        .await;
    turn_ended(&rig.kernel, session.id, turn.unwrap()).await;
    rig.wait_idle(session.id).await;
    let request = sessions.detail(session.id).await.unwrap().pending_approvals[0].id;
    rig.log.0.lock().install += 1;
    let mut sub = rig.subscribe();
    let checks = rig.log.0.lock().install_checks;

    let answers = vec![Answer {
        question: "1".into(),
        reply: Reply::text("yes"),
    }];
    let decision = fleet_core::event::Decision::Answers { answers };
    let answered = sessions.respond(session.id, request, decision).await;
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!((rig.log.opens().len(), rig.log.turns().len()), (1, 2));
    assert_eq!(
        rig.log.0.lock().install_checks,
        checks,
        "an answer makes no check"
    );
    assert_eq!(count_notices(&mut sub, "harness_install_stale"), 0);
    // A busy send is refused before the check, so retry until the answer's turn ends.
    let turn = wait::wait_for("a plain send", || async { rig.send(session.id).await.ok() }).await;
    turn_ended(&rig.kernel, session.id, turn).await;
    assert_eq!(count_notices(&mut sub, "harness_install_stale"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lookup_that_never_answers_lets_the_send_go_on_without_a_warning() {
    let rig = rig().await;
    let mut sub = rig.subscribe();
    let session = rig.create(None, &[]).await;
    rig.turn(session.id).await;
    rig.log.0.lock().install += 1;
    rig.log.0.lock().install_hangs = true;

    let sent = tokio::time::timeout(WAIT, rig.send(session.id)).await;
    let turn = sent
        .expect("the send does not wait for the lookup")
        .unwrap();
    turn_ended(&rig.kernel, session.id, turn).await;
    rig.wait_idle(session.id).await;
    assert_eq!(count_notices(&mut sub, "harness_install_stale"), 0);

    rig.log.0.lock().install_hangs = false;
    rig.turn(session.id).await;
    assert_eq!(count_notices(&mut sub, "harness_install_stale"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn link_collisions_refuse_active_save_and_restart_or_block_retired_swap() {
    let rig = rig().await;
    let src_dir = tempfile::tempdir().unwrap();
    let make_plugin = |dir_name: &str, plugin_name: &str, skill_name: &str| {
        let dir = src_dir.path().join(dir_name);
        std::fs::create_dir_all(dir.join(".claude-plugin")).unwrap();
        std::fs::create_dir_all(dir.join(format!("skills/{skill_name}"))).unwrap();
        std::fs::write(
            dir.join(".claude-plugin/plugin.json"),
            format!(r#"{{"name":"{plugin_name}","version":"1.0.0"}}"#),
        )
        .unwrap();
        std::fs::write(
            dir.join(format!("skills/{skill_name}/SKILL.md")),
            format!("---\nname: {skill_name}\ndescription: {skill_name}\n---\n"),
        )
        .unwrap();
        dir
    };
    let first_name = ".demo";
    let colliding = "demo-c014505d";
    for (dir_name, plugin_name, skill_name) in [
        ("loaded", "loaded", "loaded-skill"),
        ("second", colliding, "demo-second"),
    ] {
        rig.kernel
            .deps
            .plugins
            .add(PluginSource::Path {
                path: make_plugin(dir_name, plugin_name, skill_name),
                root: None,
            })
            .await
            .unwrap();
    }
    // Seed a stored catalog entry whose leading dot is stripped and hashed by
    // `link_name` on every platform, colliding with `colliding`.
    let (mut first_entry, _) = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path {
            path: make_plugin("first-seed", "demo-seed", "demo-first"),
            root: None,
        })
        .await
        .unwrap();
    let first_dir = make_plugin("first", first_name, "demo-first");
    let first_files =
        fleet_plugins::read_dir(&first_dir, &fleet_plugins::ReadDirOptions::default()).unwrap();
    let first_root = rig
        .kernel
        .deps
        .plugins
        .store()
        .ingest_map_pinned(&first_files, &format!("catalog:{first_name}"))
        .unwrap();
    first_entry.name = first_name.into();
    first_entry.root = first_root.id().to_hex();
    first_entry.source = PluginSource::Path {
        path: first_dir,
        root: None,
    };
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::DeletePlugin("demo-seed".into()))
        .await
        .unwrap();
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertPlugin(first_entry))
        .await
        .unwrap();

    // Active-vs-active link collision is refused before creating a session.
    let create_err = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            rig.req("fake", Some(vec![first_name, colliding]), &[]),
        )
        .await
        .unwrap_err();
    assert_eq!(create_err.code, ErrorCode::InvalidRequest);
    assert!(
        create_err.message.contains("conflicting plugin link names"),
        "{}",
        create_err.message
    );
    assert_eq!(rig.log.opens().len(), 0);

    // Disabling a loaded plugin while enabling colliding plugins is refused
    // before save, keeping the stored selection unchanged instead of skipping
    // plugin switches on later turns.
    let session = rig.create(Some(vec!["loaded"]), &[]).await;
    assert_eq!(rig.log.opens().len(), 1);
    assert_eq!(names(&rig.log.opens()[0].view), ["loaded:loaded-skill"]);
    rig.turn(session.id).await;
    assert_eq!(rig.log.turns().len(), 1);
    assert_eq!(names(&rig.log.turns()[0].view), ["loaded:loaded-skill"]);

    let patch_err = rig
        .kernel
        .sessions
        .change_plugins(
            session.id,
            SelectionChange::Patch(PluginPatch {
                disable: vec!["loaded".into()],
                enable: vec![first_name.into(), colliding.into()],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(patch_err.code, ErrorCode::InvalidRequest);
    assert!(
        patch_err.message.contains("conflicting plugin link names"),
        "{}",
        patch_err.message
    );
    let info = rig.info(session.id).await;
    assert_eq!(info.selection, sel(&["loaded"], &[]));
    assert_eq!(info.generation, 0);
    assert!(!info.pending);

    // Valid switch from "loaded" to `first_name` succeeds cleanly.
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec!["loaded".into()],
            enable: vec![first_name.into()],
            ..PluginPatch::default()
        },
    )
    .await;
    rig.turn(session.id).await;
    assert_eq!(rig.log.turns().len(), 2);
    assert_eq!(names(&rig.log.turns()[1].view), [".demo:demo-first"]);

    // Swap from `first_name` to the colliding link name so the retired stub collides.
    rig.patch(
        session.id,
        PluginPatch {
            disable: vec![first_name.into()],
            enable: vec![colliding.into()],
            ..PluginPatch::default()
        },
    )
    .await;

    // While the session cannot park/reopen, dispatch is blocked with Conflict.
    rig.log.0.lock().park_blocked = true;
    let blocked = rig.send(session.id).await.unwrap_err();
    assert_eq!(blocked.code, ErrorCode::Conflict);
    assert_eq!(rig.log.turns().len(), 2, "turn must not dispatch");

    // Once parkable, the turn triggers a reopen with a fresh link farm running only the replacement.
    rig.log.0.lock().park_blocked = false;
    rig.turn(session.id).await;
    let opens = rig.log.opens();
    assert_eq!(opens.len(), 2);
    assert!(opens[1].resumed);
    assert_eq!(names(&opens[1].view), ["demo-c014505d:demo-second"]);
    assert_eq!(rig.log.turns().len(), 3);
    assert_eq!(
        names(&rig.log.turns()[2].view),
        ["demo-c014505d:demo-second"]
    );
}
