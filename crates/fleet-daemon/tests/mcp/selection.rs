//! Managed MCP server selection, resolved at open and at the next turn boundary.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use super::wait;

use wait::turn_ended;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::event::{EventKind, TurnInput};
use fleet_core::mcp_servers::{
    McpAuth, McpSecretSlotId, McpServerConfig, McpServerName, McpServerSource, McpServerTransport,
    SecretSlot,
};
use fleet_core::model::{HarnessKind, HarnessRef, ProjectSource, Session, SessionState, Worktree};
use fleet_core::plugins::{PluginPatch, PluginSelection};
use fleet_core::{Capabilities, ProjectId, RequestId, SessionId, TurnId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::plugins::SelectionChange;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::endpoint::Secret;
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessSession, McpServerSpec, McpTransport,
    PluginSet, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::ResponseBody;
use parking_lot::Mutex;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

// ---- recording fake harness -------------------------------------------------

#[derive(Debug, Clone)]
struct OpenRecord {
    mcp_servers: Vec<McpServerSpec>,
    fingerprint: Option<String>,
    resumed: bool,
}

#[derive(Debug, Clone)]
struct ApplyRecord {
    set: PluginSet,
}

#[derive(Debug, Default)]
struct LogInner {
    opens: Vec<OpenRecord>,
    applies: Vec<ApplyRecord>,
}

#[derive(Debug, Clone, Default)]
struct Log(Arc<Mutex<LogInner>>);

impl Log {
    fn opens(&self) -> Vec<OpenRecord> {
        self.0.lock().opens.clone()
    }

    fn applies(&self) -> Vec<ApplyRecord> {
        self.0.lock().applies.clone()
    }
}

struct RecordingFake {
    inner: FakeDriver,
    log: Log,
    plugins: bool,
    restart_mcp: bool,
}

#[async_trait]
impl HarnessDriver for RecordingFake {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            plugins: self.plugins,
            mcp_stdio: true,
            mcp_http: true,
            ..self.inner.capabilities(agent)
        }
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.log.0.lock().opens.push(OpenRecord {
            mcp_servers: spec.mcp_servers.clone(),
            fingerprint: spec.plugin_fingerprint.clone(),
            resumed: spec.resume.is_some(),
        });
        let inner = self.inner.open(spec, sink).await?;
        Ok(Arc::new(RecordingSession {
            inner,
            log: self.log.clone(),
            restart_mcp: self.restart_mcp,
        }))
    }
}

#[derive(Debug)]
struct RecordingSession {
    inner: Arc<dyn HarnessSession>,
    log: Log,
    restart_mcp: bool,
}

#[async_trait]
impl HarnessSession for RecordingSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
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
        if self.restart_mcp {
            return Err(HarnessError::Unsupported("apply_plugins"));
        }
        self.log
            .0
            .lock()
            .applies
            .push(ApplyRecord { set: set.clone() });
        self.inner.apply_plugins(set).await
    }

    fn parkable(&self) -> bool {
        self.inner.parkable()
    }

    async fn close(&self, mode: CloseMode) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.inner.close(mode).await
    }
}

// ---- fixture ----------------------------------------------------------------

struct Rig {
    kernel: Arc<Kernel>,
    log: Log,
    cwd: PathBuf,
    temp: TempDir,
}

async fn rig(plugins: bool) -> Rig {
    rig_with(plugins, false).await
}

async fn rig_with(plugins: bool, restart_mcp: bool) -> Rig {
    let temp = TempDir::new().unwrap();
    let root = temp.path().canonicalize().unwrap();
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
    let registry = DriverRegistry::new().with(Arc::new(RecordingFake {
        inner: FakeDriver::default(),
        log: log.clone(),
        plugins,
        restart_mcp,
    }));
    let kernel =
        fleet_daemon::test_support::open(Paths::new(&home), config, registry, Supervisor::new())
            .await
            .expect("kernel opens");
    Rig {
        kernel,
        log,
        cwd,
        temp,
    }
}

impl Rig {
    fn request(
        &self,
        worktree: Option<WorktreeId>,
        plugins: Option<Vec<&str>>,
        mcp_servers: Option<Vec<&str>>,
    ) -> CreateSession {
        CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            speed: None,
            mcp_servers: mcp_servers.map(|names| names.into_iter().map(Into::into).collect()),
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: Some("fake".into()),
            },
            worktree,
            cwd: worktree.is_none().then(|| self.cwd.clone()),
            model: None,
            reasoning_effort: None,
            permission_mode: None,
            endpoint: None,
            title: None,
            initial_prompt: None,
            no_endpoint: false,
            disable_native_subagents: None,
            plugins: plugins.map(|names| names.into_iter().map(Into::into).collect()),
            disabled_skills: Vec::new(),
        }
    }

    async fn create(
        &self,
        worktree: Option<WorktreeId>,
        plugins: Option<Vec<&str>>,
        mcp_servers: Option<Vec<&str>>,
    ) -> Session {
        self.kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                self.request(worktree, plugins, mcp_servers),
            )
            .await
            .expect("create session")
    }

    async fn add_server(&self, config: McpServerConfig) -> fleet_core::mcp_servers::McpServerEntry {
        self.kernel
            .deps
            .mcp_servers
            .put(config, None)
            .await
            .expect("add managed server")
    }

    async fn patch(&self, session: SessionId, patch: PluginPatch) {
        self.kernel
            .sessions
            .change_plugins(session, SelectionChange::Patch(patch))
            .await
            .expect("change selection");
    }

    async fn info(&self, session: SessionId) -> fleet_core::plugins::SessionPluginsInfo {
        self.kernel
            .sessions
            .plugins(session)
            .await
            .expect("read selection")
    }

    async fn state(&self, session: SessionId) -> SessionState {
        self.kernel.sessions.get(session).await.unwrap().state
    }

    async fn turn(&self, session: SessionId) {
        let turn = self
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), session, TurnInput::text("hi"))
            .await
            .expect("send turn");
        turn_ended(&self.kernel, session, turn).await;
        self.wait_idle(session).await;
    }

    async fn wait_idle(&self, session: SessionId) {
        let start = Instant::now();
        loop {
            if self.state(session).await == SessionState::Idle {
                return;
            }
            assert!(start.elapsed() < WAIT, "timed out waiting for idle");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    async fn project_worktree(&self) -> (ProjectId, Worktree) {
        let source = self.temp.path().join("source");
        std::fs::create_dir_all(&source).unwrap();
        git(&source, &["init", "-q", "-b", "main"]);
        std::fs::write(source.join("README.md"), "hello\n").unwrap();
        git(&source, &["add", "."]);
        git(&source, &["commit", "-q", "-m", "initial"]);
        let ctx = RequestCtx::internal();
        let project = self
            .kernel
            .projects
            .add(&ctx, None, ProjectSource::Local { path: source }, None)
            .await
            .unwrap();
        let worktree = self
            .kernel
            .worktrees
            .create(&ctx, project.id, None, None, None)
            .await
            .unwrap();
        (project.id, worktree.worktree)
    }
}

fn git(dir: &Path, args: &[&str]) {
    let output = Command::new("git")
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
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn stdio_server(name: &str, token_slot: bool) -> McpServerConfig {
    McpServerConfig {
        name: name.parse::<McpServerName>().unwrap(),
        description: None,
        transport: McpServerTransport::Stdio {
            command: "test-mcp".into(),
            args: Vec::new(),
            env: if token_slot {
                vec![("API_TOKEN".into(), SecretSlot::Unset)]
            } else {
                Vec::new()
            },
        },
        auth: McpAuth::None,
        source: McpServerSource::User,
    }
}

fn oauth_server(name: &str) -> McpServerConfig {
    McpServerConfig {
        name: name.parse::<McpServerName>().unwrap(),
        description: None,
        transport: McpServerTransport::Http {
            url: "https://example.test/mcp".into(),
            headers: Vec::new(),
        },
        auth: McpAuth::OAuth {
            scopes: Vec::new(),
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: None,
        },
        source: McpServerSource::User,
    }
}

fn mcp_names(servers: &[McpServerSpec]) -> Vec<&str> {
    servers.iter().map(|spec| spec.name.as_str()).collect()
}

fn stdio_env<'a>(servers: &'a [McpServerSpec], name: &str, key: &str) -> Option<&'a str> {
    servers
        .iter()
        .find(|spec| spec.name == name)
        .and_then(|spec| match &spec.transport {
            McpTransport::Stdio { env, .. } => env
                .iter()
                .find(|(env_key, _)| env_key == key)
                .map(|(_, value)| value.as_str()),
            McpTransport::Http { .. } => None,
        })
}

async fn next_body(sub: &mut Subscription) -> EventBody {
    loop {
        let delivery = tokio::time::timeout(WAIT, sub.next())
            .await
            .expect("timed out waiting for an event")
            .expect("event bus closed");
        match delivery {
            Delivery::Event(event) => return (*event.body).clone(),
            Delivery::Deltas { .. } => {}
            Delivery::Lagged => panic!("subscription lagged"),
        }
    }
}

async fn until(
    sub: &mut Subscription,
    mut predicate: impl FnMut(&EventBody) -> bool,
) -> Vec<EventBody> {
    let mut events = Vec::new();
    loop {
        let body = next_body(sub).await;
        let done = predicate(&body);
        events.push(body);
        if done {
            return events;
        }
    }
}

fn notice_message(body: &EventBody) -> Option<(&str, &str)> {
    match body {
        EventBody::Session { event, .. } => match &event.kind {
            EventKind::Notice { notice } => Some((notice.code.as_str(), notice.message.as_str())),
            _ => None,
        },
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_default_create_override_and_old_shape_writers_preserve_mcp_choices() {
    let rig = rig(false).await;
    rig.add_server(stdio_server("docs", false)).await;
    rig.add_server(stdio_server("search", false)).await;
    let (project, worktree) = rig.project_worktree().await;
    let ctx = RequestCtx::internal();

    let response = rig
        .kernel
        .handle(
            &ctx,
            RequestBody::SetProjectPlugins {
                project,
                selection: PluginSelection::none(),
                mcp_servers: Some(vec!["docs".into()]),
            },
        )
        .await
        .unwrap();
    assert!(matches!(response, ResponseBody::ProjectPlugins(_)));

    // Decode the shape an older client sends: it knows nothing about the
    // request-level MCP override or the additive selection field.
    let old_project_write: RequestBody = serde_json::from_value(serde_json::json!({
        "method": "set_project_plugins",
        "params": {
            "project": project,
            "selection": {"enabled": [], "disabled_skills": []}
        }
    }))
    .unwrap();
    let ResponseBody::ProjectPlugins(project_selection) =
        rig.kernel.handle(&ctx, old_project_write).await.unwrap()
    else {
        panic!("set_project_plugins returned the wrong response")
    };
    assert_eq!(project_selection.mcp_servers, ["docs"]);

    // The plugin override is independent: it keeps the project's MCP default.
    let inherited = rig.create(Some(worktree.id), Some(vec![]), None).await;
    assert_eq!(mcp_names(&rig.log.opens()[0].mcp_servers), ["docs"]);
    assert_eq!(rig.info(inherited.id).await.selection.mcp_servers, ["docs"]);

    // A per-session MCP override replaces the project list even when plugins
    // are explicitly empty.
    let overridden = rig
        .create(Some(worktree.id), Some(vec![]), Some(vec!["search"]))
        .await;
    assert_eq!(mcp_names(&rig.log.opens()[1].mcp_servers), ["search"]);

    let old_session_write: RequestBody = serde_json::from_value(serde_json::json!({
        "method": "set_session_plugins",
        "params": {
            "session": overridden.id,
            "enabled_plugins": [],
            "disabled_skills": []
        }
    }))
    .unwrap();
    let ResponseBody::SessionPlugins(session_selection) =
        rig.kernel.handle(&ctx, old_session_write).await.unwrap()
    else {
        panic!("set_session_plugins returned the wrong response")
    };
    assert_eq!(session_selection.selection.mcp_servers, ["search"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_servers_enable_and_disable_at_turn_boundary_without_plugin_support() {
    let rig = rig(false).await;
    rig.add_server(stdio_server("docs", false)).await;
    let session = rig.create(None, None, None).await;
    assert_eq!(rig.log.opens()[0].mcp_servers.len(), 0);
    let mut events = rig.subscribe();

    rig.patch(
        session.id,
        PluginPatch {
            enable_mcp: vec!["docs".into()],
            ..PluginPatch::default()
        },
    )
    .await;
    let pending = rig.info(session.id).await;
    assert!(pending.pending);
    let changed = until(&mut events, |body| {
        matches!(body, EventBody::SessionPlugins(info) if info.generation == pending.generation && info.pending)
    })
    .await;
    assert!(
        changed
            .iter()
            .any(|body| matches!(body, EventBody::SessionPlugins(_)))
    );

    rig.turn(session.id).await;
    let applied = rig.info(session.id).await;
    assert!(!applied.pending);
    assert_eq!(
        mcp_names(&rig.log.applies().last().unwrap().set.mcp_servers),
        ["docs"]
    );
    let settled = until(&mut events, |body| {
        matches!(body, EventBody::SessionPlugins(info) if info.generation == applied.generation && !info.pending)
    })
    .await;
    assert!(
        settled
            .iter()
            .any(|body| matches!(body, EventBody::SessionPlugins(_)))
    );

    rig.patch(
        session.id,
        PluginPatch {
            disable_mcp: vec!["docs".into()],
            ..PluginPatch::default()
        },
    )
    .await;
    assert!(rig.info(session.id).await.pending);
    rig.turn(session.id).await;
    assert!(!rig.info(session.id).await.pending);
    assert_eq!(rig.log.applies().last().unwrap().set.mcp_servers.len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn secret_set_and_replacement_mark_pending_and_change_the_injected_fingerprint() {
    let rig = rig_with(false, true).await;
    let entry = rig.add_server(stdio_server("private", true)).await;
    let session = rig.create(None, None, Some(vec!["private"])).await;
    let initial = rig.log.opens().last().unwrap().clone();
    assert_eq!(initial.mcp_servers.len(), 0, "an unfilled slot is skipped");

    // The daemon only resumes a native conversation after it has at least
    // one turn. Prime that state before checking the restart-and-resume path.
    rig.turn(session.id).await;
    assert!(!rig.info(session.id).await.pending);

    let slot = McpSecretSlotId::Env {
        key: "API_TOKEN".into(),
    };
    let stored = rig
        .kernel
        .deps
        .mcp_servers
        .set_secret(
            entry.config.name.clone(),
            slot.clone(),
            Secret::new("first-value"),
            entry.revision,
        )
        .await
        .unwrap();
    assert!(rig.info(session.id).await.pending);
    rig.turn(session.id).await;
    assert!(!rig.info(session.id).await.pending);
    let first = rig.log.opens().last().unwrap().clone();
    assert!(first.resumed);
    assert_eq!(
        stdio_env(&first.mcp_servers, "private", "API_TOKEN"),
        Some("first-value")
    );
    assert_ne!(initial.fingerprint.as_deref(), first.fingerprint.as_deref());

    let replaced = rig
        .kernel
        .deps
        .mcp_servers
        .set_secret(
            stored.config.name.clone(),
            slot,
            Secret::new("second-value"),
            stored.revision,
        )
        .await
        .unwrap();
    assert!(rig.info(session.id).await.pending);
    rig.turn(session.id).await;
    assert!(!rig.info(session.id).await.pending);
    let second = rig.log.opens().last().unwrap().clone();
    assert!(second.resumed);
    assert_eq!(
        stdio_env(&second.mcp_servers, "private", "API_TOKEN"),
        Some("second-value")
    );
    assert_ne!(first.fingerprint, second.fingerprint);

    // A configuration revision also changes the snapshot, even when the
    // resolved secret itself is unchanged.
    let mut edited = replaced.config;
    edited.description = Some("updated description".into());
    let edited = rig
        .kernel
        .deps
        .mcp_servers
        .put(edited, Some(replaced.revision))
        .await
        .unwrap();
    assert!(rig.info(session.id).await.pending);
    rig.turn(session.id).await;
    assert!(!rig.info(session.id).await.pending);
    let after_edit = rig.log.opens().last().unwrap().clone();
    assert!(after_edit.resumed);
    assert_eq!(
        stdio_env(&after_edit.mcp_servers, "private", "API_TOKEN"),
        Some("second-value")
    );
    assert_ne!(second.fingerprint, after_edit.fingerprint);
    assert!(edited.revision > replaced.revision);

    let cleared = rig
        .kernel
        .deps
        .mcp_servers
        .clear_secret(
            edited.config.name.clone(),
            McpSecretSlotId::Env {
                key: "API_TOKEN".into(),
            },
            edited.revision,
        )
        .await
        .unwrap();
    assert!(rig.info(session.id).await.pending);
    rig.turn(session.id).await;
    assert!(!rig.info(session.id).await.pending);
    let after_clear = rig.log.opens().last().unwrap().clone();
    assert!(after_clear.resumed);
    assert_eq!(after_clear.mcp_servers.len(), 0);
    assert_ne!(after_edit.fingerprint, after_clear.fingerprint);
    assert!(cleared.revision > edited.revision);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removal_scrubs_defaults_and_sessions_and_readding_does_not_enable_them() {
    let rig = rig(false).await;
    let name: McpServerName = "docs".parse().unwrap();
    rig.add_server(stdio_server("docs", false)).await;
    let (project, worktree) = rig.project_worktree().await;
    rig.kernel
        .deps
        .plugins
        .change_project_selection(
            project,
            SelectionChange::Replace(PluginSelection {
                mcp_servers: vec!["docs".into()],
                ..PluginSelection::none()
            }),
        )
        .await
        .unwrap();
    let session = rig.create(Some(worktree.id), None, None).await;
    assert_eq!(rig.info(session.id).await.selection.mcp_servers, ["docs"]);
    let usage = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ListMcpServerUsage { name: name.clone() },
        )
        .await
        .unwrap();
    let ResponseBody::McpServerUsage(usage) = usage else {
        panic!("list_mcp_server_usage returned the wrong response")
    };
    assert_eq!(usage.project_defaults, [project]);
    assert_eq!(usage.sessions, [session.id]);
    assert_eq!(usage.session_total, 1);
    assert_eq!(usage.live_sessions, 1);
    let mut events = rig.subscribe();

    rig.kernel
        .deps
        .mcp_servers
        .remove(name.clone())
        .await
        .unwrap();
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .project_selection(project)
            .await
            .unwrap()
            .selection
            .mcp_servers
            .len(),
        0
    );
    let scrubbed = rig.info(session.id).await;
    assert_eq!(scrubbed.selection.mcp_servers.len(), 0);
    assert!(scrubbed.pending);
    let usage = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ListMcpServerUsage { name: name.clone() },
        )
        .await
        .unwrap();
    let ResponseBody::McpServerUsage(usage) = usage else {
        panic!("list_mcp_server_usage returned the wrong response")
    };
    assert_eq!(usage.project_defaults.len(), 0);
    assert_eq!(usage.sessions.len(), 0);
    assert_eq!(usage.session_total, 0);
    assert_eq!(usage.live_sessions, 0);
    until(&mut events, |body| {
        matches!(body, EventBody::SessionPlugins(info) if info.session == session.id && info.selection.mcp_servers.is_empty())
    })
    .await;

    // Old-shape plugin writes remain valid after the removed name is scrubbed.
    let old_write: RequestBody = serde_json::from_value(serde_json::json!({
        "method": "set_session_plugins",
        "params": {
            "session": session.id,
            "enabled_plugins": [],
            "disabled_skills": []
        }
    }))
    .unwrap();
    rig.kernel
        .handle(&RequestCtx::internal(), old_write)
        .await
        .unwrap();
    rig.turn(session.id).await;
    assert_eq!(rig.log.applies().last().unwrap().set.mcp_servers.len(), 0);

    rig.add_server(stdio_server("docs", false)).await;
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .project_selection(project)
            .await
            .unwrap()
            .selection
            .mcp_servers
            .len(),
        0
    );
    let next = rig.create(Some(worktree.id), None, None).await;
    assert_eq!(rig.log.opens().last().unwrap().mcp_servers.len(), 0);
    assert_eq!(rig.info(next.id).await.selection.mcp_servers.len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfilled_and_oauth_servers_are_skipped_with_notices_and_turn_still_runs() {
    let rig = rig(false).await;
    rig.add_server(stdio_server("missing-key", true)).await;
    rig.add_server(oauth_server("sign-in")).await;
    let mut events = rig.subscribe();
    let session = rig
        .create(None, None, Some(vec!["missing-key", "sign-in"]))
        .await;
    assert_eq!(rig.log.opens().last().unwrap().mcp_servers.len(), 0);
    let (mut saw_missing, mut saw_oauth) = (false, false);
    let notices = until(&mut events, |body| {
        if let Some((code, message)) = notice_message(body) {
            saw_missing |= code == "mcp_server_skipped" && message.contains("missing-key");
            saw_oauth |= code == "mcp_server_needs_sign_in" && message.contains("sign-in");
        }
        saw_missing && saw_oauth
    })
    .await;
    let messages: Vec<_> = notices
        .iter()
        .filter_map(notice_message)
        .filter(|(code, _)| matches!(*code, "mcp_server_skipped" | "mcp_server_needs_sign_in"))
        .map(|(_, message)| message)
        .collect();
    assert!(messages.iter().any(|message| {
        message.contains("missing-key") && message.contains("unfilled slot <env/API_TOKEN>")
    }));
    assert!(
        messages.iter().any(|message| message.contains("sign-in")
            && message.contains("fleet mcp-server login sign-in"))
    );

    rig.turn(session.id).await;
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mcp_only_create_rejects_an_unknown_catalog_name() {
    let rig = rig(false).await;
    let error = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            rig.request(None, None, Some(vec!["unknown-server"])),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(error.message.contains("unknown-server"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_mcp_only_session_with_plugin_support_does_not_restart_on_a_no_op_change() {
    // Open and the turn boundary must fingerprint an MCP-only selection the
    // same way, or any generation bump restarts the harness.
    let rig = rig(true).await;
    rig.add_server(stdio_server("docs", false)).await;
    let session = rig.create(None, None, Some(vec!["docs"])).await;
    assert_eq!(mcp_names(&rig.log.opens()[0].mcp_servers), ["docs"]);

    // Off and on again before the next turn: the generation moves, the
    // effective set does not.
    for patch in [
        PluginPatch {
            disable_mcp: vec!["docs".into()],
            ..PluginPatch::default()
        },
        PluginPatch {
            enable_mcp: vec!["docs".into()],
            ..PluginPatch::default()
        },
    ] {
        rig.patch(session.id, patch).await;
    }
    assert!(rig.info(session.id).await.pending, "a settle is due");
    rig.turn(session.id).await;
    rig.wait_idle(session.id).await;
    assert_eq!(rig.log.opens().len(), 1, "no restart");
    assert!(rig.log.applies().is_empty(), "nothing re-applied");
}
