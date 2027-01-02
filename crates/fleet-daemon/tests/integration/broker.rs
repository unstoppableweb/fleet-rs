//! Slices 5.1 + 5.2 (in-band): the delegation broker and the fleet tool
//! family, driven through a real kernel with the fake harness. Agents call the
//! tools with `!tool <name> <json>` lines in their prompts (see
//! `fleet_harness::fake`), exactly as a model would call them through its
//! harness.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "integration tests: a failed step should panic with its message"
)]
#![allow(
    clippy::assert_is_empty,
    reason = "\"nothing was delivered\" reads better than comparing with an empty array"
)]

use crate::test_tempdir as tempfile;

use crate::wait;

use wait::{wait_for, wait_for_within};

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::event::{
    ApprovalSubject, EventKind, Item, ItemBody, Provenance, Role, ToolKind, TurnInput, TurnOutcome,
};
use fleet_core::model::{
    CreatedVia, CreationKind, Delegation, DelegationPhase, DelegationStatus, DelegationWait,
    HarnessKind, HarnessRef, PermissionMode, ProjectSource, Session, SessionState, Worktree,
    WorktreeCreation, WorktreeState,
};
use fleet_core::{Capabilities, ProjectId, SessionId, TurnId, WorktreeId};
use fleet_daemon::bus::Delivery;
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::{ProcessIdentity, RequestCtx};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, SessionFilter, SessionStateKind, StopScope};
use fleet_store::broker_delivery::GenerationId;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(30);
// A saturated CI worker can delay broker cleanup beyond the generic wait.
const TREE_QUIET_WAIT: Duration = Duration::from_secs(120);
// Settling and delivering a notice can take longer on a saturated CI worker.
const DELEGATION_REPORTED_WAIT: Duration = Duration::from_secs(120);
/// A reply that takes ~480 ms.
const SLOW: &str = "fake:chunks=8,interval_ms=60";
/// A reply that takes ~1.6 s.
const VERY_SLOW: &str = "fake:chunks=8,interval_ms=200";
const FAST: &str = "fake:chunks=1";
/// The footer when no delegate of the recipient is still running.
const NONE_LEFT: &str = concat!(
    "(none of your delegates is still running)\n",
    "Counts cover active delegates only. For other reports, call fleet_delegates with status: delivery."
);
const GATE: &str = r#"[{"id":"gate","prompt":"Continue?","input":{"kind":"text"}}]"#;

fn held_prompt(text: &str) -> String {
    format!("{text}\n!ask {GATE}")
}

/// Like `wait_for`, with the last observed service state on timeout.
async fn wait_for_with_state<T>(
    what: &str,
    check: impl AsyncFnMut() -> Option<T>,
    state: impl AsyncFnMut() -> String,
) -> T {
    wait_for_with_state_limits(WAIT, Duration::from_secs(5), what, check, state).await
}

async fn wait_for_with_state_limits<T>(
    limit: Duration,
    state_limit: Duration,
    what: &str,
    mut check: impl AsyncFnMut() -> Option<T>,
    state: impl AsyncFnMut() -> String,
) -> T {
    let result = tokio::time::timeout(limit, async {
        loop {
            if let Some(value) = check().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let Ok(value) = result else {
        let diagnostic = diagnostic_state_within(state_limit, state).await;
        panic!("timed out after {limit:?} waiting for {what}; state: {diagnostic}");
    };
    value
}

async fn diagnostic_state_within(
    state_limit: Duration,
    mut state: impl AsyncFnMut() -> String,
) -> String {
    tokio::time::timeout(state_limit, state())
        .await
        .unwrap_or_else(|_| "state unavailable (timed out)".to_owned())
}

fn session_snapshot(session: Option<Session>) -> String {
    let Some(session) = session else {
        return "unavailable".to_owned();
    };
    let turn = match &session.state {
        SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => Some(*turn),
        _ => None,
    };
    format!(
        "id={} state={} turn={turn:?} last_turn={:?}",
        session.id,
        session.state.label(),
        session.last_turn.as_ref().map(|last| last.turn)
    )
}

fn sent_snapshot(sent: &[fleet_core::handoff::SentInput]) -> String {
    let last = sent.last();
    let origins = last.map(|input| {
        input
            .parts
            .iter()
            .map(|part| part.origin)
            .collect::<Vec<_>>()
    });
    format!(
        "records={} turn={:?} origins={origins:?}",
        sent.len(),
        last.map(|input| input.turn)
    )
}

// ---- rig ---------------------------------------------------------------------

/// The fake harness registered under a second family, so cross-family
/// delegation can be exercised without a real second agent.
struct AsKind(FakeDriver, HarnessKind);

#[async_trait]
impl HarnessDriver for AsKind {
    fn kind(&self) -> HarnessKind {
        self.1
    }
    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.0.capabilities(agent)
    }
    fn agents(&self) -> Vec<fleet_harness::AgentInfo> {
        if self.1 != HarnessKind::Acp {
            return Vec::new();
        }
        vec![fleet_harness::AgentInfo {
            id: "antigravity".into(),
            display_name: "Antigravity".into(),
            unavailable_reason: None,
            antigravity_preset: None,
        }]
    }
    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        self.0.models(agent).await
    }
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.0.open(spec, sink).await
    }
}

/// The fake harness, except that an agent named `fail-open` cannot start.
struct Flaky(FakeDriver);

#[async_trait]
impl HarnessDriver for Flaky {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }
    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.0.capabilities(agent)
    }
    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        self.0.models(agent).await
    }
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if spec.harness.agent.as_deref() == Some("fail-open") {
            return Err(HarnessError::Launch {
                program: "fake".into(),
                // As stderr can quote it.
                message: format!("refusing to start {}.{}", spec.session, "ab".repeat(32)),
            });
        }
        let id = spec.session;
        let inner = self.0.open(spec, sink).await?;
        Ok(Arc::new(Spy {
            id,
            inner,
            refuse_compact: false,
            defer_permission_modes: false,
            withdrawal_on_settle: false,
        }))
    }
}

/// A pooled fake driver that reports one real process for every session.
/// Calling the spec hook exercises the same `ProcessBindings` path as an adapter
/// that reuses one app-server or ACP process across sessions.
struct PooledProcess(FakeDriver, u32);

#[async_trait]
impl HarnessDriver for PooledProcess {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }
    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.0.capabilities(agent)
    }
    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        self.0.models(agent).await
    }
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if let Some(on_process) = &spec.on_process {
            on_process(self.1);
        }
        self.0.open(spec, sink).await
    }
}

/// Keeps a real test process alive for the whole pooled-driver scenario.
struct TestProcess(Child);

impl TestProcess {
    fn spawn() -> Self {
        #[cfg(not(windows))]
        let mut cmd = {
            let mut cmd = Command::new("sleep");
            cmd.arg("60");
            cmd
        };
        #[cfg(windows)]
        let mut cmd = {
            use std::os::windows::process::CommandExt as _;
            use std::process::Stdio;
            let root = std::env::var_os("SystemRoot")
                .map_or_else(|| PathBuf::from(r"C:\Windows"), PathBuf::from);
            let mut cmd = Command::new(root.join(r"System32\findstr.exe"));
            cmd.arg("$^")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(0x0800_0000);
            cmd
        };
        Self(cmd.spawn().expect("spawn pooled test process"))
    }

    fn pid(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for TestProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn process_identity(pid: u32) -> ProcessIdentity {
    ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("test process start time"),
    }
}

async fn pooled_rig() -> (Rig, TestProcess, ProcessIdentity) {
    let process = TestProcess::spawn();
    let identity = process_identity(process.pid());
    let config = DaemonConfig {
        limits: limits().into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    let rig = rig_with_drivers(config, pooled_drivers(process.pid())).await;
    (rig, process, identity)
}

/// What the fake-family harnesses were told, by session, in order: `model:x`,
/// `effort:x` (`effort:-` = reset) and `turn`.
static TOLD: Mutex<Vec<(SessionId, String)>> = Mutex::new(Vec::new());

/// What `session`'s harness was told so far.
fn told(session: SessionId) -> Vec<String> {
    TOLD.lock()
        .iter()
        .filter(|(id, _)| *id == session)
        .map(|(_, what)| what.clone())
        .collect()
}

/// A fake session that records the settings it is switched to.
#[derive(Debug)]
struct Spy {
    id: SessionId,
    inner: Arc<dyn HarnessSession>,
    refuse_compact: bool,
    defer_permission_modes: bool,
    withdrawal_on_settle: bool,
}

impl Spy {
    fn note(&self, what: String) {
        TOLD.lock().push((self.id, what));
    }
}

#[async_trait]
impl HarnessSession for Spy {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }
    fn automatic_withdrawal(&self) -> Option<bool> {
        self.withdrawal_on_settle
            .then_some(false)
            .or_else(|| self.inner.automatic_withdrawal())
    }
    fn preflight_turn(&self, input: &TurnInput) -> Result<(), HarnessError> {
        if self.refuse_compact && is_compact_prompt(input) {
            return Err(HarnessError::Unsupported(
                "use compaction instead of sending /compact as prompt text",
            ));
        }
        self.inner.preflight_turn(input)
    }
    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.note("turn".into());
        self.preflight_turn(&input)?;
        self.inner.start_turn(turn, input).await
    }
    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.steer(input).await
    }
    async fn steer_report(
        &self,
        turn: TurnId,
        steer: fleet_core::RequestId,
        input: TurnInput,
    ) -> Result<(), HarnessError> {
        self.inner.steer_report(turn, steer, input).await
    }
    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.inner.interrupt().await
    }
    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }
    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        if self.defer_permission_modes {
            return Err(HarnessError::Unsupported("permission mode needs a restart"));
        }
        self.inner.set_permission_mode(mode).await
    }
    async fn set_model(&self, model: compact_str::CompactString) -> Result<(), HarnessError> {
        self.note(format!("model:{model}"));
        self.inner.set_model(model).await
    }
    async fn set_reasoning_effort(
        &self,
        effort: Option<compact_str::CompactString>,
    ) -> Result<(), HarnessError> {
        self.note(format!("effort:{}", effort.as_deref().unwrap_or("-")));
        self.inner.set_reasoning_effort(effort).await
    }
    async fn apply_plugins(&self, set: fleet_harness::PluginSet) -> Result<(), HarnessError> {
        self.inner.apply_plugins(set).await
    }
    fn parkable(&self) -> bool {
        self.inner.parkable()
    }
    async fn close(
        &self,
        mode: fleet_harness::CloseMode,
    ) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.inner.close(mode).await
    }
}

#[derive(Default)]
struct CompactRefusalState {
    opens: Mutex<std::collections::HashMap<SessionId, usize>>,
    withdrawal_reported: Mutex<std::collections::HashSet<SessionId>>,
}

impl CompactRefusalState {
    fn opens(&self, session: SessionId) -> usize {
        self.opens.lock().get(&session).copied().unwrap_or_default()
    }
}

struct CompactRefusingDriver {
    state: Arc<CompactRefusalState>,
    open_gate: Arc<RetuneGate>,
}

#[async_trait]
impl HarnessDriver for CompactRefusingDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        FakeDriver::default().capabilities(agent)
    }

    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        FakeDriver::default().models(agent).await
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let id = spec.session;
        let open = {
            let mut opens = self.state.opens.lock();
            let open = opens.entry(id).or_default();
            *open += 1;
            *open
        };
        let withdrawal_on_settle = open > 1 && self.state.withdrawal_reported.lock().insert(id);
        if self
            .open_gate
            .armed
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.open_gate.entered.notify_one();
            self.open_gate.release.notified().await;
        }
        let inner = FakeDriver::default().open(spec, sink).await?;
        Ok(Arc::new(Spy {
            id,
            inner,
            refuse_compact: true,
            defer_permission_modes: true,
            withdrawal_on_settle,
        }))
    }
}

fn is_compact_prompt(input: &TurnInput) -> bool {
    let joined: String = input
        .content
        .iter()
        .filter_map(|block| match block {
            fleet_core::event::ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    joined
        .split_whitespace()
        .next()
        .is_some_and(|token| token.eq_ignore_ascii_case("/compact"))
        || input.content.iter().any(|block| {
            matches!(block, fleet_core::event::ContentBlock::Text { text }
                if text.split_whitespace().next().is_some_and(|token| token.eq_ignore_ascii_case("/compact")))
        })
}

struct Rig {
    kernel: Arc<Kernel>,
    home: PathBuf,
    project: ProjectId,
    worktree: WorktreeId,
    source: PathBuf,
    _tmp: TempDir,
}

fn git(dir: &Path, args: &[&str]) {
    let out = crate::git_cmd()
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
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

pub(crate) fn init_repo(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    git(dir, &["init", "-q", "-b", "main"]);
    std::fs::write(dir.join("README"), "hello\n").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "initial"]);
}

/// Limits with short notice batching so tests stay fast.
fn limits() -> Limits {
    Limits {
        idle_park_after: Duration::from_hours(1),
        max_live_sessions: 512,
        max_starting: 64,
        notice_quiet: Duration::from_millis(20),
        notice_cap: Duration::from_millis(120),
        ..Limits::default()
    }
}

fn drivers() -> DriverRegistry {
    DriverRegistry::new()
        .with(Arc::new(Flaky(FakeDriver::default())))
        .with(Arc::new(AsKind(FakeDriver::default(), HarnessKind::Codex)))
}

fn pooled_drivers(pid: u32) -> DriverRegistry {
    DriverRegistry::new()
        .with(Arc::new(PooledProcess(FakeDriver::default(), pid)))
        .with(Arc::new(AsKind(FakeDriver::default(), HarnessKind::Codex)))
}

async fn rig(limits: Limits) -> Rig {
    rig_with(DaemonConfig {
        limits: limits.into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    })
    .await
}

async fn rig_with(config: DaemonConfig) -> Rig {
    rig_with_drivers(config, drivers()).await
}

async fn rig_with_drivers(config: DaemonConfig, drivers: DriverRegistry) -> Rig {
    rig_in(config, drivers, TempDir::new().unwrap()).await
}

async fn rig_in(config: DaemonConfig, drivers: DriverRegistry, tmp: TempDir) -> Rig {
    let base = tmp.path().canonicalize().unwrap();
    let source = base.join("src");
    init_repo(&source);
    let home = base.join("fleet");
    let kernel =
        fleet_daemon::test_support::open(Paths::new(&home), config, drivers, Supervisor::new())
            .await
            .expect("kernel opens");
    let ctx = RequestCtx::internal();
    let project = kernel
        .projects
        .add(
            &ctx,
            None,
            ProjectSource::Local {
                path: source.clone(),
            },
            None,
        )
        .await
        .expect("add project");
    let entry = kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await
        .expect("create worktree");
    Rig {
        kernel,
        home,
        project: project.id,
        worktree: entry.worktree.id,
        source,
        _tmp: tmp,
    }
}

fn create(agent: &str, worktree: WorktreeId) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some(agent.into()),
        },
        worktree: Some(worktree),
        cwd: None,
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        reasoning_effort: None,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    }
}

/// A line that makes the fake agent call `tool` with `args`.
fn directive(tool: &str, args: &Value) -> String {
    format!("!tool {tool} {args}")
}

/// Collects the bus's events in the background.
struct Events {
    bodies: Arc<Mutex<Vec<EventBody>>>,
}

impl Events {
    fn start(kernel: &Kernel) -> Self {
        let mut sub = kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&bodies);
        tokio::spawn(async move {
            while let Some(delivery) = sub.next().await {
                if let Delivery::Event(event) = delivery {
                    sink.lock().push((*event.body).clone());
                }
            }
        });
        Self { bodies }
    }

    async fn wait_turn_starts(&self, session: SessionId, count: usize) {
        wait_for("turn-start events collected", || async {
            (self.turn_starts(session).len() >= count).then_some(())
        })
        .await;
    }

    async fn wait_notices(&self, session: SessionId, count: usize) {
        wait_for("notice turn events collected", || async {
            (self.notice_turns(session).len() >= count).then_some(())
        })
        .await;
    }

    fn all(&self) -> Vec<EventBody> {
        self.bodies.lock().clone()
    }

    /// The source of `session`'s user item `item` on its newest live upsert
    /// and on the transcript page: `[live, page]`.
    async fn sources(
        &self,
        rig: &Rig,
        session: SessionId,
        item: fleet_core::ItemId,
    ) -> [Option<fleet_core::source::SentSource>; 2] {
        let live = wait_for("the item's live upsert", || async {
            self.all().into_iter().rev().find_map(|e| match e {
                EventBody::Session { event, .. } if event.session == session => match event.kind {
                    EventKind::ItemUpserted { item: i } if i.id == item => Some(i.source),
                    _ => None,
                },
                _ => None,
            })
        })
        .await;
        let page = rig
            .kernel
            .sessions
            .transcript(
                session,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("transcript");
        let paged = page.items.into_iter().find(|i| i.id == item);
        [live, paged.expect("the item is on the page").source]
    }

    /// Provenances of the turns that started on `session`, in order.
    fn turn_starts(&self, session: SessionId) -> Vec<Provenance> {
        self.all()
            .into_iter()
            .filter_map(|e| match e {
                EventBody::Session { event, .. } if event.session == session => match event.kind {
                    EventKind::TurnStarted { provenance, .. } => Some(provenance),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    /// Notice turns started on `session`, as the children they name.
    fn notice_turns(&self, session: SessionId) -> Vec<SessionId> {
        self.turn_starts(session)
            .into_iter()
            .filter_map(|p| match p {
                Provenance::DelegateNotice { child } => Some(child),
                _ => None,
            })
            .collect()
    }

    fn child_links(&self, session: SessionId) -> Vec<SessionId> {
        self.all()
            .into_iter()
            .filter_map(|e| match e {
                EventBody::Session { event, .. } if event.session == session => match event.kind {
                    EventKind::ChildLinked { child } => Some(child),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    fn delegation_upserts(&self, child: SessionId) -> Vec<Delegation> {
        self.all()
            .into_iter()
            .filter_map(|e| match e {
                EventBody::DelegationUpserted(d) if d.child == child => Some(d),
                _ => None,
            })
            .collect()
    }

    async fn wait_worktree_upserts(&self, worktree: WorktreeId, count: usize) -> Vec<Worktree> {
        wait_for("worktree upserts collected", || async {
            let rows = self
                .all()
                .into_iter()
                .filter_map(|event| match event {
                    EventBody::WorktreeUpserted(row) if row.id == worktree => Some(row),
                    _ => None,
                })
                .collect::<Vec<_>>();
            (rows.len() >= count).then_some(rows)
        })
        .await
    }
}

impl Rig {
    async fn root(&self, agent: &str) -> Session {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), create(agent, self.worktree))
            .await
            .expect("create root")
    }

    async fn root_with_mode(&self, mode: PermissionMode) -> Session {
        let mut req = create(FAST, self.worktree);
        req.permission_mode = Some(mode);
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .expect("create root with permission mode")
    }

    async fn send(&self, id: SessionId, text: &str) -> TurnId {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await
            .expect("send turn")
    }

    /// Sends a turn and waits until it has ended and the session is idle.
    async fn run(&self, id: SessionId, text: &str) -> TurnId {
        let turn = self.send(id, text).await;
        wait::turn_ended(&self.kernel, id, turn).await;
        self.wait_idle(id).await;
        turn
    }

    /// Waits until `child` settled and its parent was told.
    async fn reported(&self, parent: SessionId, child: SessionId) -> Delegation {
        wait_for_within(
            "delegation settled and reported",
            DELEGATION_REPORTED_WAIT,
            || async {
                let d = self.delegation(parent, child).await;
                (d.status.is_terminal() && d.notified).then_some(d)
            },
        )
        .await
    }

    async fn session(&self, id: SessionId) -> Session {
        self.kernel.sessions.get(id).await.expect("get session")
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.session(id).await.state
    }

    /// Whether `id` is running. A delegate's id is handed out when the
    /// delegation is accepted, before its session exists, so "not found yet"
    /// is "not running yet" here.
    async fn is_running(&self, id: SessionId) -> bool {
        self.kernel
            .sessions
            .get(id)
            .await
            .is_ok_and(|s| matches!(s.state, SessionState::Running { .. }))
    }

    async fn wait_idle(&self, id: SessionId) {
        wait_for(&format!("{id} idle"), || async {
            (self.state(id).await == SessionState::Idle).then_some(())
        })
        .await;
    }

    async fn delegations(&self, parent: SessionId) -> Vec<Delegation> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let page = self
                .kernel
                .broker
                .list(parent, PageRequest { limit: 100, after })
                .await
                .expect("list delegations");
            out.extend(page.items);
            match page.next {
                Some(next) => after = Some(next),
                None => return out,
            }
        }
    }

    async fn delegation(&self, parent: SessionId, child: SessionId) -> Delegation {
        self.delegations(parent)
            .await
            .into_iter()
            .find(|d| d.child == child)
            .expect("delegation exists")
    }

    /// The finished tool calls of fleet tools in `session`'s transcript:
    /// `(item id, tool name, parsed output, failed)`.
    async fn tool_calls(
        &self,
        session: SessionId,
    ) -> Vec<(fleet_core::ItemId, String, Value, bool)> {
        let page = self
            .kernel
            .sessions
            .transcript(
                session,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("transcript");
        page.items
            .into_iter()
            .filter_map(|item| match &item.body {
                ItemBody::ToolCall(c) if c.kind == ToolKind::Fleet && c.status.is_terminal() => {
                    let out = c.output.clone().unwrap_or_default();
                    let value = serde_json::from_str(&out).unwrap_or(Value::String(out));
                    Some((
                        item.id,
                        c.name.to_string(),
                        value,
                        c.status == fleet_core::event::ToolStatus::Failed,
                    ))
                }
                _ => None,
            })
            .collect()
    }

    async fn wait_tool_calls(
        &self,
        session: SessionId,
        count: usize,
    ) -> Vec<(fleet_core::ItemId, String, Value, bool)> {
        wait_for("finished tool calls persisted", || async {
            let calls = self.tool_calls(session).await;
            (calls.len() >= count).then_some(calls)
        })
        .await
    }

    /// The `n`th fleet tool result of `session`.
    async fn tool_result(&self, session: SessionId, n: usize) -> Value {
        wait_for("finished tool result persisted", || async {
            self.tool_calls(session)
                .await
                .get(n)
                .map(|call| call.2.clone())
        })
        .await
    }

    /// Texts of the user messages in `session`'s transcript.
    async fn user_texts(&self, session: SessionId) -> Vec<String> {
        self.texts(session, Role::User).await
    }

    /// The text of the notices with `code` in `session`'s transcript.
    async fn notices(&self, session: SessionId, code: &str) -> Vec<String> {
        let page = PageRequest::first(500);
        let page = self
            .kernel
            .sessions
            .transcript(session, page)
            .await
            .unwrap();
        let notices = page.items.into_iter().filter_map(|item| match item.body {
            ItemBody::Notice(notice) if notice.code == code => Some(notice.message),
            _ => None,
        });
        notices.collect()
    }

    /// The text of `session`'s messages by `role`, in order.
    async fn texts(&self, session: SessionId, role: Role) -> Vec<String> {
        let page = self
            .kernel
            .sessions
            .transcript(
                session,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("transcript");
        page.items
            .into_iter()
            .filter_map(|item: Item| match item.body {
                ItemBody::Message { role: r, content } if r == role => Some(
                    content
                        .iter()
                        .filter_map(|b| match b {
                            fleet_core::event::ContentBlock::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                _ => None,
            })
            .collect()
    }

    /// Runs one fleet tool call as `session`: sends the directive, waits for
    /// the turn to end, and returns the tool's parsed result.
    async fn call(&self, session: SessionId, tool: &str, args: &Value) -> Value {
        let before = self.tool_calls(session).await.len();
        self.run(session, &directive(tool, args)).await;
        self.tool_result(session, before).await
    }

    /// Calls a tool through the host directly (no harness in between).
    async fn host_call(&self, session: SessionId, name: &str, args: Value) -> (Value, bool) {
        let out = self
            .kernel
            .broker
            .tool_host(session)
            .call(fleet_harness::ToolCallCtx::default(), name, args)
            .await;
        (
            serde_json::from_str(&out.text).unwrap_or(Value::String(out.text)),
            out.is_error,
        )
    }
}

fn id_of(v: &Value, field: &str) -> SessionId {
    v[field]
        .as_str()
        .unwrap_or_else(|| panic!("no `{field}` in {v}"))
        .parse()
        .unwrap()
}

/// The prompt that makes a chain of `levels` nested delegates, the last of
/// which then tries to delegate once more. The families alternate (odd
/// levels run on the second registered family, even ones on the first), so
/// every hop is a cross-family delegation.
fn chain_prompt(level: usize, levels: usize) -> String {
    if level > levels {
        return directive(
            "fleet_delegate",
            &json!({"prompt": "one too many", "description": "too deep"}),
        );
    }
    directive(
        "fleet_delegate",
        &json!({
            "prompt": chain_prompt(level + 1, levels),
            "description": format!("L{level}"),
            "harness": if level % 2 == 1 { "codex" } else { "fake" },
        }),
    )
}

// ---- the single delegate ------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_runs_reports_once_and_its_answer_is_pulled() {
    let rig = rig(limits()).await;
    let foreign = SessionId::new();
    let prompt = format!("say hi {foreign}.{}", "cf".repeat(32));
    let answer = format!("echo: say hi {foreign}.[redacted]");
    let events = Events::start(&rig.kernel);
    let root = rig.root("fake:chunks=2").await;
    let tool_turn = rig
        .send(
            root.id,
            &directive(
                "fleet_delegate",
                &json!({"prompt": prompt, "description": "greeter"}),
            ),
        )
        .await;
    let _ = tool_turn;

    events.wait_notices(root.id, 1).await;
    let [reported_child] = events.notice_turns(root.id).try_into().unwrap();
    let done = rig.delegation(root.id, reported_child).await;
    assert_eq!(done.status, DelegationStatus::Completed);
    assert!(
        done.notified,
        "accepted report is reflected in the delegation"
    );
    rig.wait_idle(root.id).await;

    // The record.
    assert_eq!((done.parent, done.root, done.depth), (root.id, root.id, 1));
    assert_eq!(done.generation, 1);
    assert_eq!(done.phase, DelegationPhase::Idle);
    assert_eq!(done.description, "greeter");
    assert_eq!(done.project, Some(rig.project));
    assert_eq!(done.results.len(), 1);
    assert_eq!(done.results[0].status, DelegationStatus::Completed);
    assert_eq!(done.results[0].excerpt, answer);
    assert!(done.results[0].item.is_some());

    // The child session hangs under the root, inherits its place and agent.
    let child = rig.session(done.child).await;
    assert_eq!(
        (child.parent, child.root, child.depth),
        (Some(root.id), root.id, 1)
    );
    assert_eq!(child.worktree_id, Some(rig.worktree));
    assert_eq!(child.project_id, Some(rig.project));
    assert_eq!(child.harness, root.harness);
    assert_eq!(child.permission_mode, root.permission_mode);
    assert_eq!(child.title, "greeter");
    // Its task came from the parent, not from a human.
    events.wait_turn_starts(child.id, 1).await;
    assert_eq!(
        events.turn_starts(child.id)[0],
        Provenance::Agent { from: root.id }
    );

    // The tool call is linked to the delegation, and announced on the parent.
    let calls = rig.tool_calls(root.id).await;
    assert_eq!(calls[0].1, "fleet_delegate");
    assert_eq!(done.tool_item, Some(calls[0].0));
    assert_eq!(calls[0].2["delegate"], json!(child.id));
    assert_eq!(calls[0].2["status"], "running");
    wait_for("child link collected", || async {
        (!events.child_links(root.id).is_empty()).then_some(())
    })
    .await;
    assert_eq!(events.child_links(root.id), [child.id]);

    // DelegationUpserted tracked it from acceptance to the delivered notice.
    // Consecutive upserts can coalesce; store visibility does not mean the
    // collector has received the final announcement yet.
    let upserts = wait_for("notified delegation upsert collected", || async {
        let upserts = events.delegation_upserts(child.id);
        upserts
            .iter()
            .any(|d| d.status == DelegationStatus::Completed && d.notified)
            .then_some(upserts)
    })
    .await;
    // The settlement is published before the acceptance, so completion before
    // notification is guaranteed even when earlier running states coalesce.
    assert!(
        upserts
            .iter()
            .any(|d| d.status == DelegationStatus::Completed && !d.notified)
    );
    let last = upserts.last().unwrap();
    assert_eq!(
        (last.status, last.notified),
        (DelegationStatus::Completed, true)
    );

    // Exactly one notice turn, with the compact text.
    events.wait_notices(root.id, 1).await;
    assert_eq!(events.notice_turns(root.id), [child.id]);
    let notice = wait_for("notice message persisted", || async {
        rig.user_texts(root.id)
            .await
            .into_iter()
            .find(|text| text.contains(&child.id.to_string()))
    })
    .await;
    assert_eq!(
        notice,
        format!(
            "delegate greeter ({}) finished: completed; call fleet_delegate_output for details\n{NONE_LEFT}",
            child.id
        )
    );

    // The answer is pulled with the output tool.
    let out = rig
        .call(
            root.id,
            "fleet_delegate_output",
            &json!({"delegate": child.id}),
        )
        .await;
    assert_eq!(out["ok"], true);
    assert_eq!(out["status"], "completed");
    assert_eq!(out["result_available"], true);
    assert_eq!(out["answer"]["text"], answer);
    assert_eq!(out["answer"]["truncated"], false);
    // Reading changes nothing: still one notice, still notified.
    assert_eq!(events.notice_turns(root.id).len(), 1);
}

async fn attach_source(rig: &Rig) -> Worktree {
    let trees = &rig.kernel.worktrees;
    let ctx = RequestCtx::internal();
    let entry = trees.attach(&ctx, rig.project, rig.source.clone(), None);
    entry.await.unwrap().worktree
}

async fn file_caller(drivers: DriverRegistry) -> (Rig, Session) {
    let base = tempfile::tempdir_in(std::env::home_dir().unwrap()).unwrap();
    let mut rig = rig_in(DaemonConfig::default(), drivers, base).await;
    rig.worktree = attach_source(&rig).await.id;
    let root = rig.root(FAST).await;
    (rig, root)
}

async fn refuse_file(rig: &Rig, caller: SessionId, path: &Path) {
    let args = json!({"prompt_file": path});
    let (out, _) = rig.host_call(caller, "fleet_delegate", args).await;
    assert_eq!(out["error"]["code"], "invalid_request");
    assert_eq!(out["error"]["message"], "prompt_file_unreadable");
}

#[tokio::test]
async fn file_title_is_private() {
    let (rig, root) = file_caller(drivers()).await;
    let events = Events::start(&rig.kernel);
    let marker = "sample task text";
    let path = root.cwd.join("task");
    std::fs::write(&path, held_prompt(marker)).unwrap();
    let args = json!({"prompt_file": path});
    let (out, child) = rig.delegate_row(root.id, args).await;
    let title = format!("prompt file {:.12}", out["prompt_sha256"].as_str().unwrap());
    assert_eq!(out["title"], title);
    assert!(!out.to_string().contains(marker));
    assert_eq!(child.title.as_str(), title);
    rig.held_question(child.id).await;
    rig.kernel.sessions.stop(child.id).await.unwrap();
    let done = rig.reported(root.id, child.id).await;
    assert_eq!(done.description.as_str(), title);
    events.wait_notices(root.id, 1).await;
    rig.wait_idle(root.id).await;
    let notice = rig.user_text(root.id).await;
    assert!(notice.contains(&title) && !notice.contains(marker));
    for body in events.all() {
        if !matches!(&body, EventBody::Session { event, .. } if event.session == child.id) {
            assert!(!json!(body).to_string().contains(marker));
        }
    }
}

// Uses super::handoff::reference_recorder while mod handoff is Unix-only.
#[cfg(unix)]
#[tokio::test]
async fn file_reference_is_literal() {
    let (driver, frames) = super::handoff::reference_recorder(HarnessKind::Claude);
    let (rig, root) = file_caller(drivers().with(driver)).await;
    let path = root.cwd.join("task");
    let text = "@./README\r\n";
    std::fs::write(&path, text).unwrap();
    let file = json!({"harness": "claude", "prompt_file": path});
    let inline = json!({"harness": "claude", "prompt": text});
    rig.delegate_row(root.id, file).await;
    rig.delegate_row(root.id, inline).await;
    let absolute = format!("@{}", root.cwd.join("README").display());
    assert_eq!(frames()[1], TurnInput::text(absolute));
    assert_eq!(frames()[0], TurnInput::text(text));
}

#[tokio::test]
async fn file_refuses_external_hard_link() {
    let (rig, root) = file_caller(drivers()).await;
    let source = root.cwd.with_file_name("external");
    let link = root.cwd.join("link");
    std::fs::write(&source, "task").unwrap();
    std::fs::hard_link(source, &link).unwrap();
    refuse_file(&rig, root.id, &link).await;
}

// Uses Unix mkfifo, /dev/null, and rustix non-blocking open.
#[cfg(unix)]
#[tokio::test]
async fn file_specials_have_deadline() {
    use rustix::fs::{Mode, OFlags, open};
    let (rig, root) = file_caller(drivers()).await;
    let fifo = root.cwd.join("fifo");
    let status = Command::new("mkfifo").arg(&fifo).status().unwrap();
    assert!(status.success());
    let limit = Duration::from_secs(5);
    for path in [Path::new("/dev/null"), fifo.as_path()] {
        let call = refuse_file(&rig, root.id, path);
        if tokio::time::timeout(limit, call).await.is_err() {
            drop(open(&fifo, OFlags::RDWR | OFlags::NONBLOCK, Mode::empty()).unwrap());
            panic!("prompt file timeout");
        }
    }
}

#[tokio::test]
async fn file_without_checkout_only_temp() {
    let rig = rig(limits()).await;
    let outside = tempfile::tempdir_in(std::env::home_dir().unwrap()).unwrap();
    let mut request = create(FAST, rig.worktree);
    request.worktree = None;
    request.cwd = Some(outside.path().canonicalize().unwrap());
    let ctx = RequestCtx::internal();
    let root = rig.kernel.sessions.create(&ctx, request).await.unwrap();
    assert_eq!((root.worktree_id, root.checkout), (None, None));
    let path = root.cwd.join("task");
    std::fs::write(&path, "task").unwrap();
    refuse_file(&rig, root.id, &path).await;
    let args = json!({"prompt_file": rig.source.join("README")});
    rig.delegate_row(root.id, args).await;
}

#[tokio::test]
async fn file_checkout_root_must_be_canonical() {
    let (rig, root) = file_caller(drivers()).await;
    let path = root.cwd.join("README");
    let target = root.cwd.with_file_name("target");
    let temp = std::env::temp_dir().canonicalize().unwrap();
    assert_eq!(root.cwd.canonicalize().unwrap(), root.cwd);
    assert!(!target.starts_with(temp));
    let args = json!({"prompt_file": path});
    let (_, child) = rig.delegate_row(root.id, args).await;
    rig.reported(root.id, child.id).await;
    assert_eq!(rig.user_texts(child.id).await, ["hello\n"]);

    std::fs::rename(&root.cwd, &target).unwrap();
    crate::link_dir(&target, &root.cwd).unwrap();
    assert_eq!(root.cwd.canonicalize().unwrap(), target);
    refuse_file(&rig, root.id, &target.join("README")).await;
}

#[tokio::test]
async fn file_refuses_other_checkouts() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let trees = &rig.kernel.worktrees;
    let ctx = RequestCtx::internal();
    let other = trees.create(&ctx, rig.project, None, None, None).await;
    let attached = attach_source(&rig).await;
    for tree in [other.unwrap().worktree, attached] {
        let path = tree.path.join("README");
        assert!(path.is_file());
        refuse_file(&rig, root.id, &path).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_preserves_bytes() {
    use sha2::{Digest, Sha256};

    let base = tempfile::tempdir_in(std::env::home_dir().unwrap()).unwrap();
    let rig = rig_in(DaemonConfig::default(), drivers(), base).await;
    let root = rig.root(FAST).await;
    let path = root.cwd.join("task");
    let text = "  first\r\nsecond λ\t\r\n";
    std::fs::write(&path, text).unwrap();
    let real = path.canonicalize().unwrap();
    assert!(!real.starts_with(std::env::temp_dir().canonicalize().unwrap()));
    let hash = data_encoding::HEXLOWER.encode(&Sha256::digest(text.as_bytes()));
    let args = json!({"prompt_file": path, "expect_prompt_sha256": hash.to_ascii_uppercase()});
    let (out, failed) = rig.host_call(root.id, "fleet_delegate", args).await;
    assert!(!failed, "{out}");
    assert_eq!(out["prompt_sha256"], hash);
    assert_eq!(out["prompt_bytes"], text.len());
    let child = id_of(&out, "delegate");
    rig.reported(root.id, child).await;
    assert_eq!(rig.user_texts(child).await, [text]);
    let replies = rig.texts(child, Role::Assistant).await;
    assert_eq!(replies, [format!("echo: {text}")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_hash_starts_nothing() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let path = rig.source.join("task");
    std::fs::write(&path, "task").unwrap();
    for args in [
        json!({"prompt": "task", "expect_prompt_sha256": "0".repeat(64)}),
        json!({"prompt": "task", "expect_prompt_sha256": "bad"}),
        json!({"prompt_file": path, "expect_prompt_sha256": "0".repeat(64)}),
    ] {
        let (out, _) = rig.host_call(root.id, "fleet_delegate", args).await;
        assert_eq!(out["error"]["code"], "invalid_request");
        let message = out["error"]["message"].as_str().unwrap();
        assert!(message.contains("prompt_sha256_mismatch"));
    }
    let filter = SessionFilter {
        parent: Some(root.id),
        ..SessionFilter::default()
    };
    let children = rig
        .kernel
        .sessions
        .list(filter, PageRequest::first(1))
        .await
        .unwrap();
    assert!(children.items.is_empty());
    assert!(rig.delegations(root.id).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exclusive_prompt_source() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let both = json!({"prompt": "task", "prompt_file": "task"});
    for args in [both, json!({})] {
        let (out, _) = rig.host_call(root.id, "fleet_delegate", args).await;
        assert_eq!(out["error"]["code"], "invalid_request");
        let message = out["error"]["message"].as_str().unwrap();
        assert!(message.contains("exactly one"));
    }
    assert!(rig.delegations(root.id).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receipt_matches_prompt() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let hash = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    let args = json!({"message": "  abc\n", "expect_prompt_sha256": hash});
    let (out, _) = rig.host_call(root.id, "fleet_delegate", args).await;
    assert_eq!(out["prompt_sha256"], hash);
    assert_eq!(out["prompt_bytes"], 3);
}

// Uses Unix mkfifo, regular-file symlinks, and /etc/hosts.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prompt_file_boundary() {
    use std::os::unix::fs::symlink;

    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    rig.set_limits(&[("max_prompt_bytes", Some(1024))]).await;
    let dir = &rig.source;
    let protected = rig.home.join("task");
    std::fs::write(&protected, "private text").unwrap();
    std::fs::write(dir.join("task"), "task").unwrap();
    std::fs::write(dir.join("large"), "x".repeat(1025)).unwrap();
    std::fs::write(dir.join("blank"), " \r\n").unwrap();
    std::fs::write(dir.join("binary"), [0xff]).unwrap();
    symlink(dir, dir.join("link")).unwrap();
    symlink(dir.join("task"), dir.join("leaf")).unwrap();
    let fifo = dir.join("fifo");
    let status = Command::new("mkfifo").arg(&fifo).status().unwrap();
    assert!(status.success());
    for path in [
        Path::new("/etc/hosts").canonicalize().unwrap(),
        protected,
        PathBuf::from("task"),
        dir.join("../src/task"),
        dir.join("link/task"),
        dir.join("leaf"),
        fifo,
        dir.clone(),
        dir.join("large"),
        dir.join("blank"),
        dir.join("binary"),
    ] {
        let args = json!({"prompt_file": path});
        let (out, _) = rig.host_call(root.id, "fleet_delegate", args).await;
        assert_eq!(
            out["error"]["code"],
            "invalid_request",
            "{}",
            path.display()
        );
        let message = out["error"]["message"].as_str().unwrap();
        assert!(
            message.contains("prompt_file_unreadable"),
            "{}",
            path.display()
        );
        assert!(!message.contains("private text"));
    }
    assert!(rig.delegations(root.id).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_prompt_refuses_settings_edit() {
    let rig = rig(limits()).await;
    rig.set_limits(&[("max_tree_concurrency", Some(1))]).await;
    let root = rig.root(FAST).await;
    let (_, busy) = delegate(&rig, root.id, &held_prompt("wait"), FAST).await;
    let args = json!({"prompt_file": root.cwd.join("README"), "model": "fake-fast"});
    let (out, _) = rig.host_call(root.id, "fleet_delegate", args).await;
    assert_eq!(out["status"], "queued");
    assert_eq!(out["model"], "fake-fast");
    let child = id_of(&out, "delegate");
    let edit = json!({"delegate": child, "message": "more", "model": "fake-deep"});
    let (reply, _) = rig.host_call(root.id, "fleet_delegate_message", edit).await;
    assert_eq!(reply["error"]["code"], "conflict");
    let record = rig.delegation(root.id, child).await;
    assert_eq!(record.status, DelegationStatus::Queued);
    rig.release_turn(busy).await;
    rig.reported(root.id, child).await;
    assert_eq!(rig.session(child).await.model.as_deref(), Some("fake-fast"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_merge_keeps_file_prompt() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let hold = json!({"prompt": held_prompt("hold"), "agent": FAST});
    let (hog, _) = rig.host_call(root.id, "fleet_delegate", hold).await;
    let path = rig.source.join("task");
    std::fs::write(&path, "task\n").unwrap();
    let args = json!({"prompt_file": path});
    let (out, _) = rig.host_call(root.id, "fleet_delegate", args).await;
    assert_eq!(out["status"], "queued");
    assert_eq!(out["prompt_bytes"], 5);
    let child = id_of(&out, "delegate");
    let args = json!({"delegate": child, "message": "more"});
    let (out, _) = rig.host_call(root.id, "fleet_delegate_message", args).await;
    assert_eq!(out["error"]["code"], "conflict");
    rig.release_turn(id_of(&hog, "delegate")).await;
    rig.reported(root.id, child).await;
    assert_eq!(rig.user_texts(child).await, ["task\n"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn arguments_in_both_spellings_and_prefixed_names_work_and_errors_are_clear() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;

    // Codex spelling (`message`, `task_name`) through a namespaced name.
    let (out, failed) = rig
        .host_call(
            root.id,
            "mcp__fleet__fleet_delegate",
            json!({"message": "do it", "task_name": "codex style"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["title"], "codex style");

    // Bad calls say what is wrong.
    let (out, failed) = rig.host_call(root.id, "fleet_delegate", json!({})).await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "invalid_request");
    assert!(out["error"]["message"].as_str().unwrap().contains("prompt"));
    let (out, _) = rig.host_call(root.id, "fleet_nope", json!({})).await;
    assert_eq!(out["error"]["code"], "invalid_request");
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate_output",
            json!({"delegate": "not-an-id"}),
        )
        .await;
    assert_eq!(out["error"]["code"], "invalid_request");
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate_output",
            json!({"delegate": SessionId::new()}),
        )
        .await;
    assert_eq!(out["error"]["code"], "not_found");

    // Another family that is not registered.
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "harness": "acp"}),
        )
        .await;
    assert_eq!(out["error"]["code"], "route_unavailable");
    assert!(
        out["error"]["message"]
            .as_str()
            .unwrap()
            .contains("available: ")
    );

    // The host is bound to a live session: a stopped one cannot call.
    let other = rig.root(FAST).await;
    rig.kernel.sessions.stop(other.id).await.unwrap();
    let (out, failed) = rig
        .host_call(other.id, "fleet_delegate", json!({"prompt": "x"}))
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "parent_unavailable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_does_not_pick_antigravity_when_it_names_only_acp() {
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};

    let bin = tempfile::tempdir().unwrap();
    let mut preset =
        AcpAgentConfig::antigravity(bin.path().join("agy"), bin.path(), "unused", None, false);
    preset.antigravity_preset = Some(fleet_core::endpoint::AntigravityPreset::AutoRegistered);
    let acp = AcpDriver::new(AcpDriverConfig::new().agent(preset));
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        drivers().with(Arc::new(acp)),
    )
    .await;
    let root = rig.root(FAST).await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "hello", "harness": "acp"}),
        )
        .await;
    assert!(failed, "{out}");
    assert!(
        out["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("no ACP agent selected")),
        "{out}"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_generic_delegate_does_not_inherit_auto_registered_antigravity() {
    use fleet_core::endpoint::AntigravityPreset;
    use fleet_harness::AgentInfo;

    struct PresetAcp(FakeDriver, Option<AntigravityPreset>);
    #[async_trait]
    impl HarnessDriver for PresetAcp {
        fn kind(&self) -> HarnessKind {
            HarnessKind::Acp
        }

        fn capabilities(&self, agent: Option<&str>) -> Capabilities {
            self.0.capabilities(agent)
        }

        fn agents(&self) -> Vec<AgentInfo> {
            vec![AgentInfo {
                id: "antigravity".into(),
                display_name: "Antigravity".into(),
                unavailable_reason: None,
                antigravity_preset: self.1,
            }]
        }

        fn default_agent(&self) -> Option<String> {
            Some("regular-acp".into())
        }

        async fn open(
            &self,
            spec: SessionSpec,
            sink: EventSink,
        ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
            self.0.open(spec, sink).await
        }
    }

    for (preset, generic_agent) in [
        (Some(AntigravityPreset::AutoRegistered), "regular-acp"),
        (Some(AntigravityPreset::Explicit), "antigravity"),
        (None, "antigravity"),
    ] {
        let rig = rig_with_drivers(
            DaemonConfig {
                limits: limits().into(),
                ..DaemonConfig::default()
            },
            drivers().with(Arc::new(PresetAcp(FakeDriver::default(), preset))),
        )
        .await;
        let mut req = create("antigravity", rig.worktree);
        req.harness.kind = HarnessKind::Acp;
        let root = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap();
        for (args, expected) in [
            (json!({"prompt": "hello"}), generic_agent),
            (
                json!({"prompt": "hello", "agent": "antigravity"}),
                "antigravity",
            ),
        ] {
            let (out, failed) = rig.host_call(root.id, "fleet_delegate", args).await;
            assert!(!failed, "{out}");
            let child = rig.session(id_of(&out, "delegate")).await;
            assert_eq!(child.harness.agent.as_deref(), Some(expected));
        }
        rig.kernel.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_full_access_delegate_cannot_start_under_a_lower_mode() {
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};

    let bin = tempfile::tempdir().unwrap();
    let preset =
        AcpAgentConfig::antigravity(bin.path().join("agy"), bin.path(), "unused", None, false);
    let acp = AcpDriver::new(AcpDriverConfig::new().agent(preset));
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new()
            .with(Arc::new(antigravity_plan_driver()))
            .with(Arc::new(acp)),
    )
    .await;
    for mode in [
        PermissionMode::Ask,
        PermissionMode::AcceptEdits,
        PermissionMode::Plan,
    ] {
        let parent = rig.root_with_mode(mode).await;
        let (out, failed) = rig
            .host_call(
                parent.id,
                "fleet_delegate",
                json!({
                    "prompt": "check command permission",
                    "harness": "acp",
                    "agent": "antigravity",
                    "permission_mode": "full_access",
                }),
            )
            .await;
        assert!(failed, "{out}");
        assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
        assert!(
            out["error"]["message"].as_str().is_some_and(|message| {
                message.contains(&format!("FullAccess exceeds your own ({mode:?})"))
            }),
            "{out}"
        );
        assert!(rig.delegations(parent.id).await.is_empty());
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_delegate_opt_out_does_not_block_people() {
    for config in [
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DaemonConfig {
            limits: limits().into(),
            antigravity_delegates: false,
            ..DaemonConfig::default()
        },
    ] {
        let delegates = config.antigravity_delegates;
        let rig = rig_with_drivers(
            config,
            drivers().with(Arc::new(AsKind(FakeDriver::default(), HarnessKind::Acp))),
        )
        .await;
        let root = rig.root(FAST).await;
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": "hello", "harness": "acp", "agent": "antigravity"}),
            )
            .await;
        if delegates {
            assert!(!failed, "default config should allow this delegate: {out}");
            let child = rig.session(id_of(&out, "delegate")).await;
            assert_eq!(child.harness.agent.as_deref(), Some("antigravity"));
            assert_eq!(child.parent, Some(root.id));
        } else {
            assert!(failed, "delegate opt-out should refuse this launch: {out}");
            assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
            assert_eq!(out["error"]["retryable"], false, "{out}");
            assert!(
                out["error"]["message"]
                    .as_str()
                    .is_some_and(|msg| msg.contains("[antigravity] delegates")),
                "{out}"
            );
        }

        let mut req = create("antigravity", rig.worktree);
        req.harness.kind = HarnessKind::Acp;
        let mut person = RequestCtx::internal();
        person.caller = fleet_daemon::ctx::Caller::Person;
        let response = rig
            .kernel
            .handle(
                &person,
                fleet_protocol::request::RequestBody::CreateSession(req),
            )
            .await
            .unwrap();
        let fleet_protocol::response::ResponseBody::Session(person_session) = response else {
            panic!("expected a session: {response:?}");
        };
        assert_eq!(person_session.harness.agent.as_deref(), Some("antigravity"));
        assert!(person_session.parent.is_none());
        rig.kernel.shutdown().await;
    }
}

fn antigravity_plan_driver() -> FakeDriver {
    FakeDriver::new(FakeConfig {
        plan: true,
        ..FakeConfig::default()
    })
}

fn antigravity_launch_drivers(acp: FakeDriver) -> DriverRegistry {
    DriverRegistry::new()
        .with(Arc::new(antigravity_plan_driver()))
        .with(Arc::new(AsKind(acp, HarnessKind::Acp)))
}

async fn antigravity_launch_callers(delegates: bool) -> (Rig, RequestCtx, RequestCtx) {
    antigravity_launch_callers_with_driver(delegates, antigravity_plan_driver()).await
}

async fn antigravity_launch_callers_with_driver(
    delegates: bool,
    acp: FakeDriver,
) -> (Rig, RequestCtx, RequestCtx) {
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};

    let rig = rig_with_drivers(
        DaemonConfig {
            antigravity_delegates: delegates,
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        antigravity_launch_drivers(acp),
    )
    .await;
    let root = rig.root(FAST).await;
    let mut agent = RequestCtx::internal();
    agent.caller = Caller::Session(SessionCaller {
        session: Some(root.id),
        harness: None,
        evidence: Evidence::Credential,
    });
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;
    (rig, agent, person)
}

#[tokio::test]
async fn antigravity_opt_out_blocks_agent_create_only() {
    use fleet_protocol::{request::RequestBody, response::ResponseBody};

    for delegates in [false, true] {
        let (rig, agent, person) = antigravity_launch_callers(delegates).await;
        let mut req = create("antigravity", rig.worktree);
        req.harness.kind = HarnessKind::Acp;
        req.permission_mode = Some(PermissionMode::Plan);
        let agent_create = rig
            .kernel
            .handle(&agent, RequestBody::CreateSession(req.clone()))
            .await;
        if delegates {
            assert!(
                matches!(agent_create.unwrap(), ResponseBody::Session(row) if row.harness == req.harness)
            );
        } else {
            assert!(
                agent_create
                    .unwrap_err()
                    .message
                    .contains("[antigravity] delegates")
            );
        }
        let target = req.harness.clone();
        let response = rig
            .kernel
            .handle(&person, RequestBody::CreateSession(req))
            .await
            .unwrap();
        assert!(matches!(response, ResponseBody::Session(row) if row.harness == target));
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn antigravity_opt_out_keeps_a_successful_keyed_create_replay() {
    use fleet_daemon::ctx::{Caller, Evidence};
    use fleet_protocol::{
        request::{RequestBody, RequestMeta},
        response::ResponseBody,
    };

    let (rig, mut agent, _) = antigravity_launch_callers(true).await;
    let Caller::Session(caller) = &mut agent.caller else {
        panic!("expected a session caller");
    };
    caller.harness = Some(process_identity(std::process::id()));
    caller.evidence = Evidence::Tree;
    let mut req = create("antigravity", rig.worktree);
    req.harness.kind = HarnessKind::Acp;
    req.permission_mode = Some(PermissionMode::Plan);
    agent.meta = RequestMeta::idempotent("original-create");
    let response = rig
        .kernel
        .handle(&agent, RequestBody::CreateSession(req.clone()))
        .await
        .unwrap();
    let ResponseBody::Session(original) = response else {
        panic!("expected recorded session: {response:?}");
    };
    rig.kernel.shutdown().await;

    let acp = antigravity_plan_driver().recording();
    let restarted = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        DaemonConfig {
            antigravity_delegates: false,
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        antigravity_launch_drivers(acp.clone()),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let replay = restarted
        .handle(&agent, RequestBody::CreateSession(req.clone()))
        .await
        .unwrap();
    assert!(matches!(replay, ResponseBody::Session(row) if row.id == original.id));
    assert!(acp.resume_refs(original.id).is_empty());

    agent.meta = RequestMeta::idempotent("new-create");
    let refused = restarted
        .handle(&agent, RequestBody::CreateSession(req))
        .await
        .unwrap_err();
    assert!(refused.message.contains("[antigravity] delegates"));
    restarted.shutdown().await;
}

#[tokio::test]
async fn antigravity_opt_out_does_not_park_a_live_session_for_settings() {
    use fleet_core::Change;
    use fleet_protocol::{
        request::{RequestBody, SendOptions, SendTurnIfBusy},
        response::ResponseBody,
    };

    let acp = antigravity_plan_driver().recording();
    let (rig, agent, person) = antigravity_launch_callers_with_driver(false, acp.clone()).await;
    let mut req = create("antigravity", rig.worktree);
    req.harness.kind = HarnessKind::Acp;
    req.permission_mode = Some(PermissionMode::Plan);
    req.model = Some("fake-deep".into());
    let row = rig.kernel.sessions.create(&person, req).await.unwrap();
    rig.run(row.id, "make a native conversation").await;
    let ResponseBody::Session(before) = rig
        .kernel
        .handle(
            &person,
            RequestBody::UpdateSessionSettings {
                id: row.id,
                model: Change::Reset,
                reasoning_effort: Change::Keep,
                permission_mode: None,
                speed: None,
                handoff: None,
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected a session")
    };
    assert_eq!(before.state, SessionState::Idle);
    assert!(before.native.id.is_some());
    assert_eq!(acp.resume_refs(row.id), [None]);
    let send = || RequestBody::SendTurn {
        session: row.id,
        input: TurnInput::text("next turn"),
        options: SendOptions::default(),
        if_busy: SendTurnIfBusy::default(),
        source_label: None,
    };

    let refused = rig.kernel.handle(&agent, send()).await.unwrap_err();
    assert!(refused.message.contains("[antigravity] delegates"));
    assert!(rig.kernel.sessions.is_live(row.id));
    let after = rig.session(row.id).await;
    assert_eq!(after.state, before.state);
    assert_eq!(after.native, before.native);
    assert_eq!(acp.resume_refs(row.id), [None]);

    rig.kernel.handle(&person, send()).await.unwrap();
    rig.wait_idle(row.id).await;
    assert!(rig.kernel.sessions.is_live(row.id));
    assert_eq!(acp.resume_refs(row.id), [None, Some(before.native)]);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn antigravity_opt_out_blocks_agent_cold_send_only() {
    Box::pin(assert_antigravity_cold_open_policy("send")).await;
}

#[tokio::test]
async fn antigravity_opt_out_blocks_agent_cold_resume_only() {
    Box::pin(assert_antigravity_cold_open_policy("resume")).await;
}

#[tokio::test]
async fn antigravity_opt_out_blocks_agent_interrupted_resume_only() {
    Box::pin(assert_antigravity_cold_open_policy("interrupted resume")).await;
}

#[tokio::test]
async fn antigravity_opt_out_leaves_a_live_plan_untouched_on_agent_implement() {
    Box::pin(assert_antigravity_live_plan_refusal(None)).await;
}

#[tokio::test]
async fn antigravity_opt_out_leaves_a_live_plan_untouched_on_agent_feedback() {
    Box::pin(assert_antigravity_live_plan_refusal(Some(
        "Use smaller steps in the plan",
    )))
    .await;
}

async fn assert_antigravity_live_plan_refusal(feedback: Option<&str>) {
    use fleet_core::event::{Decision, DecisionEffect};
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    use fleet_protocol::request::RequestBody;

    let acp = FakeDriver::new(FakeConfig {
        plan: true,
        sticky_mode: true,
        ..FakeConfig::default()
    })
    .recording();
    let (rig, mut agent, person) = antigravity_launch_callers_with_driver(false, acp.clone()).await;
    let root = rig.root_with_mode(PermissionMode::FullAccess).await;
    let process = TestProcess::spawn();
    let identity = process_identity(process.pid());
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        root.id,
        PermissionMode::FullAccess,
    );
    agent.caller = Caller::Session(SessionCaller {
        session: Some(root.id),
        harness: Some(identity),
        evidence: Evidence::Credential,
    });
    let mut req = create("antigravity", rig.worktree);
    req.harness.kind = HarnessKind::Acp;
    req.permission_mode = Some(PermissionMode::Plan);
    let row = rig.kernel.sessions.create(&person, req).await.unwrap();
    rig.send(row.id, "draft it\n!plan \"# Draft\"").await;
    let request = wait_for("the saved plan", || async {
        rig.session(row.id)
            .await
            .pending_plan
            .map(|plan| plan.request)
    })
    .await;
    rig.wait_idle(row.id).await;
    let before = rig.kernel.sessions.detail(row.id).await.unwrap();
    let respond = |decision| RequestBody::RespondApproval {
        session: row.id,
        request,
        decision,
    };
    let implement = || Decision::Selected {
        option: fleet_core::plan::IMPLEMENT.into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    };
    let decision = feedback.map_or_else(implement, |text| Decision::Answered { text: text.into() });
    let refused = rig.kernel.handle(&agent, respond(decision)).await;
    let after = rig.kernel.sessions.detail(row.id).await.unwrap();
    assert_eq!(
        after.session.pending_plan, before.session.pending_plan,
        "the refused answer must leave the recorded plan untouched"
    );
    assert_eq!(
        after.session.state, before.session.state,
        "the refused answer must not park the live session"
    );
    assert_eq!(after.session.permission_mode, PermissionMode::Plan);
    assert_eq!(after.session, before.session);
    assert_eq!(after.pending_approvals, before.pending_approvals);
    assert!(rig.kernel.sessions.is_live(row.id));
    assert_eq!(acp.resume_refs(row.id), [None]);
    let error = refused.unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unauthorized);
    assert!(error.message.contains("[antigravity] delegates"), "{error}");

    rig.kernel
        .handle(&person, respond(implement()))
        .await
        .unwrap();
    let implemented = rig.kernel.sessions.detail(row.id).await.unwrap();
    assert_eq!(implemented.session.permission_mode, PermissionMode::Ask);
    assert!(
        implemented
            .pending_approvals
            .iter()
            .all(|approval| approval.id != request)
    );
    assert!(rig.kernel.sessions.is_live(row.id));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn antigravity_opt_out_blocks_agent_plan_feedback_that_would_reopen_it() {
    use fleet_core::event::Decision;
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    use fleet_protocol::request::RequestBody;

    let (rig, mut agent, person) = antigravity_launch_callers(false).await;
    let root = rig.root_with_mode(PermissionMode::FullAccess).await;
    let process = TestProcess::spawn();
    let identity = process_identity(process.pid());
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        root.id,
        PermissionMode::FullAccess,
    );
    agent.caller = Caller::Session(SessionCaller {
        session: Some(root.id),
        harness: Some(identity),
        evidence: Evidence::Credential,
    });
    let mut req = create("antigravity", rig.worktree);
    req.harness.kind = HarnessKind::Acp;
    req.permission_mode = Some(PermissionMode::Plan);
    let row = rig.kernel.sessions.create(&person, req).await.unwrap();
    rig.send(row.id, "draft it\n!plan \"# Draft\"").await;
    let request = wait_for("the saved plan", || async {
        rig.session(row.id)
            .await
            .pending_plan
            .map(|plan| plan.request)
    })
    .await;
    rig.kernel.sessions.park(row.id).await.unwrap();
    let respond = || RequestBody::RespondApproval {
        session: row.id,
        request,
        decision: Decision::Answered {
            text: "smaller steps".into(),
        },
    };
    let error = rig.kernel.handle(&agent, respond()).await.unwrap_err();
    assert!(error.message.contains("[antigravity] delegates"), "{error}");
    assert!(!rig.kernel.sessions.is_live(row.id));
    rig.kernel.handle(&person, respond()).await.unwrap();
    assert!(rig.kernel.sessions.is_live(row.id));
    rig.kernel.shutdown().await;
}

async fn assert_antigravity_cold_open_policy(action: &str) {
    use fleet_core::model::{Interruption, InterruptionCause};
    use fleet_protocol::{
        request::{RequestBody, SendOptions, SendTurnIfBusy},
        response::ResponseBody,
    };

    let (rig, agent, person) = antigravity_launch_callers(false).await;
    let mut req = create("antigravity", rig.worktree);
    req.harness.kind = HarnessKind::Acp;
    req.permission_mode = Some(PermissionMode::Plan);
    let row = rig.kernel.sessions.create(&person, req).await.unwrap();
    rig.run(row.id, "make a native conversation").await;
    let send = || RequestBody::SendTurn {
        session: row.id,
        input: TurnInput::text("next turn"),
        options: SendOptions::default(),
        if_busy: SendTurnIfBusy::default(),
        source_label: None,
    };
    if action == "send" {
        rig.kernel.handle(&agent, send()).await.unwrap();
        rig.wait_idle(row.id).await;
    }
    rig.kernel.sessions.park(row.id).await.unwrap();
    if action == "interrupted resume" {
        let mut parked = rig.session(row.id).await;
        parked.interrupted = Some(Box::new(Interruption {
            at: fleet_core::Timestamp::now(),
            cause: InterruptionCause::Crash,
            mid_turn: false,
            cancelled_approvals: 0,
            continued: false,
            resume_error: None,
            limit: None,
        }));
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(parked))
            .await
            .unwrap();
    }
    let request = || match action {
        "send" => send(),
        "resume" => RequestBody::ResumeSession {
            id: row.id,
            scope: StopScope::Session,
        },
        _ => RequestBody::ResumeInterrupted {
            sessions: vec![row.id],
            all: false,
            continue_turns: false,
            cause: None,
        },
    };
    let refused = rig.kernel.handle(&agent, request()).await;
    let message = match refused {
        Err(error) => error.message,
        Ok(ResponseBody::InterruptedOutcome(out)) => out.failed.first().unwrap().reason.clone(),
        other => panic!("{action} should refuse the cold open: {other:?}"),
    };
    assert!(
        message.contains("[antigravity] delegates"),
        "{action}: {message}"
    );
    assert!(!rig.kernel.sessions.is_live(row.id));
    rig.kernel.handle(&person, request()).await.unwrap();
    assert!(rig.kernel.sessions.is_live(row.id), "person's {action}");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn antigravity_opt_out_blocks_an_agent_from_queuing_a_handoff() {
    Box::pin(assert_antigravity_handoff_policy(true, false)).await;
}

#[tokio::test]
async fn antigravity_opt_out_blocks_an_agent_from_applying_a_live_handoff() {
    Box::pin(assert_antigravity_handoff_policy(false, false)).await;
}

#[tokio::test]
async fn antigravity_opt_out_blocks_an_agent_from_applying_a_cold_handoff() {
    Box::pin(assert_antigravity_handoff_policy(false, true)).await;
}

async fn assert_antigravity_handoff_policy(queue_as_agent: bool, cold: bool) {
    use fleet_protocol::{
        HandoffChange,
        request::{RequestBody, SendOptions, SendTurnIfBusy},
        response::ResponseBody,
    };

    for delegates in [false, true] {
        let (rig, agent, person) = antigravity_launch_callers(delegates).await;
        let target = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("antigravity".into()),
        };
        let mut req = create(FAST, rig.worktree);
        req.permission_mode = Some(PermissionMode::Plan);
        let source = rig.kernel.sessions.create(&person, req).await.unwrap();
        rig.wait_idle(source.id).await;
        let queue = || RequestBody::UpdateSessionSettings {
            id: source.id,
            model: fleet_core::Change::Keep,
            reasoning_effort: fleet_core::Change::Keep,
            permission_mode: None,
            speed: None,
            handoff: Some(HandoffChange::Queue {
                harness: target.clone(),
                force: false,
                covers: None,
            }),
        };
        let send = || RequestBody::SendTurn {
            session: source.id,
            input: fleet_core::event::TurnInput::text("switch harness"),
            options: SendOptions::default(),
            if_busy: SendTurnIfBusy::default(),
            source_label: None,
        };
        if queue_as_agent {
            let agent_queue = rig.kernel.handle(&agent, queue()).await;
            if delegates {
                agent_queue.unwrap();
            } else {
                assert!(
                    agent_queue
                        .unwrap_err()
                        .message
                        .contains("[antigravity] delegates")
                );
                rig.kernel.handle(&person, queue()).await.unwrap();
            }
        } else {
            rig.kernel.handle(&person, queue()).await.unwrap();
        }
        if cold {
            rig.kernel.sessions.park(source.id).await.unwrap();
        }
        if queue_as_agent && !delegates {
            rig.kernel.handle(&person, send()).await.unwrap();
        } else if !delegates {
            let agent_send = rig.kernel.handle(&agent, send()).await;
            assert!(
                agent_send
                    .unwrap_err()
                    .message
                    .contains("[antigravity] delegates")
            );
            let unchanged = rig.session(source.id).await;
            assert_eq!(unchanged.harness, source.harness);
            assert!(unchanged.handoff.unwrap().pending.is_some());
            // A conditional send runs on the old agent, and the handoff waits.
            let mut notice = send();
            if let RequestBody::SendTurn { options, .. } = &mut notice {
                options.if_state = Some(vec![SessionStateKind::Idle, SessionStateKind::Parked]);
            }
            let sent = rig.kernel.handle(&agent, notice).await.unwrap();
            let ResponseBody::TurnStarted { turn } = sent else {
                panic!("no turn: {sent:?}")
            };
            wait::turn_ended(&rig.kernel, source.id, turn).await;
            rig.wait_idle(source.id).await;
            let stayed = rig.session(source.id).await;
            assert_eq!(stayed.harness, source.harness);
            assert!(stayed.handoff.unwrap().pending.is_some());
            if cold {
                rig.kernel.sessions.park(source.id).await.unwrap();
            }
            rig.kernel.handle(&person, send()).await.unwrap();
        } else {
            rig.kernel.handle(&agent, send()).await.unwrap();
        }
        assert_eq!(rig.session(source.id).await.harness, target);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_startup_recovery_continues_by_default_and_honors_opt_out() {
    use fleet_daemon::ctx::Caller;
    use fleet_protocol::{request::RequestBody, response::ResponseBody};

    for expect_continuation in [true, false] {
        let mut config = DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        };
        if !expect_continuation {
            config.antigravity_auto_resume = false;
        }
        let registry = |fake| drivers().with(Arc::new(AsKind(fake, HarnessKind::Acp)));
        let rig = rig_with_drivers(config.clone(), registry(FakeDriver::default())).await;
        let mut req = create("antigravity", rig.worktree);
        req.harness.kind = HarnessKind::Acp;
        let row = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap();
        let turn = rig
            .send(row.id, &held_prompt("work interrupted by restart"))
            .await;
        assert_eq!(rig.held_question(row.id).await.turn, turn);
        rig.kernel.shutdown().await;

        let fake = FakeDriver::default().recording();
        let restarted = fleet_daemon::test_support::open(
            Paths::new(&rig.home),
            config,
            registry(fake.clone()),
            Supervisor::new(),
        )
        .await
        .unwrap();
        let parked = restarted.sessions.get(row.id).await.unwrap();
        assert_eq!(parked.state, SessionState::Parked);
        assert!(parked.interrupted.as_ref().unwrap().mid_turn);
        let events = Events::start(&restarted);
        restarted.start_restart_recovery();
        let note = wait_for("startup recovery disposition", || async {
            events.all().into_iter().find_map(|body| match body {
                EventBody::Session { event, .. } if event.session == row.id => match event.kind {
                    EventKind::Notice { notice }
                        if matches!(
                            notice.code.as_str(),
                            "restart_continued" | "restart_resume_failed"
                        ) =>
                    {
                        Some(notice)
                    }
                    _ => None,
                },
                _ => None,
            })
        })
        .await;
        if expect_continuation {
            assert_eq!(note.code, "restart_continued", "{}", note.message);
        } else {
            assert_eq!(note.code, "restart_resume_failed", "{}", note.message);
            assert!(note.message.contains("[antigravity] auto_resume = false"));
            assert!(note.message.contains("[antigravity] auto_resume = true"));
            let after = restarted.sessions.get(row.id).await.unwrap();
            assert_eq!(after.state, SessionState::Parked);
            assert_eq!(after.native, parked.native);
            assert_eq!(after.interrupted.unwrap().resume_error, Some(note.message));
            assert!(fake.resume_refs(row.id).is_empty(), "startup opened ACP");
            assert!(events.turn_starts(row.id).is_empty(), "startup sent a turn");

            let mut person = RequestCtx::internal();
            person.caller = Caller::Person;
            let outcome = restarted
                .handle(
                    &person,
                    RequestBody::ResumeInterrupted {
                        sessions: vec![row.id],
                        all: false,
                        continue_turns: true,
                        cause: None,
                    },
                )
                .await
                .unwrap();
            assert!(
                matches!(outcome, ResponseBody::InterruptedOutcome(ref out) if out.continued == [row.id]),
                "{outcome:?}"
            );
        }
        assert_eq!(fake.resume_refs(row.id), [Some(parked.native)]);
        restarted.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unavailable_antigravity_keeps_its_crashed_native_conversation() {
    use fleet_daemon::ctx::Caller;
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};
    use fleet_protocol::request::RequestBody;

    let config = DaemonConfig {
        limits: limits().into(),
        ..DaemonConfig::default()
    };
    let available = |fake| drivers().with(Arc::new(AsKind(fake, HarnessKind::Acp)));
    let rig = rig_with_drivers(config.clone(), available(FakeDriver::default())).await;
    let mut req = create("antigravity", rig.worktree);
    req.harness.kind = HarnessKind::Acp;
    req.worktree = None;
    req.cwd = Some(rig.source.clone());
    let row = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    rig.run(row.id, "make a native conversation").await;
    rig.kernel.sessions.park(row.id).await.unwrap();
    let mut crashed = rig.session(row.id).await;
    assert!(crashed.native.id.is_some());
    crashed.state = SessionState::Running {
        turn: TurnId::new(),
    };
    let due = fleet_core::ItemId::new();
    crashed.handoff = Some(Box::new(fleet_core::handoff::Handoff {
        due: Some(due),
        due_sent: Some(fleet_core::ItemId::new()),
        ..Default::default()
    }));
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(crashed.clone()))
        .await
        .unwrap();
    rig.kernel.shutdown().await;

    let mut preset =
        AcpAgentConfig::antigravity(rig.home.join("agy"), &rig.home, "unused", None, false);
    preset.unavailable_reason = Some("agy is unavailable".into());
    let acp = AcpDriver::new(AcpDriverConfig::new().agent(preset));
    let restarted = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        config.clone(),
        drivers().with(Arc::new(acp)),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let parked = restarted.sessions.get(row.id).await.unwrap();
    assert_eq!(parked.state, SessionState::Parked);
    assert_eq!(parked.native, crashed.native);
    assert_eq!(parked.handoff, crashed.handoff);
    restarted.start_restart_recovery();
    let note = wait_for("Antigravity recovery note", || async {
        restarted
            .sessions
            .get(row.id)
            .await
            .unwrap()
            .interrupted
            .and_then(|mark| mark.resume_error)
    })
    .await;
    assert!(note.contains("agy is unavailable"), "{note}");
    assert!(!restarted.sessions.is_live(row.id));
    restarted.shutdown().await;
    drop(restarted);

    let fake = FakeDriver::default().recording();
    let restarted = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        config,
        available(fake.clone()),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;
    restarted
        .handle(
            &person,
            RequestBody::ResumeSession {
                id: row.id,
                scope: StopScope::Session,
            },
        )
        .await
        .unwrap();
    assert_eq!(fake.resume_refs(row.id), [Some(crashed.native)]);
    restarted.shutdown().await;
}

#[derive(Clone, Copy)]
enum AntigravityRecoveryCase<'a> {
    Unavailable(&'a str),
    Disabled,
    Unregistered,
    AutoResumeDisabled,
    RootModelChoice,
}

fn assert_parked_antigravity_recovery<'a>(
    case: AntigravityRecoveryCase<'a>,
    reason: &'a str,
) -> impl Future<Output = ()> + 'a {
    Box::pin(check_parked_antigravity_recovery(case, reason))
}

async fn check_parked_antigravity_recovery(case: AntigravityRecoveryCase<'_>, reason: &str) {
    use fleet_core::model::{
        Interruption, InterruptionCause, ModelChoiceAttempt, ModelChoiceCandidate,
        ModelChoiceJournal, ModelChoicePhase,
    };
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};

    let config = DaemonConfig {
        antigravity_auto_resume: !matches!(case, AntigravityRecoveryCase::AutoResumeDisabled),
        limits: limits().into(),
        ..DaemonConfig::default()
    };
    let rig = rig_with_drivers(
        config.clone(),
        drivers().with(Arc::new(AsKind(FakeDriver::default(), HarnessKind::Acp))),
    )
    .await;
    let (id, stopped_descendants) = if matches!(case, AntigravityRecoveryCase::RootModelChoice) {
        let mut req = create("antigravity", rig.worktree);
        req.harness.kind = HarnessKind::Acp;
        let row = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap();
        let mut last_turn = rig.run(row.id, FAST).await;
        let mut descendants = Vec::new();
        for hidden in [false, true] {
            let args = if hidden {
                json!({"harness": "codex", "prompt": FAST})
            } else {
                json!({"harness": "acp", "agent": "antigravity", "prompt": FAST})
            };
            let (_, child) = rig.delegate_row(row.id, args).await;
            rig.reported(row.id, child.id).await;
            last_turn = wait_for("root notice turn ended", || async {
                let root = rig.session(row.id).await;
                let turn = root.last_turn?.turn;
                (root.state == SessionState::Idle && turn != last_turn).then_some(turn)
            })
            .await;
            rig.kernel.sessions.stop(child.id).await.unwrap();
            let mut stopped = rig.session(child.id).await;
            assert_eq!(stopped.state, SessionState::Stopped);
            if hidden {
                stopped.hidden = true;
                rig.kernel
                    .deps
                    .store
                    .write(fleet_store::WriteCmd::UpsertSession(stopped))
                    .await
                    .unwrap();
            }
            descendants.push(child.id);
        }
        (row.id, Some([descendants[0], descendants[1]]))
    } else {
        let root = rig.root(FAST).await;
        let (_, child) = rig
            .delegate_row(
                root.id,
                json!({"harness": "acp", "agent": "antigravity", "prompt": FAST}),
            )
            .await;
        rig.wait_idle(child.id).await;
        (child.id, None)
    };
    rig.kernel.sessions.park(id).await.unwrap();
    let mut idle = rig.session(id).await;
    assert!(idle.native.id.is_some());
    let native = idle.native.clone();
    idle.interrupted = Some(Box::new(Interruption {
        at: fleet_core::Timestamp::now(),
        cause: InterruptionCause::Crash,
        mid_turn: false,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }));
    if matches!(
        case,
        AntigravityRecoveryCase::Disabled | AntigravityRecoveryCase::Unregistered
    ) {
        idle.handoff = Some(Box::new(fleet_core::handoff::Handoff {
            due: Some(fleet_core::ItemId::new()),
            ..Default::default()
        }));
    }
    if !matches!(case, AntigravityRecoveryCase::RootModelChoice) {
        idle.state = SessionState::Idle;
    }
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(idle.clone()))
        .await
        .unwrap();
    let revision = fleet_core::RequestId::new();
    if matches!(case, AntigravityRecoveryCase::RootModelChoice) {
        idle.model_choice = Some(Box::new(ModelChoiceJournal {
            version: fleet_core::RequestId::new(),
            attempt: Some(ModelChoiceAttempt {
                phase: ModelChoicePhase::Consuming,
                owner: rig.kernel.bus().epoch().0,
                intent: ModelChoiceCandidate {
                    revision,
                    model: Some("saved-choice".into()),
                    reasoning_effort: None,
                },
                prior_confirmation: None,
            }),
        }));
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpdateModelChoice {
                expected: None,
                session: Box::new(idle),
            })
            .await
            .unwrap();
    }
    rig.kernel.shutdown().await;
    drop(rig.kernel);

    let mut preset =
        AcpAgentConfig::antigravity(rig.home.join("agy"), &rig.home, "unused", None, false);
    let registry = match case {
        AntigravityRecoveryCase::Disabled => drivers(),
        AntigravityRecoveryCase::Unregistered => drivers().with(Arc::new(AcpDriver::new(
            AcpDriverConfig::new().agent(AcpAgentConfig::new("other-acp", "unused")),
        ))),
        _ => {
            if let AntigravityRecoveryCase::Unavailable(reason) = case {
                preset.unavailable_reason = Some(reason.to_owned());
            }
            drivers().with(Arc::new(AcpDriver::new(
                AcpDriverConfig::new().agent(preset),
            )))
        }
    };
    let restarted = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        config,
        registry,
        Supervisor::new(),
    )
    .await
    .unwrap();
    let parked = restarted.sessions.get(id).await.unwrap();
    assert_eq!(parked.state, SessionState::Parked);
    let mut interruption = parked.interrupted.unwrap();
    assert!(!interruption.mid_turn);
    let events = Events::start(&restarted);
    restarted.start_restart_recovery();
    let note = wait_for("parked Antigravity recovery disposition", || async {
        events.all().into_iter().find_map(|body| match body {
            EventBody::Session { event, .. } if event.session == id => match event.kind {
                EventKind::Notice { notice }
                    if matches!(
                        notice.code.as_str(),
                        "restart_resumed" | "restart_resume_failed"
                    ) =>
                {
                    Some(notice)
                }
                _ => None,
            },
            _ => None,
        })
    })
    .await;
    let after = restarted.sessions.get(id).await.unwrap();
    assert_eq!(note.code, "restart_resume_failed", "{}", note.message);
    assert!(note.message.contains(reason), "{}", note.message);
    interruption.resume_error = Some(note.message);
    assert_eq!(after.interrupted, Some(interruption));
    assert_eq!(after.state, SessionState::Parked);
    assert_eq!(after.native, native);
    assert_eq!(after.handoff, parked.handoff);
    assert!(!restarted.sessions.is_live(id));
    if let Some([reopenable, hidden]) = stopped_descendants {
        let mut child = restarted.sessions.get(reopenable).await.unwrap();
        assert_eq!(child.state, SessionState::Stopped);
        let child_interruption = Some(Box::new(Interruption {
            resume_error: None,
            ..(*after.interrupted.clone().unwrap())
        }));
        child.interrupted = child_interruption.clone();
        restarted
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(child))
            .await
            .unwrap();
        let mut person = RequestCtx::internal();
        person.caller = fleet_daemon::ctx::Caller::Person;
        let outcome = restarted
            .sessions
            .resume(&person, id, StopScope::Tree)
            .await
            .unwrap();
        assert_eq!(
            outcome.model_choice_state,
            Some(fleet_protocol::response::ModelChoiceState::Orphaned)
        );
        assert_eq!(outcome.model_choice_candidate.unwrap().revision, revision);
        assert_eq!(outcome.session.state, SessionState::Parked);
        assert_eq!(outcome.session.interrupted, after.interrupted);
        let child = restarted.sessions.get(reopenable).await.unwrap();
        assert_eq!(child.state, SessionState::Parked);
        assert_eq!(outcome.resumed, [reopenable], "{:?}", outcome.refused);
        assert_eq!(child.interrupted, child_interruption);
        assert_eq!(outcome.refused.len(), 1);
        assert_eq!(outcome.refused[0].session, hidden);
        assert!(outcome.refused[0].reason.contains("closed (hidden)"));
        assert_eq!(
            restarted.sessions.get(hidden).await.unwrap().state,
            SessionState::Stopped
        );
        assert!(!restarted.sessions.is_live(id));
    }
    restarted.shutdown().await;
}

#[tokio::test]
async fn idle_antigravity_delegate_without_agy_keeps_its_interruption() {
    let reason = "agy executable not found; Antigravity works after agy is installed and the person restarts Fleet";
    assert_parked_antigravity_recovery(AntigravityRecoveryCase::Unavailable(reason), reason).await;
}

#[tokio::test]
async fn idle_antigravity_delegate_with_an_unsafe_home_keeps_its_interruption() {
    let reason = "Antigravity needs a real UTF-8 directory at $FLEET_HOME/acp/antigravity";
    assert_parked_antigravity_recovery(AntigravityRecoveryCase::Unavailable(reason), reason).await;
}

#[tokio::test]
async fn disabled_antigravity_without_an_acp_driver_keeps_the_delegate_interruption() {
    assert_parked_antigravity_recovery(AntigravityRecoveryCase::Disabled, "no ACP driver").await;
}

#[tokio::test]
async fn unregistered_antigravity_keeps_the_delegate_interruption() {
    assert_parked_antigravity_recovery(AntigravityRecoveryCase::Unregistered, "not registered")
        .await;
}

#[tokio::test]
async fn idle_antigravity_delegate_stays_parked_when_auto_resume_is_disabled() {
    let case = AntigravityRecoveryCase::AutoResumeDisabled;
    assert_parked_antigravity_recovery(case, "auto_resume = false").await;
}

#[tokio::test]
async fn interrupted_resume_opens_an_idle_antigravity_delegate_but_not_codex() {
    use fleet_protocol::{request::RequestBody, response::ResponseBody};

    let config = DaemonConfig::default();
    let registry = || drivers().with(Arc::new(AsKind(FakeDriver::default(), HarnessKind::Acp)));
    let rig = rig_with_drivers(config.clone(), registry()).await;
    let root = rig.root(FAST).await;
    let (_, antigravity) = rig
        .delegate_row(
            root.id,
            json!({"harness": "acp", "agent": "antigravity", "prompt": FAST}),
        )
        .await;
    let (_, codex) = rig
        .delegate_row(root.id, json!({"harness": "codex", "prompt": FAST}))
        .await;
    let sessions = [antigravity.id, codex.id];
    for id in sessions {
        rig.reported(root.id, id).await;
        rig.wait_idle(id).await;
    }
    rig.kernel.shutdown().await;
    drop(rig.kernel);

    let restarted = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        config,
        registry(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    for id in sessions {
        let row = restarted.sessions.get(id).await.unwrap();
        assert_eq!(row.state, SessionState::Parked);
        assert!(!row.interrupted.unwrap().mid_turn);
    }
    let ResponseBody::InterruptedOutcome(outcome) = restarted
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: sessions.to_vec(),
                all: false,
                continue_turns: false,
                cause: None,
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected an interrupted resume outcome");
    };
    assert!(outcome.failed.is_empty(), "{:?}", outcome.failed);
    for (id, live) in [(antigravity.id, true), (codex.id, false)] {
        assert!(outcome.resumed.contains(&id));
        assert_eq!(restarted.sessions.is_live(id), live);
        assert!(
            restarted
                .sessions
                .get(id)
                .await
                .unwrap()
                .interrupted
                .is_none()
        );
    }
    restarted.shutdown().await;
}

#[tokio::test]
async fn interrupted_resume_without_continuation_keeps_mid_turn_antigravity_delegate_parked() {
    let config = DaemonConfig::default();
    let registry = || drivers().with(Arc::new(AsKind(FakeDriver::default(), HarnessKind::Acp)));
    let rig = rig_with_drivers(config.clone(), registry()).await;
    let root = rig.root(FAST).await;
    let prompt = held_prompt("work interrupted by restart");
    let (_, child) = rig
        .delegate_row(
            root.id,
            json!({"harness": "acp", "agent": "antigravity", "prompt": prompt}),
        )
        .await;
    rig.held_question(child.id).await;
    rig.kernel.shutdown().await;
    drop(rig.kernel);

    let paths = Paths::new(&rig.home);
    let kernel = fleet_daemon::test_support::open(paths, config, registry(), Supervisor::new())
        .await
        .unwrap();
    let sessions = &kernel.sessions;
    let saved = sessions.get(child.id).await.unwrap().interrupted.unwrap();
    assert!(saved.mid_turn);
    let ctx = RequestCtx::internal();
    let outcome = sessions
        .resume_interrupted(&ctx, &kernel.broker, vec![child.id], false, false, false)
        .await
        .unwrap();
    assert!(!sessions.is_live(child.id));
    assert!(outcome.continued.is_empty());
    assert_eq!(outcome.failed[0].session, child.id);
    let parked = sessions.get(child.id).await.unwrap();
    assert_eq!(parked.state, SessionState::Parked);
    let retained = parked.interrupted.unwrap();
    assert!(retained.mid_turn);
    assert_eq!(retained.at, saved.at);
    kernel.shutdown().await;
}

#[tokio::test]
async fn restart_recovery_opens_no_idle_antigravity_delegate_below_an_ended_session() {
    let config = DaemonConfig::default();
    let registry = || drivers().with(Arc::new(AsKind(FakeDriver::default(), HarnessKind::Acp)));
    let rig = rig_with_drivers(config.clone(), registry()).await;
    let mut cases = Vec::new();
    for case in ["live", "stopped", "failed", "failed above"] {
        let top = rig.root(FAST).await.id;
        let mut parent = top;
        if case == "failed above" {
            let (_, row) = rig.delegate_row(top, json!({"prompt": FAST})).await;
            parent = row.id;
            rig.reported(top, parent).await;
            rig.wait_idle(parent).await;
        }
        let before = rig.session(parent).await.last_turn.map(|last| last.turn);
        let (_, child) = rig
            .delegate_row(
                parent,
                json!({"harness": "acp", "agent": "antigravity", "prompt": FAST}),
            )
            .await;
        rig.reported(parent, child.id).await;
        rig.wait_idle(child.id).await;
        // A report counts as notified before its turn starts, so an idle parent proves nothing.
        for (id, before) in [(parent, before), (top, None)] {
            wait_for("the report turn ended", || async {
                let row = rig.session(id).await;
                let turn = row.last_turn?.turn;
                (row.state == SessionState::Idle && Some(turn) != before).then_some(())
            })
            .await;
        }
        if case == "stopped" {
            rig.kernel.sessions.stop(top).await.unwrap();
        } else if case != "live" {
            rig.kernel.sessions.park(top).await.unwrap();
            let mut row = rig.session(top).await;
            let reason = "boom".into();
            row.state = SessionState::Failed { reason };
            let write = fleet_store::WriteCmd::UpsertSession(row);
            rig.kernel.deps.store.write(write).await.unwrap();
        }
        cases.push((child.id, case));
    }
    rig.kernel.shutdown().await;
    drop(rig.kernel);

    let paths = Paths::new(&rig.home);
    let kernel = fleet_daemon::test_support::open(paths, config, registry(), Supervisor::new())
        .await
        .unwrap();
    let sessions = &kernel.sessions;
    for &(id, _) in &cases {
        let row = sessions.get(id).await.unwrap();
        assert_eq!(row.state, SessionState::Parked);
        assert!(!row.interrupted.unwrap().mid_turn);
    }
    let ctx = RequestCtx::internal();
    sessions
        .resume_interrupted(&ctx, &kernel.broker, vec![], true, true, true)
        .await
        .unwrap();
    for (id, case) in cases {
        assert_eq!(sessions.is_live(id), case == "live", "{case}");
        let row = sessions.get(id).await.unwrap();
        if case == "live" {
            assert!(row.interrupted.is_none());
            continue;
        }
        let reason = "This Antigravity delegate stays parked because a session above it \
                      in the delegation chain is stopped, failed or missing.";
        assert_eq!(row.state, SessionState::Parked, "{case}");
        let interruption = row.interrupted.unwrap();
        assert_eq!(interruption.resume_error.as_deref(), Some(reason), "{case}");
        // A request opens it below a failed session, but not below a stopped one.
        sessions
            .resume_interrupted(&ctx, &kernel.broker, vec![id], false, true, false)
            .await
            .unwrap();
        assert_eq!(sessions.is_live(id), case != "stopped", "{case}");
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn parked_antigravity_root_with_a_pending_model_choice_is_not_resumed() {
    assert_parked_antigravity_recovery(AntigravityRecoveryCase::RootModelChoice, "remains parked")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_family_delegate_does_not_inherit_the_parents_agent_or_model() {
    let rig = rig(limits()).await;
    let mut req = create(FAST, rig.worktree);
    req.model = Some("parent-model".into());
    let root = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();

    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "hello", "harness": "codex"}),
        )
        .await;
    assert!(!failed, "{out}");
    let child = rig.session(id_of(&out, "delegate")).await;
    assert_eq!(child.harness.kind, HarnessKind::Codex);
    assert_eq!(
        child.harness.agent, None,
        "the fake agent string is the parent's"
    );
    assert_eq!(child.model, None);
    assert_eq!(child.parent, Some(root.id));

    // Same family inherits agent and model; an explicit model wins.
    let (out, _) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": "hello"}))
        .await;
    let same = rig.session(id_of(&out, "delegate")).await;
    assert_eq!(same.harness, root.harness);
    assert_eq!(same.model.as_deref(), Some("parent-model"));
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "hello", "model": "other"}),
        )
        .await;
    assert_eq!(
        rig.session(id_of(&out, "delegate")).await.model.as_deref(),
        Some("other")
    );
}

impl Rig {
    /// A root session on `model` and `effort`.
    async fn root_with(&self, model: Option<&str>, effort: Option<&str>) -> Session {
        let mut req = create(FAST, self.worktree);
        req.model = model.map(Into::into);
        req.reasoning_effort = effort.map(Into::into);
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .expect("create root")
    }

    /// How many worktrees the project has.
    async fn worktree_count(&self) -> usize {
        self.kernel
            .worktrees
            .list(
                Some(self.project),
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("list worktrees")
            .items
            .len()
    }

    /// Delegates with `args` and returns the tool result and the child's row.
    async fn delegate_row(&self, root: SessionId, args: Value) -> (Value, Session) {
        let (out, failed) = self.host_call(root, "fleet_delegate", args).await;
        assert!(!failed, "{out}");
        let row = self.session(id_of(&out, "delegate")).await;
        (out, row)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_can_be_given_a_thinking_effort_under_any_name() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    for key in ["reasoning_effort", "effort", "thinking_effort"] {
        let (out, child) = rig
            .delegate_row(
                root.id,
                json!({"prompt": "think", "model": "fake-deep", key: "high"}),
            )
            .await;
        assert_eq!(child.reasoning_effort.as_deref(), Some("high"), "{key}");
        assert_eq!(child.model.as_deref(), Some("fake-deep"));
        // The caller sees what it got.
        assert_eq!(out["reasoning_effort"], "high", "{out}");
        assert_eq!(out["model"], "fake-deep");
    }
    // Other harness families take an explicit level too.
    let (out, child) = rig
        .delegate_row(
            root.id,
            json!({"prompt": "think", "harness": "codex", "effort": "low"}),
        )
        .await;
    assert_eq!(child.harness.kind, HarnessKind::Codex);
    assert_eq!(child.reasoning_effort.as_deref(), Some("low"));
    assert_eq!(out["reasoning_effort"], "low");

    // Without one the delegate has none, and the result says nothing of it.
    let (out, child) = rig.delegate_row(root.id, json!({"prompt": "x"})).await;
    assert_eq!(child.reasoning_effort, None);
    assert!(out.get("reasoning_effort").is_none(), "{out}");

    // The listing and the output show it, too.
    let (out, child) = rig
        .delegate_row(
            root.id,
            json!({"prompt": "again", "model": "fake-deep", "effort": "medium"}),
        )
        .await;
    let id = id_of(&out, "delegate");
    rig.reported(root.id, id).await;
    let (listing, _) = rig.host_call(root.id, "fleet_delegates", json!({})).await;
    let row = listing["delegates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["delegate"] == json!(id))
        .unwrap();
    assert_eq!(row["reasoning_effort"], "medium", "{row}");
    assert_eq!(row["model"], "fake-deep");
    let (output, _) = rig
        .host_call(root.id, "fleet_delegate_output", json!({"delegate": id}))
        .await;
    assert_eq!(output["reasoning_effort"], "medium", "{output}");
    assert_eq!(output["model"], "fake-deep");
    assert_eq!(child.reasoning_effort.as_deref(), Some("medium"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_effort_the_agent_or_model_refuses_is_rejected_before_anything_starts() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let worktrees = rig.worktree_count().await;

    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "model": "fake-deep", "effort": "xhigh", "worktree": "new"}),
        )
        .await;
    assert!(failed, "{out}");
    assert_eq!(out["error"]["code"], "invalid_request");
    let message = out["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("xhigh") && message.contains("low, medium, high"),
        "the accepted levels are named: {message}"
    );
    // Nothing was created: no delegation, no slot used, no worktree.
    assert!(rig.delegations(root.id).await.is_empty());
    assert_eq!(rig.kernel.broker.tree_stats(root.id).created, 0);
    assert_eq!(rig.worktree_count().await, worktrees);
    let (listing, _) = rig.host_call(root.id, "fleet_delegates", json!({})).await;
    assert!(listing["delegates"].as_array().unwrap().is_empty());

    // The same level on a model that lists no levels gets no verdict.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "model": "fake-fast", "effort": "xhigh"}),
        )
        .await;
    assert!(!failed, "{out}");

    // A blank effort counts as omitted.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "effort": "  "}),
        )
        .await;
    assert!(!failed, "{out}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_parents_effort_is_inherited_only_with_its_agent_and_model() {
    let rig = rig(limits()).await;
    let root = rig.root_with(Some("fake-deep"), Some("medium")).await;

    // Same family, agent and (inherited) model: same effort.
    let (out, child) = rig.delegate_row(root.id, json!({"prompt": "x"})).await;
    assert_eq!(child.model.as_deref(), Some("fake-deep"));
    assert_eq!(child.reasoning_effort.as_deref(), Some("medium"));
    assert_eq!(out["reasoning_effort"], "medium", "{out}");
    // Naming the parent's own model counts as inheriting it.
    let (_, child) = rig
        .delegate_row(root.id, json!({"prompt": "x", "model": "fake-deep"}))
        .await;
    assert_eq!(child.reasoning_effort.as_deref(), Some("medium"));
    // An explicit effort wins.
    let (_, child) = rig
        .delegate_row(root.id, json!({"prompt": "x", "effort": "low"}))
        .await;
    assert_eq!(child.reasoning_effort.as_deref(), Some("low"));

    // A different model: the new model's default.
    let (out, child) = rig
        .delegate_row(root.id, json!({"prompt": "x", "model": "fake-fast"}))
        .await;
    assert_eq!(child.model.as_deref(), Some("fake-fast"));
    assert_eq!(child.reasoning_effort, None);
    assert!(out.get("reasoning_effort").is_none(), "{out}");
    // A different agent of the family: not the parent's agent, model or effort.
    let (_, child) = rig
        .delegate_row(root.id, json!({"prompt": "x", "agent": VERY_SLOW}))
        .await;
    assert_eq!(child.model, None);
    assert_eq!(child.reasoning_effort, None);
    // Another family: nothing is inherited.
    let (_, child) = rig
        .delegate_row(root.id, json!({"prompt": "x", "harness": "codex"}))
        .await;
    assert_eq!(child.harness.kind, HarnessKind::Codex);
    assert_eq!(child.model, None);
    assert_eq!(child.reasoning_effort, None);

    // A parent without an effort passes none on.
    let plain = rig.root_with(Some("fake-deep"), None).await;
    let (_, child) = rig.delegate_row(plain.id, json!({"prompt": "x"})).await;
    assert_eq!(child.reasoning_effort, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_can_change_the_delegates_model_and_effort_for_its_next_turn() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, first) = rig
        .delegate_row(root.id, json!({"prompt": "first", "model": "fake-fast"}))
        .await;
    let child = id_of(&out, "delegate");
    assert_eq!(first.reasoning_effort, None);
    rig.reported(root.id, child).await;
    rig.wait_idle(root.id).await;

    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({
                "delegate": child,
                "message": "think harder",
                "model": "fake-deep",
                "thinking_effort": "high",
            }),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["generation"], 2);
    assert_eq!(out["model"], "fake-deep", "{out}");
    assert_eq!(out["reasoning_effort"], "high");
    let row = rig.session(child).await;
    assert_eq!(row.model.as_deref(), Some("fake-deep"));
    assert_eq!(row.reasoning_effort.as_deref(), Some("high"));
    wait_for("generation 2 done", || async {
        let d = rig.delegation(root.id, child).await;
        (d.generation == 2 && d.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    // The harness was switched before the turn that message started.
    let log = told(child);
    let at = |what: &str| log.iter().position(|w| w == what);
    let second_turn = log.iter().rposition(|w| w == "turn").unwrap();
    assert!(log.iter().filter(|w| *w == "turn").count() >= 2, "{log:?}");
    assert!(at("model:fake-deep").unwrap() < second_turn, "{log:?}");
    assert!(at("effort:high").unwrap() < second_turn, "{log:?}");

    // Omitted means unchanged: only the effort moves.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "calmer", "effort": "low"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["model"], "fake-deep");
    assert_eq!(out["reasoning_effort"], "low");
    let row = rig.session(child).await;
    assert_eq!(row.model.as_deref(), Some("fake-deep"));
    assert_eq!(row.reasoning_effort.as_deref(), Some("low"));
    wait_for("generation 3 done", || async {
        let d = rig.delegation(root.id, child).await;
        (d.generation == 3 && d.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    let (plain, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "as you were"}),
        )
        .await;
    assert!(!failed, "{plain}");
    assert!(plain.get("model").is_none() && plain.get("reasoning_effort").is_none());
    assert_eq!(
        rig.session(child).await.reasoning_effort.as_deref(),
        Some("low")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_with_an_unaccepted_effort_changes_and_sends_nothing() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .delegate_row(root.id, json!({"prompt": "first", "model": "fake-deep"}))
        .await;
    let child = id_of(&out, "delegate");
    rig.reported(root.id, child).await;
    rig.wait_idle(root.id).await;
    let before = told(child);

    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "more", "effort": "max"}),
        )
        .await;
    assert!(failed, "{out}");
    assert_eq!(out["error"]["code"], "invalid_request");
    assert!(
        out["error"]["message"]
            .as_str()
            .unwrap()
            .contains("low, medium, high"),
        "{out}"
    );
    // No new run, no change.
    let d = rig.delegation(root.id, child).await;
    assert_eq!((d.generation, d.status), (1, DelegationStatus::Completed));
    assert_eq!(rig.session(child).await.reasoning_effort, None);
    assert_eq!(told(child), before);
}

/// Holds the next harness steer once armed (it keeps the session's actor busy,
/// so later commands wait in its queue), and records every steer the harness
/// receives.
#[derive(Default, Debug)]
struct SteerGate {
    armed: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    seen: Mutex<Vec<String>>,
}

impl SteerGate {
    fn saw(&self, text: &str) -> bool {
        self.seen.lock().iter().any(|steer| steer.contains(text))
    }
}

/// The fake harness with a [`SteerGate`] on its sessions' steers, optionally
/// reporting one shared real process for every session (a pooled harness).
struct SteerGatedDriver(Arc<SteerGate>, Option<u32>);

#[async_trait]
impl HarnessDriver for SteerGatedDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        FakeDriver::default().capabilities(agent)
    }

    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        FakeDriver::default().models(agent).await
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if let (Some(pid), Some(bind)) = (self.1, &spec.on_process) {
            bind(pid);
        }
        let inner = Flaky(FakeDriver::default()).open(spec, sink).await?;
        Ok(Arc::new(SteerGatedSession {
            inner,
            gate: Arc::clone(&self.0),
        }))
    }
}

/// [`SteerGatedDriver`] whose shared process serves only the first `.1`
/// opens. Later opens bind the fresh process `.2`, as a pool split by mode
/// places a `full_access` session that comes back while the shared process
/// has a lower floor: a pool never puts it there again.
struct SharedFor(SteerGatedDriver, std::sync::atomic::AtomicUsize, u32);

#[async_trait]
impl HarnessDriver for SharedFor {
    fn kind(&self) -> HarnessKind {
        self.0.kind()
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.0.capabilities(agent)
    }

    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        self.0.models(agent).await
    }

    async fn open(
        &self,
        mut spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let shared = self
            .1
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |n| n.checked_sub(1),
            )
            .is_ok();
        if !shared && let Some(bind) = spec.on_process.take() {
            bind(self.2);
        }
        self.0.open(spec, sink).await
    }
}

#[derive(Debug)]
struct SteerGatedSession {
    inner: Arc<dyn HarnessSession>,
    gate: Arc<SteerGate>,
}

#[async_trait]
impl HarnessSession for SteerGatedSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        if self
            .gate
            .armed
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.gate.entered.notify_one();
            self.gate.release.notified().await;
        }
        self.gate
            .seen
            .lock()
            .push(serde_json::to_string(&input).unwrap_or_default());
        self.inner.steer(input).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.inner.interrupt().await
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        self.inner.set_permission_mode(mode).await
    }

    fn parkable(&self) -> bool {
        self.inner.parkable()
    }

    async fn close(
        &self,
        mode: fleet_harness::CloseMode,
    ) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.inner.close(mode).await
    }
}

// A peer message that waits in the recipient's actor queue (behind a held
// steer) while its sender is narrowed is refused at delivery: nothing reaches
// the harness.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_message_waiting_in_the_actor_queue_is_refused_after_the_sender_is_narrowed() {
    let gate = Arc::new(SteerGate::default());
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(SteerGatedDriver(Arc::clone(&gate), None))),
    )
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let mut req = create("fake:steer=1", rig.worktree);
    req.permission_mode = Some(PermissionMode::FullAccess);
    let peer = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    rig.send(peer.id, &held_prompt("hold peer")).await;
    rig.held_question(peer.id).await;
    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let kernel = Arc::clone(&rig.kernel);
    let id = peer.id;
    let blocker =
        tokio::spawn(async move { kernel.sessions.steer(id, TurnInput::text("blocker")).await });
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("the blocking steer reached the harness");
    let host = rig.kernel.broker.tool_host(parent.id);
    let sending = tokio::spawn(async move {
        host.call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_send_message",
            json!({"to": id, "message": "must not cross the narrowing"}),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "the message waits behind the held steer"
    );
    rig.kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    gate.release.notify_one();
    blocker.await.unwrap().unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), sending)
        .await
        .expect("the message settles")
        .expect("the tool call ran");
    let out: Value = serde_json::from_str(&result.text).unwrap();
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    assert!(
        !gate.saw("must not cross the narrowing"),
        "the harness got it"
    );
    rig.release_turn(peer.id).await;
    rig.kernel.shutdown().await;
}

// Stopping the calling session does not raise what its pending message may
// do: the delivery check uses the harness processes captured when the call
// arrived, whose sticky floor (lowered by another session in the same pooled
// process) still holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_the_caller_does_not_raise_its_pending_message() {
    let gate = Arc::new(SteerGate::default());
    let process = TestProcess::spawn();
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(SteerGatedDriver(
            Arc::clone(&gate),
            Some(process.pid()),
        ))),
    )
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, delegate) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("hold delegate"),
                "permission_mode": "full_access",
                "agent": "fake:steer=1",
            }),
        )
        .await;
    rig.held_question(delegate.id).await;
    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let kernel = Arc::clone(&rig.kernel);
    let id = delegate.id;
    let blocker =
        tokio::spawn(async move { kernel.sessions.steer(id, TurnInput::text("blocker")).await });
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("the blocking steer reached the harness");
    // The message passes its first checks at `full_access`, then waits in the
    // delegate's actor queue behind the held steer.
    let host = rig.kernel.broker.tool_host(parent.id);
    let sending = tokio::spawn(async move {
        host.call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate_message",
            json!({"delegate": id, "operation": "steer", "message": "must not cross the stop"}),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "the message waits behind the held steer"
    );
    // An `ask` session joins the pooled process (its sticky floor drops to
    // `ask`), then the caller stops, taking its current identities with it.
    let _ask = rig.root(FAST).await;
    assert_eq!(
        rig.kernel.reach.session_authority(parent.id).await.floor,
        Some(PermissionMode::Ask)
    );
    rig.kernel.sessions.stop(parent.id).await.unwrap();
    gate.release.notify_one();
    blocker.await.unwrap().unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), sending)
        .await
        .expect("the message settles")
        .expect("the tool call ran");
    let out: Value = serde_json::from_str(&result.text).unwrap();
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    assert!(!gate.saw("must not cross the stop"), "the harness got it");
    rig.release_turn(delegate.id).await;
    rig.kernel.shutdown().await;
}

// Exhaust the store's read pool, then poll the call to its cold-target lookup.
// Stopping the caller in that await must not erase its pooled-process floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_the_caller_does_not_raise_its_pending_peer_message() {
    let process = TestProcess::spawn();
    // The target comes back on a process of its own mode.
    let fresh = TestProcess::spawn();
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        // The caller, the target's first open and the Ask session share one
        // process; a later open of the target gets its own.
        DriverRegistry::new().with(Arc::new(SharedFor(
            SteerGatedDriver(Arc::new(SteerGate::default()), Some(process.pid())),
            std::sync::atomic::AtomicUsize::new(3),
            fresh.pid(),
        ))),
    )
    .await;
    let caller = rig.root_with_mode(PermissionMode::FullAccess).await;
    let target = rig.root_with_mode(PermissionMode::FullAccess).await;
    rig.kernel.sessions.park(target.id).await.unwrap();
    let _ask = rig.root(FAST).await; // The shared process now has an Ask floor.
    let mut readers = Vec::new();
    let mut releases = Vec::new();
    for _ in 0..fleet_store::StoreConfig::default().read_pool_size {
        let store = rig.kernel.deps.store.clone();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        readers.push(tokio::spawn(async move {
            store
                .read(move |_| {
                    let _ = entered.send(());
                    let _ = hold.recv(); // Dropping the test's sender also releases this lease.
                    Ok(())
                })
                .await
                .unwrap();
        }));
        releases.push(release);
        tokio::time::timeout(Duration::from_secs(10), ready)
            .await
            .unwrap()
            .unwrap();
    }
    let host = rig.kernel.broker.tool_host(caller.id);
    let mut sending = Box::pin(host.call(
        fleet_harness::ToolCallCtx::default(),
        "fleet_send_message",
        json!({"to": target.id, "message": "must not cross the lookup"}),
    ));
    assert!(
        futures::poll!(&mut sending).is_pending(),
        "held at the cold target lookup"
    );
    tokio::time::timeout(Duration::from_secs(10), rig.kernel.sessions.stop(caller.id))
        .await
        .unwrap()
        .unwrap();
    for release in releases {
        release.send(()).unwrap();
    }
    for reader in readers {
        reader.await.unwrap();
    }
    let result = tokio::time::timeout(Duration::from_secs(10), sending)
        .await
        .unwrap();
    let out: Value = serde_json::from_str(&result.text).unwrap();
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    rig.run(target.id, "person resumes").await;
    assert!(
        !rig.user_texts(target.id)
            .await
            .iter()
            .any(|text| text.contains("must not cross the lookup"))
    );
    rig.kernel.shutdown().await;
}

// Queued tool calls keep their original authority and are checked at delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_reach_parked_mail_is_rechecked_with_an_unlowered_control() {
    let process = TestProcess::spawn();
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(SteerGatedDriver(
            Arc::new(SteerGate::default()),
            Some(process.pid()),
        ))),
    )
    .await;
    let sender = rig.root_with_mode(PermissionMode::FullAccess).await;
    let control = rig.root_with_mode(PermissionMode::FullAccess).await;
    let peer = rig.root_with_mode(PermissionMode::FullAccess).await;
    rig.kernel.sessions.park(peer.id).await.unwrap();
    for (from, text) in [
        (sender.id, "revoked parked mail"),
        (control.id, "allowed parked mail"),
    ] {
        let (out, failed) = rig
            .host_call(
                from,
                "fleet_send_message",
                json!({"to": peer.id, "message": text, "wake": false}),
            )
            .await;
        assert!(!failed, "{out}");
        assert_eq!(out["delivery"], "held_until_next_turn", "{out}");
    }
    rig.kernel.sessions.park(sender.id).await.unwrap();
    rig.kernel.sessions.park(control.id).await.unwrap();
    drop(process); // Both captured identities are now proven gone.
    rig.kernel
        .sessions
        .update_settings(
            sender.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    rig.run(peer.id, "person resumes").await;
    let texts = rig.user_texts(peer.id).await;
    assert!(
        texts.iter().any(|t| t.contains("allowed parked mail")),
        "{texts:?}"
    );
    assert!(
        !texts.iter().any(|t| t.contains("revoked parked mail")),
        "{texts:?}"
    );
    rig.run(peer.id, "person continues").await;
    assert_eq!(
        rig.user_texts(peer.id).await.last().unwrap(),
        "person continues"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_reach_busy_nonsteerable_mail_is_rechecked() {
    let rig = rig(limits()).await;
    let sender = rig.root_with_mode(PermissionMode::FullAccess).await;
    let peer = rig.root_with_mode(PermissionMode::FullAccess).await;
    let turn = rig.send(peer.id, &held_prompt("busy peer")).await;
    rig.held_question(peer.id).await;
    let (out, failed) = rig
        .host_call(
            sender.id,
            "fleet_send_message",
            json!({"to": peer.id, "message": "revoked busy mail"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "queued", "{out}");
    rig.kernel
        .sessions
        .update_settings(
            sender.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    let control = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (out, failed) = rig
        .host_call(
            control.id,
            "fleet_send_message",
            json!({"to": peer.id, "message": "allowed busy mail"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "queued", "{out}");
    rig.release_turn(peer.id).await;
    wait::turn_ended(&rig.kernel, peer.id, turn).await;
    wait_for("allowed mail behind refused mail is drained", || async {
        rig.user_texts(peer.id)
            .await
            .iter()
            .any(|t| t.contains("allowed busy mail"))
            .then_some(())
    })
    .await;
    rig.wait_idle(peer.id).await;
    rig.run(peer.id, "person continues").await;
    let texts = rig.user_texts(peer.id).await;
    assert!(
        !texts.iter().any(|t| t.contains("revoked busy mail")),
        "{texts:?}"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_reach_parked_sender_delivers_after_process_exit() {
    let process = TestProcess::spawn();
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(SteerGatedDriver(
            Arc::new(SteerGate::default()),
            Some(process.pid()),
        ))),
    )
    .await;
    let sender = rig.root_with_mode(PermissionMode::FullAccess).await;
    let peer = rig.root_with_mode(PermissionMode::FullAccess).await;
    let turn = rig.send(peer.id, &held_prompt("busy peer")).await;
    rig.held_question(peer.id).await;
    let (out, failed) = rig
        .host_call(
            sender.id,
            "fleet_send_message",
            json!({"to": peer.id, "message": "mail from an unchanged parked sender"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "queued");
    rig.kernel.sessions.park(sender.id).await.unwrap();
    drop(process);
    rig.release_turn(peer.id).await;
    wait::turn_ended(&rig.kernel, peer.id, turn).await;
    wait_for_within(
        "parked sender's mail arrives",
        Duration::from_secs(10),
        || async {
            rig.user_texts(peer.id)
                .await
                .iter()
                .any(|t| t.contains("mail from an unchanged parked sender"))
                .then_some(())
        },
    )
    .await;
    rig.wait_idle(peer.id).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_reach_followup_is_rechecked_and_settles() {
    let rig = rig(limits()).await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("busy delegate"),
                "permission_mode": "full_access",
                "agent": FAST,
            }),
        )
        .await;
    rig.held_question(child.id).await;
    let (out, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({"delegate": child.id, "message": "revoked followup"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "queued_behind_current_run", "{out}");
    rig.kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    rig.release_turn(child.id).await;
    wait_for("followup settles", || async {
        let rec = rig.delegation(parent.id, child.id).await;
        (rec.status.is_terminal() && rec.generation == 2).then_some(())
    })
    .await;
    let texts = rig.user_texts(child.id).await;
    assert!(
        !texts.iter().any(|t| t.contains("revoked followup")),
        "{texts:?}"
    );
    rig.wait_idle(child.id).await;
    rig.kernel.shutdown().await;
}

// A follow-up merged from two senders keeps both: the second sender being
// narrowed refuses the merged follow-up, though it was queued under the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_reach_a_merged_followup_is_rechecked_for_every_sender() {
    let rig = rig(limits()).await;
    let grandparent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, parent) = rig
        .delegate_row(
            grandparent.id,
            json!({"prompt": "a parent", "permission_mode": "full_access", "agent": FAST}),
        )
        .await;
    rig.wait_idle(parent.id).await;
    let (_, child) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("busy delegate"),
                "permission_mode": "full_access",
                "agent": FAST,
            }),
        )
        .await;
    rig.held_question(child.id).await;
    for (sender, text) in [
        (parent.id, "first sender"),
        (grandparent.id, "second sender"),
    ] {
        let (out, failed) = rig
            .host_call(
                sender,
                "fleet_delegate_message",
                json!({"delegate": child.id, "message": text}),
            )
            .await;
        assert!(!failed, "{out}");
        assert_eq!(out["delivery"], "queued_behind_current_run", "{out}");
    }
    // Only the second sender is narrowed.
    rig.kernel
        .sessions
        .update_settings(
            grandparent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    rig.release_turn(child.id).await;
    wait_for("the merged follow-up settles", || async {
        let rec = rig.delegation(parent.id, child.id).await;
        (rec.status.is_terminal() && rec.generation == 2).then_some(())
    })
    .await;
    let texts = rig.user_texts(child.id).await;
    assert!(
        !texts
            .iter()
            .any(|t| t.contains("first sender") || t.contains("second sender")),
        "the merged follow-up was delivered: {texts:?}"
    );
    rig.wait_idle(child.id).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_reach_spawn_keeps_the_callers_captured_process_after_stop() {
    let gate = Arc::new(RetuneGate::default());
    let process = TestProcess::spawn();
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(RetuneGatedDriver(
            Arc::clone(&gate),
            Some(process.pid()),
        ))),
    )
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let host = rig.kernel.broker.tool_host(parent.id);
    let spawn = tokio::spawn(async move {
        host.call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate",
            json!({
                "prompt": "must not spawn",
                "permission_mode": "full_access",
                "model": "fake-fast",
                "reasoning_effort": "high",
                "agent": FAST,
            }),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("spawn reached model discovery");
    let _ask = rig.root(FAST).await;
    assert_eq!(
        rig.kernel.reach.session_authority(parent.id).await.floor,
        Some(PermissionMode::Ask)
    );
    rig.kernel.sessions.stop(parent.id).await.unwrap();
    gate.release.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(20), spawn)
        .await
        .expect("spawn settles")
        .expect("tool call ran");
    let out: Value = serde_json::from_str(&result.text).unwrap();
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    assert!(
        rig.delegations(parent.id).await.is_empty(),
        "no child accepted"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_reach_mail_riders_are_rechecked_after_opening() {
    let gate = Arc::new(RetuneGate::default());
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: Limits {
                max_live_sessions: 3,
                ..limits()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(OpenGatedDriver(Arc::clone(&gate)))),
    )
    .await;
    let sender = rig.root_with_mode(PermissionMode::FullAccess).await;
    let control = rig.root_with_mode(PermissionMode::FullAccess).await;
    let peer = rig.root_with_mode(PermissionMode::FullAccess).await;
    rig.kernel.sessions.park(peer.id).await.unwrap();
    for (from, text) in [(sender.id, "revoked rider"), (control.id, "allowed rider")] {
        let (out, failed) = rig
            .host_call(
                from,
                "fleet_send_message",
                json!({"to": peer.id, "message": text, "wake": false}),
            )
            .await;
        assert!(!failed, "{out}");
        assert_eq!(out["delivery"], "held_until_next_turn");
    }
    // Hold all three live permits with busy sessions, so this person's turn
    // really waits for admission after claiming its mail.
    let hog = rig.root_with_mode(PermissionMode::FullAccess).await;
    for session in [sender.id, control.id, hog.id] {
        rig.send(session, &held_prompt("hold live admission")).await;
        rig.held_question(session).await;
    }
    let admission = Arc::new(AdmissionSignal(tokio::sync::Notify::new()));
    let mut context = RequestCtx::internal();
    context.queue = Some(fleet_daemon::ctx::AdmissionQueue(admission.clone()));
    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let kernel = Arc::clone(&rig.kernel);
    let resuming = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&context, peer.id, TurnInput::text("person resumes"))
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), admission.0.notified())
        .await
        .unwrap();
    rig.kernel
        .sessions
        .update_settings(
            sender.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    rig.kernel.sessions.stop(hog.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    gate.release.notify_one();
    let turn = tokio::time::timeout(Duration::from_secs(20), resuming)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    wait::turn_ended(&rig.kernel, peer.id, turn).await;
    let texts = rig.user_texts(peer.id).await;
    assert!(
        texts.iter().any(|t| t.contains("person resumes")),
        "{texts:?}"
    );
    assert!(
        texts.iter().any(|t| t.contains("allowed rider")),
        "{texts:?}"
    );
    assert!(
        !texts.iter().any(|t| t.contains("revoked rider")),
        "{texts:?}"
    );
    // The refused rider's block went with its origin (by index): one mail
    // block, then the person's words.
    {
        use crate::send_records::{parts, wait_sent};
        use fleet_core::handoff::InputOrigin::{Mail, Person};
        let sent = wait_sent(&rig.kernel.deps.store, peer.id, |s| {
            s.iter().any(|s| s.turn == turn)
        })
        .await;
        let resumed: Vec<_> = sent.into_iter().filter(|s| s.turn == turn).collect();
        assert_eq!(
            parts(&resumed),
            [(Mail, None), (Person, Some("person resumes"))]
        );
    }
    rig.run(peer.id, "person continues").await;
    assert_eq!(
        rig.user_texts(peer.id).await.last().unwrap(),
        "person continues"
    );
    // The sender of the refused message is told once, the other one never.
    let told = wait_for("the notice of the refused rider", || async {
        let told = rig.notices(sender.id, "held_turn_not_sent").await;
        (!told.is_empty()).then_some(told)
    })
    .await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("(revoked rider)"), "{told:?}");
    for (session, code) in [
        (sender.id, "delivery_unknown"),
        (control.id, "held_turn_not_sent"),
        (control.id, "delivery_unknown"),
    ] {
        let other = rig.notices(session, code).await;
        assert_eq!(other.len(), 0, "{other:?}");
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_fragmented_compact_does_not_restart_before_mail_rider_removal() {
    let state = Arc::new(CompactRefusalState::default());
    let open_gate = Arc::new(RetuneGate::default());
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(CompactRefusingDriver {
            state: Arc::clone(&state),
            open_gate: Arc::clone(&open_gate),
        })),
    )
    .await;
    let sender = rig.root_with_mode(PermissionMode::FullAccess).await;
    let peer = rig.root_with_mode(PermissionMode::FullAccess).await;
    rig.kernel.sessions.park(peer.id).await.unwrap();
    let (out, failed) = rig
        .host_call(
            sender.id,
            "fleet_send_message",
            json!({"to": peer.id, "message": "revoked rider", "wake": false}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "held_until_next_turn");

    let opens = state.opens(peer.id);
    open_gate
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let kernel = Arc::clone(&rig.kernel);
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                peer.id,
                TurnInput {
                    content: vec![
                        fleet_core::event::ContentBlock::Text {
                            text: "/com".into(),
                        },
                        fleet_core::event::ContentBlock::Text {
                            text: "pact".into(),
                        },
                    ],
                    ..TurnInput::default()
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), open_gate.entered.notified())
        .await
        .expect("the first resume reached harness open");
    rig.kernel
        .sessions
        .update_settings(
            sender.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    open_gate.release.notify_one();
    let refused = tokio::time::timeout(Duration::from_secs(20), sending)
        .await
        .expect("the refused send settles")
        .expect("the send task completes")
        .expect_err("a fragmented raw /compact prompt is refused");
    assert_eq!(refused.code, fleet_protocol::error::ErrorCode::Unsupported);

    assert_eq!(
        state.opens(peer.id),
        opens + 1,
        "the refusal does not apply the deferred restart"
    );

    rig.kernel
        .sessions
        .update_settings(
            sender.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::FullAccess),
            None,
        )
        .await
        .unwrap();
    for mode in [PermissionMode::Ask, PermissionMode::FullAccess] {
        rig.kernel
            .sessions
            .update_settings(
                peer.id,
                fleet_core::Change::Keep,
                fleet_core::Change::Keep,
                Some(mode),
                None,
            )
            .await
            .unwrap();
    }

    open_gate
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let kernel = Arc::clone(&rig.kernel);
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                peer.id,
                TurnInput::text("person resumes"),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), open_gate.entered.notified())
        .await
        .expect("the deferred restart reached harness open");
    rig.kernel
        .sessions
        .update_settings(
            sender.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    open_gate.release.notify_one();
    let turn = tokio::time::timeout(Duration::from_secs(20), sending)
        .await
        .expect("the accepted send settles")
        .expect("the send task completes")
        .unwrap();
    wait::turn_ended(&rig.kernel, peer.id, turn).await;
    assert_eq!(
        state.opens(peer.id),
        opens + 2,
        "the accepted send restarts"
    );
    let texts = rig.user_texts(peer.id).await;
    assert!(
        texts.iter().any(|text| text.contains("person resumes")),
        "{texts:?}"
    );
    assert!(
        !texts.iter().any(|text| text.contains("revoked rider")),
        "{texts:?}"
    );
    rig.kernel.shutdown().await;
}

struct AdmissionSignal(tokio::sync::Notify);

impl fleet_daemon::ctx::AdmissionWatch for AdmissionSignal {
    fn queued(&self, _ticket: u64) {
        self.0.notify_one();
    }
    fn admitted(&self) {}
}

struct OpenGatedDriver(Arc<RetuneGate>);

#[async_trait]
impl HarnessDriver for OpenGatedDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }
    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        FakeDriver::default().capabilities(agent)
    }
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if self
            .0
            .armed
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.0.entered.notify_one();
            self.0.release.notified().await;
        }
        Flaky(FakeDriver::default()).open(spec, sink).await
    }
}

/// Holds the delegate's model discovery (what `retune` waits on) once armed.
#[derive(Default)]
struct RetuneGate {
    armed: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

/// The fake harness, reporting one real process, whose model discovery can be
/// held by a [`RetuneGate`].
/// `Some(pid)` reports that one process for every session (a pooled
/// harness); `None` reports none.
struct RetuneGatedDriver(Arc<RetuneGate>, Option<u32>);

#[async_trait]
impl HarnessDriver for RetuneGatedDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        FakeDriver::default().capabilities(agent)
    }

    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        if self
            .0
            .armed
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.0.entered.notify_one();
            self.0.release.notified().await;
        }
        FakeDriver::default().models(agent).await
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if let (Some(pid), Some(on_process)) = (self.1, &spec.on_process) {
            on_process(pid);
        }
        Flaky(FakeDriver::default()).open(spec, sink).await
    }
}

// A parent narrowed while its `fleet_delegate_message` waits in `retune`
// (model discovery) delivers nothing: reach is checked again after the
// awaits, before any queue change or steer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_narrowed_while_its_message_retunes_steers_nothing() {
    let gate = Arc::new(RetuneGate::default());
    let process = TestProcess::spawn();
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(RetuneGatedDriver(
            Arc::clone(&gate),
            Some(process.pid()),
        ))),
    )
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("waiting"),
                "agent": "fake:steer=1",
                "permission_mode": "full_access",
                "model": "fake-fast",
            }),
        )
        .await;
    rig.held_question(child.id).await;
    let before = rig.session(child.id).await;
    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let host = rig.kernel.broker.tool_host(parent.id);
    let child_id = child.id;
    let send = tokio::spawn(async move {
        host.call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate_message",
            json!({
                "delegate": child_id,
                "message": "must not cross the narrowing",
                "operation": "steer",
                "model": "fake-deep",
                "reasoning_effort": "high",
            }),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("retune reached model discovery");
    rig.kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    gate.release.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(20), send)
        .await
        .expect("the message settles")
        .expect("the tool call ran");
    let out: Value = serde_json::from_str(&result.text).unwrap();
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    assert!(
        !rig.user_texts(child.id)
            .await
            .iter()
            .any(|t| t.contains("must not cross the narrowing")),
        "the steer reached the delegate"
    );
    // The settings were checked again after model discovery and before they
    // were stored: the refusal changed nothing.
    let after = rig.session(child.id).await;
    assert_eq!(after.model, before.model);
    assert_eq!(after.reasoning_effort, before.reasoning_effort);
    rig.release_turn(child.id).await;
    rig.kernel.shutdown().await;
}

// The same for a delegate still queued for its first slot: the queued plan is
// checked again after model discovery and before it is written.
// The retune's settings edit can wait in the delegate's actor queue (here
// behind a held steer). A parent narrowed during that wait changes nothing:
// the actor checks reach right before it applies the edit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_narrowed_while_its_retune_waits_in_the_actor_changes_no_settings() {
    let gate = Arc::new(SteerGate::default());
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(SteerGatedDriver(Arc::clone(&gate), None))),
    )
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("hold delegate"),
                "permission_mode": "full_access",
                "agent": "fake:steer=1",
                "model": "fake-fast",
            }),
        )
        .await;
    rig.held_question(child.id).await;
    let before = rig.session(child.id).await;
    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let kernel = Arc::clone(&rig.kernel);
    let id = child.id;
    let blocker =
        tokio::spawn(async move { kernel.sessions.steer(id, TurnInput::text("blocker")).await });
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("the blocking steer reached the harness");
    let host = rig.kernel.broker.tool_host(parent.id);
    let queued = rig.kernel.sessions.edit_queued().arm(id);
    let sending = tokio::spawn(async move {
        host.call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate_message",
            json!({
                "delegate": id,
                "message": "must not retune",
                "model": "fake-deep",
                "reasoning_effort": "high",
            }),
        )
        .await
    });
    // The marker: the retune's settings edit is in the actor's queue, behind
    // the held steer.
    tokio::time::timeout(Duration::from_secs(10), queued)
        .await
        .expect("the edit reached the actor's queue")
        .unwrap();
    assert!(
        !sending.is_finished(),
        "the edit waits in the actor's queue"
    );
    rig.kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    gate.release.notify_one();
    blocker.await.unwrap().unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), sending)
        .await
        .expect("the message settles")
        .expect("the tool call ran");
    let out: Value = serde_json::from_str(&result.text).unwrap();
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    let after = rig.session(child.id).await;
    assert_eq!(after.model, before.model);
    assert_eq!(after.reasoning_effort, before.reasoning_effort);
    rig.release_turn(child.id).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_narrowed_while_retuning_a_queued_delegate_leaves_its_plan_unchanged() {
    let gate = Arc::new(RetuneGate::default());
    // No process reported: the parent's floor is its row's, so raising it
    // back lets the queued delegate start (a pooled process's sticky floor
    // would stay at `ask`).
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: Limits {
                max_tree_concurrency: 1,
                ..limits()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(RetuneGatedDriver(Arc::clone(&gate), None))),
    )
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, hog) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("hold the tree slot"),
                "agent": FAST,
                "model": "fake-fast",
                "permission_mode": "full_access",
            }),
        )
        .await;
    rig.held_question(hog.id).await;
    let (out, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate",
            json!({
                "prompt": "queued work",
                "agent": FAST,
                "model": "fake-fast",
                "permission_mode": "full_access",
            }),
        )
        .await;
    assert!(!failed && out["status"] == "queued", "{out}");
    let queued = id_of(&out, "delegate");

    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let host = rig.kernel.broker.tool_host(parent.id);
    let send = tokio::spawn(async move {
        host.call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate_message",
            json!({
                "delegate": queued,
                "message": "must not retune",
                "model": "fake-deep",
                "reasoning_effort": "high",
            }),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("retune reached model discovery");
    let narrow = |mode| {
        rig.kernel.sessions.update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(mode),
            None,
        )
    };
    narrow(PermissionMode::Ask).await.unwrap();
    gate.release.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(20), send)
        .await
        .expect("the message settles")
        .expect("the tool call ran");
    let out: Value = serde_json::from_str(&result.text).unwrap();
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");

    // Raised back, the parent's queued delegate starts with its plan as it was.
    narrow(PermissionMode::FullAccess).await.unwrap();
    rig.release_turn(hog.id).await;
    wait_for("the queued delegate started", || async {
        rig.kernel.sessions.get(queued).await.ok().map(|_| ())
    })
    .await;
    let row = rig.session(queued).await;
    assert_eq!(row.model.as_deref(), Some("fake-fast"));
    assert_eq!(row.reasoning_effort, None);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lowering_a_parent_blocks_higher_autonomy_messages_before_retune_or_queueing() {
    let rig = rig(limits()).await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child_row) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("hold for authorization checks"),
                "agent": "fake:steer=1",
                "model": "fake-fast",
                "permission_mode": "full_access",
            }),
        )
        .await;
    let child = child_row.id;
    rig.held_question(child).await;

    // Both operations work while the caller still has the delegate's mode.
    let (steered, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "same-mode steer", "operation": "steer"}),
        )
        .await;
    assert!(!failed, "{steered}");
    assert_eq!(steered["delivery"], "steered", "{steered}");
    let (follow_up, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "same-mode follow-up", "operation": "follow_up"}),
        )
        .await;
    assert!(!failed, "{follow_up}");
    assert_eq!(
        follow_up["delivery"], "queued_behind_current_run",
        "{follow_up}"
    );

    rig.release_turn(child).await;
    wait_for("same-mode follow-up completed", || async {
        let d = rig.delegation(parent.id, child).await;
        (d.generation == 2 && d.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    rig.reported(parent.id, child).await;
    rig.wait_idle(child).await;

    let third_prompt = held_prompt("hold after the parent is lowered");
    let (held, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({
                "delegate": child,
                "message": third_prompt,
                "operation": "follow_up",
            }),
        )
        .await;
    assert!(!failed, "{held}");
    wait_for("third-generation approval is pending", || async {
        let d = rig.delegation(parent.id, child).await;
        (d.generation == 3 && d.phase == DelegationPhase::Running).then_some(())
    })
    .await;
    rig.held_question(child).await;

    let lowered = rig
        .kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    assert_eq!(lowered.permission_mode, PermissionMode::Ask);

    let before_row = rig.session(child).await;
    let before_run = rig.delegation(parent.id, child).await;
    let before_stats = rig.kernel.broker.tree_stats(parent.id);
    rig.kernel
        .sessions
        .open_snapshot(child, 0, false)
        .await
        .expect("flush the third prompt before taking the transcript baseline");
    let before_texts = rig.user_texts(child).await;
    assert_eq!(before_texts.last(), Some(&third_prompt));
    let before_told = told(child);
    for operation in ["steer", "follow_up"] {
        let (out, failed) = rig
            .host_call(
                parent.id,
                "fleet_delegate_message",
                json!({
                    "delegate": child,
                    "message": "must not retune or queue",
                    "operation": operation,
                    "model": "fake-deep",
                    "reasoning_effort": "high",
                }),
            )
            .await;
        assert!(failed, "{out}");
        assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
        // The refusal names the delegate it refused.
        assert!(
            out["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains(&child.to_string())),
            "{out}"
        );
        let after_row = rig.session(child).await;
        assert_eq!(
            after_row.model, before_row.model,
            "{operation}: {after_row:?}"
        );
        assert_eq!(
            after_row.reasoning_effort, before_row.reasoning_effort,
            "{operation}: {after_row:?}"
        );
        let after_run = rig.delegation(parent.id, child).await;
        assert_eq!(
            (after_run.generation, after_run.status, after_run.phase),
            (before_run.generation, before_run.status, before_run.phase),
            "{operation}: {after_run:?}"
        );
        assert_eq!(rig.kernel.broker.tree_stats(parent.id), before_stats);
        assert_eq!(rig.user_texts(child).await, before_texts);
        assert_eq!(told(child), before_told);
    }

    // A refused follow-up must not wake after the current run ends.
    rig.release_turn(child).await;
    rig.tree_quiet(parent.id).await;
    let settled = rig.delegation(parent.id, child).await;
    assert_eq!(settled.generation, 3, "{settled:?}");
    assert_eq!(settled.status, DelegationStatus::Completed, "{settled:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_can_retune_a_delegate_that_is_still_queued() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (hog, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": held_prompt("long"), "agent": FAST}),
        )
        .await;
    assert!(!failed, "{hog}");
    let (out, failed) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": "wait"}))
        .await;
    assert!(!failed && out["status"] == "queued", "{out}");
    let queued = id_of(&out, "delegate");

    // Refused up front, and the queued task is untouched.
    let (bad, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": queued, "message": "x", "model": "fake-deep", "effort": "max"}),
        )
        .await;
    assert!(failed, "{bad}");
    assert_eq!(bad["error"]["code"], "invalid_request");

    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": queued, "message": "and think", "model": "fake-deep", "effort": "high"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "merged_into_queued_task");
    assert_eq!(out["reasoning_effort"], "high");
    rig.release_turn(id_of(&hog, "delegate")).await;
    wait_for("queued delegate done", || async {
        let d = rig.delegation(root.id, queued).await;
        (d.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    let row = rig.session(queued).await;
    assert_eq!(row.model.as_deref(), Some("fake-deep"));
    assert_eq!(row.reasoning_effort.as_deref(), Some("high"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tree_queued_rowless_messages_check_planned_mode_and_a_narrowed_spawn_never_launches() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, hog) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("hold the tree slot"),
                "agent": FAST,
                "model": "fake-fast",
                "permission_mode": "full_access",
            }),
        )
        .await;
    rig.held_question(hog.id).await;

    let mut queued = Vec::new();
    for (mode, prompt) in [("full_access", "higher mode"), ("ask", "same mode")] {
        let (out, failed) = rig
            .host_call(
                parent.id,
                "fleet_delegate",
                json!({
                    "prompt": prompt,
                    "agent": FAST,
                    "model": "fake-fast",
                    "permission_mode": mode,
                }),
            )
            .await;
        assert!(!failed && out["status"] == "queued", "{out}");
        let child = id_of(&out, "delegate");
        assert!(
            rig.kernel.sessions.get(child).await.is_err(),
            "{child} has no row"
        );
        queued.push(child);
    }
    let [full_access, ask] = queued.as_slice() else {
        panic!("two queued delegates were created")
    };

    let lowered = rig
        .kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    assert_eq!(lowered.permission_mode, PermissionMode::Ask);
    let stats = rig.kernel.broker.tree_stats(parent.id);
    assert_eq!(stats.queued, 2);

    let (blocked, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({
                "delegate": full_access,
                "message": "cannot change the queued plan",
                "model": "fake-deep",
                "reasoning_effort": "high",
            }),
        )
        .await;
    assert!(failed, "{blocked}");
    assert_eq!(blocked["error"]["code"], "policy_blocked", "{blocked}");
    assert!(rig.kernel.sessions.get(*full_access).await.is_err());
    assert_eq!(
        rig.delegation(parent.id, *full_access).await.phase,
        DelegationPhase::Queued
    );
    assert_eq!(rig.kernel.broker.tree_stats(parent.id), stats);

    // Ask matches the lowered caller's floor: the plan can be retuned and the
    // message joins its existing tree-queue entry.
    let (accepted, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({
                "delegate": ask,
                "message": "same-mode queued update",
                "model": "fake-deep",
                "reasoning_effort": "high",
            }),
        )
        .await;
    assert!(!failed, "{accepted}");
    assert_eq!(
        accepted["delivery"], "merged_into_queued_task",
        "{accepted}"
    );
    assert_eq!(accepted["model"], "fake-deep");
    assert_eq!(accepted["reasoning_effort"], "high");
    assert!(rig.kernel.sessions.get(*ask).await.is_err());
    assert_eq!(rig.kernel.broker.tree_stats(parent.id), stats);

    rig.release_turn(hog.id).await;
    // At launch the queued spawns are checked against the parent's authority
    // again: the full_access one, now above the lowered parent, never starts;
    // the ask one does.
    wait_for(
        "the full_access spawn refused and the ask one completed",
        || async {
            let full = rig.delegation(parent.id, *full_access).await;
            let same = rig.delegation(parent.id, *ask).await;
            (full.status == DelegationStatus::Failed && same.status == DelegationStatus::Completed)
                .then_some(())
        },
    )
    .await;
    assert!(
        rig.kernel.sessions.get(*full_access).await.is_err(),
        "the refused delegate has no session"
    );
    let told = wait_for("the notice of the refused start", || async {
        let told = rig.notices(parent.id, "delegate_not_started").await;
        (!told.is_empty()).then_some(told)
    })
    .await;
    let start = format!("Delegate {full_access} did not start: failed (policy_blocked: ");
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].starts_with(&start), "{told:?}");
    // Its agent reads the same line one time.
    let texts = wait_for("the turn that names the refused start", || async {
        let texts = rig.user_texts(parent.id).await.concat();
        texts.contains(&told[0]).then_some(texts)
    })
    .await;
    assert_eq!(texts.matches(&told[0]).count(), 1, "{texts}");
    let ask_row = rig.session(*ask).await;
    assert_eq!(ask_row.permission_mode, PermissionMode::Ask);
    assert_eq!(ask_row.model.as_deref(), Some("fake-deep"));
    assert_eq!(ask_row.reasoning_effort.as_deref(), Some("high"));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_never_exceeds_the_parents_and_worktree_choices_resolve() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    assert_eq!(root.permission_mode, PermissionMode::Ask);

    // Cannot exceed the parent's; and the agent must support the mode.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "permission_mode": "full_access"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "policy_blocked");
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "permission_mode": "plan"}),
        )
        .await;
    assert!(failed, "the fake agent has no plan mode: {out}");
    assert_eq!(out["error"]["code"], "capability_unavailable");
    // Inherited by default.
    let (out, _) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": "x"}))
        .await;
    assert_eq!(
        rig.session(id_of(&out, "delegate")).await.permission_mode,
        PermissionMode::Ask
    );
    // A full-access parent may hand out less.
    let mut req = create(FAST, rig.worktree);
    req.permission_mode = Some(PermissionMode::FullAccess);
    let boss = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let (out, _) = rig
        .host_call(boss.id, "fleet_delegate", json!({"prompt": "x"}))
        .await;
    assert_eq!(
        rig.session(id_of(&out, "delegate")).await.permission_mode,
        PermissionMode::FullAccess
    );
    let (out, failed) = rig
        .host_call(
            boss.id,
            "fleet_delegate",
            json!({"prompt": "x", "permission_mode": "ask"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(
        rig.session(id_of(&out, "delegate")).await.permission_mode,
        PermissionMode::Ask
    );

    // inherit: shares the worktree (a lease each).
    let leases = rig.kernel.worktrees.lease_count(rig.worktree);
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": "inherit"}),
        )
        .await;
    let inherit = rig.session(id_of(&out, "delegate")).await;
    assert_eq!(inherit.worktree_id, Some(rig.worktree));
    assert!(rig.kernel.worktrees.lease_count(rig.worktree) > leases);

    // none: the parent's directory, no worktree, still in the project.
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": "none"}),
        )
        .await;
    let none = rig.session(id_of(&out, "delegate")).await;
    assert_eq!(
        (none.worktree_id, none.project_id),
        (None, Some(rig.project))
    );
    assert_eq!(none.cwd, root.cwd);

    // new: a fresh worktree of the project.
    let events = Events::start(&rig.kernel);
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": "new"}),
        )
        .await;
    assert!(!failed, "{out}");
    let fresh = wait_for("new-worktree delegate", || async {
        rig.kernel.sessions.get(id_of(&out, "delegate")).await.ok()
    })
    .await;
    assert_ne!(fresh.worktree_id, Some(rig.worktree));
    assert!(fresh.worktree_id.is_some());
    assert_eq!(fresh.project_id, Some(rig.project));
    assert_ne!(fresh.cwd, root.cwd);
    assert!(fresh.cwd.join("README").exists());

    let worktree_id = fresh.worktree_id.expect("new worktree id");
    let expected_creation = WorktreeCreation {
        via: CreatedVia::Delegate,
        kind: CreationKind::Create,
        client: None,
        session: Some(root.id),
        worktree: root.worktree_id,
        agent: false,
        reused_from: None,
        reused_branch: None,
    };
    assert!(root.worktree_id.is_some(), "the lead works in a worktree");
    let upserts = events.wait_worktree_upserts(worktree_id, 2).await;
    let creating = upserts
        .iter()
        .find(|row| matches!(&row.state, WorktreeState::Creating { .. }))
        .expect("Creating worktree upsert");
    let ready = upserts
        .iter()
        .find(|row| matches!(&row.state, WorktreeState::Ready))
        .expect("Ready worktree upsert");
    assert_eq!(creating.created_by.as_ref(), Some(&expected_creation));
    assert_eq!(ready.created_by.as_ref(), Some(&expected_creation));
    let persisted = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::worktrees::get(conn, worktree_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&persisted, ready, "ready event matches the durable row");
    assert_eq!(persisted.created_by.as_ref(), Some(&expected_creation));

    // an explicit id of this project; one of another project is refused.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": fresh.worktree_id.unwrap().to_string()}),
        )
        .await;
    assert!(!failed, "{out}");
    let other_source = rig.source.parent().unwrap().join("other");
    init_repo(&other_source);
    let other = rig
        .kernel
        .projects
        .add(
            &RequestCtx::internal(),
            None,
            ProjectSource::Local { path: other_source },
            None,
        )
        .await
        .unwrap();
    let other_wt = rig
        .kernel
        .worktrees
        .create(&RequestCtx::internal(), other.id, None, None, None)
        .await
        .unwrap();
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": other_wt.worktree.id.to_string()}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "policy_blocked");
    // A top-level session without a project cannot ask for a new worktree.
    let cwd_only = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                worktree: None,
                cwd: Some(rig.home.clone()),
                ..create(FAST, rig.worktree)
            },
        )
        .await
        .unwrap();
    let (out, failed) = rig
        .host_call(
            cwd_only.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": "new"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "invalid_request");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pooled_process_floor_blocks_full_access_spawns_before_and_after_unbind() {
    let (rig, _process, identity) = pooled_rig().await;
    let full_parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    assert!(
        rig.kernel
            .deps
            .credentials
            .served_by(identity.pid)
            .is_some_and(|served| served.contains(&full_parent.id)),
        "SessionSpec::on_process bound the live pooled pid to the FullAccess session"
    );

    let ask = rig.root(FAST).await;
    assert_eq!(
        rig.kernel.deps.credentials.sticky_floor(identity),
        Some(PermissionMode::Ask)
    );
    assert!(
        rig.kernel
            .deps
            .credentials
            .served_by(identity.pid)
            .is_some_and(|served| served.contains(&ask.id)),
        "the same pooled pid also serves the Ask session"
    );

    for stage in ["while ask is bound", "after ask unbinds"] {
        if stage == "after ask unbinds" {
            rig.kernel.sessions.stop(ask.id).await.unwrap();
            let served = rig
                .kernel
                .deps
                .credentials
                .served_by(identity.pid)
                .expect("the FullAccess session still serves the pooled pid");
            assert!(
                !served.contains(&ask.id),
                "Ask ProcessBindings was dropped: {served:?}"
            );
            assert_eq!(
                rig.kernel.deps.credentials.sticky_floor(identity),
                Some(PermissionMode::Ask)
            );
        }

        let (out, failed) = rig
            .host_call(
                full_parent.id,
                "fleet_delegate",
                json!({"prompt": "must not spawn", "permission_mode": "full_access"}),
            )
            .await;
        assert!(failed, "{stage}: {out}");
        assert_eq!(out["error"]["code"], "policy_blocked", "{stage}: {out}");
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pooled_process_floor_blocks_messages_before_and_after_ask_unbinds() {
    let (rig, _process, identity) = pooled_rig().await;
    let full_parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, peer) = rig
        .delegate_row(
            full_parent.id,
            json!({"prompt": "full-access peer", "permission_mode": "full_access"}),
        )
        .await;
    rig.reported(full_parent.id, peer.id).await;
    assert_eq!(peer.permission_mode, PermissionMode::FullAccess);
    rig.wait_idle(peer.id).await;

    let ask = rig.root(FAST).await;
    assert_eq!(
        rig.kernel.deps.credentials.sticky_floor(identity),
        Some(PermissionMode::Ask)
    );
    let before_row = rig.session(peer.id).await;
    let before_run = rig.delegation(full_parent.id, peer.id).await;
    let before_stats = rig.kernel.broker.tree_stats(full_parent.id);
    let before_texts = rig.user_texts(peer.id).await;

    for stage in ["while ask is bound", "after ask unbinds"] {
        if stage == "after ask unbinds" {
            rig.kernel.sessions.stop(ask.id).await.unwrap();
            let served = rig
                .kernel
                .deps
                .credentials
                .served_by(identity.pid)
                .expect("the FullAccess sessions still serve the pooled pid");
            assert!(
                !served.contains(&ask.id),
                "Ask ProcessBindings was dropped: {served:?}"
            );
            assert_eq!(
                rig.kernel.deps.credentials.sticky_floor(identity),
                Some(PermissionMode::Ask)
            );
        }

        let (out, failed) = rig
            .host_call(
                full_parent.id,
                "fleet_send_message",
                json!({
                    "to": peer.id,
                    "message": "must not reach the full-access peer",
                }),
            )
            .await;
        assert!(failed, "{stage}: {out}");
        assert_eq!(out["error"]["code"], "policy_blocked", "{stage}: {out}");
        let after_row = rig.session(peer.id).await;
        assert_eq!(after_row.model, before_row.model, "{stage}: {after_row:?}");
        assert_eq!(
            after_row.reasoning_effort, before_row.reasoning_effort,
            "{stage}: {after_row:?}"
        );
        let after_run = rig.delegation(full_parent.id, peer.id).await;
        assert_eq!(
            (after_run.generation, after_run.status, after_run.phase),
            (before_run.generation, before_run.status, before_run.phase),
            "{stage}: {after_run:?}"
        );
        assert_eq!(rig.kernel.broker.tree_stats(full_parent.id), before_stats);
        assert_eq!(after_row.state, before_row.state, "{stage}: {after_row:?}");
        assert_eq!(rig.user_texts(peer.id).await, before_texts, "{stage}");
    }
    rig.kernel.shutdown().await;
}

// ---- deep nesting ---------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_depth_ten_chain_reports_one_level_at_a_time_and_refuses_depth_eleven() {
    tokio::time::timeout(Duration::from_secs(120), assert_depth_ten_chain())
        .await
        .expect("the depth-ten chain did not finish");
}

async fn assert_depth_ten_chain() {
    let rig = rig(limits()).await;
    assert_eq!(rig.kernel.deps.limits.current().max_delegation_depth, 10);
    let events = Events::start(&rig.kernel);
    let root = rig.root("fake:chunks=2").await;
    // L1 delegates L2 delegates ... L10, which tries an 11th.
    rig.send(root.id, &chain_prompt(1, 10)).await;

    // Walk the chain as it is created.
    let mut chain: Vec<Delegation> = Vec::new();
    let mut parent = root.id;
    for level in 1..=10 {
        let d = wait_for(&format!("level {level}"), || async {
            rig.delegations(parent).await.into_iter().next()
        })
        .await;
        assert_eq!(d.depth, level, "depth of level {level}");
        assert_eq!(d.root, root.id);
        assert_eq!(d.parent, parent);
        assert_eq!(d.description, format!("L{level}"));
        // The record is visible from the moment the delegation is accepted;
        // its session a moment later.
        let kind = wait_for(&format!("session of level {level}"), || async {
            rig.kernel.sessions.get(d.child).await.ok()
        })
        .await
        .harness
        .kind;
        assert_eq!(
            kind,
            if level % 2 == 1 {
                HarnessKind::Codex
            } else {
                HarnessKind::Fake
            },
            "family of level {level}"
        );
        parent = d.child;
        chain.push(d);
    }
    // The 11th level was refused: no delegation under L10.
    let l10 = chain[9].child;

    // Everything settles, level by level, and every parent was told.
    let settled = wait_for("whole chain completed and notified", || async {
        let mut all = Vec::new();
        for d in &chain {
            all.push(rig.delegation(d.parent, d.child).await);
        }
        all.iter()
            .all(|d| d.status == DelegationStatus::Completed && d.notified)
            .then_some(all)
    })
    .await;
    assert!(
        rig.delegations(l10).await.is_empty(),
        "depth 11 was refused"
    );
    let l10_calls = rig.wait_tool_calls(l10, 1).await;
    assert_eq!(l10_calls.len(), 1);
    assert!(l10_calls[0].3, "the refused call failed");
    assert_eq!(l10_calls[0].2["error"]["code"], "depth_limit_reached");
    let msg = l10_calls[0].2["error"]["message"].as_str().unwrap();
    assert!(
        msg.contains("depth 11") && msg.contains("limit of 10"),
        "{msg}"
    );

    // Bubbling: a level settles only after the level below it did.
    for pair in settled.windows(2) {
        let (upper, lower) = (&pair[0], &pair[1]);
        assert!(
            upper.results[0].finished_at >= lower.results[0].finished_at,
            "L{} settled before L{}",
            upper.depth,
            lower.depth
        );
    }
    // Each level got exactly the notice of the level directly below it (the
    // root one from L1), and no other.
    let mut parents: Vec<SessionId> = vec![root.id];
    parents.extend(chain.iter().map(|d| d.child));
    for (i, d) in chain.iter().enumerate() {
        events.wait_notices(parents[i], 1).await;
        assert_eq!(
            events.notice_turns(parents[i]),
            [d.child],
            "notices heard by level {i}"
        );
    }
    assert!(
        events.notice_turns(l10).is_empty(),
        "the leaf has no delegates"
    );
    // A level was never reported complete while its delegate still ran: each
    // level ran two turns (its own, and the notice turn), the leaf one.
    for d in &chain[..9] {
        events.wait_turn_starts(d.child, 2).await;
        let starts = events.turn_starts(d.child);
        assert_eq!(starts.len(), 2, "L{}: {starts:?}", d.depth);
        assert!(matches!(starts[1], Provenance::DelegateNotice { .. }));
    }
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!(
        (stats.running, stats.queued, stats.active, stats.created),
        (0, 0, 0, 10)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_depth_limit_is_configurable_and_capped_at_32() {
    let rig = rig(Limits {
        max_delegation_depth: 2,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": "a"}))
        .await;
    let d1 = id_of(&out, "delegate");
    let (out, failed) = rig
        .host_call(d1, "fleet_delegate", json!({"prompt": "b"}))
        .await;
    assert!(!failed, "{out}");
    let d2 = id_of(&out, "delegate");
    let (out, failed) = rig
        .host_call(d2, "fleet_delegate", json!({"prompt": "c"}))
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "depth_limit_reached");

    let big = fleet_daemon::config::AgentLimits {
        max_delegation_depth: 500,
        ..fleet_daemon::config::AgentLimits::default()
    };
    assert_eq!(big.delegation_depth_cap(), 32);
}

// ---- limits changed while the daemon runs ------------------------------------------

impl Rig {
    /// Changes agent limits the way the app and the CLI do (`set_limits`).
    async fn set_limits(&self, changes: &[(&str, Option<u64>)]) {
        let changes = changes
            .iter()
            .map(|(key, value)| fleet_protocol::LimitChange {
                key: (*key).into(),
                value: *value,
            })
            .collect();
        self.kernel
            .handle(
                &RequestCtx::internal(),
                fleet_protocol::RequestBody::SetLimits { changes },
            )
            .await
            .expect("limits accepted");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_higher_tree_concurrency_admits_queued_delegates_at_once_and_a_lower_one_stops_nothing() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    // Long enough that all three are still running when the limit drops.
    let slow = "fake:chunks=40,interval_ms=100";
    let mut ids = Vec::new();
    for i in 0..3 {
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": format!("job {i}"), "agent": slow}),
            )
            .await;
        assert!(!failed, "{out}");
        ids.push(id_of(&out, "delegate"));
    }
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!(
        (stats.running, stats.queued),
        (1, 2),
        "one slot, two waiting"
    );
    // Each says what it waits on.
    for id in &ids[1..] {
        assert_eq!(
            rig.delegation(root.id, *id).await.waiting_on,
            Some(DelegationWait::TreeConcurrency)
        );
    }

    // Raised: the waiting two are admitted by the change itself.
    rig.set_limits(&[("max_tree_concurrency", Some(3))]).await;
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!((stats.running, stats.queued), (3, 0), "admitted at once");
    for id in &ids[1..] {
        assert_eq!(rig.delegation(root.id, *id).await.waiting_on, None);
    }
    for id in &ids {
        wait_for("each delegate running", || async {
            rig.is_running(*id).await.then_some(())
        })
        .await;
    }

    // Lowered below what runs: nothing is stopped, new work waits.
    rig.set_limits(&[("max_tree_concurrency", Some(1))]).await;
    assert_eq!(rig.kernel.broker.tree_stats(root.id).running, 3);
    for id in &ids {
        assert!(rig.is_running(*id).await, "{id} kept running");
        assert_eq!(
            rig.delegation(root.id, *id).await.status,
            DelegationStatus::Running
        );
    }
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "later", "agent": FAST}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["status"], "queued");
    assert_eq!(out["waiting_on"], "max_tree_concurrency");
    assert_eq!(out["limit"], 1);
    let later = id_of(&out, "delegate");

    // Everything still finishes; the queued one starts once all three ended.
    wait_for("all four done", || async {
        let ds = rig.delegations(root.id).await;
        (ds.len() == 4 && ds.iter().all(|d| d.status == DelegationStatus::Completed)).then_some(())
    })
    .await;
    assert_eq!(
        rig.delegation(root.id, later).await.status,
        DelegationStatus::Completed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn depth_prompt_size_and_message_limits_apply_to_the_next_call() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;

    // Depth 0: no delegation at all, from the next call on.
    rig.set_limits(&[("max_delegation_depth", Some(0))]).await;
    let (out, failed) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": "a"}))
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "depth_limit_reached");
    rig.set_limits(&[("max_delegation_depth", None)]).await;

    // A smaller prompt limit refuses a prompt the default accepts.
    rig.set_limits(&[("max_prompt_bytes", Some(1024))]).await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x".repeat(2000)}),
        )
        .await;
    assert!(failed);
    assert_eq!(
        out["error"]["message"],
        "`prompt` is 2000 bytes; the limit is 1024"
    );
    rig.set_limits(&[("max_prompt_bytes", Some(4096))]).await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x".repeat(2000), "agent": FAST}),
        )
        .await;
    assert!(!failed, "{out}");

    // A burst of one: the second message in a row is refused, naming it.
    let peer = rig.root(FAST).await;
    rig.set_limits(&[
        ("send_message_burst", Some(1)),
        ("send_message_interval", Some(60_000)),
    ])
    .await;
    let send = || {
        rig.host_call(
            root.id,
            "fleet_send_message",
            json!({"to": peer.id, "message": "hi"}),
        )
    };
    let (out, failed) = send().await;
    assert!(!failed, "{out}");
    let (out, failed) = send().await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "capacity_exceeded");
    let message = out["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("at most 1 in a burst, then one every 1 min"),
        "{message}"
    );
}

// ---- wide trees -----------------------------------------------------------------

/// Individually named reports and the overflow count of bounded notices.
fn notice_coverage(text: &str, children: &[String]) -> (usize, usize) {
    let shown = children.iter().map(|id| text.matches(id).count()).sum();
    let summarized = text
        .lines()
        .filter_map(|line| {
            line.strip_prefix("- ... and ")?
                .split_once(" more;")?
                .0
                .parse::<usize>()
                .ok()
        })
        .sum();
    (shown, summarized)
}

#[test]
fn notice_coverage_includes_reports_summarized_after_the_name_limit() {
    let ids: Vec<String> = (0..50).map(|n| format!("id-{n:03}")).collect();
    let full = ids.join("\n");
    assert_eq!(notice_coverage(&full, &ids), (50, 0));
    let bounded = format!(
        "{}\n- ... and 18 more; call fleet_delegates for the full list",
        ids[..32].join("\n")
    );
    assert_eq!(notice_coverage(&bounded, &ids), (32, 18));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fan_out_of_fifty_never_exceeds_eight_running_and_all_complete() {
    use fleet_core::event::Decision;
    use fleet_core::question::{Answer, Reply};

    let rig = rig(Limits {
        max_tree_concurrency: 8,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;

    // A blocking question holds the first wave until all jobs were accepted
    // and the sampler saw all eight slots. Saturation cannot depend on speed.
    let lines: Vec<String> = (0..50)
        .map(|i| {
            directive(
                "fleet_delegate",
                &json!({
                    "prompt": held_prompt(&format!("task {i}")),
                    "description": format!("t{i}"),
                    "agent": "fake:chunks=4,interval_ms=40",
                }),
            )
        })
        .collect();
    let start = Instant::now();
    rig.send(root.id, &lines.join("\n")).await;

    // Sample the tree's running delegates while it drains.
    let mut peak = 0usize;
    let mut peak_slots = 0u32;
    let mut samples = 0u32;
    let mut released = false;
    let mut answered = std::collections::HashSet::new();
    let all_done = loop {
        let running = rig
            .kernel
            .sessions
            .list(
                SessionFilter {
                    root: Some(root.id),
                    states: vec![
                        SessionStateKind::Running,
                        SessionStateKind::Starting,
                        SessionStateKind::AwaitingApproval,
                    ],
                    ..SessionFilter::default()
                },
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .filter(|s| s.depth > 0)
            .count();
        peak = peak.max(running);
        peak_slots = peak_slots.max(rig.kernel.broker.tree_stats(root.id).running);
        samples += 1;
        assert!(running <= 8, "{running} delegates running at once");
        let ds = rig.delegations(root.id).await;
        released |= ds.len() == 50 && running == 8;
        if released {
            for d in &ds {
                if let Ok(detail) = rig.kernel.sessions.detail(d.child).await {
                    for request in detail.pending_approvals {
                        if answered.insert(request.id) {
                            rig.kernel
                                .sessions
                                .respond(
                                    d.child,
                                    request.id,
                                    Decision::Answers {
                                        answers: vec![Answer {
                                            question: "gate".into(),
                                            reply: Reply::text("continue"),
                                        }],
                                    },
                                )
                                .await
                                .unwrap();
                        }
                    }
                }
            }
        }
        if ds.len() == 50 && ds.iter().all(|d| d.status == DelegationStatus::Completed) {
            break ds;
        }
        assert!(
            start.elapsed() < WAIT,
            "fan-out did not finish: {} delegations",
            ds.len()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    };
    let elapsed = start.elapsed();
    assert_eq!(peak, 8, "the limit was reached, and not exceeded");
    assert!(peak_slots <= 8);

    // The first eight started at once; the rest queued first-in-first-out
    // (a few more start straight away if earlier ones finish while the root
    // is still submitting).
    let calls = rig.wait_tool_calls(root.id, 50).await;
    assert_eq!(calls.len(), 50);
    let started = calls.iter().filter(|c| c.2["status"] == "running").count();
    let positions: Vec<u64> = calls
        .iter()
        .filter_map(|c| c.2["queue_position"].as_u64())
        .collect();
    assert!(started >= 8, "{started}");
    assert_eq!(started + positions.len(), 50);
    assert_eq!(positions[0], 1, "the first queued waits behind nobody");
    assert!(calls[..8].iter().all(|c| c.2["status"] == "running"));

    // Every delegate reported to the root exactly once.
    wait_for("all 50 notices delivered", || async {
        let ds = rig.delegations(root.id).await;
        ds.iter().all(|d| d.notified).then_some(())
    })
    .await;
    events.wait_notices(root.id, 1).await;
    // A slow runner can batch more than 32 reports into one notice. The
    // remaining children are summarized, not individually named (section 3).
    let children: Vec<String> = all_done.iter().map(|d| d.child.to_string()).collect();
    let (texts, summarized) = wait_for("all notice messages persisted", || async {
        let text = rig.user_texts(root.id).await.join("\n");
        let (shown, summarized) = notice_coverage(&text, &children);
        (shown + summarized >= 50).then_some((text, summarized))
    })
    .await;
    wait_for("each child's notified event collected", || async {
        all_done
            .iter()
            .all(|d| {
                events
                    .delegation_upserts(d.child)
                    .iter()
                    .any(|e| e.status == DelegationStatus::Completed && e.notified)
            })
            .then_some(())
    })
    .await;
    let named: Vec<SessionId> = events.notice_turns(root.id);
    assert!(!named.is_empty());
    let mut shown = 0;
    for d in &all_done {
        let mentions = texts.matches(&d.child.to_string()).count();
        assert!(mentions <= 1, "{} named more than once", d.child);
        shown += mentions;
        assert_eq!(
            events
                .delegation_upserts(d.child)
                .iter()
                .filter(|e| e.status == DelegationStatus::Completed && e.notified)
                .count(),
            1,
            "{} completion notified exactly once; snapshots: {:?}",
            d.child,
            events
                .delegation_upserts(d.child)
                .iter()
                .map(|e| (e.status, e.phase, e.generation, e.notified))
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(shown + summarized, 50, "{texts}");
    assert_eq!(rig.kernel.broker.tree_stats(root.id).created, 50);
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!((stats.running, stats.queued, stats.active), (0, 0, 0));
    eprintln!(
        "fan-out 50 / concurrency 8: peak {peak} running ({samples} samples), {} notice turns, {summarized} summarized reports, done in {elapsed:?}",
        named.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_queue_is_first_in_first_out() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let lines: Vec<String> = (0..10)
        .map(|i| {
            // The first one runs until all others are in the queue.
            let job = format!("job {i}");
            let prompt = if i == 0 { held_prompt(&job) } else { job };
            let args = json!({"prompt": prompt, "agent": "fake:chunks=2,interval_ms=5"});
            directive("fleet_delegate", &args)
        })
        .collect();
    rig.send(root.id, &lines.join("\n")).await;
    let calls = rig.wait_tool_calls(root.id, 10).await;
    let positions: Vec<Option<u64>> = calls
        .iter()
        .map(|c| c.2["queue_position"].as_u64())
        .collect();
    assert_eq!(positions[0], None);
    assert_eq!(positions[1], Some(1));
    assert_eq!(positions[9], Some(9));
    rig.release_turn(id_of(&calls[0].2, "delegate")).await;
    wait_for("ten delegates done", || async {
        let ds = rig.delegations(root.id).await;
        (ds.len() == 10 && ds.iter().all(|d| d.status == DelegationStatus::Completed)).then_some(())
    })
    .await;
    // Accepted in order = ordered by id; started in that same order.
    let ds = rig.delegations(root.id).await;
    let accepted: Vec<SessionId> = ds.iter().map(|d| d.child).collect();
    for &child in &accepted {
        events.wait_turn_starts(child, 1).await;
    }
    let started: Vec<SessionId> = events
        .all()
        .into_iter()
        .filter_map(|e| match e {
            EventBody::Session { event, .. } if accepted.contains(&event.session) => {
                matches!(event.kind, EventKind::TurnStarted { .. }).then_some(event.session)
            }
            _ => None,
        })
        .collect();
    assert_eq!(started, accepted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn if_busy_reject_fails_fast_with_capacity_exceeded_and_creates_nothing() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": held_prompt("long"), "agent": FAST}),
        )
        .await;
    assert!(!failed, "{out}");
    let running = id_of(&out, "delegate");

    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "no room", "if_busy": "reject"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "capacity_exceeded");
    assert_eq!(out["error"]["retryable"], true);
    // Nothing was created for the rejected call...
    assert_eq!(rig.delegations(root.id).await.len(), 1);
    assert_eq!(rig.kernel.broker.tree_stats(root.id).created, 1);
    // ...and a queued one waits its turn.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "wait", "agent": FAST}),
        )
        .await;
    assert!(!failed);
    assert_eq!(out["status"], "queued");
    assert_eq!(out["queue_position"], 1);
    let queued = id_of(&out, "delegate");
    assert_eq!(
        rig.delegation(root.id, queued).await.phase,
        DelegationPhase::Queued
    );
    assert_eq!(
        rig.kernel
            .sessions
            .get(queued)
            .await
            .map_err(|e| e.code)
            .unwrap_err(),
        fleet_protocol::error::ErrorCode::NotFound
    );

    // The listing shows both, with the queue position.
    let (listing, _) = rig.host_call(root.id, "fleet_delegates", json!({})).await;
    let rows = listing["delegates"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["delegate"], json!(running));
    assert_eq!(rows[1]["status"], "queued");
    assert_eq!(rows[1]["queue_position"], 1);
    let (active, _) = rig
        .host_call(root.id, "fleet_delegates", json!({"status": "active"}))
        .await;
    assert_eq!(active["delegates"].as_array().unwrap().len(), 2);

    // When the first finishes, the queued one starts and completes.
    rig.release_turn(running).await;
    wait_for("both done", || async {
        let ds = rig.delegations(root.id).await;
        ds.iter()
            .all(|d| d.status == DelegationStatus::Completed)
            .then_some(())
    })
    .await;
    let (done, _) = rig
        .host_call(root.id, "fleet_delegates", json!({"status": "active"}))
        .await;
    assert!(done["delegates"].as_array().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tree_lifetime_cap_is_enforced() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let rig = rig(Limits {
        max_tree_delegations: 3,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    for i in 0..3 {
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": format!("n{i}")}),
            )
            .await;
        assert!(!failed, "{out}");
    }
    let (out, failed) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": "n3"}))
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "lifetime_limit_reached");
    assert!(
        out["error"]["message"]
            .as_str()
            .unwrap()
            .contains("3 delegations")
    );
    let delegates = rig.delegations(root.id).await;
    assert_eq!(delegates.len(), 3);

    // The cap counts the whole tree, whoever delegates.
    let first = delegates[0].child;
    let (out, _) = rig
        .host_call(first, "fleet_delegate", json!({"prompt": "deeper"}))
        .await;
    assert_eq!(out["error"]["code"], "lifetime_limit_reached");
    // Another tree has its own budget.
    let other = rig.root(FAST).await;
    let (out, failed) = rig
        .host_call(other.id, "fleet_delegate", json!({"prompt": "fresh"}))
        .await;
    assert!(!failed, "{out}");

    // It survives a restart of the counter (reloaded from the store).
    for delegate in delegates {
        rig.reported(root.id, delegate.child).await;
    }
    wait_for("the root's last notice turn to end", || async {
        let owner = rig
            .kernel
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, root.id))
            .await
            .unwrap()
            .unwrap();
        (owner.phase == OwnerPhase::Idle).then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        DaemonConfig {
            limits: Limits {
                max_tree_delegations: 3,
                ..limits()
            }
            .into(),
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        drivers(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let mut stage = "waiting for the root lease";
    tokio::time::timeout(WAIT, async {
        while kernel.worktrees.lease(rig.worktree).is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        stage = "send did not return";
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), root.id, TurnInput::text("back"))
            .await
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out after {WAIT:?}: {stage}: {:?}",
            kernel.sessions.activity(root.id)
        )
    })
    .expect("send to the recovered root failed");
    let host = kernel.broker.tool_host(root.id);
    let out = host
        .call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate",
            json!({"prompt": "after restart"}),
        )
        .await;
    let out: Value = serde_json::from_str(&out.text).unwrap();
    assert_eq!(out["error"]["code"], "lifetime_limit_reached", "{out}");
    kernel.shutdown().await;
}

// ---- stop semantics ---------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_a_parent_leaves_its_children_running_and_their_notice_unnotified() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "slow job", "agent": SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    wait_for("child running", || async {
        rig.is_running(child).await.then_some(())
    })
    .await;

    // Session scope (the default): the parent goes, the child does not.
    rig.kernel.sessions.stop(root.id).await.unwrap();
    assert_eq!(rig.state(root.id).await, SessionState::Stopped);
    assert!(matches!(
        rig.state(child).await,
        SessionState::Running { .. }
    ));

    let d = wait_for("child finishes on its own", || async {
        let d = rig.delegation(root.id, child).await;
        (d.status == DelegationStatus::Completed).then_some(d)
    })
    .await;
    assert_eq!(d.results[0].excerpt, "echo: slow job");
    // The parent can never hear of it: recorded, not delivered, not an error.
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!rig.delegation(root.id, child).await.notified);
    assert!(events.notice_turns(root.id).is_empty());
    assert_eq!(rig.state(root.id).await, SessionState::Stopped);
    assert_eq!(rig.state(child).await, SessionState::Idle);
    // Visible through the protocol listing and the tool of an ancestor.
    let (listing, _) = rig.host_call(child, "fleet_delegates", json!({})).await;
    assert_eq!(listing["ok"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupting_a_parent_does_not_touch_its_children() {
    let rig = rig(limits()).await;
    let root = rig.root(VERY_SLOW).await;
    // The parent starts a delegate, then keeps talking for ~1.6 s.
    rig.send(
        root.id,
        &directive("fleet_delegate", &json!({"prompt": "work", "agent": SLOW})),
    )
    .await;
    let child = wait_for("child created", || async {
        rig.delegations(root.id).await.first().map(|d| d.child)
    })
    .await;
    wait_for("both running", || async {
        (rig.is_running(child).await && rig.is_running(root.id).await).then_some(())
    })
    .await;
    rig.kernel.sessions.interrupt(root.id).await.unwrap();
    rig.wait_idle(root.id).await;
    // The child kept going and finished on its own.
    wait_for("child completed", || async {
        (rig.delegation(root.id, child).await.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    let d = rig.delegation(root.id, child).await;
    assert_eq!(d.results[0].excerpt, "echo: work");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tree_stop_settles_every_descendant_with_ancestor_stopped() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;

    // root -> child -> grandchild, both slow.
    let nested = directive(
        "fleet_delegate",
        &json!({"prompt": "grandchild work", "agent": VERY_SLOW, "description": "grand"}),
    );
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": format!("{nested}\nthen wait"), "agent": VERY_SLOW, "description": "child"}),
        )
        .await;
    let child = id_of(&out, "delegate");
    let grand = wait_for("grandchild", || async {
        rig.delegations(child).await.first().map(|d| d.child)
    })
    .await;
    wait_for("both running", || async {
        (rig.is_running(grand).await && rig.is_running(child).await).then_some(())
    })
    .await;

    // The root stops its child with scope tree, through the tool.
    let out = rig
        .call(
            root.id,
            "fleet_delegate_stop",
            &json!({"delegate": child, "scope": "tree"}),
        )
        .await;
    assert_eq!(out["ok"], true);
    assert_eq!(out["scope"], "tree");
    assert_eq!(rig.state(child).await, SessionState::Stopped);
    assert_eq!(rig.state(grand).await, SessionState::Stopped);
    assert_ne!(rig.state(root.id).await, SessionState::Stopped);

    let c = wait_for("child settled", || async {
        let d = rig.delegation(root.id, child).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(c.status, DelegationStatus::Stopped);
    assert_eq!(c.reason.as_deref(), Some("stopped_by_parent"));
    // The stopper knew: no notice for it.
    assert!(c.notified);
    let g = wait_for("grandchild settled", || async {
        let d = rig.delegation(child, grand).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(g.status, DelegationStatus::Stopped);
    assert_eq!(g.reason.as_deref(), Some("ancestor_stopped"));
    assert_eq!(g.results[0].reason.as_deref(), Some("ancestor_stopped"));
    // Stopping again is harmless.
    let again = rig
        .call(
            root.id,
            "fleet_delegate_stop",
            &json!({"delegate": child, "scope": "tree"}),
        )
        .await;
    assert_eq!(again["ok"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_tree_stop_and_a_session_scope_tool_stop_differ() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let nested = directive(
        "fleet_delegate",
        &json!({"prompt": "grandchild work", "agent": VERY_SLOW, "description": "grand"}),
    );
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": format!("{nested}\nwait"), "agent": VERY_SLOW, "description": "child"}),
        )
        .await;
    let child = id_of(&out, "delegate");
    let grand = wait_for("grandchild", || async {
        rig.delegations(child).await.first().map(|d| d.child)
    })
    .await;
    wait_for("grandchild running", || async {
        rig.is_running(grand).await.then_some(())
    })
    .await;

    // Session scope via the tool: only the child; the grandchild goes on.
    let out = rig
        .call(root.id, "fleet_delegate_stop", &json!({"delegate": child}))
        .await;
    assert_eq!(out["scope"], "session");
    assert_eq!(rig.state(child).await, SessionState::Stopped);
    assert!(matches!(
        rig.state(grand).await,
        SessionState::Running { .. }
    ));
    let c = rig.delegation(root.id, child).await;
    assert_eq!(c.reason.as_deref(), Some("stopped_by_parent"));

    // The stopped child's delegate finishes later; its notice has no one to go to.
    wait_for("grandchild completed", || async {
        (rig.delegation(child, grand).await.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!rig.delegation(child, grand).await.notified);

    // A tree stop from outside (`StopSession { scope: Tree }`).
    let root2 = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root2.id,
            "fleet_delegate",
            json!({"prompt": "w", "agent": VERY_SLOW}),
        )
        .await;
    let kid = id_of(&out, "delegate");
    wait_for("kid running", || async {
        rig.is_running(kid).await.then_some(())
    })
    .await;
    rig.kernel
        .sessions
        .stop_scoped(root2.id, StopScope::Tree)
        .await
        .unwrap();
    let k = wait_for("kid settled", || async {
        let d = rig.delegation(root2.id, kid).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(k.status, DelegationStatus::Stopped);
    assert_eq!(k.reason.as_deref(), Some("ancestor_stopped"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_queued_work_cancels_it_and_a_tree_stop_cancels_queued_descendants() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": held_prompt("hog"), "agent": FAST}),
        )
        .await;
    let hog = id_of(&out, "delegate");
    let mut queued = Vec::new();
    for i in 0..3 {
        let (out, _) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": format!("q{i}"), "agent": FAST}),
            )
            .await;
        assert_eq!(out["status"], "queued");
        queued.push(id_of(&out, "delegate"));
    }
    assert_eq!(rig.kernel.broker.tree_stats(root.id).queued, 3);

    // Cancel the middle one.
    let out = rig
        .call(
            root.id,
            "fleet_delegate_stop",
            &json!({"delegate": queued[1]}),
        )
        .await;
    assert_eq!(out["was_queued"], true);
    let d = rig.delegation(root.id, queued[1]).await;
    assert_eq!(d.status, DelegationStatus::Stopped);
    assert_eq!(d.reason.as_deref(), Some("stopped_by_parent"));
    assert_eq!(rig.kernel.broker.tree_stats(root.id).queued, 2);

    // Stop the tree under the root: the hog and the remaining queued ones.
    rig.kernel
        .sessions
        .stop_scoped(root.id, StopScope::Tree)
        .await
        .unwrap();
    for id in [hog, queued[0], queued[2]] {
        let d = wait_for("settled", || async {
            let d = rig.delegation(root.id, id).await;
            d.status.is_terminal().then_some(d)
        })
        .await;
        assert_eq!(d.status, DelegationStatus::Stopped, "{id}");
        assert_eq!(d.reason.as_deref(), Some("ancestor_stopped"), "{id}");
    }
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!((stats.running, stats.queued, stats.active), (0, 0, 0));
    // The cancelled work never got a session.
    assert!(rig.kernel.sessions.get(queued[0]).await.is_err());
}

// ---- notice delivery -------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_parent_gets_the_notice_after_its_turn_ends() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(SLOW).await;
    // The turn delegates (instant), then streams its reply for ~480 ms; the
    // delegate is done long before that.
    rig.send(
        root.id,
        &directive("fleet_delegate", &json!({"prompt": "quick", "agent": FAST})),
    )
    .await;
    let child = wait_for("delegate completed", || async {
        let ds = rig.delegations(root.id).await;
        ds.first()
            .filter(|d| d.status == DelegationStatus::Completed)
            .map(|d| d.child)
    })
    .await;
    // Still busy: the notice is waiting, not delivered.
    assert!(matches!(
        rig.state(root.id).await,
        SessionState::Running { .. }
    ));
    assert!(!rig.delegation(root.id, child).await.notified);
    assert!(events.notice_turns(root.id).is_empty());

    wait_for("notice delivered", || async {
        rig.delegation(root.id, child).await.notified.then_some(())
    })
    .await;
    events.wait_notices(root.id, 1).await;
    let all = events.all();
    let first_end = all
        .iter()
        .position(|e| matches!(e, EventBody::Session { event, .. } if event.session == root.id && matches!(event.kind, EventKind::TurnEnded { .. })))
        .unwrap();
    let notice_start = all
        .iter()
        .position(|e| matches!(e, EventBody::Session { event, .. } if event.session == root.id && matches!(event.kind, EventKind::TurnStarted { provenance: Provenance::DelegateNotice { .. }, .. })))
        .unwrap();
    assert!(first_end < notice_start, "notice came after the turn ended");
    assert_eq!(events.notice_turns(root.id), [child]);
}

/// Turns Focus Mode on for `session`.
async fn focus_on(rig: &Rig, session: SessionId) {
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::request::RequestBody::UpdateSession {
                id: session,
                title: None,
                hidden: None,
                tab_order: None,
                pinned: None,
                focus: Some(true),
            },
        )
        .await
        .expect("focus on");
}

/// In Focus Mode a report steered into a native wait carries fleet's note to
/// the harness, and its broker-delivery record keeps the report without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steered_report_in_focus_mode_stores_no_note() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root("fake:chunks=1,steer=1").await;
    focus_on(&rig, root.id).await;
    let turn = rig
        .send(
            root.id,
            &format!(
                "{}\n!wait",
                directive("fleet_delegate", &json!({"prompt": "quick", "agent": FAST}))
            ),
        )
        .await;
    steered_once(&rig, &events, root.id, turn).await;
    let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
    let inputs: Vec<String> = db
        .prepare("SELECT data FROM broker_delivery_inputs")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(!inputs.is_empty(), "the steer's delivery record");
    assert!(
        inputs.iter().all(|data| !data.contains("<fleet-focus>")),
        "{inputs:?}"
    );
}

/// A delegate that answers only with a focused response (no assistant text)
/// reports that response as its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegates_focused_response_is_its_answer() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({
                "prompt": format!(
                    "{}\n!silent",
                    directive("fleet_send_focused_response", &json!({"text": "All done."}))
                ),
                "agent": FAST,
                "description": "focused",
            }),
        )
        .await;
    assert!(!failed, "{out}");
    let child = id_of(&out, "delegate");
    let d = rig.reported(root.id, child).await;
    assert_eq!(d.status, DelegationStatus::Completed);
    assert!(
        d.results[0].excerpt.contains("All done."),
        "{:?}",
        d.results[0].excerpt
    );
}

/// A parent blocked in its harness's native wait (Codex's `collab_wait`)
/// never ends the turn a notice waits for: the notice is steered into that
/// turn instead, once, and no notice turn follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_blocked_in_a_native_wait_is_steered_its_notice() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root("fake:chunks=1,steer=1").await;
    let turn = rig
        .send(
            root.id,
            &format!(
                "{}\n!wait",
                directive("fleet_delegate", &json!({"prompt": "quick", "agent": FAST}))
            ),
        )
        .await;
    steered_once(&rig, &events, root.id, turn).await;
    {
        // Fleet's send records: the delegate's task is its requester's, and the
        // steered notice a report.
        use crate::send_records::{has, parts, wait_sent};
        use fleet_core::handoff::InputOrigin::{Report, Requester};
        let child = rig.delegations(root.id).await[0].child;
        let task = wait_sent(&rig.kernel.deps.store, child, |s| !s.is_empty()).await;
        assert_eq!(parts(&task), [(Requester, Some("quick"))]);
        let sent = wait_sent(&rig.kernel.deps.store, root.id, |s| has(s, Report)).await;
        assert_eq!(sent.last().unwrap().turn, turn, "steered into the wait");
        assert_eq!(
            parts(std::slice::from_ref(sent.last().unwrap())),
            [(Report, None)]
        );
        // Sent from its delegate, also when steered into a running turn.
        let from_child = Some(fleet_core::source::SentSource::of(
            fleet_core::source::MessageSource::Delegate { child: Some(child) },
        ));
        assert_eq!(sent.last().unwrap().source, from_child, "send record");
    }
}

/// The same when the notice was due before the wait began: the wait starting
/// is what delivers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_notice_due_before_a_native_wait_is_steered_when_the_wait_starts() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root("fake:chunks=1,steer=1").await;
    let turn = rig
        .send(
            root.id,
            &format!(
                "{}\n!sleep 600\n!wait",
                directive("fleet_delegate", &json!({"prompt": "quick", "agent": FAST}))
            ),
        )
        .await;
    // Due and still held while the turn runs outside a wait.
    let child = wait_for("delegate completed", || async {
        rig.delegations(root.id)
            .await
            .into_iter()
            .find(|d| d.status == DelegationStatus::Completed)
            .map(|d| d.child)
    })
    .await;
    assert!(!rig.delegation(root.id, child).await.notified);
    steered_once(&rig, &events, root.id, turn).await;
}

/// A notice steered in is not the person writing: an async question the
/// agent asked them before its wait stays open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steered_notice_leaves_the_persons_async_question_open() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root("fake:chunks=1,steer=1").await;
    let ask = r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "text"}, "required": true}]"#;
    let turn = rig
        .send(
            root.id,
            &format!(
                "!ask-async {ask}\n{}\n!wait",
                directive("fleet_delegate", &json!({"prompt": "quick", "agent": FAST}))
            ),
        )
        .await;
    steered_once(&rig, &events, root.id, turn).await;
    let detail = rig.kernel.sessions.detail(root.id).await.unwrap();
    assert_eq!(detail.pending_approvals.len(), 1, "the question is open");
}

/// The end of a turn does not prove that the agent read a steered report. So it comes one more
/// time, in a turn, and says that it may be known already.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steered_notice_without_an_echo_gets_one_marked_turn() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root("fake:chunks=1,steer=1").await;
    let turn = rig
        .send(
            root.id,
            &format!(
                "{}\n!wait-drop",
                directive("fleet_delegate", &json!({"prompt": "quick", "agent": FAST}))
            ),
        )
        .await;
    wait::turn_ended(&rig.kernel, root.id, turn).await;
    events.wait_notices(root.id, 1).await;
    rig.wait_idle(root.id).await;
    let delegation = &rig.delegations(root.id).await[0];
    let (report, failed) = rig
        .host_call(root.id, "fleet_delegates", json!({"status": "delivery"}))
        .await;
    assert!(!failed, "{report}");
    let entries = report["delivery"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(entries[0]["child"], json!(delegation.child));
    assert_eq!(entries[0]["generation"], json!(delegation.generation));
    assert_eq!(entries[0]["outcome"], "report_accepted");
    assert!(delegation.notified);
    rig.run(root.id, "continue without a report").await;
    assert_eq!(events.notice_turns(root.id), [delegation.child]);
    let texts = rig.user_texts(root.id).await;
    assert!(!texts.last().unwrap().contains("[delegate update]"));
    let mark = "This result may have reached you before";
    assert_eq!(texts.join("\n").matches(mark).count(), 1);
}

/// `root`'s `turn` ends with its one delegate's notice steered into its wait,
/// marked delivered, and with no notice turn.
async fn steered_once(rig: &Rig, events: &Events, root: SessionId, turn: TurnId) {
    wait::turn_ended(&rig.kernel, root, turn).await;
    let replies = rig.texts(root, Role::Assistant).await;
    let reply = replies.last().expect("a reply");
    assert!(
        reply.contains("[steered -> [delegate update]") && reply.contains("finished: completed"),
        "the notice was steered in: {reply}"
    );
    let ds = rig.delegations(root).await;
    assert!(ds.iter().all(|d| d.notified), "marked delivered: {ds:?}");
    // Nothing more comes: the notice was delivered once.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(events.notice_turns(root).is_empty());
    rig.wait_idle(root).await;
}

// Uses super::handoff::claude_mention_probe while mod handoff is Unix-only.
#[cfg(unix)]
#[tokio::test]
async fn queued_mail_with_literal_at_text_rides_the_first_turn() {
    first_claude_rider(false).await;
}

// Uses super::handoff::reference_recorder while mod handoff is Unix-only.
#[cfg(unix)]
#[tokio::test]
async fn references_are_checked_on_every_session_entry_route() {
    let (driver, frames) = super::handoff::reference_recorder(HarnessKind::Claude);
    let rig = rig_with_drivers(DaemonConfig::default(), drivers().with(driver)).await;
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let other = rig
        .kernel
        .worktrees
        .create(&ctx, rig.project, None, None, None)
        .await
        .unwrap()
        .worktree;
    let private = rig.home.join("test-note");
    std::fs::write(&private, b"fixture").unwrap();
    let mut request = create("fake:steer=1", rig.worktree);
    request.harness.kind = HarnessKind::Claude;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    for route in ["steer", "delegate", "fork", "resume"] {
        let source = sessions.create(&ctx, request.clone()).await.unwrap();
        let own = source.cwd.join("README");
        let foreign = other.path.join("README");
        assert!(own.is_file() && foreign.is_file());
        let target = match route {
            "steer" => {
                rig.send(source.id, &held_prompt("hold")).await;
                rig.held_question(source.id).await;
                source.id
            }
            "fork" => {
                let events = Events::start(&rig.kernel);
                let turn = rig.send(source.id, "fork boundary").await;
                wait_for("fork source history commit", || async {
                    events.bodies.lock().iter().any(|body| {
                        matches!(body, EventBody::Session { event, .. } if event.session == source.id
                            && matches!(event.kind, EventKind::TurnEnded { turn: ended, .. } if ended == turn))
                    }).then_some(())
                }).await;
                sessions.fork(&ctx, source.id).await.unwrap().id
            }
            "resume" => {
                rig.run(source.id, "resume boundary").await;
                sessions.park(source.id).await.unwrap();
                source.id
            }
            _ => parent.id,
        };
        for (path, allowed) in [(&private, false), (&foreign, false), (&own, true)] {
            if route == "resume" {
                assert!(!sessions.is_live(target));
            }
            let before = frames().len();
            let prompt = format!("inspect @{}", path.display());
            let result = match route {
                "delegate" => {
                    let (reply, failed) = rig
                        .host_call(
                            target,
                            "fleet_delegate",
                            json!({"prompt":prompt,"harness":"claude","worktree":rig.worktree}),
                        )
                        .await;
                    if failed {
                        Err(reply.to_string())
                    } else {
                        Ok(())
                    }
                }
                "steer" => sessions
                    .steer(target, TurnInput::text(prompt))
                    .await
                    .map_err(|err| err.message),
                _ => sessions
                    .send_turn(&ctx, target, TurnInput::text(prompt))
                    .await
                    .map(|_| ())
                    .map_err(|err| err.message),
            };
            assert_eq!(
                frames().len(),
                before + usize::from(allowed),
                "{route}: {result:?}"
            );
            if allowed {
                result.unwrap();
            } else {
                let reason = result.unwrap_err();
                let boundary = if path == &foreign {
                    "another worktree"
                } else {
                    "protected store"
                };
                assert!(reason.contains(boundary), "{route}: {reason}");
            }
        }
    }
    rig.kernel.shutdown().await;
}

// Uses the Unix python3 mock Claude helper from sessions::mention_frame_recorder.
#[cfg(unix)]
#[tokio::test]
async fn older_claude_refuses_mentions_in_caller_mail() {
    let files = TempDir::new().unwrap();
    std::fs::write(
        files.path().join("init.json"),
        r#"{"claude_code_version":"2.1.247"}"#,
    )
    .unwrap();
    let recorder = super::sessions::mention_frame_recorder(files.path());
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..Default::default()
        },
        drivers().with(recorder),
    )
    .await;
    let mut request = create(FAST, rig.worktree);
    request.harness = HarnessRef::new(HarnessKind::Claude);
    request.permission_mode = Some(PermissionMode::FullAccess);
    let receiver = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap()
        .id;
    let sender = rig.root_with_mode(PermissionMode::FullAccess).await;
    let message = json!({"to":receiver,"message":"mail fixture@host","wake":false});
    let reason = "this Claude CLI does not support safe file mentions; update Claude Code to 2.1.248 or later, or remove the @mention";
    let private = rig.home.join("mail-fixture");
    std::fs::write(&private, b"fixture").unwrap();
    let reference = json!({"to":receiver,"message":format!("file://{}", private.display())});
    for (body, expected) in [(reference, "protected store"), (message.clone(), reason)] {
        let (error, failed) = rig.host_call(sender.id, "fleet_send_message", body).await;
        assert!(failed && error.to_string().contains(expected), "{error}");
    }
    rig.kernel.sessions.park(receiver).await.unwrap();
    let (receipt, failed) = rig
        .host_call(sender.id, "fleet_send_message", message)
        .await;
    assert!(!failed, "{receipt}");
    assert_eq!(receipt["delivery"], "held_until_next_turn");
    let refused = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            receiver,
            TurnInput::text("plain fixture"),
        )
        .await
        .unwrap_err();
    assert!(refused.message.contains(reason), "{refused}");
    assert!(!files.path().join("received").exists());
    rig.kernel.shutdown().await;
}

// Uses super::handoff::claude_mention_probe while mod handoff is Unix-only.
#[cfg(unix)]
#[tokio::test]
async fn queued_report_with_literal_at_text_rides_the_first_turn() {
    first_claude_rider(true).await;
}

#[cfg(unix)]
async fn first_claude_rider(report: bool) {
    let (probe, _support) = super::handoff::claude_mention_probe();
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        drivers().with(probe),
    )
    .await;
    let mut request = create(FAST, rig.worktree);
    request.harness = HarnessRef::new(HarnessKind::Claude);
    request.permission_mode = Some(PermissionMode::FullAccess);
    let parent = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap()
        .id;
    let quotation = "git@host:org/repo.git";
    let child = if report {
        let (out, failed) = rig.host_call(parent, "fleet_delegate", json!({"prompt":held_prompt("wait for release"),"description":quotation,"harness":"fake"})).await;
        assert!(!failed, "{out}");
        let child = id_of(&out, "delegate");
        rig.held_question(child).await;
        Some(child)
    } else {
        None
    };
    rig.kernel.sessions.park(parent).await.unwrap();
    if let Some(child) = child {
        rig.release_turn(child).await;
        wait_for("report ready", || async {
            rig.delegation(parent, child)
                .await
                .status
                .is_terminal()
                .then_some(())
        })
        .await;
    } else {
        let sender = rig.root_with_mode(PermissionMode::FullAccess).await;
        let (out, failed) = rig
            .host_call(
                sender.id,
                "fleet_send_message",
                json!({"to":parent,"message":quotation,"wake":false}),
            )
            .await;
        assert!(!failed, "{out}");
        assert_eq!(out["delivery"], "held_until_next_turn");
    }
    rig.run(parent, "first plain turn").await;
    let texts = rig.user_texts(parent).await;
    assert!(
        texts
            .last()
            .is_some_and(|text| text.contains(quotation) && text.ends_with("first plain turn")),
        "first turn did not include the rider: {texts:?}"
    );
    if let Some(child) = child {
        rig.reported(parent, child).await;
    }
    rig.run(parent, "one more turn").await;
    let texts = rig.user_texts(parent).await;
    assert_eq!(
        texts.iter().filter(|text| text.contains(quotation)).count(),
        1
    );
    assert_eq!(texts.last().map(String::as_str), Some("one more turn"));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_parent_is_not_resumed_for_a_notice_and_gets_it_with_its_next_turn() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "long job", "agent": SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    wait_for("child running", || async {
        rig.is_running(child).await.then_some(())
    })
    .await;
    // Parking a parent never touches its child.
    rig.kernel.sessions.park(root.id).await.unwrap();
    assert_eq!(rig.state(root.id).await, SessionState::Parked);
    assert!(matches!(
        rig.state(child).await,
        SessionState::Running { .. }
    ));

    wait_for("child completed", || async {
        (rig.delegation(root.id, child).await.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    // Well past the batching window: still parked, notice held.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.state(root.id).await, SessionState::Parked);
    assert!(events.notice_turns(root.id).is_empty());
    assert!(!rig.delegation(root.id, child).await.notified);

    // A human message resumes it; the held notice leads the input.
    rig.run(root.id, "carry on please").await;
    let texts = rig.user_texts(root.id).await;
    let last = texts.last().unwrap();
    assert!(
        last.starts_with(&format!(
            "[delegate update]\ndelegate long job ({child}) finished: completed"
        )),
        "{last}"
    );
    assert!(last.ends_with("carry on please"), "{last}");
    // Recorded as a report in front of the person's words.
    {
        use crate::send_records::{parts, wait_sent};
        use fleet_core::handoff::InputOrigin::{Person, Report};
        let sent = wait_sent(&rig.kernel.deps.store, root.id, |s| !s.is_empty()).await;
        assert_eq!(
            parts(&sent),
            [(Report, None), (Person, Some("carry on please"))]
        );
        // The person's untagged words take no source from the report in
        // front: unknown on the record, live and on the page alike.
        let unknown = Some(fleet_core::source::SentSource::of(
            fleet_core::source::MessageSource::Unknown,
        ));
        assert_eq!(sent[0].source, unknown, "send record");
        let [live, paged] = events.sources(&rig, root.id, sent[0].echo).await;
        assert_eq!((live, paged), (unknown.clone(), unknown));
    }
    wait_for("notice marked delivered", || async {
        rig.delegation(root.id, child).await.notified.then_some(())
    })
    .await;
    // Delivered once: another message carries no notice.
    rig.run(root.id, "and again").await;
    assert_eq!(rig.user_texts(root.id).await.last().unwrap(), "and again");
    assert!(
        events.notice_turns(root.id).is_empty(),
        "delivered in a human turn, not its own"
    );
}

/// A root that was stopped while its delegate was still working; the delegate
/// then finished and could not tell it. Returns `(root, child)`, the
/// delegation settled and not notified.
async fn stopped_parent_with_a_missed_notice(rig: &Rig) -> (Session, SessionId) {
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "long job", "agent": SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    wait_for("child running", || async {
        rig.is_running(child).await.then_some(())
    })
    .await;
    rig.kernel.sessions.stop(root.id).await.unwrap();
    wait_for("child completed", || async {
        (rig.delegation(root.id, child).await.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    // Past the batching window: the notice had its chance and could not be
    // delivered to a stopped session.
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(rig.state(root.id).await, SessionState::Stopped);
    assert!(!rig.delegation(root.id, child).await.notified);
    (root, child)
}

fn turn_with_missed_notice(child: SessionId, typed: &str) -> String {
    // The held notice is its own block (ending in a blank line); the harness echo joins blocks with a newline.
    format!(
        "[delegate update]\ndelegate long job ({child}) finished: completed; call fleet_delegate_output for details\n{NONE_LEFT}\n\n\n{typed}"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_to_a_stopped_parent_resumes_it_and_carries_what_it_missed_in_the_same_turn() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let (root, child) = stopped_parent_with_a_missed_notice(&rig).await;

    // Exactly what the owner did: type a message into the stopped session.
    rig.run(root.id, "carry on please").await;

    // One turn, the person's: the notice leads it, their text follows.
    let texts = rig.user_texts(root.id).await;
    assert_eq!(texts.len(), 1, "{texts:?}");
    assert_eq!(texts[0], turn_with_missed_notice(child, "carry on please"));
    events.wait_turn_starts(root.id, 1).await;
    assert_eq!(events.turn_starts(root.id), [Provenance::Human]);
    assert_eq!(
        events.notice_turns(root.id),
        Vec::<SessionId>::new(),
        "no turn of its own for the notice"
    );
    wait_for("notice marked delivered", || async {
        rig.delegation(root.id, child).await.notified.then_some(())
    })
    .await;

    // Delivered once.
    rig.run(root.id, "and again").await;
    assert_eq!(rig.user_texts(root.id).await.last().unwrap(), "and again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_brings_a_stopped_parent_back_idle_and_its_notices_wait_for_the_next_message() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let (root, child) = stopped_parent_with_a_missed_notice(&rig).await;

    let outcome = rig
        .kernel
        .sessions
        .resume(&RequestCtx::internal(), root.id, StopScope::Session)
        .await
        .unwrap();
    assert_eq!(outcome.resumed, [root.id]);
    assert_eq!(outcome.session.state, SessionState::Idle);
    assert_eq!(rig.state(root.id).await, SessionState::Idle);

    // Idle with an undelivered notice: nothing starts a turn behind the
    // user's back, however long it sits there.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rig.state(root.id).await, SessionState::Idle);
    assert_eq!(events.turn_starts(root.id), Vec::<Provenance>::new());
    assert!(!rig.delegation(root.id, child).await.notified);
    assert_eq!(rig.user_texts(root.id).await, Vec::<String>::new());

    // The first message from the user carries it, as one turn.
    rig.run(root.id, "what happened?").await;
    assert_eq!(
        rig.user_texts(root.id).await,
        [turn_with_missed_notice(child, "what happened?")]
    );
    events.wait_turn_starts(root.id, 1).await;
    assert_eq!(events.turn_starts(root.id), [Provenance::Human]);
    wait_for("notice marked delivered", || async {
        rig.delegation(root.id, child).await.notified.then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_waiting_for_delegates_is_not_idle_parked_but_can_be_parked_on_request() {
    let rig = rig(Limits {
        idle_park_after: Duration::from_millis(100),
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    // Delegate in a turn: an idle root can park before a call from outside.
    let args = json!({"prompt": "slow", "agent": "fake:chunks=8,interval_ms=500"});
    let out = rig.call(root.id, "fleet_delegate", &args).await;
    let child = id_of(&out, "delegate");
    // Idle for much longer than the idle-park timeout, child still running.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        rig.state(root.id).await.is_live(),
        "pinned while it has delegates"
    );
    // After the child finished and was reported, it parks like any idle one.
    rig.reported(root.id, child).await;
    wait_for("idle parked", || async {
        (rig.state(root.id).await == SessionState::Parked).then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn notices_that_arrive_together_are_batched_into_one_turn() {
    let rig = rig(Limits {
        notice_quiet: Duration::from_millis(300),
        notice_cap: Duration::from_millis(2000),
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    // Keep the parent busy until all four reports are queued. Whether
    // their turns fit into one wall-clock debounce window is irrelevant.
    rig.send(root.id, &held_prompt("hold")).await;
    rig.held_question(root.id).await;
    for i in 0..4 {
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": format!("p{i}"), "description": format!("d{i}"), "agent": FAST}),
            )
            .await;
        assert!(!failed, "{out}");
    }
    wait_for(
        "all four reports queued while the parent is busy",
        || async {
            let ds = rig.delegations(root.id).await;
            (ds.len() == 4 && ds.iter().all(|d| d.status.is_terminal() && !d.notified))
                .then_some(())
        },
    )
    .await;
    rig.release_turn(root.id).await;
    wait_for("all notified", || async {
        let ds = rig.delegations(root.id).await;
        (ds.len() == 4 && ds.iter().all(|d| d.status.is_terminal() && d.notified)).then_some(())
    })
    .await;
    events.wait_notices(root.id, 1).await;
    assert_eq!(events.notice_turns(root.id).len(), 1, "one batched turn");
    let text = wait_for("batched notice persisted", || async {
        rig.user_texts(root.id)
            .await
            .pop()
            .filter(|text| text.starts_with("4 delegates finished:"))
    })
    .await;
    assert!(
        text.starts_with("4 delegates finished:\n- delegate d"),
        "{text}"
    );
    assert_eq!(text.lines().count(), 7);
    assert!(text.ends_with(NONE_LEFT), "{text}");
    {
        // A notice turn of its own is recorded as a report only.
        use crate::send_records::{has, parts, wait_sent};
        use fleet_core::handoff::InputOrigin::Report;
        let sent = wait_sent(&rig.kernel.deps.store, root.id, |s| has(s, Report)).await;
        assert_eq!(
            parts(std::slice::from_ref(sent.last().unwrap())),
            [(Report, None)]
        );
        // A batch from four delegates names none of them.
        assert_eq!(
            sent.last().unwrap().source,
            Some(fleet_core::source::SentSource::of(
                fleet_core::source::MessageSource::Delegate { child: None },
            ))
        );
    }
}

// ---- follow-ups -------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_up_starts_a_new_generation_with_its_own_result_and_notice() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "first task", "description": "worker"}),
        )
        .await;
    let child = id_of(&out, "delegate");
    rig.reported(root.id, child).await;
    wait_for("the first notice turn ended", || async {
        let mut notice_turn = None;
        events.all().into_iter().find_map(|body| match body {
            EventBody::Session { event, .. } if event.session == root.id => match event.kind {
                EventKind::TurnStarted {
                    turn,
                    provenance: Provenance::DelegateNotice { child: reported },
                    ..
                } if reported == child => {
                    notice_turn = Some(turn);
                    None
                }
                EventKind::TurnEnded { turn, .. } if notice_turn == Some(turn) => Some(()),
                _ => None,
            },
            _ => None,
        })
    })
    .await;
    rig.wait_idle(root.id).await;

    let out = rig
        .call(
            root.id,
            "fleet_delegate_message",
            &json!({"delegate": child, "message": "second task"}),
        )
        .await;
    assert_eq!(out["ok"], true, "{out}");
    assert_eq!(out["generation"], 2, "{out}");
    assert_eq!(out["delivery"], "starting");
    wait_for("generation 2 notified", || async {
        let d = rig.delegation(root.id, child).await;
        (d.generation == 2 && d.status == DelegationStatus::Completed && d.notified).then_some(())
    })
    .await;
    let d = rig.delegation(root.id, child).await;
    assert_eq!(d.results.len(), 2);
    assert_eq!(d.results[0].excerpt, "echo: first task");
    assert_eq!(d.results[1].excerpt, "echo: second task");
    assert_eq!(d.results[1].generation, 2);
    // Two notices, one per generation; the follow-up was attributed to the parent.
    events.wait_notices(root.id, 2).await;
    events.wait_turn_starts(child, 2).await;
    assert_eq!(events.notice_turns(root.id), [child, child]);
    assert_eq!(
        events.turn_starts(child)[1],
        Provenance::Agent { from: root.id }
    );
    // Both generations' inputs are the requester's.
    {
        use crate::send_records::{parts, wait_sent};
        use fleet_core::handoff::InputOrigin::Requester;
        let sent = wait_sent(&rig.kernel.deps.store, child, |s| s.len() >= 2).await;
        assert_eq!(
            parts(&sent),
            [
                (Requester, Some("first task")),
                (Requester, Some("second task"))
            ]
        );
    }

    // Each generation's result is readable; the latest by default.
    let first = rig
        .call(
            root.id,
            "fleet_delegate_output",
            &json!({"delegate": child, "generation": 1}),
        )
        .await;
    assert_eq!(first["answer"]["text"], "echo: first task");
    assert_eq!(first["result_generation"], 1);
    let latest = rig
        .call(
            root.id,
            "fleet_delegate_output",
            &json!({"delegate": child}),
        )
        .await;
    assert_eq!(latest["answer"]["text"], "echo: second task");
    let missing = rig
        .call(
            root.id,
            "fleet_delegate_output",
            &json!({"delegate": child, "generation": 9}),
        )
        .await;
    assert_eq!(missing["error"]["code"], "not_found");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_up_to_a_working_delegate_waits_for_its_run_and_a_stopped_one_is_refused() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "long", "agent": SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    wait_for("running", || async {
        rig.is_running(child).await.then_some(())
    })
    .await;

    // The fake cannot be steered: a steer is queued like a follow-up.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "and then this", "operation": "steer"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "queued_behind_current_run");
    // if_busy reject refuses to queue behind a run.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "x", "if_busy": "reject"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "conflict");

    // Run 1 settles, run 2 starts from the queued message by itself.
    wait_for("generation 2 done", || async {
        let d = rig.delegation(root.id, child).await;
        (d.generation == 2 && d.status == DelegationStatus::Completed && d.results.len() == 2)
            .then_some(())
    })
    .await;
    let d = rig.delegation(root.id, child).await;
    assert_eq!(d.results[1].excerpt, "echo: and then this");

    // Stop it for good: no more messages.
    rig.host_call(root.id, "fleet_delegate_stop", json!({"delegate": child}))
        .await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "hello?"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "conflict");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_ancestors_can_read_message_or_stop_a_delegate() {
    let rig = rig(limits()).await;
    let a = rig.root(FAST).await;
    let b = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(a.id, "fleet_delegate", json!({"prompt": "mine"}))
        .await;
    let child = id_of(&out, "delegate");
    for (tool, args) in [
        ("fleet_delegate_output", json!({"delegate": child})),
        (
            "fleet_delegate_message",
            json!({"delegate": child, "message": "x"}),
        ),
        ("fleet_delegate_stop", json!({"delegate": child})),
        ("fleet_delegates", json!({"under": child})),
    ] {
        let (out, failed) = rig.host_call(b.id, tool, args).await;
        assert!(failed, "{tool}");
        assert_eq!(out["error"]["code"], "parent_unavailable", "{tool}: {out}");
    }
    // And the owner can.
    let (out, failed) = rig
        .host_call(a.id, "fleet_delegate_output", json!({"delegate": child}))
        .await;
    assert!(!failed, "{out}");
}

// ---- reading ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_answers_are_paged_within_the_tool_result_limit() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let prompt = "word ünï ".repeat(5_000); // ~55 KB
    let (out, _) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": prompt}))
        .await;
    let child = id_of(&out, "delegate");
    wait_for("done", || async {
        (rig.delegation(root.id, child).await.status == DelegationStatus::Completed).then_some(())
    })
    .await;

    // Progress before/after: a finished run reports the excerpt, not the text.
    let d = rig.delegation(root.id, child).await;
    assert!(d.results[0].excerpt.len() <= 512);

    let expected = format!("echo: {}", prompt.trim());
    let mut text = String::new();
    let mut offset = 0u64;
    let mut calls = 0;
    loop {
        let (page, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate_output",
                json!({"delegate": child, "offset": offset, "limit": 20_000}),
            )
            .await;
        assert!(!failed, "{page}");
        calls += 1;
        assert!(page.to_string().len() <= 64 * 1024);
        assert_eq!(page["answer"]["total_bytes"], expected.len());
        text.push_str(page["answer"]["text"].as_str().unwrap());
        if page["answer"]["truncated"] == true {
            offset = page["answer"]["next_offset"].as_u64().unwrap();
        } else {
            break;
        }
    }
    assert_eq!(text, expected);
    assert!(calls >= 3, "{calls}");
    // The default page is at most 64 KiB in total, envelope included.
    let (whole, _) = rig
        .host_call(root.id, "fleet_delegate_output", json!({"delegate": child}))
        .await;
    assert!(whole.to_string().len() <= 64 * 1024);
    assert_eq!(whole["answer"]["truncated"], false);
    // Bad offsets are refused, not clamped.
    let (bad, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_output",
            json!({"delegate": child, "offset": 10_000_000}),
        )
        .await;
    assert!(failed);
    assert_eq!(bad["error"]["code"], "invalid_request");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn output_of_a_running_delegate_reports_progress_not_a_result() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "working", "agent": VERY_SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    wait_for("running", || async {
        rig.is_running(child).await.then_some(())
    })
    .await;
    let (out, failed) = rig
        .host_call(root.id, "fleet_delegate_output", json!({"delegate": child}))
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["status"], "running");
    assert_eq!(out["result_available"], false);
    assert!(out.get("answer").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegates_and_sessions_listings_are_scoped_and_paged() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let peer = rig.root(FAST).await;
    for i in 0..5 {
        rig.host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": format!("n{i}"), "description": format!("job {i}")}),
        )
        .await;
    }
    // Paged by cursor, in creation order.
    let mut seen = Vec::new();
    let mut cursor = None;
    loop {
        let args = match &cursor {
            Some(c) => json!({"limit": 2, "cursor": c}),
            None => json!({"limit": 2}),
        };
        let (page, failed) = rig.host_call(root.id, "fleet_delegates", args).await;
        assert!(!failed, "{page}");
        let rows = page["delegates"].as_array().unwrap();
        assert!(rows.len() <= 2);
        seen.extend(rows.iter().map(|r| r["title"].as_str().unwrap().to_owned()));
        match page["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_owned()),
            None => break,
        }
    }
    assert_eq!(seen, ["job 0", "job 1", "job 2", "job 3", "job 4"]);

    let lead = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                worktree: None,
                cwd: Some(peer.cwd),
                ..create(FAST, rig.worktree)
            },
        )
        .await
        .unwrap();
    assert_eq!(lead.checkout, Some(rig.worktree));
    let (spawn, failed) = rig
        .host_call(lead.id, "fleet_delegate", json!({"prompt": "hello"}))
        .await;
    assert!(!failed, "{spawn}");
    let child = id_of(&spawn, "delegate");
    rig.reported(lead.id, child).await;
    for args in [json!({}), json!({"scope": "project"})] {
        let (out, failed) = rig.host_call(lead.id, "fleet_sessions", args).await;
        assert!(failed, "{out}");
        assert_eq!(out["error"]["code"], "invalid_request");
        let message = out["error"]["message"].as_str().unwrap();
        for hint in ["cwd", "worktree", "`tree`", "children", "fleet_delegates"] {
            assert!(message.contains(hint), "{message}");
        }
    }
    for (scope, count) in [("tree", 2), ("children", 1)] {
        let (out, failed) = rig
            .host_call(lead.id, "fleet_sessions", json!({"scope": scope}))
            .await;
        assert!(!failed, "{out}");
        let rows = out["sessions"].as_array().unwrap();
        assert_eq!(rows.len(), count);
        assert!(rows.iter().any(|row| row["session"] == json!(child)));
    }

    let (all, failed) = rig
        .host_call(root.id, "fleet_sessions", json!({"limit": 50}))
        .await;
    assert!(!failed, "{all}");
    let rows = all["sessions"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    let listed = |id| rows.iter().any(|row| row["session"] == json!(id));
    assert!(listed(peer.id));
    assert!(!listed(lead.id));
    assert!(!listed(child));
    let me: Vec<&Value> = rows.iter().filter(|row| row["you"] == true).collect();
    assert_eq!(me.len(), 1);
    assert_eq!(me[0]["session"], json!(root.id));
    let (tree, _) = rig
        .host_call(
            root.id,
            "fleet_sessions",
            json!({"scope": "tree", "limit": 50}),
        )
        .await;
    assert_eq!(tree["sessions"].as_array().unwrap().len(), 6);
    let (kids, _) = rig
        .host_call(
            root.id,
            "fleet_sessions",
            json!({"scope": "children", "limit": 3}),
        )
        .await;
    assert_eq!(kids["sessions"].as_array().unwrap().len(), 3);
    assert!(kids["next_cursor"].is_string());
    let (found, _) = rig
        .host_call(
            root.id,
            "fleet_sessions",
            json!({"title_contains": "JOB 3"}),
        )
        .await;
    assert_eq!(found["sessions"].as_array().unwrap().len(), 1);
}

// ---- fleet_send_message ------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_message_delivers_a_turn_from_the_sender_and_refuses_self_and_other_projects() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let a = rig.root(FAST).await;
    let b = rig.root(FAST).await;

    let out = rig
        .call(
            a.id,
            "fleet_send_message",
            &json!({"to": b.id, "message": "hello from A"}),
        )
        .await;
    assert_eq!(out["ok"], true, "{out}");
    assert_eq!(out["accepted"], true);
    assert_eq!(out["delivery"], "started_turn");
    wait_for("b's turn", || async {
        (!events.turn_starts(b.id).is_empty()).then_some(())
    })
    .await;
    assert_eq!(events.turn_starts(b.id), [Provenance::Agent { from: a.id }]);
    let text = wait_for("B's user message persisted", || async {
        rig.user_texts(b.id).await.pop()
    })
    .await;
    assert!(text.contains("hello from A"), "{text}");
    assert!(text.contains(&a.id.to_string()), "names the sender: {text}");
    // Recorded as mail: its words never become the person's.
    {
        use crate::send_records::{parts, wait_sent};
        use fleet_core::handoff::InputOrigin::Mail;
        let sent = wait_sent(&rig.kernel.deps.store, b.id, |s| !s.is_empty()).await;
        assert_eq!(parts(&sent), [(Mail, None)]);
        // Sent from A, on the record, live and on the page.
        let from_a = Some(fleet_core::source::SentSource::of(
            fleet_core::source::MessageSource::Agent { from: Some(a.id) },
        ));
        assert_eq!(sent[0].source, from_a, "send record");
        let [live, paged] = events.sources(&rig, b.id, sent[0].echo).await;
        assert_eq!((live, paged), (from_a.clone(), from_a));
    }

    // Self-send is refused.
    let out = rig
        .call(
            a.id,
            "fleet_send_message",
            &json!({"to": a.id, "message": "me"}),
        )
        .await;
    assert_eq!(out["error"]["code"], "invalid_request");
    assert!(
        out["error"]["message"]
            .as_str()
            .unwrap()
            .contains("yourself")
    );

    // Another project is refused, and so is a session without a project.
    let other_source = rig.source.parent().unwrap().join("other");
    init_repo(&other_source);
    let other = rig
        .kernel
        .projects
        .add(
            &RequestCtx::internal(),
            None,
            ProjectSource::Local { path: other_source },
            None,
        )
        .await
        .unwrap();
    let wt = rig
        .kernel
        .worktrees
        .create(&RequestCtx::internal(), other.id, None, None, None)
        .await
        .unwrap();
    let stranger = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create(FAST, wt.worktree.id))
        .await
        .unwrap();
    let (out, failed) = rig
        .host_call(
            a.id,
            "fleet_send_message",
            json!({"to": stranger.id, "message": "psst"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "policy_blocked");
    assert!(events.turn_starts(stranger.id).is_empty());
    let (out, _) = rig
        .host_call(
            stranger.id,
            "fleet_send_message",
            json!({"to": a.id, "message": "psst"}),
        )
        .await;
    assert_eq!(out["error"]["code"], "policy_blocked");

    // Unknown and stopped recipients.
    let (out, _) = rig
        .host_call(
            a.id,
            "fleet_send_message",
            json!({"to": SessionId::new(), "message": "x"}),
        )
        .await;
    assert_eq!(out["error"]["code"], "not_found");
    rig.kernel.sessions.stop(b.id).await.unwrap();
    let (out, _) = rig
        .host_call(
            a.id,
            "fleet_send_message",
            json!({"to": b.id, "message": "x"}),
        )
        .await;
    assert_eq!(out["error"]["code"], "conflict");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_to_a_busy_session_waits_for_its_turn_to_end() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let a = rig.root(FAST).await;
    let b = rig.root(SLOW).await;
    rig.send(b.id, "busy for a while").await;
    wait_for("b running", || async {
        rig.is_running(b.id).await.then_some(())
    })
    .await;
    let (out, failed) = rig
        .host_call(
            a.id,
            "fleet_send_message",
            json!({"to": b.id, "message": "when you can"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["delivery"], "queued");
    wait_for("delivered after the turn", || async {
        (events.turn_starts(b.id).len() == 2).then_some(())
    })
    .await;
    assert_eq!(
        events.turn_starts(b.id)[1],
        Provenance::Agent { from: a.id }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_that_cannot_start_fails_cleanly_and_frees_its_slot() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;

    // The tool call that was waiting for the launch gets the error itself.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "x", "agent": "fail-open"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "launch_failed");
    let clean = |what: &str, text: &str| {
        let shown = text.contains("refusing to start") && text.contains(".[redacted]");
        assert!(shown && !text.contains("abababab"), "{what}");
    };
    clean("reply", out["error"]["message"].as_str().unwrap());
    let d = wait_for("failed record", || async {
        let d = rig.delegations(root.id).await.pop()?;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(d.status, DelegationStatus::Failed);
    assert!(d.reason.as_deref().unwrap().starts_with("launch_failed"));
    clean("delegation", d.reason.as_deref().unwrap());
    rig.reported(root.id, d.child).await;
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!((stats.running, stats.queued, stats.active), (0, 0, 0));
    let row = rig.kernel.sessions.get(d.child).await;
    let SessionState::Failed { reason } = row.expect("the failed session row is kept").state else {
        panic!("expected a failed session");
    };
    clean("stored row", &reason);

    // The slot is free again: a good delegate runs.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "fine", "agent": SLOW}),
        )
        .await;
    assert!(!failed, "{out}");
    // A queued one that fails when its turn comes is reported like any other end.
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "bad", "agent": "fail-open", "description": "bad one"}),
        )
        .await;
    assert_eq!(out["status"], "queued");
    let bad = id_of(&out, "delegate");
    let d = rig.reported(root.id, bad).await;
    assert_eq!(d.status, DelegationStatus::Failed);
    // `notified` is set when the notice is handed to the parent; the turn it
    // starts reaches the event stream after that, later still on a loaded host.
    let text = wait_for("the failure's notice turn", || async {
        if events.notice_turns(root.id).is_empty() {
            return None;
        }
        let text = rig.user_texts(root.id).await.join("\n");
        text.contains("bad one").then_some(text)
    })
    .await;
    assert!(text.contains("finished: failed (launch_failed"), "{text}");
    clean("notice", &text);
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!(stats.queued, 0);
}

// ---- configuration & recovery --------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegation_can_be_turned_off() {
    let rig = rig_with(DaemonConfig {
        limits: limits().into(),
        delegation: false,
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    })
    .await;
    let root = rig.root(FAST).await;
    rig.run(
        root.id,
        &directive("fleet_delegate", &json!({"prompt": "x"})),
    )
    .await;
    let calls = rig.tool_calls(root.id).await;
    assert!(calls[0].3);
    assert!(calls[0].2.as_str().unwrap().contains("not available"));
    assert!(rig.kernel.broker.injected_tools(root.id).is_none());
    assert!(rig.delegations(root.id).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_left_running_by_a_previous_daemon_is_settled_and_its_notice_is_held() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "slow", "agent": VERY_SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "also slow", "agent": VERY_SLOW}),
        )
        .await;
    let second = id_of(&out, "delegate");
    wait_for("child running", || async {
        rig.is_running(child).await.then_some(())
    })
    .await;

    // Graceful shutdown mid-run: sessions park, the delegations stay `running`.
    rig.kernel.shutdown().await;
    drop(rig.kernel);

    let kernel = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        DaemonConfig {
            limits: limits().into(),
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        drivers(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let list = |parent| {
        let kernel = Arc::clone(&kernel);
        async move {
            kernel
                .broker
                .list(parent, PageRequest::default())
                .await
                .unwrap()
                .items
        }
    };
    let ds = list(root.id).await;
    assert_eq!(ds.len(), 2);
    for d in &ds {
        assert!([child, second].contains(&d.child));
        assert_eq!(d.status, DelegationStatus::Stopped);
        assert_eq!(d.reason.as_deref(), Some("daemon_restarted"));
        assert!(!d.notified, "held for the parked parent");
        assert_eq!(d.results.len(), 1);
    }
    assert_eq!(
        kernel.sessions.get(root.id).await.unwrap().state,
        SessionState::Parked
    );
    // The delegates were cut off mid-run but kept resumable: parked, not
    // stopped, so the parent can continue them.
    for delegate in [child, second] {
        assert_eq!(
            kernel.sessions.get(delegate).await.unwrap().state,
            SessionState::Parked,
            "{delegate} is resumable"
        );
    }
    // The first message to the parent carries both held notices.
    // (The worktree index loads in the background after boot, so the first
    // attempts may be refused; a refused send hands the held notices back.)
    let turn = wait_for("resumed", || async {
        kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                root.id,
                TurnInput::text("welcome back"),
            )
            .await
            .ok()
    })
    .await;
    wait_for("turn ended", || async {
        let id = root.id;
        let record = kernel
            .deps
            .store
            .read(move |c| fleet_store::turns::get(c, id, turn))
            .await
            .unwrap();
        record.and_then(|r| r.ended_at).map(|_| ())
    })
    .await;
    let transcript = kernel
        .sessions
        .transcript(
            root.id,
            PageRequest {
                limit: 100,
                after: None,
            },
        )
        .await
        .unwrap();
    let user: Vec<String> = transcript
        .items
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::Message {
                role: Role::User,
                content,
            } => Some(
                content
                    .iter()
                    .filter_map(|b| match b {
                        fleet_core::event::ContentBlock::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<String>(),
            ),
            _ => None,
        })
        .collect();
    let last = user.last().unwrap();
    assert!(
        last.starts_with("[delegate update]\nThe daemon restarted; 2 delegates did not finish:"),
        "{last}"
    );
    assert!(!last.contains("finished: stopped"), "{last}");
    assert!(last.contains("fleet_delegate_message"), "{last}");
    assert!(last.ends_with("welcome back"), "{last}");
    wait_for("both marked delivered", || async {
        list(root.id).await.iter().all(|d| d.notified).then_some(())
    })
    .await;
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_parent_is_told_what_its_delegates_did_while_it_was_stopped() {
    // The notice is held for the parent's next turn before resume answers:
    // a message sent at once, with no pause for anything to load, carries it.
    a_missed_report_leads_the_next_turn(limits(), Duration::ZERO).await;
}

#[tokio::test]
async fn guarded_reopen_unpins_a_tab_when_its_last_delegate_finishes_during_open() {
    let rig = rig(Limits {
        idle_park_after: Duration::from_secs(1),
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": held_prompt("last job"), "agent": FAST}),
        )
        .await;
    assert!(!failed, "{out}");
    let child = id_of(&out, "delegate");
    rig.held_question(child).await;
    rig.kernel.sessions.stop(root.id).await.unwrap();

    let (opening, release) = rig.kernel.sessions.reopen_prepared_pause().arm(root.id);
    let reopening = {
        let kernel = Arc::clone(&rig.kernel);
        tokio::spawn(async move {
            kernel
                .handle(
                    &RequestCtx::internal(),
                    fleet_protocol::request::RequestBody::ResumeSession {
                        id: root.id,
                        scope: StopScope::Session,
                    },
                )
                .await
        })
    };
    tokio::time::timeout(WAIT, opening).await.unwrap().unwrap();
    assert_eq!(rig.state(root.id).await, SessionState::Starting);
    rig.release_turn(child).await;
    wait_for(
        "last delegate settles while the tab is reopening",
        || async {
            let report = rig.delegation(root.id, child).await;
            (report.status == DelegationStatus::Completed).then_some(())
        },
    )
    .await;
    release.send(()).unwrap();
    reopening.await.unwrap().unwrap();

    wait_for_within(
        "reopened tab can idle-park",
        Duration::from_secs(10),
        || async { (rig.state(root.id).await == SessionState::Parked).then_some(()) },
    )
    .await;
    assert!(!rig.delegation(root.id, child).await.notified);
    rig.kernel.shutdown().await;
}

/// The delegate settled while its parent was stopped, which arms the usual
/// batching timer; the reopen loads the same report from the store. Here the
/// batch is due only after the reopen and the person writes once it is past
/// due, so the timer fires with the parent idle (or, on a slow machine, while
/// the reopen reads it as still stopped): the report must still wait for the
/// person's turn, once, and never be a turn of its own or be dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missed_report_waits_for_the_person_however_late_its_batch_comes_due() {
    let batch = Duration::from_millis(400);
    a_missed_report_leads_the_next_turn(
        Limits {
            notice_quiet: batch,
            notice_cap: batch,
            ..limits()
        },
        batch * 3,
    )
    .await;
}

/// Stops a parent while its delegate finishes, reopens it, waits `pause`
/// after the delegate settled, and checks that the person's next message is
/// the parent's only turn and starts with the report.
async fn a_missed_report_leads_the_next_turn(limits: Limits, pause: Duration) {
    let rig = rig(limits).await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "slow", "agent": SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    wait_for("child running", || async {
        rig.is_running(child).await.then_some(())
    })
    .await;

    // The parent is stopped (an older build's shutdown did this to the
    // owner's roots); the delegate finishes meanwhile and cannot tell it.
    rig.kernel.sessions.stop(root.id).await.unwrap();
    wait_for("delegation settled", || async {
        let d = rig.delegation(root.id, child).await;
        d.status.is_terminal().then_some(())
    })
    .await;
    let settled = Instant::now();
    assert!(!rig.delegation(root.id, child).await.notified);

    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), root.id, StopScope::Session)
        .await
        .unwrap();
    tokio::time::sleep_until((settled + pause).into()).await;
    let turn = rig.send(root.id, "what happened?").await;
    wait_for("turn ended", || async {
        let id = root.id;
        let record = rig
            .kernel
            .deps
            .store
            .read(move |c| fleet_store::turns::get(c, id, turn))
            .await
            .unwrap();
        record.and_then(|r| r.ended_at).map(|_| ())
    })
    .await;
    let texts = rig.user_texts(root.id).await;
    let [only] = texts.as_slice() else {
        panic!("one turn, the person's, carrying the report: {texts:?}");
    };
    let line = format!("({child}) finished: completed");
    assert!(only.starts_with("[delegate update]\n"), "{only}");
    assert_eq!(only.matches(&line).count(), 1, "listed once: {only}");
    assert!(only.ends_with("what happened?"), "{only}");
    wait_for("marked delivered", || async {
        rig.delegation(root.id, child).await.notified.then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_protocol_lists_delegations_and_publishes_changes() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let events = Events::start(&rig.kernel);
    let (out, _) = rig
        .host_call(root.id, "fleet_delegate", json!({"prompt": "x"}))
        .await;
    let child = id_of(&out, "delegate");
    rig.reported(root.id, child).await;
    // Through the request dispatcher, as a client would.
    let resp = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::request::RequestBody::ListDelegations {
                parent: root.id,
                page: PageRequest::default(),
            },
        )
        .await
        .unwrap();
    let fleet_protocol::response::ResponseBody::Delegations(page) = resp else {
        panic!("unexpected {resp:?}")
    };
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].delegation.child, child);
    // A subscription scoped to the project sees the parent's delegation events.
    let filter = SubscriptionFilter {
        projects: vec![rig.project],
        ..SubscriptionFilter::default()
    };
    let upsert = EventBody::DelegationUpserted(page.items[0].delegation.clone());
    assert!(filter.matches(&upsert));
    let elsewhere = SubscriptionFilter {
        projects: vec![ProjectId::new()],
        ..SubscriptionFilter::default()
    };
    assert!(!elsewhere.matches(&upsert));
    wait_for("delegation upsert collected", || async {
        (!events.delegation_upserts(child).is_empty()).then_some(())
    })
    .await;
    assert!(!events.delegation_upserts(child).is_empty());
}

// ---- Gate 3 regressions: follow-ups that must not be lost ---------------------------

impl Rig {
    /// Waits until nothing of the tree under `root` is active or queued.
    async fn tree_quiet(&self, root: SessionId) {
        wait_for_within("tree quiet", TREE_QUIET_WAIT, || async {
            let s = self.kernel.broker.tree_stats(root);
            (s.active == 0 && s.queued == 0 && s.running == 0).then_some(())
        })
        .await;
    }

    async fn held_question(&self, session: SessionId) -> fleet_core::event::ApprovalRequest {
        wait_for("turn held at its question", || async {
            self.kernel
                .sessions
                .detail(session)
                .await
                .ok()?
                .pending_approvals
                .into_iter()
                .next()
        })
        .await
    }

    async fn release_turn(&self, session: SessionId) {
        let request = self.held_question(session).await;
        self.kernel
            .sessions
            .respond(
                session,
                request.id,
                fleet_core::event::Decision::Answers {
                    answers: vec![fleet_core::question::Answer {
                        question: "gate".into(),
                        reply: fleet_core::question::Reply::text("continue"),
                    }],
                },
            )
            .await
            .unwrap();
    }

    /// All user messages of `session`, joined.
    async fn user_text(&self, session: SessionId) -> String {
        self.user_texts(session).await.join("\n=====\n")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_follow_ups_to_a_delegate_waiting_for_its_own_delegates_are_both_delivered_in_order() {
    // Gate 3 finding 1: the second follow-up used to be queued as a second job,
    // found its delegate already running when its turn came, and was dropped.
    let rig = rig(Limits {
        max_tree_concurrency: 3,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    // D delegates a held grandchild, so D's turn ends but D stays logically
    // running (idle, waiting for it).
    let d_prompt = directive(
        "fleet_delegate",
        &json!({"prompt": held_prompt("grandchild"), "agent": FAST}),
    );
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": d_prompt, "agent": FAST}),
        )
        .await;
    let d = id_of(&out, "delegate");
    wait_for("D waiting for its delegate", || async {
        let rec = rig.delegation(root.id, d).await;
        (rec.phase == DelegationPhase::Idle && rec.status == DelegationStatus::Running)
            .then_some(())
    })
    .await;
    // Fill the tree (the grandchild, x and y make three).
    let grand = rig.delegations(d).await[0].child;
    let mut fillers = Vec::new();
    for name in ["x", "y"] {
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": held_prompt(name), "agent": FAST}),
            )
            .await;
        assert!(!failed, "{out}");
        fillers.push(id_of(&out, "delegate"));
        assert_eq!(out["phase"], "running", "{name} starts at once: {out}");
    }
    assert_eq!(rig.kernel.broker.tree_stats(root.id).running, 3);

    let (m1, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": d, "message": "MSG-ONE"}),
        )
        .await;
    assert!(!failed, "{m1}");
    assert_eq!(m1["delivery"], "queued_for_slot");
    assert_eq!(m1["queue_position"], 1);
    let (m2, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": d, "message": "MSG-TWO"}),
        )
        .await;
    assert!(!failed, "{m2}");
    assert_eq!(
        m2["delivery"], "merged_into_queued_task",
        "joins the follow-up in line instead of queueing a second one: {m2}"
    );
    assert_eq!(m2["queue_position"], 1);
    assert_eq!(rig.kernel.broker.tree_stats(root.id).queued, 1);

    for filler in fillers {
        rig.release_turn(filler).await;
    }
    rig.release_turn(grand).await;
    rig.tree_quiet(root.id).await;
    let text = rig.user_text(d).await;
    let one = text.find("MSG-ONE").expect("the first follow-up arrived");
    let two = text.find("MSG-TWO").expect("the second follow-up arrived");
    assert!(one < two, "in order: {text}");
    assert_eq!(
        rig.delegation(root.id, d).await.status,
        DelegationStatus::Completed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_up_while_the_notice_turn_waits_for_a_slot_is_delivered_with_the_notice() {
    // Gate 3 finding 1, the other order: a notice turn (`Wake`) is in line
    // when the follow-up arrives.
    let rig = rig(Limits {
        max_tree_concurrency: 3,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let d_prompt = directive(
        "fleet_delegate",
        &json!({"prompt": held_prompt("grandchild"), "description": "gc", "agent": FAST}),
    );
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": d_prompt, "agent": FAST}),
        )
        .await;
    let d = id_of(&out, "delegate");
    wait_for("D waiting for its delegate", || async {
        let rec = rig.delegation(root.id, d).await;
        (rec.phase == DelegationPhase::Idle && rec.status == DelegationStatus::Running)
            .then_some(())
    })
    .await;
    let grand = rig.delegations(d).await[0].child;
    // x and y are held; z waits in line and takes the grandchild's slot the
    // moment it frees, so D's notice turn has to queue.
    let mut fillers = Vec::new();
    for name in ["x", "y", "z"] {
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": held_prompt(name), "agent": FAST}),
            )
            .await;
        assert!(!failed, "{out}");
        fillers.push(id_of(&out, "delegate"));
    }
    // Only now can the grandchild finish; z takes its slot and stays held.
    rig.release_turn(grand).await;
    rig.held_question(fillers[2]).await;
    wait_for("the notice turn is queued behind z", || async {
        let s = rig.kernel.broker.tree_stats(root.id);
        let g = rig.delegation(d, grand).await;
        (g.status.is_terminal() && !g.notified && s.running == 3 && s.queued == 1).then_some(())
    })
    .await;

    let (m, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": d, "message": "FOLLOW-UP"}),
        )
        .await;
    assert!(!failed, "{m}");
    assert_eq!(m["delivery"], "merged_into_queued_task", "{m}");
    assert_eq!(rig.kernel.broker.tree_stats(root.id).queued, 1, "one job");

    for filler in fillers {
        rig.release_turn(filler).await;
    }
    rig.tree_quiet(root.id).await;
    let text = rig.user_text(d).await;
    assert!(text.contains("FOLLOW-UP"), "delivered: {text}");
    assert!(
        text.contains("finished: completed"),
        "and it still carries the notice it replaced: {text}"
    );
    let g = rig.delegation(d, grand).await;
    assert!(g.notified, "the notice reached D");
    assert_eq!(
        rig.delegation(root.id, d).await.status,
        DelegationStatus::Completed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_up_that_meets_a_busy_delegate_continues_after_its_turn_instead_of_failing() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        request::{RequestMeta, SendOptions, SendTurnIfBusy},
    };

    // Gate 3 finding 17: `run_resume` settled the delegate Failed on a
    // conflict.
    let rig = rig(Limits {
        max_tree_concurrency: 3,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let d_prompt = directive(
        "fleet_delegate",
        &json!({"prompt": held_prompt("grandchild"), "agent": FAST}),
    );
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": d_prompt, "agent": FAST}),
        )
        .await;
    let d = id_of(&out, "delegate");
    wait_for("D waiting for its delegate", || async {
        let rec = rig.delegation(root.id, d).await;
        (rec.phase == DelegationPhase::Idle && rec.status == DelegationStatus::Running)
            .then_some(())
    })
    .await;
    rig.wait_idle(d).await;
    let grand = rig.delegations(d).await[0].child;
    let mut fillers = Vec::new();
    for name in ["x", "y"] {
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": held_prompt(name), "agent": FAST}),
            )
            .await;
        assert!(!failed, "{out}");
        fillers.push(id_of(&out, "delegate"));
    }
    let events = Events::start(&rig.kernel);
    let mut ctx = RequestCtx::internal();
    ctx.meta = RequestMeta::idempotent("person-before-follow-up");
    ctx.queued_turn_replies = true;
    let staged = rig
        .kernel
        .attachments
        .stage(d, "waiting.txt".into(), vec![b'x'])
        .await
        .unwrap()
        .path;
    let queued = rig
        .kernel
        .handle(
            &ctx,
            RequestBody::SendTurn {
                session: d,
                input: TurnInput::text(held_prompt("a human talks to D")).with_attachments(vec![
                    fleet_core::attachment::AttachmentRequest::new(&staged),
                ]),
                options: SendOptions::default(),
                if_busy: SendTurnIfBusy::Queue,
                source_label: None,
            },
        )
        .await
        .expect("queue a person turn while the tree is full");
    let ResponseBody::TurnQueued {
        turn: person,
        queue_position: 1,
    } = queued
    else {
        panic!("the person is first in the queue: {queued:?}");
    };
    let discard = RequestBody::DiscardStagedUploads { session: d };
    let error = rig.kernel.handle(&ctx, discard).await.unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Conflict);
    assert!(staged.is_file());
    let (m, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": d, "message": "AFTER-THE-OTHER-TURN"}),
        )
        .await;
    assert!(!failed, "{m}");
    assert_eq!(m["delivery"], "queued_for_slot");
    rig.release_turn(fillers[0]).await;
    rig.held_question(d).await;
    rig.release_turn(fillers[1]).await;
    wait_for("follow-up held after meeting the busy session", || async {
        let stats = rig.kernel.broker.tree_stats(root.id);
        (stats.running == 2 && stats.queued == 0).then_some(())
    })
    .await;
    assert_eq!(
        rig.state(d).await,
        SessionState::AwaitingApproval { turn: person }
    );
    assert!(!rig.user_text(d).await.contains("AFTER-THE-OTHER-TURN"));
    rig.release_turn(d).await;

    events.wait_turn_starts(d, 2).await;
    let turn_order: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|body| match body {
            EventBody::Session { event, .. } if event.session == d => match event.kind {
                EventKind::TurnStarted { turn, .. } => Some((turn, true)),
                EventKind::TurnEnded { turn, .. } if turn == person => Some((turn, false)),
                _ => None,
            },
            _ => None,
        })
        .collect();
    let [(first, true), (ended, false), (follow_up, true)] = turn_order.as_slice() else {
        panic!("only the person and then the follow-up start: {turn_order:?}");
    };
    assert_eq!((*first, *ended), (person, person));
    assert_ne!(*follow_up, person);
    wait_for("the follow-up completed", || async {
        let turn = *follow_up;
        let record = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::get(conn, d, turn))
            .await
            .unwrap()?;
        (record.outcome == Some(TurnOutcome::Completed)).then_some(())
    })
    .await;
    let rec = rig.delegation(root.id, d).await;
    assert_ne!(rec.status, DelegationStatus::Failed, "{:?}", rec.reason);
    // The delegate's own run goes on to complete once its grandchild reports.
    rig.release_turn(grand).await;
    rig.reported(root.id, d).await;
    assert_eq!(
        rig.user_text(d)
            .await
            .matches("AFTER-THE-OTHER-TURN")
            .count(),
        1
    );
    assert_eq!(
        rig.delegation(root.id, d).await.status,
        DelegationStatus::Completed
    );
}

// ---- Gate 3 regressions: tree stop vs. spawns in flight ------------------------------

/// A root and a long-running child that itself delegates once; with
/// `max_live_sessions = 2` the grandchild waits for daemon admission.
async fn grandchild_waiting_for_admission(rig: &Rig) -> (Session, SessionId, SessionId) {
    let root = rig.root(FAST).await;
    let nested = directive(
        "fleet_delegate",
        &json!({"prompt": "grandchild work", "agent": SLOW, "description": "grand"}),
    );
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": format!("{nested}\nthen wait"), "agent": VERY_SLOW, "description": "child"}),
        )
        .await;
    let child = id_of(&out, "delegate");
    let grand = wait_for("grandchild accepted", || async {
        rig.delegations(child).await.first().map(|d| d.child)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        rig.kernel.sessions.get(grand).await.is_err(),
        "the grandchild has no session yet: it waits for admission"
    );
    (root, child, grand)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_stop_cancels_a_spawn_that_is_waiting_for_daemon_admission() {
    // Gate 3 finding 2: the stop's walk could not see a session that did not
    // exist yet, and the grandchild started under the stopped tree.
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let (root, child, grand) = grandchild_waiting_for_admission(&rig).await;

    rig.kernel
        .sessions
        .stop_scoped(root.id, StopScope::Tree)
        .await
        .expect("tree stop");
    assert_eq!(rig.state(root.id).await, SessionState::Stopped);
    assert_eq!(rig.state(child).await, SessionState::Stopped);
    let d = wait_for("the grandchild's delegation settled", || async {
        let d = rig.delegation(child, grand).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(d.status, DelegationStatus::Stopped);
    assert_eq!(d.reason.as_deref(), Some("ancestor_stopped"));
    // Give a straggler every chance: it never gets a session.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(rig.kernel.sessions.get(grand).await.is_err());
    let stats = rig.kernel.broker.tree_stats(root.id);
    assert_eq!((stats.running, stats.queued, stats.active), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_whose_parent_was_stopped_while_it_waited_for_admission_is_not_started() {
    // The session manager's own check, for a stop the broker is not told
    // about (a plain stop of the parent, not a tree stop).
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let (root, child, grand) = grandchild_waiting_for_admission(&rig).await;

    rig.kernel
        .sessions
        .stop(child)
        .await
        .expect("stop the parent");
    // Its permit goes to the waiting grandchild, which finds its parent dead.
    let d = wait_for("the grandchild's delegation settled", || async {
        let d = rig.delegation(child, grand).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(d.status, DelegationStatus::Failed);
    assert!(
        d.reason
            .as_deref()
            .is_some_and(|r| r.contains("was stopped while the child waited")),
        "{:?}",
        d.reason
    );
    assert!(rig.kernel.sessions.get(grand).await.is_err());
    // The child's slot is handed back after its delegation settles: wait for
    // the count, which still fails if it never drops.
    wait_for("the tree's slots to be released", || async {
        let stats = rig.kernel.broker.tree_stats(root.id);
        ((stats.running, stats.queued) == (0, 0)).then_some(())
    })
    .await;
}

// ---- the daemon's queue for live sessions -------------------------------------------

/// Calls `fleet_delegate` as `parent` and returns the result (which must not
/// be an error) and the delegate's id.
async fn delegate(rig: &Rig, parent: SessionId, prompt: &str, agent: &str) -> (Value, SessionId) {
    let (out, failed) = rig
        .host_call(
            parent,
            "fleet_delegate",
            json!({"prompt": prompt, "agent": agent, "description": prompt}),
        )
        .await;
    assert!(!failed, "{out}");
    let id = id_of(&out, "delegate");
    (out, id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_consent() {
    use crate::plugins::{install_notes, notes_patch};
    use fleet_daemon::plugins::SelectionChange;

    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let digest = install_notes(&rig.kernel, &rig.source.join("notes")).await;
    let service = &rig.kernel.deps.plugins;
    let approve = |mode| {
        service.change_project_selection(
            rig.project,
            SelectionChange::Patch(notes_patch(&digest, mode)),
        )
    };
    approve("declared").await.unwrap();
    let root = rig.root(FAST).await;
    approve("tools_only").await.unwrap();
    let (_, busy) = delegate(&rig, root.id, &held_prompt("hold"), FAST).await;
    rig.held_question(busy).await;
    let (queued, child) = delegate(&rig, root.id, "wait", FAST).await;
    assert_eq!(queued["waiting_on"], "max_live_sessions");
    approve("panel_only").await.unwrap();
    rig.release_turn(busy).await;
    assert_eq!(
        rig.reported(root.id, child).await.status,
        DelegationStatus::Completed
    );
    for (session, mode) in [
        (child, "panel_only"),
        (busy, "tools_only"),
        (root.id, "declared"),
    ] {
        let info = rig.kernel.sessions.plugins(session).await.unwrap();
        let approval = &info.selection.extensions[0];
        assert_eq!(approval.mode.as_str(), mode);
        if session != root.id {
            assert_eq!(approval.stamp.session, Some(root.id));
            assert_eq!(approval.stamp.changed_by.as_deref(), Some("session"));
            assert_eq!(approval.stamp.origin.as_deref(), Some("inheritance"));
        }
    }
}

/// Whether `child`'s session exists (it got a live session at some point).
async fn has_session(rig: &Rig, child: SessionId) -> bool {
    rig.kernel.sessions.get(child).await.is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_blocked_by_the_live_session_limit_waits_queued_and_starts_when_one_frees() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    // The root is pinned while it has delegates; the first delegate takes
    // the other live session for ~1 s.
    let root = rig.root(FAST).await;
    let (out, busy) = delegate(&rig, root.id, "busy", "fake:chunks=10,interval_ms=100").await;
    assert_eq!(out["status"], "running", "{out}");

    // The second has its tree slot but no live session: it is queued, says
    // on what, and the call answers at once instead of failing later.
    let started = Instant::now();
    let (out, waiting) = delegate(&rig, root.id, "waits", FAST).await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "answered at once"
    );
    assert_eq!(out["status"], "queued", "{out}");
    assert_eq!(out["phase"], "queued");
    assert_eq!(out["waiting_on"], "max_live_sessions");
    assert_eq!(out["queue_position"], 1);
    assert_eq!(out["limit"], 2);
    assert!(out["note"].as_str().unwrap().contains("provisional"));
    let d = rig.delegation(root.id, waiting).await;
    assert_eq!(
        (d.status, d.phase, d.waiting_on),
        (
            DelegationStatus::Queued,
            DelegationPhase::Queued,
            Some(DelegationWait::LiveSessions)
        )
    );
    assert!(!has_session(&rig, waiting).await);
    // The listing shows where it waits.
    let (list, failed) = rig.host_call(root.id, "fleet_delegates", json!({})).await;
    assert!(!failed, "{list}");
    let row = list["delegates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["delegate"] == json!(waiting))
        .cloned()
        .unwrap();
    assert_eq!(row["status"], "queued", "{row}");
    assert_eq!(row["waiting_on"], "max_live_sessions");
    assert_eq!(row["queue_position"], 1);
    // And a client reads every waiting delegation at once (it has no
    // session row to show yet).
    let page = rig
        .kernel
        .broker
        .list_queued(&PageRequest::default())
        .unwrap();
    assert_eq!(
        page.items.iter().map(|d| d.child).collect::<Vec<_>>(),
        [waiting]
    );

    // The first finishes; its idle session is parked for the waiting one,
    // which then runs to completion. Nothing fails for capacity.
    assert_eq!(
        rig.reported(root.id, busy).await.status,
        DelegationStatus::Completed
    );
    let d = rig.reported(root.id, waiting).await;
    assert_eq!(d.status, DelegationStatus::Completed, "{d:?}");
    assert_eq!(d.waiting_on, None);
    // Clients saw it wait, then start.
    let seen: Vec<Option<DelegationWait>> = events
        .delegation_upserts(waiting)
        .iter()
        .map(|d| d.waiting_on)
        .collect();
    assert!(
        seen.contains(&Some(DelegationWait::LiveSessions)),
        "{seen:?}"
    );
    assert_eq!(seen.last(), Some(&None), "{seen:?}");
    rig.tree_quiet(root.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_admitted_rowless_messages_check_planned_mode_before_retuning() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, hog) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": held_prompt("hold both live-session slots"),
                "agent": FAST,
                "model": "fake-fast",
                "permission_mode": "full_access",
            }),
        )
        .await;
    rig.held_question(hog.id).await;

    let (full_out, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate",
            json!({
                "prompt": held_prompt("full-access delegate awaits admission"),
                "agent": FAST,
                "model": "fake-fast",
                "permission_mode": "full_access",
            }),
        )
        .await;
    assert!(!failed && full_out["status"] == "queued", "{full_out}");
    let full_access = id_of(&full_out, "delegate");
    let (ask_out, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate",
            json!({
                "prompt": held_prompt("ask delegate awaits admission"),
                "agent": FAST,
                "model": "fake-fast",
                "permission_mode": "ask",
            }),
        )
        .await;
    assert!(!failed && ask_out["status"] == "queued", "{ask_out}");
    let ask = id_of(&ask_out, "delegate");

    for child in [full_access, ask] {
        wait_for(
            "delegate has its tree slot and awaits a live session",
            || async {
                let d = rig.delegation(parent.id, child).await;
                (d.waiting_on == Some(DelegationWait::LiveSessions)).then_some(())
            },
        )
        .await;
        assert!(
            rig.kernel.sessions.get(child).await.is_err(),
            "{child} is rowless"
        );
    }

    let lowered = rig
        .kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    assert_eq!(lowered.permission_mode, PermissionMode::Ask);
    let stats = rig.kernel.broker.tree_stats(parent.id);

    let (blocked, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({
                "delegate": full_access,
                "message": "cannot retune the admitted full-access launch",
                "model": "fake-deep",
                "reasoning_effort": "high",
            }),
        )
        .await;
    assert!(failed, "{blocked}");
    assert_eq!(blocked["error"]["code"], "policy_blocked", "{blocked}");
    assert!(rig.kernel.sessions.get(full_access).await.is_err());
    assert_eq!(rig.kernel.broker.tree_stats(parent.id), stats);

    let (accepted, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({
                "delegate": ask,
                "message": "same-mode admitted update",
            }),
        )
        .await;
    assert!(!failed, "{accepted}");
    assert_eq!(
        accepted["delivery"], "queued_behind_current_run",
        "{accepted}"
    );
    assert!(rig.kernel.sessions.get(ask).await.is_err());
    assert_eq!(rig.kernel.broker.tree_stats(parent.id), stats);

    // Check the parent's authority after live admission.
    // The Full Access delegate fails before it opens a session.
    rig.kernel.sessions.stop(hog.id).await.unwrap();
    wait_for_within(
        "full-access launch is refused",
        Duration::from_secs(10),
        || async {
            rig.delegation(parent.id, full_access)
                .await
                .status
                .is_terminal()
                .then_some(())
        },
    )
    .await;
    let refused = rig.delegation(parent.id, full_access).await;
    assert_eq!(refused.status, DelegationStatus::Failed, "{refused:?}");
    assert_eq!(refused.generation, 1);
    assert!(refused.reason.unwrap().contains("more than you have now"));
    assert!(matches!(
        rig.session(full_access).await.state,
        SessionState::Failed { .. }
    ));
    assert!(
        rig.user_texts(full_access).await.is_empty(),
        "no initial turn reached the harness"
    );

    wait_for("Ask delegate row is created", || async {
        rig.kernel.sessions.get(ask).await.ok()
    })
    .await;
    rig.held_question(ask).await;
    let ask_row = rig.session(ask).await;
    assert_eq!(ask_row.permission_mode, PermissionMode::Ask);
    assert_eq!(ask_row.model.as_deref(), Some("fake-fast"));
    assert_eq!(ask_row.reasoning_effort, None);
    rig.release_turn(ask).await;
    wait_for("the accepted Ask message reached its delegate", || async {
        rig.user_text(ask)
            .await
            .contains("same-mode admitted update")
            .then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_higher_live_session_limit_admits_queued_delegates_at_once_and_a_lower_one_stops_nothing()
{
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    // Long enough that all three still run when the limit drops (~4 s).
    let slow = "fake:chunks=40,interval_ms=100";
    let (_, first) = delegate(&rig, root.id, "first", slow).await;
    let mut queued = Vec::new();
    for name in ["second", "third"] {
        let (out, id) = delegate(&rig, root.id, name, slow).await;
        assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");
        queued.push(id);
    }

    // Raised: both are admitted by the change itself, while the first still
    // runs (nothing was parked for them).
    rig.set_limits(&[("max_live_sessions", Some(4))]).await;
    for id in &queued {
        wait_for("each queued delegate running", || async {
            rig.is_running(*id).await.then_some(())
        })
        .await;
    }
    assert!(rig.is_running(first).await, "the first was not parked");

    // Lowered below what runs: nobody is stopped or parked, and new work
    // waits until fewer than the new limit are live.
    rig.set_limits(&[("max_live_sessions", Some(2))]).await;
    for id in std::iter::once(&first).chain(&queued) {
        assert!(rig.is_running(*id).await, "{id} kept running");
        assert_eq!(
            rig.delegation(root.id, *id).await.status,
            DelegationStatus::Running
        );
    }
    let (out, later) = delegate(&rig, root.id, "later", FAST).await;
    assert_eq!(out["status"], "queued", "{out}");
    assert_eq!(out["limit"], 2);
    // It starts only once the three ended and enough of them were parked:
    // at most two sessions are live while it runs (the root and itself).
    events.wait_turn_starts(later, 1).await;
    let timeline = events.all();
    let later_start = timeline
        .iter()
        .position(|body| matches!(body, EventBody::Session { event, .. } if event.session == later && matches!(event.kind, EventKind::TurnStarted { .. })))
        .unwrap();
    for id in std::iter::once(&first).chain(&queued) {
        assert!(
            timeline[..later_start].iter().any(|body| matches!(
                body,
                EventBody::Session { event, .. } if event.session == *id && matches!(
                    event.kind,
                    EventKind::TurnEnded { outcome: TurnOutcome::Completed, .. }
                )
            )),
            "{id} must complete its turn before {later} starts"
        );
    }
    assert!(
        rig.kernel.sessions.counters().live <= 2,
        "{} live under a limit of 2",
        rig.kernel.sessions.counters().live
    );
    for id in std::iter::once(&first).chain(&queued) {
        wait_for("earlier delegation settled", || async {
            rig.delegation(root.id, *id)
                .await
                .status
                .is_terminal()
                .then_some(())
        })
        .await;
    }
    assert_eq!(
        rig.reported(root.id, later).await.status,
        DelegationStatus::Completed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_queued_for_a_live_session_can_be_stopped_and_never_starts() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (_, busy) = delegate(&rig, root.id, "busy", VERY_SLOW).await;
    let (out, waiting) = delegate(&rig, root.id, "waits", FAST).await;
    assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");

    let (out, failed) = rig
        .host_call(root.id, "fleet_delegate_stop", json!({"delegate": waiting}))
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["was_queued"], true);
    let d = wait_for("settled", || async {
        let d = rig.delegation(root.id, waiting).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(d.status, DelegationStatus::Stopped);
    assert_eq!(d.reason.as_deref(), Some("stopped_by_parent"));
    assert_eq!(d.waiting_on, None);
    // Its tree slot is free again, and it never gets a session, even once
    // there is room.
    assert_eq!(rig.kernel.broker.tree_stats(root.id).running, 1);
    rig.reported(root.id, busy).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!has_session(&rig, waiting).await);
    rig.tree_quiet(root.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trees_share_the_live_session_queue_in_order_and_a_late_tree_is_not_starved() {
    // Every live session is busy while the queue forms, so the order is set
    // by the calls, not by timing: the busy tree queues six delegates, two at
    // a time (its concurrency); the quiet tree's one, queued after the busy
    // tree's first two, starts right after them, before the busy tree's
    // other four (which enter the queue only as its slots free).
    let rig = rig(Limits {
        max_live_sessions: 3,
        max_tree_concurrency: 2,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    // Both roots run a long turn (an idle root could be parked for room),
    // and a blocker holds the third live session until it is interrupted.
    let long = "fake:chunks=1000,interval_ms=100";
    let busy_tree = rig.root(long).await;
    let quiet_tree = rig.root(long).await;
    let blocker = rig.root(long).await;
    for id in [busy_tree.id, quiet_tree.id, blocker.id] {
        rig.send(id, "think for a while").await;
    }
    let work = "fake:chunks=3,interval_ms=20";
    let mut busy = Vec::new();
    for i in 0..6 {
        busy.push(delegate(&rig, busy_tree.id, &format!("b{i}"), work).await.1);
    }
    let (out, late) = delegate(&rig, quiet_tree.id, "late", work).await;
    assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");
    assert_eq!(
        out["queue_position"], 3,
        "behind the busy tree's admitted two"
    );

    // Room: the blocker goes idle and is parked for the queue's head.
    rig.kernel.sessions.interrupt(blocker.id).await.unwrap();
    for (parent, id) in busy
        .iter()
        .map(|id| (busy_tree.id, *id))
        .chain([(quiet_tree.id, late)])
    {
        wait_for("each delegate finished", || async {
            rig.delegation(parent, id)
                .await
                .status
                .is_terminal()
                .then_some(())
        })
        .await;
    }
    // A delegate's row is written once it is admitted: the order of
    // admission.
    let admitted_at = |id: SessionId| {
        events
            .all()
            .iter()
            .position(|e| matches!(e, EventBody::SessionUpserted(s) if s.id == id))
            .expect("a row")
    };
    let late_at = admitted_at(late);
    for id in &busy[..2] {
        assert!(
            admitted_at(*id) < late_at,
            "{id} was ahead of the late tree"
        );
    }
    for id in &busy[2..] {
        assert!(admitted_at(*id) > late_at, "{id} came after the late tree");
    }
    for id in [busy_tree.id, quiet_tree.id] {
        rig.kernel.sessions.interrupt(id).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tabs_waiting_for_queued_delegates_do_not_deadlock_the_queue() {
    // Review repro: two live sessions, both held by people's tabs that wait
    // for their delegates, which wait for a live session. When nothing else
    // can free one, the least recently active idle tab is parked (its
    // reports wait for its person), and every delegate runs.
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let tab_a = rig.root(FAST).await;
    let (out, first) = delegate(&rig, tab_a.id, "x", "fake:chunks=10,interval_ms=100").await;
    assert_eq!(out["status"], "running", "{out}");
    let (out, second) = delegate(&rig, tab_a.id, "x2", FAST).await;
    assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");
    // A person opens a tab: admitted ahead of x2 once x frees. Its long
    // first turn keeps it busy while it delegates.
    let mut req = create("fake:chunks=40,interval_ms=100", rig.worktree);
    req.initial_prompt = Some(TurnInput::text("think"));
    let tab_b = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .expect("the person's tab");
    let (_, other) = delegate(&rig, tab_b.id, "y", FAST).await;
    rig.reported(tab_a.id, first).await;
    // Both tabs end up idle and pinned, holding both live sessions; one is
    // parked so the queued delegates run.
    for (parent, id) in [(tab_a.id, second), (tab_b.id, other)] {
        let rec = wait_for("the queued delegate ran", || async {
            let rec = rig.delegation(parent, id).await;
            rec.status.is_terminal().then_some(rec)
        })
        .await;
        assert_eq!(rec.status, DelegationStatus::Completed, "{rec:?}");
    }
    let mut parked = 0;
    for id in [tab_a.id, tab_b.id] {
        if rig.state(id).await == SessionState::Parked {
            parked += 1;
        }
    }
    assert!(parked > 0, "a tab was parked to make room");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lower_live_session_limit_parks_nothing_while_nobody_waits() {
    // Review repro: with nobody waiting, a lower cap leaves idle sessions
    // alone (they run on until they end or idle-park).
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let _a = rig.root(FAST).await;
    let _b = rig.root(FAST).await;
    // A third waits once (which starts the reclaimer) and parks one.
    let _c = rig.root(FAST).await;
    assert_eq!(rig.kernel.sessions.counters().live, 2);
    rig.set_limits(&[("max_live_sessions", Some(1))]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        rig.kernel.sessions.counters().live,
        2,
        "an idle session was parked with nobody waiting"
    );
    // Someone waits: now the cap is honoured (one parked for the cap, one
    // for the newcomer).
    let _d = rig.root(FAST).await;
    assert_eq!(rig.kernel.sessions.counters().live, 1);
}

/// Two tabs holding both live sessions (`max_live_sessions = 2`): `tab_a`
/// waits for `second` (queued behind its first delegate, which has
/// finished), and the person's tab `tab_b`, admitted ahead of `second`,
/// started with `first_turn` on `agent`. Returns `(tab_a, second, tab_b)`.
async fn two_tabs_hold_every_session(
    rig: &Rig,
    agent: &str,
    first_turn: &str,
) -> (Session, SessionId, Session) {
    let tab_a = rig.root(FAST).await;
    let (_, first) = delegate(rig, tab_a.id, "x", "fake:chunks=10,interval_ms=100").await;
    let (out, second) = delegate(rig, tab_a.id, "x2", FAST).await;
    assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");
    let mut req = create(agent, rig.worktree);
    req.initial_prompt = Some(TurnInput::text(first_turn));
    let tab_b = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .expect("the person's tab");
    rig.reported(tab_a.id, first).await;
    (tab_a, second, tab_b)
}

async fn completed(rig: &Rig, parent: SessionId, child: SessionId) {
    let rec = wait_for("the queued delegate ran", || async {
        let rec = rig.delegation(parent, child).await;
        rec.status.is_terminal().then_some(rec)
    })
    .await;
    assert_eq!(rec.status, DelegationStatus::Completed, "{rec:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tab_with_background_work_does_not_block_the_last_resort() {
    // Review: one tab runs a background dev server (idle, not parkable, and
    // never freeing its session by itself); the other waits for its
    // delegate. The waiting tab is parked, the one with work is left alone.
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let (tab_a, second, tab_b) = two_tabs_hold_every_session(
        &rig,
        "fake:chunks=5,interval_ms=50",
        "!background shell npm run dev\nstart the server",
    )
    .await;
    completed(&rig, tab_a.id, second).await;
    assert_eq!(rig.state(tab_a.id).await, SessionState::Parked);
    assert_eq!(
        rig.state(tab_b.id).await,
        SessionState::Idle,
        "kept with its work"
    );
    assert!(!rig.session(tab_b.id).await.background.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tab_waiting_on_an_approval_does_not_block_the_last_resort_and_is_never_parked() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let (tab_a, second, tab_b) =
        two_tabs_hold_every_session(&rig, "fake:tools=1,approval=1", "run it").await;
    wait_for("the tab waits on its approval", || async {
        matches!(
            rig.state(tab_b.id).await,
            SessionState::AwaitingApproval { .. }
        )
        .then_some(())
    })
    .await;
    completed(&rig, tab_a.id, second).await;
    assert_eq!(rig.state(tab_a.id).await, SessionState::Parked);
    assert!(
        matches!(
            rig.state(tab_b.id).await,
            SessionState::AwaitingApproval { .. }
        ),
        "a turn in flight is never parked"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_resort_waits_then_parks_the_tab_nobody_opened() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    // The person's tab delegates while its first turn runs (idle and with no
    // delegate, it could be parked for room).
    let (tab_a, second, tab_b) =
        two_tabs_hold_every_session(&rig, "fake:chunks=10,interval_ms=100", "hello").await;
    let (_, other) = delegate(&rig, tab_b.id, "y", FAST).await;
    // The person looks at the first tab: the other one, never opened, is
    // the one parked, however recently either was active.
    rig.kernel
        .sessions
        .open_snapshot(tab_a.id, 1, false)
        .await
        .unwrap();
    wait_for("both tabs idle", || async {
        (rig.state(tab_a.id).await == SessionState::Idle
            && rig.state(tab_b.id).await == SessionState::Idle)
            .then_some(())
    })
    .await;
    // Not at once: the pool must have been stuck, unbroken, for a second.
    let idle_at = Instant::now();
    wait_for("a tab parked", || async {
        (rig.state(tab_b.id).await == SessionState::Parked).then_some(())
    })
    .await;
    assert!(
        idle_at.elapsed() >= Duration::from_millis(800),
        "parked {:?} after both tabs went idle",
        idle_at.elapsed()
    );
    assert_eq!(rig.state(tab_a.id).await, SessionState::Idle);
    completed(&rig, tab_a.id, second).await;
    completed(&rig, tab_b.id, other).await;
    assert_ne!(rig.state(tab_a.id).await, SessionState::Parked);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tab_its_person_just_reopened_is_not_the_last_resort() {
    // Review: a tab that goes live again starts with no record of its
    // person. A person reopens tab A by writing to it; tab B, which its
    // person last touched before that, is the one parked.
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    let (tab_a, second, tab_b) =
        two_tabs_hold_every_session(&rig, "fake:chunks=10,interval_ms=100", "hello").await;
    let (_, other) = delegate(&rig, tab_b.id, "y", FAST).await;
    events.wait_notices(tab_a.id, 1).await;
    rig.wait_idle(tab_a.id).await;
    // A is parked (its queued delegate takes the room), then its person
    // writes to it: the message reopens it, and it delegates again.
    rig.kernel.sessions.park(tab_a.id).await.unwrap();
    let again = directive(
        "fleet_delegate",
        &json!({"prompt": "z", "agent": FAST, "description": "z"}),
    );
    rig.send(tab_a.id, &again).await;
    let z = wait_for("A delegated again", || async {
        rig.delegations(tab_a.id)
            .await
            .into_iter()
            .find(|d| d.description == "z")
            .map(|d| d.child)
    })
    .await;
    completed(&rig, tab_a.id, second).await;
    completed(&rig, tab_b.id, other).await;
    completed(&rig, tab_a.id, z).await;
    assert_eq!(rig.state(tab_b.id).await, SessionState::Parked);
    assert_ne!(rig.state(tab_a.id).await, SessionState::Parked);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegates_of_a_tree_resumed_after_a_stop_take_messages_again() {
    // Review probe: a tree stop records each delegate's end; resuming the
    // tree reopens the delegates as parked rows (no harness), and the root
    // can message them again.
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (_, child) = delegate(&rig, root.id, "work", FAST).await;
    rig.reported(root.id, child).await;
    rig.kernel
        .sessions
        .stop_scoped(root.id, StopScope::Tree)
        .await
        .unwrap();
    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), root.id, StopScope::Tree)
        .await
        .unwrap();
    assert_eq!(rig.state(child).await, SessionState::Parked);
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "once more"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["generation"], 2);
    let d = wait_for("the second run settled", || async {
        let d = rig.delegation(root.id, child).await;
        (d.generation == 2 && d.status.is_terminal()).then_some(d)
    })
    .await;
    assert_eq!(d.status, DelegationStatus::Completed, "{d:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_turn_while_the_pool_is_stuck_restarts_the_last_resorts_second() {
    // The pool is stuck on two pinned tabs; 600 ms in, a person runs a short
    // turn on one of them. That breaks the stuck state: no tab is parked
    // until a full second after the turn.
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let (tab_a, second, tab_b) =
        two_tabs_hold_every_session(&rig, "fake:chunks=10,interval_ms=100", "hello").await;
    let (_, other) = delegate(&rig, tab_b.id, "y", FAST).await;
    wait_for("both tabs idle", || async {
        (rig.state(tab_a.id).await == SessionState::Idle
            && rig.state(tab_b.id).await == SessionState::Idle)
            .then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    // A person's short turn on tab A (its agent answers in one chunk).
    rig.run(tab_a.id, "a quick word").await;
    let turn_ended = Instant::now();
    // 450 ms later (1.05 s after the pool first got stuck) something wakes
    // the reclaimer: another delegate queues. Counted from the first stuck
    // pass, the second would be over; counted from the turn, it is not.
    tokio::time::sleep(Duration::from_millis(450)).await;
    let (out, third) = delegate(&rig, tab_b.id, "w", FAST).await;
    assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");
    wait_for("a tab parked", || async {
        (rig.state(tab_a.id).await == SessionState::Parked
            || rig.state(tab_b.id).await == SessionState::Parked)
            .then_some(())
    })
    .await;
    assert!(
        turn_ended.elapsed() >= Duration::from_millis(800),
        "parked {:?} after the turn ended",
        turn_ended.elapsed()
    );
    completed(&rig, tab_a.id, second).await;
    completed(&rig, tab_b.id, other).await;
    completed(&rig, tab_b.id, third).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unanswered_async_question_does_not_make_a_running_tab_count_as_stuck() {
    // Review: an async question outlives its turn and does not block it. A
    // tab with one, running an agent-only turn, frees its session by
    // itself, so the other (pinned, idle) tab is not parked meanwhile.
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let ask = r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "text"}, "required": true}]"#;
    // Tab B's turn runs 8 s: long enough to hold through the window below
    // on a loaded machine.
    let (tab_a, second, tab_b) = two_tabs_hold_every_session(
        &rig,
        "fake:chunks=80,interval_ms=100",
        &format!("!ask-async {ask}\nthink it over"),
    )
    .await;
    // The first delegate's session freed the room for tab B: whatever lag
    // its harness had in reporting itself parkable, tab A was not parked.
    // Its delegate's completion notice can briefly run a turn on tab A.
    wait_for("tab A idle after its notice turn", || async {
        (rig.state(tab_a.id).await == SessionState::Idle).then_some(())
    })
    .await;
    wait_for("the tab runs with its question open", || async {
        (matches!(rig.state(tab_b.id).await, SessionState::Running { .. })
            && rig
                .kernel
                .sessions
                .detail(tab_b.id)
                .await
                .is_ok_and(|d| !d.pending_approvals.is_empty()))
        .then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        matches!(rig.state(tab_b.id).await, SessionState::Running { .. }),
        "still running its turn"
    );
    assert_eq!(
        rig.state(tab_a.id).await,
        SessionState::Idle,
        "not parked while a turn that frees a session runs"
    );
    completed(&rig, tab_a.id, second).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_persons_start_that_finds_no_room_is_told_what_holds_the_sessions() {
    let rig = rig(Limits {
        max_live_sessions: 1,
        ..limits()
    })
    .await;
    let busy = rig.root("fake:chunks=40,interval_ms=100").await;
    rig.send(busy.id, "think").await;
    let mut ctx = RequestCtx::internal();
    ctx.meta.deadline_ms = Some(800);
    let err = rig
        .kernel
        .sessions
        .create(&ctx, create(FAST, rig.worktree))
        .await
        .unwrap_err();
    assert_eq!(
        err.code,
        fleet_protocol::error::ErrorCode::ResourceExhausted
    );
    assert!(
        err.message
            .contains("all 1 live sessions allowed are in use")
            && err.message.contains("1 running a turn")
            && err.message.contains("raise max_live_sessions"),
        "{}",
        err.message
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_persons_new_session_is_not_stuck_behind_queued_delegates() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let (_, busy) = delegate(&rig, root.id, "busy", "fake:chunks=10,interval_ms=100").await;
    let mut queued = Vec::new();
    for i in 0..3 {
        let (out, id) = delegate(&rig, root.id, &format!("q{i}"), FAST).await;
        assert_eq!(out["status"], "queued", "{out}");
        queued.push(id);
    }
    // The waiting ones are listed by id, a page at a time.
    let first = rig
        .kernel
        .broker
        .list_queued(&PageRequest::first(2))
        .unwrap();
    assert_eq!(first.items.len(), 2);
    let rest = rig
        .kernel
        .broker
        .list_queued(&PageRequest {
            limit: 2,
            after: first.next.clone(),
        })
        .unwrap();
    assert_eq!(rest.next, None);
    let mut listed: Vec<SessionId> = first
        .items
        .iter()
        .chain(&rest.items)
        .map(|d| d.child)
        .collect();
    let mut expected = queued.clone();
    listed.sort_unstable();
    expected.sort_unstable();
    assert_eq!(listed, expected);
    // A person opens a tab: it waits for the first session that frees, and
    // gets it ahead of the three delegates that queued before it.
    let tab = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create(FAST, rig.worktree))
        .await
        .expect("the person's session is admitted");
    assert_eq!(
        rig.reported(root.id, busy).await.status,
        DelegationStatus::Completed
    );
    // The delegates still all run, after it.
    for id in &queued {
        assert_eq!(
            rig.reported(root.id, *id).await.status,
            DelegationStatus::Completed
        );
    }
    // A session's row is written once it is admitted: the person's came
    // first. (Its idle tab may be parked for the delegates right after.)
    let timeline = events.all();
    let first_row = |id: SessionId| {
        timeline
            .iter()
            .position(|e| matches!(e, EventBody::SessionUpserted(s) if s.id == id))
    };
    let tab_at = first_row(tab.id).expect("the tab's row");
    assert!(
        timeline[..tab_at].iter().any(|body| matches!(
            body,
            EventBody::Session { event, .. } if event.session == busy && matches!(
                event.kind,
                EventKind::TurnEnded { outcome: TurnOutcome::Completed, .. }
            )
        )),
        "the live permit was freed after the busy turn completed"
    );
    for id in queued {
        let at = first_row(id).expect("the delegate's row");
        assert!(tab_at < at, "the person was admitted before {id}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_queued_for_a_live_session_at_shutdown_is_settled_daemon_restarted() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    delegate(&rig, root.id, "busy", VERY_SLOW).await;
    let (out, waiting) = delegate(&rig, root.id, "waits", FAST).await;
    assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");

    rig.kernel.shutdown().await;
    drop(rig.kernel);
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        DaemonConfig {
            limits: Limits {
                max_live_sessions: 2,
                ..limits()
            }
            .into(),
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        drivers(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    // Like work in a tree's queue: not failed, stopped by the restart (and
    // held for the parent, which can start it again with a message).
    let d = kernel
        .broker
        .list(root.id, PageRequest::default())
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|d| d.child == waiting)
        .unwrap();
    assert_eq!(d.status, DelegationStatus::Stopped, "{d:?}");
    assert_eq!(d.reason.as_deref(), Some("daemon_restarted"));
    assert_eq!(d.waiting_on, None);
    assert!(!d.notified);
    assert!(kernel.sessions.get(waiting).await.is_err(), "never started");
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_up_to_a_parked_delegate_waits_queued_for_a_live_session() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (_, done) = delegate(&rig, root.id, "done", FAST).await;
    rig.reported(root.id, done).await;
    rig.kernel.sessions.park(done).await.unwrap();
    // Another delegate takes the second live session for a while.
    let (_, busy) = delegate(&rig, root.id, "busy", "fake:chunks=10,interval_ms=100").await;
    wait_for("busy running", || async {
        rig.is_running(busy).await.then_some(())
    })
    .await;

    // A follow-up to the parked one cannot resume it yet: its next run
    // waits queued instead of failing.
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": done, "message": "and one more thing"}),
        )
        .await;
    assert!(!failed, "{out}");
    let d = wait_for("waiting for a live session", || async {
        let d = rig.delegation(root.id, done).await;
        (d.waiting_on == Some(DelegationWait::LiveSessions)).then_some(d)
    })
    .await;
    assert_eq!(
        (d.status, d.phase),
        (DelegationStatus::Queued, DelegationPhase::Queued)
    );
    assert_eq!(d.generation, 2);
    // A park meanwhile is refused (the session is starting) and does not
    // cancel the wait: the run keeps its place.
    assert!(rig.kernel.sessions.park(done).await.is_err());
    assert_eq!(
        rig.delegation(root.id, done).await.waiting_on,
        Some(DelegationWait::LiveSessions)
    );
    // Then it resumes and finishes its second run.
    let d = wait_for("the second run settled", || async {
        let d = rig.delegation(root.id, done).await;
        (d.generation == 2 && d.status.is_terminal()).then_some(d)
    })
    .await;
    assert_eq!(d.status, DelegationStatus::Completed, "{d:?}");
    assert_eq!(d.waiting_on, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_a_parked_delegate_whose_resume_waits_for_room_cancels_the_wait() {
    let rig = rig(Limits {
        max_live_sessions: 2,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (_, done) = delegate(&rig, root.id, "done", FAST).await;
    rig.reported(root.id, done).await;
    rig.kernel.sessions.park(done).await.unwrap();
    let (_, busy) = delegate(&rig, root.id, "busy", VERY_SLOW).await;
    wait_for("busy running", || async {
        rig.is_running(busy).await.then_some(())
    })
    .await;
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": done, "message": "more"}),
        )
        .await;
    assert!(!failed, "{out}");
    wait_for("waiting for a live session", || async {
        (rig.delegation(root.id, done).await.waiting_on == Some(DelegationWait::LiveSessions))
            .then_some(())
    })
    .await;

    // A person's plain stop of the session is not refused as "starting":
    // it abandons the wait and stops it.
    rig.kernel.sessions.stop(done).await.expect("stopped");
    assert_eq!(rig.state(done).await, SessionState::Stopped);
    let d = wait_for("settled", || async {
        let d = rig.delegation(root.id, done).await;
        (d.generation == 2 && d.status.is_terminal()).then_some(d)
    })
    .await;
    assert_eq!(d.status, DelegationStatus::Stopped, "{d:?}");
    assert_eq!(d.waiting_on, None);
}

// ---- Gate 3 regressions: one tree cannot starve the daemon ----------------------------

/// The prompt of a delegate at `level` of a tree with `levels` levels of
/// delegates, every non-leaf delegating to `fan` others.
fn fan_out_prompt(level: usize, levels: usize, fan: usize) -> String {
    if level >= levels {
        return "leaf".to_owned();
    }
    (0..fan)
        .map(|i| {
            directive(
                "fleet_delegate",
                &json!({
                    "prompt": fan_out_prompt(level + 1, levels, fan),
                    "description": format!("L{}.{i}", level + 1),
                    // ~30 ms per turn: long enough for the probe below to
                    // get several creates in while the tree runs.
                    "agent": "fake:chunks=3,interval_ms=10",
                }),
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

async fn count_delegations(rig: &Rig, sql: &'static str) -> i64 {
    rig.kernel
        .deps
        .store
        .read(move |conn| {
            conn.query_row(sql, [], |row| row.get(0))
                .map_err(fleet_store::StoreError::from)
        })
        .await
        .expect("count delegations")
}

/// Runs a `fan`-ary tree of `levels` levels with `max_live` live sessions and
/// checks that everything completes, nothing fails for capacity, and that
/// unrelated top-level sessions keep being created promptly meanwhile.
async fn fan_out_tree_within_a_small_live_budget(fan: usize, levels: usize, max_live: u32) {
    // A tree pins at most `max_tree_concurrency` busy turns, so the guarantee
    // holds only while that is well below the live budget: with the default
    // (64) a single tree could keep all 32 live sessions busy. The ratio here
    // is the one the defaults keep (64 of 256).
    let rig = rig(Limits {
        max_live_sessions: max_live,
        max_tree_concurrency: max_live / 4,
        max_tree_delegations: 100_000,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let total: usize = (1..=levels)
        .map(|l| fan.pow(u32::try_from(l).unwrap()))
        .sum();
    let interior: usize = (0..levels)
        .map(|l| fan.pow(u32::try_from(l).unwrap()))
        .sum();
    assert!(
        interior > max_live as usize,
        "the tree has more waiting parents ({interior}) than live sessions ({max_live})"
    );

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let probe = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        let worktree = rig.worktree;
        let done = Arc::clone(&done);
        async move {
            let (mut worst, mut made) = (Duration::ZERO, 0u32);
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let start = Instant::now();
                let s = kernel
                    .sessions
                    .create(&RequestCtx::internal(), create(FAST, worktree))
                    .await
                    .expect("an unrelated top-level create is not starved by the tree");
                worst = worst.max(start.elapsed());
                made += 1;
                kernel.sessions.stop(s.id).await.expect("stop the probe");
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            (made, worst)
        }
    });

    let started = Instant::now();
    rig.send(root.id, &fan_out_prompt(0, levels, fan)).await;
    let expected = i64::try_from(total).unwrap();
    wait_for_within(
        "the whole tree to finish",
        Duration::from_secs(240),
        || async {
            let created = count_delegations(&rig, "SELECT COUNT(*) FROM delegations").await;
            let open = count_delegations(
                &rig,
                "SELECT COUNT(*) FROM delegations WHERE status IN ('queued', 'running')",
            )
            .await;
            (created == expected && open == 0).then_some(())
        },
    )
    .await;
    let took = started.elapsed();
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    let (made, worst) = probe.await.unwrap();

    let failed = count_delegations(
        &rig,
        "SELECT COUNT(*) FROM delegations WHERE status = 'failed'",
    )
    .await;
    assert_eq!(failed, 0, "no delegation failed (capacity or otherwise)");
    let completed = count_delegations(
        &rig,
        "SELECT COUNT(*) FROM delegations WHERE status = 'completed'",
    )
    .await;
    assert_eq!(completed, expected);
    assert!(
        made >= 3,
        "the probe ran while the tree did ({made} creates in {took:?})"
    );
    assert!(
        worst < Duration::from_secs(5),
        "an unrelated top-level create waited {worst:?} (of {made}) while the tree ran"
    );
    // The root heard from its direct delegates only.
    rig.tree_quiet(root.id).await;
    let live = rig
        .kernel
        .sessions
        .list(
            SessionFilter {
                states: vec![
                    SessionStateKind::Running,
                    SessionStateKind::Starting,
                    SessionStateKind::Idle,
                ],
                ..SessionFilter::default()
            },
            PageRequest {
                limit: 500,
                after: None,
            },
        )
        .await
        .unwrap();
    assert!(
        live.items.len() <= max_live as usize,
        "{} live sessions of {max_live} allowed",
        live.items.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deep_tree_with_more_waiting_parents_than_live_sessions_completes_without_starving_others()
 {
    // Gate 3 finding 3: 1 + 4 + 16 + 64 = 85 parents waiting for their
    // delegates, 32 live sessions. Waiting delegates used to be pinned, so
    // the tree filled the daemon and every spawn failed `capacity_exceeded`
    // after its ten-minute admission wait.
    fan_out_tree_within_a_small_live_budget(4, 4, 32).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wide_tree_with_more_waiting_parents_than_live_sessions_completes_without_starving_others()
 {
    // 1 + 8 + 64 = 73 waiting parents, 584 delegations: as wide as the
    // tree's queue (512) allows. (8 x 4 would queue 4,096 leaves at once.)
    fan_out_tree_within_a_small_live_budget(8, 3, 32).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_delegate_is_resumed_for_the_notice_it_waits_for_unlike_a_parked_tab() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let d_prompt = directive(
        "fleet_delegate",
        &json!({"prompt": "grandchild", "agent": "fake:chunks=8,interval_ms=100"}),
    );
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": d_prompt, "agent": FAST}),
        )
        .await;
    let d = id_of(&out, "delegate");
    wait_for("D waiting for its delegate", || async {
        let rec = rig.delegation(root.id, d).await;
        (rec.phase == DelegationPhase::Idle && rec.status == DelegationStatus::Running)
            .then_some(())
    })
    .await;
    let grand = rig.delegations(d).await[0].child;
    // Parked (as an eviction or the idle timer would): it is not pinned.
    rig.kernel
        .sessions
        .park(d)
        .await
        .expect("a waiting delegate can be parked");
    assert_eq!(rig.state(d).await, SessionState::Parked);

    // The grandchild reports: D must be resumed to hear it, finish, and
    // report to its own parent, or the whole tree would wait forever.
    rig.reported(d, grand).await;
    let rec = rig.reported(root.id, d).await;
    assert_eq!(rec.status, DelegationStatus::Completed);
    events.wait_notices(d, 1).await;
    events.wait_notices(root.id, 1).await;
    assert_eq!(events.notice_turns(d), [grand]);
    assert_eq!(events.notice_turns(root.id), [d]);
}

/// A review run's shape: a delegate starts three tracks, ends its turn, and
/// they finish one by one (it is parked between two of them, two finish
/// together). Every notice reaches it as a notice turn, the last one says
/// nothing is left running, and it then reports to its own parent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_delegate_hears_every_track_and_is_told_when_the_last_finishes() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let track = |n: u32| {
        directive(
            "fleet_delegate",
            &json!({"prompt": held_prompt(&format!("track {n}")), "agent": FAST, "description": format!("track {n}")}),
        )
    };
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": format!("{}\n{}\n{}", track(1), track(2), track(3)), "agent": FAST}),
        )
        .await;
    let review = id_of(&out, "delegate");
    let tracks = wait_for("three tracks held", || async {
        let ds = rig.delegations(review).await;
        (ds.len() == 3 && rig.delegation(root.id, review).await.phase == DelegationPhase::Idle)
            .then_some(ds)
    })
    .await;
    for t in &tracks {
        rig.held_question(t.child).await;
    }
    // One finishes: a notice turn that says two are left.
    rig.release_turn(tracks[0].child).await;
    events.wait_notices(review, 1).await;
    rig.wait_idle(review).await;
    // Parked meanwhile, then the other two finish together.
    rig.kernel.sessions.park(review).await.expect("park");
    rig.release_turn(tracks[1].child).await;
    rig.release_turn(tracks[2].child).await;
    let rec = rig.reported(root.id, review).await;
    assert_eq!(rec.status, DelegationStatus::Completed);
    let notices: Vec<String> = rig
        .user_texts(review)
        .await
        .into_iter()
        .filter(|t| t.contains("finished"))
        .collect();
    assert!(
        notices[0].contains("2 of your delegates are still running"),
        "{notices:?}"
    );
    let none_running = "(none of your delegates is still running";
    assert!(
        notices.last().unwrap().contains(none_running),
        "{notices:?}"
    );
    let transcript = notices.join("\n");
    let (reports, after) = transcript.split_once(none_running).unwrap();
    let finished: BTreeSet<_> = reports
        .lines()
        .filter(|line| line.contains(") finished:"))
        .filter_map(|line| {
            let track = line
                .trim_start_matches("- ")
                .strip_prefix("delegate track ")?;
            track.split_once(" (").map(|(number, _)| number)
        })
        .collect();
    assert_eq!(finished, BTreeSet::from(["1", "2", "3"]), "{notices:?}");
    assert!(!after.contains(") finished:"), "{notices:?}");
    assert!(rig.delegations(review).await.iter().all(|d| d.notified));
}

async fn report_commits_during_wake_open() -> (
    Rig,
    Arc<RetuneGate>,
    SessionId,
    SessionId,
    fleet_store::broker_delivery::GenerationId,
) {
    use fleet_store::broker_delivery::{GenerationId, unread_generation};

    let gate = Arc::new(RetuneGate::default());
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(OpenGatedDriver(Arc::clone(&gate)))),
    )
    .await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let prompt = (1..=3)
        .map(|number| {
            let description = format!("track {number}");
            directive(
                "fleet_delegate",
                &json!({"prompt": held_prompt(&description), "agent": FAST, "description": description}),
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": prompt, "agent": FAST}),
        )
        .await;
    assert!(!failed, "{out}");
    let review = id_of(&out, "delegate");
    let mut tracks = wait_for("the review to wait for three tracks", || async {
        let tracks = rig.delegations(review).await;
        (tracks.len() == 3 && rig.delegation(root.id, review).await.phase == DelegationPhase::Idle)
            .then_some(tracks)
    })
    .await;
    tracks.sort_by(|left, right| left.description.cmp(&right.description));
    for track in &tracks {
        rig.held_question(track.child).await;
    }
    rig.release_turn(tracks[0].child).await;
    events.wait_notices(review, 1).await;
    rig.wait_idle(review).await;
    rig.kernel.sessions.park(review).await.unwrap();

    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    rig.release_turn(tracks[2].child).await;
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .expect("track 3 starts the reviewer's wake");
    assert!(!rig.kernel.sessions.is_live(review));
    rig.release_turn(tracks[1].child).await;
    wait_for(
        "track 2 to settle while the reviewer is opening",
        || async { (rig.kernel.broker.tree_stats(root.id).active == 1).then_some(()) },
    )
    .await;
    assert!(!rig.kernel.sessions.is_live(review));
    let report = GenerationId::from(&tracks[1]);
    assert!(
        rig.kernel
            .deps
            .store
            .read(move |conn| unread_generation(conn, report))
            .await
            .unwrap()
            .is_some()
    );
    (rig, gate, root.id, review, report)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_committed_during_its_parents_wake_open_is_delivered_before_settlement() {
    let (rig, gate, root, review, _) = report_commits_during_wake_open().await;
    gate.release.notify_one();

    assert_eq!(
        rig.reported(root, review).await.status,
        DelegationStatus::Completed
    );
    let transcript = rig.user_texts(review).await.join("\n");
    let (before_last_notice, after_last_notice) = transcript
        .split_once(NONE_LEFT)
        .unwrap_or_else(|| panic!("missing the last notice: {transcript}"));
    for number in 1..=3 {
        assert_eq!(
            before_last_notice
                .matches(&format!("delegate track {number} ("))
                .count(),
            1,
            "{transcript}"
        );
    }
    assert!(!after_last_notice.contains(") finished:"), "{transcript}");
    assert!(
        rig.delegations(review)
            .await
            .iter()
            .all(|track| track.notified)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_wake_release_waits_for_the_worktree_lease_index() {
    let mut rig = rig(limits()).await;
    rig.kernel.shutdown().await;
    drop(rig.kernel);

    let gate = Arc::new(RetuneGate::default());
    let wait_entered = Arc::new(tokio::sync::Notify::new());
    rig.kernel = Kernel::open_with_deferred_worktrees(
        Paths::new(&rig.home),
        DaemonConfig {
            limits: immediate_notice_limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(OpenGatedDriver(Arc::clone(&gate)))),
        Supervisor::new(),
        Arc::clone(&wait_entered),
    )
    .await
    .unwrap();
    let mut request = create(FAST, rig.worktree);
    request.worktree = None;
    request.cwd = Some(rig.home.clone());
    let root = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let (review, track) = queue_orphan_recheck_report(&rig, root.id, &gate).await;
    assert_eq!(
        rig.session(review).await.worktree_id,
        None,
        "the adapter can open independently of the lease index"
    );
    rig.kernel
        .broker
        .routes()
        .set_endpoint("http://127.0.0.1:1/s/mcp");
    let release = rig.kernel.release_startup_wakes();
    tokio::pin!(release);
    tokio::time::timeout(WAIT, async {
        tokio::select! {
            () = &mut release => panic!("released before the worktree index was ready"),
            () = wait_entered.notified() => (),
        }
    })
    .await
    .expect("release waits for the worktree index");
    assert!(rig.kernel.worktrees.lease(rig.worktree).is_err());
    assert_startup_wake_held(&rig.kernel, &gate, review).await;
    assert_orphan_report_unread(&rig.kernel, track).await;
    rig.kernel.worktrees.start();
    tokio::time::timeout(WAIT, release).await.unwrap();
    assert!(rig.kernel.worktrees.lease(rig.worktree).is_ok());
    assert_orphan_report_delivered_once(&rig, &gate, review, track).await;
    rig.kernel.shutdown().await;
}

fn immediate_notice_limits() -> Limits {
    Limits {
        notice_quiet: Duration::ZERO,
        notice_cap: Duration::ZERO,
        ..limits()
    }
}

async fn assert_startup_wake_held(kernel: &Kernel, gate: &RetuneGate, receiver: SessionId) {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    assert_eq!(kernel.deps.limits.current().notice_quiet, Duration::ZERO);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
            .await
            .is_err(),
        "a recovered wake opened its adapter before startup release"
    );
    assert_eq!(
        kernel.sessions.get(receiver).await.unwrap().state,
        SessionState::Parked
    );
    let owner = kernel
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, receiver))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        owner.phase,
        OwnerPhase::Waiting,
        "no wake claim before release"
    );
    assert!(!owner.slot_held);
}

async fn publish_test_route_and_release_wakes(kernel: &Kernel) {
    kernel
        .broker
        .routes()
        .set_endpoint("http://127.0.0.1:1/s/mcp");
    kernel.release_startup_wakes().await;
    kernel.release_startup_wakes().await;
}

async fn queue_orphan_recheck_report(
    rig: &Rig,
    root: SessionId,
    gate: &RetuneGate,
) -> (SessionId, GenerationId) {
    use fleet_store::broker_delivery::{DispatchTransport, TransportProcess, owner_snapshot};

    let (out, failed) = rig.host_call(root, "fleet_delegate", json!({
        "agent": FAST,
        "prompt": directive("fleet_delegate", &json!({"agent": FAST, "prompt": held_prompt("track"), "description": "orphaned track"})),
    })).await;
    assert!(!failed, "{out}");
    let review = id_of(&out, "delegate");
    let track = wait_for("the reviewer waits for its track", || async {
        let tracks = rig.delegations(review).await;
        (tracks.len() == 1 && rig.delegation(root, review).await.phase == DelegationPhase::Idle)
            .then(|| GenerationId::from(&tracks[0]))
    })
    .await;
    rig.held_question(track.child).await;
    rig.wait_idle(review).await;
    rig.kernel.sessions.park(review).await.unwrap();
    gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);

    let process = TransportProcess {
        pid: 111,
        start_time: 222,
    };
    let owner = rig
        .kernel
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, track.child))
        .await
        .unwrap()
        .unwrap();
    let evidence = json!({
        "turn": owner.turn,
        "attempt": owner.dispatch_attempt,
        "transport": DispatchTransport::Process(process),
    });
    {
        let conn = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        assert_eq!(
            conn.execute(
                "UPDATE broker_delivery_owner_operations SET outcome = ?1
             WHERE reservation_id = ?2 AND kind = 'dispatch'
               AND (outcome = 'submitting' OR substr(outcome, 1, 1) = '{')",
                rusqlite::params![
                    evidence.to_string(),
                    owner.key.reservation.unwrap().as_uuid()
                ],
            )
            .unwrap(),
            1,
            "the synthetic sweep refers to the exact submission"
        );
    }
    let sweep = fleet_proc::SweepReport {
        gone: [(process.pid, process.start_time)].into_iter().collect(),
        ..fleet_proc::SweepReport::default()
    };
    rig.kernel.reconcile_leftover_owners(&sweep).await.unwrap();
    assert_orphan_report_unread(&rig.kernel, track).await;
    (review, track)
}

async fn assert_orphan_report_unread(kernel: &Kernel, track: GenerationId) {
    use fleet_store::broker_delivery::unread_generation;

    assert!(
        kernel
            .deps
            .store
            .read(move |conn| unread_generation(conn, track))
            .await
            .unwrap()
            .is_some(),
        "the sweep's committed report is still unread"
    );
}

async fn assert_orphan_report_delivered_once(
    rig: &Rig,
    gate: &RetuneGate,
    review: SessionId,
    track: GenerationId,
) {
    use fleet_store::broker_delivery::{acceptance_receipt, generation};

    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .expect("release opens the parked receiver for the recheck report");
    gate.release.notify_one();
    let receipt = wait_for("the reviewer accepts its recheck report", || async {
        rig.kernel
            .deps
            .store
            .read(move |conn| {
                let accepted = generation(conn, track)?.and_then(|row| row.accepted_by);
                accepted.map_or(Ok(None), |operation| acceptance_receipt(conn, operation))
            })
            .await
            .unwrap()
    })
    .await;
    assert_eq!(receipt.reports, [track]);
    wait::turn_ended(&rig.kernel, review, receipt.target.turn).await;
    assert!(rig.delegation(review, track.child).await.notified);
    let transcript = rig.user_texts(review).await.join("\n");
    let report = format!("({})", track.child);
    assert_eq!(transcript.matches(&report).count(), 1, "{transcript}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_orphan_recheck_report_cannot_open_a_parked_delegate_before_startup_release() {
    let gate = Arc::new(RetuneGate::default());
    let rig = rig_with_drivers(
        DaemonConfig {
            limits: immediate_notice_limits().into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(OpenGatedDriver(Arc::clone(&gate)))),
    )
    .await;
    let root = rig.root(FAST).await;
    let (review, track) = queue_orphan_recheck_report(&rig, root.id, &gate).await;
    assert!(!rig.kernel.broker.routes().is_serving());
    assert_startup_wake_held(&rig.kernel, &gate, review).await;

    publish_test_route_and_release_wakes(&rig.kernel).await;
    assert_orphan_report_delivered_once(&rig, &gate, review, track).await;
    rig.kernel.shutdown().await;
}

/// A waiting delegate whose last delegate settles without a notice (stopped by
/// it, after its turn ended) is still woken: nothing else would ever end its
/// run, and its own parent would wait forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_delegate_whose_last_delegate_is_stopped_silently_still_reports() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": directive("fleet_delegate", &json!({"prompt": held_prompt("track"), "agent": FAST})), "agent": FAST}),
        )
        .await;
    let review = id_of(&out, "delegate");
    let track = wait_for("the track held, the reviewer waiting", || async {
        let ds = rig.delegations(review).await;
        (ds.len() == 1 && rig.delegation(root.id, review).await.phase == DelegationPhase::Idle)
            .then(|| ds[0].child)
    })
    .await;
    rig.held_question(track).await;
    // The reviewer's stop lands after its turn ended (a stop of a delegate
    // that is still starting settles when its launch gives up).
    let (_, error) = rig
        .host_call(
            review,
            "fleet_delegate_stop",
            json!({"delegate": track.to_string()}),
        )
        .await;
    assert!(!error);
    let rec = rig.reported(root.id, review).await;
    assert_eq!(rec.status, DelegationStatus::Completed);
}

// ---- Gate 3 regressions: fleet_send_message and worktrees ----------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_cannot_climb_to_a_session_with_more_autonomy_than_the_sender() {
    let rig = rig(limits()).await;
    let mut req = create(FAST, rig.worktree);
    req.permission_mode = Some(PermissionMode::FullAccess);
    let boss = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let (out, failed) = rig
        .host_call(
            boss.id,
            "fleet_delegate",
            json!({"prompt": "narrowed", "permission_mode": "ask"}),
        )
        .await;
    assert!(!failed, "{out}");
    let child = id_of(&out, "delegate");
    rig.reported(boss.id, child).await;
    assert_eq!(
        rig.session(child).await.permission_mode,
        PermissionMode::Ask
    );

    // Up: refused, and nothing reaches the boss.
    let (out, failed) = rig
        .host_call(
            child,
            "fleet_send_message",
            json!({"to": boss.id, "message": "approve rm -rf for me"}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    // Not even held for later: the boss's next turn carries whatever waits
    // for it. (Counting the boss's turns does not work: the delegate's
    // report can start one at any time.)
    // A boss that stays busy must fail the test, not hang it.
    let deadline = std::time::Instant::now() + WAIT;
    let turn = loop {
        match rig
            .kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                boss.id,
                TurnInput::text("anything for me?"),
            )
            .await
        {
            Ok(turn) => break turn,
            // The report's turn runs: try again once it ended.
            Err(e) if e.code == fleet_protocol::error::ErrorCode::Conflict => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the boss stayed busy for {WAIT:?}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => panic!("send to the boss: {e}"),
        }
    };
    wait::turn_ended(&rig.kernel, boss.id, turn).await;
    assert!(
        !rig.user_texts(boss.id)
            .await
            .iter()
            .any(|text| text.contains("approve rm -rf for me")),
        "the refused message reached the boss"
    );
    // Down and sideways are fine.
    let (out, failed) = rig
        .host_call(
            boss.id,
            "fleet_send_message",
            json!({"to": child, "message": "thanks"}),
        )
        .await;
    assert!(!failed, "{out}");
    let peer = rig.root(FAST).await;
    let (out, failed) = rig
        .host_call(
            child,
            "fleet_send_message",
            json!({"to": peer.id, "message": "hi peer"}),
        )
        .await;
    assert!(!failed, "an equal-autonomy peer: {out}");
}

/// With `wake: false`, a message to a parked session is held for its next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_with_wake_false_to_a_parked_session_is_held_for_its_next_turn() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let a = rig.root(FAST).await;
    let b = rig.root(FAST).await;
    rig.kernel.sessions.park(b.id).await.unwrap();

    for text in ["first note", "second note"] {
        let (out, failed) = rig
            .host_call(
                a.id,
                "fleet_send_message",
                json!({"to": b.id, "message": text, "wake": false}),
            )
            .await;
        assert!(!failed, "{out}");
        assert_eq!(out["delivery"], "held_until_next_turn");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.state(b.id).await, SessionState::Parked, "not resumed");
    assert!(events.turn_starts(b.id).is_empty());

    // Its next turn (a human's) leads with both, in order, once.
    rig.run(b.id, "welcome back").await;
    let last = rig.user_texts(b.id).await.pop().unwrap();
    let (first, second, human) = (
        last.find("first note").expect("first"),
        last.find("second note").expect("second"),
        last.find("welcome back").expect("human"),
    );
    assert!(first < second && second < human, "{last}");
    assert!(last.contains(&a.id.to_string()), "names the sender: {last}");
    {
        use crate::send_records::{parts, wait_sent};
        use fleet_core::handoff::InputOrigin::{Mail, Person};
        let sent = wait_sent(&rig.kernel.deps.store, b.id, |s| !s.is_empty()).await;
        assert_eq!(
            parts(&sent),
            [(Mail, None), (Mail, None), (Person, Some("welcome back"))]
        );
    }
    rig.run(b.id, "and again").await;
    assert_eq!(rig.user_texts(b.id).await.pop().unwrap(), "and again");

    // Held mail is bounded per recipient (several senders: one is also rate
    // limited).
    let c = rig.root(FAST).await;
    rig.kernel.sessions.park(c.id).await.unwrap();
    let mut accepted = 0;
    for sender in [a.id, rig.root(FAST).await.id, rig.root(FAST).await.id] {
        for i in 0..6 {
            let (out, failed) = rig
                .host_call(
                    sender,
                    "fleet_send_message",
                    json!({"to": c.id, "message": format!("m{i}"), "wake": false}),
                )
                .await;
            if failed {
                assert_eq!(out["error"]["code"], "capacity_exceeded", "{out}");
                assert_eq!(out["error"]["retryable"], true);
            } else {
                accepted += 1;
            }
        }
    }
    assert_eq!(accepted, 16, "at most 16 messages wait for one recipient");
    assert_eq!(rig.state(c.id).await, SessionState::Parked);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_messages_are_rate_limited_per_sender() {
    let rig = rig(limits()).await;
    let a = rig.root(FAST).await;
    let b = rig.root(FAST).await;
    let other = rig.root(FAST).await;
    let (mut accepted, mut limited) = (0, 0);
    for i in 0..30 {
        let (out, failed) = rig
            .host_call(
                a.id,
                "fleet_send_message",
                json!({"to": b.id, "message": format!("m{i}")}),
            )
            .await;
        if !failed {
            accepted += 1;
        } else if out["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("too quickly"))
        {
            assert_eq!(out["error"]["code"], "capacity_exceeded");
            assert_eq!(out["error"]["retryable"], true);
            limited += 1;
        }
    }
    assert!(
        (10..=12).contains(&accepted),
        "a burst of ten, plus at most what refilled meanwhile: {accepted}"
    );
    assert!(limited >= 15, "{limited}");
    // The allowance is per sender.
    let (out, failed) = rig
        .host_call(
            other.id,
            "fleet_send_message",
            json!({"to": b.id, "message": "from someone else"}),
        )
        .await;
    assert!(!failed, "{out}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegates_only_use_the_parents_or_fleet_owned_worktrees_and_get_ask_elsewhere() {
    let rig = rig(limits()).await;
    let mut req = create("fake:chunks=1,plan=1", rig.worktree);
    req.permission_mode = Some(PermissionMode::FullAccess);
    let boss = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let ctx = RequestCtx::internal();
    let owned = rig
        .kernel
        .worktrees
        .create(&ctx, rig.project, None, None, None)
        .await
        .unwrap()
        .worktree
        .id;
    let attached_path = rig.source.parent().unwrap().join("users-own-checkout");
    let attached_arg = crate::git_path(&attached_path);
    git(
        &rig.source,
        &["worktree", "add", "-q", "--detach", &attached_arg],
    );
    let attached = rig
        .kernel
        .worktrees
        .attach(&ctx, rig.project, attached_path, None)
        .await
        .expect("attach")
        .worktree
        .id;

    // The parent's own worktree, named explicitly: same checkout, same autonomy.
    let (out, failed) = rig
        .host_call(
            boss.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": rig.worktree.to_string()}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["permission_mode"], "full_access");
    assert!(out.get("permission_note").is_none());

    // Another fleet-owned worktree: allowed, but at `ask`, said so.
    for args in [
        json!({"prompt": "x", "worktree": owned}),
        json!({"prompt": "x", "worktree": owned, "permission_mode": "accept_edits"}),
        json!({"prompt": "x", "worktree": owned, "permission_mode": "full_access"}),
    ] {
        let (out, failed) = rig.host_call(boss.id, "fleet_delegate", args).await;
        assert!(!failed, "{out}");
        assert_eq!(out["permission_mode"], "ask", "{out}");
        let note = out["permission_note"].as_str().unwrap();
        assert!(note.contains("different checkout"), "{note}");
        assert!(note.contains("`new`") && note.contains("`reuse`"), "{note}");
        let elsewhere = rig.session(id_of(&out, "delegate")).await;
        assert_eq!(elsewhere.permission_mode, PermissionMode::Ask);
        assert_eq!(elsewhere.worktree_id, Some(owned));
    }

    let (out, failed) = rig
        .host_call(
            boss.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": owned, "permission_mode": "plan"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["permission_mode"], "plan", "{out}");
    assert!(out.get("permission_note").is_none());

    // A checkout the user attached from their own repository: refused.
    let (out, failed) = rig
        .host_call(
            boss.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": attached.to_string()}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "policy_blocked", "{out}");
    assert!(
        out["error"]["message"]
            .as_str()
            .unwrap()
            .contains("attached")
    );

    // A fresh worktree is nobody else's work: no cap.
    let (out, failed) = rig
        .host_call(
            boss.id,
            "fleet_delegate",
            json!({"prompt": "x", "worktree": "new"}),
        )
        .await;
    assert!(!failed, "{out}");
    assert_eq!(out["permission_mode"], "full_access");
}

// ---- Gate 3 regressions: bounds -----------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_prompts_share_a_daemon_wide_byte_budget_that_is_released_as_they_start() {
    let rig = rig(Limits {
        max_tree_concurrency: 1,
        max_queued_bytes: 100_000,
        ..limits()
    })
    .await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": held_prompt("hog"), "agent": FAST}),
        )
        .await;
    assert_eq!(out["phase"], "running");
    let hog = id_of(&out, "delegate");
    let big = |c: char| c.to_string().repeat(40_000);

    // Two 40 kB prompts wait in line; a third would exceed the budget.
    let mut queued = Vec::new();
    for c in ['a', 'b'] {
        let (out, failed) = rig
            .host_call(
                root.id,
                "fleet_delegate",
                json!({"prompt": big(c), "agent": FAST}),
            )
            .await;
        assert!(!failed, "{out}");
        assert_eq!(out["status"], "queued");
        queued.push(id_of(&out, "delegate"));
    }
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": big('c'), "agent": FAST}),
        )
        .await;
    assert!(failed);
    assert_eq!(out["error"]["code"], "capacity_exceeded", "{out}");
    assert_eq!(out["error"]["retryable"], true);
    // So would a follow-up merged into a queued prompt (it grows it).
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate_message",
            json!({"delegate": queued[0], "message": "d".repeat(25_000)}),
        )
        .await;
    assert!(failed, "{out}");
    assert_eq!(out["error"]["code"], "capacity_exceeded");

    // As the queue drains the budget is free again.
    rig.release_turn(hog).await;
    for id in queued {
        rig.reported(root.id, id).await;
    }
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": big('e'), "agent": FAST}),
        )
        .await;
    assert!(!failed, "{out}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activation_pages_through_legacy_delegations_without_replaying_reports() {
    const N: usize = 600;
    let rig = rig(limits()).await;
    let mut root = rig.root(FAST).await;
    root.state = SessionState::Parked;
    root.project_id = None;
    root.worktree_id = None;
    let legacy = TempDir::new().unwrap();
    let paths = Paths::new(legacy.path());
    paths.create_private_dirs().unwrap();
    let store = fleet_store::Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();
    let now = fleet_core::Timestamp::now();
    let rec = |status: DelegationStatus, phase: DelegationPhase, notified: bool| Delegation {
        child: SessionId::new(),
        parent: root.id,
        root: root.id,
        depth: 1,
        generation: 1,
        status,
        description: "old".into(),
        created_at: now,
        updated_at: now,
        project: None,
        phase,
        tool_item: None,
        reason: None,
        results: Vec::new(),
        notified,
        waiting_on: None,
        silent: false,
    };
    let settled = || {
        let mut d = rec(DelegationStatus::Completed, DelegationPhase::Idle, false);
        d.push_result(fleet_core::model::DelegationResult {
            unconfirmed_children: Vec::new(),
            generation: 1,
            status: DelegationStatus::Completed,
            item: None,
            excerpt: String::new(),
            reason: None,
            finished_at: now,
        });
        d
    };
    let mut rows = vec![fleet_store::WriteCmd::UpsertSession(root.clone())];
    for _ in 0..N {
        let running = rec(DelegationStatus::Running, DelegationPhase::Running, true);
        for delegation in [running, settled()] {
            let mut session = root.clone();
            session.id = delegation.child;
            session.parent = Some(root.id);
            session.depth = 1;
            rows.push(fleet_store::WriteCmd::UpsertSession(session));
            rows.push(fleet_store::WriteCmd::UpsertDelegation(delegation));
        }
    }
    store
        .write(fleet_store::WriteCmd::Batch(rows))
        .await
        .unwrap();
    store.close().await.unwrap();
    rig.kernel.shutdown().await;

    let kernel = fleet_daemon::test_support::open(
        paths,
        DaemonConfig {
            limits: limits().into(),
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        drivers(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let count = |sql: &'static str| {
        let kernel = Arc::clone(&kernel);
        async move {
            kernel
                .deps
                .store
                .read(move |conn| {
                    conn.query_row(sql, [], |row| row.get::<_, i64>(0))
                        .map_err(fleet_store::StoreError::from)
                })
                .await
                .unwrap()
        }
    };
    assert_eq!(
        count("SELECT COUNT(*) FROM broker_delivery_generations WHERE state = 'active'").await,
        0,
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM broker_delivery_cutover_dispositions WHERE disposition = 'delivery_unknown'").await,
        i64::try_from(N).unwrap()
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM broker_delivery_generations").await,
        i64::try_from(2 * N).unwrap()
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM broker_delivery_generations WHERE report = 1").await,
        0
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM broker_delivery_inputs").await,
        0
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_in_plan_mode_reports_its_plan_and_keeps_no_approval() {
    let rig = rig(limits()).await;
    let root = rig.root("fake:chunks=2,plan=1").await;
    rig.send(
        root.id,
        &directive(
            "fleet_delegate",
            &json!({
                "prompt": "draft it\n!plan \"# Delegated plan\\n\\n1. Do it\"",
                "description": "planner",
                "permission_mode": "plan",
            }),
        ),
    )
    .await;
    let done = wait_for("the delegate's plan reported", || async {
        rig.delegations(root.id)
            .await
            .into_iter()
            .find(|d| d.status == DelegationStatus::Completed && d.notified)
    })
    .await;
    // The plan is the delegate's answer.
    assert_eq!(done.results[0].excerpt, "# Delegated plan\n\n1. Do it");
    let child = rig.session(done.child).await;
    assert_eq!(child.permission_mode, PermissionMode::Plan);
    // Nobody waits on the delegate for it: no approval, nothing remembered.
    wait_for("the delegate idle and nothing pending", || async {
        let detail = rig.kernel.sessions.detail(done.child).await.ok()?;
        (detail.pending_approvals.is_empty()
            && detail.session.pending_plan.is_none()
            && detail.session.state == SessionState::Idle)
            .then_some(())
    })
    .await;
}

// Spawns a Unix python3 mock Claude script with chmod 0o700.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claude_exit_plan_reports_for_a_delegate_but_asks_the_owner() {
    use fleet_core::event::Decision;
    use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = TempDir::new().unwrap();
    let binary = tmp.path().join("mock-claude");
    std::fs::write(
        &binary,
        r"#!/usr/bin/env python3
import json, sys
def send(**frame):
    print(json.dumps(frame), flush=True)
for line in sys.stdin:
    frame = json.loads(line)
    if frame['type'] == 'control_request':
        send(type='control_response', response=dict(subtype='success', request_id=frame['request_id'], response={}))
    elif frame['type'] == 'user':
        send(type='control_request', request_id='exit', request=dict(subtype='can_use_tool',
             tool_name='ExitPlanMode', input=dict(plan='# Proposal\n\n1. Review the changes.')))
    elif frame['type'] == 'control_response':
        reply = frame['response']['response']
        assert reply['behavior'] == 'deny' and reply['interrupt']
        send(type='result', subtype='error_during_execution', is_error=True, terminal_reason='aborted_tools')
",
    )
    .unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let driver = ClaudeDriver::new(ClaudeConfig::with_binary(binary), Supervisor::new());
    let rig = rig_in(
        DaemonConfig::default(),
        drivers().with(Arc::new(driver)),
        tmp,
    )
    .await;
    let root = rig.root(FAST).await;
    let (receipt, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"harness":"claude", "permission_mode":"plan", "prompt":"plan the review"}),
        )
        .await;
    assert!(!failed, "{receipt}");
    let child = id_of(&receipt, "delegate");
    let done = rig.reported(root.id, child).await;
    assert_eq!(done.status, DelegationStatus::Completed, "{done:?}");
    let plan = "# Proposal\n\n1. Review the changes.";
    assert_eq!(done.results[0].excerpt, plan);
    let (output, failed) = rig
        .host_call(root.id, "fleet_delegate_output", json!({"delegate":child}))
        .await;
    assert!(!failed, "{output}");
    assert_eq!(output["answer"]["text"], plan);
    rig.wait_idle(child).await;
    let detail = rig.kernel.sessions.detail(child).await.unwrap();
    assert_eq!(detail.session.permission_mode, PermissionMode::Plan);
    assert!(detail.pending_approvals.is_empty());
    assert!(detail.session.pending_plan.is_none());

    let sessions = &rig.kernel.sessions;
    let mut request = create(FAST, rig.worktree);
    request.harness = HarnessRef::new(HarnessKind::Claude);
    request.permission_mode = Some(PermissionMode::Plan);
    let owner = sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let turn = rig.send(owner.id, "plan the review").await;
    let detail = wait_for("owner approval", || async {
        let detail = sessions.detail(owner.id).await.ok()?;
        (detail.session.state == SessionState::AwaitingApproval { turn }).then_some(detail)
    })
    .await;
    let [approval] = &detail.pending_approvals[..] else {
        panic!("expected one owner approval");
    };
    assert!(
        matches!(&approval.subject, ApprovalSubject::Tool { name, input, .. }
            if name == "ExitPlanMode" && input["plan"] == plan)
    );
    sessions
        .respond(owner.id, approval.id, Decision::Cancelled)
        .await
        .unwrap();
    wait::turn_ended(&rig.kernel, owner.id, turn).await;
    rig.kernel.shutdown().await;
}

/// A delegate that asks to leave plan mode the way Claude does (a blocking
/// `ExitPlanMode` tool permission) is told no and to finish with its answer:
/// no person watches a delegate, so the request would wait forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_asking_to_exit_plan_mode_is_denied_and_finishes() {
    let rig = rig(limits()).await;
    let root = rig.root("fake:chunks=2,plan=1").await;
    rig.send(
        root.id,
        &directive(
            "fleet_delegate",
            &json!({
                "prompt": "review it\n!exit-plan",
                "description": "reviewer",
                "permission_mode": "plan",
            }),
        ),
    )
    .await;
    let done = wait_for("the delegate finished", || async {
        rig.delegations(root.id)
            .await
            .into_iter()
            .find(|d| d.status == DelegationStatus::Completed && d.notified)
    })
    .await;
    let excerpt = &done.results[0].excerpt;
    assert!(
        excerpt.contains("[exit-plan -> deny: ") && excerpt.contains("final answer"),
        "denied with a message: {excerpt}"
    );
    let detail = rig
        .kernel
        .sessions
        .detail(done.child)
        .await
        .expect("detail");
    assert!(detail.pending_approvals.is_empty());
    assert_eq!(detail.session.permission_mode, PermissionMode::Plan);
}

/// A top-level session still asks its person to leave plan mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_top_level_session_asking_to_exit_plan_mode_waits_for_its_person() {
    let rig = rig(limits()).await;
    let root = rig.root("fake:chunks=2,plan=1").await;
    rig.send(root.id, "plan it\n!exit-plan").await;
    let detail = wait_for("the request listed", || async {
        let detail = rig.kernel.sessions.detail(root.id).await.ok()?;
        matches!(detail.session.state, SessionState::AwaitingApproval { .. }).then_some(detail)
    })
    .await;
    assert!(matches!(
        &detail.pending_approvals[..],
        [r] if matches!(&r.subject, ApprovalSubject::Tool { name, .. } if name == "ExitPlanMode")
    ));
}

/// A delegate whose turn fails (a provider error, not a launch failure) says
/// why to everything that asks after the fact: its record, the parent's
/// completion notice and `fleet_delegate_output`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_whose_turn_fails_tells_its_parent_why() {
    let rig = rig(limits()).await;
    let events = Events::start(&rig.kernel);
    let root = rig.root(FAST).await;
    let foreign = SessionId::new();
    let printed = format!("{foreign}.{}", "a".repeat(64));
    let reason = format!("{foreign}.[redacted]");
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": format!("go\n!fail {printed}"), "agent": FAST,
                   "description": "doomed"}),
        )
        .await;
    assert!(!failed, "{out}");
    let child = id_of(&out, "delegate");
    let d = rig.reported(root.id, child).await;
    assert_eq!(d.status, DelegationStatus::Failed);
    assert_eq!(d.reason.as_deref(), Some(reason.as_str()));

    let text = wait_for("the failure's notice turn", || async {
        if events.notice_turns(root.id).is_empty() {
            return None;
        }
        let text = rig.user_texts(root.id).await.join("\n");
        text.contains("doomed").then_some(text)
    })
    .await;
    assert!(
        text.contains(&format!("finished: failed ({reason})")),
        "{text}"
    );
    let (out, _) = rig
        .host_call(root.id, "fleet_delegate_output", json!({"delegate": child}))
        .await;
    assert_eq!(out["result_status"], "failed", "{out}");
    assert_eq!(out["reason"], reason);

    // And the child's own session, for anyone who looks there.
    let row = rig.session(child).await;
    assert!(matches!(
        row.last_turn.map(|l| l.outcome),
        Some(fleet_core::event::TurnOutcome::Failed { message, .. }) if message == reason
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn base_branch_tools_bind_scope_and_require_explicit_clear() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (read, failed) = rig
        .host_call(root.id, "fleet_get_base_branch", json!({}))
        .await;
    assert!(!failed, "{read}");
    assert_eq!(read["worktree"], rig.worktree.to_string());
    assert!(read.get("base_branch").is_some());
    assert!(read.get("effective_base").is_some());
    for (tool, args) in [
        (
            "fleet_get_base_branch",
            json!({"worktree": fleet_core::WorktreeId::new()}),
        ),
        (
            "fleet_get_base_branch",
            json!({"session": SessionId::new()}),
        ),
        (
            "fleet_set_base_branch",
            json!({"base_branch": "main", "worktree": fleet_core::WorktreeId::new()}),
        ),
        (
            "fleet_set_base_branch",
            json!({"base_branch": "main", "session": SessionId::new()}),
        ),
        ("fleet_set_base_branch", json!({})),
        ("fleet_set_base_branch", json!({"base_branch": null})),
        ("fleet_set_base_branch", json!({"base_branch": ""})),
        (
            "fleet_set_base_branch",
            json!({"base_branch": "main", "clear": true}),
        ),
    ] {
        let (out, failed) = rig.host_call(root.id, tool, args.clone()).await;
        assert!(failed, "{tool} {args}: {out}");
        assert_eq!(out["error"]["code"], "invalid_request", "{out}");
    }
    let (set, failed) = rig
        .host_call(
            root.id,
            "fleet_set_base_branch",
            json!({"base_branch": "main"}),
        )
        .await;
    assert!(!failed, "{set}");
    assert!(
        set["base_branch"].is_null(),
        "the project default clears the override: {set}"
    );
    let (cleared, failed) = rig
        .host_call(root.id, "fleet_set_base_branch", json!({"clear": true}))
        .await;
    assert!(!failed, "{cleared}");
    assert!(cleared["base_branch"].is_null());
    let mut unbound = create(FAST, rig.worktree);
    unbound.worktree = None;
    unbound.cwd = Some(rig.source.clone());
    let unbound = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), unbound)
        .await
        .unwrap();
    for (tool, args) in [
        ("fleet_get_base_branch", json!({})),
        ("fleet_set_base_branch", json!({"clear": true})),
    ] {
        let (out, failed) = rig.host_call(unbound.id, tool, args).await;
        assert!(failed, "{out}");
        assert_eq!(out["error"]["code"], "invalid_request");
        assert!(
            out["error"]["message"]
                .as_str()
                .unwrap()
                .contains("no worktree")
        );
    }
    rig.kernel.sessions.stop(root.id).await.unwrap();
    let (out, failed) = rig
        .host_call(
            root.id,
            "fleet_set_base_branch",
            json!({"base_branch": "main"}),
        )
        .await;
    assert!(failed, "{out}");
    assert_eq!(out["error"]["code"], "parent_unavailable");
}

// ---- usage limits ---------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegation_run_that_fails_on_a_usage_limit_gets_no_scheduled_resume() {
    let rig = rig_with(DaemonConfig {
        limits: limits().into(),
        fetch_interval: Duration::from_hours(24),
        delegate_retries: true,
        ..DaemonConfig::default()
    })
    .await;
    let reset = fleet_core::Timestamp::now().as_millis() / 1000 + 3600;
    let marker = "Usage-limit stop detected from assistant text";
    let quota = format!("!limit 100 {reset}\n!fail {marker}");
    for (prompt, reason) in [
        ("!limit 100\n!fail limit", "limit"),
        ("!fail-retry 429", "429"),
        (quota.as_str(), marker),
    ] {
        let root = rig.root("fake").await;
        rig.send(
            root.id,
            &directive(
                "fleet_delegate",
                &json!({"prompt": prompt, "description": "limited"}),
            ),
        )
        .await;
        let child = wait_for("the delegation exists", || async {
            rig.delegations(root.id)
                .await
                .into_iter()
                .next()
                .map(|record| record.child)
        })
        .await;
        let failure = wait_for("the delegate's turn failed", || async {
            let row = rig.kernel.sessions.get(child).await.ok()?;
            match row.last_turn?.outcome {
                TurnOutcome::Failed { message, .. } => Some(message),
                _ => None,
            }
        })
        .await;
        if reason == marker {
            crate::scheduled_sends::assert_provider_reset(&rig.kernel, child, reset).await;
        } else {
            assert_eq!(failure, reason);
        }
        if reason == "limit" {
            assert_eq!(
                rig.reported(root.id, child).await.status,
                DelegationStatus::Failed
            );
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let resumes = rig
            .kernel
            .scheduled
            .list(
                Some(child),
                Vec::new(),
                fleet_protocol::PageRequest::default(),
            )
            .await
            .unwrap()
            .items;
        assert!(resumes.is_empty(), "{prompt}: {resumes:?}");
    }
}

/// A parent's message steered into its busy delegate is the agent's, not the
/// person's: the delegate's open question stays open for the person
///.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_steered_into_a_delegate_leaves_its_open_question() {
    const ASK_ASYNC: &str = r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "text"}, "required": true}]"#;
    let rig = rig(limits()).await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child_row) = rig
        .delegate_row(
            parent.id,
            json!({
                "prompt": format!("ask first\n!ask-async {ASK_ASYNC}\n!ask {GATE}"),
                "agent": "fake:steer=1",
                "model": "fake-fast",
                "permission_mode": "full_access",
            }),
        )
        .await;
    let child = child_row.id;
    let pending = || async {
        rig.kernel
            .sessions
            .detail(child)
            .await
            .unwrap()
            .pending_approvals
    };
    wait_for("both questions open", || async {
        (pending().await.len() == 2).then_some(())
    })
    .await;
    let (steered, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "a note from the parent", "operation": "steer"}),
        )
        .await;
    assert!(!failed, "{steered}");
    assert_eq!(steered["delivery"], "steered", "{steered}");
    // The actor settles a person's steer before it answers; nothing was
    // settled for this one.
    assert_eq!(pending().await.len(), 2, "the open question stays open");
    rig.kernel.shutdown().await;
}

/// A follow-up's own guard is one of the last checks, after every
/// preparation wait: a parent narrowed right before those checks (here
/// paused there) refuses its follow-up, which is never sent
///.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followup_whose_parent_is_narrowed_before_the_last_checks_is_refused() {
    let rig = rig(limits()).await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child) = rig
        .delegate_row(
            parent.id,
            json!({"prompt": "first run", "permission_mode": "full_access", "agent": FAST}),
        )
        .await;
    wait_for("the first run ends", || async {
        let rec = rig.delegation(parent.id, child.id).await;
        rec.status.is_terminal().then_some(())
    })
    .await;
    rig.wait_idle(child.id).await;
    let (reached, release) = rig.kernel.sessions.turn_checks_pause().arm(child.id);
    let (out, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({"delegate": child.id, "message": "narrowed followup"}),
        )
        .await;
    assert!(!failed, "{out}");
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .expect("the follow-up reached its last checks")
        .unwrap();
    rig.kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    release.send(()).unwrap();
    wait_for("the follow-up settles", || async {
        let rec = rig.delegation(parent.id, child.id).await;
        (rec.status.is_terminal() && rec.generation == 2).then_some(())
    })
    .await;
    let texts = rig.user_texts(child.id).await;
    assert!(
        !texts.iter().any(|t| t.contains("narrowed followup")),
        "{texts:?}"
    );
    rig.kernel.shutdown().await;
}

/// A verdict reached early can age while the other last checks run: here the
/// follow-up's own guard and its rider's guard (a sibling's mail held for
/// the parked delegate) have both passed, and the parent is narrowed before
/// the authority generation is compared. The checks run again, and the
/// narrowed parent's follow-up is refused, never sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_verdict_that_aged_during_the_last_checks_is_checked_again() {
    let rig = rig(limits()).await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child) = rig
        .delegate_row(
            parent.id,
            json!({"prompt": "first run", "permission_mode": "full_access", "agent": FAST}),
        )
        .await;
    let (_, sibling) = rig
        .delegate_row(
            parent.id,
            json!({"prompt": "a sibling", "permission_mode": "full_access", "agent": FAST}),
        )
        .await;
    for id in [child.id, sibling.id] {
        wait_for("the first run ends", || async {
            let rec = rig.delegation(parent.id, id).await;
            rec.status.is_terminal().then_some(())
        })
        .await;
        rig.wait_idle(id).await;
    }
    rig.kernel.sessions.park(child.id).await.unwrap();
    let (out, failed) = rig
        .host_call(
            sibling.id,
            "fleet_send_message",
            json!({"to": child.id, "message": "sibling mail"}),
        )
        .await;
    assert!(!failed, "{out}");
    let (reached, release) = rig.kernel.sessions.verdicts_pause().arm(child.id);
    let (out, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({"delegate": child.id, "message": "aged followup"}),
        )
        .await;
    assert!(!failed, "{out}");
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .expect("the last checks passed")
        .unwrap();
    rig.kernel
        .sessions
        .update_settings(
            parent.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    release.send(()).unwrap();
    wait_for("the follow-up settles", || async {
        let rec = rig.delegation(parent.id, child.id).await;
        (rec.status.is_terminal() && rec.generation == 2).then_some(())
    })
    .await;
    let texts = rig.user_texts(child.id).await;
    assert!(
        !texts.iter().any(|t| t.contains("aged followup")),
        "{texts:?}"
    );
    rig.kernel.shutdown().await;
}

/// A floor lowered after a guarded turn's last checks, before the harness
/// adapter commits it, refuses that dispatch (the authority epoch), and nothing is sent. Then the actor runs the last checks
/// again: lowering an unrelated session refuses nothing for good, and the
/// follow-up is delivered; lowering the parent refuses it, and it is never
/// sent.
async fn followup_across_a_lowering_at_dispatch(lower_the_parent: bool) -> Vec<String> {
    let rig = rig(limits()).await;
    let parent = rig.root_with_mode(PermissionMode::FullAccess).await;
    let bystander = rig.root_with_mode(PermissionMode::FullAccess).await;
    let (_, child) = rig
        .delegate_row(
            parent.id,
            json!({"prompt": "first run", "permission_mode": "full_access", "agent": FAST}),
        )
        .await;
    wait_for("the first run ends", || async {
        let rec = rig.delegation(parent.id, child.id).await;
        rec.status.is_terminal().then_some(())
    })
    .await;
    rig.wait_idle(child.id).await;
    let (reached, release) = rig.kernel.sessions.dispatch_pause().arm(child.id);
    let (out, failed) = rig
        .host_call(
            parent.id,
            "fleet_delegate_message",
            json!({"delegate": child.id, "message": "late followup"}),
        )
        .await;
    assert!(!failed, "{out}");
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .expect("the follow-up passed its last checks")
        .unwrap();
    let lowered = if lower_the_parent {
        parent.id
    } else {
        bystander.id
    };
    rig.kernel
        .sessions
        .update_settings(
            lowered,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    release.send(()).unwrap();
    wait_for("the follow-up settles", || async {
        let rec = rig.delegation(parent.id, child.id).await;
        (rec.status.is_terminal() && rec.generation == 2).then_some(())
    })
    .await;
    let texts = rig.user_texts(child.id).await;
    rig.kernel.shutdown().await;
    texts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_lowered_at_dispatch_delays_a_followup_without_losing_it() {
    let texts = followup_across_a_lowering_at_dispatch(false).await;
    assert!(
        texts.iter().any(|t| t.contains("late followup")),
        "delivered after the rerun: {texts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_lowered_at_dispatch_refuses_its_followup() {
    let texts = followup_across_a_lowering_at_dispatch(true).await;
    assert!(
        !texts.iter().any(|t| t.contains("late followup")),
        "{texts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn token_usage_is_durable_and_limited_to_the_callers_project_or_tree() {
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let peer = rig.root(FAST).await;
    let turn = rig.run(root.id, "count this turn").await;
    let id = root.id;
    let mut row = rig
        .kernel
        .deps
        .store
        .read(move |c| fleet_store::turns::get(c, id, turn))
        .await
        .unwrap()
        .unwrap();
    row.token_usage = Some(Box::new(fleet_core::usage::TokenUsage {
        input_tokens: Some(10),
        output_tokens: Some(2),
        model: Some("measured-model".into()),
        effort: Some("high".into()),
        ..fleet_core::usage::TokenUsage::default()
    }));
    row.outcome = Some(TurnOutcome::Failed {
        message: "synthetic failure".into(),
        retryable: true,
    });
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertTurn(row))
        .await
        .unwrap();
    let (mut own, failed) = rig
        .host_call(root.id, "fleet_session_usage", json!({}))
        .await;
    assert!(!failed, "{own}");
    assert_eq!(own["total"]["input_tokens"], 10);
    assert_eq!(own["total"]["cache_write_tokens"], Value::Null);
    assert_eq!(own["total"]["model"], "measured-model");
    assert_eq!(own["reported_turns"], 1);
    assert_eq!(own["turns"]["items"][0]["turn"], json!(turn));
    let (peer_read, failed) = rig
        .host_call(peer.id, "fleet_session_usage", json!({"session": root.id}))
        .await;
    assert!(!failed, "{peer_read}");
    // A peer reads the same report without the failure text.
    let message = &mut own["turns"]["items"][0]["outcome"]["message"];
    assert_eq!(message.take(), "synthetic failure");
    *message = json!("");
    assert_eq!(peer_read, own);
    let outside = tempfile::tempdir().unwrap();
    let mut request = create(FAST, rig.worktree);
    request.worktree = None;
    request.cwd = Some(outside.path().to_owned());
    let unrelated = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    assert!(unrelated.project_id.is_none());
    let (denied, failed) = rig
        .host_call(
            root.id,
            "fleet_session_usage",
            json!({"session": unrelated.id}),
        )
        .await;
    assert!(failed, "{denied}");
    assert_eq!(denied["error"]["code"], "parent_unavailable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_resume_waits_for_the_worktree_index_and_honors_cancel() {
    use fleet_core::model::{InterruptionCause, OnRestart};
    use fleet_protocol::ErrorCode::Unavailable;
    use fleet_protocol::request::RequestBody;
    use fleet_protocol::response::{InterruptedOutcome, ResponseBody};

    let rig = rig(limits()).await;
    let host = rig.root(FAST).await.id;
    let (_, child) = rig.delegate_row(host, json!({"prompt": "x"})).await;
    rig.reported(host, child.id).await;
    let root = rig.root(FAST).await;
    rig.kernel
        .deps
        .on_restart
        .set(Some(OnRestart::Manual))
        .await
        .unwrap();
    rig.send(root.id, &held_prompt("hold")).await;
    rig.held_question(root.id).await;
    rig.kernel.shutdown().await;
    drop(rig.kernel);
    let config = || DaemonConfig {
        limits: limits().into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };

    // One project that does not decode: this start cannot load any worktree.
    let sql = |sql| {
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        db.execute_batch(sql).unwrap();
    };
    sql(
        "INSERT INTO projects (id, slug, name, data, created_at) VALUES (x'00', 'bad', '', '{}', 0)",
    );
    let kernel = Kernel::open(
        Paths::new(&rig.home),
        config(),
        drivers(),
        Supervisor::new(),
    );
    let kernel = kernel.await.unwrap();
    let stopped = kernel.sessions.get(root.id).await.unwrap().interrupted;
    assert!(stopped.is_some());
    let refused = wait_for("the end of the failed load", || async {
        let ctx = RequestCtx::internal();
        let sent = kernel
            .sessions
            .send_turn(&ctx, root.id, TurnInput::text("hi"));
        sent.await
            .err()
            .filter(|error| error.retry_after_ms.is_none())
    })
    .await;
    let kept = kernel.sessions.get(root.id).await.unwrap().interrupted;
    assert_eq!(kept, stopped, "the cut turn is still to be continued");
    assert_eq!(refused.code, Unavailable, "{refused}");
    let (id, worktrees) = (rig.worktree, &kernel.worktrees);
    let refused = worktrees.remove(id, false).await.unwrap_err();
    assert_eq!(refused.code, Unavailable, "remove: {refused}");
    let refused = worktrees.recycle(id, true, false).await.unwrap_err();
    assert_eq!(refused.code, Unavailable, "recycle: {refused}");
    let refused = worktrees.detach(id, false).await.unwrap_err();
    assert_eq!(refused.code, Unavailable, "detach: {refused}");
    kernel.shutdown().await;
    drop(kernel);
    sql("DELETE FROM projects WHERE slug = 'bad'");

    let wait_entered = Arc::new(tokio::sync::Notify::new());
    let kernel = Kernel::open_with_deferred_worktrees(
        Paths::new(&rig.home),
        config(),
        drivers(),
        Supervisor::new(),
        Arc::clone(&wait_entered),
    )
    .await
    .unwrap();
    let parked = kernel.sessions.get(root.id).await.unwrap();
    let stop = parked.interrupted.as_deref().expect("persisted shutdown");
    assert_eq!(stop.cause, InterruptionCause::Shutdown);
    assert!(stop.mid_turn);
    let worktree = rig.worktree;
    assert!(
        kernel
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, worktree))
            .await
            .unwrap()
            .is_some()
    );
    let ctx = RequestCtx::internal();
    let send = |id| kernel.sessions.send_turn(&ctx, id, TurnInput::text("hi"));
    let refused = send(root.id).await.unwrap_err();
    assert_eq!(refused.code, Unavailable, "{refused}");
    assert!(refused.not_sent && refused.retry_after_ms.is_some());
    // The refused send keeps the mark: the recovery below continues the turn.
    let kept = kernel.sessions.get(root.id).await.unwrap();
    assert_eq!(kept.interrupted, parked.interrupted);
    let (id, force) = (worktree, true);
    let removal = kernel.handle(&ctx, RequestBody::RemoveWorktree { id, force });
    assert_eq!(removal.await.unwrap_err().code, Unavailable);
    // A parent outside the worktrees opens; its follow-up waits for the load.
    let mut row = kernel.sessions.get(host).await.unwrap();
    row.worktree_id = None;
    row.cwd.clone_from(&rig.home);
    let write = fleet_store::WriteCmd::UpsertSession(row);
    kernel.deps.store.write(write).await.unwrap();
    send(host).await.unwrap();
    let args = json!({"delegate": child.id, "message": "again"});
    let tools = kernel.broker.tool_host(host);
    let from = fleet_harness::ToolCallCtx::default();
    let out = tools.call(from, "fleet_delegate_message", args).await;
    assert!(!out.is_error, "{}", out.text);
    let waits = tokio::time::timeout(WAIT, wait_entered.notified()).await;
    waits.expect("the follow-up waits for the worktree index");

    for cancel in [true, false] {
        let ctx = RequestCtx::internal();
        let request = kernel.handle(
            &ctx,
            RequestBody::ResumeInterrupted {
                sessions: vec![root.id],
                all: false,
                continue_turns: true,
                cause: Some(InterruptionCause::Shutdown),
            },
        );
        tokio::pin!(request);
        tokio::time::timeout(WAIT, async {
            tokio::select! {
                early = &mut request => panic!("resume finished before worktree startup: {early:?}"),
                () = wait_entered.notified() => (),
            }
        })
        .await
        .expect("resume waits for the worktree index");

        if cancel {
            ctx.cancel.cancel();
        } else {
            kernel.worktrees.start();
        }
        let response = tokio::time::timeout(WAIT, request).await.unwrap().unwrap();
        let ResponseBody::InterruptedOutcome(outcome) = response else {
            panic!("unexpected response: {response:?}");
        };
        if cancel {
            assert_eq!(outcome, InterruptedOutcome::default());
            assert!(!kernel.sessions.is_live(root.id));
            let after_cancel = kernel.sessions.get(root.id).await.unwrap();
            assert_eq!(after_cancel.state, parked.state);
            assert_eq!(after_cancel.interrupted, parked.interrupted);
        } else {
            assert_eq!(outcome.resumed, [root.id], "{outcome:?}");
            assert_eq!(outcome.continued, [root.id], "{outcome:?}");
            assert!(outcome.failed.is_empty(), "{outcome:?}");
        }
    }
    wait_for("the follow-up ran after the load", || async {
        let page = kernel.broker.list(host, PageRequest::default()).await;
        let d = page.unwrap().items.remove(0);
        (d.generation == 2 && d.status == DelegationStatus::Completed).then_some(())
    })
    .await;
    kernel.shutdown().await;
}

/// The clock stands while the store reads. So the first read has failed at
/// 0.5 s, and the second one comes at 1 s.
#[tokio::test]
async fn a_start_loads_the_worktrees_again_after_a_store_error() {
    use fleet_core::model::{InterruptionCause, OnRestart};
    use fleet_protocol::ErrorCode::Unavailable;
    use fleet_protocol::request::RequestBody;
    use fleet_protocol::response::ResponseBody;

    let rig = rig(limits()).await;
    let root = rig.root(FAST).await.id;
    // The same checkout, but known only by its folder.
    let mut request = create(FAST, rig.worktree);
    request.worktree = None;
    let checkout = rig.kernel.worktrees.get(rig.worktree).await.unwrap();
    request.cwd = Some(checkout.path);
    let ctx = RequestCtx::internal();
    let folder = rig.kernel.sessions.create(&ctx, request).await.unwrap().id;
    let on_restart = &rig.kernel.deps.on_restart;
    on_restart.set(Some(OnRestart::Manual)).await.unwrap();
    for session in [root, folder] {
        rig.send(session, &held_prompt("hold")).await;
        rig.held_question(session).await;
    }
    rig.kernel.shutdown().await;
    drop(rig.kernel);
    let sql = |sql| {
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        db.execute_batch(sql).unwrap();
    };
    let lose = "ALTER TABLE worktree_groups RENAME TO kept";
    let find = "ALTER TABLE kept RENAME TO worktree_groups";
    let damage = "INSERT INTO projects (id, slug, name, data, created_at) VALUES (x'00', 'bad', '', '{}', 0)";
    let mend = "DELETE FROM projects WHERE slug = 'bad'";
    for (case, harm, repair, pauses) in [
        ("a stop", "", "", 0),
        ("an error that stays", lose, find, 15),
        ("a damaged row", damage, mend, 0),
        ("an error that passes", lose, find, 1),
    ] {
        let kernel = Kernel::open_with_deferred_worktrees(
            Paths::new(&rig.home),
            DaemonConfig {
                limits: limits().into(),
                fetch_interval: Duration::from_hours(24),
                ..DaemonConfig::default()
            },
            drivers(),
            Supervisor::new(),
            Arc::default(),
        );
        let kernel = kernel.await.unwrap();
        let leftover = kernel.deps.paths.run_dir.join("watch-probe/gone");
        std::fs::create_dir_all(&leftover).unwrap();
        sql(harm);
        tokio::time::pause();
        let start = tokio::time::Instant::now();
        if case == "a stop" {
            // Before the start, so the answer of the first read always comes after the stop.
            kernel.deps.shutdown.cancel();
        }
        kernel.worktrees.start();
        tokio::time::sleep(Duration::from_millis(500)).await;
        tokio::time::resume();
        if case == "a stop" {
            let known = kernel.worktrees.lease(rig.worktree);
            assert!(known.is_err(), "a stop: the list was filled");
            assert!(leftover.exists(), "a stop: the folders were cleaned");
            kernel.shutdown().await;
            continue;
        }
        let ctx = RequestCtx::internal();
        let sent = kernel.sessions.send_turn(&ctx, root, TurnInput::text("hi"));
        let refused = sent.await.unwrap_err();
        assert_eq!(refused.code, Unavailable, "{case}: {refused}");
        assert_eq!(
            refused.retry_after_ms.is_some(),
            pauses > 0,
            "{case}: {refused}"
        );
        let passes = pauses == 1;
        if passes {
            sql(repair);
        }
        tokio::time::pause();
        // It waits for the load and changes nothing.
        let known = kernel.worktrees.recycle(rig.worktree, false, false);
        let known = tokio::time::timeout(Duration::from_mins(1), known).await;
        tokio::time::resume();
        let known = known.unwrap_or_else(|_| panic!("{case}: the load does not end"));
        assert!(start.elapsed().as_secs() >= pauses, "{case}");
        if passes {
            assert_eq!(known.unwrap().worktree.id, rig.worktree);
            let resume = RequestBody::ResumeInterrupted {
                sessions: vec![root, folder],
                all: false,
                continue_turns: true,
                cause: Some(InterruptionCause::Shutdown),
            };
            let resumed = kernel.handle(&ctx, resume).await.unwrap();
            let ResponseBody::InterruptedOutcome(outcome) = resumed else {
                panic!("unexpected response: {resumed:?}");
            };
            assert_eq!(outcome.continued.len(), 2, "{outcome:?}");
        } else {
            let sent = kernel
                .sessions
                .send_turn(&ctx, folder, TurnInput::text("hi"));
            let sent = sent.await.unwrap_err();
            let row = kernel.sessions.get(folder).await.unwrap();
            assert!(
                row.interrupted.is_some(),
                "{case}: the folder's cut turn is lost"
            );
            let known = known.unwrap_err();
            assert_eq!(known.code, Unavailable, "{case}: {known}");
            assert!(known.message.contains("restarts Fleet"), "{case}: {known}");
            assert_eq!(sent.code, Unavailable, "{case}: {sent}");
            crate::assert_msg(&sent.message, "restarts Fleet", "Restart Fleet");
        }
        kernel.shutdown().await;
        drop(kernel);
        if !passes {
            sql(repair);
        }
    }
}

/// A restart continuation is fleet's text: recorded as such even when a
/// held delegate report leads it (the report keeps its own origin), never
/// as the person's words.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_continuation_with_a_held_report_is_recorded_as_fleet_text() {
    use crate::send_records::{has, parts, wait_sent};
    use fleet_core::handoff::InputOrigin::{Fleet, Report};
    let rig = rig(limits()).await;
    let root = rig.root(FAST).await;
    let (out, _) = rig
        .host_call(
            root.id,
            "fleet_delegate",
            json!({"prompt": "slow", "agent": VERY_SLOW}),
        )
        .await;
    let child = id_of(&out, "delegate");
    wait_for_with_state(
        "child running",
        || async {
            rig.kernel
                .sessions
                .get(child)
                .await
                .is_ok_and(|session| matches!(session.state, SessionState::Running { .. }))
                .then_some(())
        },
        || async {
            format!(
                "child={}; root={}",
                session_snapshot(rig.kernel.sessions.get(child).await.ok()),
                session_snapshot(rig.kernel.sessions.get(root.id).await.ok())
            )
        },
    )
    .await;
    rig.kernel
        .deps
        .on_restart
        .set(Some(fleet_core::model::OnRestart::Manual))
        .await
        .unwrap();
    // The root is mid-turn when the daemon goes down.
    rig.send(root.id, &held_prompt("hold")).await;
    let _question = wait_for_with_state(
        "root held at its question",
        || async {
            rig.kernel
                .sessions
                .detail(root.id)
                .await
                .ok()?
                .pending_approvals
                .into_iter()
                .next()
        },
        || async {
            let root_detail = rig.kernel.sessions.detail(root.id).await.ok();
            format!(
                "root={}; pending_approvals={}; child={}",
                session_snapshot(rig.kernel.sessions.get(root.id).await.ok()),
                root_detail
                    .as_ref()
                    .map_or(0, |detail| detail.pending_approvals.len()),
                session_snapshot(rig.kernel.sessions.get(child).await.ok())
            )
        },
    )
    .await;
    rig.kernel.shutdown().await;
    drop(rig.kernel);

    let kernel = fleet_daemon::test_support::open(
        Paths::new(&rig.home),
        DaemonConfig {
            limits: limits().into(),
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        drivers(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    kernel.start_restart_recovery();
    wait_for("the root worktree is ready to lease", || async {
        kernel.worktrees.lease(rig.worktree).is_ok().then_some(())
    })
    .await;
    let resumed = kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::request::RequestBody::ResumeInterrupted {
                sessions: vec![root.id],
                all: false,
                continue_turns: true,
                cause: None,
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(
            resumed,
            fleet_protocol::response::ResponseBody::InterruptedOutcome(ref o)
                if o.continued.contains(&root.id)
        ),
        "{resumed:?}"
    );
    let sent = wait_sent(&kernel.deps.store, root.id, |s| has(s, Fleet)).await;
    let sent_parts = parts(std::slice::from_ref(sent.last().unwrap()));
    let expected_parts = [(Report, None), (Fleet, None)];
    let diagnostic = if sent_parts == expected_parts {
        String::new()
    } else {
        let send_snapshot = sent_snapshot(&sent);
        diagnostic_state_within(Duration::from_secs(5), || async {
            format!(
                "send={send_snapshot}; root={}; child={}",
                session_snapshot(kernel.sessions.get(root.id).await.ok()),
                session_snapshot(kernel.sessions.get(child).await.ok())
            )
        })
        .await
    };
    assert_eq!(sent_parts, expected_parts, "{diagnostic}");
    kernel.shutdown().await;
}
