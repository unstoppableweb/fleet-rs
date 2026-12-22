//! A session's model, reasoning effort and permission mode (ARCHITECTURE
//! section 7, "Model and effort"): chosen at creation, changed later through
//! `update_session_settings`, and handed to the harness — a model or effort
//! right before the next turn, a permission mode at once — in place when the
//! harness can and by restart + resume when it cannot. A recording wrapper
//! around the fake harness shows exactly what the harness was opened with,
//! switched to and when.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::wait;

use wait::turn_ended;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::capabilities::ModelInfo;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
};
use fleet_core::event::{EventKind, Provenance, TurnInput, TurnOutcome};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
};
use fleet_core::{Capabilities, Change, EndpointId, RequestId, SessionId, TurnId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::ResponseBody;
use parking_lot::Mutex;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
const RESTART: &str = "fake:restart_settings=1";

/// One thing the harness was told, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Told {
    Open {
        model: Option<String>,
        effort: Option<String>,
        resumed: bool,
    },
    SetModel(String),
    SetEffort(Option<String>),
    Turn,
}

/// One permission-mode thing the harness was told, in order (kept apart from
/// [`Told`] so the model/effort sequences stay as they are).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModeTold {
    Open {
        mode: PermissionMode,
        resumed: bool,
    },
    /// A switch, and whether the harness took it.
    Set {
        mode: PermissionMode,
        ok: bool,
    },
}

#[derive(Debug, Default)]
struct LogData {
    told: Vec<Told>,
    modes: Vec<ModeTold>,
    speeds: Vec<fleet_core::SessionSpeed>,
    hide_ultrafast: bool,
    sinks: BTreeMap<SessionId, EventSink>,
    held: BTreeSet<SessionId>,
    catalog_gate: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
}

#[derive(Debug, Clone, Default)]
struct Log(Arc<Mutex<LogData>>);

impl Log {
    fn gate_catalog(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, wait) = tokio::sync::oneshot::channel();
        let (release, blocked) = tokio::sync::oneshot::channel();
        self.0.lock().catalog_gate = Some((entered, blocked));
        (wait, release)
    }

    fn hold_next_turn(&self, session: SessionId) {
        self.0.lock().held.insert(session);
    }

    fn take_held(&self, session: SessionId) -> Option<EventSink> {
        let mut log = self.0.lock();
        log.held
            .remove(&session)
            .then(|| log.sinks[&session].clone())
    }

    fn sink(&self, session: SessionId) -> EventSink {
        self.0.lock().sinks[&session].clone()
    }

    fn modes(&self) -> Vec<ModeTold> {
        self.0.lock().modes.clone()
    }
    fn push_mode(&self, told: ModeTold) {
        self.0.lock().modes.push(told);
    }
    fn all(&self) -> Vec<Told> {
        self.0.lock().told.clone()
    }
    fn opens(&self) -> usize {
        self.all()
            .iter()
            .filter(|t| matches!(t, Told::Open { .. }))
            .count()
    }
    fn push(&self, told: Told) {
        self.0.lock().told.push(told);
    }
}

/// What the recording harness claims to be.
#[derive(Clone, Copy)]
struct Traits {
    speed: bool,
    /// Whether the harness can choose a reasoning effort at all.
    effort: bool,
    /// Whether a session can be parked and resumed.
    resume: bool,
    /// A fixed list of accepted efforts, whatever the model.
    fixed: &'static [&'static str],
    /// Whether resuming without a model or effort keeps the old ones.
    keeps: bool,
    /// The permission modes offered.
    modes: &'static [PermissionMode],
    /// How `set_permission_mode` answers.
    switch: Switch,
}

/// How the recording harness answers a permission-mode switch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Switch {
    /// Like the fake (and the real harnesses): in place, except into full
    /// access on a session not opened in it.
    Fake,
    /// Never in place (an ACP agent without modes).
    Unsupported,
    /// Fails outright.
    Fails,
}

const ALL_MODES: &[PermissionMode] = &[
    PermissionMode::Ask,
    PermissionMode::AcceptEdits,
    PermissionMode::Plan,
    PermissionMode::FullAccess,
];

impl Default for Traits {
    fn default() -> Self {
        Self {
            effort: true,
            speed: false,
            resume: true,
            fixed: &[],
            keeps: false,
            modes: ALL_MODES,
            switch: Switch::Fake,
        }
    }
}

struct RecDriver {
    inner: FakeDriver,
    log: Log,
    traits: Traits,
}

#[async_trait]
impl HarnessDriver for RecDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            reasoning_effort: self.traits.effort,
            speed: self.traits.speed,
            resume: self.traits.resume,
            permission_modes: self.traits.modes.to_vec(),
            ..self.inner.capabilities(agent)
        }
    }

    async fn models(&self, agent: Option<&str>) -> Vec<ModelInfo> {
        let gate = self.log.0.lock().catalog_gate.take();
        if let Some((entered, release)) = gate {
            entered.send(()).unwrap();
            release.await.unwrap();
        }
        let mut models = self.inner.models(agent).await;
        for model in &mut models {
            if model.is_default && agent == Some("fake:default_ultra=1") {
                model.speed_levels = vec![fleet_core::SessionSpeed::Ultrafast];
            }
            if model.id == "fake-deep" {
                model.default_effort = Some("medium".into());
                model.speed_levels = vec![fleet_core::SessionSpeed::Ultrafast];
            }
        }
        if self.log.0.lock().hide_ultrafast {
            for model in &mut models {
                model.speed_levels.clear();
            }
        }
        models
    }

    fn effort_levels(&self, _agent: Option<&str>) -> &'static [&'static str] {
        self.traits.fixed
    }

    fn resume_keeps_settings(&self, _agent: Option<&str>) -> bool {
        self.traits.keeps
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.log.push(Told::Open {
            model: spec.model.as_ref().map(ToString::to_string),
            effort: spec.reasoning_effort.as_ref().map(ToString::to_string),
            resumed: spec.resume.is_some(),
        });
        self.log.push_mode(ModeTold::Open {
            mode: spec.permission_mode,
            resumed: spec.resume.is_some(),
        });
        self.log.0.lock().speeds.push(spec.speed);
        let session = spec.session;
        self.log.0.lock().sinks.insert(session, sink.clone());
        let inner = self.inner.open(spec, sink).await?;
        Ok(Arc::new(RecSession {
            session,
            inner,
            log: self.log.clone(),
            switch: self.traits.switch,
        }))
    }
}

struct RecSession {
    session: SessionId,
    inner: Arc<dyn HarnessSession>,
    log: Log,
    switch: Switch,
}

impl std::fmt::Debug for RecSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecSession").finish_non_exhaustive()
    }
}

#[async_trait]
impl HarnessSession for RecSession {
    fn native_ref(&self) -> NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.log.push(Told::Turn);
        if let Some(sink) = self.log.take_held(self.session) {
            // A controlled running turn: only the test can end it.
            sink.emit(EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            })
            .await
            .map_err(|_| HarnessError::Closed)
        } else {
            self.inner.start_turn(turn, input).await
        }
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

    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        let result = match self.switch {
            Switch::Fake => self.inner.set_permission_mode(mode).await,
            Switch::Unsupported => Err(HarnessError::Unsupported("set_permission_mode")),
            Switch::Fails => Err(HarnessError::Protocol("the agent said no".into())),
        };
        self.log.push_mode(ModeTold::Set {
            mode,
            ok: result.is_ok(),
        });
        result
    }

    async fn set_model(&self, model: CompactString) -> Result<(), HarnessError> {
        self.log.push(Told::SetModel(model.to_string()));
        self.inner.set_model(model).await
    }

    async fn set_speed(&self, speed: fleet_core::SessionSpeed) -> Result<(), HarnessError> {
        self.log.0.lock().speeds.push(speed);
        Ok(())
    }

    async fn set_reasoning_effort(
        &self,
        effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        self.log
            .push(Told::SetEffort(effort.as_ref().map(ToString::to_string)));
        self.inner.set_reasoning_effort(effort).await
    }

    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError> {
        self.inner.close(mode).await
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    log: Log,
    cwd: PathBuf,
    _tmp: TempDir,
}

async fn rig(effort: bool) -> Rig {
    rig_with(Traits {
        effort,
        ..Traits::default()
    })
    .await
}

async fn rig_with(traits: Traits) -> Rig {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let log = Log::default();
    let config = DaemonConfig {
        limits: Limits {
            idle_park_after: Duration::from_hours(1),
            ..Limits::default()
        }
        .into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    let registry = DriverRegistry::new().with(Arc::new(RecDriver {
        inner: FakeDriver::default(),
        log: log.clone(),
        traits,
    }));
    let kernel = fleet_daemon::test_support::open(
        Paths::new(root.join("fleet")),
        config,
        registry,
        Supervisor::new(),
    )
    .await
    .expect("kernel opens");
    Rig {
        kernel,
        log,
        cwd,
        _tmp: tmp,
    }
}

impl Rig {
    fn req(&self, agent: &str, model: Option<&str>, effort: Option<&str>) -> CreateSession {
        CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            speed: None,
            mcp_servers: None,
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: Some(agent.into()),
            },
            worktree: None,
            cwd: Some(self.cwd.clone()),
            model: model.map(Into::into),
            reasoning_effort: effort.map(Into::into),
            permission_mode: None,
            endpoint: None,
            title: None,
            no_endpoint: false,
            disable_native_subagents: None,
            plugins: None,
            disabled_skills: Vec::new(),
            initial_prompt: None,
        }
    }

    async fn create(
        &self,
        agent: &str,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<Session, ServiceError> {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), self.req(agent, model, effort))
            .await
    }

    async fn set(
        &self,
        id: SessionId,
        model: Change<&str>,
        effort: Change<&str>,
    ) -> Result<Session, ServiceError> {
        self.kernel
            .sessions
            .update_settings(
                id,
                model.map(CompactString::from),
                effort.map(CompactString::from),
                None,
                None,
            )
            .await
    }

    async fn set_mode(&self, id: SessionId, mode: PermissionMode) -> Result<Session, ServiceError> {
        self.kernel
            .sessions
            .update_settings(id, Change::Keep, Change::Keep, Some(mode), None)
            .await
    }

    async fn create_in(&self, agent: &str, mode: PermissionMode) -> Session {
        let mut req = self.req(agent, None, None);
        req.permission_mode = Some(mode);
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap()
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.unwrap().state
    }

    async fn wait_idle(&self, id: SessionId) {
        let start = Instant::now();
        while self.state(id).await != SessionState::Idle {
            assert!(start.elapsed() < WAIT, "timed out waiting for idle");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn wait_running(&self, id: SessionId) {
        let start = Instant::now();
        while !matches!(self.state(id).await, SessionState::Running { .. }) {
            assert!(start.elapsed() < WAIT, "timed out waiting for a turn");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn finish_held(&self, session: SessionId, turn: TurnId) {
        self.log
            .sink(session)
            .emit(EventKind::TurnEnded {
                turn,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await
            .unwrap();
        turn_ended(&self.kernel, session, turn).await;
        self.wait_idle(session).await;
    }

    /// Runs one turn to its end.
    async fn turn(&self, id: SessionId) {
        let turn = self
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text("hi"))
            .await
            .expect("send");
        turn_ended(&self.kernel, id, turn).await;
        self.wait_idle(id).await;
    }
}

fn open(model: Option<&str>, effort: Option<&str>, resumed: bool) -> Told {
    Told::Open {
        model: model.map(Into::into),
        effort: effort.map(Into::into),
        resumed,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_and_effort_chosen_at_creation_reach_the_harness_and_the_row() {
    let rig = rig(true).await;
    let session = rig
        .create("fake", Some("fake-deep"), Some("high"))
        .await
        .unwrap();
    assert_eq!(session.model.as_deref(), Some("fake-deep"));
    assert_eq!(session.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(
        rig.log.all(),
        [open(Some("fake-deep"), Some("high"), false)]
    );
    // Surrounding blanks are not part of a level.
    let blank = rig.create("fake", None, Some("  low ")).await.unwrap();
    assert_eq!(blank.reasoning_effort.as_deref(), Some("low"));
    let none = rig.create("fake", None, Some("   ")).await.unwrap();
    assert_eq!(none.reasoning_effort, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_harness_that_cannot_choose_an_effort_says_so() {
    let rig = rig(false).await;
    let err = rig.create("fake", None, Some("high")).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported, "{err}");
    // Without one it is fine, and the effort of an existing session cannot
    // be set either (the model still can).
    let session = rig.create("fake", None, None).await.unwrap();
    let err = rig
        .set(session.id, Change::Keep, Change::Set("high"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported, "{err}");
    rig.set(session.id, Change::Set("fake-deep"), Change::Keep)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_is_stored_at_once_and_switched_in_place_before_the_next_turn() {
    let rig = rig(true).await;
    let session = rig.create("fake", None, None).await.unwrap();
    rig.turn(session.id).await;

    let updated = rig
        .set(session.id, Change::Set("fake-deep"), Change::Set("low"))
        .await
        .unwrap();
    // The row has it (and so does a fresh read) ...
    assert_eq!(updated.model.as_deref(), Some("fake-deep"));
    assert_eq!(updated.reasoning_effort.as_deref(), Some("low"));
    let read = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(read.model.as_deref(), Some("fake-deep"));
    // ... the harness is told nothing until a turn starts.
    assert_eq!(
        rig.log.all(),
        [open(None, None, false), Told::Turn],
        "nothing is sent to an idle harness"
    );

    rig.turn(session.id).await;
    assert_eq!(
        rig.log.all(),
        [
            open(None, None, false),
            Told::Turn,
            Told::SetModel("fake-deep".into()),
            Told::SetEffort(Some("low".into())),
            Told::Turn,
        ],
        "switched in place, before the turn, without a restart"
    );

    // A turn with nothing new changes nothing.
    rig.turn(session.id).await;
    assert_eq!(rig.log.all().len(), 6);
    assert_eq!(rig.log.opens(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_during_a_running_turn_waits_for_the_next_one() {
    let rig = rig(true).await;
    let session = rig.create("fake", None, None).await.unwrap();
    rig.log.hold_next_turn(session.id);
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("go"))
        .await
        .unwrap();
    rig.wait_running(session.id).await;

    rig.set(session.id, Change::Keep, Change::Set("high"))
        .await
        .unwrap();
    // The running turn was not touched.
    assert_eq!(rig.log.all(), [open(None, None, false), Told::Turn]);
    assert!(matches!(
        rig.state(session.id).await,
        SessionState::Running { .. }
    ));

    rig.finish_held(session.id, turn).await;
    rig.turn(session.id).await;
    assert_eq!(
        rig.log.all(),
        [
            open(None, None, false),
            Told::Turn,
            Told::SetEffort(Some("high".into())),
            Told::Turn,
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_harness_that_cannot_switch_in_place_is_restarted_and_resumed() {
    let rig = rig(true).await;
    let session = rig.create(RESTART, None, None).await.unwrap();
    rig.turn(session.id).await;
    rig.set(session.id, Change::Set("fake-deep"), Change::Set("medium"))
        .await
        .unwrap();
    rig.turn(session.id).await;

    let told = rig.log.all();
    // The in-place attempt is refused, the session is parked and resumed
    // with the new values in its spec, and the turn runs on the new process.
    assert_eq!(
        told,
        [
            open(None, None, false),
            Told::Turn,
            Told::SetModel("fake-deep".into()),
            open(Some("fake-deep"), Some("medium"), true),
            Told::Turn,
        ],
        "{told:?}"
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.model.as_deref(), Some("fake-deep"));

    // Nothing more to do the next time.
    rig.turn(session.id).await;
    assert_eq!(rig.log.opens(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settings_restart_parks_only_the_session_it_checked() {
    let rig = rig(true).await;
    let id = rig.create(RESTART, None, None).await.unwrap().id;
    rig.turn(id).await;
    rig.set(id, Change::Set("fake-deep"), Change::Set("medium"))
        .await
        .unwrap();
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    // The restart parks only the session generation the send checked.
    let (reached, release) = sessions.close_pauses().observed.arm(id);
    let send = sessions.send_turn(&ctx, id, TurnInput::text("hi"));
    let replace = async {
        reached.await.unwrap();
        sessions.stop(id).await.unwrap();
        sessions
            .resume(&ctx, id, fleet_protocol::StopScope::Session)
            .await
            .unwrap();
        assert!(sessions.is_live(id), "the later session is live");
        release.send(()).unwrap();
    };
    let (sent, ()) = Box::pin(tokio::time::timeout(WAIT, async {
        tokio::join!(send, replace)
    }))
    .await
    .expect("the send did not finish");
    turn_ended(&rig.kernel, id, sent.unwrap()).await;
    let told = rig.log.all();
    assert_eq!(rig.log.opens(), 2, "the later session stays live: {told:?}");
    assert_eq!(told.last(), Some(&Told::Turn), "{told:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn going_back_to_the_default_model_restarts_the_harness() {
    let rig = rig(true).await;
    let session = rig.create("fake", Some("fake-deep"), None).await.unwrap();
    rig.turn(session.id).await;
    let reset = rig
        .set(session.id, Change::Reset, Change::Keep)
        .await
        .unwrap();
    assert_eq!(reset.model, None);
    rig.turn(session.id).await;
    assert_eq!(
        rig.log.all(),
        [
            open(Some("fake-deep"), None, false),
            Told::Turn,
            open(None, None, true),
            Told::Turn,
        ]
    );
    // Going back to the model's own effort is an in-place switch.
    rig.set(session.id, Change::Keep, Change::Set("high"))
        .await
        .unwrap();
    rig.turn(session.id).await;
    rig.set(session.id, Change::Keep, Change::Reset)
        .await
        .unwrap();
    rig.turn(session.id).await;
    let told = rig.log.all();
    assert_eq!(
        &told[told.len() - 4..],
        [
            Told::SetEffort(Some("high".into())),
            Told::Turn,
            Told::SetEffort(None),
            Told::Turn,
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parked_session_resumes_with_the_stored_values() {
    let rig = rig(true).await;
    let session = rig.create("fake", None, None).await.unwrap();
    rig.turn(session.id).await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.set(session.id, Change::Set("fake-deep"), Change::Set("high"))
        .await
        .unwrap();
    rig.turn(session.id).await;
    assert_eq!(
        rig.log.all(),
        [
            open(None, None, false),
            Told::Turn,
            open(Some("fake-deep"), Some("high"), true),
            Told::Turn,
        ],
        "a cold session is opened from its row; nothing to switch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settings_are_validated_and_blank_means_default() {
    let rig = rig(true).await;
    let session = rig
        .create("fake", Some("fake-deep"), Some("high"))
        .await
        .unwrap();
    // Nothing to change.
    let err = rig
        .set(session.id, Change::Keep, Change::Keep)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    // Control characters and absurd lengths are refused.
    let err = rig
        .set(session.id, Change::Set("a\nb"), Change::Keep)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    let long = "x".repeat(200);
    let err = rig
        .set(session.id, Change::Keep, Change::Set(long.as_str()))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    // A blank value is the default.
    let cleared = rig
        .set(session.id, Change::Set("  "), Change::Set(""))
        .await
        .unwrap();
    assert_eq!((cleared.model, cleared.reasoning_effort), (None, None));
    // An unknown session.
    let err = rig
        .set(SessionId::new(), Change::Set("x"), Change::Keep)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_request_and_the_catalog_go_through_the_kernel() {
    let rig = rig(true).await;
    let session = rig.create("fake", None, None).await.unwrap();
    let response = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionSettings {
                handoff: None,
                speed: None,
                id: session.id,
                model: Change::Set("fake-deep".into()),
                reasoning_effort: Change::Set("high".into()),
                permission_mode: None,
            },
        )
        .await
        .unwrap();
    let ResponseBody::Session(updated) = response else {
        panic!("expected a session, got {response:?}");
    };
    assert_eq!(updated.model.as_deref(), Some("fake-deep"));

    let harnesses = rig.kernel.harnesses().await;
    let fake = harnesses
        .iter()
        .find(|h| h.kind == HarnessKind::Fake)
        .expect("fake harness listed");
    assert!(fake.capabilities.reasoning_effort && fake.capabilities.model_select);
    let ids: Vec<&str> = fake.models.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, ["fake-fast", "fake-deep"]);
    assert_eq!(fake.models[1].efforts, ["low", "medium", "high"]);
}

// ---- a change that cannot be applied --------------------------------------

impl Rig {
    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }
}

/// The `(code, message)` of the warnings published until things go quiet.
async fn notices(sub: &mut Subscription) -> Vec<(String, String)> {
    let mut out = Vec::new();
    while let Ok(Some(Delivery::Event(e))) =
        tokio::time::timeout(Duration::from_millis(200), sub.next()).await
    {
        if let EventBody::Session { event, .. } = &*e.body
            && let EventKind::Notice { notice } = &event.kind
        {
            out.push((notice.code.to_string(), notice.message.clone()));
        }
    }
    out
}

fn deferred(notices: &[(String, String)]) -> Vec<&str> {
    notices
        .iter()
        .filter(|(code, _)| code == "settings_deferred")
        .map(|(_, message)| message.as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_a_session_cannot_restart_for_is_retried_and_explained_once() {
    // The harness refuses to switch in place and cannot be resumed.
    let rig = rig_with(Traits {
        resume: false,
        ..Traits::default()
    })
    .await;
    let session = rig.create(RESTART, None, None).await.unwrap();
    let mut sub = rig.subscribe();
    rig.turn(session.id).await;
    rig.set(session.id, Change::Set("fake-deep"), Change::Keep)
        .await
        .unwrap();

    rig.turn(session.id).await;
    let first = notices(&mut sub).await;
    let said = deferred(&first);
    assert_eq!(said.len(), 1, "{first:?}");
    // The reason is the real one, not "background work".
    assert!(said[0].contains("cannot be resumed"), "{}", said[0]);
    assert!(!said[0].contains("background"), "{}", said[0]);

    // Not marked as applied: every turn asks the harness again (it may have
    // become restartable), but the same wish is not announced again.
    rig.turn(session.id).await;
    rig.turn(session.id).await;
    let again = notices(&mut sub).await;
    assert!(deferred(&again).is_empty(), "{again:?}");
    let asked = rig
        .log
        .all()
        .iter()
        .filter(|t| **t == Told::SetModel("fake-deep".into()))
        .count();
    assert_eq!(asked, 3, "{:?}", rig.log.all());
    assert_eq!(rig.log.opens(), 1, "nothing was restarted");

    // A different wish is announced.
    rig.set(session.id, Change::Set("fake-fast"), Change::Keep)
        .await
        .unwrap();
    rig.turn(session.id).await;
    let other = notices(&mut sub).await;
    assert_eq!(deferred(&other).len(), 1, "{other:?}");
}

// ---- efforts the harness or the model would not take -----------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_effort_outside_the_harness_fixed_list_is_refused_everywhere() {
    let rig = rig_with(Traits {
        fixed: &["low", "high"],
        ..Traits::default()
    })
    .await;
    // At creation, even with a model the catalog does not list.
    let err = rig
        .create("fake", Some("custom"), Some("ludicrous"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    assert!(err.message.contains("low, high"), "{err}");
    let session = rig.create("fake", None, Some("low")).await.unwrap();
    // Later, through the update.
    let err = rig
        .set(session.id, Change::Keep, Change::Set("medium"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    // Nothing was stored, and a level on the list still is.
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.reasoning_effort.as_deref(), Some("low"));
    let row = rig
        .set(session.id, Change::Keep, Change::Set("high"))
        .await
        .unwrap();
    assert_eq!(row.reasoning_effort.as_deref(), Some("high"));
    // Clearing it is always fine.
    rig.set(session.id, Change::Keep, Change::Reset)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_effort_the_listed_model_does_not_accept_is_refused() {
    let rig = rig(true).await;
    // fake-deep lists low, medium, high.
    let err = rig
        .create("fake", Some("fake-deep"), Some("xhigh"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    assert!(err.message.contains("fake-deep"), "{err}");
    assert!(err.message.contains("low, medium, high"), "{err}");

    let session = rig
        .create("fake", Some("fake-deep"), Some("high"))
        .await
        .unwrap();
    let err = rig
        .set(session.id, Change::Keep, Change::Set("xhigh"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    // Checked against the model the session will have: fake-fast lists no
    // levels, so it says nothing against any.
    let row = rig
        .set(session.id, Change::Set("fake-fast"), Change::Set("xhigh"))
        .await
        .unwrap();
    assert_eq!(row.reasoning_effort.as_deref(), Some("xhigh"));
    // A model the catalog does not know is advisory: no verdict.
    let custom = rig
        .create("fake", Some("brand-new-model"), Some("xhigh"))
        .await
        .unwrap();
    assert_eq!(custom.reasoning_effort.as_deref(), Some("xhigh"));
    // Back to fake-deep with the effort it does not take: refused.
    let err = rig
        .set(session.id, Change::Set("fake-deep"), Change::Set("xhigh"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
}

// ---- the endpoint profile's model map ---------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_switched_in_place_goes_through_the_endpoint_models_map() {
    let rig = rig(true).await;
    let profile = EndpointProfile {
        id: EndpointId::new(),
        name: "proxy".into(),
        api: EndpointApi::Anthropic,
        base_url: "http://127.0.0.1:9".into(),
        auth: EndpointAuth::None,
        headers: BTreeMap::default(),
        model_map: BTreeMap::from([("fake-deep".into(), "upstream-deep".into())]),
        compat: EndpointCompat::default(),
        via: EndpointVia::Direct,
    };
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::PutEndpoint {
                profile: profile.clone(),
            },
        )
        .await
        .unwrap();
    let mut req = rig.req("fake", None, None);
    req.endpoint = Some(profile.id);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    rig.turn(session.id).await;

    // The row keeps the name the user chose; the harness is told the
    // upstream id, as it would have been at open.
    let row = rig
        .set(session.id, Change::Set("fake-deep"), Change::Keep)
        .await
        .unwrap();
    assert_eq!(row.model.as_deref(), Some("fake-deep"));
    rig.turn(session.id).await;
    // A model the profile does not rename goes through as it is.
    rig.set(session.id, Change::Set("fake-fast"), Change::Keep)
        .await
        .unwrap();
    rig.turn(session.id).await;
    let told: Vec<Told> = rig
        .log
        .all()
        .into_iter()
        .filter(|t| matches!(t, Told::SetModel(_)))
        .collect();
    assert_eq!(
        told,
        [
            Told::SetModel("upstream-deep".into()),
            Told::SetModel("fake-fast".into())
        ]
    );
    // And nothing is switched again: the wanted name is what counts as applied.
    rig.turn(session.id).await;
    let switches = rig
        .log
        .all()
        .iter()
        .filter(|t| matches!(t, Told::SetModel(_)))
        .count();
    assert_eq!(switches, 2);
}

// ---- resets on a harness whose resume keeps the old values ------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resetting_the_model_selects_the_catalog_default_where_resume_keeps_the_old_one() {
    let rig = rig_with(Traits {
        keeps: true,
        ..Traits::default()
    })
    .await;
    let session = rig.create("fake", Some("fake-deep"), None).await.unwrap();
    rig.turn(session.id).await;
    let reset = rig
        .set(session.id, Change::Reset, Change::Keep)
        .await
        .unwrap();
    assert_eq!(reset.model, None);
    rig.turn(session.id).await;
    // The restart names the default model; the row still holds none.
    assert_eq!(
        rig.log.all(),
        [
            open(Some("fake-deep"), None, false),
            Told::Turn,
            open(Some("fake-fast"), None, true),
            Told::Turn,
        ]
    );
    assert_eq!(
        rig.kernel.sessions.get(session.id).await.unwrap().model,
        None
    );
    // Nothing more to do afterwards, and a later plain resume names nothing.
    rig.turn(session.id).await;
    assert_eq!(rig.log.opens(), 2);
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.turn(session.id).await;
    let told = rig.log.all();
    assert_eq!(told[told.len() - 2], open(None, None, true), "{told:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resetting_the_effort_selects_the_models_default_effort() {
    let rig = rig_with(Traits {
        keeps: true,
        ..Traits::default()
    })
    .await;
    let session = rig
        .create(RESTART, Some("fake-deep"), Some("high"))
        .await
        .unwrap();
    rig.turn(session.id).await;
    rig.set(session.id, Change::Keep, Change::Reset)
        .await
        .unwrap();
    rig.turn(session.id).await;
    assert_eq!(
        rig.log.all(),
        [
            open(Some("fake-deep"), Some("high"), false),
            Told::Turn,
            Told::SetEffort(None),
            open(Some("fake-deep"), Some("medium"), true),
            Told::Turn,
        ]
    );
    assert_eq!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .reasoning_effort,
        None
    );
}

// ---- permission mode -------------------------------------------------------

fn mode_open(mode: PermissionMode, resumed: bool) -> ModeTold {
    ModeTold::Open { mode, resumed }
}

const fn mode_set(mode: PermissionMode, ok: bool) -> ModeTold {
    ModeTold::Set { mode, ok }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permission_mode_is_switched_at_once_even_mid_turn() {
    let rig = rig(true).await;
    let session = rig.create("fake", None, None).await.unwrap();
    rig.log.hold_next_turn(session.id);
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("go"))
        .await
        .unwrap();
    rig.wait_running(session.id).await;

    let updated = rig
        .set_mode(session.id, PermissionMode::Plan)
        .await
        .unwrap();
    assert_eq!(updated.permission_mode, PermissionMode::Plan);
    // Told before the reply, while the turn still runs; no restart.
    assert_eq!(
        rig.log.modes(),
        [
            mode_open(PermissionMode::Ask, false),
            mode_set(PermissionMode::Plan, true)
        ]
    );
    assert!(matches!(
        rig.state(session.id).await,
        SessionState::Running { .. }
    ));

    // The next turn has nothing left to switch.
    rig.finish_held(session.id, turn).await;
    rig.turn(session.id).await;
    assert_eq!(rig.log.modes().len(), 2);
    assert_eq!(rig.log.opens(), 1);
    // The same mode again tells the harness nothing.
    rig.set_mode(session.id, PermissionMode::Plan)
        .await
        .unwrap();
    assert_eq!(rig.log.modes().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_restarts_a_session_not_opened_in_it_before_the_next_turn() {
    let rig = rig(true).await;
    let session = rig.create("fake", None, None).await.unwrap();
    rig.turn(session.id).await;
    let mut sub = rig.subscribe();

    let updated = rig
        .set_mode(session.id, PermissionMode::FullAccess)
        .await
        .unwrap();
    // Stored at once; the harness refused in place and runs as before.
    assert_eq!(updated.permission_mode, PermissionMode::FullAccess);
    assert_eq!(
        rig.log.modes(),
        [
            mode_open(PermissionMode::Ask, false),
            mode_set(PermissionMode::FullAccess, false)
        ]
    );
    let said = notices(&mut sub).await;
    assert!(
        said.iter()
            .any(|(code, message)| code == "permission_mode_deferred"
                && message.contains("restarts the agent before its next turn")),
        "{said:?}"
    );
    assert_eq!(rig.log.opens(), 1, "not restarted until a turn is sent");

    // The next turn parks and resumes in full access, with no retry in
    // place: automatic authority comes back only from a restart.
    rig.turn(session.id).await;
    assert_eq!(
        rig.log.modes(),
        [
            mode_open(PermissionMode::Ask, false),
            mode_set(PermissionMode::FullAccess, false),
            mode_open(PermissionMode::FullAccess, true),
        ]
    );
    // The resumed session may be in full access: not stopped as an escalation.
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::FullAccess);
    assert_eq!(row.state, SessionState::Idle);

    // Down and back up again now happen in place; automatic authority
    // comes back only from the restart before the next turn.
    rig.set_mode(session.id, PermissionMode::Ask).await.unwrap();
    rig.set_mode(session.id, PermissionMode::FullAccess)
        .await
        .unwrap();
    rig.turn(session.id).await;
    assert_eq!(rig.log.opens(), 3);
    assert_eq!(
        rig.log.modes()[3..],
        [
            mode_set(PermissionMode::Ask, true),
            mode_set(PermissionMode::FullAccess, true),
            mode_open(PermissionMode::FullAccess, true),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
/// Down and back up apply in place; automatic authority comes back only from
/// the restart before the next turn (it is monotone within one connection).
async fn a_session_opened_in_full_access_moves_down_and_up_then_restarts() {
    let rig = rig(true).await;
    let session = rig.create_in("fake", PermissionMode::FullAccess).await;
    rig.set_mode(session.id, PermissionMode::AcceptEdits)
        .await
        .unwrap();
    rig.set_mode(session.id, PermissionMode::FullAccess)
        .await
        .unwrap();
    rig.turn(session.id).await;
    assert_eq!(
        rig.log.modes(),
        [
            mode_open(PermissionMode::FullAccess, false),
            mode_set(PermissionMode::AcceptEdits, true),
            mode_set(PermissionMode::FullAccess, true),
            mode_open(PermissionMode::FullAccess, false),
        ]
    );
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mode_the_harness_does_not_offer_is_refused_and_not_stored() {
    let rig = rig_with(Traits {
        modes: &[PermissionMode::Ask, PermissionMode::Plan],
        ..Traits::default()
    })
    .await;
    let session = rig.create("fake", None, None).await.unwrap();
    let err = rig
        .set_mode(session.id, PermissionMode::AcceptEdits)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    assert_eq!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .permission_mode,
        PermissionMode::Ask
    );
    assert_eq!(rig.log.modes(), [mode_open(PermissionMode::Ask, false)]);
    // An offered one goes through.
    rig.set_mode(session.id, PermissionMode::Plan)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parked_session_resumes_in_the_new_mode() {
    let rig = rig(true).await;
    let session = rig.create("fake", None, None).await.unwrap();
    rig.turn(session.id).await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.set_mode(session.id, PermissionMode::AcceptEdits)
        .await
        .unwrap();
    rig.turn(session.id).await;
    assert_eq!(
        rig.log.modes(),
        [
            mode_open(PermissionMode::Ask, false),
            mode_open(PermissionMode::AcceptEdits, true),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switch_that_fails_is_answered_as_an_error_with_nothing_stored() {
    let rig = rig_with(Traits {
        switch: Switch::Fails,
        ..Traits::default()
    })
    .await;
    let session = rig.create("fake", None, None).await.unwrap();
    let err = rig
        .set_mode(session.id, PermissionMode::Plan)
        .await
        .unwrap_err();
    assert!(err.message.contains("the agent said no"), "{err}");
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::Ask);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tighter_mode_that_waits_for_an_impossible_restart_refuses_the_turn() {
    // The agent cannot switch in place and cannot be resumed.
    let rig = rig_with(Traits {
        switch: Switch::Unsupported,
        resume: false,
        ..Traits::default()
    })
    .await;
    let session = rig.create("fake", None, None).await.unwrap();
    let mut sub = rig.subscribe();
    rig.set_mode(session.id, PermissionMode::Plan)
        .await
        .unwrap();
    let said = notices(&mut sub).await;
    assert!(
        said.iter()
            .any(|(code, message)| code == "permission_mode_deferred"
                && message.contains("cannot be resumed")),
        "{said:?}"
    );
    // A turn would run with more autonomy than the session is set to.
    let err = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("hi"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict, "{err}");
    assert!(err.message.contains("still runs in ask"), "{err}");
    assert!(!rig.log.all().contains(&Told::Turn));

    // Going back to what it runs lets turns through again.
    rig.set_mode(session.id, PermissionMode::Ask).await.unwrap();
    rig.turn(session.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_looser_mode_that_waits_for_an_impossible_restart_runs_stricter() {
    let rig = rig_with(Traits {
        switch: Switch::Unsupported,
        resume: false,
        ..Traits::default()
    })
    .await;
    let session = rig.create_in("fake", PermissionMode::Plan).await;
    rig.set_mode(session.id, PermissionMode::AcceptEdits)
        .await
        .unwrap();
    // Stricter than asked is safe: the turn runs, and the change waits.
    rig.turn(session.id).await;
    assert_eq!(rig.log.opens(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tighter_mode_with_a_model_reset_and_an_impossible_restart_refuses_the_turn() {
    // A model reset needs a restart; so does the mode; neither can happen.
    let rig = rig_with(Traits {
        switch: Switch::Unsupported,
        resume: false,
        ..Traits::default()
    })
    .await;
    let session = rig.create("fake", Some("fake-deep"), None).await.unwrap();
    rig.turn(session.id).await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            Change::Reset,
            Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .unwrap();
    let err = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("hi"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict, "{err}");
    assert!(err.message.contains("still runs in ask"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_looser_mode_that_waits_does_not_hold_back_a_model_switch() {
    let rig = rig_with(Traits {
        switch: Switch::Unsupported,
        resume: false,
        ..Traits::default()
    })
    .await;
    let session = rig.create_in("fake", PermissionMode::Plan).await;
    rig.set_mode(session.id, PermissionMode::AcceptEdits)
        .await
        .unwrap();
    rig.set(session.id, Change::Set("fake-deep"), Change::Keep)
        .await
        .unwrap();
    rig.turn(session.id).await;
    // The model is switched in place; the mode keeps waiting.
    assert!(
        rig.log.all().contains(&Told::SetModel("fake-deep".into())),
        "{:?}",
        rig.log.all()
    );
    assert_eq!(rig.log.opens(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autonomy_counts_the_mode_a_running_turn_started_in() {
    let rig = rig(true).await;
    let session = rig.create_in("fake", PermissionMode::FullAccess).await;
    let autonomy = || {
        rig.kernel
            .sessions
            .autonomy(session.id, PermissionMode::Ask)
    };
    assert_eq!(autonomy().ceiling, PermissionMode::FullAccess);
    rig.log.hold_next_turn(session.id);
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("go"))
        .await
        .unwrap();
    rig.wait_running(session.id).await;

    // Lowered mid-turn: granted authority drops at once, but the running
    // turn may keep full access (Codex does) until it ends.
    rig.set_mode(session.id, PermissionMode::Ask).await.unwrap();
    let during = autonomy();
    assert_eq!(during.floor, PermissionMode::Ask);
    assert_eq!(during.ceiling, PermissionMode::FullAccess);

    rig.finish_held(session.id, turn).await;
    let after = autonomy();
    assert_eq!(after.floor, PermissionMode::Ask);
    assert_eq!(after.ceiling, PermissionMode::Ask);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn speed_is_durable_but_the_live_harness_changes_only_at_the_turn_boundary() {
    use fleet_core::SessionSpeed::{Fast, Normal, Ultrafast};
    let rig = rig_with(Traits {
        speed: true,
        ..Traits::default()
    })
    .await;
    let session = rig.create("fake", Some("fake-deep"), None).await.unwrap();
    rig.log.hold_next_turn(session.id);
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("hold"))
        .await
        .unwrap();
    rig.wait_running(session.id).await;
    let saved = rig
        .kernel
        .sessions
        .update_settings(session.id, Change::Keep, Change::Keep, None, Some(Fast))
        .await
        .unwrap();
    assert_eq!(saved.speed, Fast);
    assert_eq!(rig.log.0.lock().speeds, [Normal]);
    rig.finish_held(session.id, turn).await;
    rig.turn(session.id).await;
    assert_eq!(rig.log.0.lock().speeds, [Normal, Fast]);
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            Change::Keep,
            Change::Keep,
            None,
            Some(Ultrafast),
        )
        .await
        .unwrap();
    // Changing only the model still validates the retained tier.
    let refused = rig
        .set(session.id, Change::Set("fake-fast"), Change::Keep)
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::InvalidRequest);
    assert_eq!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .model
            .as_deref(),
        Some("fake-deep")
    );
    rig.turn(session.id).await;
    assert_eq!(rig.log.0.lock().speeds, [Normal, Fast, Ultrafast]);

    // Losing account admission must not prevent tightening a running turn
    // or editing effort. Only a model/speed edit and the next turn need
    // ultrafast admission again.
    rig.log.hold_next_turn(session.id);
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("hold"))
        .await
        .unwrap();
    rig.wait_running(session.id).await;
    rig.log.0.lock().hide_ultrafast = true;
    rig.set_mode(session.id, PermissionMode::Plan)
        .await
        .unwrap();
    rig.set(session.id, Change::Keep, Change::Set("low"))
        .await
        .unwrap();
    assert!(rig.log.modes().contains(&ModeTold::Set {
        mode: PermissionMode::Plan,
        ok: true
    }));
    rig.finish_held(session.id, turn).await;
    let refused = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("hi"))
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::InvalidRequest);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn speed_capability_and_model_tiers_are_enforced_before_a_session_is_written() {
    use fleet_core::SessionSpeed::{Fast, Ultrafast};
    let unsupported = rig(true).await;
    let mut req = unsupported.req("fake", None, None);
    req.speed = Some(Fast);
    let refused = unsupported
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::Unsupported);
    assert_eq!(unsupported.log.opens(), 0);
    unsupported.kernel.shutdown().await;
    let rig = rig_with(Traits {
        speed: true,
        ..Traits::default()
    })
    .await;
    for model in [None, Some("unknown"), Some("fake-fast")] {
        let agent = if model.is_none() {
            "fake:default_ultra=1"
        } else {
            "fake"
        };
        let mut req = rig.req(agent, model, None);
        req.speed = Some(Ultrafast);
        let refused = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap_err();
        assert_eq!(refused.code, ErrorCode::InvalidRequest, "{model:?}");
    }
    assert_eq!(rig.log.opens(), 0);
    let mut req = rig.req("fake", Some("fake-deep"), None);
    req.speed = Some(Ultrafast);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    assert_eq!(session.speed, Ultrafast);
    assert_eq!(rig.log.0.lock().speeds, [Ultrafast]);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn speed_changes_even_when_a_model_reset_cannot_restart() {
    use fleet_core::SessionSpeed::{Fast, Normal};
    let rig = rig_with(Traits {
        speed: true,
        resume: false,
        ..Traits::default()
    })
    .await;
    let session = rig.create("fake", Some("fake-deep"), None).await.unwrap();
    rig.kernel
        .sessions
        .update_settings(session.id, Change::Reset, Change::Keep, None, Some(Fast))
        .await
        .unwrap();
    rig.turn(session.id).await;
    assert_eq!(rig.log.0.lock().speeds, [Normal, Fast]);
    assert_eq!(rig.log.opens(), 1);
    rig.kernel.shutdown().await;

    // An effort restart cannot hold back ultrafast on the already selected
    // model, but a failed model switch must never send it to the old model.
    for model_switch in [false, true] {
        let rig = rig_with(Traits {
            speed: true,
            resume: false,
            ..Traits::default()
        })
        .await;
        let initial = if model_switch {
            "fake-fast"
        } else {
            "fake-deep"
        };
        let session = rig.create(RESTART, Some(initial), None).await.unwrap();
        rig.kernel
            .sessions
            .update_settings(
                session.id,
                if model_switch {
                    Change::Set("fake-deep".into())
                } else {
                    Change::Keep
                },
                Change::Set("low".into()),
                None,
                Some(fleet_core::SessionSpeed::Ultrafast),
            )
            .await
            .unwrap();
        if model_switch {
            let err = rig
                .kernel
                .sessions
                .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("hi"))
                .await
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::Conflict, "{err}");
            assert_eq!(rig.log.0.lock().speeds, [Normal]);
            assert!(!rig.log.all().contains(&Told::Turn));
        } else {
            rig.turn(session.id).await;
            assert_eq!(
                rig.log.0.lock().speeds,
                [Normal, fleet_core::SessionSpeed::Ultrafast]
            );
        }
        assert_eq!(rig.log.opens(), 1);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn speed_validation_cannot_commit_over_a_concurrent_model_or_speed_change() {
    use fleet_core::SessionSpeed::{Normal, Ultrafast};
    for parked in [false, true] {
        for speed_first in [false, true] {
            let rig = rig_with(Traits {
                speed: true,
                ..Traits::default()
            })
            .await;
            let session = rig.create("fake", Some("fake-deep"), None).await.unwrap();
            rig.wait_idle(session.id).await;
            if parked {
                rig.kernel.sessions.park(session.id).await.unwrap();
            }
            let (entered, release) = rig.log.gate_catalog();
            let kernel = Arc::clone(&rig.kernel);
            let pending = tokio::spawn(async move {
                let (model, effort, speed) = if speed_first {
                    (Change::Keep, Change::Keep, Some(Ultrafast))
                } else {
                    (
                        Change::Set("fake-fast".into()),
                        Change::Set("low".into()),
                        None,
                    )
                };
                kernel
                    .sessions
                    .update_settings(session.id, model, effort, None, speed)
                    .await
            });
            tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
            let (model, speed) = if speed_first {
                (Change::Set("fake-fast".into()), None)
            } else {
                (Change::Keep, Some(Ultrafast))
            };
            rig.kernel
                .sessions
                .update_settings(session.id, model, Change::Keep, None, speed)
                .await
                .unwrap();
            release.send(()).unwrap();
            let err = pending.await.unwrap().unwrap_err();
            assert_eq!(err.code, ErrorCode::Conflict, "{err}");
            let saved = rig.kernel.sessions.get(session.id).await.unwrap();
            assert_eq!(
                saved.model.as_deref(),
                Some(if speed_first {
                    "fake-fast"
                } else {
                    "fake-deep"
                })
            );
            assert_eq!(saved.speed, if speed_first { Normal } else { Ultrafast });
            rig.kernel.shutdown().await;
        }
    }
}
