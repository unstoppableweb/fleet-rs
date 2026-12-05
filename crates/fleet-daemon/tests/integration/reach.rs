//! Reach and autonomy rules for socket callers (session-credentials phase 04,
//! ARCHITECTURE section 4 "Callers"): a non-person caller never acts with more
//! autonomy than its process tree has.

#![expect(
    clippy::expect_used,
    reason = "contract tests panic when setup or a checked result fails"
)]

use crate::test_tempdir as tempfile;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use fleet_core::event::{Provenance, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, Session};
use fleet_core::{SessionId, TurnId};
use fleet_daemon::ctx::{Caller, Evidence, ProcessIdentity, RequestCtx, SessionCaller};
use fleet_daemon::reach::{Reach, SendGuard};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{CloseMode, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::CreateSession;
use tokio::process::{Child, Command};

struct Rig {
    kernel: Arc<Kernel>,
    reach: Arc<Reach>,
    home: tempfile::TempDir,
}

impl Rig {
    async fn new() -> Self {
        Self::with_config(FakeConfig::default()).await
    }

    async fn with_config(config: FakeConfig) -> Self {
        Self::with_driver(DaemonConfig::default(), Arc::new(FakeDriver::new(config))).await
    }

    async fn with_driver(config: DaemonConfig, driver: Arc<dyn HarnessDriver>) -> Self {
        let home = tempfile::tempdir().expect("home");
        let kernel = fleet_daemon::test_support::open(
            Paths::new(home.path()),
            config,
            DriverRegistry::new().with(driver),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        let reach = Reach::new(
            Arc::clone(&kernel.deps.credentials),
            Arc::clone(&kernel.sessions),
        );
        Self {
            kernel,
            reach,
            home,
        }
    }

    async fn session(&self, mode: PermissionMode) -> Session {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), self.request(mode))
            .await
            .expect("session")
    }

    /// A delegate of `parent` in `mode`.
    async fn child(&self, parent: SessionId, mode: PermissionMode) -> Session {
        self.kernel
            .sessions
            .create_child(&RequestCtx::internal(), parent, self.request(mode))
            .await
            .expect("child session")
    }

    fn request(&self, mode: PermissionMode) -> CreateSession {
        CreateSession {
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: None,
            },
            worktree: None,
            cwd: Some(self.home.path().to_owned()),
            model: None,
            reasoning_effort: None,
            permission_mode: Some(mode),
            endpoint: None,
            title: None,
            no_endpoint: false,
            plugins: None,
            disabled_skills: Vec::new(),
            initial_prompt: None,
            speed: None,
            mcp_servers: None,
        }
    }
}

#[derive(Debug, Default)]
struct HarnessGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[derive(Debug)]
struct RecordingDriver {
    fake: FakeDriver,
    kind: HarnessKind,
    opens: AtomicUsize,
    open_gate_at: Option<usize>,
    open_gate: Arc<HarnessGate>,
    steer_calls: Arc<AtomicUsize>,
    lifecycle: Arc<LifecycleCalls>,
}

#[derive(Debug, Default)]
struct LifecycleCalls {
    interrupts: AtomicUsize,
    closes: AtomicUsize,
    pause_close: AtomicBool,
    close_gate: HarnessGate,
    next_sink: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<fleet_harness::EventSink>>>,
}

impl RecordingDriver {
    fn new(config: FakeConfig, open_gate_at: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            fake: FakeDriver::new(config),
            kind: HarnessKind::Fake,
            opens: AtomicUsize::new(0),
            open_gate_at,
            open_gate: Arc::new(HarnessGate::default()),
            steer_calls: Arc::new(AtomicUsize::new(0)),
            lifecycle: Arc::default(),
        })
    }
}

#[async_trait::async_trait]
impl HarnessDriver for RecordingDriver {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        self.fake.capabilities(agent)
    }

    fn agents(&self) -> Vec<fleet_harness::AgentInfo> {
        if self.kind != HarnessKind::Acp {
            return Vec::new();
        }
        ["fake", "antigravity"]
            .map(|id| fleet_harness::AgentInfo {
                id: id.into(),
                display_name: id.into(),
                unavailable_reason: None,
                antigravity_preset: None,
            })
            .into()
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: fleet_harness::EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let open = self.opens.fetch_add(1, Ordering::SeqCst);
        if self.open_gate_at == Some(open) {
            self.open_gate.entered.notify_one();
            self.open_gate.release.notified().await;
        }
        if let Some(reply) = self.lifecycle.next_sink.lock().take() {
            let _ = reply.send(sink.clone());
        }
        let inner = self.fake.open(spec, sink).await?;
        Ok(Arc::new(RecordingSession {
            inner,
            steer_calls: Arc::clone(&self.steer_calls),
            lifecycle: Arc::clone(&self.lifecycle),
        }))
    }
}

#[derive(Debug)]
struct RecordingSession {
    inner: Arc<dyn HarnessSession>,
    steer_calls: Arc<AtomicUsize>,
    lifecycle: Arc<LifecycleCalls>,
}

#[async_trait::async_trait]
impl HarnessSession for RecordingSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.steer(input).await?;
        self.steer_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.lifecycle.interrupts.fetch_add(1, Ordering::SeqCst);
        self.inner.interrupt().await
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    fn parkable(&self) -> bool {
        self.inner.parkable()
    }

    async fn close(&self, mode: CloseMode) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.lifecycle.closes.fetch_add(1, Ordering::SeqCst);
        if self.lifecycle.pause_close.swap(false, Ordering::SeqCst) {
            self.lifecycle.close_gate.entered.notify_one();
            self.lifecycle.close_gate.release.notified().await;
        }
        self.inner.close(mode).await
    }
}

fn child() -> (Child, ProcessIdentity) {
    let child = Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", "reach::caller_child_helper", "--test-threads=1"])
        .env("FLEET_TEST_REACH_CHILD", "1")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("child");
    let pid = child.id().expect("pid");
    let identity = ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("child start time"),
    };
    (child, identity)
}

fn caller(identity: ProcessIdentity, session: Option<SessionId>) -> Caller {
    Caller::Session(SessionCaller {
        session,
        harness: Some(identity),
        evidence: Evidence::Tree,
    })
}

async fn wait_for_running(kernel: &Kernel, id: SessionId) -> Session {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = kernel.sessions.get(id).await.expect("session");
            if matches!(&row.state, fleet_core::model::SessionState::Running { .. }) {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn starts")
}

#[test]
fn caller_child_helper() {
    if std::env::var_os("FLEET_TEST_REACH_CHILD").is_some() {
        let mut line = String::new();
        std::io::stdin()
            .read_line(&mut line)
            .expect("parent releases child");
    }
}

#[tokio::test]
async fn bound_child_gets_its_tree_floor_and_reach() {
    let rig = Rig::new().await;
    let ask = rig.session(PermissionMode::Ask).await;
    let full = rig.session(PermissionMode::FullAccess).await;
    let (mut child, identity) = child();
    let binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        ask.id,
        PermissionMode::Ask,
    );
    // Borrowing another session's attribution cannot raise this process's floor.
    let auth = rig.reach.authority(&caller(identity, Some(full.id))).await;
    assert_eq!(auth.floor, Some(PermissionMode::Ask));
    assert_eq!(auth.tree, vec![ask.id]);
    rig.reach
        .check_reach(&auth, ask.id)
        .await
        .expect("same autonomy");
    let error = rig
        .reach
        .check_reach(&auth, full.id)
        .await
        .expect_err("full_access exceeds ask");
    assert_eq!(error.code, ErrorCode::Unauthorized);
    assert!(error.message.contains(&full.id.to_string()));
    assert!(error.message.contains("full_access"));
    assert!(error.message.contains("ask"));
    assert!(error.message.contains("do not try to work around this"));
    assert_eq!(
        Reach::check_mode(&auth, PermissionMode::FullAccess, "create a session")
            .expect_err("mode cap")
            .code,
        ErrorCode::Unauthorized
    );
    Reach::check_mode(&auth, PermissionMode::Ask, "create a session").expect("same mode");
    drop(binding);
    let pooled = rig.reach.authority(&caller(identity, None)).await;
    assert_eq!(pooled.floor, Some(PermissionMode::Ask));
    assert_eq!(pooled.tree, Vec::<SessionId>::new());
    rig.kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    assert_eq!(
        rig.reach
            .creator_floor(&[], PermissionMode::Ask, Some(identity))
            .await,
        PermissionMode::Plan
    );
    assert_eq!(
        rig.reach
            .creator_floor(&[SessionId::new()], PermissionMode::FullAccess, None)
            .await,
        PermissionMode::Plan
    );
    child.kill().await.expect("kill child");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn unknown_child_and_credential_only_callers_are_plan() {
    let rig = Rig::new().await;
    let (mut child, identity) = child();
    let auth = rig.reach.authority(&caller(identity, None)).await;
    assert_eq!(auth.floor, Some(PermissionMode::Plan));
    assert_eq!(auth.tree, Vec::<SessionId>::new());
    let borrowed = Caller::Session(SessionCaller {
        session: Some(SessionId::new()),
        harness: None,
        evidence: Evidence::Credential,
    });
    for caller in [borrowed, Caller::Unverified] {
        let auth = rig.reach.authority(&caller).await;
        assert_eq!(auth.floor, Some(PermissionMode::Plan));
        assert_eq!(auth.tree, Vec::<SessionId>::new());
    }
    for caller in [Caller::Person, Caller::Internal] {
        let auth = rig.reach.authority(&caller).await;
        assert_eq!(auth.floor, None);
        assert_eq!(auth.tree, Vec::<SessionId>::new());
        rig.reach
            .check_reach(&auth, SessionId::new())
            .await
            .expect("unlimited");
    }
    child.kill().await.expect("kill child");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn full_access_cannot_approve_its_own_tree() {
    let rig = Rig::new().await;
    let own = rig.session(PermissionMode::FullAccess).await;
    let other = rig.session(PermissionMode::Ask).await;
    let (mut child, identity) = child();
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        own.id,
        PermissionMode::FullAccess,
    );
    let auth = rig.reach.authority(&caller(identity, Some(other.id))).await;
    assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
    assert_eq!(
        rig.reach
            .check_approval(&auth, own.id)
            .await
            .expect_err("own approval")
            .code,
        ErrorCode::Unauthorized
    );
    rig.reach
        .check_approval(&auth, other.id)
        .await
        .expect("another tree in reach");
    child.kill().await.expect("kill child");
    rig.kernel.shutdown().await;
}

// A guarded scheduled send that steers into a running turn is checked by
// the actor too, right before the steer: a creator narrowed after the queue's
// check reaches no running turn.
#[tokio::test]
async fn the_actor_rechecks_a_guarded_steer_into_a_running_turn() {
    let driver = RecordingDriver::new(
        FakeConfig {
            chunks: 1,
            interval: Duration::from_secs(60),
            steer: true,
            ..FakeConfig::default()
        },
        None,
    );
    let rig = Rig::with_driver(
        DaemonConfig::default(),
        Arc::clone(&driver) as Arc<dyn HarnessDriver>,
    )
    .await;
    let session = rig.session(PermissionMode::Ask).await;
    let running = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("held turn"),
        )
        .await
        .expect("first turn");
    wait_for_running(&rig.kernel, session.id).await;

    let allowed: SendGuard = Arc::new(|| Box::pin(async { Ok(()) }));
    let allowed_turn = rig
        .kernel
        .sessions
        .send_turn_scheduled(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("allowed steer control"),
            &fleet_protocol::request::SendOptions {
                if_state: None,
                steer: true,
            },
            Provenance::Human,
            TurnId::new(),
            Some(allowed),
        )
        .await
        .expect("the allowed guard reaches the harness");
    assert_eq!(allowed_turn, running);
    assert_eq!(driver.steer_calls.load(Ordering::SeqCst), 1);

    let attempts = Arc::new(AtomicUsize::new(0));
    let guard_attempts = Arc::clone(&attempts);
    let guard: SendGuard = Arc::new(move || {
        let attempt = guard_attempts.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if attempt == 0 {
                Ok(())
            } else {
                Err(fleet_daemon::ServiceError::new(
                    ErrorCode::Unauthorized,
                    "the creator was narrowed",
                ))
            }
        })
    });
    let denied = tokio::time::timeout(
        Duration::from_secs(10),
        rig.kernel.sessions.send_turn_scheduled(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("must not steer"),
            &fleet_protocol::request::SendOptions {
                if_state: None,
                steer: true,
            },
            Provenance::Human,
            TurnId::new(),
            Some(guard),
        ),
    )
    .await
    .expect("the steer settles")
    .expect_err("a narrowed creator steered into the running turn");
    assert_eq!(denied.code, ErrorCode::Unauthorized);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        driver.steer_calls.load(Ordering::SeqCst),
        1,
        "the refused guard never reaches HarnessSession::steer"
    );
    assert!(
        matches!(rig.kernel.sessions.get(session.id).await.expect("session").state,
        fleet_core::model::SessionState::Running { turn } if turn == running)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn scheduled_guard_is_rechecked_after_busy_pause() {
    let rig = Rig::with_config(FakeConfig {
        chunks: 1,
        interval: Duration::from_secs(60),
        ..FakeConfig::default()
    })
    .await;
    let session = rig.session(PermissionMode::Ask).await;
    let running = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("held turn"),
        )
        .await
        .expect("first turn");
    let attempts = Arc::new(AtomicUsize::new(0));
    let guard_attempts = Arc::clone(&attempts);
    let guard: SendGuard = Arc::new(move || {
        let attempt = guard_attempts.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if attempt == 0 {
                Ok(())
            } else {
                Err(fleet_daemon::ServiceError::new(
                    ErrorCode::Unauthorized,
                    "caller floor dropped while busy",
                ))
            }
        })
    });
    let denied = tokio::time::timeout(
        Duration::from_secs(10),
        rig.kernel.sessions.send_turn_scheduled(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("must not send"),
            &fleet_protocol::request::SendOptions::default(),
            Provenance::Human,
            TurnId::new(),
            Some(guard),
        ),
    )
    .await
    .expect("guard aborts busy retry")
    .expect_err("narrowed caller");
    assert_eq!(denied.code, ErrorCode::Unauthorized);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(
        matches!(rig.kernel.sessions.get(session.id).await.expect("session").state,
        fleet_core::model::SessionState::Running { turn } if turn == running)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn guard_refuses_a_cold_resume_before_its_first_turn() {
    let rig = Rig::new().await;
    let session = rig.session(PermissionMode::Ask).await;
    rig.kernel.sessions.park(session.id).await.expect("park");
    let attempts = Arc::new(AtomicUsize::new(0));
    let guard_attempts = Arc::clone(&attempts);
    let guard: SendGuard = Arc::new(move || {
        guard_attempts.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Err(fleet_daemon::ServiceError::new(
                ErrorCode::Unauthorized,
                "caller floor dropped before resume",
            ))
        })
    });
    let denied = tokio::time::timeout(
        Duration::from_secs(10),
        rig.kernel.sessions.send_turn_with_options(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("must not send"),
            fleet_protocol::request::SendOptions::default(),
            Some(guard),
        ),
    )
    .await
    .expect("cold guard completes")
    .expect_err("refused first turn");
    assert_eq!(denied.code, ErrorCode::Unauthorized);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    // Refused before the harness is opened: no turn, and no process either
    // (the session stays parked rather than coming back idle).
    let after = rig.kernel.sessions.get(session.id).await.expect("session");
    assert!(after.last_turn.is_none());
    assert_eq!(after.state, fleet_core::model::SessionState::Parked);
    rig.kernel.shutdown().await;
}

// A direct send to a parked target can wait behind the only starting slot.
// Recheck the bound process after admission frees, before opening the target's
// harness, so a narrowed caller leaves it parked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_narrowed_while_its_direct_send_waits_for_admission_opens_no_harness() {
    let driver = RecordingDriver::new(FakeConfig::default(), Some(3));
    let open_gate = Arc::clone(&driver.open_gate);
    let config = DaemonConfig {
        limits: fleet_daemon::config::Limits {
            max_starting: 1,
            ..fleet_daemon::config::Limits::default()
        }
        .into(),
        ..DaemonConfig::default()
    };
    let rig = Rig::with_driver(config, Arc::clone(&driver) as Arc<dyn HarnessDriver>).await;
    let resuming_target = rig.session(PermissionMode::Ask).await;
    let creator = rig.session(PermissionMode::Ask).await;
    // A delegate of the caller's session: an agent's send may open it (a
    // person's parked tab only holds an agent's message).
    let target = rig.child(creator.id, PermissionMode::Ask).await;
    assert_eq!(driver.opens.load(Ordering::SeqCst), 3);

    let (mut caller_process, identity) = child();
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        creator.id,
        PermissionMode::Ask,
    );
    rig.kernel
        .sessions
        .park(target.id)
        .await
        .expect("park the send target");
    rig.kernel
        .sessions
        .park(resuming_target.id)
        .await
        .expect("park the session that will hold admission");

    let resume_kernel = Arc::clone(&rig.kernel);
    let resume_id = resuming_target.id;
    let resuming = tokio::spawn(async move {
        resume_kernel
            .sessions
            .resume(
                &RequestCtx::internal(),
                resume_id,
                fleet_protocol::StopScope::Session,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), open_gate.entered.notified())
        .await
        .expect("the resume holds the only starting slot");

    let mut ctx = RequestCtx::internal();
    ctx.caller = caller(identity, Some(creator.id));
    let send_kernel = Arc::clone(&rig.kernel);
    let send_id = target.id;
    let mut sending = tokio::spawn(async move {
        send_kernel
            .handle(
                &ctx,
                fleet_protocol::request::RequestBody::SendTurn {
                    if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                    session: send_id,
                    input: TurnInput::text("direct caller send"),
                    options: fleet_protocol::request::SendOptions::default(),
                    source_label: None,
                },
            )
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut sending)
            .await
            .is_err(),
        "the direct send remains pending while the only starting slot is held"
    );
    assert_eq!(
        rig.kernel
            .sessions
            .get(target.id)
            .await
            .expect("parked target")
            .state,
        fleet_core::model::SessionState::Parked
    );

    rig.kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    open_gate.release.notify_one();
    tokio::time::timeout(Duration::from_secs(30), resuming)
        .await
        .expect("the admission holder finishes")
        .expect("the resume task")
        .expect("the resume succeeds");

    let error = tokio::time::timeout(Duration::from_secs(30), sending)
        .await
        .expect("the send guard settles after admission")
        .expect("the send task")
        .expect_err("the narrowed caller cannot send");
    assert_eq!(error.code, ErrorCode::Unauthorized);
    assert!(error.message.contains("caller floor plan"), "{error}");
    let after = rig.kernel.sessions.get(target.id).await.expect("target");
    assert_eq!(after.state, fleet_core::model::SessionState::Parked);
    assert!(after.last_turn.is_none());
    assert_eq!(
        driver.opens.load(Ordering::SeqCst),
        4,
        "only the admission holder reopened; the target harness stayed closed"
    );

    caller_process.kill().await.expect("kill caller process");
    rig.kernel.shutdown().await;
}

// Pause after the initial check, narrow the bound caller, then let the normal
// guarded steer path continue. No reach check intervenes before the actor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_direct_steer_rechecks_after_the_caller_is_narrowed() {
    let driver = RecordingDriver::new(
        FakeConfig {
            chunks: 1,
            interval: Duration::from_secs(60),
            steer: true,
            ..FakeConfig::default()
        },
        None,
    );
    let rig = Rig::with_driver(
        DaemonConfig::default(),
        Arc::clone(&driver) as Arc<dyn HarnessDriver>,
    )
    .await;
    let target = rig.session(PermissionMode::Ask).await;
    let running = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            target.id,
            TurnInput::text("held running turn"),
        )
        .await
        .expect("start a running turn");
    wait_for_running(&rig.kernel, target.id).await;

    let (mut caller_process, identity) = child();
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        target.id,
        PermissionMode::Ask,
    );
    rig.kernel.test_gate_next_steer();
    let mut ctx = RequestCtx::internal();
    ctx.caller = caller(identity, Some(target.id));
    let request_kernel = Arc::clone(&rig.kernel);
    let request_id = target.id;
    let direct_steer = tokio::spawn(async move {
        request_kernel
            .handle(
                &ctx,
                fleet_protocol::request::RequestBody::Steer {
                    session: request_id,
                    input: TurnInput::text("must not reach harness"),
                    source_label: None,
                },
            )
            .await
    });

    tokio::time::timeout(
        Duration::from_secs(10),
        rig.kernel.test_wait_steer_authorized(),
    )
    .await
    .expect("the initial reach check passed before narrowing");
    rig.kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    rig.kernel.test_release_steer_authorized();

    let error = tokio::time::timeout(Duration::from_secs(10), direct_steer)
        .await
        .expect("the actor's reach check settles")
        .expect("the direct steer task")
        .expect_err("the narrowed caller is refused by the actor");
    assert_eq!(error.code, ErrorCode::Unauthorized);
    assert!(error.message.contains("caller floor plan"), "{error}");
    assert_eq!(
        driver.steer_calls.load(Ordering::SeqCst),
        0,
        "the actor refuses before HarnessSession::steer"
    );
    assert!(matches!(
        rig.kernel.sessions.get(target.id).await.expect("target").state,
        fleet_core::model::SessionState::Running { turn } if turn == running
    ));

    caller_process.kill().await.expect("kill caller process");
    rig.kernel.shutdown().await;
}

// A socket steer takes its provenance from the caller's class:
// an agent caller's steer leaves the target's open question for the person;
// the person's own steer settles it as answered in chat.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_persons_socket_steer_settles_an_open_question() {
    const ASK_ASYNC: &str = r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "text"}, "required": true}]"#;
    const GATE: &str = r#"[{"id":"gate","prompt":"Continue?","input":{"kind":"text"}}]"#;
    let driver = RecordingDriver::new(
        FakeConfig {
            steer: true,
            ..FakeConfig::default()
        },
        None,
    );
    let rig = Rig::with_driver(
        DaemonConfig::default(),
        Arc::clone(&driver) as Arc<dyn HarnessDriver>,
    )
    .await;
    let target = rig.session(PermissionMode::Ask).await;
    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            target.id,
            TurnInput::text(format!("ask\n!ask-async {ASK_ASYNC}\n!ask {GATE}")),
        )
        .await
        .expect("start a running turn");
    let open = || async {
        rig.kernel
            .sessions
            .detail(target.id)
            .await
            .expect("detail")
            .pending_approvals
            .len()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while open().await != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both questions open");
    let steer = |caller: Caller, text: &'static str| {
        let kernel = Arc::clone(&rig.kernel);
        let id = target.id;
        async move {
            let mut ctx = RequestCtx::internal();
            ctx.caller = caller;
            kernel
                .handle(
                    &ctx,
                    fleet_protocol::request::RequestBody::Steer {
                        session: id,
                        input: TurnInput::text(text),
                        source_label: None,
                    },
                )
                .await
        }
    };

    // An agent caller in reach: its steer is delivered, and the question
    // stays open.
    let (mut caller_process, identity) = child();
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        target.id,
        PermissionMode::Ask,
    );
    steer(caller(identity, Some(target.id)), "an agent's note")
        .await
        .expect("the agent's steer is delivered");
    assert_eq!(open().await, 2, "an agent's steer leaves the question open");

    // The person's steer settles it.
    steer(Caller::Person, "the person's reply")
        .await
        .expect("the person's steer is delivered");
    assert_eq!(
        open().await,
        1,
        "the person's steer settles the async question"
    );

    caller_process.kill().await.expect("kill caller process");
    rig.kernel.shutdown().await;
}

// A socket send that steers takes its provenance from the caller's class too
//: an agent's `send --steer` leaves the target's open question
// for the person; the person's settles it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_persons_steering_send_settles_an_open_question() {
    const ASK_ASYNC: &str = r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "text"}, "required": true}]"#;
    const GATE: &str = r#"[{"id":"gate","prompt":"Continue?","input":{"kind":"text"}}]"#;
    let driver = RecordingDriver::new(
        FakeConfig {
            steer: true,
            ..FakeConfig::default()
        },
        None,
    );
    let rig = Rig::with_driver(
        DaemonConfig::default(),
        Arc::clone(&driver) as Arc<dyn HarnessDriver>,
    )
    .await;
    let target = rig.session(PermissionMode::Ask).await;
    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            target.id,
            TurnInput::text(format!("ask\n!ask-async {ASK_ASYNC}\n!ask {GATE}")),
        )
        .await
        .expect("start a running turn");
    let open = || async {
        rig.kernel
            .sessions
            .detail(target.id)
            .await
            .expect("detail")
            .pending_approvals
            .len()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while open().await != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both questions open");
    let send = |caller: Caller, text: &'static str| {
        let kernel = Arc::clone(&rig.kernel);
        let id = target.id;
        async move {
            let mut ctx = RequestCtx::internal();
            ctx.caller = caller;
            kernel
                .handle(
                    &ctx,
                    fleet_protocol::request::RequestBody::SendTurn {
                        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                        session: id,
                        input: TurnInput::text(text),
                        options: fleet_core::model::SendOptions {
                            if_state: None,
                            steer: true,
                        },
                        source_label: None,
                    },
                )
                .await
        }
    };
    let (mut caller_process, identity) = child();
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        target.id,
        PermissionMode::Ask,
    );
    send(
        caller(identity, Some(target.id)),
        "an agent's steering send",
    )
    .await
    .expect("the agent's send is steered in");
    assert_eq!(open().await, 2, "an agent's send leaves the question open");
    send(Caller::Person, "the person's steering send")
        .await
        .expect("the person's send is steered in");
    assert_eq!(
        open().await,
        1,
        "the person's send settles the async question"
    );
    caller_process.kill().await.expect("kill caller process");
    rig.kernel.shutdown().await;
}

// A session an agent creates through the socket (`fleet session new`) has no
// parent, like a person's tab. The agent's explicit send to it, once parked,
// resumes it and is delivered, though its provenance is the agent's
//; only the broker's reports and mail wait for a person.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agents_explicit_send_resumes_a_parked_session_it_created() {
    let rig = Rig::new().await;
    let creator = rig.session(PermissionMode::Ask).await;
    let (mut caller_process, identity) = child();
    let _binding = rig.kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        creator.id,
        PermissionMode::Ask,
    );
    let mut ctx = RequestCtx::internal();
    ctx.caller = caller(identity, Some(creator.id));
    let created = match rig
        .kernel
        .handle(
            &ctx,
            fleet_protocol::request::RequestBody::CreateSession(rig.request(PermissionMode::Ask)),
        )
        .await
        .expect("the agent creates a session")
    {
        fleet_protocol::response::ResponseBody::Session(session) => session,
        other => panic!("unexpected response: {other:?}"),
    };
    assert_eq!(
        created.parent, None,
        "an agent's socket session has no parent"
    );
    rig.kernel
        .sessions
        .park(created.id)
        .await
        .expect("park the agent's session");
    rig.kernel
        .handle(
            &ctx,
            fleet_protocol::request::RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session: created.id,
                input: TurnInput::text("lead, continue"),
                options: fleet_core::model::SendOptions::default(),
                source_label: None,
            },
        )
        .await
        .expect("the agent's send is delivered");
    assert!(
        rig.kernel.sessions.is_live(created.id),
        "the send resumed the parked session"
    );
    caller_process.kill().await.expect("kill caller process");
    rig.kernel.shutdown().await;
}

// For a live target the send's guard is checked again by the session's actor
// right before the turn starts: the command can wait in its queue, and a
// creator narrowed after the first check starts no turn.
#[tokio::test]
async fn the_actor_rechecks_a_guard_before_starting_a_live_turn() {
    let rig = Rig::new().await;
    let session = rig.session(PermissionMode::Ask).await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let guard_attempts = Arc::clone(&attempts);
    let guard: SendGuard = Arc::new(move || {
        let attempt = guard_attempts.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if attempt == 0 {
                Ok(())
            } else {
                Err(fleet_daemon::ServiceError::new(
                    ErrorCode::Unauthorized,
                    "the creator was narrowed",
                ))
            }
        })
    });
    let denied = rig
        .kernel
        .sessions
        .send_turn_scheduled(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("must not start"),
            &fleet_protocol::request::SendOptions::default(),
            Provenance::Human,
            TurnId::new(),
            Some(guard),
        )
        .await
        .expect_err("the actor started a turn without checking again");
    assert_eq!(denied.code, ErrorCode::Unauthorized);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let after = rig.kernel.sessions.get(session.id).await.expect("session");
    assert!(after.last_turn.is_none());
    rig.kernel.shutdown().await;
}

/// Contract tests exercise reach at the request boundary. The child process
/// is a real, live process so the credential registry validates both its pid
/// and start time just as it does for a socket caller.
mod request_contracts {
    #![expect(
        clippy::expect_used,
        reason = "contract tests panic when setup or a checked result fails"
    )]

    use super::*;
    use std::path::Path;

    use fleet_core::Change;
    use fleet_core::event::{Decision, DecisionEffect, EventKind};
    use fleet_core::model::{OnRestart, SessionState};
    use fleet_core::plugins::PluginPatch;
    use fleet_daemon::bus::{Delivery, Subscription};
    use fleet_daemon::credentials::ProcessGuard;
    use fleet_protocol::PageRequest;
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_protocol::request::{RequestBody, RequestMeta, SessionFilter, StopScope};
    use fleet_protocol::response::ResponseBody;
    use fleet_store::WriteCmd;
    use futures::FutureExt as _;

    const CALL_TIMEOUT: Duration = Duration::from_secs(10);
    const HELD_TURN: &str = r#"hold
!ask [{"id":"question","prompt":"Continue?","input":{"kind":"text"}}]"#;

    fn lifecycle_driver() -> Arc<RecordingDriver> {
        RecordingDriver::new(
            FakeConfig {
                plan: true,
                ..Default::default()
            },
            None,
        )
    }

    fn request_caller(caller: Caller) -> RequestCtx {
        let mut ctx = RequestCtx::internal();
        ctx.caller = caller;
        ctx
    }

    async fn assert_same_refusal(
        kernel: &Kernel,
        ctx: &RequestCtx,
        target: SessionId,
        request: RequestBody,
    ) {
        let send = send_refusal(kernel, ctx, target).await;
        let error = denied(kernel, ctx, request).await;
        assert_eq!((error.code, error.message), (send.code, send.message));
    }

    async fn send_refusal(
        kernel: &Kernel,
        ctx: &RequestCtx,
        target: SessionId,
    ) -> fleet_daemon::ServiceError {
        denied(
            kernel,
            ctx,
            RequestBody::SendTurn {
                session: target,
                input: TurnInput::text("continue"),
                options: fleet_protocol::request::SendOptions::default(),
                if_busy: fleet_protocol::request::SendTurnIfBusy::default(),
                source_label: None,
            },
        )
        .await
    }

    fn assert_public_refusal(error: &fleet_daemon::ServiceError, id: SessionId, path: &Path) {
        assert_eq!(error.code, ErrorCode::Unauthorized);
        assert!(!error.message.contains(&id.to_string()));
        assert!(!error.message.to_ascii_lowercase().contains("ask"));
        assert!(!error.message.contains(path.to_str().expect("fixture path")));
    }

    async fn delegate_for_stop(
        kernel: &Kernel,
        parent: SessionId,
        prompt: &str,
        mode: &str,
        status: &str,
    ) -> SessionId {
        let result = kernel
            .broker
            .tool_host(parent)
            .call(
                fleet_harness::ToolCallCtx::default(),
                "fleet_delegate",
                serde_json::json!({"prompt": prompt, "permission_mode": mode}),
            )
            .await;
        assert!(!result.is_error, "{}", result.text);
        let result: serde_json::Value =
            serde_json::from_str(&result.text).expect("delegate result");
        assert_eq!(result["status"], status);
        result["delegate"]
            .as_str()
            .expect("delegate ID")
            .parse()
            .expect("session ID")
    }

    fn watch_lifecycle(kernel: &Kernel) -> Subscription {
        kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("events")
    }

    fn ancestor_notices(sub: &mut Subscription, code: &str) -> Vec<SessionId> {
        lifecycle_notices(sub, |notice_code| notice_code == code)
    }

    fn assert_no_ancestor_notices(sub: &mut Subscription) {
        let notices = lifecycle_notices(sub, |code| {
            matches!(code, "ancestor_interrupted" | "ancestor_stopped")
        });
        assert_eq!(notices, Vec::<SessionId>::new());
    }

    fn lifecycle_notices(
        sub: &mut Subscription,
        matches_code: impl Fn(&str) -> bool,
    ) -> Vec<SessionId> {
        let mut notices = Vec::new();
        while let Some(Some(delivery)) = sub.next().now_or_never() {
            assert!(!matches!(delivery, Delivery::Lagged));
            if let Delivery::Event(entry) = delivery
                && let EventBody::Session { event, .. } = entry.body.as_ref()
                && let EventKind::Notice { notice } = &event.kind
                && matches_code(&notice.code)
            {
                notices.push(event.session);
            }
        }
        notices
    }

    async fn hold_turn(kernel: &Kernel, id: SessionId) -> Session {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(HELD_TURN))
            .await
            .expect("start turn");
        wait_for_state(kernel, id, |state| {
            matches!(state, SessionState::AwaitingApproval { .. })
        })
        .await
    }

    async fn wait_gate(gate: tokio::sync::oneshot::Receiver<()>) {
        tokio::time::timeout(CALL_TIMEOUT, gate)
            .await
            .expect("request reaches the check")
            .expect("check stays active");
    }

    async fn wait_for_mode(kernel: &Kernel, target: SessionId, mode: PermissionMode) -> Session {
        tokio::time::timeout(CALL_TIMEOUT, async {
            loop {
                let row = kernel
                    .sessions
                    .get(target)
                    .await
                    .expect("session after check");
                if row.permission_mode == mode {
                    break row;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("apply session mode")
    }

    #[tokio::test]
    async fn live_admission_requires_settled_mode() {
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(DaemonConfig::default(), driver.clone()).await;
        let kernel = &rig.kernel;
        let limited = request_caller(Caller::Unverified);
        for interrupt in [true, false] {
            let (sink_reply, sink) = tokio::sync::oneshot::channel();
            *driver.lifecycle.next_sink.lock() = Some(sink_reply);
            let target = rig.session(PermissionMode::Plan).await.id;
            let sink = sink.await.expect("session event sink");
            hold_turn(kernel, target).await;
            let request = || {
                if interrupt {
                    RequestBody::Interrupt {
                        session: target,
                        scope: StopScope::Session,
                    }
                } else {
                    RequestBody::StopSession {
                        id: target,
                        scope: StopScope::Session,
                    }
                }
            };
            let counter = if interrupt {
                &driver.lifecycle.interrupts
            } else {
                &driver.lifecycle.closes
            };
            let (entered, release) = kernel.sessions.lifecycle_admission_pause().arm(target);
            let mut events = watch_lifecycle(kernel);
            let (refused, before) = tokio::join!(denied(kernel, &limited, request()), async {
                wait_gate(entered).await;
                let before = kernel.sessions.get(target).await.expect("session at check");
                sink.send(fleet_harness::HarnessEvent::PermissionMode(
                    PermissionMode::Ask,
                ))
                .await
                .expect("report session mode");
                release.send(()).expect("continue request");
                before
            });
            assert_eq!(refused.message, "The session mode is not settled.");
            let after = wait_for_mode(kernel, target, PermissionMode::Ask).await;
            assert_eq!(
                (after.state, after.interrupted, after.native),
                (before.state, before.interrupted, before.native)
            );
            assert_no_ancestor_notices(&mut events);
            assert_eq!(counter.load(Ordering::SeqCst), 0);
            sink.send(fleet_harness::HarnessEvent::PermissionMode(
                PermissionMode::Plan,
            ))
            .await
            .expect("report session mode");
            wait_for_mode(kernel, target, PermissionMode::Plan).await;
            call(kernel, &limited, request())
                .await
                .expect("apply request");
            assert_eq!(counter.load(Ordering::SeqCst), 1);
        }
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn tree_interrupt_checks_the_root() {
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(DaemonConfig::default(), driver.clone()).await;
        let kernel = &rig.kernel;
        let root = rig.session(PermissionMode::Ask).await;
        let mut branch = root.clone();
        branch.id = SessionId::new();
        branch.parent = Some(root.id);
        branch.depth = 1;
        branch.state = SessionState::Parked;
        let mut child = branch.clone();
        child.parent = Some(branch.id);
        child.depth = 2;
        let rows = std::iter::once(WriteCmd::UpsertSession(branch.clone()))
            .chain((0..8192).map(|_| {
                let mut row = child.clone();
                row.id = SessionId::new();
                WriteCmd::UpsertSession(row)
            }))
            .collect();
        let store = &kernel.deps.store;
        store
            .write(WriteCmd::Batch(rows))
            .await
            .expect("save tree rows");
        let root = hold_turn(kernel, root.id).await;
        let request = || RequestBody::Interrupt {
            session: root.id,
            scope: StopScope::Tree,
        };
        let mut events = watch_lifecycle(kernel);
        denied(kernel, &request_caller(Caller::Unverified), request()).await;
        assert_eq!(kernel.sessions.get(root.id).await.expect("root"), root);
        assert_no_ancestor_notices(&mut events);
        assert_eq!(driver.lifecycle.interrupts.load(Ordering::SeqCst), 0);
        let person = request_caller(Caller::Person);
        let limit = call(kernel, &person, request())
            .await
            .expect_err("tree has too many sessions");
        assert_eq!(limit.code, ErrorCode::ResourceExhausted);
        branch.parent = None;
        branch.depth = 0;
        store
            .write(WriteCmd::UpsertSession(branch))
            .await
            .expect("save tree rows");
        call(kernel, &person, request())
            .await
            .expect("interrupt the tree");
        assert_eq!(driver.lifecycle.interrupts.load(Ordering::SeqCst), 1);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn acp_disconnect_preserves_unadmitted_close() {
        let mut driver = lifecycle_driver();
        Arc::get_mut(&mut driver)
            .expect("driver for this test")
            .kind = HarnessKind::Acp;
        let rig = Rig::with_driver(
            DaemonConfig {
                limits: fleet_daemon::config::Limits {
                    max_tree_concurrency: 1,
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            },
            driver.clone(),
        )
        .await;
        let kernel = &rig.kernel;
        let person = request_caller(Caller::Person);
        let mut spec = rig.request(PermissionMode::Plan);
        spec.harness.kind = HarnessKind::Acp;
        spec.harness.agent = Some("fake".into());
        for descendant in [false, true] {
            let root = kernel
                .sessions
                .create(&person, spec.clone())
                .await
                .expect("root")
                .id;
            let target = if descendant {
                kernel
                    .sessions
                    .create_child(&person, root, spec.clone())
                    .await
                    .expect("child")
                    .id
            } else {
                root
            };
            let extra = if descendant {
                None
            } else {
                let running = delegate_for_stop(kernel, root, HELD_TURN, "plan", "running").await;
                let queued =
                    delegate_for_stop(kernel, root, "Record a turn.", "plan", "queued").await;
                Some((running, queued))
            };
            let request = || RequestBody::StopSession {
                id: root,
                scope: StopScope::Tree,
            };
            let pause = kernel.sessions.lifecycle_admission_pause();
            let (entered, release) = pause.arm(target);
            let mut abandoned = Box::pin(call(kernel, &person, request()));
            tokio::select! {
                () = wait_gate(entered) => {},
                result = &mut abandoned => panic!("request ended before the check: {result:?}"),
            }
            let snapshot = kernel.sessions.get(target).await.expect("session at check");
            let closes = driver.lifecycle.closes.load(Ordering::SeqCst);
            let queue = kernel
                .broker
                .list_queued(&PageRequest::default())
                .expect("queue at check");
            if let Some((_, queued)) = extra {
                assert_eq!(queue.items.len(), 1);
                assert_eq!(queue.items[0].child, queued);
            }
            let mut events = watch_lifecycle(kernel);
            drop(abandoned);
            let (entered, accept) = pause.arm(target);
            release.send(()).expect("continue request");
            let (result, ()) = tokio::join!(call(kernel, &person, request()), async {
                wait_gate(entered).await;
                assert_eq!(
                    kernel
                        .sessions
                        .get(target)
                        .await
                        .expect("session after check"),
                    snapshot
                );
                assert_eq!(
                    kernel
                        .broker
                        .list_queued(&PageRequest::default())
                        .expect("queue after check"),
                    queue
                );
                assert_no_ancestor_notices(&mut events);
                assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes);
                accept.send(()).expect("apply request");
            });
            result.expect("request completes");
            let noticed = if let Some((running, _)) = extra {
                assert_eq!(kernel.broker.tree_stats(root).queued, 0);
                vec![running]
            } else {
                vec![target]
            };
            assert_eq!(
                driver.lifecycle.closes.load(Ordering::SeqCst),
                closes + 1 + usize::from(extra.is_some())
            );
            assert_eq!(ancestor_notices(&mut events, "ancestor_stopped"), noticed);
        }
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn cold_descendant_notice_follows_commit() {
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(DaemonConfig::default(), driver.clone()).await;
        let kernel = &rig.kernel;
        let store = &kernel.deps.store;
        let root = rig.session(PermissionMode::Plan).await.id;
        let target = rig.child(root, PermissionMode::Plan).await.id;
        let limited = request_caller(Caller::Unverified);
        let person = request_caller(Caller::Person);
        call(kernel, &person, RequestBody::ParkSession { id: target })
            .await
            .expect("park child");
        let request = || RequestBody::StopSession {
            id: root,
            scope: StopScope::Tree,
        };
        let read_row = || store.read(move |conn| fleet_store::sessions::get(conn, target));
        let pause = kernel.sessions.lifecycle_admission_pause();
        let (entered, release) = pause.arm(target);
        let mut events = watch_lifecycle(kernel);
        let (_, (before, closes)) = tokio::join!(denied(kernel, &limited, request()), async {
            wait_gate(entered).await;
            let mut before = read_row().await.expect("read row").expect("child");
            assert_eq!(before.state, SessionState::Parked);
            before.set_permission_mode(PermissionMode::Ask);
            store
                .write(WriteCmd::UpsertSession(before.clone()))
                .await
                .expect("save mode");
            let closes = driver.lifecycle.closes.load(Ordering::SeqCst);
            release.send(()).expect("continue request");
            (before, closes)
        });
        assert_eq!(read_row().await.expect("read row"), Some(before.clone()));
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes);
        assert_no_ancestor_notices(&mut events);

        let (entered, release) = pause.arm(target);
        let (result, ()) = tokio::join!(call(kernel, &person, request()), async {
            wait_gate(entered).await;
            let (writer_entered, writer_held) = tokio::sync::oneshot::channel();
            let writer_entered = parking_lot::Mutex::new(Some(writer_entered));
            let (release_writer, writer_release) = std::sync::mpsc::channel();
            let writer_release = parking_lot::Mutex::new(writer_release);
            let writer_store = store.clone();
            let writer = tokio::spawn(async move {
                writer_store
                    .write_if(WriteCmd::Batch(Vec::new()), move || {
                        writer_entered
                            .lock()
                            .take()
                            .expect("writer check")
                            .send(())
                            .expect("writer ready");
                        writer_release.lock().recv_timeout(CALL_TIMEOUT).is_ok()
                    })
                    .await
            });
            wait_gate(writer_held).await;
            release.send(()).expect("continue request");
            tokio::time::timeout(CALL_TIMEOUT, async {
                while store.stats().queue_depth == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("request queues the row write");
            assert_eq!(read_row().await.expect("read row"), Some(before));
            assert_no_ancestor_notices(&mut events);
            release_writer.send(()).expect("resume writer");
            writer.await.expect("writer task").expect("writer resumes");
            tokio::time::timeout(CALL_TIMEOUT, async {
                while let Some(delivery) = events.next().await {
                    if let Delivery::Event(entry) = delivery
                        && let EventBody::Session { event, .. } = entry.body.as_ref()
                        && let EventKind::Notice { notice } = &event.kind
                        && notice.code == "ancestor_stopped"
                        && event.session == target
                    {
                        return;
                    }
                }
                panic!("session notice missing");
            })
            .await
            .expect("receive session notice");
            assert_eq!(
                read_row().await.expect("read row").expect("child").state,
                SessionState::Stopped
            );
        });
        result.expect("stop child");
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes);
        assert_no_ancestor_notices(&mut events);
        kernel.shutdown().await;
    }

    async fn tree_for_admission(
        mode: PermissionMode,
    ) -> (Rig, Arc<RecordingDriver>, SessionId, SessionId) {
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(
            DaemonConfig {
                limits: fleet_daemon::config::Limits {
                    max_tree_concurrency: 1,
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            },
            driver.clone(),
        )
        .await;
        let root = rig.session(mode).await.id;
        let running = delegate_for_stop(&rig.kernel, root, HELD_TURN, "plan", "running").await;
        let queued = delegate_for_stop(&rig.kernel, root, "Record a turn.", "plan", "queued").await;
        let store = &rig.kernel.deps.store;
        tokio::time::timeout(CALL_TIMEOUT, async {
            loop {
                let child = store
                    .read(move |conn| fleet_store::sessions::get(conn, running))
                    .await
                    .expect("read child");
                if child.is_some_and(|child| {
                    matches!(child.state, SessionState::AwaitingApproval { .. })
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("save child state");
        store.flush().await.expect("commit pending rows");
        (rig, driver, root, queued)
    }

    fn stop_tree_request(id: SessionId) -> RequestBody {
        RequestBody::StopSession {
            id,
            scope: StopScope::Tree,
        }
    }

    async fn accept_tree_stop(
        kernel: &Kernel,
        driver: &RecordingDriver,
        ctx: &RequestCtx,
        root: SessionId,
    ) {
        let (entered, release) = kernel.sessions.lifecycle_admission_pause().arm(root);
        let closes = driver.lifecycle.closes.load(Ordering::SeqCst);
        driver.lifecycle.pause_close.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(call(kernel, ctx, stop_tree_request(root)), async {
            wait_gate(entered).await;
            release.send(()).expect("continue request");
            tokio::time::timeout(CALL_TIMEOUT, driver.lifecycle.close_gate.entered.notified())
                .await
                .expect("root starts closing");
            assert_eq!(kernel.broker.tree_stats(root).queued, 0);
            assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes + 1);
            driver.lifecycle.close_gate.release.notify_one();
        });
        result.expect("stop the tree");
    }

    #[tokio::test]
    async fn tree_commit_requires_current_floor() {
        let (rig, driver, root, queued) = tree_for_admission(PermissionMode::Ask).await;
        let kernel = &rig.kernel;
        let credentials = &kernel.deps.credentials;
        let pid = std::process::id();
        let start_time = fleet_proc::process_start_time(pid).expect("process start time");
        let _binding = credentials.bind_process(pid, start_time, root, PermissionMode::Ask);
        let identity = ProcessIdentity { pid, start_time };
        let ctx = request_caller(super::caller(identity, Some(root)));
        let (entered, release) = kernel.sessions.lifecycle_admission_pause().arm(root);
        let mut events = watch_lifecycle(kernel);
        let read_queue = || {
            kernel
                .broker
                .list_queued(&PageRequest::default())
                .expect("queue")
        };
        let (error, before) = tokio::join!(denied(kernel, &ctx, stop_tree_request(root)), async {
            wait_gate(entered).await;
            credentials.lower_floor(identity, PermissionMode::Plan);
            let before = (kernel.sessions.get(root).await.expect("root"), read_queue());
            release.send(()).expect("continue request");
            before
        });
        assert_public_refusal(&error, queued, rig.home.path());
        assert_eq!(
            (kernel.sessions.get(root).await.expect("root"), read_queue()),
            before
        );
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), 0);
        assert_no_ancestor_notices(&mut events);
        accept_tree_stop(kernel, &driver, &request_caller(Caller::Person), root).await;
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn tree_admission_requires_stable_selection() {
        let (rig, driver, root, queued) = tree_for_admission(PermissionMode::Plan).await;
        let kernel = &rig.kernel;
        let ctx = request_caller(Caller::Unverified);
        let person = request_caller(Caller::Person);
        let child = rig.child(root, PermissionMode::Plan).await.id;
        call(kernel, &person, RequestBody::ParkSession { id: child })
            .await
            .expect("park child");
        let child = kernel.sessions.get(child).await.expect("child");
        let store = &kernel.deps.store;
        let read_queue = || {
            kernel
                .broker
                .list_queued(&PageRequest::default())
                .expect("queue")
        };
        let closes = driver.lifecycle.closes.load(Ordering::SeqCst);
        for change_member in [true, false] {
            let (entered, release) = kernel.sessions.lifecycle_admission_pause().arm(root);
            let mut events = watch_lifecycle(kernel);
            let (error, (changed, before, queue)) =
                tokio::join!(denied(kernel, &ctx, stop_tree_request(root)), async {
                    wait_gate(entered).await;
                    let mut changed = child.clone();
                    if change_member {
                        changed.parent = None;
                        changed.root = child.id;
                        changed.depth = 0;
                    } else {
                        changed.set_permission_mode(PermissionMode::Ask);
                    }
                    store
                        .write(WriteCmd::UpsertSession(changed.clone()))
                        .await
                        .expect("save tree rows");
                    let before = kernel.sessions.get(root).await.expect("root");
                    let queue = read_queue();
                    release.send(()).expect("continue request");
                    (changed, before, queue)
                });
            assert_public_refusal(&error, queued, rig.home.path());
            assert_eq!(kernel.sessions.get(root).await.expect("root"), before);
            assert_eq!(kernel.sessions.get(child.id).await.expect("child"), changed);
            assert_eq!(read_queue(), queue);
            assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes);
            assert_no_ancestor_notices(&mut events);
            store
                .write(WriteCmd::UpsertSession(child.clone()))
                .await
                .expect("save tree rows");
        }
        accept_tree_stop(kernel, &driver, &ctx, root).await;
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn interrupt_checks_every_target_before_any_notice() {
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(DaemonConfig::default(), driver.clone()).await;
        let kernel = &rig.kernel;
        let limited = request_caller(Caller::Unverified);
        let person = request_caller(Caller::Person);
        let root = rig.session(PermissionMode::Plan).await;
        let child = rig.child(root.id, PermissionMode::Ask).await;
        let root_running = hold_turn(kernel, root.id).await;
        let child_running = hold_turn(kernel, child.id).await;
        let mut events = watch_lifecycle(kernel);

        assert_same_refusal(
            kernel,
            &limited,
            child.id,
            RequestBody::Interrupt {
                session: child.id,
                scope: StopScope::Session,
            },
        )
        .await;
        let refusal = denied(
            kernel,
            &limited,
            RequestBody::Interrupt {
                session: root.id,
                scope: StopScope::Tree,
            },
        )
        .await;
        assert_public_refusal(&refusal, child.id, rig.home.path());
        assert_eq!(
            kernel.sessions.get(root.id).await.expect("root").state,
            root_running.state
        );
        assert_eq!(
            kernel.sessions.get(child.id).await.expect("child").state,
            child_running.state
        );
        assert_eq!(driver.lifecycle.interrupts.load(Ordering::SeqCst), 0);
        assert_eq!(
            ancestor_notices(&mut events, "ancestor_interrupted"),
            Vec::<SessionId>::new()
        );

        call(
            kernel,
            &limited,
            RequestBody::Interrupt {
                session: root.id,
                scope: StopScope::Session,
            },
        )
        .await
        .expect("interrupt the root");
        wait_for_state(kernel, root.id, |state| *state == SessionState::Idle).await;
        call(
            kernel,
            &person,
            RequestBody::Interrupt {
                session: root.id,
                scope: StopScope::Tree,
            },
        )
        .await
        .expect("interrupt the tree");
        wait_for_state(kernel, child.id, |state| *state == SessionState::Idle).await;
        assert_eq!(driver.lifecycle.interrupts.load(Ordering::SeqCst), 2);
        assert_eq!(
            ancestor_notices(&mut events, "ancestor_interrupted"),
            [child.id]
        );
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn stop_checks_every_target_before_queue_or_provider_effects() {
        let config = DaemonConfig {
            limits: fleet_daemon::config::Limits {
                max_tree_concurrency: 1,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(config, driver.clone()).await;
        let kernel = &rig.kernel;
        let limited = request_caller(Caller::Unverified);
        let person = request_caller(Caller::Person);
        let root = rig.session(PermissionMode::Plan).await;
        let child = rig.child(root.id, PermissionMode::Ask).await;
        delegate_for_stop(kernel, root.id, HELD_TURN, "plan", "running").await;
        delegate_for_stop(kernel, root.id, "next task", "plan", "queued").await;
        let upload = kernel
            .attachments
            .stage(root.id, "notes.txt".into(), b"pending".to_vec())
            .await
            .expect("stage upload");
        let child_upload = kernel
            .attachments
            .stage(child.id, "child.txt".into(), b"pending".to_vec())
            .await
            .expect("stage child upload");
        let mut events = watch_lifecycle(kernel);
        let before = kernel.sessions.get(child.id).await.expect("child");
        let stop = |id, scope| RequestBody::StopSession { id, scope };
        assert_same_refusal(
            kernel,
            &limited,
            child.id,
            stop(child.id, StopScope::Session),
        )
        .await;
        let refusal = denied(kernel, &limited, stop(root.id, StopScope::Tree)).await;
        assert_public_refusal(&refusal, child.id, rig.home.path());
        assert_eq!(kernel.sessions.get(child.id).await.expect("child"), before);
        assert!(kernel.sessions.is_live(root.id));
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), 0);
        assert_eq!(
            ancestor_notices(&mut events, "ancestor_stopped"),
            Vec::<SessionId>::new()
        );
        assert_eq!(kernel.broker.tree_stats(root.id).queued, 1);
        assert_eq!(std::fs::read(&upload.path).expect("upload"), b"pending");
        assert_eq!(
            std::fs::read(&child_upload.path).expect("child upload"),
            b"pending"
        );

        call(kernel, &person, RequestBody::ParkSession { id: child.id })
            .await
            .expect("park the child");
        let cold = kernel.sessions.get(child.id).await.expect("parked child");
        assert_eq!(cold.state, SessionState::Parked);
        assert_same_refusal(
            kernel,
            &limited,
            child.id,
            stop(child.id, StopScope::Session),
        )
        .await;
        assert_eq!(
            kernel.sessions.get(child.id).await.expect("parked child"),
            cold
        );
        call(kernel, &person, stop(root.id, StopScope::Tree))
            .await
            .expect("stop the tree");
        assert_eq!(kernel.broker.tree_stats(root.id).queued, 0);
        assert!(!upload.path.exists());
        assert_eq!(
            kernel
                .sessions
                .get(child.id)
                .await
                .expect("stopped child")
                .state,
            SessionState::Stopped
        );

        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn tree_refusal_text_is_fixed() {
        let config = DaemonConfig {
            limits: fleet_daemon::config::Limits {
                max_tree_concurrency: 1,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(config, driver.clone()).await;
        let kernel = &rig.kernel;
        let limited = request_caller(Caller::Unverified);
        let person = request_caller(Caller::Person);
        let stop = |id, scope| RequestBody::StopSession { id, scope };
        let root = rig.session(PermissionMode::FullAccess).await;
        delegate_for_stop(kernel, root.id, HELD_TURN, "plan", "running").await;
        let queued = delegate_for_stop(kernel, root.id, "next task", "ask", "queued").await;
        call(kernel, &person, RequestBody::ParkSession { id: root.id })
            .await
            .expect("park the root");
        let parked = kernel
            .sessions
            .update_settings(
                root.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Plan),
                None,
            )
            .await
            .expect("change the parked root's mode");
        let closes = driver.lifecycle.closes.load(Ordering::SeqCst);
        let mut events = watch_lifecycle(kernel);
        let queued_before = kernel
            .broker
            .list_queued(&PageRequest::default())
            .expect("queue");
        assert_eq!(queued_before.items.len(), 1);
        assert_eq!(queued_before.items[0].child, queued);
        let refusal = denied(kernel, &limited, stop(root.id, StopScope::Tree)).await;
        assert_public_refusal(&refusal, queued, rig.home.path());
        assert_eq!(kernel.sessions.get(root.id).await.expect("root"), parked);
        assert_eq!(
            kernel
                .broker
                .list_queued(&PageRequest::default())
                .expect("queue"),
            queued_before
        );
        assert_eq!(
            kernel
                .sessions
                .get(queued)
                .await
                .expect_err("delegate stays queued")
                .code,
            ErrorCode::NotFound
        );
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes);
        assert_eq!(
            ancestor_notices(&mut events, "ancestor_stopped"),
            Vec::<SessionId>::new()
        );
        call(kernel, &person, stop(root.id, StopScope::Tree))
            .await
            .expect("stop the tree");
        assert_eq!(kernel.broker.tree_stats(root.id).queued, 0);
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes + 1);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn tree_refusal_stops_new_admissions() {
        for interrupt in [false, true] {
            let driver = lifecycle_driver();
            let rig = Rig::with_driver(DaemonConfig::default(), driver.clone()).await;
            let kernel = &rig.kernel;
            let owner = rig.session(PermissionMode::Ask).await.id;
            let root = rig.session(PermissionMode::Plan).await.id;
            let refusing = rig.child(root, PermissionMode::Ask).await.id;
            for _ in 0..17 {
                rig.child(root, PermissionMode::Plan).await;
            }
            let store = &kernel.deps.store;
            let (nodes, _) = store
                .read(move |conn| fleet_store::sessions::descendants(conn, root, 18))
                .await
                .expect("read tree");
            if interrupt {
                for node in &nodes {
                    hold_turn(kernel, node.id).await;
                }
            }
            store.flush().await.expect("commit pending rows");
            assert!(nodes.iter().take(16).any(|node| node.id == refusing));
            let mut others = nodes
                .iter()
                .map(|node| node.id)
                .filter(|id| *id != refusing);
            let pending = others.next().expect("pending session");
            let last = others.next_back().expect("last session");
            let read = |id| async move { kernel.sessions.get(id).await.expect("read session") };
            let calls = if interrupt {
                &driver.lifecycle.interrupts
            } else {
                &driver.lifecycle.closes
            };
            let credentials = &kernel.deps.credentials;
            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).expect("process start time");
            let _binding = credentials.bind_process(pid, start_time, owner, PermissionMode::Ask);
            let identity = ProcessIdentity { pid, start_time };
            let ctx = request_caller(super::caller(identity, Some(owner)));
            let request = |id, scope| {
                if interrupt {
                    RequestBody::Interrupt { session: id, scope }
                } else {
                    RequestBody::StopSession { id, scope }
                }
            };

            let pause = kernel.sessions.lifecycle_admission_pause();
            let (initial, admit) = pause.arm(root);
            let (entered, release) = pause.arm(refusing);
            let (pending_entered, pending_release) = pause.arm(pending);
            let (mut last_entered, last_release) = pause.arm(last);
            let others: Vec<_> = others.map(|id| pause.arm(id)).collect();
            let mut events = watch_lifecycle(kernel);
            let (error, before) = tokio::join!(
                denied(kernel, &ctx, request(root, StopScope::Tree)),
                async {
                    wait_gate(initial).await;
                    admit.send(()).expect("continue request");
                    wait_gate(entered).await;
                    wait_gate(pending_entered).await;
                    let before = (
                        read(pending).await,
                        read(last).await,
                        calls.load(Ordering::SeqCst),
                    );
                    let (refused, resume) = pause.arm(root);
                    credentials.lower_floor(identity, PermissionMode::Plan);
                    release.send(()).expect("continue request");
                    wait_gate(refused).await;
                    pending_release.send(()).expect("continue request");
                    drop(others);
                    resume.send(()).expect("continue request");
                    before
                }
            );
            assert_public_refusal(&error, refusing, rig.home.path());
            assert_eq!(
                (
                    read(pending).await,
                    read(last).await,
                    calls.load(Ordering::SeqCst)
                ),
                before
            );
            assert_eq!(
                last_entered.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            );
            assert_no_ancestor_notices(&mut events);
            drop(last_release);
            for id in [pending, last] {
                let before = calls.load(Ordering::SeqCst);
                call(kernel, &ctx, request(id, StopScope::Session))
                    .await
                    .expect("apply request");
                assert_eq!(calls.load(Ordering::SeqCst), before + 1);
            }
            kernel.shutdown().await;
        }
    }

    #[tokio::test]
    async fn tree_refusal_keeps_admitted_work() {
        let driver = lifecycle_driver();
        let rig = Rig::with_driver(DaemonConfig::default(), driver.clone()).await;
        for new_descendant in [false, true] {
            later_stop_targets(&rig, &driver, new_descendant).await;
        }
        rig.kernel.shutdown().await;
    }

    async fn later_stop_targets(rig: &Rig, driver: &RecordingDriver, new_descendant: bool) {
        let kernel = &rig.kernel;
        let stop = |id, scope| RequestBody::StopSession { id, scope };
        let root = rig.session(PermissionMode::Plan).await;
        let (sink_reply, sink) = tokio::sync::oneshot::channel();
        *driver.lifecycle.next_sink.lock() = Some(sink_reply);
        let child = rig.child(root.id, PermissionMode::Plan).await;
        let sink = sink.await.expect("child event sink");
        let before = driver.lifecycle.closes.load(Ordering::SeqCst);
        driver.lifecycle.pause_close.store(true, Ordering::SeqCst);
        let stopped = tokio::spawn({
            let kernel = Arc::clone(kernel);
            let limited = request_caller(Caller::Unverified);
            async move { denied(&kernel, &limited, stop(root.id, StopScope::Tree)).await }
        });
        tokio::time::timeout(CALL_TIMEOUT, driver.lifecycle.close_gate.entered.notified())
            .await
            .expect("root starts closing");
        let retained = if new_descendant {
            rig.child(child.id, PermissionMode::Ask).await
        } else {
            sink.send(fleet_harness::HarnessEvent::PermissionMode(
                PermissionMode::Ask,
            ))
            .await
            .expect("report the child's mode");
            wait_for_mode(kernel, child.id, PermissionMode::Ask).await
        };
        drop(sink);
        let mut events = watch_lifecycle(kernel);
        driver.lifecycle.close_gate.release.notify_one();
        let refusal = stopped.await.expect("stop request");
        assert_eq!(refusal.code, ErrorCode::Unauthorized);
        assert_eq!(
            kernel.sessions.get(root.id).await.expect("root").state,
            SessionState::Stopped
        );
        assert_eq!(
            kernel
                .sessions
                .get(retained.id)
                .await
                .expect("retained descendant"),
            retained
        );
        let noticed: &[_] = if new_descendant {
            std::slice::from_ref(&child.id)
        } else {
            &[]
        };
        assert_eq!(ancestor_notices(&mut events, "ancestor_stopped"), noticed);
        let closes = driver.lifecycle.closes.load(Ordering::SeqCst);
        assert_eq!(closes, before + 1 + usize::from(new_descendant));
        call(
            kernel,
            &request_caller(Caller::Person),
            stop(root.id, StopScope::Tree),
        )
        .await
        .expect("stop the tree");
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), closes + 1);
    }

    #[tokio::test]
    async fn park_requires_current_authority_and_valid_origin() {
        let mut driver = lifecycle_driver();
        Arc::get_mut(&mut driver)
            .expect("driver for this test")
            .kind = HarnessKind::Acp;
        let rig = Rig::with_driver(
            DaemonConfig {
                antigravity_delegates: false,
                ..Default::default()
            },
            driver.clone(),
        )
        .await;
        let kernel = &rig.kernel;
        let limited = request_caller(Caller::Unverified);
        let person = request_caller(Caller::Person);
        let mut req = rig.request(PermissionMode::Ask);
        req.harness.kind = HarnessKind::Acp;
        req.harness.agent = Some("fake".into());
        let high = kernel
            .sessions
            .create(&person, req.clone())
            .await
            .expect("higher mode session");
        assert_same_refusal(
            kernel,
            &limited,
            high.id,
            RequestBody::ParkSession { id: high.id },
        )
        .await;
        assert_eq!(kernel.sessions.get(high.id).await.expect("session"), high);
        assert!(kernel.sessions.is_live(high.id));

        req.permission_mode = Some(PermissionMode::Plan);
        let low = kernel
            .sessions
            .create(&person, req.clone())
            .await
            .expect("lower mode session");
        hold_turn(kernel, low.id).await;
        let busy = call(kernel, &limited, RequestBody::ParkSession { id: low.id })
            .await
            .expect_err("busy session stays live");
        assert_eq!(busy.code, ErrorCode::Conflict);
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), 0);
        call(
            kernel,
            &limited,
            RequestBody::Interrupt {
                session: low.id,
                scope: StopScope::Session,
            },
        )
        .await
        .expect("end turn");
        wait_for_state(kernel, low.id, |state| *state == SessionState::Idle).await;
        call(kernel, &limited, RequestBody::ParkSession { id: low.id })
            .await
            .expect("park the session");
        let parked = kernel.sessions.get(low.id).await.expect("parked session");
        assert_eq!(parked.state, SessionState::Parked);
        call(kernel, &limited, RequestBody::ParkSession { id: low.id })
            .await
            .expect("park is a no-op");
        assert_eq!(
            kernel.sessions.get(low.id).await.expect("parked session"),
            parked
        );

        req.harness.agent = Some("antigravity".into());
        let origin = kernel
            .sessions
            .create(&person, req)
            .await
            .expect("person starts the session");
        let refusal = denied(kernel, &limited, RequestBody::ParkSession { id: origin.id }).await;
        assert!(refusal.message.contains("[antigravity] delegates"));
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), 1);
        assert!(kernel.sessions.is_live(origin.id));
        call(kernel, &person, RequestBody::ParkSession { id: origin.id })
            .await
            .expect("person parks the session");
        assert_eq!(driver.lifecycle.closes.load(Ordering::SeqCst), 2);
        kernel.shutdown().await;
    }

    struct BoundProcess {
        child: Child,
        identity: ProcessIdentity,
        _binding: ProcessGuard,
    }

    impl BoundProcess {
        fn new(
            credentials: &Arc<fleet_daemon::credentials::Credentials>,
            session: SessionId,
            floor: PermissionMode,
        ) -> Self {
            let (child, identity) = super::child();
            let binding =
                credentials.bind_process(identity.pid, identity.start_time, session, floor);
            Self {
                child,
                identity,
                _binding: binding,
            }
        }

        fn bind(
            &self,
            credentials: &Arc<fleet_daemon::credentials::Credentials>,
            session: SessionId,
            floor: PermissionMode,
        ) -> ProcessGuard {
            credentials.bind_process(self.identity.pid, self.identity.start_time, session, floor)
        }

        fn ctx(&self, session: Option<SessionId>) -> RequestCtx {
            let mut ctx = RequestCtx::internal();
            ctx.caller = super::caller(self.identity, session);
            ctx
        }

        async fn stop(mut self) {
            self.child.kill().await.expect("kill child");
        }
    }

    fn create_request(
        cwd: &Path,
        permission_mode: Option<PermissionMode>,
        initial_prompt: Option<TurnInput>,
    ) -> CreateSession {
        CreateSession {
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: None,
            },
            worktree: None,
            cwd: Some(cwd.to_owned()),
            model: None,
            reasoning_effort: None,
            permission_mode,
            endpoint: None,
            title: None,
            no_endpoint: false,
            plugins: None,
            disabled_skills: Vec::new(),
            initial_prompt,
            speed: None,
            mcp_servers: None,
        }
    }

    async fn call(
        kernel: &Kernel,
        ctx: &RequestCtx,
        request: RequestBody,
    ) -> Result<ResponseBody, fleet_daemon::ServiceError> {
        tokio::time::timeout(CALL_TIMEOUT, kernel.handle(ctx, request))
            .await
            .expect("kernel request completes")
    }

    async fn denied(
        kernel: &Kernel,
        ctx: &RequestCtx,
        request: RequestBody,
    ) -> fleet_daemon::ServiceError {
        let error = call(kernel, ctx, request)
            .await
            .expect_err("request must be refused");
        assert_eq!(error.code, ErrorCode::Unauthorized, "{error}");
        error
    }

    async fn rows(kernel: &Kernel) -> Vec<Session> {
        kernel
            .sessions
            .list(
                SessionFilter {
                    include_hidden: true,
                    ..SessionFilter::default()
                },
                PageRequest::first(500),
            )
            .await
            .expect("list sessions")
            .items
    }

    async fn open_kernel(home: &Path, config: FakeConfig) -> Arc<Kernel> {
        fleet_daemon::test_support::open(
            Paths::new(home),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::new(FakeDriver::new(config))),
            Supervisor::new(),
        )
        .await
        .expect("kernel")
    }

    async fn ask_full_fixture() -> (Rig, Session, Session, BoundProcess) {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let target = rig.session(PermissionMode::FullAccess).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);
        (rig, owner, target, process)
    }

    async fn wait_for_state(
        kernel: &Kernel,
        id: SessionId,
        mut wanted: impl FnMut(&fleet_core::model::SessionState) -> bool,
    ) -> Session {
        tokio::time::timeout(CALL_TIMEOUT, async {
            loop {
                let row = kernel.sessions.get(id).await.expect("get session");
                if wanted(&row.state) {
                    return row;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("session reaches requested state")
    }

    async fn complete_turn(kernel: &Kernel, id: SessionId, text: &str) -> TurnId {
        let turn = tokio::time::timeout(
            CALL_TIMEOUT,
            kernel
                .sessions
                .send_turn(&RequestCtx::internal(), id, TurnInput::text(text)),
        )
        .await
        .expect("turn starts")
        .expect("turn accepted");
        tokio::time::timeout(CALL_TIMEOUT, async {
            loop {
                let row = kernel.sessions.get(id).await.expect("get session");
                if row.state == fleet_core::model::SessionState::Idle
                    && row.last_turn.as_ref().is_some_and(|last| last.turn == turn)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("turn is durably idle");
        turn
    }

    async fn pending_plan(kernel: &Kernel, id: SessionId) -> fleet_core::event::ApprovalRequest {
        let _turn = tokio::time::timeout(
            CALL_TIMEOUT,
            kernel.sessions.send_turn(
                &RequestCtx::internal(),
                id,
                TurnInput::text("plan\n!plan \"# Reach contract\""),
            ),
        )
        .await
        .expect("plan turn starts")
        .expect("plan turn accepted");
        tokio::time::timeout(CALL_TIMEOUT, async {
            loop {
                let detail = kernel.sessions.detail(id).await.expect("session detail");
                if let Some(request) = detail.pending_approvals.into_iter().next() {
                    return request;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("plan approval is pending")
    }

    fn keep_plan_decision() -> Decision {
        Decision::Selected {
            option: fleet_core::plan::KEEP_PLANNING.into(),
            effect: DecisionEffect::DenyOnce,
            message: None,
        }
    }

    #[tokio::test]
    async fn ask_cannot_send_turn_to_full_access_session() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        let error = denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session: target.id,
                input: TurnInput::text("must not be sent"),
                options: fleet_protocol::request::SendOptions::default(),
                source_label: None,
            },
        )
        .await;
        assert!(error.message.contains(&target.id.to_string()));
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    /// `compact_session` follows the reach rules: an agent may
    /// not compact a session above its floor, and compacts its own.
    #[tokio::test]
    async fn ask_cannot_compact_full_access_session_but_compacts_its_own() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        let error = denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::CompactSession {
                id: target.id,
                instructions: None,
                confirm: false,
                observe: false,
            },
        )
        .await;
        assert!(error.message.contains(&target.id.to_string()), "{error}");
        let own = call(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::CompactSession {
                id: owner.id,
                instructions: None,
                confirm: false,
                observe: false,
            },
        )
        .await
        .expect("an agent compacts its own session");
        assert!(
            matches!(
                own,
                ResponseBody::CompactStarted {
                    queued: false,
                    own_session: true,
                    ..
                }
            ),
            "{own:?}"
        );
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_steer_full_access_session() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::Steer {
                session: target.id,
                input: TurnInput::text("must not be steered"),
                source_label: None,
            },
        )
        .await;
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_change_full_access_session_settings() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::UpdateSessionSettings {
                handoff: None,
                id: target.id,
                model: Change::Set("reach-model".into()),
                reasoning_effort: Change::Keep,
                permission_mode: None,
                speed: None,
            },
        )
        .await;
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    /// `update_session` takes the same reach rule as the settings: an
    /// `ask` agent changes none of a `full_access` session's fields (Focus
    /// Mode, its tab, its pin, its title), while the person and a caller
    /// within reach still can.
    #[tokio::test]
    async fn ask_cannot_update_a_full_access_session() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        let update = |id, title: Option<&str>, hidden, pinned, focus| RequestBody::UpdateSession {
            id,
            title: title.map(Into::into),
            hidden,
            tab_order: None,
            pinned,
            focus,
        };
        let agent = process.ctx(Some(owner.id));
        for request in [
            update(target.id, None, None, None, Some(true)),
            update(target.id, None, Some(true), None, None),
            update(target.id, None, None, Some(true), None),
            update(target.id, Some("renamed"), None, None, None),
        ] {
            denied(&rig.kernel, &agent, request).await;
        }
        let after = rig.kernel.sessions.get(target.id).await.expect("target");
        assert_eq!(
            (after.focus, after.hidden, after.pinned, after.title),
            (false, false, false, target.title.clone()),
            "nothing changed"
        );
        call(
            &rig.kernel,
            &agent,
            update(owner.id, Some("own title"), None, None, None),
        )
        .await
        .expect("an agent renames its own session");
        let mut person = RequestCtx::internal();
        person.caller = Caller::Person;
        call(
            &rig.kernel,
            &person,
            update(target.id, Some("by the person"), None, None, Some(true)),
        )
        .await
        .expect("the person updates any session");
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_change_full_access_session_endpoint() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::UpdateSessionEndpoint {
                id: target.id,
                endpoint: None,
            },
        )
        .await;
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_set_full_access_session_plugins() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::SetSessionPlugins {
                session: target.id,
                enabled_plugins: Vec::new(),
                disabled_skills: Vec::new(),
                mcp_servers: None,
            },
        )
        .await;
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_update_full_access_session_plugins() {
        let (rig, owner, target, process) = ask_full_fixture().await;
        denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::UpdateSessionPlugins {
                session: target.id,
                patch: PluginPatch::default(),
            },
        )
        .await;
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn same_floor_session_requests_succeed() {
        let rig = Rig::with_config(FakeConfig {
            steer: true,
            ..FakeConfig::default()
        })
        .await;
        let owner = rig.session(PermissionMode::Ask).await;
        let target = rig.session(PermissionMode::Ask).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);
        let ctx = process.ctx(Some(owner.id));

        assert!(matches!(
            call(
                &rig.kernel,
                &ctx,
                RequestBody::SendTurn {
                    if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                    session: target.id,
                    input: TurnInput::text("!wait"),
                    options: fleet_protocol::request::SendOptions::default(),
                    source_label: None,
                },
            )
            .await
            .expect("same-floor send succeeds"),
            ResponseBody::TurnStarted { .. }
        ));
        wait_for_state(&rig.kernel, target.id, |state| {
            matches!(state, fleet_core::model::SessionState::Running { .. })
        })
        .await;
        assert!(matches!(
            call(
                &rig.kernel,
                &ctx,
                RequestBody::Steer {
                    session: target.id,
                    input: TurnInput::text("same-floor steer"),
                    source_label: None,
                },
            )
            .await
            .expect("same-floor steer succeeds"),
            ResponseBody::Ok
        ));
        wait_for_state(&rig.kernel, target.id, |state| {
            *state == fleet_core::model::SessionState::Idle
        })
        .await;

        let settings = call(
            &rig.kernel,
            &ctx,
            RequestBody::UpdateSessionSettings {
                handoff: None,
                id: target.id,
                model: Change::Set("same-floor-model".into()),
                reasoning_effort: Change::Keep,
                permission_mode: None,
                speed: None,
            },
        )
        .await
        .expect("same-floor settings change succeeds");
        assert!(
            matches!(settings, ResponseBody::Session(ref row) if row.model.as_deref() == Some("same-floor-model"))
        );

        assert!(matches!(
            call(
                &rig.kernel,
                &ctx,
                RequestBody::UpdateSessionEndpoint {
                    id: target.id,
                    endpoint: None,
                },
            )
            .await
            .expect("same-floor endpoint request succeeds"),
            ResponseBody::Session(_)
        ));
        assert!(matches!(
            call(
                &rig.kernel,
                &ctx,
                RequestBody::SetSessionPlugins {
                    session: target.id,
                    enabled_plugins: Vec::new(),
                    disabled_skills: Vec::new(),
                    mcp_servers: None,
                },
            )
            .await
            .expect("same-floor plugin replacement succeeds"),
            ResponseBody::SessionPlugins(_)
        ));
        assert!(matches!(
            call(
                &rig.kernel,
                &ctx,
                RequestBody::UpdateSessionPlugins {
                    session: target.id,
                    patch: PluginPatch::default(),
                },
            )
            .await
            .expect("same-floor plugin patch succeeds"),
            ResponseBody::SessionPlugins(_)
        ));

        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn session_cannot_raise_its_own_mode() {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);
        let before = rig.kernel.sessions.get(owner.id).await.expect("owner");
        denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::UpdateSessionSettings {
                handoff: None,
                id: owner.id,
                model: Change::Keep,
                reasoning_effort: Change::Keep,
                permission_mode: Some(PermissionMode::FullAccess),
                speed: None,
            },
        )
        .await;
        assert_eq!(
            rig.kernel.sessions.get(owner.id).await.expect("owner"),
            before
        );
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    async fn assert_full_access_create_denied(prompt: Option<TurnInput>) {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);
        let ctx_base = process.ctx(Some(owner.id));
        let before = rows(&rig.kernel).await;

        let key = if prompt.is_some() {
            "reach-create-full-prompt"
        } else {
            "reach-create-full-empty"
        };
        let mut ctx = ctx_base.clone();
        ctx.meta = RequestMeta::idempotent(key);
        denied(
            &rig.kernel,
            &ctx,
            RequestBody::CreateSession(create_request(
                rig.home.path(),
                Some(PermissionMode::FullAccess),
                prompt,
            )),
        )
        .await;
        assert_eq!(rows(&rig.kernel).await, before);
        let ledger_key = format!("session.create:{key}");
        let operation = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::operations::by_idempotency_key(conn, &ledger_key))
            .await
            .expect("read create ledger");
        assert!(operation.is_none(), "denied create wrote an operation row");

        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_create_full_access_session_without_initial_prompt() {
        Box::pin(assert_full_access_create_denied(None)).await;
    }

    #[tokio::test]
    async fn ask_cannot_create_full_access_session_with_initial_prompt() {
        Box::pin(assert_full_access_create_denied(Some(TurnInput::text(
            "must not start",
        ))))
        .await;
    }

    #[tokio::test]
    async fn plan_caller_cannot_implicitly_create_default_ask_session() {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Plan);
        let before = rows(&rig.kernel).await;
        let mut ctx = process.ctx(Some(owner.id));
        ctx.meta = RequestMeta::idempotent("reach-create-default-ask");
        denied(
            &rig.kernel,
            &ctx,
            RequestBody::CreateSession(create_request(rig.home.path(), None, None)),
        )
        .await;
        assert_eq!(rows(&rig.kernel).await, before);
        let operation = rig
            .kernel
            .deps
            .store
            .read(move |conn| {
                fleet_store::operations::by_idempotency_key(
                    conn,
                    "session.create:reach-create-default-ask",
                )
            })
            .await
            .expect("read create ledger");
        assert!(
            operation.is_none(),
            "default-mode denial wrote an operation row"
        );
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_resume_a_full_access_session_before_side_effects() {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let resume_target = rig.session(PermissionMode::FullAccess).await;
        complete_turn(&rig.kernel, resume_target.id, "resume fixture").await;
        rig.kernel
            .sessions
            .stop(resume_target.id)
            .await
            .expect("stop resume fixture");
        let before_resume = rig
            .kernel
            .sessions
            .get(resume_target.id)
            .await
            .expect("stopped resume fixture");
        assert_eq!(
            before_resume.state,
            fleet_core::model::SessionState::Stopped
        );
        let before_rows = rows(&rig.kernel).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);
        let ctx = process.ctx(Some(owner.id));

        let error = denied(
            &rig.kernel,
            &ctx,
            RequestBody::ResumeSession {
                id: resume_target.id,
                scope: fleet_protocol::StopScope::Session,
            },
        )
        .await;
        // The refusal names what was refused and which session.
        assert!(
            error.message.contains("resume session")
                && error.message.contains(&resume_target.id.to_string()),
            "{error}"
        );
        assert_eq!(
            rig.kernel
                .sessions
                .get(resume_target.id)
                .await
                .expect("resume target unchanged"),
            before_resume
        );

        assert_eq!(rows(&rig.kernel).await, before_rows);
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn ask_cannot_fork_a_full_access_session_before_side_effects() {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let fork_target = rig.session(PermissionMode::FullAccess).await;
        complete_turn(&rig.kernel, fork_target.id, "fork fixture").await;
        let before_fork = rig
            .kernel
            .sessions
            .get(fork_target.id)
            .await
            .expect("fork source");
        let before_rows = rows(&rig.kernel).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);

        let error = denied(
            &rig.kernel,
            &process.ctx(Some(owner.id)),
            RequestBody::ForkSession { id: fork_target.id },
        )
        .await;
        assert!(
            error.message.contains("fork session")
                && error.message.contains(&fork_target.id.to_string()),
            "{error}"
        );
        assert_eq!(
            rig.kernel
                .sessions
                .get(fork_target.id)
                .await
                .expect("fork source unchanged"),
            before_fork
        );
        assert_eq!(rows(&rig.kernel).await, before_rows);

        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn same_floor_resume_and_fork_succeed() {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let target = rig.session(PermissionMode::Ask).await;
        complete_turn(&rig.kernel, target.id, "resume and fork fixture").await;
        rig.kernel
            .sessions
            .stop(target.id)
            .await
            .expect("stop same-floor target");
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);
        let ctx = process.ctx(Some(owner.id));

        assert!(matches!(
            call(
                &rig.kernel,
                &ctx,
                RequestBody::ResumeSession {
                    id: target.id,
                    scope: fleet_protocol::StopScope::Session,
                },
            )
            .await
            .expect("same-floor resume succeeds"),
            ResponseBody::Resumed(_)
        ));
        wait_for_state(&rig.kernel, target.id, |state| {
            *state == fleet_core::model::SessionState::Idle
        })
        .await;

        let forked = call(
            &rig.kernel,
            &ctx,
            RequestBody::ForkSession { id: target.id },
        )
        .await
        .expect("same-floor fork succeeds");
        assert!(
            matches!(forked, ResponseBody::Session(ref row) if row.permission_mode == PermissionMode::Ask)
        );

        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn resume_tree_preflights_out_of_reach_stopped_descendants() {
        let rig = Rig::new().await;
        let root = rig.session(PermissionMode::Ask).await;
        let descendant = rig
            .kernel
            .sessions
            .create_child(
                &RequestCtx::internal(),
                root.id,
                create_request(rig.home.path(), Some(PermissionMode::FullAccess), None),
            )
            .await
            .expect("full-access descendant fixture");
        rig.kernel.sessions.stop(root.id).await.expect("stop root");
        rig.kernel
            .sessions
            .stop(descendant.id)
            .await
            .expect("stop descendant");
        let before_root = rig.kernel.sessions.get(root.id).await.expect("root before");
        let before_descendant = rig
            .kernel
            .sessions
            .get(descendant.id)
            .await
            .expect("descendant before");
        let process = BoundProcess::new(&rig.kernel.deps.credentials, root.id, PermissionMode::Ask);

        denied(
            &rig.kernel,
            &process.ctx(Some(root.id)),
            RequestBody::ResumeSession {
                id: root.id,
                scope: fleet_protocol::StopScope::Tree,
            },
        )
        .await;
        assert_eq!(
            rig.kernel
                .sessions
                .get(root.id)
                .await
                .expect("root unchanged"),
            before_root
        );
        assert_eq!(
            rig.kernel
                .sessions
                .get(descendant.id)
                .await
                .expect("descendant unchanged"),
            before_descendant
        );

        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn resume_interrupted_refuses_expanded_tree_before_changing_any_row() {
        for (root_mode, child_mode, select_root, continue_turns) in [
            (PermissionMode::Ask, PermissionMode::FullAccess, true, false),
            (PermissionMode::FullAccess, PermissionMode::Ask, false, true),
        ] {
            let home = tempfile::tempdir().expect("home");
            let first = open_kernel(
                home.path(),
                FakeConfig {
                    steer: true,
                    ..FakeConfig::default()
                },
            )
            .await;
            let root = first
                .sessions
                .create(
                    &RequestCtx::internal(),
                    create_request(home.path(), Some(root_mode), None),
                )
                .await
                .expect("root session");
            let descendant = first
                .sessions
                .create_child(
                    &RequestCtx::internal(),
                    root.id,
                    create_request(home.path(), Some(child_mode), None),
                )
                .await
                .expect("full-access descendant");
            first
                .deps
                .on_restart
                .set(Some(OnRestart::Manual))
                .await
                .expect("manual restart policy");
            for id in [root.id, descendant.id] {
                first
                    .sessions
                    .send_turn(&RequestCtx::internal(), id, TurnInput::text("!wait"))
                    .await
                    .expect("held turn");
            }
            for id in [root.id, descendant.id] {
                wait_for_state(&first, id, |state| {
                    matches!(state, fleet_core::model::SessionState::Running { .. })
                })
                .await;
            }
            first.shutdown().await;
            drop(first);

            let kernel = open_kernel(
                home.path(),
                FakeConfig {
                    steer: true,
                    ..FakeConfig::default()
                },
            )
            .await;
            kernel.start_restart_recovery();
            let before_root = kernel
                .sessions
                .get(root.id)
                .await
                .expect("interrupted root");
            let before_descendant = kernel
                .sessions
                .get(descendant.id)
                .await
                .expect("interrupted descendant");
            assert!(before_root.interrupted.is_some());
            assert!(before_descendant.interrupted.is_some());
            let owner = if select_root { root.id } else { descendant.id };
            let process = BoundProcess::new(&kernel.deps.credentials, owner, PermissionMode::Ask);

            denied(
                &kernel,
                &process.ctx(Some(owner)),
                RequestBody::ResumeInterrupted {
                    sessions: vec![owner],
                    all: false,
                    continue_turns,
                    cause: None,
                },
            )
            .await;
            assert_eq!(
                kernel.sessions.get(root.id).await.expect("root unchanged"),
                before_root
            );
            assert_eq!(
                kernel
                    .sessions
                    .get(descendant.id)
                    .await
                    .expect("descendant unchanged"),
                before_descendant
            );

            process.stop().await;
            kernel.shutdown().await;
        }
    }

    #[tokio::test]
    async fn only_full_access_can_approve_another_tree() {
        let rig = Rig::with_config(FakeConfig {
            plan: true,
            ..FakeConfig::default()
        })
        .await;
        let ask_owner = rig.session(PermissionMode::Ask).await;
        let full_owner = rig.session(PermissionMode::FullAccess).await;
        let full_pending = rig.session(PermissionMode::FullAccess).await;
        let other_tree = rig.session(PermissionMode::Plan).await;
        let own_request = pending_plan(&rig.kernel, full_pending.id).await;
        let other_request = pending_plan(&rig.kernel, other_tree.id).await;

        let ask_process = BoundProcess::new(
            &rig.kernel.deps.credentials,
            ask_owner.id,
            PermissionMode::Ask,
        );
        denied(
            &rig.kernel,
            &ask_process.ctx(Some(ask_owner.id)),
            RequestBody::RespondApproval {
                session: other_tree.id,
                request: other_request.id,
                decision: keep_plan_decision(),
            },
        )
        .await;
        assert_eq!(
            rig.kernel
                .sessions
                .detail(other_tree.id)
                .await
                .expect("other approval remains pending")
                .pending_approvals,
            vec![other_request.clone()]
        );

        let full_process = BoundProcess::new(
            &rig.kernel.deps.credentials,
            full_owner.id,
            PermissionMode::FullAccess,
        );
        let _same_tree_binding = full_process.bind(
            &rig.kernel.deps.credentials,
            full_pending.id,
            PermissionMode::FullAccess,
        );
        denied(
            &rig.kernel,
            &full_process.ctx(Some(full_owner.id)),
            RequestBody::RespondApproval {
                session: full_pending.id,
                request: own_request.id,
                decision: keep_plan_decision(),
            },
        )
        .await;

        assert!(matches!(
            call(
                &rig.kernel,
                &full_process.ctx(Some(full_owner.id)),
                RequestBody::RespondApproval {
                    session: other_tree.id,
                    request: other_request.id,
                    decision: keep_plan_decision(),
                },
            )
            .await
            .expect("full-access caller may approve another tree"),
            ResponseBody::Ok
        ));
        assert_eq!(
            rig.kernel
                .sessions
                .detail(other_tree.id)
                .await
                .expect("other session after approval")
                .pending_approvals,
            Vec::<fleet_core::event::ApprovalRequest>::new()
        );

        ask_process.stop().await;
        full_process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn full_access_cannot_approve_own_tree_using_borrowed_credential() {
        let rig = Rig::with_config(FakeConfig {
            plan: true,
            ..FakeConfig::default()
        })
        .await;
        let own = rig.session(PermissionMode::FullAccess).await;
        let borrowed = rig.session(PermissionMode::FullAccess).await;
        let request = pending_plan(&rig.kernel, own.id).await;
        let process = BoundProcess::new(
            &rig.kernel.deps.credentials,
            own.id,
            PermissionMode::FullAccess,
        );
        denied(
            &rig.kernel,
            &process.ctx(Some(borrowed.id)),
            RequestBody::RespondApproval {
                session: own.id,
                request: request.id,
                decision: keep_plan_decision(),
            },
        )
        .await;
        assert_eq!(
            rig.kernel
                .sessions
                .detail(own.id)
                .await
                .expect("own approval remains")
                .pending_approvals,
            vec![request]
        );
        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn borrowed_full_credential_cannot_raise_floor_or_approve_actual_tree() {
        let rig = Rig::with_config(FakeConfig {
            plan: true,
            ..FakeConfig::default()
        })
        .await;
        let actual_tree = rig.session(PermissionMode::Plan).await;
        let borrowed_full = rig.session(PermissionMode::FullAccess).await;
        let approval = pending_plan(&rig.kernel, actual_tree.id).await;
        let process = BoundProcess::new(
            &rig.kernel.deps.credentials,
            actual_tree.id,
            PermissionMode::Plan,
        );
        // The claimed credential names FullAccess, but this process actually
        // serves only the Plan session. Reach derives both floor and own-tree
        // status from the bound process identity.
        let mut ctx = RequestCtx::internal();
        ctx.caller = Caller::Session(SessionCaller {
            session: Some(borrowed_full.id),
            harness: Some(process.identity),
            evidence: Evidence::Credential,
        });
        let auth = rig.kernel.reach.authority(&ctx.caller).await;
        assert_eq!(auth.floor, Some(PermissionMode::Plan));
        assert_eq!(auth.tree, vec![actual_tree.id]);

        denied(
            &rig.kernel,
            &ctx,
            RequestBody::CreateSession(create_request(
                rig.home.path(),
                Some(PermissionMode::FullAccess),
                None,
            )),
        )
        .await;
        denied(
            &rig.kernel,
            &ctx,
            RequestBody::RespondApproval {
                session: actual_tree.id,
                request: approval.id,
                decision: keep_plan_decision(),
            },
        )
        .await;
        assert_eq!(
            rig.kernel
                .sessions
                .detail(actual_tree.id)
                .await
                .expect("own approval remains pending")
                .pending_approvals,
            vec![approval]
        );

        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn person_caller_is_not_limited_by_a_bound_ask_process() {
        let rig = Rig::new().await;
        let ask_owner = rig.session(PermissionMode::Ask).await;
        let full_target = rig.session(PermissionMode::FullAccess).await;
        let process = BoundProcess::new(
            &rig.kernel.deps.credentials,
            ask_owner.id,
            PermissionMode::Ask,
        );
        let mut ctx = process.ctx(Some(ask_owner.id));
        ctx.caller = Caller::Person;

        let response = call(
            &rig.kernel,
            &ctx,
            RequestBody::UpdateSessionSettings {
                handoff: None,
                id: full_target.id,
                model: Change::Keep,
                reasoning_effort: Change::Keep,
                permission_mode: Some(PermissionMode::Ask),
                speed: None,
            },
        )
        .await
        .expect("person can change a full-access session");
        assert!(
            matches!(response, ResponseBody::Session(ref row) if row.permission_mode == PermissionMode::Ask)
        );

        process.stop().await;
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn unverified_caller_is_capped_at_plan() {
        let rig = Rig::new().await;
        let owner = rig.session(PermissionMode::Ask).await;
        let process =
            BoundProcess::new(&rig.kernel.deps.credentials, owner.id, PermissionMode::Ask);
        let mut ctx = process.ctx(Some(owner.id));
        ctx.caller = Caller::Unverified;
        let before = rows(&rig.kernel).await;

        denied(
            &rig.kernel,
            &ctx,
            RequestBody::CreateSession(create_request(
                rig.home.path(),
                Some(PermissionMode::Ask),
                None,
            )),
        )
        .await;
        assert_eq!(rows(&rig.kernel).await, before);

        process.stop().await;
        rig.kernel.shutdown().await;
    }
}

/// A pooled harness process is held to the lowest mode it has
/// served, so the real Codex driver must keep threads of different modes on
/// different `app-server` processes, and retire a process whose floor falls
/// below its mode. Drives `CodexDriver` against a fake `app-server` script, so
/// the profile is built and placed exactly as in production.
#[cfg(unix)]
mod pooled_codex {
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};

    use fleet_core::Change;
    use fleet_harness_codex::driver::{CodexConfig, CodexDriver};

    use super::*;

    /// A fake `codex app-server`: records its pid and every request (pid,
    /// method, thread id) in `calls`, answers `initialize`, starts and at once
    /// completes turns, resumes the thread it is asked for,
    /// and answers every other request with a new thread (all `open` needs).
    fn fake_codex(dir: &Path) -> PathBuf {
        let path = dir.join("codex");
        let pids = dir.join("pids");
        std::fs::create_dir_all(&pids).expect("pids dir");
        let script = r#"#!/bin/sh
[ "$1" = __warm_up__ ] && exit 0
touch 'PIDS'/$$
while IFS= read -r line; do
  case "$line" in
    '{"id":'*)
      id=${line#'{"id":'}; id=${id%%,*}
      method=${line#*'"method":"'}; method=${method%%'"'*}
      tid=
      case "$line" in *'"threadId":"'*) tid=${line#*'"threadId":"'}; tid=${tid%%'"'*} ;; esac
      echo "$$ $method $tid" >> 'CALLS'
      case "$method" in
        initialize) printf '%s\n' "{\"id\":$id,\"result\":{\"userAgent\":\"fake/1\",\"codexHome\":\"/h\"}}" ;;
        turn/start)
          printf '%s\n' "{\"id\":$id,\"result\":{\"turn\":{\"id\":\"turn-$id\",\"status\":\"inProgress\",\"items\":[]}}}"
          printf '%s\n' "{\"method\":\"turn/completed\",\"params\":{\"threadId\":\"$tid\",\"turn\":{\"id\":\"turn-$id\",\"items\":[],\"status\":\"completed\",\"error\":null}}}" ;;
        thread/resume) printf '%s\n' "{\"id\":$id,\"result\":{\"thread\":{\"id\":\"$tid\"}}}" ;;
        *) printf '%s\n' "{\"id\":$id,\"result\":{\"thread\":{\"id\":\"th-$$-$id\"}}}" ;;
      esac ;;
  esac
done
"#
        .replace("PIDS", &pids.display().to_string())
        .replace("CALLS", &dir.join("calls").display().to_string());
        std::fs::write(&path, script).expect("fake codex");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        // Exec it once outside any timed call, retrying while a concurrent
        // fork still holds it open for writing (Linux ETXTBSY).
        for _ in 0..500 {
            match std::process::Command::new(&path)
                .arg("__warm_up__")
                .status()
            {
                Err(e) if e.raw_os_error() == Some(26) => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                status => {
                    assert!(status.is_ok_and(|s| s.success()), "warm up");
                    return path;
                }
            }
        }
        panic!("fake codex stayed busy");
    }

    /// A pause armed for the next open: `(reached, release)`.
    type Pause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

    /// [`CodexDriver`] that can hold one open after the pool placed the
    /// thread and before its process is bound (`on_process`), so a test can
    /// lower a neighbour in that window.
    struct PausingCodex {
        inner: CodexDriver,
        pause: std::sync::Mutex<Option<Pause>>,
    }

    impl PausingCodex {
        /// Holds the next open at the bind: `(reached, release)`.
        fn arm(&self) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
            let (reached_tx, reached) = std::sync::mpsc::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            *self.pause.lock().expect("pause") = Some((reached_tx, release_rx));
            (reached, release)
        }
    }

    #[async_trait::async_trait]
    impl fleet_harness::HarnessDriver for PausingCodex {
        fn kind(&self) -> HarnessKind {
            self.inner.kind()
        }

        fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
            self.inner.capabilities(agent)
        }

        async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
            self.inner.models(agent).await
        }

        fn resume_keeps_settings(&self, agent: Option<&str>) -> bool {
            self.inner.resume_keeps_settings(agent)
        }

        fn command_syntax(&self, agent: Option<&str>) -> fleet_core::commands::CommandSyntax {
            self.inner.command_syntax(agent)
        }

        async fn open(
            &self,
            mut spec: fleet_harness::SessionSpec,
            sink: fleet_harness::sink::EventSink,
        ) -> Result<Arc<dyn fleet_harness::HarnessSession>, fleet_harness::HarnessError> {
            let armed = self.pause.lock().expect("pause").take();
            if let (Some((reached, release)), Some(bind)) = (armed, spec.on_process.take()) {
                let held = std::sync::Mutex::new(Some((reached, release)));
                spec.on_process = Some(Arc::new(move |pid| {
                    if let Some((reached, release)) = held.lock().expect("held").take() {
                        let _ = reached.send(());
                        let _ = release.recv_timeout(Duration::from_secs(10));
                    }
                    bind(pid);
                }));
            }
            self.inner.open(spec, sink).await
        }

        async fn shutdown(&self) {
            self.inner.shutdown().await;
        }
    }

    struct Pooled {
        rig: Rig,
        pids: PathBuf,
    }

    impl Pooled {
        async fn new() -> Self {
            Self::with_pause().await.0
        }

        /// A rig whose Codex driver can hold one open between the pool's
        /// placement and the bind of its process (see [`PausingCodex`]).
        async fn with_pause() -> (Self, Arc<PausingCodex>) {
            let home = tempfile::tempdir().expect("home");
            let binary = fake_codex(home.path());
            let codex = Arc::new(PausingCodex {
                inner: CodexDriver::new(CodexConfig {
                    binary,
                    // No `config/read` round trip: the fake answers threads only.
                    disable_ambient_mcp: false,
                    ..CodexConfig::default()
                }),
                pause: std::sync::Mutex::new(None),
            });
            let kernel = fleet_daemon::test_support::open(
                Paths::new(home.path()),
                DaemonConfig::default(),
                DriverRegistry::new()
                    .with(Arc::new(FakeDriver::new(FakeConfig::default())))
                    .with(Arc::clone(&codex) as Arc<dyn fleet_harness::HarnessDriver>),
                Supervisor::new(),
            )
            .await
            .expect("kernel");
            let reach = Reach::new(
                Arc::clone(&kernel.deps.credentials),
                Arc::clone(&kernel.sessions),
            );
            let pids = home.path().join("pids");
            (
                Self {
                    rig: Rig {
                        kernel,
                        reach,
                        home,
                    },
                    pids,
                },
                codex,
            )
        }

        async fn codex(&self, mode: PermissionMode) -> Session {
            self.rig
                .kernel
                .sessions
                .create(
                    &RequestCtx::internal(),
                    CreateSession {
                        harness: HarnessRef {
                            kind: HarnessKind::Codex,
                            agent: None,
                        },
                        worktree: None,
                        cwd: Some(self.rig.home.path().to_owned()),
                        model: None,
                        reasoning_effort: None,
                        permission_mode: Some(mode),
                        endpoint: None,
                        title: None,
                        no_endpoint: true,
                        plugins: None,
                        disabled_skills: Vec::new(),
                        initial_prompt: None,
                        speed: None,
                        mcp_servers: None,
                    },
                )
                .await
                .expect("codex session")
        }

        /// The `app-server` process serving `session`, once it is bound.
        async fn process_of(&self, session: SessionId) -> ProcessIdentity {
            let credentials = &self.rig.kernel.deps.credentials;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                let pids = std::fs::read_dir(&self.pids)
                    .expect("pids")
                    .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok());
                for pid in pids {
                    if credentials
                        .served_by(pid)
                        .is_some_and(|served| served.contains(&session))
                    {
                        return ProcessIdentity {
                            pid,
                            start_time: fleet_proc::process_start_time(pid)
                                .expect("app-server start time"),
                        };
                    }
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "no app-server serves {session}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        /// The requests the fake app-servers got: (pid, method, thread id).
        fn calls(&self) -> Vec<(u32, String, String)> {
            let calls = self.pids.with_file_name("calls");
            std::fs::read_to_string(calls)
                .unwrap_or_default()
                .lines()
                .filter_map(|line| {
                    let mut parts = line.splitn(3, ' ');
                    let pid = parts.next()?.parse().ok()?;
                    let method = parts.next()?.to_owned();
                    Some((pid, method, parts.next().unwrap_or("").to_owned()))
                })
                .collect()
        }

        /// Sends `text` and waits for the turn to end.
        async fn turn(&self, id: SessionId, text: &str) {
            let turn = self
                .rig
                .kernel
                .sessions
                .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
                .await
                .expect("turn");
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                let row = self.rig.kernel.sessions.get(id).await.expect("row");
                if row.last_turn.is_some_and(|last| last.turn == turn)
                    && matches!(row.state, fleet_core::model::SessionState::Idle)
                {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the turn did not end"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        /// The floor a CLI call from `process` gets.
        async fn floor_of(&self, process: ProcessIdentity) -> Option<PermissionMode> {
            self.rig.reach.authority(&caller(process, None)).await.floor
        }
    }

    #[tokio::test]
    async fn plan_and_full_access_threads_never_share_an_app_server() {
        let pooled = Pooled::new().await;
        let rig = &pooled.rig;
        // The lead the workers report to (one process per session).
        let lead = rig.session(PermissionMode::FullAccess).await;

        // A plan review step first, then a full_access worker on the same
        // binary, overrides and endpoint (fr40's order).
        let step = pooled.codex(PermissionMode::Plan).await;
        let worker = pooled.codex(PermissionMode::FullAccess).await;
        let step_process = pooled.process_of(step.id).await;
        let worker_process = pooled.process_of(worker.id).await;
        assert_ne!(step_process, worker_process, "modes share an app-server");

        // The worker's CLI calls get full_access and reach the lead.
        let auth = rig.reach.authority(&caller(worker_process, None)).await;
        assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
        rig.reach
            .check_reach(&auth, lead.id)
            .await
            .expect("a full_access worker reaches its full_access lead");
        // The plan step's process still fails closed.
        let auth = rig.reach.authority(&caller(step_process, None)).await;
        assert_eq!(auth.floor, Some(PermissionMode::Plan));
        let error = rig
            .reach
            .check_reach(&auth, lead.id)
            .await
            .expect_err("plan cannot reach full_access");
        assert_eq!(error.code, ErrorCode::Unauthorized);

        // The broker's tools hold a session to the same rule:
        // the worker keeps full_access, the plan step stays at plan.
        let worker_auth = rig.reach.session_authority(worker.id).await;
        assert_eq!(worker_auth.floor, Some(PermissionMode::FullAccess));
        rig.reach
            .check_reach(&worker_auth, lead.id)
            .await
            .expect("the worker's broker messages reach its lead");
        assert_eq!(
            rig.reach.session_authority(step.id).await.floor,
            Some(PermissionMode::Plan)
        );
        // And the worker may still delegate in full_access.
        let out = rig
            .kernel
            .broker
            .tool_host(worker.id)
            .call(
                fleet_harness::ToolCallCtx::default(),
                "fleet_delegate",
                serde_json::json!({"prompt": "review", "harness": "fake",
                                   "permission_mode": "full_access"}),
            )
            .await;
        assert!(
            !out.is_error,
            "a full_access worker delegates in full_access: {}",
            out.text
        );

        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn a_process_lowered_below_its_mode_takes_no_new_or_resumed_threads() {
        let pooled = Pooled::new().await;
        let rig = &pooled.rig;
        let lead = rig.session(PermissionMode::FullAccess).await;
        let lowered = pooled.codex(PermissionMode::FullAccess).await;
        let parked = pooled.codex(PermissionMode::FullAccess).await;
        let contaminated = pooled.process_of(lowered.id).await;
        assert_eq!(
            pooled.process_of(parked.id).await,
            contaminated,
            "one mode shares a process"
        );

        // Lowered live: the process's floor drops (fail closed) and it drains.
        rig.kernel
            .sessions
            .update_settings(
                lowered.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Plan),
                None,
            )
            .await
            .expect("lower");
        assert_eq!(
            pooled.floor_of(contaminated).await,
            Some(PermissionMode::Plan)
        );

        // A new full_access thread is not placed on it.
        let fresh = pooled.codex(PermissionMode::FullAccess).await;
        let fresh_process = pooled.process_of(fresh.id).await;
        assert_ne!(fresh_process, contaminated, "placed on a drained process");
        let auth = rig.reach.authority(&caller(fresh_process, None)).await;
        assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
        rig.reach
            .check_reach(&auth, lead.id)
            .await
            .expect("a fresh full_access thread reaches its lead");

        // Nor is a parked full_access thread that resumes.
        rig.kernel.sessions.park(parked.id).await.expect("park");
        rig.kernel
            .sessions
            .resume(
                &RequestCtx::internal(),
                parked.id,
                fleet_protocol::StopScope::Session,
            )
            .await
            .expect("resume");
        let resumed = pooled.process_of(parked.id).await;
        assert_ne!(resumed, contaminated, "resumed onto a drained process");
        assert_eq!(
            pooled.floor_of(resumed).await,
            Some(PermissionMode::FullAccess)
        );

        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn an_idle_neighbour_of_a_drained_process_restarts_before_its_next_turn() {
        let pooled = Pooled::new().await;
        let rig = &pooled.rig;
        let lead = rig.session(PermissionMode::FullAccess).await;
        let lowered = pooled.codex(PermissionMode::FullAccess).await;
        let neighbour = pooled.codex(PermissionMode::FullAccess).await;
        let shared = pooled.process_of(lowered.id).await;
        assert_eq!(pooled.process_of(neighbour.id).await, shared);
        // A conversation to keep: a session with no turn reopens fresh.
        pooled.turn(neighbour.id, "first").await;

        // Lowering one session drains the shared process and, fail closed,
        // holds the idle neighbour at plan until its next turn.
        rig.kernel
            .sessions
            .update_settings(
                lowered.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Plan),
                None,
            )
            .await
            .expect("lower");
        assert_eq!(pooled.floor_of(shared).await, Some(PermissionMode::Plan));

        // Its next turn first restarts it on a fresh full_access process,
        // which resumes the same conversation.
        let thread = rig
            .kernel
            .sessions
            .get(neighbour.id)
            .await
            .expect("row")
            .native
            .id
            .expect("thread id");
        rig.kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                neighbour.id,
                TurnInput::text("carry on"),
            )
            .await
            .expect("turn");
        let moved = pooled.process_of(neighbour.id).await;
        assert_ne!(moved, shared, "the neighbour stayed on the drained process");
        // The turn is written to the app-server after the send returns.
        let on = |calls: &[(u32, String, String)], method: &str| {
            calls
                .iter()
                .filter(|(pid, m, t)| *pid == moved.pid && m == method && *t == thread)
                .count()
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let calls = loop {
            let calls = pooled.calls();
            if on(&calls, "turn/start") > 0 || tokio::time::Instant::now() > deadline {
                break calls;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(on(&calls, "thread/resume"), 1, "{calls:?}");
        assert_eq!(on(&calls, "turn/start"), 1, "{calls:?}");
        assert_eq!(
            rig.kernel
                .sessions
                .get(neighbour.id)
                .await
                .expect("row")
                .native
                .id
                .as_deref(),
            Some(thread.as_str()),
            "the restart kept the conversation"
        );
        let auth = rig.reach.authority(&caller(moved, None)).await;
        assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
        rig.reach
            .check_reach(&auth, lead.id)
            .await
            .expect("the restarted neighbour reaches its lead");
        // Through the broker too: the drained process of its earlier open no
        // longer counts.
        assert_eq!(
            rig.reach.session_authority(neighbour.id).await.floor,
            Some(PermissionMode::FullAccess)
        );
        // The lowered session itself stays where it is, at plan.
        assert_eq!(pooled.process_of(lowered.id).await, shared);

        rig.kernel.shutdown().await;
    }

    /// A neighbour lowered after the pool placed a session on a process and
    /// before the session bound it: the session's next
    /// turn still restarts it onto a fresh process for its own mode.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_neighbour_lowered_between_placement_and_bind_still_restarts() {
        let (pooled, codex) = Pooled::with_pause().await;
        let rig = &pooled.rig;
        let lead = rig.session(PermissionMode::FullAccess).await;
        let lowered = pooled.codex(PermissionMode::FullAccess).await;
        let shared = pooled.process_of(lowered.id).await;

        // The next full_access open is placed on the shared process, then
        // held before it binds it.
        let (reached, release) = codex.arm();
        let placing = {
            let pooled_kernel = Arc::clone(&rig.kernel);
            let cwd = rig.home.path().to_owned();
            tokio::spawn(async move {
                pooled_kernel
                    .sessions
                    .create(
                        &RequestCtx::internal(),
                        CreateSession {
                            harness: HarnessRef {
                                kind: HarnessKind::Codex,
                                agent: None,
                            },
                            worktree: None,
                            cwd: Some(cwd),
                            model: None,
                            reasoning_effort: None,
                            permission_mode: Some(PermissionMode::FullAccess),
                            endpoint: None,
                            title: None,
                            no_endpoint: true,
                            plugins: None,
                            disabled_skills: Vec::new(),
                            initial_prompt: None,
                            speed: None,
                            mcp_servers: None,
                        },
                    )
                    .await
            })
        };
        tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(10)))
            .await
            .expect("join")
            .expect("the open was not placed");
        // A neighbour is lowered in that window: the process drains.
        rig.kernel
            .sessions
            .update_settings(
                lowered.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Plan),
                None,
            )
            .await
            .expect("lower");
        release.send(()).expect("release");
        let late = placing.await.expect("join").expect("create");
        assert_eq!(
            pooled.process_of(late.id).await,
            shared,
            "bound the drained process"
        );

        // Its next turn restarts it onto a fresh full_access process.
        rig.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), late.id, TurnInput::text("go"))
            .await
            .expect("turn");
        let moved = pooled.process_of(late.id).await;
        assert_ne!(moved, shared, "stayed on the drained process");
        let auth = rig.reach.session_authority(late.id).await;
        assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
        rig.reach
            .check_reach(&auth, lead.id)
            .await
            .expect("the recovered session reaches its lead");
        rig.kernel.shutdown().await;
    }

    /// The same race with an initial prompt: the new session's
    /// first turn needs a restart, so the create parks it and opens it again
    /// on a fresh process with that prompt, which then starts there. Before,
    /// the prompt failed with `initial_prompt_failed`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_initial_prompt_that_needs_a_restart_starts_after_one() {
        let (pooled, codex) = Pooled::with_pause().await;
        let rig = &pooled.rig;
        let lowered = pooled.codex(PermissionMode::FullAccess).await;
        let shared = pooled.process_of(lowered.id).await;

        let (reached, release) = codex.arm();
        let placing = {
            let pooled_kernel = Arc::clone(&rig.kernel);
            let cwd = rig.home.path().to_owned();
            tokio::spawn(async move {
                pooled_kernel
                    .sessions
                    .create(
                        &RequestCtx::internal(),
                        CreateSession {
                            harness: HarnessRef {
                                kind: HarnessKind::Codex,
                                agent: None,
                            },
                            worktree: None,
                            cwd: Some(cwd),
                            model: None,
                            reasoning_effort: None,
                            permission_mode: Some(PermissionMode::FullAccess),
                            endpoint: None,
                            title: None,
                            no_endpoint: true,
                            plugins: None,
                            disabled_skills: Vec::new(),
                            initial_prompt: Some(TurnInput::text("initial prompt")),
                            speed: None,
                            mcp_servers: None,
                        },
                    )
                    .await
            })
        };
        tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(10)))
            .await
            .expect("join")
            .expect("the open was not placed");
        rig.kernel
            .sessions
            .update_settings(
                lowered.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Plan),
                None,
            )
            .await
            .expect("lower");
        release.send(()).expect("release");
        let late = placing.await.expect("join").expect("create");

        // The create opened it again on a fresh process, and the prompt
        // started there.
        let moved = pooled.process_of(late.id).await;
        assert_ne!(
            moved, shared,
            "the initial prompt stayed on the drained process"
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let calls = loop {
            let calls = pooled.calls();
            if calls
                .iter()
                .any(|(pid, method, _)| *pid == moved.pid && method == "turn/start")
                || tokio::time::Instant::now() > deadline
            {
                break calls;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(
            calls
                .iter()
                .any(|(pid, method, _)| *pid == moved.pid && method == "turn/start"),
            "{calls:?}"
        );
        assert!(
            !calls
                .iter()
                .any(|(pid, method, _)| *pid == shared.pid && method == "turn/start"),
            "nothing started on the drained process: {calls:?}"
        );
        rig.kernel.shutdown().await;
    }

    /// The same race for a send to a parked session: its
    /// resume is placed on a process that a neighbour lowers before the
    /// session binds it, so the send's first turn needs a restart. The send
    /// parks the session again and opens it on a fresh process with that
    /// turn. Before, the send failed with a conflict.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_send_to_a_parked_session_that_needs_a_restart_starts_after_one() {
        let (pooled, codex) = Pooled::with_pause().await;
        let rig = &pooled.rig;
        let lowered = pooled.codex(PermissionMode::FullAccess).await;
        let target = pooled.codex(PermissionMode::FullAccess).await;
        let shared = pooled.process_of(lowered.id).await;
        // A conversation to resume.
        pooled.turn(target.id, "first").await;
        rig.kernel.sessions.park(target.id).await.expect("park");

        let (reached, release) = codex.arm();
        let sending = {
            let kernel = Arc::clone(&rig.kernel);
            let id = target.id;
            tokio::spawn(async move {
                kernel
                    .sessions
                    .send_turn(&RequestCtx::internal(), id, TurnInput::text("after park"))
                    .await
            })
        };
        tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(10)))
            .await
            .expect("join")
            .expect("the resume was not placed");
        rig.kernel
            .sessions
            .update_settings(
                lowered.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Plan),
                None,
            )
            .await
            .expect("lower");
        release.send(()).expect("release");
        sending
            .await
            .expect("join")
            .expect("the send starts after one restart");

        let moved = pooled.process_of(target.id).await;
        assert_ne!(moved, shared, "the send stayed on the drained process");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let started = |calls: &[(u32, String, String)]| {
            calls
                .iter()
                .any(|(pid, method, _)| *pid == moved.pid && method == "turn/start")
        };
        let calls = loop {
            let calls = pooled.calls();
            if started(&calls) || tokio::time::Instant::now() > deadline {
                break calls;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(started(&calls), "{calls:?}");
        rig.kernel.shutdown().await;
    }
}
