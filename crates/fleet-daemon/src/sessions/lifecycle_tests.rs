use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::event::{Decision, EventKind, Provenance, TurnInput, TurnOutcome};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
};
use fleet_core::{Capabilities, RequestId, SessionId, TurnId};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessEvent, HarnessSession, SessionSpec,
};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody, StopScope};
use fleet_store::forks::CommitFence;
use futures::FutureExt as _;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::actor::{ClosePolicy, Command};
use crate::bus::{Delivery, Subscription};
use crate::credentials::ProcessGuard;
use crate::ctx::{Caller, Evidence, ProcessIdentity, RequestCtx, SessionCaller};
use crate::reach::LifecycleCheck;
use crate::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceResult, test_tempdir};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Debug, Default)]
struct Calls {
    close: AtomicUsize,
    interrupt: AtomicUsize,
}

struct Driver {
    fake: FakeDriver,
    calls: Arc<Calls>,
    next_sink: Mutex<Option<oneshot::Sender<EventSink>>>,
}

#[async_trait]
impl HarnessDriver for Driver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.fake.capabilities(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if let Some(reply) = self.next_sink.lock().take() {
            let _ = reply.send(sink.clone());
        }
        let inner = self.fake.open(spec, sink).await?;
        Ok(Arc::new(Handle {
            inner,
            calls: Arc::clone(&self.calls),
        }))
    }
}

#[derive(Debug)]
struct Handle {
    inner: Arc<dyn HarnessSession>,
    calls: Arc<Calls>,
}

#[async_trait]
impl HarnessSession for Handle {
    fn native_ref(&self) -> NativeRef {
        self.inner.native_ref()
    }

    fn executes_in_process(&self) -> bool {
        self.inner.executes_in_process()
    }

    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        self.inner.history_fork_point(turn)
    }

    fn latest_fork_is_at(&self, turn: TurnId, point: &str) -> bool {
        self.inner.latest_fork_is_at(turn, point)
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.calls.interrupt.fetch_add(1, Ordering::SeqCst);
        self.inner.interrupt().await
    }

    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    fn parkable(&self) -> bool {
        self.inner.parkable()
    }

    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError> {
        self.calls.close.fetch_add(1, Ordering::SeqCst);
        self.inner.close(mode).await
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    driver: Arc<Driver>,
    dir: tempfile::TempDir,
}

type PendingFork = (
    Arc<CommitFence>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<ServiceResult<Session>>,
);

impl Rig {
    async fn new() -> Self {
        let dir = test_tempdir::tempdir().unwrap();
        let driver = Arc::new(Driver {
            fake: FakeDriver::new(FakeConfig::default()),
            calls: Arc::default(),
            next_sink: Mutex::default(),
        });
        let kernel = crate::test_support::open(
            Paths::new(dir.path().join("fleet")),
            DaemonConfig::default(),
            DriverRegistry::new().with(driver.clone()),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        Self {
            kernel,
            driver,
            dir,
        }
    }

    async fn session(&self, parent: Option<SessionId>) -> Session {
        let request = CreateSession {
            harness: HarnessRef::new(HarnessKind::Fake),
            worktree: None,
            cwd: Some(self.dir.path().to_owned()),
            model: None,
            reasoning_effort: None,
            speed: None,
            permission_mode: Some(PermissionMode::Ask),
            endpoint: None,
            title: None,
            no_endpoint: true,
            plugins: None,
            disabled_skills: Vec::new(),
            initial_prompt: None,
            mcp_servers: None,
        };
        let ctx = RequestCtx::internal();
        if let Some(parent) = parent {
            self.kernel
                .sessions
                .create_child(&ctx, parent, request)
                .await
                .unwrap()
        } else {
            self.kernel.sessions.create(&ctx, request).await.unwrap()
        }
    }

    async fn caller(&self) -> (Caller, ProcessIdentity, ProcessGuard) {
        let owner = self.session(None).await.id;
        let pid = std::process::id();
        let identity = ProcessIdentity {
            pid,
            start_time: fleet_proc::process_start_time(pid).unwrap(),
        };
        let binding = self.kernel.deps.credentials.bind_process(
            pid,
            identity.start_time,
            owner,
            PermissionMode::Ask,
        );
        let caller = Caller::Session(SessionCaller {
            session: Some(owner),
            harness: Some(identity),
            evidence: Evidence::Tree,
        });
        (caller, identity, binding)
    }

    async fn pending_fork(&self, target: SessionId) -> PendingFork {
        let (entered, release) = self.kernel.sessions.env.lifecycle_fork_pause.arm(target);
        let kernel = Arc::clone(&self.kernel);
        let mut result =
            tokio::spawn(
                async move { kernel.sessions.fork(&RequestCtx::internal(), target).await },
            );
        let fence = tokio::select! {
            fence = receive(entered) => fence,
            result = &mut result => panic!("The fork ended before it reached the commit step: {result:?}"),
        };
        (fence, release, result)
    }

    async fn actor_state(&self, id: SessionId) -> (Option<TurnId>, bool) {
        let live = self.kernel.sessions.env.index.live(id).unwrap();
        let (reply, result) = oneshot::channel();
        live.call_nowait(Command::ReadLifecycleState(reply))
            .await
            .unwrap();
        receive(result).await
    }

    async fn wait_for_row(&self, id: SessionId, ready: impl Fn(&Session) -> bool) -> Session {
        tokio::time::timeout(WAIT, async {
            loop {
                let row = self.kernel.sessions.env.load(id).await.unwrap();
                if ready(&row) {
                    break row;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }

    async fn close(&self, id: SessionId, ancestor: bool, caller: &Caller) -> ServiceResult<()> {
        self.kernel
            .sessions
            .env
            .close_checked(
                id,
                CloseMode::Stop,
                ClosePolicy::Stop,
                ancestor,
                None,
                LifecycleCheck::new(&self.kernel.reach, caller, id),
            )
            .await
    }

    fn events(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap()
    }
}

async fn receive<T>(receiver: oneshot::Receiver<T>) -> T {
    tokio::time::timeout(WAIT, receiver).await.unwrap().unwrap()
}

fn lifecycle_events(events: &mut Subscription, id: SessionId, code: &str) -> (Vec<Session>, usize) {
    let mut rows = Vec::new();
    let mut notices = 0;
    while let Some(Some(delivery)) = events.next().now_or_never() {
        let Delivery::Event(entry) = delivery else {
            panic!("missing events")
        };
        match entry.body.as_ref() {
            EventBody::SessionUpserted(row) if row.id == id => rows.push(row.clone()),
            EventBody::Session { event, .. }
                if event.session == id
                    && matches!(
                        &event.kind, EventKind::Notice { notice } if notice.code == code
                    ) =>
            {
                notices += 1;
            }
            _ => {}
        }
    }
    (rows, notices)
}

#[tokio::test]
async fn close_preserves_pending_work_on_refusal() {
    for cold in [false, true] {
        let rig = Rig::new().await;
        let (caller, identity, _binding) = rig.caller().await;
        let target = rig.session(None).await.id;
        let turn = rig
            .kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                target,
                TurnInput::text("Record a turn."),
            )
            .await
            .unwrap();
        rig.wait_for_row(target, |row| {
            row.state == SessionState::Idle
                && row.last_turn.as_ref().is_some_and(|last| last.turn == turn)
        })
        .await;
        if cold {
            rig.kernel.sessions.park(target).await.unwrap();
        }
        let actor_before = if cold {
            None
        } else {
            Some(rig.actor_state(target).await)
        };
        let (fence, release_fork, fork) = rig.pending_fork(target).await;
        let before = rig.kernel.sessions.get(target).await.unwrap();
        let mut events = rig.events();
        let closes = rig.driver.calls.close.load(Ordering::SeqCst);
        let (entered, resume) = rig
            .kernel
            .sessions
            .env
            .lifecycle_admission_pause
            .arm(target);
        let refused = async {
            receive(entered).await;
            rig.kernel
                .deps
                .credentials
                .lower_floor(identity, PermissionMode::Plan);
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(rig.close(target, !cold, &caller), refused);
        assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
        assert_eq!(rig.kernel.sessions.get(target).await.unwrap(), before);
        if let Some(actor_before) = actor_before {
            assert_eq!(rig.actor_state(target).await, actor_before);
        }
        assert!(!fence.aborted());
        assert!(!fork.is_finished());
        assert_eq!(
            lifecycle_events(&mut events, target, "ancestor_stopped"),
            (vec![], 0)
        );
        assert_eq!(rig.driver.calls.close.load(Ordering::SeqCst), closes);
        release_fork.send(()).unwrap();
        fork.await.unwrap().unwrap();

        let (fence, release_fork, fork) = rig.pending_fork(target).await;
        let mut events = rig.events();
        rig.close(target, !cold, &Caller::Person).await.unwrap();
        assert!(fence.aborted());
        let stored = rig.kernel.sessions.env.load(target).await.unwrap();
        assert_eq!(stored.state, SessionState::Stopped);
        assert_eq!(
            rig.driver.calls.close.load(Ordering::SeqCst),
            closes + usize::from(!cold)
        );
        let (rows, notices) = lifecycle_events(&mut events, target, "ancestor_stopped");
        if cold {
            assert_eq!(rows, [stored]);
        }
        assert_eq!(notices, usize::from(!cold));
        let _ = release_fork.send(());
        assert!(fork.await.unwrap().is_err());
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn interrupt_admission_checks_each_target() {
    let rig = Rig::new().await;
    let (caller, identity, _binding) = rig.caller().await;
    let root = rig.session(None).await.id;
    let (reply, sink) = oneshot::channel();
    *rig.driver.next_sink.lock() = Some(reply);
    let target = rig.session(Some(root)).await.id;
    let sink = receive(sink).await;
    let turn = TurnId::new();
    sink.send(HarnessEvent::Event(EventKind::TurnStarted {
        turn,
        provenance: Provenance::System,
    }))
    .await
    .unwrap();
    rig.wait_for_row(target, |row| row.state == (SessionState::Running { turn }))
        .await;
    let actor_before = rig.actor_state(target).await;
    let before = rig.kernel.sessions.get(target).await.unwrap();
    let source = &rig.kernel.sessions.env.source_uses;
    let validation = source.fork(target).unwrap();
    let fence = Arc::new(CommitFence::new(tokio::time::Instant::now() + WAIT));
    let history = source.capture(&validation, &fence).unwrap();
    drop(validation);
    assert!(!fence.aborted());
    let mut events = rig.events();
    let (entered, resume) = rig
        .kernel
        .sessions
        .env
        .lifecycle_admission_pause
        .arm(target);
    let request = RequestBody::Interrupt {
        session: root,
        scope: StopScope::Tree,
    };
    let mut ctx = RequestCtx::internal();
    ctx.caller = caller;
    let refused = async {
        receive(entered).await;
        rig.kernel
            .deps
            .credentials
            .lower_floor(identity, PermissionMode::Plan);
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(rig.kernel.handle(&ctx, request.clone()), refused);
    assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
    assert_eq!(rig.kernel.sessions.get(target).await.unwrap(), before);
    assert_eq!(rig.actor_state(target).await, actor_before);
    assert!(!fence.aborted());
    assert_eq!(
        lifecycle_events(&mut events, target, "ancestor_interrupted"),
        (vec![], 0)
    );
    assert_eq!(rig.driver.calls.interrupt.load(Ordering::SeqCst), 0);

    ctx.caller = Caller::Person;
    rig.kernel.handle(&ctx, request).await.unwrap();
    assert_eq!(rig.actor_state(target).await, (Some(turn), actor_before.1));
    assert!(fence.aborted());
    assert_eq!(rig.driver.calls.interrupt.load(Ordering::SeqCst), 1);
    assert_eq!(
        lifecycle_events(&mut events, target, "ancestor_interrupted").1,
        1
    );
    drop(history);
    sink.send(HarnessEvent::Event(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Interrupted,
        usage: None,
    }))
    .await
    .unwrap();
    rig.wait_for_row(target, |row| row.state == SessionState::Idle)
        .await;
    drop(sink);
    rig.kernel.shutdown().await;
}
