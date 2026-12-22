//! Restart policy, interruption selection and continuation acceptance.
#![expect(clippy::unwrap_used, clippy::expect_used, reason = "test assertions")]

use crate::test_tempdir as tempfile;

use fleet_core::{
    SessionId, Timestamp, TurnId,
    event::{EventKind, Provenance, TurnInput},
    model::{
        HarnessKind, HarnessRef, Interruption, InterruptionCause, OnRestart, PermissionMode,
        Session, SessionState, UsageLimitKind, UsageLimitStop,
    },
};
use fleet_daemon::{
    DaemonConfig, DriverRegistry, Kernel, Paths,
    bus::{Delivery, Subscription},
    config::Limits,
    ctx::{
        AdmissionQueue, AdmissionWatch, Caller, Evidence, ProcessIdentity, RequestCtx,
        SessionCaller,
    },
    sessions::{OpenGrant, Reopen, ReopenId, SessionEnd, SessionHooks, SessionManager, TurnEnd},
};
use fleet_harness::fake::FakeDriver;
use fleet_proc::Supervisor;
use fleet_protocol::{
    PageRequest, StopScope,
    error::ErrorCode,
    event::{EventBody, SubscriptionFilter},
    request::{CreateSession, RequestBody, SessionFilter},
    response::ResponseBody,
};
use fleet_store::{Store, StoreConfig};
use std::{
    future::Future as _,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;

const CONTINUE: &str =
    "The fleet daemon restarted and interrupted your last turn. Continue where you left off.";

/// Claude can still be settling its native turn when initialize has answered.
#[derive(Default)]
struct SettlingDriver {
    refuse_continuation: bool,
    unknown_attempts: Option<Arc<std::sync::Mutex<Vec<TurnId>>>>,
}

#[derive(Debug, Default)]
struct FailResumeDriver {
    entered: Option<Arc<tokio::sync::Notify>>,
    resume_opens: Option<Arc<AtomicUsize>>,
}

type ResumeHandle = tokio::sync::OnceCell<Arc<dyn fleet_harness::HarnessSession>>;

struct ObservedDriver {
    opens: Arc<AtomicUsize>,
    resume_delay: Duration,
    resume_entered: Option<Arc<tokio::sync::Notify>>,
    resume_release: Option<Arc<tokio::sync::Notify>>,
    resume_handle: Option<Arc<ResumeHandle>>,
}

#[async_trait::async_trait]
impl fleet_harness::HarnessDriver for FailResumeDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_harness::HarnessDriver::capabilities(&FakeDriver::default(), agent)
    }

    async fn open(
        &self,
        spec: fleet_harness::SessionSpec,
        sink: fleet_harness::EventSink,
    ) -> Result<Arc<dyn fleet_harness::HarnessSession>, fleet_harness::HarnessError> {
        if spec.resume.is_some() {
            if let Some(resume_opens) = &self.resume_opens {
                resume_opens.fetch_add(1, Ordering::SeqCst);
            }
            if let Some(entered) = &self.entered {
                entered.notify_one();
                return std::future::pending().await;
            }
            return Err(fleet_harness::HarnessError::Protocol(
                "cold resume open refused".to_owned(),
            ));
        }
        fleet_harness::HarnessDriver::open(&FakeDriver::default(), spec, sink).await
    }
}

#[async_trait::async_trait]
impl fleet_harness::HarnessDriver for ObservedDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_harness::HarnessDriver::capabilities(&FakeDriver::default(), agent)
    }

    async fn open(
        &self,
        spec: fleet_harness::SessionSpec,
        sink: fleet_harness::EventSink,
    ) -> Result<Arc<dyn fleet_harness::HarnessSession>, fleet_harness::HarnessError> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        if spec.resume.is_some()
            && let Some(release) = &self.resume_release
        {
            if let Some(entered) = &self.resume_entered {
                entered.notify_one();
            }
            release.notified().await;
        }
        if spec.resume.is_some() && !self.resume_delay.is_zero() {
            let delay = tokio::time::sleep(self.resume_delay);
            tokio::pin!(delay);
            let mut signalled = false;
            std::future::poll_fn(|cx| {
                let state = delay.as_mut().poll(cx);
                if state.is_pending() && !signalled {
                    if let Some(entered) = &self.resume_entered {
                        entered.notify_one();
                    }
                    signalled = true;
                }
                state
            })
            .await;
        }
        let resumed = spec.resume.is_some();
        let handle = fleet_harness::HarnessDriver::open(&FakeDriver::default(), spec, sink).await?;
        if resumed && let Some(observed) = &self.resume_handle {
            observed.set(Arc::clone(&handle)).unwrap();
        }
        Ok(handle)
    }
}

#[derive(Default)]
struct ReopenCalls {
    resumed: AtomicUsize,
    ended: AtomicUsize,
}

impl SessionHooks for ReopenCalls {
    fn opened(&self, _session: &Session, _caps: &fleet_core::Capabilities) -> OpenGrant {
        OpenGrant::default()
    }

    fn turn_ended(&self, _event: TurnEnd) {}

    fn session_ended(&self, _event: SessionEnd) {}

    fn session_resumed(
        &self,
        _session: SessionId,
        _reopen: Reopen,
    ) -> futures::future::BoxFuture<'_, ()> {
        self.resumed.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }

    fn reopen_ended(&self, _session: SessionId, _id: ReopenId) {
        self.ended.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl fleet_harness::HarnessDriver for SettlingDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_harness::HarnessDriver::capabilities(&FakeDriver::default(), agent)
    }

    async fn open(
        &self,
        spec: fleet_harness::SessionSpec,
        sink: fleet_harness::EventSink,
    ) -> Result<Arc<dyn fleet_harness::HarnessSession>, fleet_harness::HarnessError> {
        let resumed = spec.resume.is_some();
        if resumed && !self.refuse_continuation && self.unknown_attempts.is_none() {
            let turn = TurnId::new();
            sink.emit(EventKind::TurnStarted {
                turn,
                provenance: Provenance::System,
            })
            .await
            .map_err(|_| fleet_harness::HarnessError::Closed)?;
            let sink = sink.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _ = sink
                    .emit(EventKind::TurnEnded {
                        turn,
                        outcome: fleet_core::event::TurnOutcome::Completed,
                        usage: None,
                    })
                    .await;
            });
        }
        let inner = fleet_harness::HarnessDriver::open(&FakeDriver::default(), spec, sink).await?;
        Ok(Arc::new(SettlingSession {
            inner,
            busy: std::sync::atomic::AtomicUsize::new(usize::from(resumed) * 2),
            refuse: resumed && self.refuse_continuation,
            unknown_attempts: self.unknown_attempts.clone().filter(|_| resumed),
        }))
    }
}

#[derive(Debug)]
struct SettlingSession {
    inner: Arc<dyn fleet_harness::HarnessSession>,
    busy: std::sync::atomic::AtomicUsize,
    refuse: bool,
    unknown_attempts: Option<Arc<std::sync::Mutex<Vec<TurnId>>>>,
}

#[async_trait::async_trait]
impl fleet_harness::HarnessSession for SettlingSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(
        &self,
        turn: TurnId,
        input: TurnInput,
    ) -> Result<(), fleet_harness::HarnessError> {
        if let Some(attempts) = &self.unknown_attempts {
            attempts.lock().unwrap().push(turn);
            return Err(fleet_harness::HarnessError::Timeout(
                "synthetic continuation reply",
            ));
        }
        if self.refuse {
            return Err(fleet_harness::HarnessError::Protocol(
                "continuation refused".to_owned(),
            ));
        }
        if self
            .busy
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok()
        {
            return Err(fleet_harness::HarnessError::Busy);
        }
        self.inner.start_turn(turn, input).await
    }

    async fn interrupt(&self) -> Result<(), fleet_harness::HarnessError> {
        self.inner.interrupt().await
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), fleet_harness::HarnessError> {
        self.inner.respond(request, decision).await
    }

    fn parkable(&self) -> bool {
        self.inner.parkable()
    }

    async fn close(
        &self,
        mode: fleet_harness::CloseMode,
    ) -> Result<fleet_core::model::NativeRef, fleet_harness::HarnessError> {
        self.inner.close(mode).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_continues_every_mid_turn_session_after_native_startup_settles() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let mut ids = Vec::new();
    for _ in 0..10 {
        let row = seeded(&kernel, cwd.path(), None).await;
        ids.push(row.id);
    }
    for id in &ids {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), *id, TurnInput::text("!wait"))
            .await
            .unwrap();
    }
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(
        home.path(),
        DriverRegistry::new().with(Arc::new(SettlingDriver::default())),
    )
    .await;
    assert_eq!(interrupted(&kernel).await.len(), ids.len());
    let mut sub = subscribe(&kernel);
    let server = fleet_daemon::server::Server::bind(
        Arc::clone(&kernel),
        fleet_daemon::server::ServerOptions::default(),
    )
    .await
    .unwrap();
    let stop = server.stop_token();
    let serving = tokio::spawn(server.run());
    let mut continued = std::collections::HashMap::<_, usize>::new();
    let mut finished = std::collections::HashMap::<_, usize>::new();
    let mut resumed_notices = std::collections::HashSet::new();
    let mut continued_notices = std::collections::HashSet::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        while finished.values().sum::<usize>() < ids.len() * 2
            || continued_notices.len() < ids.len()
        {
            if let Some(Delivery::Event(e)) = sub.next().await
                && let EventBody::Session { event, .. } = &*e.body
                && ids.contains(&event.session)
            {
                match event.kind {
                    EventKind::TurnStarted {
                        provenance: Provenance::System,
                        ..
                    } => {
                        *continued.entry(event.session).or_default() += 1;
                    }
                    EventKind::TurnEnded { .. } => {
                        *finished.entry(event.session).or_default() += 1;
                    }
                    EventKind::Notice { ref notice } if notice.code == "restart_resumed" => {
                        resumed_notices.insert(event.session);
                    }
                    EventKind::Notice { ref notice } if notice.code == "restart_continued" => {
                        continued_notices.insert(event.session);
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("every interrupted session must receive a continuation despite startup Busy");
    assert_eq!(continued.len(), ids.len());
    assert!(
        continued.values().all(|count| *count == 2),
        "one native startup turn and one continuation per session"
    );
    assert_eq!(resumed_notices.len(), ids.len());
    assert_eq!(interrupted(&kernel).await, []);
    for id in ids {
        let items = kernel
            .sessions
            .transcript(id, PageRequest::first(500))
            .await
            .unwrap();
        assert_eq!(
            items
                .items
                .iter()
                .filter(|item| matches!(
                    item.body,
                    fleet_core::event::ItemBody::Message {
                        role: fleet_core::event::Role::User,
                        ..
                    }
                ) && serde_json::to_string(item).unwrap().contains(CONTINUE))
                .count(),
            1
        );
    }
    stop.cancel();
    serving.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_restart_continuation_records_the_error_even_though_the_session_is_idle() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let row = seeded(&kernel, cwd.path(), None).await;
    kernel
        .sessions
        .send_turn(&RequestCtx::internal(), row.id, TurnInput::text("!wait"))
        .await
        .unwrap();
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(
        home.path(),
        DriverRegistry::new().with(Arc::new(SettlingDriver {
            refuse_continuation: true,
            ..SettlingDriver::default()
        })),
    )
    .await;
    let mut sub = subscribe(&kernel);
    let server = fleet_daemon::server::Server::bind(
        Arc::clone(&kernel),
        fleet_daemon::server::ServerOptions::default(),
    )
    .await
    .unwrap();
    let stop = server.stop_token();
    let serving = tokio::spawn(server.run());
    event(&mut sub, |body| matches!(body, EventBody::Session { event, .. } if event.session == row.id && matches!(&event.kind, EventKind::Notice { notice } if notice.code == "restart_resume_failed" && notice.message.contains("continuation refused")))).await;
    let listed = interrupted(&kernel).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].state, SessionState::Idle);
    assert!(
        listed[0]
            .interrupted
            .as_ref()
            .unwrap()
            .resume_error
            .as_ref()
            .unwrap()
            .contains("continuation refused")
    );
    let stored = kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.interrupted, listed[0].interrupted);
    stop.cancel();
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn retrying_an_unknown_restart_continuation_keeps_its_turn_and_does_not_dispatch() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let session = seeded(&kernel, cwd.path(), None).await.id;
    kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session, TurnInput::text("!wait"))
        .await
        .unwrap();
    kernel.shutdown().await;
    drop(kernel);

    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let kernel = open(
        home.path(),
        DriverRegistry::new().with(Arc::new(SettlingDriver {
            unknown_attempts: Some(Arc::clone(&attempts)),
            ..SettlingDriver::default()
        })),
    )
    .await;
    let retry = || async {
        kernel
            .sessions
            .resume_interrupted(
                &RequestCtx::internal(),
                &kernel.broker,
                vec![session],
                false,
                true,
                false,
            )
            .await
            .unwrap()
    };
    let first = retry().await;
    assert_eq!(first.continued, []);
    assert!(
        first
            .failed
            .iter()
            .any(|failure| failure.session == session)
    );
    let attempted = attempts.lock().unwrap().clone();
    let [turn] = attempted.as_slice() else {
        panic!("expected one dispatch, got {attempted:?}");
    };
    let turn = *turn;
    let retry_outcome = retry().await;
    assert_eq!(retry_outcome.continued, []);
    assert_eq!(*attempts.lock().unwrap(), [turn]);
    assert_eq!(
        kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::restart_turn(conn, session))
            .await
            .unwrap(),
        Some(turn),
    );
    assert!(retry_outcome.failed.iter().any(|failure| {
        failure.session == session && failure.reason.contains("previous restart continuation")
    }));
    kernel.shutdown().await;
}

// If the daemon refuses an agent's scheduled send on authority grounds before
// opening the harness, it keeps the session's interruption record.
#[tokio::test]
async fn a_guarded_send_refused_after_admission_keeps_the_interruption() {
    for refuse_at in [1, 2] {
        Box::pin(refused_guarded_send_keeps_the_interruption(refuse_at)).await;
    }
}

async fn refused_guarded_send_keeps_the_interruption(refuse_at: usize) {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let row = seeded(&kernel, cwd.path(), None).await;
    kernel
        .deps
        .on_restart
        .set(Some(OnRestart::Manual))
        .await
        .unwrap();
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    kernel.start_restart_recovery();
    assert_eq!(interrupted(&kernel).await.len(), 1);
    let interruption = kernel
        .sessions
        .get(row.id)
        .await
        .unwrap()
        .interrupted
        .unwrap();

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let refused = kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            row.id,
            TurnInput::text("from an agent"),
            fleet_protocol::request::SendOptions::default(),
            Some(refuse_from_check(&attempts, refuse_at)),
        )
        .await
        .expect_err("a narrowed creator's send was delivered");
    assert_eq!(refused.code, fleet_protocol::error::ErrorCode::Unauthorized);
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        refuse_at + 1
    );
    let still: Vec<SessionId> = interrupted(&kernel).await.iter().map(|s| s.id).collect();
    assert_eq!(
        still,
        [row.id],
        "the interruption record survives (refused at check {refuse_at})"
    );
    assert!(!kernel.sessions.is_live(row.id));
    let in_memory = kernel.sessions.get(row.id).await.unwrap();
    assert_eq!(in_memory.interrupted.as_deref(), Some(&*interruption));
    let stored = kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.interrupted.as_deref(), Some(&*interruption));
    kernel.shutdown().await;
    drop(kernel);
    // And it is what the store holds too: it is still interrupted after a
    // restart.
    let kernel = open(home.path(), drivers()).await;
    kernel.start_restart_recovery();
    let after: Vec<SessionId> = interrupted(&kernel).await.iter().map(|s| s.id).collect();
    assert_eq!(after, [row.id]);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_interrupted_cold_open_failure_preserves_store_and_restart() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let resume_opens = Arc::new(AtomicUsize::new(0));
    let (kernel, row, interruption) = manual_interruption(
        home.path(),
        cwd.path(),
        DriverRegistry::new().with(Arc::new(FailResumeDriver {
            resume_opens: Some(Arc::clone(&resume_opens)),
            ..FailResumeDriver::default()
        })),
    )
    .await;
    assert!(
        kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::any(conn, row.id))
            .await
            .unwrap(),
        "the seeded session must have a native conversation to resume"
    );
    let guard: fleet_daemon::reach::SendGuard = Arc::new(|| Box::pin(async { Ok(()) }));
    let error = tokio::time::timeout(
        Duration::from_secs(20),
        kernel.sessions.send_turn_with_options(
            &RequestCtx::internal(),
            row.id,
            TurnInput::text("guarded cold send"),
            fleet_protocol::request::SendOptions::default(),
            Some(guard),
        ),
    )
    .await
    .expect("guarded cold send timed out")
    .expect_err("the harness open should fail");
    assert_eq!(error.code, ErrorCode::Internal);
    assert_eq!(resume_opens.load(Ordering::SeqCst), 1);

    let after_failure = kernel.sessions.get(row.id).await.unwrap();
    assert_eq!(after_failure.interrupted.as_deref(), Some(&*interruption));
    assert!(!kernel.sessions.is_live(row.id));
    let stored = kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.interrupted.as_deref(), Some(&*interruption));

    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    let restarted = kernel.sessions.get(row.id).await.unwrap();
    assert_eq!(restarted.interrupted.as_deref(), Some(&*interruption));
    assert_eq!(interrupted(&kernel).await.len(), 1);
    kernel.shutdown().await;
}

#[tokio::test]
async fn a_guarded_interrupted_cold_open_timeout_keeps_the_starting_record() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let (kernel, row, interruption) = manual_interruption(
        home.path(),
        cwd.path(),
        DriverRegistry::new().with(Arc::new(FailResumeDriver {
            entered: Some(Arc::clone(&entered)),
            ..FailResumeDriver::default()
        })),
    )
    .await;
    assert!(
        kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::any(conn, row.id))
            .await
            .unwrap(),
        "the timeout case must open an existing native conversation"
    );

    // OPEN_TIMEOUT is 120 seconds. The clock is paused only once the driver
    // is held in its open (below): pausing earlier lets tokio auto-advance
    // past the wait for the driver while the open path still does real
    // blocking work (store reads), which made this flaky.
    let send_kernel = Arc::clone(&kernel);
    let send = tokio::spawn(async move {
        let guard: fleet_daemon::reach::SendGuard = Arc::new(|| Box::pin(async { Ok(()) }));
        send_kernel
            .sessions
            .send_turn_with_options(
                &RequestCtx::internal(),
                row.id,
                TurnInput::text("guarded timed open"),
                fleet_protocol::request::SendOptions::default(),
                Some(guard),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(30), entered.notified())
        .await
        .expect("the resume driver was not entered");

    // The driver is held in open. Its durable Starting snapshot must still
    // carry the interruption while the guarded cold send is unresolved.
    let starting = kernel.sessions.get(row.id).await.unwrap();
    assert_eq!(starting.state, SessionState::Starting);
    assert_eq!(starting.interrupted.as_deref(), Some(&*interruption));
    let stored_starting = kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_starting.state, SessionState::Starting);
    assert_eq!(stored_starting.interrupted.as_deref(), Some(&*interruption));

    // The open's timeout was armed on this runtime's clock: pausing now and
    // advancing past it expires it at once.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(120)).await;
    // The open's timer has fired. Back to real time to let the refusal
    // settle: its store writes are real blocking work, which a paused clock
    // would auto-advance past.
    tokio::time::resume();
    let error = tokio::time::timeout(Duration::from_secs(30), send)
        .await
        .expect("guarded open timeout did not settle")
        .expect("send task panicked")
        .expect_err("a timed-out harness open must refuse the send");
    assert_eq!(error.code, ErrorCode::Timeout);
    let after_timeout = kernel.sessions.get(row.id).await.unwrap();
    assert_eq!(after_timeout.interrupted.as_deref(), Some(&*interruption));
    assert_eq!(after_timeout.state, SessionState::Parked);
    assert!(!kernel.sessions.is_live(row.id));
    let stored_after_timeout = kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored_after_timeout.interrupted.as_deref(),
        Some(&*interruption)
    );
    kernel.shutdown().await;
}

async fn manual_interruption(
    home: &Path,
    cwd: &Path,
    resume_drivers: DriverRegistry,
) -> (Arc<Kernel>, Session, Box<fleet_core::model::Interruption>) {
    let kernel = open(home, drivers()).await;
    let row = seeded(&kernel, cwd, None).await;
    kernel
        .deps
        .on_restart
        .set(Some(OnRestart::Manual))
        .await
        .unwrap();
    kernel.shutdown().await;
    drop(kernel);

    let kernel = open(home, resume_drivers).await;
    kernel.start_restart_recovery();
    let interruption = kernel
        .sessions
        .get(row.id)
        .await
        .unwrap()
        .interrupted
        .expect("manual recovery records the interrupted session");
    (kernel, row, interruption)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_guarded_stopped_send_does_not_run_reopen_hooks() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    // This manager supplies observable hook counters. It shares the store and
    // worktrees but is not started, avoiding a second recovery/parking loop.
    let sessions = SessionManager::new(
        kernel.deps.clone(),
        drivers(),
        Arc::clone(&kernel.worktrees),
    );
    let hooks = Arc::new(ReopenCalls::default());
    sessions.set_hooks(hooks.clone());
    let row = sessions
        .create(&RequestCtx::internal(), request(cwd.path(), None))
        .await
        .unwrap();
    sessions.stop(row.id).await.unwrap();
    assert!(!sessions.is_live(row.id));
    assert_eq!(
        sessions.get(row.id).await.unwrap().state,
        SessionState::Stopped
    );

    let attempts = Arc::new(AtomicUsize::new(0));
    let error = sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            row.id,
            TurnInput::text("refused before reopening"),
            fleet_protocol::request::SendOptions::default(),
            Some(refuse_from_check(&attempts, 0)),
        )
        .await
        .expect_err("the narrowed caller's send was delivered");
    assert_eq!(error.code, ErrorCode::Unauthorized);
    assert_eq!(hooks.resumed.load(Ordering::SeqCst), 0);
    assert_eq!(hooks.ended.load(Ordering::SeqCst), 0);
    assert_eq!(
        sessions.get(row.id).await.unwrap().state,
        SessionState::Stopped
    );
    assert!(!sessions.is_live(row.id));
    kernel.shutdown().await;
}

/// A guard that passes its first `refuse_at` checks and refuses from then on:
/// the creator narrowed between two of the send's checks.
fn refuse_from_check(
    attempts: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    refuse_at: usize,
) -> fleet_daemon::reach::SendGuard {
    let attempts = std::sync::Arc::clone(attempts);
    std::sync::Arc::new(move || {
        let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if attempt < refuse_at {
                Ok(())
            } else {
                Err(fleet_daemon::ServiceError::new(
                    fleet_protocol::error::ErrorCode::Unauthorized,
                    "the creator was narrowed",
                ))
            }
        })
    })
}

async fn open(home: &Path, drivers: DriverRegistry) -> Arc<Kernel> {
    fleet_daemon::test_support::open(
        Paths::new(home),
        DaemonConfig {
            limits: Limits {
                idle_park_after: Duration::from_hours(1),
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        drivers,
        Supervisor::new(),
    )
    .await
    .unwrap()
}

async fn open_with_clock(
    home: &Path,
    drivers: DriverRegistry,
    clock: Arc<fleet_daemon::test_support::ManualClock>,
) -> Arc<Kernel> {
    Kernel::open_with_clock(
        Paths::new(home),
        DaemonConfig {
            limits: Limits {
                idle_park_after: Duration::from_hours(1),
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        drivers,
        Supervisor::new(),
        clock,
    )
    .await
    .unwrap()
}

fn drivers() -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(FakeDriver::default()))
}

fn subscribe(kernel: &Kernel) -> Subscription {
    kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap()
}

async fn event(sub: &mut Subscription, pred: impl Fn(&EventBody) -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(Delivery::Event(e)) = sub.next().await
                && pred(&e.body)
            {
                return;
            }
        }
    })
    .await
    .expect("expected event");
}

fn ended(body: &EventBody, id: SessionId, turn: TurnId) -> bool {
    matches!(body, EventBody::Session { event, .. } if event.session == id && matches!(event.kind, EventKind::TurnEnded { turn: t, .. } if t == turn))
}

fn cleared(body: &EventBody, id: SessionId) -> bool {
    matches!(body, EventBody::SessionUpserted(row) if row.id == id && row.interrupted.is_none())
}

fn request(cwd: &Path, agent: Option<&str>) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: agent.map(Into::into),
        },
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        reasoning_effort: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        mcp_servers: None,
        initial_prompt: None,
    }
}

async fn create(kernel: &Kernel, cwd: &Path, agent: Option<&str>) -> Session {
    kernel
        .sessions
        .create(&RequestCtx::internal(), request(cwd, agent))
        .await
        .unwrap()
}

async fn seeded(kernel: &Kernel, cwd: &Path, agent: Option<&str>) -> Session {
    let row = create(kernel, cwd, agent).await;
    let mut sub = subscribe(kernel);
    let turn = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), row.id, TurnInput::text("first"))
        .await
        .unwrap();
    event(&mut sub, |b| ended(b, row.id, turn)).await;
    kernel.sessions.get(row.id).await.unwrap()
}

async fn running_child(kernel: &Kernel, cwd: &Path, parent: SessionId) -> SessionId {
    let ctx = RequestCtx::internal();
    let child = kernel
        .sessions
        .create_child(&ctx, parent, request(cwd, None))
        .await
        .unwrap();
    kernel
        .sessions
        .send_turn(&ctx, child.id, TurnInput::text("!wait"))
        .await
        .unwrap();
    child.id
}

async fn restart_summaries(kernel: &Kernel, parent: SessionId) -> Vec<String> {
    use fleet_core::event::{ContentBlock, ItemBody, Role};

    kernel
        .sessions
        .open_snapshot(parent, 100, false)
        .await
        .unwrap();
    kernel
        .sessions
        .transcript(parent, PageRequest::first(100))
        .await
        .unwrap()
        .items
        .into_iter()
        .filter_map(|item| match item.body {
            ItemBody::Message {
                role: Role::User,
                content,
            } => Some(content),
            _ => None,
        })
        .flatten()
        .filter_map(|block| match block {
            ContentBlock::Text { text } if text.contains("The daemon restarted;") => Some(text),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn restart_groups_direct_children_for_their_parked_parent_only_once() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    kernel
        .deps
        .on_restart
        .set(Some(OnRestart::Manual))
        .await
        .unwrap();
    let parent = seeded(&kernel, cwd.path(), None).await.id;
    let other = seeded(&kernel, cwd.path(), None).await.id;
    let first = running_child(&kernel, cwd.path(), parent).await;
    let second = running_child(&kernel, cwd.path(), parent).await;
    let third = running_child(&kernel, cwd.path(), other).await;
    let unaffected = seeded(&kernel, cwd.path(), None).await.id;
    kernel
        .sessions
        .create_child(
            &RequestCtx::internal(),
            unaffected,
            request(cwd.path(), None),
        )
        .await
        .unwrap();
    kernel.shutdown().await;
    drop(kernel);

    for restart in 0..2 {
        let kernel = open(home.path(), drivers()).await;
        kernel.start_restart_recovery();
        for receiver in [parent, other, unaffected] {
            assert!(!kernel.sessions.is_live(receiver));
            let mut sub = subscribe(&kernel);
            if receiver == other && restart == 0 {
                kernel
                    .sessions
                    .resume(&RequestCtx::internal(), receiver, StopScope::Session)
                    .await
                    .unwrap();
                event(&mut sub, |body| matches!(body, EventBody::Session { event, .. }
                    if event.session == receiver && matches!(event.kind, EventKind::TurnEnded { .. }))).await;
                continue;
            }
            let turn = kernel
                .sessions
                .send_turn(&RequestCtx::internal(), receiver, TurnInput::text("back"))
                .await
                .unwrap();
            event(&mut sub, |body| ended(body, receiver, turn)).await;
        }
        for child in [first, second, third] {
            assert!(!kernel.sessions.is_live(child));
            assert!(
                kernel
                    .sessions
                    .get(child)
                    .await
                    .unwrap()
                    .interrupted
                    .is_some()
            );
        }
        let reports = restart_summaries(&kernel, parent).await;
        assert_eq!(reports.len(), 1, "{reports:?}");
        for child in [first, second] {
            assert_eq!(reports[0].matches(&child.to_string()).count(), 1);
        }
        assert!(!reports[0].contains(&third.to_string()));
        let reports = restart_summaries(&kernel, other).await;
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(reports[0].contains(&third.to_string()));
        assert_eq!(restart_summaries(&kernel, unaffected).await.len(), 0);
        kernel.shutdown().await;
    }
}

#[tokio::test]
async fn restarted_idle_parent_receives_one_summary_without_a_person_turn() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let parent = seeded(&kernel, cwd.path(), None).await.id;
    let first = running_child(&kernel, cwd.path(), parent).await;
    let second = running_child(&kernel, cwd.path(), parent).await;
    kernel.shutdown().await;
    let mut continued = kernel.sessions.get(second).await.unwrap();
    continued.interrupted.as_mut().unwrap().continued = true;
    Store::open(Paths::new(home.path()).db, StoreConfig::default())
        .unwrap()
        .write(fleet_store::WriteCmd::UpsertSession(continued))
        .await
        .unwrap();
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    let mut sub = subscribe(&kernel);
    kernel.start_restart_recovery();
    kernel.start_restart_recovery();
    event(&mut sub, |body| {
        matches!(body, EventBody::Session { event, .. }
        if event.session == parent && matches!(event.kind, EventKind::TurnEnded { .. }))
    })
    .await;
    let reports = restart_summaries(&kernel, parent).await;
    assert_eq!(reports.len(), 1, "{reports:?}");
    for child in [first, second] {
        assert_eq!(reports[0].matches(&child.to_string()).count(), 1);
    }
    assert!(
        reports[0].contains(&format!("{first}: interrupted; resume failed")),
        "{reports:?}"
    );
    assert!(
        reports[0].contains(&format!("{second}: interrupted; session resumed")),
        "{reports:?}"
    );
    kernel.shutdown().await;
}

async fn interrupted(kernel: &Kernel) -> Vec<Session> {
    kernel
        .sessions
        .list(
            SessionFilter {
                interrupted: true,
                ..SessionFilter::default()
            },
            PageRequest::first(500),
        )
        .await
        .unwrap()
        .items
}

async fn write_usage_interruption(
    kernel: &Kernel,
    id: SessionId,
    at: Timestamp,
    mid_turn: bool,
) -> Session {
    let mut row = kernel.sessions.get(id).await.unwrap();
    row.interrupted = Some(Box::new(Interruption {
        at,
        cause: InterruptionCause::UsageLimit,
        mid_turn,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: Some(UsageLimitStop {
            resets_at: Some(at.as_millis() / 1000 + 3600),
            kind: UsageLimitKind::Account,
            endpoint: None,
            short_retry: false,
        }),
    }));
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    row
}

async fn write_crash_interruption(kernel: &Kernel, id: SessionId, at: Timestamp) -> Interruption {
    let mut row = kernel.sessions.get(id).await.unwrap();
    let record = Interruption {
        at,
        cause: InterruptionCause::Crash,
        mid_turn: false,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    };
    row.interrupted = Some(Box::new(record.clone()));
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    record
}

async fn write_interruption_cause(kernel: &Kernel, id: SessionId, cause: InterruptionCause) {
    let mut row = kernel.sessions.get(id).await.unwrap();
    row.interrupted.as_mut().unwrap().cause = cause;
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
}

async fn usage_resume(kernel: &Kernel, id: SessionId) -> fleet_core::scheduled::ScheduledSend {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(send) = kernel
                .scheduled
                .list(Some(id), Vec::new(), PageRequest::default())
                .await
                .unwrap()
                .items
                .into_iter()
                .find(|send| {
                    matches!(
                        send.created_by,
                        fleet_core::scheduled::ScheduledBy::UsageLimit { .. }
                    ) && send.state == fleet_core::scheduled::ScheduledState::Pending
                })
            {
                return send;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("usage resume should be scheduled")
}

async fn fail_usage_limit(kernel: &Kernel, id: SessionId) {
    let turn = kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            id,
            TurnInput::text("!limit 100\n!fail limit"),
            fleet_protocol::request::SendOptions::default(),
            None,
        )
        .await
        .unwrap();
    crate::wait::turn_ended(kernel, id, turn).await;
    usage_resume(kernel, id).await;
}

async fn set_permission_mode(kernel: &Kernel, id: SessionId, mode: PermissionMode) {
    kernel
        .sessions
        .update_settings(
            id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(mode),
            None,
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restricted_caller_cannot_resume_or_dismiss_out_of_reach_usage_rows() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let clock = fleet_daemon::test_support::ManualClock::new(Timestamp(1_000_000));
    let kernel = open_with_clock(home.path(), drivers(), clock).await;
    let owner = seeded(&kernel, cwd.path(), None).await;
    let hidden = seeded(&kernel, cwd.path(), None).await;
    let reachable = seeded(&kernel, cwd.path(), None).await;
    let bulk_reachable = seeded(&kernel, cwd.path(), None).await;
    set_permission_mode(&kernel, owner.id, PermissionMode::Ask).await;
    set_permission_mode(&kernel, hidden.id, PermissionMode::FullAccess).await;
    for id in [reachable.id, bulk_reachable.id] {
        set_permission_mode(&kernel, id, PermissionMode::Ask).await;
    }
    for id in [hidden.id, reachable.id, bulk_reachable.id] {
        fail_usage_limit(&kernel, id).await;
    }
    let hidden_retry = usage_resume(&kernel, hidden.id).await;
    let reachable_retry = usage_resume(&kernel, reachable.id).await;
    let bulk_retry = usage_resume(&kernel, bulk_reachable.id).await;

    let pid = std::process::id();
    let identity = ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("test process start time"),
    };
    let _binding = kernel.deps.credentials.bind_process(
        pid,
        identity.start_time,
        owner.id,
        PermissionMode::Ask,
    );
    let ctx = ask_caller(owner.id, identity);

    let resume_refused = kernel
        .handle(
            &ctx,
            RequestBody::ResumeInterrupted {
                sessions: vec![hidden.id],
                all: false,
                continue_turns: true,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(
            &resume_refused,
            ResponseBody::InterruptedOutcome(outcome)
                if outcome.resumed.is_empty()
                    && outcome.queued.is_empty()
                    && outcome.failed.iter().any(|failure| failure.session == hidden.id)
        ),
        "unexpected resume result: {resume_refused:?}"
    );
    assert!(
        kernel
            .sessions
            .get(hidden.id)
            .await
            .unwrap()
            .interrupted
            .is_some()
    );
    assert_eq!(
        kernel.scheduled.get(hidden_retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Pending
    );

    let refused = kernel
        .handle(
            &ctx,
            RequestBody::DismissInterrupted {
                sessions: vec![hidden.id],
                all: false,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        refused,
        ResponseBody::InterruptedOutcome(ref outcome)
            if outcome.dismissed.is_empty()
                && outcome.failed.iter().any(|failure| failure.session == hidden.id)
    ));
    assert_eq!(
        kernel
            .sessions
            .get(hidden.id)
            .await
            .unwrap()
            .interrupted
            .as_deref()
            .unwrap()
            .cause,
        InterruptionCause::UsageLimit
    );
    assert_eq!(
        kernel.scheduled.get(hidden_retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Pending
    );

    let allowed = kernel
        .handle(
            &ctx,
            RequestBody::DismissInterrupted {
                sessions: vec![reachable.id],
                all: false,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        allowed,
        ResponseBody::InterruptedOutcome(ref outcome)
            if outcome.dismissed == [reachable.id] && outcome.failed.is_empty()
    ));
    assert_eq!(
        kernel
            .scheduled
            .get(reachable_retry.id)
            .await
            .unwrap()
            .state,
        fleet_core::scheduled::ScheduledState::Cancelled
    );

    let all = kernel
        .handle(
            &ctx,
            RequestBody::DismissInterrupted {
                sessions: Vec::new(),
                all: true,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        all,
        ResponseBody::InterruptedOutcome(ref outcome)
            if outcome.dismissed == [bulk_reachable.id] && outcome.failed.is_empty()
    ));
    assert!(
        kernel
            .sessions
            .get(hidden.id)
            .await
            .unwrap()
            .interrupted
            .is_some()
    );
    assert_eq!(
        kernel.scheduled.get(hidden_retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Pending
    );
    assert_eq!(
        kernel.scheduled.get(bulk_retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Cancelled
    );
    kernel.shutdown().await;
}

fn ask_caller(session: SessionId, harness: ProcessIdentity) -> RequestCtx {
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Session(SessionCaller {
        session: Some(session),
        harness: Some(harness),
        evidence: Evidence::Tree,
    });
    ctx
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_policy_persists_and_explicit_resume_dismiss_send_and_cold_stop_clear() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let mut rows = Vec::new();
    for i in 0..4 {
        rows.push(seeded(&kernel, cwd.path(), (i == 3).then_some("fake:resume=0")).await);
    }
    let info = kernel
        .deps
        .on_restart
        .set(Some(OnRestart::Manual))
        .await
        .unwrap();
    assert!(info.stored);
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    assert_eq!(kernel.deps.on_restart.info().on_restart, OnRestart::Manual);
    kernel.start_restart_recovery();
    assert_eq!(interrupted(&kernel).await.len(), 4);
    assert!(rows.iter().all(|r| !kernel.sessions.is_live(r.id)));
    let cancelled = RequestCtx::internal();
    cancelled.cancel.cancel();
    let out = kernel
        .sessions
        .resume_interrupted(&cancelled, &kernel.broker, Vec::new(), true, true, true)
        .await
        .unwrap();
    assert_eq!(out.resumed, []);
    assert_eq!(interrupted(&kernel).await.len(), 4);
    let mut sub = subscribe(&kernel);
    let out = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: vec![rows[0].id],
                all: false,
                continue_turns: true,
                cause: None,
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(out, ResponseBody::InterruptedOutcome(ref o) if o.resumed == [rows[0].id] && o.continued.is_empty())
    );
    event(&mut sub, |b| cleared(b, rows[0].id)).await;
    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::DismissInterrupted {
                sessions: vec![rows[1].id],
                all: false,
                cause: None,
            },
        )
        .await
        .unwrap();
    event(&mut sub, |b| cleared(b, rows[1].id)).await;
    kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            rows[2].id,
            TurnInput::text("person resumes"),
        )
        .await
        .unwrap();
    event(&mut sub, |b| cleared(b, rows[2].id)).await;
    // Exercise the terminal cold-stop no-op as well as a normal cold stop.
    assert_eq!(
        kernel.sessions.get(rows[3].id).await.unwrap().state,
        SessionState::Stopped
    );
    kernel.sessions.stop(rows[3].id).await.unwrap();
    event(&mut sub, |b| cleared(b, rows[3].id)).await;
    assert_eq!(interrupted(&kernel).await, []);
    for req in [
        RequestBody::ResumeInterrupted {
            sessions: Vec::new(),
            all: false,
            continue_turns: true,
            cause: None,
        },
        RequestBody::DismissInterrupted {
            sessions: Vec::new(),
            all: false,
            cause: None,
        },
        RequestBody::DismissInterrupted {
            sessions: vec![rows[0].id],
            all: true,
            cause: None,
        },
    ] {
        assert_eq!(
            kernel
                .handle(&RequestCtx::internal(), req)
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidRequest
        );
    }
    let missing = SessionId::new();
    let out = kernel
        .sessions
        .dismiss_interrupted(vec![missing, rows[0].id], false)
        .await
        .unwrap();
    assert_eq!(out.failed.len(), 1);
    assert_eq!(out.failed[0].session, missing);
    let info = kernel.deps.on_restart.set(None).await.unwrap();
    assert_eq!(info.on_restart, OnRestart::AutoResume);
    assert!(!info.stored);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_cause_filter_and_bulk_actions_only_touch_the_requested_cause() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let first = open(home.path(), drivers()).await;
    let usage_a = seeded(&first, cwd.path(), None).await;
    let usage_b = seeded(&first, cwd.path(), None).await;
    let crash = seeded(&first, cwd.path(), None).await;
    let shutdown = seeded(&first, cwd.path(), None).await;
    first.shutdown().await;
    drop(first);

    let kernel = open(home.path(), drivers()).await;
    write_usage_interruption(&kernel, usage_a.id, Timestamp(10_000), false).await;
    write_usage_interruption(&kernel, usage_b.id, Timestamp(20_000), false).await;
    write_interruption_cause(&kernel, crash.id, InterruptionCause::Crash).await;

    let listed = kernel
        .sessions
        .list(
            SessionFilter {
                interrupted_cause: Some(InterruptionCause::UsageLimit),
                ..SessionFilter::default()
            },
            PageRequest::first(500),
        )
        .await
        .unwrap();
    let mut listed_ids: Vec<_> = listed.items.iter().map(|row| row.id).collect();
    listed_ids.sort_unstable();
    let mut expected_usage = vec![usage_a.id, usage_b.id];
    expected_usage.sort_unstable();
    assert_eq!(listed_ids, expected_usage);

    let refused_resume = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: vec![crash.id],
                all: false,
                continue_turns: false,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        refused_resume,
        ResponseBody::InterruptedOutcome(ref outcome)
            if outcome.failed.iter().any(|failure| failure.session == crash.id)
                && outcome.resumed.is_empty()
    ));
    let refused_dismiss = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::DismissInterrupted {
                sessions: vec![shutdown.id],
                all: false,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        refused_dismiss,
        ResponseBody::InterruptedOutcome(ref outcome)
            if outcome.failed.iter().any(|failure| failure.session == shutdown.id)
                && outcome.dismissed.is_empty()
    ));

    let resumed = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: Vec::new(),
                all: true,
                continue_turns: false,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        resumed,
        ResponseBody::InterruptedOutcome(ref outcome)
            if outcome.resumed.iter().copied().collect::<std::collections::HashSet<_>>()
                == expected_usage.iter().copied().collect()
    ));
    for id in [crash.id, shutdown.id] {
        assert_eq!(
            kernel
                .sessions
                .get(id)
                .await
                .unwrap()
                .interrupted
                .unwrap()
                .cause,
            if id == crash.id {
                InterruptionCause::Crash
            } else {
                InterruptionCause::Shutdown
            }
        );
    }
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cause_filtered_resume_preserves_interrupted_prerequisite_ancestors() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;

    let usage_root = seeded(&kernel, cwd.path(), None).await;
    let crash_child = kernel
        .sessions
        .create_child(
            &RequestCtx::internal(),
            usage_root.id,
            request(cwd.path(), None),
        )
        .await
        .unwrap();
    let mut events = subscribe(&kernel);
    let child_turn = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            crash_child.id,
            TurnInput::text("seed child"),
        )
        .await
        .unwrap();
    event(&mut events, |body| ended(body, crash_child.id, child_turn)).await;
    fail_usage_limit(&kernel, usage_root.id).await;
    let usage_retry = usage_resume(&kernel, usage_root.id).await;
    let usage_stop = kernel
        .sessions
        .get(usage_root.id)
        .await
        .unwrap()
        .interrupted
        .unwrap();
    kernel.sessions.stop(crash_child.id).await.unwrap();
    let crash_at = Timestamp(2_000_000);
    write_crash_interruption(&kernel, crash_child.id, crash_at).await;

    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: vec![crash_child.id],
                all: false,
                continue_turns: false,
                cause: Some(InterruptionCause::Crash),
            },
        )
        .await
        .unwrap();
    let usage_root_after = kernel.sessions.get(usage_root.id).await.unwrap();
    assert_eq!(usage_root_after.interrupted.as_deref(), Some(&*usage_stop));
    assert_eq!(
        kernel.scheduled.get(usage_retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Pending
    );

    let crash_root = seeded(&kernel, cwd.path(), None).await;
    let usage_child = kernel
        .sessions
        .create_child(
            &RequestCtx::internal(),
            crash_root.id,
            request(cwd.path(), None),
        )
        .await
        .unwrap();
    let mut events = subscribe(&kernel);
    let child_turn = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            usage_child.id,
            TurnInput::text("seed child"),
        )
        .await
        .unwrap();
    event(&mut events, |body| ended(body, usage_child.id, child_turn)).await;
    kernel.sessions.stop(usage_child.id).await.unwrap();
    kernel.sessions.stop(crash_root.id).await.unwrap();
    let crash_at = Timestamp(3_000_000);
    write_crash_interruption(&kernel, crash_root.id, crash_at).await;
    write_usage_interruption(&kernel, usage_child.id, Timestamp(4_000_000), false).await;

    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: vec![usage_child.id],
                all: false,
                continue_turns: false,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        kernel
            .sessions
            .get(crash_root.id)
            .await
            .unwrap()
            .interrupted
            .as_deref()
            .unwrap()
            .cause,
        InterruptionCause::Crash
    );
    assert!(
        kernel
            .sessions
            .get(usage_child.id)
            .await
            .unwrap()
            .interrupted
            .is_none()
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_resume_clears_usage_stop_only_after_success_and_cold_hide_clears_it() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let clock = fleet_daemon::test_support::ManualClock::new(Timestamp(1_000_000));
    let first = open_with_clock(home.path(), drivers(), Arc::clone(&clock)).await;
    let resumed = seeded(&first, cwd.path(), None).await;
    let hidden = seeded(&first, cwd.path(), None).await;
    fail_usage_limit(&first, resumed.id).await;
    fail_usage_limit(&first, hidden.id).await;
    first.shutdown().await;
    drop(first);

    let kernel = open_with_clock(home.path(), drivers(), clock).await;
    assert!(!kernel.sessions.is_live(hidden.id));
    let resumed_retry = usage_resume(&kernel, resumed.id).await;
    let hidden_retry = usage_resume(&kernel, hidden.id).await;

    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeSession {
                id: resumed.id,
                scope: fleet_protocol::request::StopScope::Session,
            },
        )
        .await
        .unwrap();
    assert!(
        kernel
            .sessions
            .get(resumed.id)
            .await
            .unwrap()
            .interrupted
            .is_none()
    );
    assert_eq!(
        kernel.scheduled.get(resumed_retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Cancelled
    );

    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSession {
                pinned: None,
                id: hidden.id,
                title: None,
                hidden: Some(true),
                tab_order: None,
                focus: None,
            },
        )
        .await
        .unwrap();
    let hidden_row = kernel.sessions.get(hidden.id).await.unwrap();
    assert!(hidden_row.hidden);
    assert!(hidden_row.interrupted.is_none());
    assert!(!kernel.sessions.is_live(hidden.id));
    assert_eq!(
        kernel.scheduled.get(hidden_retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Cancelled
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_keeps_the_usage_stop_and_retry() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let target = seeded(&kernel, cwd.path(), None).await;
    fail_usage_limit(&kernel, target.id).await;
    let retry = usage_resume(&kernel, target.id).await;
    let stop = kernel.sessions.get(target.id).await.unwrap().interrupted;
    assert!(stop.is_some());

    let ResponseBody::CompactStarted { turn, .. } = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::CompactSession {
                id: target.id,
                instructions: None,
                confirm: false,
                observe: false,
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected a compaction turn");
    };
    crate::wait::turn_ended(&kernel, target.id, turn).await;
    let row = kernel.sessions.get(target.id).await.unwrap();
    let last_turn = row.last_turn.unwrap();
    assert_eq!(last_turn.turn, turn);
    assert_eq!(last_turn.outcome, fleet_core::event::TurnOutcome::Completed);
    assert_eq!(row.interrupted, stop, "compaction must keep the usage stop");
    assert_eq!(
        kernel.scheduled.get(retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Pending
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_resume_failure_keeps_usage_stop() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let first = open(home.path(), drivers()).await;
    let row = seeded(&first, cwd.path(), None).await;
    fail_usage_limit(&first, row.id).await;
    first.shutdown().await;
    drop(first);

    let kernel = open(
        home.path(),
        DriverRegistry::new().with(Arc::new(FailResumeDriver::default())),
    )
    .await;
    let stop = kernel.sessions.get(row.id).await.unwrap();
    let retry = usage_resume(&kernel, row.id).await;
    assert_eq!(
        stop.interrupted.as_ref().unwrap().cause,
        InterruptionCause::UsageLimit
    );
    let error = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeSession {
                id: row.id,
                scope: fleet_protocol::request::StopScope::Session,
            },
        )
        .await
        .expect_err("the resume driver refuses to reopen");
    assert_eq!(error.code, ErrorCode::Internal);
    let failed_stop = kernel
        .sessions
        .get(row.id)
        .await
        .unwrap()
        .interrupted
        .unwrap();
    assert_eq!(failed_stop.cause, InterruptionCause::UsageLimit);
    assert_eq!(failed_stop.at, stop.interrupted.as_ref().unwrap().at);
    assert_eq!(
        failed_stop.limit.as_ref(),
        stop.interrupted.as_ref().unwrap().limit.as_ref()
    );
    assert!(
        failed_stop
            .resume_error
            .as_deref()
            .is_some_and(|error| !error.is_empty())
    );
    assert_eq!(
        kernel.scheduled.get(retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Pending
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_continuing_usage_resume_clears_and_cancels_retry_without_reopening() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let clock = fleet_daemon::test_support::ManualClock::new(Timestamp(1_000_000));
    let opens = Arc::new(AtomicUsize::new(0));
    let kernel = open_with_clock(
        home.path(),
        DriverRegistry::new().with(Arc::new(ObservedDriver {
            opens: Arc::clone(&opens),
            resume_delay: Duration::ZERO,
            resume_entered: None,
            resume_release: None,
            resume_handle: None,
        })),
        clock,
    )
    .await;
    let row = seeded(&kernel, cwd.path(), None).await;
    fail_usage_limit(&kernel, row.id).await;
    let retry = usage_resume(&kernel, row.id).await;
    kernel.sessions.park(row.id).await.unwrap();
    let opens_before_resume = opens.load(Ordering::SeqCst);

    let response = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: vec![row.id],
                all: false,
                continue_turns: false,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    let ResponseBody::InterruptedOutcome(outcome) = response else {
        panic!("not an interrupted outcome: {response:?}");
    };
    assert_eq!(outcome.resumed, [row.id]);
    assert_eq!(outcome.queued, Vec::new());
    assert_eq!(outcome.continued, Vec::new());
    assert_eq!(outcome.failed, Vec::new());
    assert!(
        kernel
            .sessions
            .get(row.id)
            .await
            .unwrap()
            .interrupted
            .is_none()
    );
    assert_eq!(
        kernel.scheduled.get(retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Cancelled
    );
    assert_eq!(
        kernel.sessions.get(row.id).await.unwrap().state,
        SessionState::Parked
    );
    assert!(!kernel.sessions.is_live(row.id));
    assert_eq!(opens.load(Ordering::SeqCst), opens_before_resume);
    kernel.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_keeps_the_source_usage_stop_and_starts_without_one() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let source = seeded(&kernel, cwd.path(), None).await;
    fail_usage_limit(&kernel, source.id).await;
    let source_stop = kernel.sessions.get(source.id).await.unwrap().interrupted;

    let response = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ForkSession { id: source.id },
        )
        .await
        .unwrap();
    let ResponseBody::Session(fork) = response else {
        panic!("not a session: {response:?}");
    };
    assert_ne!(fork.id, source.id);
    assert!(fork.interrupted.is_none());
    assert_eq!(
        kernel.sessions.get(source.id).await.unwrap().interrupted,
        source_stop
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_recovery_preserves_usage_stop_and_auto_resume_skips_it() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let row = seeded(&kernel, cwd.path(), None).await;
    kernel.shutdown().await;
    let mut orphan = kernel.sessions.get(row.id).await.unwrap();
    let stop_at = Timestamp(60_000);
    orphan.state = SessionState::Running {
        turn: TurnId::new(),
    };
    orphan.interrupted = Some(Box::new(Interruption {
        at: stop_at,
        cause: InterruptionCause::UsageLimit,
        mid_turn: true,
        cancelled_approvals: 2,
        continued: false,
        resume_error: None,
        limit: Some(UsageLimitStop {
            resets_at: Some(90_000),
            kind: UsageLimitKind::Account,
            endpoint: None,
            short_retry: false,
        }),
    }));
    Store::open(Paths::new(home.path()).db, StoreConfig::default())
        .unwrap()
        .write(fleet_store::WriteCmd::UpsertSession(orphan))
        .await
        .unwrap();
    drop(kernel);

    let recovered = open(home.path(), drivers()).await;
    let record = recovered
        .sessions
        .get(row.id)
        .await
        .unwrap()
        .interrupted
        .unwrap();
    assert_eq!(record.cause, InterruptionCause::UsageLimit);
    assert_eq!(record.at, stop_at);
    assert_eq!(record.cancelled_approvals, 2);
    assert_eq!(record.limit.as_ref().unwrap().resets_at, Some(90_000));
    recovered.start_restart_recovery();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!recovered.sessions.is_live(row.id));
    assert_eq!(
        recovered
            .sessions
            .get(row.id)
            .await
            .unwrap()
            .interrupted
            .unwrap()
            .cause,
        InterruptionCause::UsageLimit
    );
    recovered.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_bulk_resume_expedites_retries_without_reopening_in_the_request() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let clock = fleet_daemon::test_support::ManualClock::new(Timestamp(1_000_000));
    let opens = Arc::new(AtomicUsize::new(0));
    let kernel = open_with_clock(
        home.path(),
        DriverRegistry::new().with(Arc::new(ObservedDriver {
            opens: Arc::clone(&opens),
            resume_delay: Duration::ZERO,
            resume_entered: None,
            resume_release: None,
            resume_handle: None,
        })),
        Arc::clone(&clock),
    )
    .await;

    let existing = seeded(&kernel, cwd.path(), None).await;
    fail_usage_limit(&kernel, existing.id).await;
    let existing_retry = usage_resume(&kernel, existing.id).await;
    kernel.sessions.park(existing.id).await.unwrap();

    kernel.deps.usage_resume.set(Some(false)).await.unwrap();
    let missing = seeded(&kernel, cwd.path(), None).await;
    let turn = kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            missing.id,
            TurnInput::text("!limit 100\n!fail limit"),
            fleet_protocol::request::SendOptions::default(),
            None,
        )
        .await
        .unwrap();
    crate::wait::turn_ended(&kernel, missing.id, turn).await;
    assert!(
        kernel
            .scheduled
            .list(Some(missing.id), Vec::new(), PageRequest::default())
            .await
            .unwrap()
            .items
            .iter()
            .all(|send| !matches!(
                send.created_by,
                fleet_core::scheduled::ScheduledBy::UsageLimit { .. }
            ))
    );
    kernel.sessions.park(missing.id).await.unwrap();

    let crash = seeded(&kernel, cwd.path(), None).await;
    kernel.sessions.stop(crash.id).await.unwrap();
    let crash_stop = write_crash_interruption(&kernel, crash.id, Timestamp(3_000_000)).await;
    let existing_stop = kernel
        .sessions
        .get(existing.id)
        .await
        .unwrap()
        .interrupted
        .unwrap()
        .at;
    let missing_stop = kernel
        .sessions
        .get(missing.id)
        .await
        .unwrap()
        .interrupted
        .unwrap()
        .at;
    let opens_before_request = opens.load(Ordering::SeqCst);
    let usage_order: Vec<_> = kernel
        .sessions
        .list(
            SessionFilter {
                interrupted: true,
                interrupted_cause: Some(InterruptionCause::UsageLimit),
                include_hidden: true,
                ..SessionFilter::default()
            },
            PageRequest::first(500),
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(
        usage_order
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>(),
        [existing.id, missing.id].into_iter().collect()
    );
    let mut events = subscribe(&kernel);
    let (delivery_reached, release_delivery) = kernel.scheduled.delivery_gate().arm();
    kernel.start_scheduled_sends();

    let response = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ResumeInterrupted {
                sessions: Vec::new(),
                all: true,
                continue_turns: true,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .unwrap();
    let ResponseBody::InterruptedOutcome(outcome) = response else {
        panic!("not an interrupted outcome: {response:?}");
    };
    assert_eq!(outcome.queued, usage_order);
    assert_eq!(outcome.resumed, Vec::new());
    assert_eq!(outcome.continued, Vec::new());
    assert_eq!(outcome.failed, Vec::new());

    tokio::time::timeout(Duration::from_secs(5), delivery_reached)
        .await
        .expect("the expedited retry should reach scheduled delivery")
        .unwrap();
    assert_eq!(opens.load(Ordering::SeqCst), opens_before_request);
    for (position, id) in usage_order.iter().copied().enumerate() {
        let expected_stop = if id == existing.id {
            existing_stop
        } else {
            missing_stop
        };
        let scheduled = kernel
            .scheduled
            .list(Some(id), Vec::new(), PageRequest::default())
            .await
            .unwrap()
            .items
            .into_iter()
            .find(|send| {
                send.creator.is_some()
                    && matches!(
                        &send.created_by,
                        fleet_core::scheduled::ScheduledBy::UsageLimit {
                            stop_at: Some(at),
                            ..
                        } if *at == expected_stop
                    )
            })
            .expect("each usage stop should have a retry");
        let offset = i64::try_from(position).unwrap().saturating_mul(10_000);
        assert_eq!(
            scheduled.due_at,
            Timestamp(1_000_000_i64.saturating_add(offset))
        );
        if id == existing.id {
            assert_ne!(scheduled.id, existing_retry.id);
            assert_eq!(
                kernel.scheduled.get(existing_retry.id).await.unwrap(),
                existing_retry
            );
        } else {
            assert!(matches!(
                scheduled.created_by,
                fleet_core::scheduled::ScheduledBy::UsageLimit { attempt: 1, .. }
            ));
        }
        assert_eq!(
            scheduled.state,
            if position == 0 {
                fleet_core::scheduled::ScheduledState::Sending
            } else {
                fleet_core::scheduled::ScheduledState::Pending
            }
        );
        assert_eq!(
            kernel
                .sessions
                .get(id)
                .await
                .unwrap()
                .interrupted
                .as_deref()
                .unwrap()
                .cause,
            InterruptionCause::UsageLimit
        );
    }
    assert_eq!(
        kernel
            .sessions
            .get(crash.id)
            .await
            .unwrap()
            .interrupted
            .as_deref(),
        Some(&crash_stop)
    );

    release_delivery.send(()).unwrap();
    event(&mut events, |body| {
        matches!(body,
            EventBody::Session { event, .. }
                if event.session == usage_order[0]
                    && matches!(event.kind, EventKind::TurnStarted {
                        provenance: Provenance::System,
                        ..
                    })
        )
    })
    .await;
    crate::wait::wait_for("the first usage stop to clear on acceptance", || async {
        kernel
            .sessions
            .get(usage_order[0])
            .await
            .unwrap()
            .interrupted
            .is_none()
            .then_some(())
    })
    .await;
    assert!(
        kernel
            .sessions
            .get(usage_order[1])
            .await
            .unwrap()
            .interrupted
            .is_some()
    );

    clock.advance(Duration::from_secs(10));
    event(&mut events, |body| {
        matches!(body,
            EventBody::Session { event, .. }
                if event.session == usage_order[1]
                    && matches!(event.kind, EventKind::TurnStarted {
                        provenance: Provenance::System,
                        ..
                    })
        )
    })
    .await;
    crate::wait::wait_for("the second usage stop to clear on acceptance", || async {
        kernel
            .sessions
            .get(usage_order[1])
            .await
            .unwrap()
            .interrupted
            .is_none()
            .then_some(())
    })
    .await;
    assert_eq!(
        kernel
            .sessions
            .get(crash.id)
            .await
            .unwrap()
            .interrupted
            .as_deref(),
        Some(&crash_stop)
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dismissal_rechecks_authority_inside_the_guarded_row_edit() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let owner = seeded(&kernel, cwd.path(), None).await;
    let target = seeded(&kernel, cwd.path(), None).await;
    for id in [owner.id, target.id] {
        set_permission_mode(&kernel, id, PermissionMode::Ask).await;
    }

    let pid = std::process::id();
    let identity = ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("test process start time"),
    };
    let _binding = kernel.deps.credentials.bind_process(
        pid,
        identity.start_time,
        owner.id,
        PermissionMode::Ask,
    );
    let ctx = ask_caller(owner.id, identity);

    // Hold the actor after it commits the usage stop. The dismissal's row edit
    // can then wait in the actor queue while this caller's floor is lowered.
    let (idle, release_idle) = kernel.sessions.turn_idle_pause().arm(target.id);
    fail_usage_limit(&kernel, target.id).await;
    tokio::time::timeout(Duration::from_secs(5), idle)
        .await
        .expect("usage turn should reach the idle pause")
        .unwrap();

    let edit_queued = kernel.sessions.edit_queued().arm(target.id);
    let dismissing = {
        let kernel = Arc::clone(&kernel);
        let ctx = ctx.clone();
        tokio::spawn(async move {
            kernel
                .handle(
                    &ctx,
                    RequestBody::DismissInterrupted {
                        sessions: vec![target.id],
                        all: false,
                        cause: Some(InterruptionCause::UsageLimit),
                    },
                )
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), edit_queued)
        .await
        .expect("dismissal edit should wait in the actor queue")
        .unwrap();

    kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    release_idle.send(()).unwrap();
    let ResponseBody::InterruptedOutcome(outcome) = dismissing.await.unwrap().unwrap() else {
        panic!("not an interrupted outcome");
    };
    assert_eq!(outcome.dismissed, Vec::new());
    assert!(
        outcome
            .failed
            .iter()
            .any(|failure| failure.session == target.id)
    );
    assert!(
        kernel
            .sessions
            .get(target.id)
            .await
            .unwrap()
            .interrupted
            .is_some()
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_continuing_resume_rechecks_authority_inside_the_guarded_row_edit() {
    Box::pin(resume_clear_rechecks_caller(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_op_resume_keeps_the_usage_stop_and_retry_after_the_caller_is_narrowed() {
    Box::pin(resume_clear_rechecks_caller(true)).await;
}

async fn resume_clear_rechecks_caller(explicit: bool) {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let owner = seeded(&kernel, cwd.path(), None).await;
    let target = seeded(&kernel, cwd.path(), None).await;
    for id in [owner.id, target.id] {
        set_permission_mode(&kernel, id, PermissionMode::Ask).await;
    }

    let pid = std::process::id();
    let identity = ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("test process start time"),
    };
    let _binding = kernel.deps.credentials.bind_process(
        pid,
        identity.start_time,
        owner.id,
        PermissionMode::Ask,
    );
    let ctx = ask_caller(owner.id, identity);

    // Hold the actor after it commits the usage stop. The resume edit can then
    // wait in the actor queue while this caller's floor is lowered.
    let (idle, release_idle) = kernel.sessions.turn_idle_pause().arm(target.id);
    fail_usage_limit(&kernel, target.id).await;
    tokio::time::timeout(Duration::from_secs(5), idle)
        .await
        .expect("usage turn should reach the idle pause")
        .unwrap();
    let retry = usage_resume(&kernel, target.id).await;

    let edit_queued = kernel.sessions.edit_queued().arm(target.id);
    let request = if explicit {
        RequestBody::ResumeSession {
            id: target.id,
            scope: fleet_protocol::request::StopScope::Session,
        }
    } else {
        RequestBody::ResumeInterrupted {
            sessions: vec![target.id],
            all: false,
            continue_turns: false,
            cause: Some(InterruptionCause::UsageLimit),
        }
    };
    let resuming = {
        let kernel = Arc::clone(&kernel);
        tokio::spawn(async move { kernel.handle(&ctx, request).await })
    };
    tokio::time::timeout(Duration::from_secs(5), edit_queued)
        .await
        .expect("resume edit should wait in the actor queue")
        .unwrap();

    kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    release_idle.send(()).unwrap();
    let result = resuming.await.unwrap();
    assert!(
        kernel
            .sessions
            .get(target.id)
            .await
            .unwrap()
            .interrupted
            .is_some(),
        "the narrowed caller must not clear the usage stop"
    );
    assert_eq!(
        kernel.scheduled.get(retry.id).await.unwrap().state,
        fleet_core::scheduled::ScheduledState::Pending
    );
    if explicit {
        assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
    } else {
        let ResponseBody::InterruptedOutcome(outcome) = result.unwrap() else {
            panic!("expected an interrupted outcome");
        };
        assert_eq!(outcome.resumed, Vec::new());
        assert_eq!(outcome.failed.len(), 1);
        assert_eq!(outcome.failed[0].session, target.id);
    }
    kernel.shutdown().await;
}

#[derive(Default)]
struct QueuedResume(tokio::sync::Notify);

impl AdmissionWatch for QueuedResume {
    fn queued(&self, _ticket: u64) {
        self.0.notify_one();
    }

    fn admitted(&self) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_restart_resume_refuses_a_caller_narrowed_while_waiting_for_admission() {
    Box::pin(queued_resume_refuses_narrowed_caller(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_resume_refuses_a_caller_narrowed_while_waiting_for_admission() {
    Box::pin(queued_resume_refuses_narrowed_caller(true)).await;
}

async fn queued_resume_refuses_narrowed_caller(explicit: bool) {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let opens = Arc::new(AtomicUsize::new(0));
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        DaemonConfig {
            limits: Limits {
                max_live_sessions: 1,
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(ObservedDriver {
            opens: Arc::clone(&opens),
            resume_delay: Duration::ZERO,
            resume_entered: None,
            resume_release: None,
            resume_handle: None,
        })),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let target = seeded(&kernel, cwd.path(), None).await;
    set_permission_mode(&kernel, target.id, PermissionMode::Ask).await;
    let expected_state = if explicit {
        kernel.sessions.stop(target.id).await.unwrap();
        SessionState::Stopped
    } else {
        kernel.sessions.park(target.id).await.unwrap();
        SessionState::Parked
    };
    let stop = write_crash_interruption(&kernel, target.id, Timestamp::now()).await;

    let owner = create(
        &kernel,
        cwd.path(),
        Some("fake:chunks=100,interval_ms=1000"),
    )
    .await;
    set_permission_mode(&kernel, owner.id, PermissionMode::Ask).await;
    let mut sub = subscribe(&kernel);
    let turn = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            owner.id,
            TurnInput::text("hold admission"),
        )
        .await
        .unwrap();
    event(&mut sub, |body| {
        matches!(body, EventBody::Session { event, .. } if event.session == owner.id && matches!(event.kind, EventKind::TurnStarted { turn: started, .. } if started == turn))
    })
    .await;

    let pid = std::process::id();
    let identity = ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("test process start time"),
    };
    let _binding = kernel.deps.credentials.bind_process(
        pid,
        identity.start_time,
        owner.id,
        PermissionMode::Ask,
    );
    let queued = Arc::new(QueuedResume::default());
    let mut ctx = ask_caller(owner.id, identity);
    ctx.queue = Some(AdmissionQueue(queued.clone()));
    let resuming = {
        let kernel = Arc::clone(&kernel);
        tokio::spawn(async move {
            kernel
                .handle(&ctx, restart_request(target.id, explicit))
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), queued.0.notified())
        .await
        .expect("restart row should queue for admission");
    kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    kernel.sessions.stop(owner.id).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), resuming)
        .await
        .expect("resume should settle after admission")
        .unwrap();
    assert_eq!(
        opens.load(Ordering::SeqCst),
        2,
        "the target must not reopen"
    );
    let reason = if explicit {
        let error = result.expect_err("the narrowed caller must be refused");
        assert_eq!(error.code, ErrorCode::Unauthorized);
        error.message
    } else {
        let ResponseBody::InterruptedOutcome(outcome) = result.unwrap() else {
            panic!("expected an interrupted outcome");
        };
        assert_eq!(outcome.resumed, Vec::new());
        assert_eq!(outcome.failed.len(), 1);
        assert_eq!(outcome.failed[0].session, target.id);
        outcome.failed[0].reason.clone()
    };
    assert!(reason.contains("caller floor plan"));
    let row = kernel.sessions.get(target.id).await.unwrap();
    assert_eq!(row.state, expected_state);
    let mut kept = row.interrupted.unwrap();
    assert_eq!(kept.resume_error.take(), Some(reason));
    assert_eq!(*kept, stop);
    kernel.shutdown().await;
}

fn restart_request(id: SessionId, explicit: bool) -> RequestBody {
    if explicit {
        RequestBody::ResumeSession {
            id,
            scope: StopScope::Session,
        }
    } else {
        RequestBody::ResumeInterrupted {
            sessions: vec![id],
            all: false,
            continue_turns: false,
            cause: Some(InterruptionCause::Crash),
        }
    }
}

fn count_opens(opens: &Arc<AtomicUsize>) -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(ObservedDriver {
        opens: Arc::clone(opens),
        resume_delay: Duration::ZERO,
        resume_entered: None,
        resume_release: None,
        resume_handle: None,
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_tree_resume_refuses_a_caller_narrowed_before_reopening_a_descendant() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let opens = Arc::new(AtomicUsize::new(0));
    let kernel = open(home.path(), count_opens(&opens)).await;
    let root = create(&kernel, cwd.path(), None).await;
    let child = kernel
        .sessions
        .create_child(&RequestCtx::internal(), root.id, request(cwd.path(), None))
        .await
        .unwrap();
    for id in [root.id, child.id] {
        set_permission_mode(&kernel, id, PermissionMode::Ask).await;
    }
    kernel.sessions.stop(child.id).await.unwrap();
    let before = kernel.sessions.get(child.id).await.unwrap();
    let opens_before = opens.load(Ordering::SeqCst);
    let broker_before = kernel.broker.notice_generation();
    let identity = test_process_identity();
    let _binding = kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        root.id,
        PermissionMode::Ask,
    );
    let ctx = ask_caller(root.id, identity);
    let (prepared, release) = kernel.sessions.reopen_prepared_pause().arm(child.id);
    let resuming = {
        let kernel = Arc::clone(&kernel);
        tokio::spawn(async move {
            kernel
                .handle(
                    &ctx,
                    RequestBody::ResumeSession {
                        id: root.id,
                        scope: StopScope::Tree,
                    },
                )
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), prepared)
        .await
        .expect("stopped descendant should wait at the end of row preparation")
        .unwrap();
    kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    release.send(()).unwrap();
    let ResponseBody::Resumed(outcome) = resuming.await.unwrap().unwrap() else {
        panic!("expected a tree resume outcome");
    };
    assert_eq!(
        kernel.sessions.get(child.id).await.unwrap(),
        before,
        "the narrowed caller must not reopen the descendant row"
    );
    assert_eq!(opens.load(Ordering::SeqCst), opens_before);
    assert_eq!(kernel.broker.notice_generation(), broker_before);
    assert_eq!(outcome.resumed, Vec::new());
    assert_eq!(outcome.refused.len(), 1);
    assert_eq!(outcome.refused[0].session, child.id);
    assert!(outcome.refused[0].reason.contains("caller floor plan"));
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_restart_resume_refuses_a_caller_narrowed_during_preparation() {
    bulk_restart_resume_refuses_a_narrowed_caller(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_restart_resume_refuses_a_caller_narrowed_after_driver_open() {
    bulk_restart_resume_refuses_a_narrowed_caller(true).await;
}

async fn bulk_restart_resume_refuses_a_narrowed_caller(after_open: bool) {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::new(ResumeHandle::new());
    let drivers = DriverRegistry::new().with(Arc::new(ObservedDriver {
        opens: Arc::clone(&opens),
        resume_delay: Duration::ZERO,
        resume_entered: None,
        resume_release: None,
        resume_handle: Some(Arc::clone(&observed)),
    }));
    let kernel = open(home.path(), drivers).await;
    let target = seeded(&kernel, cwd.path(), None).await;
    set_permission_mode(&kernel, target.id, PermissionMode::Ask).await;
    kernel.sessions.stop(target.id).await.unwrap();
    let stop = write_crash_interruption(&kernel, target.id, Timestamp::now()).await;
    let owner = create(&kernel, cwd.path(), None).await;
    set_permission_mode(&kernel, owner.id, PermissionMode::Ask).await;
    let identity = test_process_identity();
    let _binding = kernel.deps.credentials.bind_process(
        identity.pid,
        identity.start_time,
        owner.id,
        PermissionMode::Ask,
    );
    let ctx = ask_caller(owner.id, identity);
    let opens_before = opens.load(Ordering::SeqCst);
    let broker_before = kernel.broker.notice_generation();
    let gate = if after_open {
        kernel.sessions.reopen_opened_pause()
    } else {
        kernel.sessions.reopen_prepared_pause()
    };
    let (paused, release) = gate.arm(target.id);
    let resuming = {
        let kernel = Arc::clone(&kernel);
        tokio::spawn(async move { kernel.handle(&ctx, restart_request(target.id, false)).await })
    };
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .expect("startup should pause before the broker announcement")
        .unwrap();
    assert_eq!(
        kernel.sessions.get(target.id).await.unwrap().state,
        SessionState::Starting
    );
    assert_eq!(observed.get().is_some(), after_open);
    assert_eq!(kernel.broker.notice_generation(), broker_before);
    kernel
        .deps
        .credentials
        .lower_floor(identity, PermissionMode::Plan);
    release.send(()).unwrap();
    let ResponseBody::InterruptedOutcome(outcome) = resuming.await.unwrap().unwrap() else {
        panic!("expected an interrupted outcome");
    };
    assert_eq!(
        kernel.broker.notice_generation(),
        broker_before,
        "authority refusal must not announce a reopen to the broker"
    );
    assert_eq!(
        opens.load(Ordering::SeqCst),
        opens_before + usize::from(after_open)
    );
    if after_open {
        let handle = observed.get().expect("the driver returned an open harness");
        let close = tokio::time::timeout(
            Duration::from_secs(5),
            handle.close(fleet_harness::CloseMode::Park),
        )
        .await
        .unwrap();
        assert!(
            matches!(close, Err(fleet_harness::HarnessError::Closed)),
            "the refused harness should already be closed: {close:?}"
        );
    }
    assert_eq!(outcome.resumed, Vec::new());
    let [failure] = outcome.failed.as_slice() else {
        panic!("expected one refused reopen: {outcome:?}");
    };
    assert_eq!(failure.session, target.id);
    assert!(failure.reason.contains("caller floor plan"));
    let row = kernel.sessions.get(target.id).await.unwrap();
    assert_eq!(row.state, SessionState::Stopped);
    let mut kept = row.interrupted.unwrap();
    assert_eq!(kept.resume_error.take(), Some(failure.reason.clone()));
    assert_eq!(*kept, stop);
    kernel.shutdown().await;
}

fn test_process_identity() -> ProcessIdentity {
    let pid = std::process::id();
    ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("test process start time"),
    }
}

#[tokio::test]
async fn explicit_resume_accepts_a_concurrent_dismiss_after_reopen() {
    interruption_changed_after_reopen(true, false).await;
}

#[tokio::test]
async fn bulk_resume_accepts_a_concurrent_dismiss_after_reopen() {
    interruption_changed_after_reopen(false, false).await;
}

#[tokio::test]
async fn resumes_refuse_to_clear_a_newer_interruption_after_reopen() {
    interruption_changed_after_reopen(true, true).await;
    interruption_changed_after_reopen(false, true).await;
}

async fn interruption_changed_after_reopen(explicit: bool, replace: bool) {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let target = seeded(&kernel, cwd.path(), None).await;
    kernel.sessions.stop(target.id).await.unwrap();
    let stop = write_crash_interruption(&kernel, target.id, Timestamp::now()).await;
    let (clear, release) = kernel.sessions.interruption_clear_pause().arm(target.id);
    let resuming = {
        let kernel = Arc::clone(&kernel);
        tokio::spawn(async move {
            kernel
                .handle(
                    &RequestCtx::internal(),
                    restart_request(target.id, explicit),
                )
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), clear)
        .await
        .expect("the resumed session should wait before clearing")
        .unwrap();
    assert!(kernel.sessions.is_live(target.id));
    let newer = if replace {
        kernel.sessions.stop(target.id).await.unwrap();
        Some(write_crash_interruption(&kernel, target.id, Timestamp(stop.at.0 + 1)).await)
    } else {
        let dismissed = kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::DismissInterrupted {
                    sessions: vec![target.id],
                    all: false,
                    cause: None,
                },
            )
            .await
            .unwrap();
        assert!(
            matches!(dismissed, ResponseBody::InterruptedOutcome(outcome) if outcome.dismissed == [target.id])
        );
        None
    };
    release.send(()).unwrap();
    let result = resuming.await.unwrap();
    assert_eq!(
        kernel
            .sessions
            .get(target.id)
            .await
            .unwrap()
            .interrupted
            .as_deref(),
        newer.as_ref()
    );
    if explicit && replace {
        assert_eq!(result.unwrap_err().code, ErrorCode::Conflict);
    } else if explicit {
        let ResponseBody::Resumed(outcome) =
            result.expect("a successful reopen must not fail because its stop was already cleared")
        else {
            panic!("expected a resume outcome");
        };
        assert_eq!(outcome.resumed, [target.id]);
        assert!(outcome.session.interrupted.is_none());
    } else {
        let ResponseBody::InterruptedOutcome(outcome) = result.unwrap() else {
            panic!("expected an interrupted outcome");
        };
        if replace {
            assert_eq!(outcome.resumed, Vec::new());
            assert_eq!(outcome.failed.len(), 1);
            assert_eq!(outcome.failed[0].session, target.id);
            assert!(outcome.failed[0].reason.contains("interruption changed"));
        } else {
            assert_eq!(
                outcome.resumed,
                [target.id],
                "a successful reopen must not fail because its stop was already cleared: {:?}",
                outcome.failed
            );
            assert_eq!(outcome.failed, Vec::new());
        }
    }
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_startup_continues_mid_turn_once_with_system_provenance_and_idle_without_turn() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let idle = seeded(&kernel, cwd.path(), None).await;
    let busy = seeded(&kernel, cwd.path(), Some("fake:chunks=20,interval_ms=30")).await;
    let mut sub = subscribe(&kernel);
    let turn = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), busy.id, TurnInput::text("work"))
        .await
        .unwrap();
    event(&mut sub, |b| matches!(b, EventBody::Session { event, .. } if event.session == busy.id && matches!(event.kind, EventKind::TurnStarted { turn: t, .. } if t == turn))).await;
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    assert!(
        kernel
            .sessions
            .get(busy.id)
            .await
            .unwrap()
            .interrupted
            .as_ref()
            .unwrap()
            .mid_turn
    );
    let mut sub = subscribe(&kernel);
    let server = fleet_daemon::server::Server::bind(
        Arc::clone(&kernel),
        fleet_daemon::server::ServerOptions::default(),
    )
    .await
    .unwrap();
    let stop = server.stop_token();
    let serving = tokio::spawn(server.run());
    event(&mut sub, |b| matches!(b, EventBody::Session { event, .. } if event.session == busy.id && matches!(event.kind, EventKind::TurnStarted { provenance: Provenance::System, .. }))).await;
    // Shutdown during the continuation: its identity must survive another restart.
    stop.cancel();
    serving.await.unwrap().unwrap();
    let record = kernel
        .sessions
        .get(busy.id)
        .await
        .unwrap()
        .interrupted
        .clone()
        .unwrap();
    assert!(record.continued);
    let texts = kernel
        .sessions
        .transcript(busy.id, PageRequest::first(500))
        .await
        .unwrap();
    assert!(
        texts
            .items
            .iter()
            .any(|item| serde_json::to_string(item).unwrap().contains(CONTINUE))
    );
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    let mut sub = subscribe(&kernel);
    kernel.start_restart_recovery();
    event(&mut sub, |b| cleared(b, busy.id)).await;
    assert_eq!(
        kernel.sessions.get(busy.id).await.unwrap().state,
        SessionState::Idle
    );
    let turns = kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::list(conn, busy.id, &fleet_store::Page::default()))
        .await
        .unwrap();
    assert_eq!(turns.rows.len(), 3);
    let turns = kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::list(conn, idle.id, &fleet_store::Page::default()))
        .await
        .unwrap();
    assert_eq!(turns.rows.len(), 1);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_resume_failure_keeps_indexed_record_with_error_and_dismiss_wins() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let row = seeded(&kernel, cwd.path(), None).await;
    let child = kernel
        .sessions
        .create_child(&RequestCtx::internal(), row.id, request(cwd.path(), None))
        .await
        .unwrap();
    let mut sub = subscribe(&kernel);
    let turn = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            child.id,
            TurnInput::text("idle child"),
        )
        .await
        .unwrap();
    event(&mut sub, |body| ended(body, child.id, turn)).await;
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(home.path(), DriverRegistry::new()).await;
    let mut sub = subscribe(&kernel);
    let mut recovery_events = subscribe(&kernel);
    kernel.start_restart_recovery();
    event(&mut sub, |b| matches!(b, EventBody::SessionUpserted(r) if r.id == row.id && r.interrupted.as_ref().is_some_and(|i| i.resume_error.is_some()))).await;
    event(&mut sub, |body| matches!(body, EventBody::SessionUpserted(session) if session.id == child.id && session.interrupted.as_ref().is_some_and(|record| record.resume_error.is_some()))).await;
    for id in [row.id, child.id] {
        event(&mut recovery_events, |body| matches!(body, EventBody::Session { event, .. } if event.session == id && matches!(&event.kind, EventKind::Notice { notice } if notice.code == "restart_resume_failed" && notice.message.contains("no driver is registered")))).await;
        let stored = kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
            .unwrap()
            .unwrap();
        assert!(
            stored
                .interrupted
                .unwrap()
                .resume_error
                .unwrap()
                .contains("no driver is registered")
        );
    }
    assert_eq!(interrupted(&kernel).await.len(), 2);
    kernel
        .sessions
        .dismiss_interrupted(vec![row.id], false)
        .await
        .unwrap();
    assert_eq!(interrupted(&kernel).await.len(), 1);
    kernel
        .sessions
        .dismiss_interrupted(Vec::new(), true)
        .await
        .unwrap();
    assert_eq!(interrupted(&kernel).await, []);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_recovery_records_only_resumable_open_rows() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let mut row = seeded(&kernel, cwd.path(), None).await;
    kernel.sessions.park(row.id).await.unwrap();
    row.state = SessionState::Running {
        turn: TurnId::new(),
    };
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    let row = kernel.sessions.get(row.id).await.unwrap();
    assert_eq!(row.state, SessionState::Parked);
    let record = row.interrupted.unwrap();
    assert_eq!(record.cause, InterruptionCause::Crash);
    assert!(record.mid_turn);
    assert_eq!(record.cancelled_approvals, 0);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_records_exactly_live_rows_including_idle_delegates_and_pending_approvals() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let idle = seeded(&kernel, cwd.path(), None).await;
    let parked = seeded(&kernel, cwd.path(), None).await;
    kernel.sessions.park(parked.id).await.unwrap();
    let stopped = seeded(&kernel, cwd.path(), None).await;
    kernel.sessions.stop(stopped.id).await.unwrap();
    let child = kernel
        .sessions
        .create_child(&RequestCtx::internal(), idle.id, request(cwd.path(), None))
        .await
        .unwrap();
    let mut sub = subscribe(&kernel);
    let turn = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            child.id,
            TurnInput::text("child first"),
        )
        .await
        .unwrap();
    event(&mut sub, |b| ended(b, child.id, turn)).await;
    let approval = create(&kernel, cwd.path(), Some("fake:tools=1,approval=1")).await;
    kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            approval.id,
            TurnInput::text("approval pending"),
        )
        .await
        .unwrap();
    event(&mut sub, |b| matches!(b, EventBody::Session { event, .. } if event.session == approval.id && matches!(event.kind, EventKind::ApprovalRequested { .. }))).await;
    kernel.shutdown().await;
    let rows = interrupted(&kernel).await;
    let mut ids: Vec<_> = rows.iter().map(|r| r.id).collect();
    ids.sort_unstable();
    let mut expected = [idle.id, child.id, approval.id];
    expected.sort_unstable();
    assert_eq!(ids, expected);
    for id in [idle.id, child.id] {
        let row = kernel.sessions.get(id).await.unwrap();
        let record = row.interrupted.unwrap();
        assert_eq!(record.cause, InterruptionCause::Shutdown);
        assert!(!record.mid_turn);
    }
    let row = kernel.sessions.get(approval.id).await.unwrap();
    let record = row.interrupted.unwrap();
    assert!(record.mid_turn);
    assert_eq!(record.cancelled_approvals, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_during_a_continuation_is_not_continued_again_automatically() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open(home.path(), drivers()).await;
    let row = seeded(&kernel, cwd.path(), Some("fake:chunks=200,interval_ms=10")).await;
    let mut sub = subscribe(&kernel);
    let turn = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            row.id,
            TurnInput::text("unfinished work"),
        )
        .await
        .unwrap();
    event(&mut sub, |body| matches!(body, EventBody::Session { event, .. } if event.session == row.id && matches!(event.kind, EventKind::TurnStarted { turn: t, .. } if t == turn))).await;
    kernel.shutdown().await;
    let mut paused = kernel.sessions.get(row.id).await.unwrap();
    paused.harness.agent = Some("fake:chunks=1000,interval_ms=1000".into());
    let path = Paths::new(home.path()).db;
    Store::open(&path, StoreConfig::default())
        .unwrap()
        .write(fleet_store::WriteCmd::UpsertSession(paused))
        .await
        .unwrap();
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    let mut sub = subscribe(&kernel);
    kernel.start_restart_recovery();
    event(&mut sub, |body| matches!(body, EventBody::Session { event, .. } if event.session == row.id && matches!(event.kind, EventKind::TurnStarted { provenance: Provenance::System, .. }))).await;
    // Save the exact durable row and marker at the crash boundary. Stop the
    // throwaway kernel before restoring them so it leaves no actors behind.
    let saved = kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    let marker = kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::restart_turn(conn, row.id))
        .await
        .unwrap()
        .expect("continuation identity is durable");
    assert!(
        matches!(saved.state, SessionState::Running { turn } if turn == marker),
        "{saved:?}"
    );
    let running = kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, row.id, marker))
        .await
        .unwrap()
        .unwrap();
    kernel.shutdown().await;
    Store::open(path, StoreConfig::default())
        .unwrap()
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::UpsertSession(saved),
            fleet_store::WriteCmd::UpsertTurn(running),
            fleet_store::WriteCmd::SetRestartTurn {
                session: row.id,
                turn: Some(marker),
            },
        ]))
        .await
        .unwrap();
    drop(kernel);
    let kernel = open(home.path(), drivers()).await;
    let recovered = kernel.sessions.get(row.id).await.unwrap();
    let record = recovered.interrupted.as_ref().unwrap();
    assert_eq!(record.cause, InterruptionCause::Crash);
    assert!(record.continued);
    assert!(record.mid_turn);
    assert_eq!(
        kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::restart_turn(conn, row.id))
            .await
            .unwrap(),
        None
    );
    let mut sub = subscribe(&kernel);
    kernel.start_restart_recovery();
    event(&mut sub, |body| cleared(body, row.id)).await;
    let turns = kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::list(conn, row.id, &fleet_store::Page::default()))
        .await
        .unwrap();
    assert_eq!(turns.rows.len(), 3);
    kernel.shutdown().await;
}
