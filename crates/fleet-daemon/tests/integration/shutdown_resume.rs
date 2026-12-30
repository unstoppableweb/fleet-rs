//! Graceful shutdown must not end resumable work, and a session that was
//! stopped anyway can be reopened (`resume_session`).
//!
//! Driven through `Kernel::open` with the fake harness (which reports
//! `parkable() == false` while a turn runs or an approval is pending, like the
//! real adapters) and a small probe harness that records what the daemon asked
//! of it.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::event::{Decision, EventKind, Provenance, TurnInput, TurnOutcome};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
};
use fleet_core::{Capabilities, RequestId, SessionId, Timestamp, TurnId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessEvent, HarnessSession, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, StopScope};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
/// A turn that runs for ~4 s unless interrupted.
const LONG_TURN: &str = "fake:chunks=8,interval_ms=500";

mod codex_archive;

// ---- rig -------------------------------------------------------------------

fn limits() -> Limits {
    Limits {
        idle_park_after: Duration::from_hours(1),
        ..Limits::default()
    }
}

async fn open_kernel(home: &Path, drivers: DriverRegistry) -> Arc<Kernel> {
    let config = DaemonConfig {
        limits: limits().into(),
        ..DaemonConfig::default()
    };
    fleet_daemon::test_support::open(Paths::new(home), config, drivers, Supervisor::new())
        .await
        .expect("kernel opens")
}

fn fake_drivers() -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(FakeDriver::default()))
}

struct Rig {
    kernel: Arc<Kernel>,
    home: TempDir,
    cwd: TempDir,
}

impl Rig {
    async fn new(drivers: DriverRegistry) -> Self {
        let home = TempDir::new().unwrap();
        let cwd = TempDir::new().unwrap();
        let kernel = open_kernel(home.path(), drivers).await;
        Self { kernel, home, cwd }
    }

    /// Shuts the daemon down and starts another one on the same data root.
    async fn restart(&mut self, drivers: DriverRegistry) {
        self.kernel.shutdown().await;
        let home = self.home.path().to_owned();
        self.kernel = open_kernel(&home, drivers).await;
    }

    async fn create(&self, agent: Option<&str>) -> Session {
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
                        agent: agent.map(Into::into),
                    },
                    worktree: None,
                    cwd: Some(self.cwd.path().to_owned()),
                    model: None,
                    reasoning_effort: None,
                    permission_mode: None,
                    endpoint: None,
                    title: None,
                    no_endpoint: false,
                    plugins: None,
                    disabled_skills: Vec::new(),
                    initial_prompt: None,
                },
            )
            .await
            .expect("create")
    }

    async fn send(&self, id: SessionId, text: &str) -> TurnId {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await
            .expect("send")
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.expect("get").state
    }

    async fn resume(
        &self,
        id: SessionId,
        scope: StopScope,
    ) -> Result<fleet_protocol::response::ResumeOutcome, fleet_daemon::error::ServiceError> {
        self.kernel
            .sessions
            .resume(&RequestCtx::internal(), id, scope)
            .await
    }

    /// The text of every user message in the transcript, in order.
    async fn user_texts(&self, id: SessionId) -> Vec<String> {
        let page = self
            .kernel
            .sessions
            .transcript(
                id,
                fleet_protocol::page::PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("transcript");
        page.items
            .into_iter()
            .filter_map(|item| match item.body {
                fleet_core::event::ItemBody::Message {
                    role: fleet_core::event::Role::User,
                    content,
                } => Some(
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

    async fn wait_state(&self, id: SessionId, what: &str, pred: impl Fn(&SessionState) -> bool) {
        let start = Instant::now();
        loop {
            let state = self.state(id).await;
            if pred(&state) {
                return;
            }
            assert!(
                start.elapsed() < WAIT,
                "timed out waiting for {what}; state {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// A session that finished one turn and is idle.
    async fn idle_session(&self, agent: Option<&str>) -> Session {
        let session = self.create(agent).await;
        let turn = self.send(session.id, "hello").await;
        self.wait_turn_ended(session.id, turn).await;
        session
    }

    async fn wait_turn_ended(&self, id: SessionId, turn: TurnId) {
        let start = Instant::now();
        loop {
            let completed = self
                .kernel
                .deps
                .store
                .read(move |conn| fleet_store::turns::get(conn, id, turn))
                .await
                .unwrap()
                .is_some_and(|record| {
                    record.ended_at.is_some() && record.outcome == Some(TurnOutcome::Completed)
                });
            let ended = completed && self.state(id).await == SessionState::Idle;
            if ended {
                return;
            }
            assert!(start.elapsed() < WAIT, "timed out waiting for the turn");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    async fn last_outcome(&self, id: SessionId) -> Option<TurnOutcome> {
        self.kernel
            .deps
            .store
            .read(move |conn| {
                let page = fleet_store::turns::list(conn, id, &fleet_store::Page::default())?;
                Ok(page.rows.into_iter().last().and_then(|t| t.outcome))
            })
            .await
            .unwrap()
    }
}

/// What the sessions published on the bus, as `(session, label)` up to the
/// moment nothing more arrives. Drain once, then pick sessions with
/// [`labels_of`].
async fn drain_labels(sub: &mut Subscription) -> Vec<(SessionId, String)> {
    let mut out = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_millis(300), sub.next()).await
    {
        let Delivery::Event(event) = delivery else {
            continue;
        };
        let EventBody::Session { event, .. } = &*event.body else {
            continue;
        };
        let label = match &event.kind {
            EventKind::State { state } => format!("state:{}", state_name(state)),
            EventKind::TurnEnded { outcome, .. } => match outcome {
                TurnOutcome::Interrupted => "turn_ended:interrupted".to_owned(),
                TurnOutcome::Completed => "turn_ended:completed".to_owned(),
                other => format!("turn_ended:{other:?}"),
            },
            EventKind::ApprovalResolved { decision, .. } => match decision {
                Decision::Cancelled => "approval:cancelled".to_owned(),
                other => format!("approval:{other:?}"),
            },
            EventKind::Notice { notice } => format!("notice:{}", notice.code),
            _ => continue,
        };
        out.push((event.session, label));
    }
    out
}

fn labels_of(all: &[(SessionId, String)], session: SessionId) -> Vec<String> {
    all.iter()
        .filter(|(s, _)| *s == session)
        .map(|(_, l)| l.clone())
        .collect()
}

fn state_name(state: &SessionState) -> &'static str {
    match state {
        SessionState::Starting => "starting",
        SessionState::Idle => "idle",
        SessionState::Running { .. } => "running",
        SessionState::AwaitingApproval { .. } => "awaiting_approval",
        SessionState::Parked => "parked",
        SessionState::Stopped => "stopped",
        SessionState::Failed { .. } => "failed",
    }
}

fn position(labels: &[String], label: &str) -> usize {
    labels
        .iter()
        .position(|l| l == label)
        .unwrap_or_else(|| panic!("`{label}` not in {labels:?}"))
}

// ---- a harness that does what the test says -----------------------------------

/// Keeps every session's sink and records what the daemon asked: the native
/// id each `open` was told to resume, and the interrupts it was sent. It never
/// ends a turn on its own (not even after an interrupt), like a wedged agent.
#[derive(Debug, Clone, Copy)]
enum ApprovalEnd {
    Resolve,
    ResolveTwice,
    TurnEnd,
    Exit,
}

#[derive(Debug, Default)]
struct Probe {
    sinks: std::sync::Mutex<HashMap<SessionId, EventSink>>,
    resumes: std::sync::Mutex<Vec<Option<String>>>,
    interrupts: std::sync::atomic::AtomicU64,
    start_during_close: std::sync::atomic::AtomicBool,
    started_turns: std::sync::Mutex<Vec<TurnId>>,
    approval_during_close: std::sync::Mutex<Option<ApprovalEnd>>,
}

struct ProbeDriver {
    probe: Arc<Probe>,
}

fn probe_drivers(probe: &Arc<Probe>) -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(ProbeDriver {
        probe: Arc::clone(probe),
    }))
}

#[async_trait]
impl HarnessDriver for ProbeDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, _agent: Option<&str>) -> Capabilities {
        Capabilities {
            resume: true,
            interrupt: true,
            ..Capabilities::default()
        }
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.probe.sinks.lock().unwrap().insert(spec.session, sink);
        self.probe
            .resumes
            .lock()
            .unwrap()
            .push(spec.resume.as_ref().and_then(|r| r.id.clone()));
        let native = spec.resume.unwrap_or_else(|| NativeRef {
            id: Some(format!("probe-{}", spec.session)),
            extra: serde_json::Value::Null,
        });
        Ok(Arc::new(ProbeSession {
            probe: Arc::clone(&self.probe),
            session: spec.session,
            native,
        }))
    }
}

#[derive(Debug)]
struct ProbeSession {
    probe: Arc<Probe>,
    session: SessionId,
    native: NativeRef,
}

#[async_trait]
impl HarnessSession for ProbeSession {
    fn native_ref(&self) -> NativeRef {
        self.native.clone()
    }

    fn parkable(&self) -> bool {
        false
    }

    async fn start_turn(&self, turn: TurnId, _input: TurnInput) -> Result<(), HarnessError> {
        self.probe.started_turns.lock().unwrap().push(turn);
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.probe
            .interrupts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    async fn respond(&self, _request: RequestId, _decision: Decision) -> Result<(), HarnessError> {
        Ok(())
    }

    async fn close(&self, _mode: CloseMode) -> Result<NativeRef, HarnessError> {
        let sink = self.probe.sinks.lock().unwrap().get(&self.session).cloned();
        if let Some(sink) = sink {
            if self
                .probe
                .start_during_close
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                let previous = self.probe.started_turns.lock().unwrap().last().copied();
                if let Some(turn) = previous {
                    sink.emit(EventKind::TurnEnded {
                        turn,
                        outcome: TurnOutcome::Completed,
                        usage: None,
                    })
                    .await
                    .unwrap();
                }
                let turn = TurnId::new();
                sink.emit(EventKind::TurnStarted {
                    turn,
                    provenance: Provenance::System,
                })
                .await
                .unwrap();
                let end = *self.probe.approval_during_close.lock().unwrap();
                if let Some(end) = end {
                    let count = if matches!(end, ApprovalEnd::ResolveTwice) {
                        2
                    } else {
                        1
                    };
                    for _ in 0..count {
                        let request = RequestId::new();
                        sink.emit(EventKind::ApprovalRequested {
                            request: fleet_core::event::ApprovalRequest {
                                id: request,
                                turn,
                                item: None,
                                // No plan item exists, so this proposal cannot
                                // survive the close as a remembered plan.
                                subject: fleet_core::event::ApprovalSubject::Plan {
                                    plan: "# Test plan".into(),
                                },
                                options: Vec::new(),
                            },
                        })
                        .await
                        .unwrap();
                        match end {
                            ApprovalEnd::Resolve | ApprovalEnd::ResolveTwice => sink
                                .emit(EventKind::ApprovalResolved {
                                    request,
                                    decision: Decision::Cancelled,
                                })
                                .await
                                .unwrap(),
                            ApprovalEnd::TurnEnd => sink
                                .emit(EventKind::TurnEnded {
                                    turn,
                                    outcome: TurnOutcome::Interrupted,
                                    usage: None,
                                })
                                .await
                                .unwrap(),
                            ApprovalEnd::Exit => {}
                        }
                    }
                }
            }
            let _ = sink.send(HarnessEvent::Exited { error: None }).await;
        }
        Ok(self.native.clone())
    }
}

impl Rig {
    /// Starts a turn on a probe session and makes the harness announce it.
    async fn probe_turn(&self, probe: &Probe, id: SessionId) -> TurnId {
        let turn = self.send(id, "go").await;
        let sink = probe.sinks.lock().unwrap().get(&id).cloned().unwrap();
        sink.emit(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
        self.wait_state(id, "running", |s| matches!(s, SessionState::Running { .. }))
            .await;
        turn
    }
}

// ---- shutdown --------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_parks_an_idle_session() {
    let rig = Rig::new(fake_drivers()).await;
    let session = rig.idle_session(None).await;

    rig.kernel.shutdown().await;

    assert_eq!(rig.state(session.id).await, SessionState::Parked);
    assert_eq!(rig.kernel.sessions.counters().live, 0);
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert!(row.native.id.is_some(), "the native id is kept");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_interrupts_a_running_turn_says_so_and_parks() {
    let rig = Rig::new(fake_drivers()).await;
    let session = rig.create(Some(LONG_TURN)).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, "think hard").await;
    rig.wait_state(session.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;

    let started = Instant::now();
    rig.kernel.shutdown().await;
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the interrupt ends the turn at once; shutdown took {:?}",
        started.elapsed()
    );

    assert_eq!(rig.state(session.id).await, SessionState::Parked);
    assert_eq!(
        rig.last_outcome(session.id).await,
        Some(TurnOutcome::Interrupted)
    );
    let labels = labels_of(&drain_labels(&mut sub).await, session.id);
    let notice = position(&labels, "notice:daemon_restarted");
    let ended = position(&labels, "turn_ended:interrupted");
    let parked = position(&labels, "state:parked");
    assert!(
        notice < ended && ended < parked,
        "the notice comes first, then the turn ends, then the session parks: {labels:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cancels_a_pending_approval_and_parks() {
    let rig = Rig::new(fake_drivers()).await;
    let session = rig.create(Some("fake:tools=1,approval=1,chunks=1")).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, "run something").await;
    rig.wait_state(session.id, "awaiting approval", |s| {
        matches!(s, SessionState::AwaitingApproval { .. })
    })
    .await;

    rig.kernel.shutdown().await;

    assert_eq!(rig.state(session.id).await, SessionState::Parked);
    assert_eq!(
        rig.last_outcome(session.id).await,
        Some(TurnOutcome::Interrupted)
    );
    let labels = labels_of(&drain_labels(&mut sub).await, session.id);
    position(&labels, "approval:cancelled");
    position(&labels, "notice:daemon_restarted");
    position(&labels, "state:parked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_stops_only_sessions_that_cannot_resume_and_says_why() {
    let rig = Rig::new(fake_drivers()).await;
    let idle = rig.idle_session(Some("fake:resume=0")).await;
    let busy = rig
        .create(Some("fake:resume=0,chunks=8,interval_ms=500"))
        .await;
    let resumable = rig.idle_session(None).await;
    rig.send(busy.id, "work").await;
    rig.wait_state(busy.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;
    let mut sub = rig.subscribe();

    rig.kernel.shutdown().await;

    assert_eq!(rig.state(idle.id).await, SessionState::Stopped);
    assert_eq!(rig.state(busy.id).await, SessionState::Stopped);
    assert_eq!(rig.state(resumable.id).await, SessionState::Parked);
    let all = drain_labels(&mut sub).await;
    for id in [idle.id, busy.id] {
        let labels = labels_of(&all, id);
        position(&labels, "notice:stopped_at_shutdown");
        position(&labels, "state:stopped");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wedged_agent_is_parked_after_the_interrupt_grace() {
    let probe = Arc::new(Probe::default());
    let rig = Rig::new(probe_drivers(&probe)).await;
    let session = rig.create(None).await;
    rig.probe_turn(&probe, session.id).await;

    let started = Instant::now();
    rig.kernel.shutdown().await;
    let took = started.elapsed();

    assert!(
        probe.interrupts.load(std::sync::atomic::Ordering::Relaxed) >= 1,
        "the turn was interrupted first"
    );
    assert!(
        took >= Duration::from_secs(2) && took < Duration::from_secs(12),
        "the grace is bounded; shutdown took {took:?}"
    );
    assert_eq!(rig.state(session.id).await, SessionState::Parked);
    assert_eq!(
        rig.last_outcome(session.id).await,
        Some(TurnOutcome::Interrupted),
        "the harness never ended the turn, so the daemon recorded it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_after_a_restart_resumes_the_native_conversation() {
    let probe = Arc::new(Probe::default());
    let mut rig = Rig::new(probe_drivers(&probe)).await;
    let session = rig.create(None).await;
    rig.probe_turn(&probe, session.id).await;
    let native = format!("probe-{}", session.id);

    // The daemon goes down mid-turn and comes back.
    let next = Arc::new(Probe::default());
    rig.restart(probe_drivers(&next)).await;
    assert_eq!(rig.state(session.id).await, SessionState::Parked);

    rig.send(session.id, "carry on").await;
    assert_eq!(
        *next.resumes.lock().unwrap(),
        [Some(native)],
        "the new harness was asked to resume the conversation, not start one"
    );
    rig.wait_state(session.id, "running again", |s| {
        matches!(s, SessionState::Running { .. } | SessionState::Idle)
    })
    .await;
}

// ---- resume_session --------------------------------------------------------------

/// Writes sessions straight into the store of a data root no daemon holds, as
/// an older build left them.
async fn seed(home: &Path, rows: &[Session]) {
    std::fs::create_dir_all(home).unwrap();
    let store =
        fleet_store::Store::open(Paths::new(home).db, fleet_store::StoreConfig::default()).unwrap();
    for row in rows {
        store
            .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
            .await
            .unwrap();
        // It had a conversation.
        store
            .write(fleet_store::WriteCmd::UpsertTurn(fleet_store::TurnRecord {
                native_end: None,
                token_usage: None,
                session: row.id,
                turn: TurnId::new(),
                started_at: Timestamp::now(),
                ended_at: Some(Timestamp::now()),
                outcome: Some(TurnOutcome::Completed),
            }))
            .await
            .unwrap();
    }
    store.close().await.unwrap();
}

/// A row as the owner's older build left it: stopped, native id intact, no
/// reason of any kind recorded.
fn legacy(
    cwd: &Path,
    parent: Option<&Session>,
    native: Option<&str>,
    agent: Option<&str>,
    state: SessionState,
) -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        speed: fleet_core::SessionSpeed::Normal,
        id,
        parent: parent.map(|p| p.id),
        root: parent.map_or(id, |p| p.root),
        depth: parent.map_or(0, |p| p.depth + 1),
        project_id: None,
        worktree_id: None,
        cwd: cwd.to_owned(),
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: agent.map(Into::into),
        },
        model: None,
        reasoning_effort: None,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "legacy".into(),
        state,
        native: NativeRef {
            id: native.map(str::to_owned),
            extra: serde_json::Value::Null,
        },
        created_at: Timestamp::now(),
        last_active_at: Timestamp::now(),
        tab_order: 0,
        background: Vec::new(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_brings_a_session_the_user_stopped_back_idle() {
    let rig = Rig::new(fake_drivers()).await;
    let session = rig.idle_session(None).await;
    rig.kernel.sessions.stop(session.id).await.unwrap();
    assert_eq!(rig.state(session.id).await, SessionState::Stopped);

    let mut sub = rig.subscribe();
    let outcome = rig.resume(session.id, StopScope::Session).await.unwrap();
    assert_eq!(outcome.resumed, [session.id]);
    assert_eq!(outcome.refused, Vec::new());
    // The harness is open on the native conversation and nothing was sent.
    assert_eq!(outcome.session.state, SessionState::Idle);
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
    assert_eq!(rig.kernel.sessions.stats().resumes, 1);
    let labels = labels_of(&drain_labels(&mut sub).await, session.id);
    assert!(
        position(&labels, "state:starting") < position(&labels, "state:idle"),
        "{labels:?}"
    );
    assert!(
        !labels.iter().any(|l| l.starts_with("turn_started")),
        "resuming starts no turn: {labels:?}"
    );

    // The next message goes straight to the open session: no second resume.
    let turn = rig.send(session.id, "welcome back").await;
    rig.wait_turn_ended(session.id, turn).await;
    assert_eq!(rig.kernel.sessions.stats().resumes, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_to_a_stopped_session_that_can_resume_resumes_it_and_runs_as_the_turn() {
    let probe = Arc::new(Probe::default());
    let rig = Rig::new(probe_drivers(&probe)).await;
    let session = rig.create(None).await;
    rig.probe_turn(&probe, session.id).await;
    let native = format!("probe-{}", session.id);
    rig.kernel.sessions.stop(session.id).await.unwrap();
    assert_eq!(rig.state(session.id).await, SessionState::Stopped);

    // No resume_session first: the message does it.
    rig.send(session.id, "carry on").await;
    assert_eq!(
        probe.resumes.lock().unwrap().last(),
        Some(&Some(native)),
        "the conversation was resumed, not started anew"
    );
    rig.wait_state(session.id, "the turn started", |s| {
        matches!(s, SessionState::Running { .. } | SessionState::Idle)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_to_a_stopped_session_that_cannot_resume_is_refused_with_the_reason() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let no_native = legacy(cwd.path(), None, None, None, SessionState::Stopped);
    let no_resume = legacy(
        cwd.path(),
        None,
        Some("n"),
        Some("fake:resume=0"),
        SessionState::Stopped,
    );
    seed(home.path(), &[no_native.clone(), no_resume.clone()]).await;
    let kernel = open_kernel(home.path(), fake_drivers()).await;
    let send = |id| {
        let kernel = Arc::clone(&kernel);
        async move {
            kernel
                .sessions
                .send_turn(&RequestCtx::internal(), id, TurnInput::text("hi"))
                .await
        }
    };

    let err = send(no_native.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported);
    assert!(
        err.message.contains("no native conversation id"),
        "{}",
        err.message
    );
    let err = send(no_resume.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported);
    assert!(
        err.message.contains("cannot resume a conversation"),
        "{}",
        err.message
    );
    // Refusing changed nothing.
    for id in [no_native.id, no_resume.id] {
        assert_eq!(
            kernel.sessions.get(id).await.unwrap().state,
            SessionState::Stopped
        );
    }
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_person_wakes_a_stopped_session() {
    let rig = Rig::new(fake_drivers()).await;
    let session = rig.idle_session(None).await;
    rig.kernel.sessions.stop(session.id).await.unwrap();
    let from = SessionId::new();
    for provenance in [
        Provenance::Agent { from },
        Provenance::DelegateNotice { child: from },
    ] {
        let err = rig
            .kernel
            .sessions
            .send_turn_as(
                &RequestCtx::internal(),
                session.id,
                TurnInput::text("x"),
                provenance,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict);
        assert!(err.message.contains("stopped"), "{}", err.message);
    }
    assert_eq!(rig.state(session.id).await, SessionState::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_to_a_running_session_is_refused_not_queued_and_the_turn_is_untouched() {
    let rig = Rig::new(fake_drivers()).await;
    let session = rig.create(Some(LONG_TURN)).await;
    let turn = rig.send(session.id, "first").await;
    rig.wait_state(session.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;

    let err = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("second"),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(
        err.message.contains("already running") && err.message.contains("interrupt"),
        "the refusal says what to do instead: {}",
        err.message
    );

    // The running turn finishes as if nothing happened, and the refused
    // message did not turn up later as a turn of its own.
    rig.wait_turn_ended(session.id, turn).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.user_texts(session.id).await, ["first"]);
    assert_eq!(
        rig.last_outcome(session.id).await,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_works_for_rows_an_older_build_left_stopped() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    // The owner's shape: a root and its delegate, both stopped by a shutdown
    // that had no reason to record, native ids intact.
    let root = legacy(
        cwd.path(),
        None,
        Some("claude-conversation"),
        None,
        SessionState::Stopped,
    );
    let delegate = legacy(
        cwd.path(),
        Some(&root),
        Some("codex-thread"),
        None,
        SessionState::Stopped,
    );
    seed(home.path(), &[root.clone(), delegate.clone()]).await;

    let probe = Arc::new(Probe::default());
    let kernel = open_kernel(home.path(), probe_drivers(&probe)).await;
    assert_eq!(
        kernel.sessions.get(root.id).await.unwrap().state,
        SessionState::Stopped
    );

    let outcome = kernel
        .sessions
        .resume(&RequestCtx::internal(), root.id, StopScope::Tree)
        .await
        .unwrap();
    assert_eq!(outcome.resumed, [root.id, delegate.id]);
    assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
    // The named session is back on its conversation, idle; the delegate is
    // only reopened (lazy: no process until it is given something to do).
    assert_eq!(outcome.session.state, SessionState::Idle);
    assert_eq!(
        kernel.sessions.get(root.id).await.unwrap().state,
        SessionState::Idle
    );
    assert_eq!(
        kernel.sessions.get(delegate.id).await.unwrap().state,
        SessionState::Parked
    );
    assert_eq!(
        *probe.resumes.lock().unwrap(),
        [Some("claude-conversation".to_owned())],
        "only the named session started a harness"
    );

    // The delegate resumes its own conversation on its first message.
    kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            delegate.id,
            TurnInput::text("continue"),
        )
        .await
        .unwrap();
    assert_eq!(
        *probe.resumes.lock().unwrap(),
        [
            Some("claude-conversation".to_owned()),
            Some("codex-thread".to_owned())
        ]
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_with_tree_reopens_stopped_descendants_and_reports_the_rest() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let root = legacy(cwd.path(), None, Some("r"), None, SessionState::Stopped);
    let child = legacy(
        cwd.path(),
        Some(&root),
        Some("c"),
        None,
        SessionState::Stopped,
    );
    let grandchild = legacy(
        cwd.path(),
        Some(&child),
        Some("g"),
        None,
        SessionState::Stopped,
    );
    let nameless = legacy(cwd.path(), Some(&root), None, None, SessionState::Stopped);
    let parked = legacy(
        cwd.path(),
        Some(&root),
        Some("p"),
        None,
        SessionState::Parked,
    );
    let failed = legacy(
        cwd.path(),
        Some(&root),
        Some("f"),
        None,
        SessionState::Failed {
            reason: "boom".into(),
        },
    );
    seed(
        home.path(),
        &[
            root.clone(),
            child.clone(),
            grandchild.clone(),
            nameless.clone(),
            parked.clone(),
            failed.clone(),
        ],
    )
    .await;
    let kernel = open_kernel(home.path(), fake_drivers()).await;

    // Without the tree, only the named session.
    let one = kernel
        .sessions
        .resume(&RequestCtx::internal(), child.id, StopScope::Session)
        .await
        .unwrap();
    assert_eq!(one.resumed, [child.id]);
    assert_eq!(
        kernel.sessions.get(grandchild.id).await.unwrap().state,
        SessionState::Stopped
    );

    let all = kernel
        .sessions
        .resume(&RequestCtx::internal(), root.id, StopScope::Tree)
        .await
        .unwrap();
    assert_eq!(all.session.id, root.id);
    let mut resumed = all.resumed.clone();
    resumed.sort_by_key(ToString::to_string);
    let mut want = vec![root.id, grandchild.id];
    want.sort_by_key(ToString::to_string);
    assert_eq!(resumed, want, "the child was already reopened");
    assert_eq!(all.refused.len(), 2);
    assert_eq!(all.refused[0].session, nameless.id);
    assert_eq!(all.refused[1].session, failed.id);
    let reason = &all.refused[1].reason;
    assert!(reason.contains("failed (boom); only a person"), "{reason}");
    assert!(
        all.refused[0].reason.contains("no native conversation id"),
        "{}",
        all.refused[0].reason
    );
    let state = |id| {
        let kernel = Arc::clone(&kernel);
        async move { kernel.sessions.get(id).await.unwrap().state }
    };
    assert_eq!(state(nameless.id).await, SessionState::Stopped);
    assert_eq!(state(parked.id).await, SessionState::Parked);
    assert_eq!(
        state(failed.id).await,
        SessionState::Failed {
            reason: "boom".into()
        },
        "a failed session is not touched"
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_refuses_what_cannot_resume_with_the_reason() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let no_native = legacy(cwd.path(), None, None, None, SessionState::Stopped);
    let no_resume = legacy(
        cwd.path(),
        None,
        Some("n"),
        Some("fake:resume=0"),
        SessionState::Stopped,
    );
    let failed = legacy(
        cwd.path(),
        None,
        Some("f"),
        None,
        SessionState::Failed {
            reason: "daemon restarted".into(),
        },
    );
    let mut hidden = legacy(cwd.path(), None, Some("h"), None, SessionState::Stopped);
    hidden.hidden = true;
    let gone = legacy(
        &cwd.path().join("removed"),
        None,
        Some("x"),
        None,
        SessionState::Stopped,
    );
    let parked = legacy(cwd.path(), None, Some("p"), None, SessionState::Parked);
    seed(
        home.path(),
        &[
            no_native.clone(),
            no_resume.clone(),
            failed.clone(),
            hidden.clone(),
            gone.clone(),
            parked.clone(),
        ],
    )
    .await;
    let kernel = open_kernel(home.path(), fake_drivers()).await;
    let resume = |id| {
        let kernel = Arc::clone(&kernel);
        async move {
            kernel
                .sessions
                .resume(&RequestCtx::internal(), id, StopScope::Session)
                .await
        }
    };

    let err = resume(no_native.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported);
    assert!(
        err.message.contains("no native conversation id"),
        "{}",
        err.message
    );
    let err = resume(no_resume.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported);
    assert!(
        err.message.contains("cannot resume a conversation"),
        "{}",
        err.message
    );
    let err = resume(failed.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("daemon restarted"), "{}", err.message);
    assert_eq!(
        resume(hidden.id).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    let err = resume(gone.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("no longer exists"), "{}", err.message);
    assert_eq!(
        resume(SessionId::new()).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    // Nothing was changed by the refusals.
    for id in [no_native.id, no_resume.id, hidden.id, gone.id] {
        assert_eq!(
            kernel.sessions.get(id).await.unwrap().state,
            SessionState::Stopped
        );
    }

    // A parked session is brought back too (started, idle): resuming means
    // "have it ready", whichever way it was put away.
    let outcome = resume(parked.id).await.unwrap();
    assert_eq!(outcome.resumed, [parked.id]);
    assert_eq!(outcome.session.state, SessionState::Idle);

    kernel.shutdown().await;
    let err = kernel
        .sessions
        .resume(&RequestCtx::internal(), no_native.id, StopScope::Session)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_leaves_a_live_session_alone() {
    let rig = Rig::new(fake_drivers()).await;
    let session = rig.idle_session(None).await;
    let outcome = rig.resume(session.id, StopScope::Session).await.unwrap();
    assert_eq!(outcome.resumed, Vec::<SessionId>::new());
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
    assert_eq!(rig.kernel.sessions.stats().resumes, 0, "nothing was opened");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_proposed_plan_survives_a_daemon_restart_and_is_offered_again() {
    use fleet_core::model::PermissionMode;
    let mut rig = Rig::new(fake_drivers()).await;
    let session = rig.create(Some("fake:plan=1")).await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .unwrap();
    rig.send(session.id, "plan it\n!plan \"# Kept\"").await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let request = loop {
        let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
        if let Some(request) = detail.pending_approvals.first() {
            break request.clone();
        }
        assert!(Instant::now() < deadline, "no plan offered");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    rig.restart(fake_drivers()).await;

    // Parked, still needing the person, the same request listed.
    assert_eq!(rig.state(session.id).await, SessionState::Parked);
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert!(detail.session.awaits_plan());
    assert_eq!(detail.pending_approvals, vec![request.clone()]);
    // Resumed, the live session offers it again under the same id.
    rig.resume(session.id, StopScope::Session).await.unwrap();
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert!(detail.session.state.is_live());
    assert_eq!(detail.pending_approvals, vec![request]);
}

#[tokio::test]
async fn shutdown_records_a_system_turn_started_after_the_close_snapshot() {
    let probe = Arc::new(Probe::default());
    probe
        .start_during_close
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let rig = Rig::new(probe_drivers(&probe)).await;
    let session = rig.create(None).await;
    rig.kernel.shutdown().await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.state, SessionState::Parked);
    assert!(row.interrupted.as_ref().unwrap().mid_turn);
    assert!(!row.interrupted.as_ref().unwrap().continued);
    assert_local_interrupt(&rig, session.id).await;
}

async fn assert_local_interrupt(rig: &Rig, session: SessionId) {
    let row = rig.kernel.sessions.get(session).await.unwrap();
    let visible = row.last_turn.unwrap();
    assert_eq!(visible.outcome, TurnOutcome::Interrupted);
    let turn = visible.turn;
    let (record, boundary) = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok((
                fleet_store::turns::get(conn, session, turn)?,
                fleet_store::turns::last_native_end(conn, session)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(
        record.unwrap().native_end,
        Some(fleet_store::NativeTurnEnd::Local)
    );
    assert!(boundary.is_none());
    let transcript = rig
        .kernel
        .sessions
        .transcript(session, fleet_protocol::page::PageRequest::default())
        .await
        .unwrap();
    assert!(transcript.items.iter().any(|item| item.turn == Some(turn)
        && matches!(
            item.body,
            fleet_core::event::ItemBody::TurnEnd(TurnOutcome::Interrupted)
        )));
}

#[tokio::test]
async fn shutdown_does_not_skip_a_system_turn_after_a_restart_continuation() {
    let probe = Arc::new(Probe::default());
    let mut rig = Rig::new(probe_drivers(&probe)).await;
    let session = rig.create(None).await;
    rig.probe_turn(&probe, session.id).await;
    rig.restart(probe_drivers(&probe)).await;
    let recovered = rig
        .kernel
        .sessions
        .resume_interrupted(
            &RequestCtx::internal(),
            &rig.kernel.broker,
            vec![session.id],
            false,
            true,
            true,
        )
        .await
        .unwrap();
    assert_eq!(recovered.continued, [session.id]);
    let turn = *probe.started_turns.lock().unwrap().last().unwrap();
    let sink = probe
        .sinks
        .lock()
        .unwrap()
        .get(&session.id)
        .cloned()
        .unwrap();
    sink.emit(EventKind::TurnStarted {
        turn,
        provenance: Provenance::System,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "restart continuation", SessionState::is_busy)
        .await;
    probe
        .start_during_close
        .store(true, std::sync::atomic::Ordering::Relaxed);
    rig.kernel.shutdown().await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.state, SessionState::Parked);
    let record = row.interrupted.unwrap();
    assert!(record.mid_turn);
    assert!(
        !record.continued,
        "the new system turn must remain eligible"
    );
}

#[tokio::test]
async fn shutdown_counts_approvals_that_arrive_after_the_first_snapshot() {
    for end in [
        ApprovalEnd::Resolve,
        ApprovalEnd::ResolveTwice,
        ApprovalEnd::TurnEnd,
        ApprovalEnd::Exit,
    ] {
        let probe = Arc::new(Probe::default());
        probe
            .start_during_close
            .store(true, std::sync::atomic::Ordering::Relaxed);
        *probe.approval_during_close.lock().unwrap() = Some(end);
        let rig = Rig::new(probe_drivers(&probe)).await;
        let session = rig.create(None).await;
        rig.kernel.shutdown().await;
        let row = rig.kernel.sessions.get(session.id).await.unwrap();
        assert_eq!(row.state, SessionState::Parked);
        let record = row.interrupted.unwrap();
        assert!(record.mid_turn);
        let expected = if matches!(end, ApprovalEnd::ResolveTwice) {
            2
        } else {
            1
        };
        assert_eq!(
            record.cancelled_approvals, expected,
            "approval ended by {end:?}"
        );
    }
}

fn person() -> RequestCtx {
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    ctx
}

async fn person_resumes(
    kernel: &Kernel,
    id: SessionId,
) -> Result<(), fleet_daemon::error::ServiceError> {
    let scope = StopScope::Session;
    let resume = fleet_protocol::RequestBody::ResumeSession { id, scope };
    kernel.handle(&person(), resume).await.map(drop)
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_resumes_a_session_that_failed_in_an_earlier_version() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let state = SessionState::Failed {
        reason: "boom".into(),
    };
    let row = |native| legacy(cwd.path(), None, native, None, state.clone());
    let [known, unknown, left] = [Some("f"), None, Some("l")].map(row);
    let ids = [known.id, unknown.id, left.id];
    seed(home.path(), &[known, unknown, left]).await;

    let sleep = |label| {
        fleet_proc::SpawnSpec::new("sleep")
            .args(["60"])
            .label(label)
    };
    // Only the list of an earlier Fleet run names the third program.
    let (before, path) = (Supervisor::new(), home.path().join("list"));
    let older = before.spawn(sleep("older".to_owned())).unwrap();
    let label = format!("claude:{}", ids[2]);
    let record = fleet_proc::OrphanRecord::for_pid(older.pid(), older.pid(), label);
    let list = fleet_proc::OrphanRegistry::open(&path).unwrap();
    list.record(record);
    assert!(list.flush_now());
    let list = fleet_proc::OrphanRegistry::open(&path).unwrap();
    let supervisor = Supervisor::with_config(fleet_proc::SupervisorConfig {
        orphans: Some(list.clone()),
        ..Default::default()
    });
    let (paths, config) = (Paths::new(home.path()), DaemonConfig::default());
    let kernel = fleet_daemon::test_support::open(paths, config, fake_drivers(), supervisor);
    let kernel = kernel.await.unwrap();
    let old = sleep(format!("claude:{}", ids[0]));
    let old = kernel.deps.supervisor.spawn(old).unwrap();
    let wait = "Wait until it ends";
    for (id, next) in ids.into_iter().zip([wait, "start a new session.", wait]) {
        let text = person_resumes(&kernel, id).await.unwrap_err();
        assert!(text.message.contains(next), "{text:?}");
        assert_eq!(kernel.sessions.get(id).await.unwrap().state, state);
    }
    for program in [old, older] {
        program.kill_tree().unwrap();
        program.wait().await.unwrap();
    }
    list.recheck();
    person_resumes(&kernel, ids[2]).await.unwrap();

    let ctx = RequestCtx::internal();
    let send = || {
        kernel
            .sessions
            .send_turn(&ctx, ids[0], TurnInput::text("x"))
    };
    let text = send().await.unwrap_err();
    assert!(text.message.contains("A person can resume it"), "{text:?}");
    person_resumes(&kernel, ids[0]).await.unwrap();
    let state = kernel.sessions.get(ids[0]).await.unwrap().state;
    assert_eq!(state, SessionState::Idle);
    send().await.unwrap();
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_turn_holds_a_failed_session_until_the_person_stops_it() {
    let rig = Rig::new(fake_drivers()).await;
    let id = rig.idle_session(None).await.id;
    rig.send(id, "!unconfirmed-exit").await;
    rig.wait_state(id, "ended", |s| !s.is_live()).await;
    crate::wait::wait_for("the actor has left", || async {
        (!rig.kernel.sessions.is_live(id)).then_some(())
    })
    .await;
    let mut row = rig.kernel.sessions.get(id).await.unwrap();
    let reason = "boom".into();
    row.state = SessionState::Failed { reason };
    let write = fleet_store::WriteCmd::UpsertSession(row);
    rig.kernel.deps.store.write(write).await.unwrap();
    let text = person_resumes(&rig.kernel, id).await.unwrap_err();
    assert!(text.message.contains("stop this session"), "{text:?}");
    let scope = StopScope::Session;
    let stop = fleet_protocol::RequestBody::StopSession { id, scope };
    rig.kernel.handle(&person(), stop).await.unwrap();
    person_resumes(&rig.kernel, id).await.unwrap();
}
