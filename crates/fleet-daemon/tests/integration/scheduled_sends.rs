//! Scheduled sends against the fake harness, on a clock the test moves:
//! firing on time, surviving a restart, a send left mid-way by a crash,
//! cancel and update racing the fire, `if_state` and creator authority at
//! delivery, and scheduled-send memory budgets.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::wait::{wait_for, wait_for_within};

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
};
use fleet_core::event::{ContentBlock, EventKind, ItemBody, Role, TurnInput};
use fleet_core::model::{
    HarnessKind, HarnessRef, Interruption, InterruptionCause, PermissionMode, SendOptions,
    SessionStateKind, UsageLimitKind, UsageLimitStop,
};
use fleet_core::scheduled::{
    CreatorProcess, ScheduledBy, ScheduledCreator, ScheduledError, ScheduledSend, ScheduledState,
};
use fleet_core::{ScheduledSendId, SessionId, Timestamp, TurnId};
use fleet_daemon::bus::{BusConfig, Delivery, EventBus, Subscription};
use fleet_daemon::ctx::{Caller, Evidence, ProcessIdentity, RequestCtx, SessionCaller};
use fleet_daemon::scheduled::{Clock, ScheduledUpdate};
use fleet_daemon::test_support::ManualClock;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{Epoch, EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::ResponseBody;
use fleet_store::{Store, StoreConfig, WriteCmd};
use tempfile::TempDir;
use tokio::process::{Child, Command};
use tokio::sync::oneshot;

const T0: Timestamp = Timestamp(1_800_000_000_000);
const MINUTE: Duration = Duration::from_secs(60);
const USAGE_RELEASE_SPACING: Duration = Duration::from_secs(15);

/// The fake harness normally rejects endpoint routing. These scheduler tests
/// need the daemon's endpoint grouping path, while keeping fake turn behavior.
#[derive(Default)]
struct EndpointRoutingFakeDriver {
    inner: FakeDriver,
    as_acp: bool,
    oversized_resume_error: bool,
}

#[async_trait]
impl HarnessDriver for EndpointRoutingFakeDriver {
    fn kind(&self) -> HarnessKind {
        if self.as_acp {
            HarnessKind::Acp
        } else {
            HarnessKind::Fake
        }
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_core::Capabilities {
            endpoint_routing: true,
            ..self.inner.capabilities(agent)
        }
    }

    fn agents(&self) -> Vec<fleet_harness::AgentInfo> {
        if !self.as_acp {
            return Vec::new();
        }
        vec![fleet_harness::AgentInfo {
            id: "antigravity".into(),
            display_name: "Antigravity".into(),
            unavailable_reason: None,
            antigravity_preset: None,
        }]
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if self.oversized_resume_error && spec.resume.is_some() {
            return Err(HarnessError::Unavailable("€".repeat(3 * 1024 * 1024)));
        }
        self.inner.open(spec, sink).await
    }
}

fn endpoint_routing_fake_drivers() -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(EndpointRoutingFakeDriver::default()))
}

async fn open_endpoint_routing_fake(home: &Path, clock: Arc<ManualClock>) -> Arc<Kernel> {
    open_with(home, clock, endpoint_routing_fake_drivers()).await
}

async fn open_unstarted_endpoint_routing_fake(home: &Path, clock: Arc<ManualClock>) -> Arc<Kernel> {
    Kernel::open_with_clock(
        Paths::new(home),
        DaemonConfig::default(),
        endpoint_routing_fake_drivers(),
        Supervisor::new(),
        clock,
    )
    .await
    .expect("kernel opens without starting the scheduled-send timer")
}

async fn open(home: &Path, clock: Arc<ManualClock>) -> Arc<Kernel> {
    open_with(
        home,
        clock,
        DriverRegistry::new().with(Arc::new(FakeDriver::default())),
    )
    .await
}

async fn open_with(home: &Path, clock: Arc<ManualClock>, drivers: DriverRegistry) -> Arc<Kernel> {
    open_configured(home, clock, drivers, DaemonConfig::default()).await
}

async fn open_configured(
    home: &Path,
    clock: Arc<ManualClock>,
    drivers: DriverRegistry,
    config: DaemonConfig,
) -> Arc<Kernel> {
    let kernel =
        Kernel::open_with_clock(Paths::new(home), config, drivers, Supervisor::new(), clock)
            .await
            .expect("kernel opens");
    kernel.start_scheduled_sends();
    kernel
}

async fn open_unstarted(home: &Path, clock: Arc<ManualClock>) -> Arc<Kernel> {
    Kernel::open_with_clock(
        Paths::new(home),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(FakeDriver::default())),
        Supervisor::new(),
        clock,
    )
    .await
    .expect("kernel opens without starting the scheduled-send timer")
}

async fn open_unstarted_plan_fake(home: &Path, clock: Arc<ManualClock>) -> Arc<Kernel> {
    Kernel::open_with_clock(
        Paths::new(home),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig {
            plan: true,
            ..FakeConfig::default()
        }))),
        Supervisor::new(),
        clock,
    )
    .await
    .expect("kernel opens without starting the scheduled-send timer")
}

async fn session(kernel: &Kernel, cwd: &Path) -> SessionId {
    session_with_mode(kernel, cwd, PermissionMode::Ask).await
}

async fn session_with_mode(
    kernel: &Kernel,
    cwd: &Path,
    permission_mode: PermissionMode,
) -> SessionId {
    let req = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Fake),
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        reasoning_effort: None,
        speed: None,
        permission_mode: Some(permission_mode),
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    };
    kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .expect("create")
        .id
}

fn current_process() -> ProcessIdentity {
    let pid = std::process::id();
    ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("current process start time"),
    }
}

fn session_ctx(session: SessionId, process: ProcessIdentity) -> RequestCtx {
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Session(SessionCaller {
        session: Some(session),
        harness: Some(process),
        evidence: Evidence::Tree,
    });
    ctx
}

fn caller_ctx(caller: Caller) -> RequestCtx {
    let mut ctx = RequestCtx::internal();
    ctx.caller = caller;
    ctx
}

async fn request_schedule(
    kernel: &Kernel,
    ctx: &RequestCtx,
    session: SessionId,
    text: &str,
    due_at: Timestamp,
) -> ScheduledSend {
    match kernel
        .handle(
            ctx,
            RequestBody::ScheduleSend {
                session,
                input: TurnInput::text(text),
                options: SendOptions::default(),
                due_at,
                every_s: None,
            },
        )
        .await
        .expect("schedule request")
    {
        ResponseBody::ScheduledSend(send) => *send,
        other => panic!("unexpected schedule response: {other:?}"),
    }
}

async fn recurring_request(
    kernel: &Kernel,
    ctx: &RequestCtx,
    target: SessionId,
    text: &str,
    options: SendOptions,
    every_s: u64,
) -> Result<ResponseBody, fleet_daemon::error::ServiceError> {
    let request = serde_json::from_value(serde_json::json!({
        "method": "schedule_send",
        "params": {
            "session": target, "input": TurnInput::text(text), "options": options,
            "due_at": T0.0 + 60_000, "every_s": every_s,
        },
    }))
    .unwrap();
    kernel.handle(ctx, request).await
}

async fn recurring(kernel: &Kernel, target: SessionId, text: &str) -> ScheduledSend {
    match recurring_request(
        kernel,
        &RequestCtx::internal(),
        target,
        text,
        SendOptions::default(),
        60,
    )
    .await
    .unwrap()
    {
        ResponseBody::ScheduledSend(send) => *send,
        other => panic!("unexpected response: {other:?}"),
    }
}

async fn occurrence(kernel: &Kernel, id: ScheduledSendId) -> (ScheduledSend, serde_json::Value) {
    let send = wait_for("an occurrence outcome", || async {
        let send = kernel.scheduled.get(id).await.unwrap();
        (send.state.is_terminal()
            || (send.state == ScheduledState::Pending && send.due_at.0 > T0.0 + 60_000))
            .then_some(send)
    })
    .await;
    assert_eq!(send.state, ScheduledState::Pending);
    let saved = serde_json::to_value(&send).unwrap();
    assert_eq!(saved["every_s"], 60);
    (send, saved["last_occurrence"].clone())
}

#[tokio::test]
async fn recurring_harness_error_keeps_the_next_record_on_the_list() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let drivers = DriverRegistry::new().with(Arc::new(EndpointRoutingFakeDriver {
        oversized_resume_error: true,
        ..EndpointRoutingFakeDriver::default()
    }));
    let kernel = open_with(home.path(), Arc::clone(&clock), drivers).await;
    let target = session(&kernel, cwd.path()).await;
    let ctx = RequestCtx::internal();
    let input = TurnInput::text("start");
    let sessions = &kernel.sessions;
    let turn = sessions.send_turn(&ctx, target, input).await.unwrap();
    crate::wait::turn_ended(&kernel, target, turn).await;
    kernel.sessions.park(target).await.unwrap();
    let send = recurring(&kernel, target, "first").await;
    let due = Timestamp(T0.0 + 180_000);
    let later = schedule(&kernel, target, "later", SendOptions::default(), due).await;
    clock.advance(MINUTE);
    occurrence(&kernel, send.id).await;
    let rows = listed(&kernel, target).await;
    assert_eq!(rows.len(), 2, "both schedules must fit on the first page");
    assert_eq!([rows[0].id, rows[1].id], [send.id, later.id]);
    let last = rows[0].last_occurrence.as_ref().unwrap();
    assert_eq!(last.state, ScheduledState::Failed);
    let error = last.error.as_ref().unwrap();
    assert_eq!(error.code, "unavailable");
    assert!(!error.message.is_empty() && error.message.len() <= 1024);
    kernel.shutdown().await;
}

/// A stop ends the sends that were due and wait for the turn; one that gets due
/// after it runs.
#[tokio::test]
#[cfg(feature = "test-support")]
async fn a_stop_fails_the_sends_that_wait_for_the_session() {
    let home = TempDir::new().unwrap();
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, home.path()).await;
    let ctx = RequestCtx::internal();
    let input = TurnInput::text("!wait");
    let sessions = &kernel.sessions;
    let active = sessions.send_turn(&ctx, target, input).await.unwrap();
    let repeating = recurring(&kernel, target, "every minute").await;
    let once = async |text, at| {
        let due = Timestamp(T0.0 + at);
        schedule(&kernel, target, text, SendOptions::default(), due).await
    };
    let waits = once("waits", 60_000).await;
    let later = once("later", 600_000).await;
    for _ in 0..2 {
        let before = kernel.scheduled.timer_iterations();
        clock.advance(MINUTE);
        wait_for("the scheduler to check the busy target", || async {
            (kernel.scheduled.timer_iterations() > before).then_some(())
        })
        .await;
    }
    let (taken, finish) = kernel.scheduled.delivery_gate().arm();
    sessions.stop(target).await.unwrap();
    taken.await.unwrap();
    // The stop has it: a cancel now would be written over.
    let cancelled = kernel.scheduled.cancel(repeating.id).await;
    assert_eq!(cancelled.unwrap_err().code, ErrorCode::Conflict);
    finish.send(()).unwrap();
    let failed = final_record(&kernel, waits.id).await;
    assert_eq!(failed.state, ScheduledState::Failed);
    assert!(failed.error.unwrap().message.contains("is being stopped"));
    let (next, last) = occurrence(&kernel, repeating.id).await;
    assert_eq!(last["state"], "failed");
    assert!(next.due_at > clock.now());
    let later = kernel.scheduled.get(later.id).await.unwrap();
    assert_eq!(later.state, ScheduledState::Pending);
    assert_eq!(turns_started(&kernel, target).await, [active]);
    kernel.shutdown().await;
}

#[tokio::test]
#[cfg(feature = "test-support")]
async fn recurring_busy_coalesces_and_keeps_cadence() {
    let home = TempDir::new().unwrap();
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, home.path()).await;
    let active = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), target, TurnInput::text("!wait"))
        .await
        .unwrap();
    let send = recurring(&kernel, target, "once after busy").await;
    for _ in 0..5 {
        let before = kernel.scheduled.timer_iterations();
        clock.advance(MINUTE + Duration::from_secs(2));
        wait_for("the scheduler to check the busy target", || async {
            (kernel.scheduled.timer_iterations() > before).then_some(())
        })
        .await;
    }
    assert_eq!(
        kernel.scheduled.get(send.id).await.unwrap().due_at,
        send.due_at
    );
    kernel.sessions.interrupt(target).await.unwrap();
    crate::wait::turn_ended(&kernel, target, active).await;
    clock.advance(Duration::from_secs(6));
    let (next, last) = occurrence(&kernel, send.id).await;
    assert_eq!(next.due_at, Timestamp(T0.0 + 360_000));
    assert_eq!(last["state"], "sent");
    let turn = serde_json::from_value(last["turn"].clone()).unwrap();
    crate::wait::turn_ended(&kernel, target, turn).await;
    assert_eq!(turns_started(&kernel, target).await, [active, turn]);
    clock.advance(Duration::from_millis(next.due_at.0.abs_diff(clock.now().0)));
    let second = wait_for("the second scheduled occurrence", || async {
        let row = kernel.scheduled.get(send.id).await.unwrap();
        (row.state == ScheduledState::Pending && row.due_at > next.due_at).then_some(row)
    })
    .await;
    assert_eq!(second.due_at, Timestamp(T0.0 + 420_000));
    let outcome = second.last_occurrence.unwrap();
    assert_eq!(outcome.due_at, next.due_at);
    assert_eq!(outcome.state, ScheduledState::Sent);
    let second_turn = outcome.turn.unwrap();
    assert_ne!(second_turn, turn);
    crate::wait::turn_ended(&kernel, target, second_turn).await;
    assert_eq!(
        turns_started(&kernel, target).await,
        [active, turn, second_turn]
    );
    assert_eq!(
        kernel.scheduled.cancel(send.id).await.unwrap().state,
        ScheduledState::Cancelled
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn unsupported_scheduled_steer_waits_for_idle() {
    scheduled_steer_waits_for_idle(
        true,
        &[SessionStateKind::Running, SessionStateKind::Idle],
        ScheduledState::Sent,
    )
    .await;
}

#[tokio::test]
async fn scheduled_steer_without_harness_capability_checks_the_idle_state() {
    use SessionStateKind::{Idle, Running};
    scheduled_steer_waits_for_idle(false, &[Idle], ScheduledState::Sent).await;
    scheduled_steer_waits_for_idle(false, &[Running], ScheduledState::Failed).await;
}

async fn scheduled_steer_waits_for_idle(
    advertises_steering: bool,
    states: &[SessionStateKind],
    expected: ScheduledState,
) {
    let home = TempDir::new().unwrap();
    let clock = ManualClock::new(T0);
    let deliveries = Arc::new(ScheduledDeliveries::default());
    // The handle always uses the default Unsupported reply when steering is tried.
    let drivers = DriverRegistry::new().with(Arc::new(RecordingScheduledDriver {
        inner: FakeDriver::new(FakeConfig {
            steer: advertises_steering,
            ..FakeConfig::default()
        }),
        target: None,
        deliveries: Arc::clone(&deliveries),
    }));
    let kernel = open_with(home.path(), Arc::clone(&clock), drivers).await;
    let target = session(&kernel, home.path()).await;
    let active = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), target, TurnInput::text("!wait"))
        .await
        .unwrap();
    let options = SendOptions {
        if_state: Some(states.to_vec()),
        steer: true,
    };
    let send = schedule(
        &kernel,
        target,
        "after busy",
        options,
        Timestamp(T0.0 + 60_000),
    )
    .await;
    let mut sub = subscribe(&kernel);
    clock.advance(MINUTE);
    let queued = event_value(&mut sub, |body| match body {
        EventBody::ScheduledSendUpserted(row) if row.id == send.id => {
            (row.state != ScheduledState::Sending).then_some(row.state)
        }
        _ => None,
    })
    .await;
    assert_eq!(queued, ScheduledState::Pending);

    let edited = "edited while busy";
    if advertises_steering {
        kernel
            .scheduled
            .update(
                send.id,
                ScheduledUpdate {
                    text: Some(edited.into()),
                    ..ScheduledUpdate::default()
                },
            )
            .await
            .unwrap();
        // The timer checks the older busy record before this later due send.
        let other = session(&kernel, home.path()).await;
        let barrier = schedule(
            &kernel,
            other,
            "scheduler barrier",
            SendOptions::default(),
            Timestamp(clock.now().0 + 6_000),
        )
        .await;
        clock.advance(Duration::from_secs(6));
        event_value(&mut sub, |body| {
            if let EventBody::ScheduledSendUpserted(row) = body {
                if row.id == send.id {
                    assert_eq!(row.state, ScheduledState::Pending, "{row:?}");
                }
                return (row.id == barrier.id && row.state == ScheduledState::Sending)
                    .then_some(());
            }
            None
        })
        .await;
    }

    kernel.sessions.interrupt(target).await.unwrap();
    event_value(&mut sub, |body| {
        matches!(body, EventBody::SessionUpserted(row)
            if row.id == target && row.state == fleet_core::model::SessionState::Idle)
        .then_some(())
    })
    .await;
    clock.advance(Duration::from_secs(5));
    let (states, _) = states_until_final(&mut sub, send.id).await;
    assert_eq!(states, [ScheduledState::Sending, expected]);
    let record = kernel.scheduled.get(send.id).await.unwrap();
    if expected == ScheduledState::Failed {
        let error = record.error.unwrap();
        assert_eq!(error.code, "state_mismatch");
        assert!(error.message.contains("actual state is Idle"), "{error:?}");
    } else {
        let turn = record.turn.unwrap();
        assert_ne!(turn, active);
        let text = if advertises_steering {
            edited
        } else {
            "after busy"
        };
        let content = TurnInput::text(text).content;
        assert!(deliveries.lock().unwrap().contains(&(turn, content)));
    }
    kernel.shutdown().await;
}

type ScheduledDeliveries = std::sync::Mutex<Vec<(TurnId, Vec<fleet_core::event::ContentBlock>)>>;

struct RecordingScheduledDriver {
    inner: FakeDriver,
    target: Option<SessionId>,
    deliveries: Arc<ScheduledDeliveries>,
}

#[async_trait]
impl HarnessDriver for RecordingScheduledDriver {
    fn kind(&self) -> HarnessKind {
        self.inner.kind()
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        self.inner.capabilities(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let record = self.target.is_none_or(|target| spec.session == target);
        let inner = self.inner.open(spec, sink).await?;
        if !record {
            return Ok(inner);
        }
        Ok(Arc::new(RecordingScheduledSession {
            inner,
            deliveries: Arc::clone(&self.deliveries),
        }))
    }
}

#[derive(Debug)]
struct RecordingScheduledSession {
    inner: Arc<dyn HarnessSession>,
    deliveries: Arc<ScheduledDeliveries>,
}

#[async_trait]
impl HarnessSession for RecordingScheduledSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    fn executes_in_process(&self) -> bool {
        self.inner.executes_in_process()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        let content = input.content.clone();
        self.inner.start_turn(turn, input).await?;
        self.deliveries.lock().unwrap().push((turn, content));
        Ok(())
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

    async fn close(
        &self,
        mode: fleet_harness::CloseMode,
    ) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.inner.close(mode).await
    }
}

#[tokio::test]
async fn recurring_restart_never_replays_a_reserved_or_accepted_turn() {
    let home = TempDir::new().unwrap();
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, home.path()).await;
    let receipt_target = session(&kernel, home.path()).await;
    let mut rows = Vec::new();
    for accepted in [false, true] {
        let session = if accepted { receipt_target } else { target };
        let mut send = recurring(&kernel, session, "do not replay").await;
        let turn = TurnId::new();
        send.state = ScheduledState::Sending;
        send.turn = Some(turn);
        send.revision += 1;
        send.error = accepted.then(|| ScheduledError {
            code: "accepted_turn_pending".into(),
            message: "acceptance is known".into(),
        });
        rows.push((send.id, turn, accepted));
        kernel
            .deps
            .store
            .write(WriteCmd::PutScheduledSend(Box::new(send)))
            .await
            .unwrap();
    }
    let pending = recurring(&kernel, target, "not dispatched before shutdown").await;
    // The store and the harness get the whole text, also of a hidden value.
    let whole = format!("overdue control {target}.{}", "ab".repeat(32));
    let control = request_schedule(
        &kernel,
        &RequestCtx::internal(),
        receipt_target,
        &whole,
        Timestamp(T0.0 + 90_000),
    )
    .await;
    kernel.shutdown().await;
    drop(kernel);
    clock.advance(31 * 24 * 60 * MINUTE + Duration::from_secs(9));
    let deliveries = Arc::new(ScheduledDeliveries::default());
    let kernel = Kernel::open_with_clock(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(RecordingScheduledDriver {
            inner: FakeDriver::default(),
            target: Some(receipt_target),
            deliveries: Arc::clone(&deliveries),
        })),
        Supervisor::new(),
        clock.clone(),
    )
    .await
    .unwrap();
    let next_due = Timestamp(clock.now().0 + 51_000);
    let receipt_turn = rows[1].1;
    for (id, turn, accepted) in rows {
        let (next, last) = occurrence(&kernel, id).await;
        assert_eq!(next.due_at, next_due);
        assert_eq!(
            last["state"],
            if accepted { "sent" } else { "outcome_unknown" }
        );
        assert_eq!(last["turn"], serde_json::to_value(turn).unwrap());
    }
    kernel.start_scheduled_sends();
    let (next, last) = occurrence(&kernel, pending.id).await;
    assert_eq!(next.due_at, next_due);
    let turn = serde_json::from_value(last["turn"].clone()).unwrap();
    crate::wait::turn_ended(&kernel, target, turn).await;
    assert_eq!(turns_started(&kernel, target).await, [turn]);
    let control = final_record(&kernel, control.id).await;
    let control_turn = control.turn.unwrap();
    assert_eq!(control.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, receipt_target, control_turn).await;
    let turns = turns_started(&kernel, receipt_target).await;
    assert_eq!(turns.len(), 2);
    assert!(turns.contains(&receipt_turn) && turns.contains(&control_turn));
    assert_eq!(
        *deliveries.lock().unwrap(),
        [(control_turn, TurnInput::text(whole).content)]
    );
    kernel.shutdown().await;
}

async fn listed(kernel: &Kernel, session: SessionId) -> Vec<ScheduledSend> {
    match kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ListScheduledSends {
                session: Some(session),
                states: Vec::new(),
                page: fleet_protocol::PageRequest::default(),
            },
        )
        .await
        .expect("list scheduled sends")
    {
        ResponseBody::ScheduledSends(page) => page.items,
        other => panic!("unexpected list response: {other:?}"),
    }
}

async fn schedule(
    kernel: &Kernel,
    session: SessionId,
    text: &str,
    options: SendOptions,
    due: Timestamp,
) -> ScheduledSend {
    kernel
        .scheduled
        .schedule(
            &RequestCtx::internal(),
            session,
            TurnInput::text(text),
            options,
            due,
            None,
        )
        .await
        .expect("schedule")
}

fn subscribe(kernel: &Kernel) -> Subscription {
    kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe")
}

async fn exhaustion_warning(sub: &mut Subscription, id: SessionId) {
    while let Some(Delivery::Event(delivery)) = sub.next().await {
        if let EventBody::Session { event, .. } = &*delivery.body
            && event.session == id
            && let EventKind::Notice { notice } = &event.kind
            && notice.code == "retry_exhausted"
        {
            return;
        }
    }
    panic!("The event stream ended before the retry warning.");
}

async fn pending_usage_retry(kernel: &Kernel, id: SessionId) -> Option<ScheduledSend> {
    usage_resumes(kernel, id)
        .await
        .into_iter()
        .find(|send| send.state == ScheduledState::Pending)
}

/// The scheduled-send states published for `id`, until one is final, and the
/// turn the `sending` record named before delivery.
async fn states_until_final(
    sub: &mut Subscription,
    id: ScheduledSendId,
) -> (Vec<ScheduledState>, Option<TurnId>) {
    let mut out = Vec::new();
    let mut chosen = None;
    tokio::time::timeout(Duration::from_secs(20), async {
        while out.last().is_none_or(|s: &ScheduledState| !s.is_terminal()) {
            if let Some(Delivery::Event(e)) = sub.next().await
                && let EventBody::ScheduledSendUpserted(send) = &*e.body
                && send.id == id
            {
                if send.state == ScheduledState::Sending {
                    chosen = send.turn;
                }
                out.push(send.state);
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no final state for {id}; saw {out:?}"));
    (out, chosen)
}

async fn event_value<T>(sub: &mut Subscription, mut get: impl FnMut(&EventBody) -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Delivery::Event(entry) = sub.next().await.unwrap()
                && let Some(value) = get(&entry.body)
            {
                return value;
            }
        }
    })
    .await
    .unwrap()
}

async fn final_record(kernel: &Kernel, id: ScheduledSendId) -> ScheduledSend {
    wait_for("a final scheduled-send state", || async {
        let send = kernel.scheduled.get(id).await.unwrap();
        send.state.is_terminal().then_some(send)
    })
    .await
}

// A record from before Fleet stored the creator does not say who made it. With
// a file it is refused, and the reason says what to do. Without one it is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scheduled_file_without_a_recorded_creator_is_refused() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let row = kernel.sessions.get(target).await.unwrap();
    kernel.shutdown().await;
    let note = cwd.path().canonicalize().unwrap().join("note.txt");
    std::fs::write(&note, b"note").unwrap();
    // Two due times: Fleet sends one message to a session at a time, and one
    // that must wait stays in line until the clock moves again.
    let mut with_file = seeded_client_send(&row, Timestamp(T0.0 + 60_000));
    let plain = seeded_client_send(&row, Timestamp(T0.0 + 120_000));
    with_file.input = TurnInput::text("see note")
        .with_attachments([fleet_core::attachment::AttachmentRequest::new(note)]);
    let sends = vec![with_file.clone(), plain.clone()];
    seed_scheduled_rows(home.path(), Vec::new(), sends).await;

    let kernel = open(home.path(), Arc::clone(&clock)).await;
    clock.advance(MINUTE);
    let failed = final_record(&kernel, with_file.id).await;
    assert_eq!(failed.state, ScheduledState::Failed, "{failed:?}");
    let error = failed.error.unwrap();
    assert_eq!(error.code, "unauthorized");
    assert!(
        error.message.contains("ask the person to send it again"),
        "{}",
        error.message
    );
    clock.advance(MINUTE);
    let sent = final_record(&kernel, plain.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    assert_eq!(turns_started(&kernel, target).await, [sent.turn.unwrap()]);
    kernel.shutdown().await;
}

// An agent needs full access when it schedules a file and again when the send
// is due. The refusal is the same when the file is gone.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scheduled_file_needs_full_access_at_creation_and_at_delivery() {
    const REFUSED: &str = "This caller cannot attach a file by path.";
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let creator = session_with_mode(&kernel, cwd.path(), PermissionMode::FullAccess).await;
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator,
        PermissionMode::FullAccess,
    );
    // A second session of the same process. It is closed before the first send
    // is due: its recorded mode still counts.
    let closed = session_with_mode(&kernel, cwd.path(), PermissionMode::FullAccess).await;
    let closed_binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        closed,
        PermissionMode::FullAccess,
    );
    let note = cwd.path().canonicalize().unwrap().join("note.txt");
    std::fs::write(&note, b"note").unwrap();
    let ctx = session_ctx(creator, process);
    let schedule = async |path: &Path, due: i64| {
        let input = TurnInput::text("see note")
            .with_attachments([fleet_core::attachment::AttachmentRequest::new(path)]);
        let (options, due) = (SendOptions::default(), Timestamp(T0.0 + due));
        kernel
            .scheduled
            .schedule(&ctx, target, input, options, due, None)
            .await
    };
    let allowed = schedule(&note, 60_000).await.unwrap();
    let narrowed = schedule(&note, 120_000).await.unwrap();
    drop(closed_binding);
    kernel.sessions.stop(closed).await.unwrap();
    clock.advance(MINUTE);
    let sent = final_record(&kernel, allowed.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    wait_for("the first turn to end", || async {
        let row = kernel.sessions.get(target).await.unwrap();
        let ended = row.last_turn.as_ref().map(|last| last.turn) == sent.turn;
        (ended && row.state == fleet_core::model::SessionState::Idle).then_some(())
    })
    .await;
    kernel.sessions.park(target).await.unwrap();

    kernel
        .sessions
        .update_settings(
            creator,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    for path in [note.clone(), cwd.path().join("missing.txt")] {
        let refused = schedule(&path, 180_000).await.unwrap_err();
        assert_eq!(refused.code, ErrorCode::InvalidRequest);
        assert!(refused.message.starts_with(REFUSED), "{refused}");
    }
    std::fs::remove_file(&note).unwrap();
    let mut sub = subscribe(&kernel);
    clock.advance(MINUTE);
    let failed = final_record(&kernel, narrowed.id).await;
    assert_eq!(failed.state, ScheduledState::Failed, "{failed:?}");
    let error = failed.error.unwrap();
    assert_eq!(error.code, "invalid_request");
    assert!(error.message.starts_with(REFUSED), "{}", error.message);
    assert_eq!(turns_started(&kernel, target).await.len(), 1);
    // The agent that made the send is told why.
    let notice = event_value(&mut sub, |body| match body {
        EventBody::Session { event, .. } if event.session == creator => match &event.kind {
            EventKind::Notice { notice } if notice.code == "scheduled_send_failed" => {
                Some(notice.message.clone())
            }
            _ => None,
        },
        _ => None,
    })
    .await;
    assert!(notice.contains(REFUSED), "{notice}");
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_send_with_a_disk_file_runs_during_discard() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let session = session(&kernel, cwd.path()).await;
    let attachment = cwd.path().canonicalize().unwrap().join("note.txt");
    std::fs::write(&attachment, b"ordinary file").unwrap();
    let input = TurnInput::text("see note")
        .with_attachments([fleet_core::attachment::AttachmentRequest::new(attachment)]);
    let send = kernel
        .scheduled
        .schedule(
            &RequestCtx::internal(),
            session,
            input,
            SendOptions::default(),
            Timestamp(T0.0 + 60_000),
            None,
        )
        .await
        .unwrap();
    let folder = Paths::new(home.path())
        .attachments
        .join(session.to_string());
    std::fs::create_dir_all(folder.join("staged")).unwrap();
    let discard = std::fs::File::open(folder).unwrap();
    discard.try_lock().unwrap();
    clock.advance(MINUTE);
    let outcome = final_record(&kernel, send.id).await;
    assert_eq!(outcome.state, ScheduledState::Sent, "{outcome:?}");
    drop(discard);
    kernel.shutdown().await;
}

#[tokio::test]
async fn review5_restart_uses_only_the_exact_reserved_turns_native_end() {
    use fleet_core::event::TurnOutcome;
    use fleet_store::{NativeTurnEnd, TurnRecord};

    let home = TempDir::new().unwrap();
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, home.path()).await;
    let mut outcomes = Vec::new();
    for (recorded_end, expected) in [
        (
            NativeTurnEnd::Native {
                fork_point: None,
                conversation: None,
            },
            ScheduledState::Sent,
        ),
        (NativeTurnEnd::Local, ScheduledState::OutcomeUnknown),
    ] {
        let send = schedule(
            &kernel,
            target,
            "accept once",
            SendOptions::default(),
            Timestamp(T0.0 + 60_000),
        )
        .await;
        let turn = TurnId::new();
        let mut interrupted = send;
        interrupted.state = ScheduledState::Sending;
        interrupted.turn = Some(turn);
        interrupted.revision += 1;
        outcomes.push((interrupted.id, turn, expected));
        kernel
            .deps
            .store
            .write(WriteCmd::Batch(vec![
                WriteCmd::PutScheduledSend(Box::new(interrupted)),
                WriteCmd::UpsertTurn(TurnRecord {
                    session: target,
                    turn,
                    started_at: T0,
                    ended_at: Some(T0),
                    outcome: Some(TurnOutcome::Completed),
                    token_usage: None,
                    native_end: Some(recorded_end),
                }),
            ]))
            .await
            .unwrap();
    }
    kernel.shutdown().await;
    let kernel = open_unstarted(home.path(), clock).await;
    for (id, turn, expected) in outcomes {
        let record = kernel.scheduled.get(id).await.unwrap();
        assert_eq!(record.state, expected, "{record:?}");
        assert_eq!(record.turn, Some(turn));
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn review3_scheduled_send_reopens_for_a_restartable_model_edit() {
    let home = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(T0));
    let driver = Arc::new(
        FakeDriver::new(FakeConfig {
            restart_settings: true,
            ..FakeConfig::default()
        })
        .recording(),
    );
    let kernel = open_with(
        home.path(),
        Arc::clone(&clock),
        DriverRegistry::new().with(driver.clone()),
    )
    .await;
    let target = session(&kernel, home.path()).await;
    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionSettings {
                id: target,
                model: fleet_core::Change::Set("fake-deep".into()),
                reasoning_effort: fleet_core::Change::Keep,
                permission_mode: None,
                speed: None,
                handoff: None,
            },
        )
        .await
        .unwrap();
    let send = schedule(
        &kernel,
        target,
        "deliver after reopening",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(MINUTE);
    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    assert_eq!(driver.resume_refs(target).len(), 2);
    assert_eq!(
        driver.settings_of(target).unwrap().0.as_deref(),
        Some("fake-deep")
    );
    assert_eq!(
        turns_started(&kernel, target).await,
        vec![sent.turn.unwrap()]
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn review3_scheduled_send_reports_stopped_reopen_preflight_as_failed() {
    let home = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(T0));
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, home.path()).await;
    kernel.sessions.stop(target).await.unwrap();
    let mut row = kernel.sessions.get(target).await.unwrap();
    row.native.id = None;
    kernel
        .deps
        .store
        .write(WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    let send = schedule(
        &kernel,
        target,
        "cannot reopen",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(MINUTE);
    let refused = final_record(&kernel, send.id).await;
    assert_eq!(refused.state, ScheduledState::Failed, "{refused:?}");
    assert_eq!(refused.error.unwrap().code, "unsupported");
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    kernel.shutdown().await;
}

#[tokio::test]
async fn review3_actor_closed_before_enqueue_is_definitely_unsent() {
    let home = tempfile::tempdir().unwrap();
    let kernel = open(home.path(), ManualClock::new(T0)).await;
    let target = session(&kernel, home.path()).await;
    let sessions = Arc::clone(&kernel.sessions);
    let guard: fleet_daemon::reach::SendGuard = Arc::new(move || {
        let sessions = Arc::clone(&sessions);
        Box::pin(async move { sessions.stop(target).await })
    });
    let refusal = kernel
        .sessions
        .send_turn_scheduled(
            &RequestCtx::internal(),
            target,
            TurnInput::text("cannot reach the actor"),
            &SendOptions::default(),
            fleet_core::event::Provenance::Human,
            TurnId::new(),
            Some(guard),
        )
        .await
        .unwrap_err();
    assert!(refusal.not_sent, "{refusal:?}");
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    kernel.shutdown().await;
}

#[tokio::test]
async fn review3_receipt_retries_leave_delivery_slots_free_and_stop() {
    let home = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(T0));
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let due = Timestamp(T0.0 + 60_000);
    let mut blocked = Vec::new();
    for _ in 0..8 {
        let target = session(&kernel, home.path()).await;
        blocked.push(schedule(&kernel, target, "!wait", SendOptions::default(), due).await);
    }
    let healthy = session(&kernel, home.path()).await;
    let sqlite = rusqlite::Connection::open(Paths::new(home.path()).db).unwrap();
    sqlite.busy_timeout(Duration::from_secs(5)).unwrap();
    sqlite
        .execute_batch(&format!(
            "CREATE TRIGGER reject_acceptance BEFORE INSERT ON turns
         WHEN hex(NEW.session_id) <> upper('{}')
         BEGIN SELECT RAISE(ABORT, 'synthetic receipt failure'); END;",
            healthy.as_uuid().simple(),
        ))
        .unwrap();
    clock.advance(MINUTE);
    for send in &blocked {
        wait_for("pending accepted receipt", || async {
            kernel
                .scheduled
                .get(send.id)
                .await
                .unwrap()
                .error
                .is_some_and(|error| error.code == "accepted_turn_pending")
                .then_some(())
        })
        .await;
    }
    let send = schedule(
        &kernel,
        healthy,
        "unrelated delivery",
        SendOptions::default(),
        Timestamp(due.0 + 60_000),
    )
    .await;
    clock.advance(MINUTE);
    let sent = tokio::time::timeout(Duration::from_secs(5), final_record(&kernel, send.id))
        .await
        .expect("all eight receipt writers must release their delivery permits");
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    wait_for_within(
        "receipt retry budgets to expire",
        Duration::from_secs(40),
        || async { (!kernel.scheduled.has_open()).then_some(()) },
    )
    .await;
    for send in blocked {
        let known = kernel.scheduled.get(send.id).await.unwrap();
        assert_eq!(known.state, ScheduledState::Sending);
        assert_eq!(known.error.unwrap().code, "accepted_turn_pending");
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn review3_retired_accepted_turn_stays_known_across_restart() {
    let home = tempfile::tempdir().unwrap();
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, home.path()).await;
    let send = schedule(
        &kernel,
        target,
        "!wait",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    let sqlite = rusqlite::Connection::open(Paths::new(home.path()).db).unwrap();
    sqlite.busy_timeout(Duration::from_secs(5)).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_acceptance BEFORE INSERT ON turns
             BEGIN SELECT RAISE(ABORT, 'synthetic receipt failure'); END;",
        )
        .unwrap();
    clock.advance(MINUTE);
    let turn = wait_for("pending accepted receipt", || async {
        let row = kernel.scheduled.get(send.id).await.unwrap();
        row.error
            .is_some_and(|error| error.code == "accepted_turn_pending")
            .then(|| row.turn.unwrap())
    })
    .await;
    kernel.sessions.stop(target).await.unwrap();
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    sqlite
        .execute(
            "INSERT INTO session_dispatch_repairs
             (session_id, turn_id, generation, attempt, local_uid, repaired_ms, prior_state,
              prior_native_started, prior_write_failed, prior_transcript_complete, parked)
             VALUES (?1, ?2, zeroblob(16), zeroblob(16), 1, 0, 'parked', 0, 1, 0, 0)",
            [target.as_bytes().as_slice(), turn.as_bytes().as_slice()],
        )
        .unwrap();
    sqlite
        .execute_batch("DROP TRIGGER reject_acceptance")
        .unwrap();
    wait_for("retired receipt writer to exit", || async {
        (!kernel.scheduled.has_open()).then_some(())
    })
    .await;
    let known = kernel.scheduled.get(send.id).await.unwrap();
    assert_eq!(known.state, ScheduledState::Sending);
    assert_eq!(known.turn, Some(turn));
    assert_eq!(known.error.unwrap().code, "accepted_turn_pending");
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open(home.path(), clock).await;
    let known = kernel.scheduled.get(send.id).await.unwrap();
    assert_eq!(known.state, ScheduledState::Sending);
    assert_eq!(known.turn, Some(turn));
    assert_eq!(known.error.unwrap().code, "accepted_turn_pending");
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    assert!(!kernel.scheduled.has_open());
    kernel.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn review3_forced_removal_during_reopen_does_not_erase_acceptance() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let null = if cfg!(windows) { "nul" } else { "/dev/null" };
    let hooks = if cfg!(windows) {
        "core.hooksPath=nul"
    } else {
        "core.hooksPath=/dev/null"
    };
    for args in [
        &["init", "-q", "-b", "main"][..],
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "seed",
            "--allow-empty",
        ],
    ] {
        let mut cmd = std::process::Command::new("git");
        for k in [
            "GIT_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_COMMON_DIR",
            "GIT_PREFIX",
            "GIT_NAMESPACE",
            "GIT_OBJECT_DIRECTORY",
            "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        ] {
            cmd.env_remove(k);
        }
        assert!(
            cmd.args(["-c", "commit.gpgsign=false", "-c", hooks])
                .args(args)
                .current_dir(repo.path())
                .env("GIT_CONFIG_GLOBAL", null)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .status()
                .unwrap()
                .success()
        );
    }
    let clock = Arc::new(ManualClock::new(T0));
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let ctx = RequestCtx::internal();
    let project = kernel
        .projects
        .add(
            &ctx,
            None,
            fleet_core::model::ProjectSource::Local {
                path: repo.path().into(),
            },
            None,
        )
        .await
        .unwrap();
    let entry = kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await
        .unwrap();
    let target = session(&kernel, &entry.worktree.path).await;
    kernel.sessions.park(target).await.unwrap();
    let (dispatching, dispatch) = kernel.sessions.dispatch_pause().arm(target);
    let send = schedule(
        &kernel,
        target,
        "!wait",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(MINUTE);
    tokio::time::timeout(Duration::from_secs(5), dispatching)
        .await
        .unwrap()
        .unwrap();
    let removal = kernel.sessions.stop_in_worktree(entry.worktree.id, None);
    tokio::pin!(removal);
    assert!(futures::poll!(&mut removal).is_pending());
    dispatch.send(()).unwrap();
    removal.await.unwrap();
    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    assert_eq!(
        turns_started(&kernel, target).await,
        vec![sent.turn.unwrap()]
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn accepted_scheduled_send_retries_only_the_durable_receipt() {
    let home = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(T0));
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, home.path()).await;
    let due = Timestamp(T0.0 + 60_000);
    let send = schedule(&kernel, target, "!wait", SendOptions::default(), due).await;
    let sqlite = rusqlite::Connection::open(Paths::new(home.path()).db).unwrap();
    sqlite.busy_timeout(Duration::from_secs(5)).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_acceptance BEFORE INSERT ON turns
         BEGIN SELECT RAISE(ABORT, 'synthetic accepted-turn write failure'); END;",
        )
        .unwrap();
    clock.advance(MINUTE);
    let pending = wait_for("the accepted send's pending receipt", || async {
        let row = kernel.scheduled.get(send.id).await.unwrap();
        assert!(
            !row.state.is_terminal(),
            "delivery cannot be undone: {row:?}"
        );
        row.error
            .as_ref()
            .is_some_and(|error| error.code == "accepted_turn_pending")
            .then_some(row)
    })
    .await;
    assert_eq!(pending.state, ScheduledState::Sending);
    let turn = pending.turn.unwrap();
    assert_eq!(
        kernel
            .scheduled
            .update(
                send.id,
                ScheduledUpdate {
                    due_at: Some(Timestamp(due.0 + 1_000)),
                    text: None,
                    expected_revision: Some(pending.revision),
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        kernel.scheduled.cancel(send.id).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    sqlite
        .execute_batch("DROP TRIGGER reject_acceptance")
        .unwrap();
    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    assert_eq!(sent.turn, Some(turn));
    assert_eq!(turns_started(&kernel, target).await, vec![turn]);
    kernel.shutdown().await;
}

async fn turns_started(kernel: &Kernel, session: SessionId) -> Vec<TurnId> {
    kernel
        .deps
        .store
        .read(move |conn| {
            let mut stmt = conn
                .prepare("SELECT turn_id FROM turns WHERE session_id = ?1 ORDER BY started_at")?;
            let rows = stmt.query_map([session.as_bytes().as_slice()], |row| {
                row.get::<_, Vec<u8>>(0)
            })?;
            let mut out = Vec::new();
            for row in rows {
                let bytes: [u8; 16] = row?.try_into().expect("16-byte id");
                out.push(TurnId::from_uuid(uuid::Uuid::from_bytes(bytes)));
            }
            Ok(out)
        })
        .await
        .unwrap()
}

async fn create_endpoint(kernel: &Kernel) -> fleet_core::EndpointId {
    let id = fleet_core::EndpointId::new();
    let profile = EndpointProfile {
        id,
        name: format!("scheduler-{id}").into(),
        api: EndpointApi::Anthropic,
        base_url: "http://127.0.0.1:1".into(),
        auth: EndpointAuth::None,
        headers: BTreeMap::new(),
        model_map: BTreeMap::new(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Gateway,
    };
    kernel
        .deps
        .endpoints
        .put(profile.clone())
        .await
        .expect("endpoint profile stores");
    id
}

async fn set_endpoint(kernel: &Kernel, session: SessionId, endpoint: fleet_core::EndpointId) {
    kernel
        .sessions
        .update_endpoint(session, Some(endpoint))
        .await
        .expect("session endpoint updates");
}

fn with_usage_stop(
    mut row: fleet_core::model::Session,
    at: Timestamp,
    resets_at: Option<i64>,
    kind: UsageLimitKind,
) -> fleet_core::model::Session {
    row.interrupted = Some(Box::new(Interruption {
        at,
        cause: InterruptionCause::UsageLimit,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: Some(UsageLimitStop {
            resets_at,
            kind,
            endpoint: row.endpoint,
            short_retry: false,
        }),
    }));
    row
}

fn seeded_usage_send(
    row: &fleet_core::model::Session,
    due_at: Timestamp,
    stop_at: Timestamp,
    attempt: u32,
    text: &str,
) -> ScheduledSend {
    ScheduledSend {
        id: ScheduledSendId::new(),
        session: row.id,
        project: row.project_id,
        input: TurnInput::text(text),
        options: SendOptions {
            if_state: Some(vec![SessionStateKind::Idle, SessionStateKind::Parked]),
            steer: false,
        },
        due_at,
        every_s: None,
        last_occurrence: None,
        created_by: ScheduledBy::UsageLimit {
            attempt,
            resets_at: None,
            limit_kind: UsageLimitKind::Unknown,
            stop_at: Some(stop_at),
        },
        state: ScheduledState::Pending,
        turn: None,
        error: None,
        created_at: T0,
        updated_at: T0,
        revision: 0,
        by_person: false,
        client: None,
        creator: None,
    }
}

fn seeded_client_send(row: &fleet_core::model::Session, due_at: Timestamp) -> ScheduledSend {
    ScheduledSend {
        id: ScheduledSendId::new(),
        session: row.id,
        project: row.project_id,
        input: TurnInput::text("scheduled filler"),
        options: SendOptions::default(),
        due_at,
        every_s: None,
        last_occurrence: None,
        created_by: ScheduledBy::Client {
            client: "test".into(),
        },
        state: ScheduledState::Pending,
        turn: None,
        error: None,
        created_at: T0,
        updated_at: T0,
        revision: 0,
        by_person: false,
        client: None,
        creator: None,
    }
}

fn usage_stagger(session: SessionId, span_ms: i64) -> i64 {
    let hash = session.as_bytes().iter().fold(0_u64, |hash, byte| {
        hash.wrapping_mul(31).wrapping_add(u64::from(*byte))
    });
    i64::try_from(hash % u64::try_from(span_ms).unwrap()).unwrap()
}

async fn seed_scheduled_rows(
    home: &Path,
    sessions: Vec<fleet_core::model::Session>,
    sends: Vec<ScheduledSend>,
) {
    let store = Store::open(Paths::new(home).db, StoreConfig::default()).expect("store opens");
    for row in sessions {
        store
            .write(WriteCmd::UpsertSession(row))
            .await
            .expect("session seeds");
    }
    for send in sends {
        store
            .write(WriteCmd::PutScheduledSend(Box::new(send)))
            .await
            .expect("scheduled send seeds");
    }
    store.flush().await.expect("seed writes flush");
}

fn fail_scheduled_due_write(
    home: &Path,
    id: ScheduledSendId,
    due: Timestamp,
) -> rusqlite::Connection {
    use std::fmt::Write as _;

    let mut id_hex = String::new();
    for byte in id.as_bytes() {
        write!(id_hex, "{byte:02x}").unwrap();
    }
    let conn = rusqlite::Connection::open(Paths::new(home).db).unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE scheduled_test_failures (due_at INTEGER NOT NULL);
         CREATE TRIGGER fail_scheduled_due BEFORE UPDATE ON scheduled_sends
         WHEN NEW.id = X'{id_hex}' AND NEW.due_at = {} BEGIN
           INSERT INTO scheduled_test_failures VALUES (NEW.due_at);
           SELECT RAISE(FAIL, 'injected scheduled-send write failure');
         END;",
        due.0
    ))
    .unwrap();
    conn
}

async fn failed_scheduled_due(kernel: &Kernel) -> Timestamp {
    wait_for("the injected scheduled-send write failure", || async {
        kernel
            .deps
            .store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT (SELECT due_at FROM scheduled_test_failures ORDER BY rowid LIMIT 1)",
                    [],
                    |row| row.get::<_, Option<i64>>(0),
                )?)
            })
            .await
            .unwrap()
            .map(Timestamp)
    })
    .await
}

/// Only the verified person's send is `by_person`, with the interface they
/// used, recorded when it is scheduled: the daemon's own request (the same
/// person-level authority) is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fires_on_time_with_the_turn_its_record_names() {
    use fleet_core::scheduled::ScheduledClient;
    let mut person = caller_ctx(Caller::Person);
    person.client.kind = fleet_protocol::handshake::ClientKind::Cli;
    fires_on_time_as(RequestCtx::internal(), false, None).await;
    fires_on_time_as(person, true, Some(ScheduledClient::Cli)).await;
}

async fn fires_on_time_as(
    ctx: RequestCtx,
    by_person: bool,
    client: Option<fleet_core::scheduled::ScheduledClient>,
) {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let mut sub = subscribe(&kernel);
    let send = kernel
        .scheduled
        .schedule(
            &ctx,
            id,
            TurnInput::text("later"),
            SendOptions::default(),
            Timestamp(T0.0 + 60_000),
            None,
        )
        .await
        .expect("schedule");
    assert_eq!(send.state, ScheduledState::Pending);
    assert_eq!(
        send.created_by,
        ScheduledBy::Client {
            client: ctx.client.name.clone()
        }
    );
    assert_eq!((send.by_person, send.client), (by_person, client));

    // Not before its time: the timer runs on the manual clock.
    clock.advance(Duration::from_secs(59));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        kernel.scheduled.get(send.id).await.unwrap().state,
        ScheduledState::Pending
    );
    assert_eq!(turns_started(&kernel, id).await, []);

    let mut live = subscribe(&kernel);
    clock.advance(Duration::from_secs(1));
    let (states, chosen) = states_until_final(&mut sub, send.id).await;
    assert_eq!(
        states,
        [
            ScheduledState::Pending,
            ScheduledState::Sending,
            ScheduledState::Sent
        ]
    );
    let sent = final_record(&kernel, send.id).await;
    let turn = sent.turn.expect("the sent record names its turn");
    assert_eq!(
        chosen,
        Some(turn),
        "the turn chosen before delivery started"
    );
    crate::wait::turn_ended(&kernel, id, turn).await;
    assert_eq!(turns_started(&kernel, id).await, [turn]);
    // The person scheduled it: recorded as their words, in its turn.
    let records = crate::send_records::wait_sent(&kernel.deps.store, id, |s| !s.is_empty()).await;
    assert_eq!(
        crate::send_records::parts(&records),
        [(fleet_core::handoff::InputOrigin::Person, Some("later"))]
    );
    assert_eq!(records[0].turn, turn);
    // Sent from a schedule: on the record, live and on the page.
    let scheduled = Some(fleet_core::source::SentSource::of(
        fleet_core::source::MessageSource::Scheduled { by_person, client },
    ));
    assert_eq!(records[0].source, scheduled, "send record");
    let echo = records[0].echo;
    let upserted = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(Delivery::Event(e)) = live.next().await
                && let EventBody::Session { event, .. } = &*e.body
                && let fleet_core::event::EventKind::ItemUpserted { item } = &event.kind
                && item.id == echo
            {
                return item.source.clone();
            }
        }
    })
    .await
    .expect("the user item's live upsert");
    assert_eq!(upserted, scheduled, "live upsert");
    let page = kernel
        .sessions
        .transcript(
            id,
            fleet_protocol::page::PageRequest {
                limit: 500,
                after: None,
            },
        )
        .await
        .unwrap();
    let paged = page
        .items
        .into_iter()
        .find(|i| i.id == echo)
        .map(|i| i.source);
    assert_eq!(paged, Some(scheduled), "transcript page");
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_due_while_the_daemon_was_down_fires_once_after_restart() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let send = schedule(
        &kernel,
        id,
        "later",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    kernel.shutdown().await;
    drop(kernel);

    // A crash left another record mid-send: it must not be sent again.
    let left = ScheduledSend {
        id: ScheduledSendId::new(),
        state: ScheduledState::Sending,
        turn: Some(TurnId::new()),
        ..send.clone()
    };
    // A row written by an older fleetd has no `creator` field. The default
    // decoder must keep it deliverable with the old, unguarded behavior.
    let legacy = ScheduledSend {
        id: ScheduledSendId::new(),
        due_at: Timestamp(T0.0 + 120_000),
        creator: None,
        ..send.clone()
    };
    {
        let store = Store::open(Paths::new(home.path()).db, StoreConfig::default()).unwrap();
        store
            .write(WriteCmd::PutScheduledSend(Box::new(left.clone())))
            .await
            .unwrap();
        store
            .write(WriteCmd::PutScheduledSend(Box::new(legacy.clone())))
            .await
            .unwrap();
        let id = legacy.id;
        let json = store
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT data FROM scheduled_sends WHERE id = ?1",
                    [id.as_bytes().as_slice()],
                    |row| row.get::<_, String>(0),
                )?)
            })
            .await
            .unwrap();
        assert!(
            serde_json::from_str::<serde_json::Value>(&json)
                .unwrap()
                .get("creator")
                .is_none(),
            "legacy row has no creator field"
        );
        store.flush().await.unwrap();
    }

    clock.advance(5 * MINUTE);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let interrupted = kernel.scheduled.get(left.id).await.unwrap();
    assert_eq!(interrupted.state, ScheduledState::OutcomeUnknown);
    assert_eq!(interrupted.error.unwrap().code, "interrupted");

    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    let turn = sent.turn.unwrap();
    crate::wait::turn_ended(&kernel, id, turn).await;
    // The legacy row may have been deferred while the first row owned the
    // session's delivery slot.
    clock.advance(Duration::from_millis(1_100));
    let legacy_sent = final_record(&kernel, legacy.id).await;
    assert_eq!(
        legacy_sent.state,
        ScheduledState::Sent,
        "{:?}",
        legacy_sent.error
    );
    assert!(legacy_sent.creator.is_none());
    let legacy_turn = legacy_sent.turn.expect("legacy row's turn");
    crate::wait::turn_ended(&kernel, id, legacy_turn).await;
    let started = turns_started(&kernel, id).await;
    assert_eq!(started.len(), 2, "both rows delivered exactly once");
    assert!(started.contains(&turn));
    assert!(started.contains(&legacy_turn));
    // A legacy row names no creator: its text is not taken for the person's.
    let records = crate::send_records::wait_sent(&kernel.deps.store, id, |s| {
        s.iter().any(|r| r.turn == legacy_turn)
    })
    .await;
    let legacy_record: Vec<_> = records
        .into_iter()
        .filter(|r| r.turn == legacy_turn)
        .collect();
    assert_eq!(
        crate::send_records::parts(&legacy_record),
        [(fleet_core::handoff::InputOrigin::Fleet, None)]
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_and_update_racing_the_fire_have_one_winner() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;

    for round in 0..10_i64 {
        let due = Timestamp(clock_now(&clock) + 1_000);
        let send = schedule(&kernel, id, "race", SendOptions::default(), due).await;
        let racer = {
            let kernel = Arc::clone(&kernel);
            tokio::spawn(async move {
                if round % 2 == 0 {
                    kernel.scheduled.cancel(send.id).await
                } else {
                    kernel
                        .scheduled
                        .update(
                            send.id,
                            ScheduledUpdate {
                                text: Some("changed".into()),
                                ..ScheduledUpdate::default()
                            },
                        )
                        .await
                }
            })
        };
        clock.advance(Duration::from_secs(2));
        let raced = racer.await.unwrap();
        let end = match &raced {
            // An update that won leaves it pending, now overdue: it fires.
            Ok(r) if r.state == ScheduledState::Pending => final_record(&kernel, send.id).await,
            Ok(r) => r.clone(),
            Err(e) => {
                assert_eq!(e.code, ErrorCode::Conflict, "{e:?}");
                final_record(&kernel, send.id).await
            }
        };
        match (&raced, end.state) {
            (Ok(r), ScheduledState::Cancelled) if r.state == ScheduledState::Cancelled => {
                assert!(end.turn.is_none());
            }
            (Ok(_), ScheduledState::Sent) => assert_eq!(end.text(), "changed"),
            (Err(_), ScheduledState::Sent) => assert_eq!(end.text(), "race"),
            other => panic!("round {round}: unexpected outcome {other:?}"),
        }
        if let Some(turn) = end.turn {
            crate::wait::turn_ended(&kernel, id, turn).await;
        }
        // A final record refuses both.
        assert_eq!(
            kernel.scheduled.cancel(send.id).await.unwrap_err().code,
            ErrorCode::Conflict
        );
    }
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_revision_or_a_past_time_is_refused() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let send = schedule(
        &kernel,
        id,
        "later",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    let moved = kernel
        .scheduled
        .update(
            send.id,
            ScheduledUpdate {
                due_at: Some(Timestamp(T0.0 + 120_000)),
                expected_revision: Some(send.revision),
                ..ScheduledUpdate::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(moved.revision, send.revision + 1);
    let stale = kernel
        .scheduled
        .update(
            send.id,
            ScheduledUpdate {
                text: Some("x".into()),
                expected_revision: Some(send.revision),
                ..ScheduledUpdate::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(stale.code, ErrorCode::Conflict);
    let past = kernel
        .scheduled
        .schedule(
            &RequestCtx::internal(),
            id,
            TurnInput::text("x"),
            SendOptions::default(),
            T0,
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(past.code, ErrorCode::InvalidRequest);
    // A staged upload is swept after a day, so it cannot wait for a due
    // time, however its path is written.
    let staged_dir = Paths::new(home.path())
        .attachments
        .join(id.to_string())
        .join("staged");
    std::fs::create_dir_all(&staged_dir).unwrap();
    std::fs::write(staged_dir.join("shot.png"), b"png").unwrap();
    std::fs::create_dir_all(home.path().join("elsewhere")).unwrap();
    let mut staged = TurnInput::text("see attached");
    staged
        .attachments
        .push(fleet_core::attachment::AttachmentRequest {
            path: home
                .path()
                .join("elsewhere/../attachments")
                .join(id.to_string())
                .join("staged/shot.png"),
            name: None,
        });
    let refused = kernel
        .scheduled
        .schedule(
            &RequestCtx::internal(),
            id,
            staged,
            SendOptions::default(),
            Timestamp(T0.0 + 60_000),
            None,
        )
        .await
        .unwrap_err();
    let expected = if cfg!(windows) {
        ErrorCode::Unsupported
    } else {
        ErrorCode::InvalidRequest
    };
    assert_eq!(refused.code, expected, "{refused:?}");
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn if_state_is_checked_when_it_fires() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let only_parked = SendOptions {
        if_state: Some(vec![SessionStateKind::Parked]),
        steer: false,
    };
    let send = schedule(&kernel, id, "later", only_parked, Timestamp(T0.0 + 60_000)).await;
    clock.advance(2 * MINUTE);
    let failed = final_record(&kernel, send.id).await;
    assert_eq!(failed.state, ScheduledState::Failed);
    assert_eq!(failed.error.unwrap().code, "state_mismatch");
    assert!(
        turns_started(&kernel, id).await.is_empty(),
        "nothing was sent"
    );

    // A parked session that matches is resumed with the record's turn id.
    kernel.sessions.park(id).await.unwrap();
    let only_parked = SendOptions {
        if_state: Some(vec![SessionStateKind::Parked]),
        steer: false,
    };
    let due = Timestamp(clock_now(&clock) + 60_000);
    let mut sub = subscribe(&kernel);
    let send = schedule(&kernel, id, "resume", only_parked, due).await;
    clock.advance(2 * MINUTE);
    let (_, chosen) = states_until_final(&mut sub, send.id).await;
    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{:?}", sent.error);
    let turn = sent.turn.unwrap();
    assert_eq!(
        chosen,
        Some(turn),
        "a resumed session starts the chosen turn"
    );
    crate::wait::turn_ended(&kernel, id, turn).await;
    assert_eq!(turns_started(&kernel, id).await, [turn]);
    kernel.shutdown().await;
}

fn clock_now(clock: &ManualClock) -> i64 {
    fleet_daemon::scheduled::Clock::now(clock).as_millis()
}

/// The fake harness, except that its open number `gate_at` (counting from 0:
/// the creates come first) waits for `release`: that session stays `Opening`
/// (starting, holding its admission slot) for as long as the test needs. (A
/// session parked before its first turn reopens fresh, without a resume spec,
/// so the gate counts opens, not resumes.)
#[derive(Default)]
struct GatedResume {
    gate_at: usize,
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    opens: std::sync::atomic::AtomicUsize,
}

impl GatedResume {
    fn at(gate_at: usize) -> Arc<Self> {
        Arc::new(Self {
            gate_at,
            ..Self::default()
        })
    }
}

#[async_trait::async_trait]
impl fleet_harness::HarnessDriver for GatedResume {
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
        if self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == self.gate_at {
            self.started.notify_one();
            self.release.notified().await;
        }
        fleet_harness::HarnessDriver::open(&FakeDriver::default(), spec, sink).await
    }
}

/// Parks `id`, then starts resuming it on a task: the resume waits in the
/// gated driver, so the session is `Opening` once this returns.
async fn hold_opening(
    kernel: &Arc<Kernel>,
    driver: &GatedResume,
    id: SessionId,
) -> tokio::task::JoinHandle<()> {
    kernel.sessions.park(id).await.unwrap();
    let k = Arc::clone(kernel);
    let resuming = tokio::spawn(async move {
        let _ = k
            .sessions
            .resume(
                &RequestCtx::internal(),
                id,
                fleet_protocol::StopScope::Session,
            )
            .await;
    });
    tokio::time::timeout(Duration::from_secs(30), driver.started.notified())
        .await
        .expect("the resume reached the gated driver");
    resuming
}

async fn wait_sending(kernel: &Kernel, id: ScheduledSendId) {
    wait_for("the send to start sending", || async {
        (kernel.scheduled.get(id).await.unwrap().state == ScheduledState::Sending).then_some(())
    })
    .await;
}

fn gated(driver: &Arc<GatedResume>) -> DriverRegistry {
    DriverRegistry::new().with(Arc::clone(driver) as Arc<dyn fleet_harness::HarnessDriver>)
}

// Uses the Unix-only endpoints test recorder module.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduled_compact_steers_keep_preflight_and_compaction_paths_separate() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let release = Arc::new(tokio::sync::Notify::new());
    let driver = FakeDriver::new(FakeConfig {
        preflight_compact: true,
        steer: true,
        ..FakeConfig::default()
    });
    let kernel = open_with(
        home.path(),
        Arc::clone(&clock),
        crate::endpoints::compaction_gated_fake(driver, Arc::clone(&release)),
    )
    .await;
    let id = session(&kernel, cwd.path()).await;
    let first = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), id, TurnInput::text("!wait"))
        .await
        .expect("first turn starts");

    // A scheduled raw /compact steer on the ordinary delivery path is not
    // locally refused. It reaches the active turn as it did before preflight.
    let delivered = schedule(
        &kernel,
        id,
        "/compact",
        SendOptions {
            if_state: None,
            steer: true,
        },
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(2 * MINUTE);
    let delivered = final_record(&kernel, delivered.id).await;
    assert_eq!(
        delivered.state,
        ScheduledState::Sent,
        "{:?}",
        delivered.error
    );
    assert_eq!(delivered.turn, Some(first));

    crate::wait::turn_ended(&kernel, id, first).await;

    let compact = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::CompactSession {
                id,
                instructions: None,
                confirm: false,
                observe: false,
            },
        )
        .await
        .expect("compaction starts");
    let ResponseBody::CompactStarted {
        turn: compact_turn,
        queued,
        ..
    } = compact
    else {
        panic!("unexpected response: {compact:?}");
    };
    assert!(!queued);

    let send = schedule(
        &kernel,
        id,
        "/compact",
        SendOptions {
            if_state: None,
            steer: true,
        },
        Timestamp(T0.0 + 180_000),
    )
    .await;
    clock.advance(2 * MINUTE);
    let refused = final_record(&kernel, send.id).await;
    assert_eq!(refused.state, ScheduledState::Failed, "{:?}", refused.error);
    let error = refused.error.expect("the compacting steer is refused");
    assert_eq!(error.code, "conflict", "{error:?}");
    assert!(error.message.contains("compacting"), "{error:?}");

    release.notify_one();
    crate::wait::turn_ended(&kernel, id, compact_turn).await;
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sends_due_while_their_session_resumes_wait_in_line_and_go_one_by_one() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let driver = GatedResume::at(1);
    let kernel = open_with(home.path(), Arc::clone(&clock), gated(&driver)).await;
    let id = session(&kernel, cwd.path()).await;
    let resuming = hold_opening(&kernel, &driver, id).await;

    // Two plain sends and a steer, all due together while the session resumes.
    let due = Timestamp(T0.0 + 60_000);
    let steer = SendOptions {
        if_state: None,
        steer: true,
    };
    let sends = [
        schedule(&kernel, id, "first", SendOptions::default(), due).await,
        schedule(&kernel, id, "second", SendOptions::default(), due).await,
        schedule(&kernel, id, "third", steer, due).await,
    ];
    clock.advance(2 * MINUTE);
    // They wait in line (no slot) while it resumes, the steer too.
    tokio::time::sleep(Duration::from_millis(300)).await;
    for send in &sends {
        assert_eq!(
            kernel.scheduled.get(send.id).await.unwrap().state,
            ScheduledState::Pending
        );
    }
    driver.release.notify_one();
    tokio::time::timeout(Duration::from_secs(30), resuming)
        .await
        .expect("the resume finished")
        .unwrap();

    // Each looks again a second later: one is sent at a time, never refused
    // (the steer starts a turn, or joins the one running).
    let mut turns = Vec::new();
    for send in &sends {
        let sent = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let s = kernel.scheduled.get(send.id).await.unwrap();
                if s.state.is_terminal() {
                    return s;
                }
                if s.state == ScheduledState::Pending {
                    clock.advance(Duration::from_millis(1_100));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the next send in line was sent");
        assert_eq!(sent.state, ScheduledState::Sent, "{:?}", sent.error);
        let turn = sent.turn.unwrap();
        crate::wait::turn_ended(&kernel, id, turn).await;
        turns.push(turn);
    }
    // The steer may join the second send's turn if that is still running.
    turns.dedup();
    assert_eq!(turns_started(&kernel, id).await, turns);
    kernel.shutdown().await;
}

// A plain send due while its session runs a long turn waits for the whole
// turn (no two-minute limit) and is sent when it ends; a steer still joins
// the running turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_send_due_during_a_long_turn_waits_for_its_end() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig {
        steer: true,
        ..FakeConfig::default()
    })) as Arc<dyn HarnessDriver>);
    let kernel = open_with(home.path(), Arc::clone(&clock), drivers).await;
    let id = session(&kernel, cwd.path()).await;
    let first = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), id, TurnInput::text("!wait"))
        .await
        .expect("first turn starts");
    let plain = schedule(
        &kernel,
        id,
        "after the turn",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    // 300 s of fake time while the turn runs.
    for _ in 0..300 {
        clock.advance(Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let waiting = kernel.scheduled.get(plain.id).await.unwrap();
    assert_eq!(
        waiting.state,
        ScheduledState::Pending,
        "{:?}",
        waiting.error
    );

    // A steer joins the running turn (and ends its wait).
    let steer = schedule(
        &kernel,
        id,
        "steer",
        SendOptions {
            if_state: None,
            steer: true,
        },
        Timestamp(T0.0 + 360_000),
    )
    .await;
    clock.advance(MINUTE);
    let steered = final_record(&kernel, steer.id).await;
    assert_eq!(steered.state, ScheduledState::Sent, "{:?}", steered.error);
    assert_eq!(steered.turn, Some(first));
    crate::wait::turn_ended(&kernel, id, first).await;

    let sent = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let s = kernel.scheduled.get(plain.id).await.unwrap();
            if s.state.is_terminal() {
                return s;
            }
            clock.advance(Duration::from_secs(1));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the waiting send was sent after the turn");
    assert_eq!(sent.state, ScheduledState::Sent, "{:?}", sent.error);
    assert_ne!(sent.turn, Some(first));
    crate::wait::turn_ended(&kernel, id, sent.turn.unwrap()).await;
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_send_cut_off_by_shutdown_in_admission_fires_once_after_restart() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    // A's resume (the third open) holds the only starting slot.
    let driver = GatedResume::at(2);
    let config = DaemonConfig {
        limits: fleet_daemon::config::Limits {
            max_starting: 1,
            ..fleet_daemon::config::Limits::default()
        }
        .into(),
        ..DaemonConfig::default()
    };
    let kernel = open_configured(home.path(), Arc::clone(&clock), gated(&driver), config).await;
    let a = session(&kernel, cwd.path()).await;
    let b = session(&kernel, cwd.path()).await;
    kernel.sessions.park(b).await.unwrap();
    let resuming = hold_opening(&kernel, &driver, a).await;

    // B is parked, so the send fires and its resume waits for a starting slot.
    let send = schedule(
        &kernel,
        b,
        "later",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(2 * MINUTE);
    wait_sending(&kernel, send.id).await;

    // Shutdown while it waits in admission: nothing reached B. Shutdown
    // returns only once the send has recorded that.
    let k = Arc::clone(&kernel);
    let stopping = tokio::spawn(async move { k.shutdown().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    driver.release.notify_one();
    tokio::time::timeout(Duration::from_secs(60), stopping)
        .await
        .expect("shutdown finished")
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(30), resuming).await;
    let back = kernel.scheduled.get(send.id).await.unwrap();
    assert_eq!(back.state, ScheduledState::Pending);
    assert_eq!((back.turn, back.error), (None, None));
    drop(kernel);

    // The next start sends it once.
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{:?}", sent.error);
    let turn = sent.turn.unwrap();
    crate::wait::turn_ended(&kernel, b, turn).await;
    assert_eq!(turns_started(&kernel, b).await, [turn], "sent exactly once");
    kernel.shutdown().await;
}

// A scheduled send an agent made, due for a parked session, waits for a
// starting slot. Its creator is narrowed during that wait: when the slot
// frees, the send is refused and no harness is opened for the target, which
// stays parked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_creator_narrowed_while_its_send_waits_for_admission_opens_no_harness() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    // Opens: A (0), B (1), the creator's session (2); A's resume (3) holds
    // the only starting slot.
    let driver = GatedResume::at(3);
    let config = DaemonConfig {
        limits: fleet_daemon::config::Limits {
            max_starting: 1,
            ..fleet_daemon::config::Limits::default()
        }
        .into(),
        ..DaemonConfig::default()
    };
    let kernel = open_configured(home.path(), Arc::clone(&clock), gated(&driver), config).await;
    let a = session(&kernel, cwd.path()).await;
    let b = session(&kernel, cwd.path()).await;
    let creator_session = session(&kernel, cwd.path()).await;
    let creator = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        creator.pid,
        creator.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    kernel.sessions.park(b).await.unwrap();
    let mut sub = subscribe(&kernel);
    let send = request_schedule(
        &kernel,
        &session_ctx(creator_session, creator),
        b,
        "from an agent",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    let resuming = hold_opening(&kernel, &driver, a).await;

    // Due: the guard passes, and B's resume waits for the starting slot.
    clock.advance(2 * MINUTE);
    wait_sending(&kernel, send.id).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    // The creator is narrowed while it waits, then the slot frees.
    kernel
        .deps
        .credentials
        .lower_floor(creator, PermissionMode::Plan);
    driver.release.notify_one();
    let _ = tokio::time::timeout(Duration::from_secs(30), resuming).await;

    let failed = final_record(&kernel, send.id).await;
    assert_eq!(failed.state, ScheduledState::Failed, "{failed:?}");
    assert_eq!(
        failed.error.as_ref().map(|e| e.code.as_str()),
        Some("unauthorized")
    );
    assert_eq!(turns_started(&kernel, b).await, Vec::<TurnId>::new());
    assert_eq!(
        kernel.sessions.get(b).await.unwrap().state,
        fleet_core::model::SessionState::Parked,
        "no harness was opened for the target"
    );
    assert_eq!(
        driver.opens.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "only A's resume opened after the creator's session"
    );
    // The creator is told once, with the reason and the send id.
    let mut notices = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(delivery) = sub.next().await {
            if let Delivery::Event(e) = delivery
                && let EventBody::Session { event, .. } = &*e.body
                && let fleet_core::event::EventKind::Notice { notice } = &event.kind
                && notice.code == "scheduled_send_failed"
            {
                notices.push((event.session, notice.message.clone()));
            }
        }
    })
    .await;
    let reason = failed.error.unwrap().message;
    assert_eq!(
        notices,
        [(
            creator_session,
            format!(
                "Scheduled message {} to {b} was not sent: {reason}. \
                 Look at the scheduled send before you send it again.",
                send.id
            )
        )]
    );
    // Its agent reads the same text in one turn of its own.
    assert_eq!(
        turns_of(&kernel, creator_session).await,
        [notices[0].1.as_str()]
    );
    kernel.shutdown().await;
}

/// The texts of the turns of `session`, when it has some and is idle again.
async fn turns_of(kernel: &Kernel, session: SessionId) -> Vec<String> {
    wait_for("the turns are over", || async {
        let page = fleet_protocol::PageRequest::default();
        let page = kernel.sessions.transcript(session, page).await.unwrap();
        let texts = page.items.into_iter().filter_map(|item| match item.body {
            ItemBody::Message {
                role: Role::User,
                content,
            } => Some(content),
            _ => None,
        });
        let texts = texts.map(|content| {
            let [ContentBlock::Text { text }] = content.as_slice() else {
                panic!("one text: {content:?}");
            };
            text.clone()
        });
        let texts: Vec<_> = texts.collect();
        let row = kernel.sessions.get(session).await.unwrap();
        let idle = row.state == fleet_core::model::SessionState::Idle;
        (idle && !texts.is_empty()).then_some(texts)
    })
    .await
}

/// Two messages of an agent get another text and fail. After an edit of a person
/// the agent hears nothing. After an edit of another session it reads that the
/// message was not sent, and no word of any text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_agent_reads_no_words_of_a_scheduled_send_that_failed() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let other = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let process = current_process();
    let bind = |session| {
        let (pid, start, mode) = (process.pid, process.start_time, PermissionMode::Ask);
        let credentials = &kernel.deps.credentials;
        credentials.bind_process(pid, start, session, mode)
    };
    let _bindings = [bind(creator), bind(other)];
    let agent = session_ctx(creator, process);
    let mut sends = Vec::new();
    for (minute, editor, words) in [
        (1, caller_ctx(Caller::Person), "words of the person"),
        (2, session_ctx(other, process), "words of another session"),
    ] {
        let due = Timestamp(T0.0 + minute * 60_000);
        let send = request_schedule(&kernel, &agent, target, "first words", due).await;
        let edit = RequestBody::UpdateScheduledSend {
            id: send.id,
            due_at: None,
            text: Some(words.into()),
            expected_revision: None,
        };
        kernel.handle(&editor, edit).await.unwrap();
        sends.push(send.id);
    }
    kernel.sessions.stop(target).await.unwrap();
    let mut reason = String::new();
    for (id, hears) in [(sends[0], None), (sends[1], Some(creator))] {
        clock.advance(MINUTE);
        let record = final_record(&kernel, id).await;
        assert_eq!(record.state, ScheduledState::Failed);
        let Some(ScheduledCreator::Session { notify, .. }) = record.creator else {
            panic!("an agent made the send");
        };
        assert_eq!(notify, hears);
        reason = record.error.unwrap().message;
    }
    let line = format!(
        "Scheduled message {} to {target} was not sent: {reason}. \
         Look at the scheduled send before you send it again.",
        sends[1]
    );
    assert_eq!(turns_of(&kernel, creator).await, [line.as_str()]);
    let page = fleet_protocol::PageRequest::default();
    let page = kernel.sessions.transcript(creator, page).await.unwrap();
    let all = format!("{:?}", page.items);
    assert!(!all.contains(&sends[0].to_string()), "{all}");
    for words in [
        "first words",
        "words of the person",
        "words of another session",
    ] {
        assert!(!all.contains(words), "{all}");
    }
    kernel.shutdown().await;
}

/// The pending usage-limit resumes of `session`.
async fn usage_resumes(kernel: &Kernel, session: SessionId) -> Vec<ScheduledSend> {
    kernel
        .scheduled
        .list(
            Some(session),
            Vec::new(),
            fleet_protocol::PageRequest::default(),
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .filter(|s| matches!(s.created_by, ScheduledBy::UsageLimit { .. }))
        .collect()
}

/// Sends `text` the way the scheduler's hit path sees a person's turn that
/// is not a client request (no supersede), and waits for its end.
async fn failing_turn(kernel: &Kernel, session: SessionId, text: &str) {
    let turn = kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            session,
            TurnInput::text(text),
            SendOptions::default(),
            None,
        )
        .await
        .expect("send");
    crate::wait::turn_ended(kernel, session, turn).await;
}

pub(super) async fn assert_provider_reset(kernel: &Kernel, id: SessionId, reset: i64) {
    let time = jiff::Timestamp::from_second(reset).unwrap();
    for request in [
        RequestBody::GetSessionDetail { id },
        RequestBody::ListSessions {
            filter: fleet_protocol::SessionFilter::default(),
            page: fleet_protocol::PageRequest::default(),
        },
    ] {
        let response = kernel
            .handle(&RequestCtx::internal(), request)
            .await
            .unwrap();
        let row = match response {
            ResponseBody::SessionDetail(detail) => detail.session,
            ResponseBody::Sessions(page) => {
                page.items.into_iter().find(|row| row.id == id).unwrap()
            }
            _ => panic!("expected a session"),
        };
        let label = row.last_turn.unwrap().outcome.describe();
        assert!(!label.contains("resume"), "{label}");
        assert_eq!(
            label,
            format!(
                "failed: Usage-limit stop detected from assistant text; provider reset at {time}"
            )
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_reset_remains_visible_after_retry_cancellation() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let kernel = open(home.path(), ManualClock::new(T0)).await;
    let id = session(&kernel, cwd.path()).await;
    let reset = T0.0 / 1000 + 3600;
    let marker = "Usage-limit stop detected from assistant text";
    failing_turn(&kernel, id, &format!("!limit 100 {reset}\n!fail {marker}")).await;
    let retry = wait_for("a usage-limit resume", || pending_usage_retry(&kernel, id)).await;
    kernel.scheduled.cancel(retry.id).await.unwrap();
    assert_provider_reset(&kernel, id, reset).await;
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_usage_limit_schedules_one_resume_that_a_person_s_send_cancels() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let resets = T0.0 / 1000 + 3600;

    let marker = "Usage-limit stop detected from assistant text";
    failing_turn(&kernel, id, &format!("!limit 100 {resets}\n!fail {marker}")).await;
    let first = wait_for("a usage-limit resume", || async {
        usage_resumes(&kernel, id).await.into_iter().next()
    })
    .await;
    assert_eq!(first.state, ScheduledState::Pending);
    let row = kernel.sessions.get(id).await.unwrap();
    let stopped_at = row.interrupted.unwrap().at;
    assert_provider_reset(&kernel, id, resets).await;
    let edited = kernel
        .scheduled
        .update(
            first.id,
            ScheduledUpdate {
                due_at: Some(Timestamp(T0.0 + 600_000)),
                text: None,
                expected_revision: Some(first.revision),
            },
        )
        .await
        .unwrap();
    assert_ne!(edited.due_at, first.due_at);
    assert_provider_reset(&kernel, id, resets).await;
    let time = jiff::Timestamp::from_second(resets).unwrap();
    assert_eq!(
        row.last_turn.unwrap().outcome.describe(),
        format!("failed: {marker}; provider reset at {time}")
    );
    kernel.deps.usage_resume.set(Some(false)).await.unwrap();
    assert_provider_reset(&kernel, id, resets).await;
    kernel.deps.usage_resume.set(Some(true)).await.unwrap();
    assert!(matches!(
        &first.created_by,
        ScheduledBy::UsageLimit {
            attempt: actual_attempt,
            resets_at: Some(at),
            stop_at: Some(stop_at),
            ..
        } if *actual_attempt == 1 && *at == resets && *stop_at == stopped_at
    ));
    let known_reset_floor = resets * 1000 + 60_000;
    assert!((known_reset_floor..known_reset_floor + 120_000).contains(&first.due_at.as_millis()));
    assert_eq!(
        first.options.if_state,
        Some(vec![SessionStateKind::Idle, SessionStateKind::Parked])
    );
    assert_eq!(first.text(), fleet_daemon::scheduled::USAGE_RESUME_TEXT);

    // A later independent failure moves the same record onto the first
    // unknown-reset ladder step.
    failing_turn(&kernel, id, &format!("!limit 100\n!fail {marker}")).await;
    let moved = wait_for("the resume moved", || async {
        usage_resumes(&kernel, id)
            .await
            .into_iter()
            .find(|s| s.revision > edited.revision)
    })
    .await;
    assert_eq!(moved.id, first.id, "one resume per session");
    assert!((T0.0 + 5 * 60_000..T0.0 + 5 * 60_000 + 30_000).contains(&moved.due_at.as_millis()));
    assert_eq!(usage_resumes(&kernel, id).await.len(), 1);

    // A person's send through the request path cancels it.
    let response = kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session: id,
                input: TurnInput::text("I'm back"),
                options: SendOptions::default(),
                source_label: None,
            },
        )
        .await
        .expect("send");
    let fleet_protocol::ResponseBody::TurnStarted { turn } = response else {
        panic!("not a turn: {response:?}");
    };
    let cancelled = final_record(&kernel, first.id).await;
    assert_eq!(cancelled.state, ScheduledState::Cancelled);
    assert_eq!(cancelled.error.expect("why").code, "superseded");
    assert!(kernel.sessions.get(id).await.unwrap().interrupted.is_none());
    crate::wait::turn_ended(&kernel, id, turn).await;

    // A send whose own turn hits the limit before the send is done keeps
    // the resume that hit made: only one older than the send is cancelled.
    let before = kernel.scheduled.usage_mark(id);
    failing_turn(&kernel, id, &format!("!limit 100\n!fail {marker}")).await;
    let own = wait_for("the send's own resume", || async {
        usage_resumes(&kernel, id)
            .await
            .into_iter()
            .find(|s| s.state == ScheduledState::Pending)
    })
    .await;
    kernel.scheduled.supersede_usage_resume(id, before).await;
    assert_eq!(
        kernel.scheduled.get(own.id).await.unwrap().state,
        ScheduledState::Pending
    );
    kernel.scheduled.cancel(own.id).await.unwrap();

    // Off: a failure schedules nothing.
    kernel.deps.usage_resume.set(Some(false)).await.unwrap();
    failing_turn(&kernel, id, "!limit 100\n!fail limit").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        usage_resumes(&kernel, id)
            .await
            .iter()
            .all(|s| s.state == ScheduledState::Cancelled),
        "nothing new while off"
    );
    let stopped = kernel.sessions.get(id).await.unwrap().interrupted.unwrap();
    assert_eq!(stopped.cause, InterruptionCause::UsageLimit);
    assert!(stopped.limit.is_some());
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_usage_retries_follow_the_five_minute_ladder_and_hour_cap() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;

    failing_turn(&kernel, id, "!limit 100\n!fail limit").await;
    let mut retry = wait_for("the first unknown usage retry", || async {
        usage_resumes(&kernel, id)
            .await
            .into_iter()
            .find(|send| send.state == ScheduledState::Pending)
    })
    .await;
    let waits = [5_i64, 10, 20, 40, 60, 60, 60];

    for (index, minutes) in waits.into_iter().enumerate() {
        let attempt = u32::try_from(index + 1).unwrap();
        assert!(matches!(
            &retry.created_by,
            ScheduledBy::UsageLimit { attempt: actual, resets_at: None, .. } if *actual == attempt
        ));
        let floor = clock.now().as_millis() + minutes * 60_000;
        assert!(
            (floor..floor + 30_000).contains(&retry.due_at.as_millis()),
            "attempt {attempt} due {:?} must be in [{floor}, {})",
            retry.due_at,
            floor + 30_000
        );

        if index + 1 == waits.len() {
            break;
        }

        let at = Timestamp(clock.now().as_millis() + 60_000);
        retry = kernel
            .scheduled
            .update(
                retry.id,
                ScheduledUpdate {
                    due_at: Some(at),
                    text: Some("!limit 100\n!fail limit".into()),
                    expected_revision: None,
                },
            )
            .await
            .expect("move the usage retry into the test window");
        clock.advance(MINUTE);
        let sent = final_record(&kernel, retry.id).await;
        assert_eq!(sent.state, ScheduledState::Sent);
        crate::wait::turn_ended(&kernel, id, sent.turn.unwrap()).await;
        let next_attempt = attempt + 1;
        retry = wait_for("the next usage retry", || async {
            usage_resumes(&kernel, id).await.into_iter().find(|send| {
                send.state == ScheduledState::Pending
                    && matches!(
                        &send.created_by,
                        ScheduledBy::UsageLimit { attempt, .. } if *attempt == next_attempt
                    )
            })
        })
        .await;
    }

    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retryable_provider_failure_is_tried_five_times_then_stops_with_one_notice() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let mut sub = subscribe(&kernel);

    failing_turn(&kernel, id, "!fail-retry 429").await;
    for (index, seconds) in [60_i64, 120, 300, 600, 600].into_iter().enumerate() {
        let attempt = u32::try_from(index + 1).unwrap();
        let retry = wait_for("the next retry", || async {
            usage_resumes(&kernel, id).await.into_iter().find(|send| {
                send.state == ScheduledState::Pending
                    && matches!(
                        &send.created_by,
                        ScheduledBy::UsageLimit {
                            attempt: actual,
                            resets_at: None,
                            limit_kind: UsageLimitKind::Rate,
                            ..
                        } if *actual == attempt
                    )
            })
        })
        .await;
        let floor = clock.now().as_millis() + seconds * 1000;
        assert!(
            (floor..floor + 30_000).contains(&retry.due_at.as_millis()),
            "try {attempt} due {:?} must be in [{floor}, {})",
            retry.due_at,
            floor + 30_000
        );
        let retry = kernel
            .scheduled
            .update(
                retry.id,
                ScheduledUpdate {
                    due_at: None,
                    text: Some("!fail-retry 429".into()),
                    expected_revision: None,
                },
            )
            .await
            .unwrap();
        let wait = retry.due_at.as_millis() - clock.now().as_millis();
        clock.advance(Duration::from_millis(u64::try_from(wait).unwrap()));
        let sent = final_record(&kernel, retry.id).await;
        assert_eq!(sent.state, ScheduledState::Sent);
        crate::wait::turn_ended(&kernel, id, sent.turn.unwrap()).await;
    }
    let (mut notices, mut quiet) = (0, Duration::from_secs(10));
    while let Ok(Some(Delivery::Event(delivery))) = tokio::time::timeout(quiet, sub.next()).await {
        if let EventBody::Session { event, .. } = &*delivery.body
            && event.session == id
            && let fleet_core::event::EventKind::Notice { notice } = &event.kind
            && notice.code == "retry_exhausted"
        {
            assert_eq!(
                notice.message,
                "The provider kept refusing the turn; there are no more automatic tries."
            );
            notices += 1;
            quiet = Duration::from_millis(500);
        }
    }
    assert_eq!(notices, 1, "one notice after the last try");
    assert!(
        usage_resumes(&kernel, id)
            .await
            .iter()
            .all(|send| send.state != ScheduledState::Pending),
        "no sixth try"
    );
    kernel.shutdown().await;
}

async fn retained_retry_warnings(kernel: &Kernel, id: SessionId) -> usize {
    kernel
        .sessions
        .transcript(id, fleet_protocol::PageRequest::first(100))
        .await
        .unwrap()
        .items
        .iter()
        .filter(|item| {
            matches!(
                &item.body,
                fleet_core::event::ItemBody::Notice(notice)
                    if notice.code == "retry_exhausted"
                        && notice.severity == fleet_core::event::Severity::Warning
            )
        })
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_exhaustion_is_retained_for_the_child_and_parked_parent() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let parent = session(&kernel, cwd.path()).await;
    let child = kernel
        .sessions
        .create_child(
            &RequestCtx::internal(),
            parent,
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                harness: HarnessRef::new(HarnessKind::Fake),
                cwd: Some(cwd.path().to_owned()),
                mcp_servers: None,
                worktree: None,
                model: None,
                reasoning_effort: None,
                speed: None,
                permission_mode: Some(PermissionMode::Ask),
                endpoint: None,
                title: None,
                no_endpoint: false,
                plugins: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .unwrap()
        .id;
    kernel.sessions.park(parent).await.unwrap();
    let mut sub = subscribe(&kernel);
    let text = "!fail-retry 429";
    failing_turn(&kernel, child, text).await;
    for _ in 0..5 {
        let retry = wait_for("the child's next retry", || {
            pending_usage_retry(&kernel, child)
        })
        .await;
        let retry = kernel
            .scheduled
            .update(
                retry.id,
                ScheduledUpdate {
                    due_at: None,
                    text: Some(text.into()),
                    expected_revision: None,
                },
            )
            .await
            .unwrap();
        let delay = retry.due_at.0 - clock.now().0;
        clock.advance(Duration::from_millis(u64::try_from(delay).unwrap()));
        let sent = final_record(&kernel, retry.id).await;
        assert_eq!(sent.state, ScheduledState::Sent);
        crate::wait::turn_ended(&kernel, child, sent.turn.unwrap()).await;
    }

    let (mut child_events, mut parent_events) = (0, 0);
    let mut quiet = Duration::from_secs(10);
    while let Ok(Some(delivery)) = tokio::time::timeout(quiet, sub.next()).await {
        if let Delivery::Event(delivery) = delivery
            && let EventBody::Session { event, .. } = &*delivery.body
            && let EventKind::Notice { notice } = &event.kind
            && notice.code == "retry_exhausted"
        {
            if event.session == child {
                child_events += 1;
                quiet = Duration::from_millis(500);
            } else if event.session == parent {
                parent_events += 1;
            }
        }
    }
    assert_eq!(child_events, 1);
    assert_eq!(
        retained_retry_warnings(&kernel, parent).await,
        1,
        "The parent transcript must keep one retry warning."
    );
    assert_eq!(retained_retry_warnings(&kernel, child).await, 1);
    assert_eq!(parent_events, 1);
    assert_eq!(
        kernel.sessions.get(parent).await.unwrap().state,
        fleet_core::model::SessionState::Parked
    );
    assert_eq!(turns_started(&kernel, parent).await, Vec::<TurnId>::new());
    assert!(pending_usage_retry(&kernel, child).await.is_none());
    kernel.shutdown().await;

    let reopened = open_unstarted(home.path(), clock).await;
    assert_eq!(retained_retry_warnings(&reopened, parent).await, 1);
    assert_eq!(retained_retry_warnings(&reopened, child).await, 1);
    assert!(pending_usage_retry(&reopened, child).await.is_none());
    reopened.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn old_ladder_attempts_do_not_spend_short_tries() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let send = seeded_usage_send(&row, T0, stop_at, 5, "!fail-retry 503");
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], vec![send.clone()]).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let mut sub = subscribe(&kernel);
    kernel.start_scheduled_sends();
    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, id, sent.turn.unwrap()).await;
    let next = tokio::select! {
        send = wait_for("the first short retry", || pending_usage_retry(&kernel, id)) => Some(send),
        () = exhaustion_warning(&mut sub, id) => None,
    };
    assert!(next.is_some(), "The old retry must not use a short try.");
    let retry = next.unwrap();
    assert!(matches!(
        retry.created_by,
        ScheduledBy::UsageLimit {
            attempt: 1,
            resets_at: None,
            limit_kind: UsageLimitKind::Rate,
            ..
        }
    ));
    assert!((60_000..90_000).contains(&(retry.due_at.0 - clock.now().0)));
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_person_can_cancel_a_provider_retry_and_a_400_schedules_none() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;

    failing_turn(&kernel, id, "!fail-retry 429").await;
    let retry = wait_for("the retry", || async {
        usage_resumes(&kernel, id).await.into_iter().next()
    })
    .await;
    let response = kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session: id,
                input: TurnInput::text("I'm back"),
                options: SendOptions::default(),
                source_label: None,
            },
        )
        .await
        .unwrap();
    let fleet_protocol::ResponseBody::TurnStarted { turn } = response else {
        panic!("not a turn: {response:?}");
    };
    let cancelled = final_record(&kernel, retry.id).await;
    assert_eq!(cancelled.state, ScheduledState::Cancelled);
    assert_eq!(cancelled.error.unwrap().code, "superseded");
    crate::wait::turn_ended(&kernel, id, turn).await;

    failing_turn(&kernel, id, "!fail 400").await;
    assert!(kernel.sessions.get(id).await.unwrap().interrupted.is_none());
    assert_eq!(usage_resumes(&kernel, id).await.len(), 1);
    kernel.shutdown().await;
}

#[derive(Default)]
struct InterruptAckFakeDriver {
    inner: FakeDriver,
    ack: Arc<tokio::sync::Notify>,
    finish_after_ack: bool,
}

#[async_trait]
impl HarnessDriver for InterruptAckFakeDriver {
    fn kind(&self) -> HarnessKind {
        self.inner.kind()
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        self.inner.capabilities(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        Ok(Arc::new(InterruptAckFakeSession {
            inner: self.inner.open(spec, sink).await?,
            ack: Arc::clone(&self.ack),
            finish_after_ack: self.finish_after_ack,
        }))
    }
}

#[derive(Debug)]
struct InterruptAckFakeSession {
    inner: Arc<dyn HarnessSession>,
    ack: Arc<tokio::sync::Notify>,
    finish_after_ack: bool,
}

#[async_trait]
impl HarnessSession for InterruptAckFakeSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        if self.finish_after_ack {
            let inner = Arc::clone(&self.inner);
            let ack = Arc::clone(&self.ack);
            tokio::spawn(async move {
                ack.notified().await;
                inner.steer(TurnInput::text("End the turn.")).await.unwrap();
            });
            return Ok(());
        }
        self.inner.steer(TurnInput::text("End the turn.")).await?;
        self.ack.notified().await;
        Ok(())
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    async fn close(
        &self,
        mode: fleet_harness::CloseMode,
    ) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.inner.close(mode).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_interrupt_cancels_a_short_retry_classified_before_ack() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let driver = Arc::new(InterruptAckFakeDriver::default());
    let drivers = DriverRegistry::new().with(driver.clone());
    let kernel = open_with(home.path(), Arc::clone(&clock), drivers).await;
    let id = session(&kernel, cwd.path()).await;
    let turn = kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            id,
            TurnInput::text("!wait\n!fail-retry 429"),
            SendOptions::default(),
            None,
        )
        .await
        .unwrap();
    let interrupt = tokio::spawn({
        let kernel = Arc::clone(&kernel);
        async move { kernel.sessions.interrupt(id).await }
    });
    crate::wait::turn_ended(&kernel, id, turn).await;
    let retry = wait_for("the retry before the interrupt reply", || {
        pending_usage_retry(&kernel, id)
    })
    .await;
    assert!(!interrupt.is_finished());
    driver.ack.notify_one();
    interrupt.await.unwrap().unwrap();

    let delay = retry.due_at.0 - clock.now().0;
    clock.advance(Duration::from_millis(u64::try_from(delay).unwrap() + 1));
    assert_eq!(
        final_record(&kernel, retry.id).await.state,
        ScheduledState::Cancelled,
        "An accepted interrupt must cancel the short retry."
    );
    assert_eq!(turns_started(&kernel, id).await, [turn]);
    kernel.shutdown().await;

    let reopened = open_unstarted(home.path(), clock).await;
    assert!(pending_usage_retry(&reopened, id).await.is_none());
    reopened.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_interrupt_before_failure_leaves_no_short_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let driver = Arc::new(InterruptAckFakeDriver {
        finish_after_ack: true,
        ..InterruptAckFakeDriver::default()
    });
    let drivers = DriverRegistry::new().with(driver.clone());
    let kernel = open_with(home.path(), Arc::clone(&clock), drivers).await;
    let id = session(&kernel, cwd.path()).await;
    let turn = kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            id,
            TurnInput::text("!wait\n!fail-retry 429"),
            SendOptions::default(),
            None,
        )
        .await
        .unwrap();
    kernel.sessions.interrupt(id).await.unwrap();
    driver.ack.notify_one();
    crate::wait::turn_ended(&kernel, id, turn).await;
    let outcome = kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, id, turn))
        .await
        .unwrap()
        .unwrap()
        .outcome;
    assert!(matches!(
        outcome,
        Some(fleet_core::event::TurnOutcome::Failed {
            retryable: true,
            ..
        })
    ));
    assert!(kernel.sessions.get(id).await.unwrap().interrupted.is_none());
    clock.advance(MINUTE * 2);
    assert!(pending_usage_retry(&kernel, id).await.is_none());
    assert_eq!(turns_started(&kernel, id).await, [turn]);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_429_limit_takes_the_short_retry_ladder() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;

    failing_turn(&kernel, id, "!limit 100\n!fail-retry 429").await;
    let retry = wait_for("the retry", || async {
        usage_resumes(&kernel, id).await.into_iter().next()
    })
    .await;
    let floor = T0.0 + 60_000;
    assert!(
        (floor..floor + 30_000).contains(&retry.due_at.as_millis()),
        "due {:?} must be in [{floor}, {})",
        retry.due_at,
        floor + 30_000
    );

    let resets = T0.0 / 1000 + 3600;
    let prompt = format!("!limit 100 {resets}\n!fail-retry 429");
    failing_turn(&kernel, id, &prompt).await;
    let moved = wait_for("the retry moved", || async {
        usage_resumes(&kernel, id)
            .await
            .into_iter()
            .find(|s| s.revision > retry.revision)
    })
    .await;
    let known_reset_floor = resets * 1000 + 60_000;
    assert!((known_reset_floor..known_reset_floor + 120_000).contains(&moved.due_at.as_millis()));
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overdue_unknown_retries_share_one_probe_and_release_at_dispatch_spacing() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions = vec![
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    for id in &sessions {
        set_endpoint(&kernel, *id, endpoint).await;
    }
    let fresh = session(&kernel, cwd.path()).await;
    set_endpoint(&kernel, fresh, endpoint).await;
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = futures::future::join_all(sessions.iter().map(|id| async {
        with_usage_stop(
            kernel.sessions.get(*id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        )
    }))
    .await;
    let sends: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            seeded_usage_send(
                row,
                Timestamp(T0.0 - (3 - i64::try_from(index).unwrap()) * 60_000),
                stop_at,
                1,
                fleet_daemon::scheduled::USAGE_RESUME_TEXT,
            )
        })
        .collect();
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.clone()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    kernel.start_scheduled_sends();
    let probe = final_record(&kernel, sends[0].id).await;
    assert_eq!(probe.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, sessions[0], probe.turn.unwrap()).await;
    assert_eq!(turns_started(&kernel, sessions[0]).await.len(), 1);

    let released = wait_for("the probe's paced release times", || async {
        let first = kernel.scheduled.get(sends[1].id).await.unwrap();
        let second = kernel.scheduled.get(sends[2].id).await.unwrap();
        let mut due = [first.due_at.as_millis(), second.due_at.as_millis()];
        due.sort_unstable();
        (first.state == ScheduledState::Pending
            && second.state == ScheduledState::Pending
            && due == [T0.0 + 15_000, T0.0 + 30_000])
        .then_some([first, second])
    })
    .await;
    assert!(
        released
            .iter()
            .all(|send| send.state == ScheduledState::Pending)
    );
    let mut due = [
        released[0].due_at.as_millis(),
        released[1].due_at.as_millis(),
    ];
    due.sort_unstable();
    assert_eq!(due, [T0.0 + 15_000, T0.0 + 30_000]);

    failing_turn(&kernel, fresh, "!limit 100\n!fail limit").await;
    let fresh_retry = wait_for("the fresh usage retry", || async {
        let retry = usage_resumes(&kernel, fresh).await.into_iter().next()?;
        kernel
            .scheduled
            .is_usage_retry_grouped(retry.id)
            .await
            .then_some(retry.id)
    })
    .await;
    let fresh_retry = kernel.scheduled.get(fresh_retry).await.unwrap();
    let fresh_due = Timestamp(T0.0 + 300_000 + usage_stagger(fresh, 30_000));
    assert_eq!(
        fresh_retry.due_at, fresh_due,
        "fresh retries keep their backoff"
    );

    // Both release times are overdue. The first actual dispatch starts the
    // next spacing interval, so the other cannot join it in a burst.
    clock.advance(Duration::from_secs(60));
    let first_release = if released[0].due_at <= released[1].due_at {
        sends[1].id
    } else {
        sends[2].id
    };
    let first_release_record = final_record(&kernel, first_release).await;
    assert_eq!(first_release_record.state, ScheduledState::Sent);
    assert_eq!(
        turns_started(&kernel, first_release_record.session)
            .await
            .len(),
        1
    );
    let other = if first_release == sends[1].id {
        sends[2].id
    } else {
        sends[1].id
    };
    assert_eq!(
        kernel.scheduled.get(other).await.unwrap().state,
        ScheduledState::Pending
    );

    clock.advance(USAGE_RELEASE_SPACING);
    let last_release = final_record(&kernel, other).await;
    assert_eq!(last_release.state, ScheduledState::Sent);
    assert_eq!(turns_started(&kernel, last_release.session).await.len(), 1);
    assert_eq!(turns_started(&kernel, fresh).await.len(), 1);
    assert_eq!(
        kernel.scheduled.get(fresh_retry.id).await.unwrap().due_at,
        fresh_due
    );
    clock.advance(fresh_due.since(clock.now()));
    assert_eq!(
        final_record(&kernel, fresh_retry.id).await.state,
        ScheduledState::Sent
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_release_predecessor_does_not_spin_the_scheduler() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions: Vec<_> =
        futures::future::join_all((0..4).map(|_| async { session(&kernel, cwd.path()).await }))
            .await;
    let endpoint = create_endpoint(&kernel).await;
    for id in &sessions {
        set_endpoint(&kernel, *id, endpoint).await;
    }
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = futures::future::join_all(sessions.iter().map(|id| async {
        with_usage_stop(
            kernel.sessions.get(*id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        )
    }))
    .await;
    let sends: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            seeded_usage_send(
                row,
                Timestamp(T0.0 - (4 - i64::try_from(index).unwrap()) * 60_000),
                stop_at,
                1,
                fleet_daemon::scheduled::USAGE_RESUME_TEXT,
            )
        })
        .collect();
    let mut release_order = [1, 2, 3];
    release_order.sort_by_key(|index| (usage_stagger(sessions[*index], 30_000), sends[*index].id));
    let [first_index, predecessor_index, later_index] = release_order;
    let mut blocker = seeded_client_send(&rows[predecessor_index], Timestamp(T0.0 + 16_000));
    blocker.input = TurnInput::text("!wait");
    kernel.shutdown().await;
    seed_scheduled_rows(
        home.path(),
        rows,
        [sends.clone(), vec![blocker.clone()]].concat(),
    )
    .await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    kernel.start_scheduled_sends();
    let probe = wait_for("the blocked-release probe's final state", || async {
        let send = kernel.scheduled.get(sends[0].id).await.unwrap();
        send.state.is_terminal().then_some(send)
    })
    .await;
    crate::wait::turn_ended(&kernel, sessions[0], probe.turn.unwrap()).await;
    let release_started_at = clock.now();
    let release_deadline = Timestamp(release_started_at.as_millis().saturating_add(60_000));
    let released = wait_for("the three paced retries", || async {
        let rows = futures::future::join_all(
            sends[1..]
                .iter()
                .map(|send| async { kernel.scheduled.get(send.id).await.unwrap() }),
        )
        .await;
        rows.iter()
            .all(|send| {
                send.state == ScheduledState::Pending
                    && (release_started_at..=release_deadline).contains(&send.due_at)
            })
            .then_some(rows)
    })
    .await;
    let mut released_due: Vec<_> = released
        .iter()
        .map(|send| send.due_at.as_millis())
        .collect();
    released_due.sort_unstable();
    assert_eq!(
        released_due,
        [15_000, 30_000, 45_000].map(|offset| release_started_at.as_millis() + offset)
    );

    clock.advance(Duration::from_secs(15));
    let first = wait_for("the first paced retry's final state", || async {
        let send = kernel.scheduled.get(sends[first_index].id).await.unwrap();
        send.state.is_terminal().then_some(send)
    })
    .await;
    crate::wait::turn_ended(&kernel, sessions[first_index], first.turn.unwrap()).await;
    clock.advance(Duration::from_secs(1));
    let running = wait_for("the blocking client send's final state", || async {
        let send = kernel.scheduled.get(blocker.id).await.unwrap();
        send.state.is_terminal().then_some(send)
    })
    .await;
    assert_eq!(running.state, ScheduledState::Sent);
    wait_for("the second release's session to stay busy", || async {
        matches!(
            kernel
                .sessions
                .get(sessions[predecessor_index])
                .await
                .unwrap()
                .state,
            fleet_core::model::SessionState::Running { .. }
        )
        .then_some(())
    })
    .await;
    assert_eq!(
        kernel.sessions.activity(sessions[predecessor_index]),
        fleet_daemon::sessions::Activity::Busy,
        "the blocker must still occupy the predecessor's session"
    );

    clock.advance(Duration::from_secs(44));
    let later = wait_for(
        "the later release to wait behind its predecessor",
        || async {
            let later = kernel.scheduled.get(sends[later_index].id).await.unwrap();
            (later.due_at > clock.now()).then_some(later)
        },
    )
    .await;
    assert_eq!(
        kernel
            .scheduled
            .get(sends[predecessor_index].id)
            .await
            .unwrap()
            .state,
        ScheduledState::Pending,
        "the predecessor remains blocked and pending"
    );
    assert_eq!(
        kernel.sessions.activity(sessions[predecessor_index]),
        fleet_daemon::sessions::Activity::Busy,
        "the predecessor's session remains busy during the manual-clock interval"
    );
    assert!(
        later.due_at > clock.now(),
        "a later release must wait for its deferred predecessor: {later:?}"
    );
    let quiet_start = kernel.scheduled.timer_iterations();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let quiet_end = kernel.scheduled.timer_iterations();
    assert!(
        quiet_end.saturating_sub(quiet_start) <= 2,
        "timer iterations continued without advancing the manual clock: {quiet_start} -> {quiet_end}"
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_success_on_a_new_endpoint_hands_the_old_probe_to_its_next_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let probe_session = session(&kernel, cwd.path()).await;
    let held_session = loop {
        let id = session(&kernel, cwd.path()).await;
        if usage_stagger(id, 30_000) != 15_000 {
            break id;
        }
    };
    let grouped_endpoint = create_endpoint(&kernel).await;
    let current_endpoint = create_endpoint(&kernel).await;
    set_endpoint(&kernel, probe_session, grouped_endpoint).await;
    set_endpoint(&kernel, held_session, grouped_endpoint).await;

    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = [probe_session, held_session].into_iter().map(|id| {
        let kernel = Arc::clone(&kernel);
        async move {
            with_usage_stop(
                kernel.sessions.get(id).await.unwrap(),
                stop_at,
                None,
                UsageLimitKind::Unknown,
            )
        }
    });
    let rows = futures::future::join_all(rows).await;
    let sends = [
        seeded_usage_send(
            &rows[0],
            Timestamp(T0.0 - 60_000),
            stop_at,
            1,
            fleet_daemon::scheduled::USAGE_RESUME_TEXT,
        ),
        seeded_usage_send(
            &rows[1],
            Timestamp(T0.0 - 30_000),
            stop_at,
            1,
            fleet_daemon::scheduled::USAGE_RESUME_TEXT,
        ),
    ];
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.to_vec()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let (outcome_reached, outcome_release) = kernel.scheduled.usage_outcome_gate().arm();
    kernel.start_scheduled_sends();
    let probe = final_record(&kernel, sends[0].id).await;
    assert_eq!(probe.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, probe_session, probe.turn.unwrap()).await;
    tokio::time::timeout(Duration::from_secs(20), outcome_reached)
        .await
        .expect("probe outcome reaches its gate")
        .expect("the gate reports its arrival");
    set_endpoint(&kernel, probe_session, current_endpoint).await;
    outcome_release
        .send(())
        .expect("release probe outcome resolution");

    let expected_due = Timestamp(T0.0 + 15_000);
    let released = wait_for_within(
        "the old endpoint group to release using the endpoint at dispatch",
        Duration::from_secs(2),
        || async {
            let send = kernel.scheduled.get(sends[1].id).await.unwrap();
            (send.due_at == expected_due).then_some(send)
        },
    )
    .await;
    assert_eq!(released.state, ScheduledState::Pending);
    assert_eq!(released.due_at, expected_due);
    assert_eq!(turns_started(&kernel, held_session).await, []);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn endpoint_switch_after_retry_claim_retries_a_failed_probe_handoff_write() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let probe_session = session(&kernel, cwd.path()).await;
    let held_session = loop {
        let id = session(&kernel, cwd.path()).await;
        if usage_stagger(id, 30_000) != 15_000 {
            break id;
        }
    };
    let grouped_endpoint = create_endpoint(&kernel).await;
    let current_endpoint = create_endpoint(&kernel).await;
    set_endpoint(&kernel, probe_session, grouped_endpoint).await;
    set_endpoint(&kernel, held_session, grouped_endpoint).await;

    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = [probe_session, held_session].map(|id| {
        let kernel = Arc::clone(&kernel);
        async move {
            with_usage_stop(
                kernel.sessions.get(id).await.unwrap(),
                stop_at,
                None,
                UsageLimitKind::Unknown,
            )
        }
    });
    let rows = futures::future::join_all(rows).await;
    let sends = [
        seeded_usage_send(
            &rows[0],
            Timestamp(T0.0 - 60_000),
            stop_at,
            1,
            fleet_daemon::scheduled::USAGE_RESUME_TEXT,
        ),
        seeded_usage_send(
            &rows[1],
            Timestamp(T0.0 - 30_000),
            stop_at,
            1,
            fleet_daemon::scheduled::USAGE_RESUME_TEXT,
        ),
    ];
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.to_vec()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let stagger = usage_stagger(held_session, 30_000);
    let conn = fail_scheduled_due_write(home.path(), sends[1].id, Timestamp(T0.0 + stagger));
    let (reached, release) = kernel.scheduled.endpoint_admission_gate().arm();
    kernel.start_scheduled_sends();
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("the claimed retry reaches session admission")
        .expect("the gate reports its arrival");
    assert_eq!(
        kernel.scheduled.get(sends[0].id).await.unwrap().state,
        ScheduledState::Sending
    );
    set_endpoint(&kernel, probe_session, current_endpoint).await;
    release.send(()).expect("release the scheduled delivery");

    let probe = final_record(&kernel, sends[0].id).await;
    assert_eq!(probe.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, probe_session, probe.turn.unwrap()).await;
    assert_eq!(
        failed_scheduled_due(&kernel).await,
        Timestamp(T0.0 + stagger)
    );
    conn.execute_batch("DROP TRIGGER fail_scheduled_due;")
        .unwrap();
    clock.advance(Duration::from_secs(2));
    let handed_off_due = Timestamp(clock.now().0 + stagger);
    let handed_off = wait_for_within(
        "the old endpoint group to retry the handoff after the store recovers",
        Duration::from_secs(2),
        || async {
            let send = kernel.scheduled.get(sends[1].id).await.unwrap();
            (send.due_at == handed_off_due).then_some(send)
        },
    )
    .await;
    assert_eq!(handed_off.due_at, handed_off_due);
    clock.advance(handed_off_due.since(clock.now()));
    assert_eq!(
        final_record(&kernel, sends[1].id).await.state,
        ScheduledState::Sent
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_probe_release_writes_keep_the_remaining_retries_for_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions = vec![
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    for id in &sessions {
        set_endpoint(&kernel, *id, endpoint).await;
    }
    let fresh = session(&kernel, cwd.path()).await;
    set_endpoint(&kernel, fresh, endpoint).await;
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = futures::future::join_all(sessions.iter().map(|id| async {
        with_usage_stop(
            kernel.sessions.get(*id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        )
    }))
    .await;
    let sends: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            seeded_usage_send(
                row,
                Timestamp(T0.0 - (3 - i64::try_from(index).unwrap()) * 60_000),
                stop_at,
                1,
                fleet_daemon::scheduled::USAGE_RESUME_TEXT,
            )
        })
        .collect();
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.clone()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let mut held = [
        kernel.scheduled.get(sends[1].id).await.unwrap(),
        kernel.scheduled.get(sends[2].id).await.unwrap(),
    ];
    held.sort_by_key(|send| (send.due_at, send.id));
    let conn = fail_scheduled_due_write(home.path(), held[0].id, Timestamp(T0.0 + 15_000));

    kernel.start_scheduled_sends();
    let probe = final_record(&kernel, sends[0].id).await;
    assert_eq!(probe.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, sessions[0], probe.turn.unwrap()).await;
    assert_eq!(
        failed_scheduled_due(&kernel).await,
        Timestamp(T0.0 + 15_000)
    );
    failing_turn(&kernel, fresh, "!limit 100\n!fail limit").await;
    let fresh_id = wait_for("the fresh retry to join the next probe cycle", || async {
        let retry = usage_resumes(&kernel, fresh).await.into_iter().next()?;
        kernel
            .scheduled
            .is_usage_retry_grouped(retry.id)
            .await
            .then_some(retry.id)
    })
    .await;
    let fresh_due = Timestamp(T0.0 + 300_000 + usage_stagger(fresh, 30_000));
    assert_eq!(
        kernel.scheduled.get(fresh_id).await.unwrap().due_at,
        fresh_due
    );
    conn.execute_batch("DROP TRIGGER fail_scheduled_due;")
        .unwrap();

    clock.advance(Duration::from_secs(2));
    let expected = [Timestamp(T0.0 + 17_000), Timestamp(T0.0 + 32_000)];
    let released = wait_for_within(
        "all held retries to get their release dates after the store recovers",
        Duration::from_secs(3),
        || async {
            let first = kernel.scheduled.get(held[0].id).await.unwrap();
            let second = kernel.scheduled.get(held[1].id).await.unwrap();
            ([first.due_at, second.due_at] == expected).then_some([first, second])
        },
    )
    .await;
    assert!(
        released
            .iter()
            .all(|send| send.state == ScheduledState::Pending)
    );
    assert_eq!(turns_started(&kernel, sessions[1]).await, []);
    assert_eq!(turns_started(&kernel, sessions[2]).await, []);
    for send in released {
        clock.advance(send.due_at.since(clock.now()));
        let sent = final_record(&kernel, send.id).await;
        assert_eq!(sent.state, ScheduledState::Sent);
        let turn = sent.turn.unwrap();
        crate::wait::turn_ended(&kernel, send.session, turn).await;
        assert_eq!(turns_started(&kernel, send.session).await, [turn]);
    }
    assert_eq!(
        kernel.scheduled.get(fresh_id).await.unwrap().due_at,
        fresh_due
    );
    assert_eq!(turns_started(&kernel, fresh).await.len(), 1);
    clock.advance(fresh_due.since(clock.now()));
    assert_eq!(
        final_record(&kernel, fresh_id).await.state,
        ScheduledState::Sent
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn updating_a_held_retry_publishes_revisions_in_order_and_returns_the_latest() {
    assert_held_retry_update(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_update_succeeds_when_its_rebalance_write_fails() {
    assert_held_retry_update(true).await;
}

async fn assert_held_retry_update(fail_rebalance: bool) {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let endpoint = create_endpoint(&kernel).await;
    let stop_at = Timestamp(T0.0 - 1);
    let mut rows = Vec::new();
    let mut retries = Vec::new();
    for minutes in [1, 2] {
        let id = session(&kernel, cwd.path()).await;
        set_endpoint(&kernel, id, endpoint).await;
        let row = with_usage_stop(
            kernel.sessions.get(id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        );
        retries.push(seeded_usage_send(
            &row,
            Timestamp(T0.0 + minutes * 60_000),
            stop_at,
            1,
            fleet_daemon::scheduled::USAGE_RESUME_TEXT,
        ));
        rows.push(row);
    }
    let id = retries[1].id;
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, retries).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), clock).await;
    let before = kernel.scheduled.get(id).await.unwrap();
    let due_at = Timestamp(T0.0 + 180_000);
    let failure = fail_rebalance.then(|| fail_scheduled_due_write(home.path(), id, before.due_at));
    let mut sub = subscribe(&kernel);
    let updated = kernel
        .scheduled
        .update(
            id,
            ScheduledUpdate {
                due_at: Some(due_at),
                text: None,
                expected_revision: Some(before.revision),
            },
        )
        .await
        .expect("the persisted update succeeds even if rebalancing fails");
    if let Some(failure) = failure {
        assert_eq!(failed_scheduled_due(&kernel).await, before.due_at);
        assert_eq!(updated, kernel.scheduled.get(id).await.unwrap());
        assert_eq!(updated.due_at, due_at);
        assert_eq!(updated.revision, before.revision + 1);
        drop(failure);
        kernel.shutdown().await;
        return;
    }
    let revisions = tokio::time::timeout(Duration::from_secs(5), async {
        let mut revisions = Vec::new();
        while revisions.len() < 2 {
            if let Some(Delivery::Event(event)) = sub.next().await
                && let EventBody::ScheduledSendUpserted(send) = &*event.body
                && send.id == id
            {
                revisions.push(send.revision);
            }
        }
        revisions
    })
    .await
    .unwrap();
    assert_eq!(revisions, [before.revision + 1, before.revision + 2]);
    assert_eq!(updated, kernel.scheduled.get(id).await.unwrap());
    assert_eq!(updated.revision, revisions[1]);
    assert_eq!(updated.due_at, before.due_at);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_rate_retries_without_a_reset_share_a_probe_after_restart() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions = [
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    for id in &sessions {
        set_endpoint(&kernel, *id, endpoint).await;
    }
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = futures::future::join_all(sessions.iter().map(|id| async {
        with_usage_stop(
            kernel.sessions.get(*id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Rate,
        )
    }))
    .await;
    let sends = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let mut send = seeded_usage_send(
                row,
                Timestamp(T0.0 - (2 - i64::try_from(index).unwrap()) * 60_000),
                stop_at,
                1,
                fleet_daemon::scheduled::USAGE_RESUME_TEXT,
            );
            if let ScheduledBy::UsageLimit { limit_kind, .. } = &mut send.created_by {
                *limit_kind = UsageLimitKind::Rate;
            }
            send
        })
        .collect::<Vec<_>>();
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.clone()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let (reached, release) = kernel.scheduled.delivery_gate().arm();
    kernel.start_scheduled_sends();
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("the endpoint probe reaches the delivery gate")
        .expect("the gate reports its arrival");
    assert_eq!(
        kernel.scheduled.get(sends[0].id).await.unwrap().state,
        ScheduledState::Sending
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        kernel.scheduled.get(sends[1].id).await.unwrap().state,
        ScheduledState::Pending,
        "a known rate limit without a reset must wait behind the endpoint probe"
    );
    release.send(()).expect("release the probe delivery");
    let probe = final_record(&kernel, sends[0].id).await;
    crate::wait::turn_ended(&kernel, sessions[0], probe.turn.unwrap()).await;
    assert_eq!(
        kernel.scheduled.get(sends[1].id).await.unwrap().state,
        ScheduledState::Pending
    );
    assert_eq!(turns_started(&kernel, sessions[1]).await, []);
    kernel.shutdown().await;
}

struct ProbeRehit {
    kernel: Arc<Kernel>,
    _dirs: [TempDir; 2],
    sessions: [SessionId; 3],
    sends: Vec<ScheduledSend>,
    next_probe: (oneshot::Receiver<()>, oneshot::Sender<()>),
}

async fn rehit_endpoint_probe(immediate: bool) -> ProbeRehit {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let mut sessions = [
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    let current_endpoint = create_endpoint(&kernel).await;
    for id in &sessions {
        set_endpoint(&kernel, *id, endpoint).await;
    }
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let mut rows = futures::future::join_all(sessions.iter().map(|id| async {
        with_usage_stop(
            kernel.sessions.get(*id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        )
    }))
    .await;
    let first = if immediate { 0x20ef } else { 0x40f7 };
    for (index, suffix) in [(1, first), (2, 0x60ff)] {
        let uuid = uuid::Uuid::from_u128(0x0192_5000_0000_7000_8000_0000_0000_0000 | suffix);
        sessions[index] = SessionId::from_uuid(uuid);
        rows[index].id = sessions[index];
    }
    let sends: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            seeded_usage_send(
                row,
                Timestamp(T0.0 - (3 - i64::try_from(index).unwrap()) * 60_000),
                stop_at,
                1,
                if index == 0 {
                    "!limit 100\n!fail limit"
                } else {
                    fleet_daemon::scheduled::USAGE_RESUME_TEXT
                },
            )
        })
        .collect();
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.clone()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    for id in sessions {
        let row = kernel.sessions.get(id).await.unwrap();
        let stop = row.interrupted.unwrap();
        assert_eq!(stop.cause, InterruptionCause::UsageLimit);
        assert_eq!(stop.limit.unwrap().endpoint, Some(endpoint));
    }
    let (reached, release) = kernel.scheduled.delivery_gate().arm();
    kernel.start_scheduled_sends();
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("the usage probe reaches the delivery gate")
        .expect("the gate reports its arrival");
    set_endpoint(&kernel, sessions[0], current_endpoint).await;
    let next_probe = kernel.scheduled.delivery_gate().arm();
    release.send(()).expect("release the probe delivery");
    let probe = final_record(&kernel, sends[0].id).await;
    assert_eq!(probe.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, sessions[0], probe.turn.unwrap()).await;
    let retry = wait_for("the probe's second usage retry", || async {
        usage_resumes(&kernel, sessions[0])
            .await
            .into_iter()
            .find(|send| {
                send.state == ScheduledState::Pending
                    && matches!(&send.created_by, ScheduledBy::UsageLimit { attempt: 2, .. })
            })
    })
    .await;
    assert!(matches!(
        &retry.created_by,
        ScheduledBy::UsageLimit {
            limit_kind: UsageLimitKind::Unknown,
            stop_at: Some(_),
            ..
        }
    ));
    assert_eq!(
        kernel
            .sessions
            .get(sessions[0])
            .await
            .unwrap()
            .interrupted
            .unwrap()
            .limit
            .unwrap()
            .endpoint,
        Some(current_endpoint),
        "the retry's usage hit records the endpoint the turn used"
    );
    ProbeRehit {
        kernel,
        _dirs: [home, cwd],
        sessions,
        sends,
        next_probe,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_probe_rehit_moves_the_endpoint_group_to_the_new_retry_due_time() {
    let fixture = rehit_endpoint_probe(false).await;
    let kernel = fixture.kernel;
    let sessions = fixture.sessions;
    let sends = fixture.sends;
    let handoff_at = T0;
    assert!(usage_stagger(sessions[1], 30_000) > 0);
    assert!(usage_stagger(sessions[2], 30_000) > 0);
    let first_session = if (usage_stagger(sessions[1], 30_000), sends[1].id)
        < (usage_stagger(sessions[2], 30_000), sends[2].id)
    {
        sessions[1]
    } else {
        sessions[2]
    };
    let second_session = if first_session == sessions[1] {
        sessions[2]
    } else {
        sessions[1]
    };
    let first_send = if first_session == sessions[1] {
        sends[1].id
    } else {
        sends[2].id
    };
    let second_send = if second_session == sessions[1] {
        sends[1].id
    } else {
        sends[2].id
    };
    let first_due = Timestamp(handoff_at.as_millis() + usage_stagger(first_session, 30_000));
    let expected_held_due = [
        (first_send, first_due),
        (
            second_send,
            Timestamp(first_due.as_millis() + usage_stagger(second_session, 30_000)),
        ),
    ];
    let mut held = wait_for("the old endpoint group's handoff dates", || async {
        let held = [
            kernel.scheduled.get(sends[1].id).await.unwrap(),
            kernel.scheduled.get(sends[2].id).await.unwrap(),
        ];
        (held.iter().all(|send| {
            send.state == ScheduledState::Pending
                && expected_held_due.contains(&(send.id, send.due_at))
        }))
        .then_some(held)
    })
    .await;
    held.sort_by_key(|send| (send.due_at, send.id));
    assert_eq!(
        held[0].due_at,
        Timestamp(handoff_at.as_millis() + usage_stagger(first_session, 30_000)),
        "the old endpoint group hands off to its next retry"
    );
    assert_eq!(
        held[1].due_at,
        Timestamp(
            held[0]
                .due_at
                .as_millis()
                .saturating_add(usage_stagger(second_session, 30_000)),
        ),
        "the old endpoint group releases its held retries at handoff"
    );
    assert_eq!(turns_started(&kernel, sessions[1]).await.len(), 0);
    assert_eq!(turns_started(&kernel, sessions[2]).await.len(), 0);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_zero_stagger_retry_probes_immediately_after_handoff() {
    let fixture = rehit_endpoint_probe(true).await;
    let kernel = fixture.kernel;
    let (reached, release) = fixture.next_probe;
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("the promoted retry reaches the delivery gate without advancing the clock")
        .expect("the gate reports its arrival");
    let promoted = kernel.scheduled.get(fixture.sends[1].id).await.unwrap();
    assert_eq!(promoted.state, ScheduledState::Sending);
    assert_eq!(promoted.due_at, T0);
    let held = kernel.scheduled.get(fixture.sends[2].id).await.unwrap();
    assert_eq!(held.state, ScheduledState::Pending);
    let held_stagger = usage_stagger(fixture.sessions[2], 30_000);
    assert_eq!(held.due_at, Timestamp(T0.0 + 30 * 60_000 + held_stagger));
    release.send(()).expect("release the promoted retry");
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_known_reset_rehit_waits_then_releases_the_unknown_endpoint_group() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let probe_session = session(&kernel, cwd.path()).await;
    let held_session = session(&kernel, cwd.path()).await;
    let endpoint = create_endpoint(&kernel).await;
    set_endpoint(&kernel, probe_session, endpoint).await;
    set_endpoint(&kernel, held_session, endpoint).await;

    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = vec![
        with_usage_stop(
            kernel.sessions.get(probe_session).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        ),
        with_usage_stop(
            kernel.sessions.get(held_session).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        ),
    ];
    let reset = T0.0 / 1000 + 60;
    let sends = [
        seeded_usage_send(
            &rows[0],
            Timestamp(T0.0 - 60_000),
            stop_at,
            1,
            &format!("!limit 100 {reset}\n!fail limit"),
        ),
        seeded_usage_send(
            &rows[1],
            Timestamp(T0.0 - 30_000),
            stop_at,
            1,
            fleet_daemon::scheduled::USAGE_RESUME_TEXT,
        ),
    ];
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.to_vec()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    kernel.start_scheduled_sends();
    let probe = final_record(&kernel, sends[0].id).await;
    assert_eq!(probe.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, probe_session, probe.turn.unwrap()).await;

    let retry = wait_for("the probe's known-reset retry", || async {
        usage_resumes(&kernel, probe_session)
            .await
            .into_iter()
            .find(|send| {
                send.state == ScheduledState::Pending
                    && matches!(
                        &send.created_by,
                        ScheduledBy::UsageLimit {
                            resets_at: Some(at),
                            ..
                        } if *at == reset
                    )
            })
    })
    .await;
    let held = kernel.scheduled.get(sends[1].id).await.unwrap();
    assert_eq!(held.state, ScheduledState::Pending);
    assert!(held.due_at >= retry.due_at);
    assert_eq!(turns_started(&kernel, held_session).await.len(), 0);

    clock.advance(Duration::from_millis(
        u64::try_from(retry.due_at.as_millis() - clock.now().as_millis()).unwrap(),
    ));
    let retried = final_record(&kernel, retry.id).await;
    assert_eq!(retried.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, probe_session, retried.turn.unwrap()).await;

    let release_at = wait_for("the held retry's paced release time", || async {
        let held = kernel.scheduled.get(sends[1].id).await.unwrap();
        (held.state == ScheduledState::Pending
            && held.due_at == Timestamp(clock.now().as_millis() + 15_000))
        .then_some(held.due_at)
    })
    .await;
    assert!(release_at > retry.due_at);
    assert_eq!(turns_started(&kernel, held_session).await.len(), 0);
    kernel.shutdown().await;
}

#[derive(Default)]
struct AccountLimitFakeDriver(EndpointRoutingFakeDriver);

#[async_trait]
impl HarnessDriver for AccountLimitFakeDriver {
    fn kind(&self) -> HarnessKind {
        self.0.kind()
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        self.0.capabilities(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let (inner_sink, mut stream) = fleet_harness::sink::channel(64);
        tokio::spawn(async move {
            while let Some(mut event) = stream.recv().await {
                if let fleet_harness::HarnessEvent::Event(EventKind::Notice { notice }) = &mut event
                    && let Some(limit) = &mut notice.limit
                    && limit.resets_at.is_some()
                {
                    limit.kind = Some(UsageLimitKind::Account);
                }
                if sink.send(event).await.is_err() {
                    break;
                }
            }
        });
        self.0.open(spec, inner_sink).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn short_retry_fires_while_the_endpoint_probe_waits_for_account_reset() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let probe = session(&kernel, cwd.path()).await;
    let held = session(&kernel, cwd.path()).await;
    let short = session(&kernel, cwd.path()).await;
    let endpoint = create_endpoint(&kernel).await;
    for id in [probe, held, short] {
        set_endpoint(&kernel, id, endpoint).await;
    }

    let stop_at = Timestamp(T0.0 - 3_600_000);
    let mut rows = Vec::new();
    for id in [probe, held] {
        rows.push(with_usage_stop(
            kernel.sessions.get(id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        ));
    }
    let reset = T0.0 / 1000 + 2 * 24 * 60 * 60;
    let probe_send = seeded_usage_send(
        &rows[0],
        Timestamp(T0.0 - 60_000),
        stop_at,
        1,
        &format!("!limit 100 {reset}\n!fail limit"),
    );
    let held_send = seeded_usage_send(
        &rows[1],
        Timestamp(T0.0 - 30_000),
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(
        home.path(),
        rows,
        vec![probe_send.clone(), held_send.clone()],
    )
    .await;

    let drivers = DriverRegistry::new().with(Arc::new(AccountLimitFakeDriver::default()));
    let kernel = open_with(home.path(), Arc::clone(&clock), drivers).await;
    let sent = final_record(&kernel, probe_send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    crate::wait::turn_ended(&kernel, probe, sent.turn.unwrap()).await;
    let waiting = wait_for("the retry at the account reset", || async {
        let waiting = pending_usage_retry(&kernel, probe).await?;
        let held_retry = kernel.scheduled.get(held_send.id).await.unwrap();
        (held_retry.due_at >= waiting.due_at).then_some(waiting)
    })
    .await;
    assert!(matches!(
        waiting.created_by,
        ScheduledBy::UsageLimit { resets_at: Some(at), limit_kind: UsageLimitKind::Account, .. } if at == reset
    ));

    failing_turn(&kernel, short, "!fail-retry 503").await;
    let retry = wait_for("the short retry", || pending_usage_retry(&kernel, short)).await;
    let delay = retry.due_at.0 - clock.now().0;
    assert!(
        (60_000..90_000).contains(&delay),
        "The short retry must not wait for the account reset. Delay in ms: {delay}."
    );
    clock.advance(Duration::from_millis(u64::try_from(delay).unwrap()));
    assert_eq!(
        final_record(&kernel, retry.id).await.state,
        ScheduledState::Sent
    );
    assert_eq!(
        kernel.scheduled.get(waiting.id).await.unwrap().state,
        ScheduledState::Pending
    );
    assert_eq!(
        kernel.scheduled.get(held_send.id).await.unwrap().state,
        ScheduledState::Pending
    );
    assert_eq!(turns_started(&kernel, held).await, Vec::<TurnId>::new());
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_automatic_unknown_retries_join_endpoint_probe_groups() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions = vec![
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    for id in &sessions {
        set_endpoint(&kernel, *id, endpoint).await;
    }
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = futures::future::join_all(sessions.iter().map(|id| async {
        with_usage_stop(
            kernel.sessions.get(*id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        )
    }))
    .await;
    let mut sends: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            seeded_usage_send(
                row,
                Timestamp(T0.0 - (3 - i64::try_from(index).unwrap()) * 60_000),
                stop_at,
                1,
                fleet_daemon::scheduled::USAGE_RESUME_TEXT,
            )
        })
        .collect();
    sends[0].creator = Some(ScheduledCreator::Unknown);
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.clone()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    assert!(!kernel.scheduled.is_usage_retry_grouped(sends[0].id).await);
    assert!(kernel.scheduled.is_usage_retry_grouped(sends[1].id).await);
    assert!(kernel.scheduled.is_usage_retry_grouped(sends[2].id).await);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_dispatches_and_recreates_antigravity_usage_retries_by_default() {
    check_antigravity_usage_retries(DaemonConfig::default(), None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_does_not_dispatch_or_recreate_antigravity_usage_retries_with_opt_out() {
    check_antigravity_usage_retries(
        DaemonConfig {
            antigravity_auto_resume: false,
            ..DaemonConfig::default()
        },
        Some("[antigravity] auto_resume"),
    )
    .await;
}

#[tokio::test]
async fn startup_preserves_antigravity_usage_stops_without_an_acp_driver() {
    check_antigravity_usage_retries(DaemonConfig::default(), Some("no ACP driver")).await;
}

async fn check_antigravity_usage_retries(config: DaemonConfig, refusal: Option<&str>) {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let with_retry = session(&kernel, cwd.path()).await;
    let without_retry = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let mut rows = Vec::new();
    for id in [with_retry, without_retry] {
        let mut row = kernel.sessions.get(id).await.unwrap();
        row.harness = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("antigravity".into()),
        };
        row.state = fleet_core::model::SessionState::Parked;
        rows.push(with_usage_stop(row, stop_at, None, UsageLimitKind::Unknown));
    }
    let retry = seeded_usage_send(
        &rows[0],
        T0,
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    drop(kernel);
    seed_scheduled_rows(home.path(), rows, vec![retry.clone()]).await;

    let acp = FakeDriver::default().recording();
    let opt_out = !config.antigravity_auto_resume;
    let drivers = if refusal.is_none() || opt_out {
        DriverRegistry::new().with(Arc::new(EndpointRoutingFakeDriver {
            inner: acp.clone(),
            as_acp: true,
            oversized_resume_error: false,
        }))
    } else {
        DriverRegistry::new().with(Arc::new(FakeDriver::default()))
    };
    let kernel = open_configured(home.path(), Arc::clone(&clock), drivers, config).await;
    let Some(refusal) = refusal else {
        let result = final_record(&kernel, retry.id).await;
        assert_eq!(result.state, ScheduledState::Sent, "{result:?}");
        assert_eq!(
            turns_started(&kernel, with_retry).await,
            [result.turn.unwrap()]
        );
        let recreated = usage_resumes(&kernel, without_retry).await;
        assert_eq!(recreated.len(), 1);
        assert_eq!(recreated[0].state, ScheduledState::Pending);
        kernel.shutdown().await;
        return;
    };
    let result = kernel.scheduled.get(retry.id).await.unwrap();
    if opt_out {
        assert_eq!(result.state, ScheduledState::Cancelled);
        let error = result.error.unwrap();
        assert_eq!(error.code, "automatic_resume_disabled");
        assert!(error.message.contains(refusal), "{}", error.message);
    } else {
        assert_eq!(result, retry, "the saved retry has not been dispatched");
    }
    assert_eq!(usage_resumes(&kernel, without_retry).await, []);
    for id in [with_retry, without_retry] {
        let row = kernel.sessions.get(id).await.unwrap();
        assert_eq!(row.state, fleet_core::model::SessionState::Parked);
        let stop = row.interrupted.unwrap();
        assert_eq!(stop.at, stop_at);
        if !opt_out {
            assert!(
                stop.resume_error
                    .as_deref()
                    .is_some_and(|note| note.contains(refusal))
            );
        }
        assert_eq!(turns_started(&kernel, id).await, []);
        assert_eq!(acp.resume_refs(id), []);
    }
    kernel.shutdown().await;
    if !opt_out {
        assert_eq!(kernel.scheduled.timer_iterations(), 0);
        drop(kernel);
        let kernel = open_with(
            home.path(),
            clock,
            DriverRegistry::new().with(Arc::new(EndpointRoutingFakeDriver {
                inner: acp,
                as_acp: true,
                oversized_resume_error: false,
            })),
        )
        .await;
        let result = final_record(&kernel, retry.id).await;
        assert_eq!(result.state, ScheduledState::Sent, "{result:?}");
        assert_eq!(
            turns_started(&kernel, with_retry).await,
            [result.turn.unwrap()]
        );
        kernel.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_supersedes_a_stale_guard_and_recreates_a_missing_usage_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let stale_id = session(&kernel, cwd.path()).await;
    let missing_id = session(&kernel, cwd.path()).await;
    let old_stop = Timestamp(T0.0 - 2);
    let current_stop = Timestamp(T0.0 - 1);
    let stale = with_usage_stop(
        kernel.sessions.get(stale_id).await.unwrap(),
        current_stop,
        None,
        UsageLimitKind::Unknown,
    );
    let missing = with_usage_stop(
        kernel.sessions.get(missing_id).await.unwrap(),
        current_stop,
        None,
        UsageLimitKind::Unknown,
    );
    let old_retry = seeded_usage_send(
        &stale,
        Timestamp(T0.0 + 60_000),
        old_stop,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![stale, missing], vec![old_retry.clone()]).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let stale_retry = kernel.scheduled.get(old_retry.id).await.unwrap();
    assert_eq!(stale_retry.state, ScheduledState::Cancelled);
    assert_eq!(stale_retry.error.unwrap().code, "superseded");
    let recreated = wait_for("the missing usage retry", || async {
        usage_resumes(&kernel, missing_id)
            .await
            .into_iter()
            .find(|send| send.state == ScheduledState::Pending)
    })
    .await;
    assert!(matches!(
        recreated.created_by,
        ScheduledBy::UsageLimit {
            attempt: 1,
            stop_at: Some(at),
            ..
        } if at == current_stop
    ));
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_recreates_two_ordinary_retries_and_sends_them_in_order() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let endpoint = create_endpoint(&kernel).await;
    let sessions = [
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let mut rows = Vec::new();
    for id in sessions {
        set_endpoint(&kernel, id, endpoint).await;
        rows.push(with_usage_stop(
            kernel.sessions.get(id).await.unwrap(),
            Timestamp(T0.0 - 1),
            None,
            UsageLimitKind::Unknown,
        ));
    }
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, Vec::new()).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let mut sends = Vec::new();
    for id in sessions {
        sends.push(pending_usage_retry(&kernel, id).await.unwrap());
    }
    sends.sort_by_key(|send| (send.due_at, send.id));
    let [probe, held]: [ScheduledSend; 2] = sends.try_into().unwrap();
    assert!(
        kernel.scheduled.is_usage_retry_grouped(held.id).await,
        "The held retry must join the endpoint group."
    );

    let (reached, release) = kernel.scheduled.usage_outcome_gate().arm();
    clock.advance(held.due_at.since(clock.now()));
    kernel.start_scheduled_sends();
    assert_eq!(
        final_record(&kernel, probe.id).await.state,
        ScheduledState::Sent
    );
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("The probe result must reach the gate.")
        .unwrap();
    assert_eq!(
        kernel.scheduled.get(held.id).await.unwrap().state,
        ScheduledState::Pending
    );

    let due = Timestamp(clock.now().0 + 15_000);
    release.send(()).unwrap();
    wait_for("the release time for the held retry", || async {
        (kernel.scheduled.get(held.id).await.unwrap().due_at == due).then_some(())
    })
    .await;
    clock.advance(USAGE_RELEASE_SPACING);
    assert_eq!(
        final_record(&kernel, held.id).await.state,
        ScheduledState::Sent
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_cancels_every_pending_retry_for_an_interrupted_legacy_send() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let mut tagged = seeded_usage_send(&row, T0, stop_at, 1, "tagged retry");
    tagged.creator = Some(ScheduledCreator::Person);
    let mut legacy = seeded_usage_send(&row, T0, stop_at, 1, "legacy retry");
    legacy.created_at = stop_at;
    let ScheduledBy::UsageLimit { stop_at, .. } = &mut legacy.created_by else {
        unreachable!();
    };
    *stop_at = None;
    let mut interrupted = legacy.clone();
    interrupted.id = ScheduledSendId::new();
    interrupted.state = ScheduledState::Sending;
    interrupted.turn = Some(TurnId::new());
    kernel.shutdown().await;
    seed_scheduled_rows(
        home.path(),
        vec![row],
        vec![tagged.clone(), legacy.clone(), interrupted.clone()],
    )
    .await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    for sibling in [tagged.id, legacy.id] {
        let sibling = kernel.scheduled.get(sibling).await.unwrap();
        assert_eq!(sibling.state, ScheduledState::Cancelled, "{sibling:?}");
        assert_eq!(sibling.error.unwrap().code, "superseded");
    }
    let interrupted = kernel.scheduled.get(interrupted.id).await.unwrap();
    assert_eq!(interrupted.state, ScheduledState::OutcomeUnknown);
    assert_eq!(interrupted.error.unwrap().code, "interrupted");
    assert_eq!(usage_resumes(&kernel, id).await.len(), 3);
    assert_eq!(turns_started(&kernel, id).await, []);
    kernel.shutdown().await;

    let kernel = open_unstarted(home.path(), clock).await;
    let sends = usage_resumes(&kernel, id).await;
    assert_eq!(sends.len(), 3);
    assert!(sends.iter().all(|send| send.state.is_terminal()));
    kernel.shutdown().await;
}

/// The first session has a pending retry beside an unreadable `sending` record,
/// the second only an unreadable final record, the third an unreadable `sending`
/// record; the stops of both are newer than the record. The fourth has a waiting retry that is
/// unreadable at the first start only, beside a send with an unknown outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_skips_unreadable_sends_and_holds_back_their_usage_resumes() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let (mut rows, mut sends) = (Vec::new(), Vec::new());
    for (state, stop_at) in [
        (ScheduledState::Sending, T0),
        (ScheduledState::OutcomeUnknown, Timestamp(T0.0 + 1)),
        (ScheduledState::Sending, Timestamp(T0.0 + 1)),
        (ScheduledState::Pending, T0),
    ] {
        let id = session(&kernel, cwd.path()).await;
        let row = kernel.sessions.get(id).await.unwrap();
        let row = with_usage_stop(row, stop_at, None, UsageLimitKind::Unknown);
        let mut unreadable = seeded_usage_send(&row, T0, stop_at, 1, "unreadable");
        unreadable.state = state;
        sends.push(unreadable);
        let mut readable = seeded_usage_send(&row, T0, stop_at, 1, "retry");
        if state == ScheduledState::Pending {
            readable.state = ScheduledState::Sending;
        }
        if state != ScheduledState::OutcomeUnknown {
            sends.push(readable);
        }
        rows.push(row);
    }
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.clone()).await;
    let db = rusqlite::Connection::open(Paths::new(home.path()).db).unwrap();
    let broken = "UPDATE scheduled_sends SET data = '{}' WHERE data LIKE '%\"unreadable\"%'";
    assert_eq!(db.execute(broken, []).unwrap(), 4);

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let retry = kernel.scheduled.get(sends[1].id).await.unwrap();
    assert_eq!(retry.state, ScheduledState::Cancelled);
    let newer = kernel.scheduled.get(sends[4].id).await.unwrap();
    assert_eq!(newer.state, ScheduledState::Pending);
    let unreadable = kernel.scheduled.get(sends[0].id).await.unwrap_err();
    let text = "cannot decode the scheduled send (internal)";
    assert!(unreadable.message.ends_with(text), "{unreadable:?}");

    // A stand-in keeps the place of each unreadable record in the pages.
    let (mut listed, mut page) = (Vec::new(), fleet_protocol::PageRequest::first(1));
    loop {
        let got = kernel.scheduled.list(None, Vec::new(), page.clone()).await;
        let got = got.unwrap();
        assert_eq!(got.items.len(), 1);
        listed.extend(got.items);
        page.after = got.next;
        if page.after.is_none() {
            break;
        }
    }
    let mut expected: Vec<_> = sends.iter().map(|send| (send.due_at, send.id)).collect();
    expected.sort_unstable();
    let places: Vec<_> = listed.iter().map(|send| (send.due_at, send.id)).collect();
    assert_eq!(places, expected);
    let stand_ins = listed.iter().filter(|send| {
        let code = send.error.as_ref().map(|error| error.code.as_str());
        code == Some("unreadable")
    });
    let mut stand_ins: Vec<_> = stand_ins.map(|s| (s.id, s.session, s.state)).collect();
    stand_ins.sort_unstable_by_key(|stand_in| stand_in.0);
    let mut broken: Vec<_> = [0, 2, 3, 5]
        .map(|ix: usize| (sends[ix].id, sends[ix].session, sends[ix].state))
        .to_vec();
    broken.sort_unstable_by_key(|record| record.0);
    assert_eq!(stand_ins, broken);
    let shown = listed.iter().find(|send| send.id == sends[0].id).unwrap();
    assert_eq!(shown.text(), "This scheduled send cannot be read.");
    assert_eq!(shown.created_by, ScheduledBy::Unknown);
    let maker = (&shown.creator, shown.by_person, &shown.client);
    assert_eq!(maker, (&None, false, &None));

    let rows = "SELECT count(*), sum(data = '{}') FROM scheduled_sends";
    let rows: (i64, i64) = db
        .query_row(rows, [], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    assert_eq!(rows, (7, 4), "a resume was made or a record changed");
    let unknown = kernel.scheduled.get(sends[6].id).await.unwrap();
    assert_eq!(unknown.state, ScheduledState::OutcomeUnknown);
    kernel.shutdown().await;

    let hidden = sends[5].clone();
    let mut queued = hidden.clone();
    queued.id = ScheduledSendId::new();
    queued.creator = Some(ScheduledCreator::Person);
    let (hidden_id, queued_id) = (hidden.id, queued.id);
    seed_scheduled_rows(home.path(), Vec::new(), vec![hidden, queued]).await;
    let kernel = open_unstarted(home.path(), clock).await;
    let hidden = kernel.scheduled.get(hidden_id).await.unwrap();
    assert_eq!(hidden.state, ScheduledState::Cancelled);
    kernel.start_scheduled_sends();
    let queued = final_record(&kernel, queued_id).await;
    assert_eq!(queued.state, ScheduledState::Sent, "a person queued it");
    let turns = turns_started(&kernel, hidden.session).await;
    assert_eq!(turns, [queued.turn.unwrap()]);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_recovers_newer_stops_despite_older_legacy_sends() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let old_stop = Timestamp(T0.0 - 2);
    let newer_stop = Timestamp(T0.0 - 1);
    let mut rows = Vec::new();
    let mut sends = Vec::new();
    let mut sessions = Vec::new();
    let mut pending = None;
    for (state, has_retry) in [
        (ScheduledState::Sending, false),
        (ScheduledState::Failed, false),
        (ScheduledState::Sending, true),
    ] {
        let id = session(&kernel, cwd.path()).await;
        let row = with_usage_stop(
            kernel.sessions.get(id).await.unwrap(),
            newer_stop,
            None,
            UsageLimitKind::Unknown,
        );
        let mut legacy = seeded_usage_send(&row, T0, old_stop, 1, "legacy retry");
        legacy.created_at = old_stop;
        legacy.state = state;
        legacy.turn = Some(TurnId::new());
        if state == ScheduledState::Failed {
            legacy.error = Some(ScheduledError {
                code: "interrupted".into(),
                message: "lost during delivery".into(),
            });
        }
        let ScheduledBy::UsageLimit { stop_at, .. } = &mut legacy.created_by else {
            unreachable!();
        };
        *stop_at = None;
        sends.push(legacy);
        if has_retry {
            let retry =
                seeded_usage_send(&row, Timestamp(T0.0 + 60_000), newer_stop, 1, "newer retry");
            pending = Some(retry.clone());
            sends.push(retry);
        }
        sessions.push(id);
        rows.push(row);
    }
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends).await;

    let kernel = open_unstarted(home.path(), clock).await;
    let mut retry_counts = Vec::new();
    for id in sessions {
        let sends = usage_resumes(&kernel, id).await;
        retry_counts.push(
            sends
                .iter()
                .filter(|send| {
                    send.state == ScheduledState::Pending
                        && send.creator.is_none()
                        && matches!(send.created_by, ScheduledBy::UsageLimit {
                            stop_at: Some(at), ..
                        } if at == newer_stop)
                })
                .count(),
        );
    }
    assert_eq!(
        retry_counts,
        [1, 1, 1],
        "the newer stop gets one pending retry whether the legacy send is sending or failed"
    );
    let pending = pending.unwrap();
    assert_eq!(kernel.scheduled.get(pending.id).await.unwrap(), pending);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_legacy_retry_cannot_deliver_against_or_cancel_a_newer_stop() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let newer = seeded_usage_send(&row, Timestamp(T0.0 + 60_000), stop_at, 1, "newer retry");
    let mut legacy = seeded_usage_send(&row, T0, stop_at, 1, "legacy retry");
    let ScheduledBy::UsageLimit { stop_at, .. } = &mut legacy.created_by else {
        unreachable!();
    };
    *stop_at = None;
    legacy.created_at = Timestamp(T0.0 - 2);
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], vec![legacy.clone(), newer.clone()]).await;

    let kernel = open_unstarted(home.path(), clock).await;
    let expected = kernel.scheduled.get(newer.id).await.unwrap();
    assert_eq!(expected.state, ScheduledState::Pending);
    kernel.start_scheduled_sends();
    let refused = final_record(&kernel, legacy.id).await;
    assert_eq!(kernel.scheduled.get(newer.id).await.unwrap(), expected);
    assert_eq!(refused.state, ScheduledState::Cancelled, "{refused:?}");
    assert_eq!(refused.error.unwrap().code, "superseded");
    assert_eq!(turns_started(&kernel, id).await, []);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivered_legacy_retry_cancels_only_legacy_siblings() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let old_stop = Timestamp(T0.0 - 2);
    let newer_stop = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        newer_stop,
        None,
        UsageLimitKind::Unknown,
    );
    let newer = seeded_usage_send(&row, Timestamp(T0.0 + 60_000), newer_stop, 1, "newer retry");
    let mut legacy = seeded_usage_send(&row, T0, old_stop, 1, "legacy retry");
    let ScheduledBy::UsageLimit { stop_at, .. } = &mut legacy.created_by else {
        unreachable!();
    };
    *stop_at = None;
    let mut sibling = legacy.clone();
    sibling.id = ScheduledSendId::new();
    sibling.due_at = Timestamp(T0.0 + 60_000);
    kernel.shutdown().await;
    seed_scheduled_rows(
        home.path(),
        vec![row],
        vec![legacy.clone(), sibling.clone(), newer.clone()],
    )
    .await;

    let kernel = open_unstarted(home.path(), clock).await;
    let expected = kernel.scheduled.get(newer.id).await.unwrap();
    assert_eq!(expected.state, ScheduledState::Pending);
    kernel.start_scheduled_sends();
    let sent = final_record(&kernel, legacy.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    let turn = sent.turn.unwrap();
    crate::wait::turn_ended(&kernel, id, turn).await;
    assert_eq!(turns_started(&kernel, id).await, [turn]);
    let sibling = kernel.scheduled.get(sibling.id).await.unwrap();
    assert_eq!(sibling.state, ScheduledState::Cancelled, "{sibling:?}");
    assert_eq!(sibling.error.unwrap().code, "superseded");
    assert_eq!(kernel.scheduled.get(newer.id).await.unwrap(), expected);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_defers_a_full_quota_and_retries_after_a_slot_opens() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 + 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let fillers: Vec<_> = (0..100)
        .map(|_| seeded_client_send(&row, Timestamp(T0.0 + 3_600_000)))
        .collect();
    kernel.shutdown().await;
    clock.advance(Duration::from_millis(1));
    seed_scheduled_rows(home.path(), vec![row], fillers.clone()).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    kernel.scheduled.cancel(fillers[0].id).await.unwrap();
    kernel.start_scheduled_sends();
    clock.advance(Duration::from_secs(2));
    let retry = wait_for("the deferred usage retry after capacity opens", || async {
        usage_resumes(&kernel, id)
            .await
            .into_iter()
            .find(|send| send.state == ScheduledState::Pending)
    })
    .await;
    assert!(matches!(
        retry.created_by,
        ScheduledBy::UsageLimit {
            attempt: 1,
            stop_at: Some(at),
            ..
        } if at == stop_at
    ));
    assert_eq!(
        kernel
            .sessions
            .get(id)
            .await
            .unwrap()
            .interrupted
            .unwrap()
            .at,
        stop_at
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_deferred_retry_cancellation_does_not_recreate_after_restart() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let row = kernel.sessions.get(id).await.unwrap();
    let fillers: Vec<_> = (0..100)
        .map(|_| seeded_client_send(&row, Timestamp(T0.as_millis() + 3_600_000)))
        .collect();
    kernel.shutdown().await;

    let stop_at = Timestamp(T0.as_millis() + 1);
    clock.advance(Duration::from_millis(1));
    let row = with_usage_stop(row, stop_at, None, UsageLimitKind::Unknown);
    seed_scheduled_rows(home.path(), vec![row], fillers.clone()).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    wait_for("the capacity-deferred retry", || async {
        kernel
            .scheduled
            .is_usage_resume_deferred(id, stop_at)
            .await
            .then_some(())
    })
    .await;
    kernel.scheduled.cancel(fillers[0].id).await.unwrap();
    clock.advance(Duration::from_millis(1));

    let replacement;
    {
        let conn = rusqlite::Connection::open(Paths::new(home.path()).db).unwrap();
        conn.execute_batch("CREATE TABLE scheduled_test_failures (id BLOB NOT NULL);")
            .unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_deferred_cancel BEFORE INSERT ON scheduled_sends \
             WHEN NEW.state = 'cancelled' \
               AND COALESCE(json_extract(NEW.data, '$.created_by.kind'), '') = 'usage_limit' \
             BEGIN \
               INSERT INTO scheduled_test_failures VALUES (NEW.id); \
               SELECT RAISE(FAIL, 'injected deferred cancellation write failure'); \
             END;",
        )
        .unwrap();

        replacement = request_schedule(
            &kernel,
            &RequestCtx::internal(),
            id,
            "replacement after the reset",
            Timestamp(T0.as_millis() + 60_000),
        )
        .await;
        assert_eq!(replacement.state, ScheduledState::Pending);
        wait_for("the injected deferred cancellation failure", || async {
            kernel
                .deps
                .store
                .read(|conn| {
                    Ok(conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM scheduled_test_failures)",
                        [],
                        |row| row.get::<_, bool>(0),
                    )?)
                })
                .await
                .unwrap()
                .then_some(())
        })
        .await;
        conn.execute_batch("DROP TRIGGER fail_deferred_cancel;")
            .unwrap();
    }

    kernel.scheduled.cancel(fillers[1].id).await.unwrap();
    assert_eq!(
        usage_resumes(&kernel, id).await,
        Vec::<ScheduledSend>::new()
    );
    assert_eq!(
        kernel.scheduled.get(replacement.id).await.unwrap().state,
        ScheduledState::Pending
    );
    kernel.shutdown().await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    assert!(
        usage_resumes(&kernel, id)
            .await
            .iter()
            .all(|send| send.state != ScheduledState::Pending),
        "restart must not recreate a retry after its cancellation write failed"
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resumed_usage_stops_schedule_fixed_text_separately_from_automatic_retries() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions = [
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    for id in sessions {
        set_endpoint(&kernel, id, endpoint).await;
    }
    kernel.deps.usage_resume.set(Some(false)).await.unwrap();

    let stop_at = Timestamp(T0.0 - 1);
    let rows = futures::future::join_all(sessions.map(|id| {
        let kernel = Arc::clone(&kernel);
        async move {
            with_usage_stop(
                kernel.sessions.get(id).await.unwrap(),
                stop_at,
                None,
                UsageLimitKind::Unknown,
            )
        }
    }))
    .await;
    let existing = seeded_usage_send(
        &rows[0],
        Timestamp(T0.0 + 60_000),
        stop_at,
        3,
        "agent-edited retry text",
    );
    let mut legacy = seeded_usage_send(&rows[0], Timestamp(T0.0 + 90_000), stop_at, 1, "legacy");
    let ScheduledBy::UsageLimit {
        stop_at: legacy_stop,
        ..
    } = &mut legacy.created_by
    else {
        unreachable!();
    };
    *legacy_stop = None;
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, vec![existing.clone(), legacy.clone()]).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    assert_eq!(
        usage_resumes(&kernel, sessions[1]).await,
        Vec::<ScheduledSend>::new()
    );
    assert!(kernel.scheduled.is_usage_retry_grouped(existing.id).await);
    let results = kernel
        .scheduled
        .expedite_usage_resumes(&sessions.map(|id| (id, stop_at)), ScheduledCreator::Person)
        .await;
    let ids = results
        .into_iter()
        .map(|result| result.expect("each resumed stop gets a retry"))
        .collect::<Vec<_>>();

    let first = kernel.scheduled.get(ids[0]).await.unwrap();
    assert_eq!(first.text(), fleet_daemon::scheduled::USAGE_RESUME_TEXT);
    assert_ne!(ids[0], existing.id);
    assert!(kernel.scheduled.is_usage_retry_grouped(existing.id).await);
    assert!(!kernel.scheduled.is_usage_retry_grouped(ids[0]).await);
    assert_eq!(kernel.scheduled.get(existing.id).await.unwrap(), existing);
    let second = kernel.scheduled.get(ids[1]).await.unwrap();
    assert_eq!(
        [first.due_at, second.due_at],
        [T0, Timestamp(T0.0 + 10_000)]
    );
    assert_eq!(first.creator, Some(ScheduledCreator::Person));
    assert_eq!(second.creator, Some(ScheduledCreator::Person));
    assert!(matches!(
        first.created_by,
        ScheduledBy::UsageLimit {
            attempt: 1,
            stop_at: Some(at),
            ..
        } if at == stop_at
    ));
    assert!(matches!(
        second.created_by,
        ScheduledBy::UsageLimit {
            attempt: 1,
            stop_at: Some(at),
            ..
        } if at == stop_at
    ));
    kernel.start_scheduled_sends();
    let sent = final_record(&kernel, first.id).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    assert_eq!(sent.text(), fleet_daemon::scheduled::USAGE_RESUME_TEXT);
    for id in [existing.id, legacy.id] {
        let sibling = kernel.scheduled.get(id).await.unwrap();
        assert_eq!(
            sibling.state,
            ScheduledState::Cancelled,
            "accepted usage delivery cancels its siblings: {sibling:?}"
        );
        assert_eq!(sibling.error.unwrap().code, "superseded");
    }
    crate::wait::turn_ended(&kernel, first.session, sent.turn.unwrap()).await;
    clock.advance(Duration::from_secs(10));
    assert_eq!(
        final_record(&kernel, second.id).await.state,
        ScheduledState::Sent
    );
    clock.advance(Duration::from_secs(50));
    let superseded = final_record(&kernel, existing.id).await;
    assert_eq!(superseded.state, ScheduledState::Cancelled);
    assert_eq!(superseded.text(), existing.text());
    assert_eq!(superseded.error.unwrap().code, "superseded");
    assert_eq!(
        turns_started(&kernel, first.session).await,
        [sent.turn.unwrap()]
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_usage_resume_reuses_only_the_callers_unedited_send_due_in_time() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let agent = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(target).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], Vec::new()).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let creator = ScheduledCreator::Session {
        tree: vec![agent],
        floor: PermissionMode::Ask,
        process: None,
        notify: None,
    };
    let expedite_as = async |creator| {
        kernel
            .scheduled
            .expedite_usage_resumes(&[(target, stop_at)], creator)
            .await
            .pop()
            .unwrap()
            .unwrap()
    };
    let agent_send = expedite_as(creator.clone()).await;
    kernel
        .scheduled
        .update(
            agent_send,
            ScheduledUpdate {
                text: Some("edited by the agent".into()),
                due_at: Some(Timestamp(T0.0 + 60_000)),
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    let person_send = expedite_as(ScheduledCreator::Person).await;
    assert_ne!(person_send, agent_send, "the person must get a new send");
    let person = kernel.scheduled.get(person_send).await.unwrap();
    assert_eq!(person.creator, Some(ScheduledCreator::Person));
    assert_eq!(
        person.input,
        TurnInput::text(fleet_daemon::scheduled::USAGE_RESUME_TEXT)
    );
    assert_eq!(person.due_at, T0);
    assert_eq!(expedite_as(ScheduledCreator::Person).await, person_send);

    kernel.scheduled.cancel(person_send).await.unwrap();
    let fixed = expedite_as(creator.clone()).await;
    kernel
        .scheduled
        .update(
            fixed,
            ScheduledUpdate {
                text: Some("edited again".into()),
                due_at: None,
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    let on_time = expedite_as(creator.clone()).await;
    assert_ne!(on_time, fixed, "edited text alone disqualifies reuse");
    kernel
        .scheduled
        .update(
            on_time,
            ScheduledUpdate {
                text: None,
                due_at: Some(Timestamp(T0.0 + 60_000)),
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    let replacement = expedite_as(creator).await;
    assert_ne!(
        replacement, on_time,
        "a later due time alone disqualifies reuse"
    );
    kernel.shutdown().await;
}

/// A usage resume is fleet's "continue", never the person's own words: the
/// person pressing resume from the app records no person and no client.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_person_triggered_usage_resume_is_not_the_persons_own() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.as_millis() - 1);
    let row = with_usage_stop(
        kernel.sessions.get(target).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], Vec::new()).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let mut person = caller_ctx(Caller::Person);
    person.client.kind = fleet_protocol::handshake::ClientKind::Gui;
    let response = kernel
        .handle(
            &person,
            RequestBody::ResumeInterrupted {
                sessions: vec![target],
                all: false,
                continue_turns: true,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .expect("the person's resume is expedited");
    let ResponseBody::InterruptedOutcome(outcome) = response else {
        panic!("unexpected response: {response:?}");
    };
    assert_eq!(outcome.queued, [target]);
    let retry = usage_resumes(&kernel, target)
        .await
        .into_iter()
        .find(|send| send.creator == Some(ScheduledCreator::Person))
        .expect("the person's resume is queued");
    assert_eq!((retry.by_person, retry.client), (false, None));
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_resumed_usage_retry_is_refused_after_the_agent_creator_is_narrowed() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted_plan_fake(home.path(), Arc::clone(&clock)).await;
    let creator_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let stop_at = Timestamp(T0.as_millis() - 1);
    let row = with_usage_stop(
        kernel.sessions.get(target).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], Vec::new()).await;

    let kernel = open_unstarted_plan_fake(home.path(), Arc::clone(&clock)).await;
    let automatic = usage_resumes(&kernel, target).await.pop().unwrap();
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let response = kernel
        .handle(
            &session_ctx(creator_session, process),
            RequestBody::ResumeInterrupted {
                sessions: vec![target],
                all: false,
                continue_turns: true,
                cause: Some(InterruptionCause::UsageLimit),
            },
        )
        .await
        .expect("reachable usage stop is expedited");
    let ResponseBody::InterruptedOutcome(outcome) = response else {
        panic!("unexpected response: {response:?}");
    };
    assert_eq!(outcome.queued, [target]);

    let retry = usage_resumes(&kernel, target)
        .await
        .into_iter()
        .find(|send| send.creator.is_some())
        .expect("bulk resume queues the caller's retry");

    kernel
        .sessions
        .update_settings(
            creator_session,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .expect("creator can be narrowed before dispatch");
    kernel.start_scheduled_sends();

    let refused = final_record(&kernel, retry.id).await;
    assert_eq!(refused.state, ScheduledState::Failed);
    assert_eq!(refused.error.unwrap().code, "unauthorized");
    assert!(matches!(
        refused.creator,
        Some(ScheduledCreator::Session {
            floor: PermissionMode::Ask,
            process: Some(CreatorProcess { pid, .. }),
            ..
        }) if pid == process.pid
    ));
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    assert_eq!(kernel.scheduled.get(automatic.id).await.unwrap(), automatic);
    kernel.shutdown().await;

    let kernel = open_unstarted_plan_fake(home.path(), Arc::clone(&clock)).await;
    assert_eq!(kernel.scheduled.get(automatic.id).await.unwrap(), automatic);
    kernel.start_scheduled_sends();
    clock.advance(automatic.due_at.since(clock.now()));
    let sent = final_record(&kernel, automatic.id).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    assert_eq!(turns_started(&kernel, target).await, [sent.turn.unwrap()]);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_recreates_an_automatic_retry_even_when_the_caller_send_was_refused() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    kernel.deps.usage_resume.set(Some(false)).await.unwrap();
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], Vec::new()).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let caller_send = kernel
        .scheduled
        .expedite_usage_resumes(&[(id, stop_at)], ScheduledCreator::Unknown)
        .await
        .pop()
        .unwrap()
        .unwrap();
    kernel.start_scheduled_sends();
    let refused = final_record(&kernel, caller_send).await;
    assert_eq!(refused.error.unwrap().code, "unauthorized");
    assert_eq!(usage_resumes(&kernel, id).await.len(), 1);
    kernel.deps.usage_resume.set(Some(true)).await.unwrap();
    kernel.shutdown().await;

    let kernel = open_unstarted(home.path(), clock).await;
    let retry = usage_resumes(&kernel, id)
        .await
        .into_iter()
        .find(|send| send.creator.is_none())
        .expect("startup reconstructs the missing automatic retry");
    assert_eq!(retry.state, ScheduledState::Pending);
    assert_eq!(
        retry.due_at,
        Timestamp(T0.0 + 300_000 + usage_stagger(id, 30_000))
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_usage_resume_respects_capacity_and_deduplicates_at_capacity() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let mut sends: Vec<_> = (0..99)
        .map(|_| seeded_client_send(&row, Timestamp(T0.0 + 3_600_000)))
        .collect();
    let filler = sends[0].id;
    let automatic = seeded_usage_send(
        &row,
        Timestamp(T0.0 + 300_000),
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    sends.push(automatic.clone());
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], sends).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let expedite = || async {
        kernel
            .scheduled
            .expedite_usage_resumes(&[(id, stop_at)], ScheduledCreator::Person)
            .await
            .pop()
            .unwrap()
    };
    assert_eq!(
        expedite().await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(kernel.scheduled.get(automatic.id).await.unwrap(), automatic);
    kernel.scheduled.cancel(filler).await.unwrap();
    let expedited = expedite().await.unwrap();
    assert_ne!(expedited, automatic.id);
    let saved = kernel.scheduled.get(expedited).await.unwrap();
    clock.advance(Duration::from_secs(1));
    assert_eq!(expedite().await.unwrap(), expedited);
    assert_eq!(kernel.scheduled.get(expedited).await.unwrap(), saved);
    assert_eq!(usage_resumes(&kernel, id).await.len(), 2);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_background_save_changes_only_the_automatic_usage_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let automatic = seeded_usage_send(
        &row,
        Timestamp(T0.0 + 60_000),
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], vec![automatic.clone()]).await;

    let kernel = open_unstarted(home.path(), clock).await;
    let hit = fleet_daemon::sessions::UsageLimitHit {
        session: id,
        turn: TurnId::new(),
        resets_at: None,
        limit_kind: UsageLimitKind::Unknown,
        endpoint: None,
        stop_at,
        short_retry_after: false,
    };
    kernel.scheduled.mark_usage_limit(hit);
    let expedited = kernel
        .scheduled
        .expedite_usage_resumes(&[(id, stop_at)], ScheduledCreator::Person)
        .await
        .pop()
        .unwrap()
        .unwrap();
    let before = kernel.scheduled.get(expedited).await.unwrap();
    let auto_before = kernel.scheduled.get(automatic.id).await.unwrap();
    kernel.scheduled.usage_limited(hit);
    let saved = wait_for("the late automatic usage save", || async {
        let send = kernel.scheduled.get(automatic.id).await.unwrap();
        (send.revision > auto_before.revision).then_some(send)
    })
    .await;
    assert_eq!(kernel.scheduled.get(expedited).await.unwrap(), before);
    assert_eq!(saved.creator, None);
    assert_eq!(
        saved.due_at,
        Timestamp(T0.0 + 300_000 + usage_stagger(id, 30_000))
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expediting_an_older_stop_does_not_mutate_the_newer_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let old_stop = Timestamp(T0.as_millis() - 2);
    let current_stop = Timestamp(T0.as_millis() - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        current_stop,
        None,
        UsageLimitKind::Unknown,
    );
    let retry = seeded_usage_send(
        &row,
        Timestamp(T0.as_millis() + 60_000),
        current_stop,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], vec![retry.clone()]).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let before = kernel.scheduled.get(retry.id).await.unwrap();
    let mark = kernel.scheduled.usage_mark(id);
    let mut results = kernel
        .scheduled
        .expedite_usage_resumes(&[(id, old_stop)], ScheduledCreator::Person)
        .await;
    let error = results.pop().unwrap().expect_err("old stop is refused");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("hit a newer limit"), "{error}");

    let after = kernel.scheduled.get(retry.id).await.unwrap();
    assert_eq!(after.due_at, before.due_at);
    assert_eq!(after.updated_at, before.updated_at);
    assert_eq!(after.revision, before.revision);
    assert_eq!(after.state, before.state);
    assert_eq!(kernel.scheduled.usage_mark(id), mark);
    assert_eq!(usage_resumes(&kernel, id).await.len(), 1);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_in_flight_expedite_preserves_a_newer_usage_hit() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let old_stop = Timestamp(T0.as_millis() - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        old_stop,
        None,
        UsageLimitKind::Unknown,
    );
    let retry = seeded_usage_send(
        &row,
        Timestamp(T0.as_millis() + 60_000),
        old_stop,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], vec![retry]).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let old_mark = kernel.scheduled.usage_mark(id);
    let (persisted, release) = kernel.scheduled.expedite_persisted_gate().arm();
    let scheduled = Arc::clone(&kernel.scheduled);
    let expedite = tokio::spawn(async move {
        scheduled
            .expedite_usage_resumes(&[(id, old_stop)], ScheduledCreator::Person)
            .await
    });
    tokio::time::timeout(Duration::from_secs(20), persisted)
        .await
        .expect("expedited retry persists")
        .expect("gate reports persistence");

    let hit = fleet_daemon::sessions::UsageLimitHit {
        session: id,
        turn: TurnId::new(),
        resets_at: None,
        limit_kind: UsageLimitKind::Unknown,
        endpoint: None,
        stop_at: Timestamp(old_stop.as_millis() + 1),
        short_retry_after: false,
    };
    kernel.scheduled.mark_usage_limit(hit);
    kernel.scheduled.usage_limited(hit);
    release.send(()).expect("release the persisted expedite");
    let older = expedite.await.unwrap().pop().unwrap().unwrap();

    let newer = wait_for("the newer usage hit's retry", || async {
        usage_resumes(&kernel, id).await.into_iter().find(|send| {
            matches!(
                &send.created_by,
                ScheduledBy::UsageLimit {
                    stop_at: Some(stop_at),
                    ..
                } if *stop_at == hit.stop_at
            )
        })
    })
    .await;
    assert_eq!(newer.state, ScheduledState::Pending);
    let new_mark = kernel.scheduled.usage_mark(id);
    kernel.scheduled.supersede_usage_resume(id, old_mark).await;
    assert_eq!(
        kernel.scheduled.get(older).await.unwrap().state,
        ScheduledState::Cancelled
    );
    assert_eq!(kernel.scheduled.get(newer.id).await.unwrap(), newer);
    assert_eq!(kernel.scheduled.usage_mark(id), new_mark);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_unknown_retry_fires_at_its_expedited_time() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions = [
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    for id in sessions {
        set_endpoint(&kernel, id, endpoint).await;
    }
    let stop_at = Timestamp(T0.as_millis() - 3_600_000);
    let rows = futures::future::join_all(sessions.map(|id| {
        let kernel = Arc::clone(&kernel);
        async move {
            with_usage_stop(
                kernel.sessions.get(id).await.unwrap(),
                stop_at,
                None,
                UsageLimitKind::Unknown,
            )
        }
    }))
    .await;
    let candidate = seeded_usage_send(
        &rows[0],
        Timestamp(T0.as_millis() - 60_000),
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    let manual = seeded_usage_send(
        &rows[1],
        Timestamp(T0.as_millis() + 60_000),
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, vec![candidate.clone(), manual.clone()]).await;

    let kernel = open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    assert!(kernel.scheduled.is_usage_retry_grouped(candidate.id).await);
    assert!(kernel.scheduled.is_usage_retry_grouped(manual.id).await);
    let mut results = kernel
        .scheduled
        .expedite_usage_resumes(&[(manual.session, stop_at)], ScheduledCreator::Person)
        .await;
    let expedited = results.pop().unwrap().unwrap();
    assert_ne!(expedited, manual.id);
    assert_eq!(
        kernel.scheduled.get(expedited).await.unwrap().due_at,
        T0,
        "the first bulk resume retry is due immediately"
    );
    kernel.shutdown().await;

    let restart_clock = ManualClock::new(Timestamp(T0.as_millis() - 1));
    let kernel =
        open_unstarted_endpoint_routing_fake(home.path(), Arc::clone(&restart_clock)).await;
    let restarted = kernel.scheduled.get(expedited).await.unwrap();
    assert_eq!(restarted.due_at, T0);
    assert!(kernel.scheduled.is_usage_retry_grouped(manual.id).await);
    assert!(
        !kernel.scheduled.is_usage_retry_grouped(expedited).await,
        "a caller-requested retry stays out of automatic probe groups"
    );

    let (reached, release) = kernel.scheduled.endpoint_admission_gate().arm();
    kernel.start_scheduled_sends();
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("the automatic candidate reaches admission")
        .expect("gate reports its arrival");
    assert_eq!(
        kernel.scheduled.get(candidate.id).await.unwrap().state,
        ScheduledState::Sending
    );
    assert_eq!(
        kernel.scheduled.get(expedited).await.unwrap().state,
        ScheduledState::Pending
    );
    restart_clock.advance(restarted.due_at.since(restart_clock.now()));
    let sent = final_record(&kernel, expedited).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    release.send(()).expect("release the automatic candidate");
    let _ = final_record(&kernel, candidate.id).await;
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_does_not_recreate_cancelled_or_ambiguous_usage_retries() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let cancelled_session = session(&kernel, cwd.path()).await;
    let ambiguous_session = session(&kernel, cwd.path()).await;
    let cancelled_stop = Timestamp(T0.0 - 2);
    let ambiguous_stop = Timestamp(T0.0 - 1);
    let rows = [
        with_usage_stop(
            kernel.sessions.get(cancelled_session).await.unwrap(),
            cancelled_stop,
            None,
            UsageLimitKind::Unknown,
        ),
        with_usage_stop(
            kernel.sessions.get(ambiguous_session).await.unwrap(),
            ambiguous_stop,
            None,
            UsageLimitKind::Unknown,
        ),
    ];
    let mut cancelled = seeded_usage_send(
        &rows[0],
        Timestamp(T0.0 + 60_000),
        cancelled_stop,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    cancelled.state = ScheduledState::Cancelled;
    let mut ambiguous = seeded_usage_send(
        &rows[1],
        Timestamp(T0.0 + 60_000),
        ambiguous_stop,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    ambiguous.state = ScheduledState::Sending;
    ambiguous.turn = Some(TurnId::new());
    ambiguous.creator = Some(ScheduledCreator::Person);
    let mut sibling = seeded_usage_send(&rows[1], T0, ambiguous_stop, 1, "pending sibling");
    sibling.creator = Some(ScheduledCreator::Person);
    let sentinel = seeded_client_send(&rows[0], T0);
    kernel.shutdown().await;
    seed_scheduled_rows(
        home.path(),
        rows.to_vec(),
        vec![
            cancelled.clone(),
            ambiguous.clone(),
            sibling.clone(),
            sentinel.clone(),
        ],
    )
    .await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    assert_eq!(
        kernel.scheduled.get(cancelled.id).await.unwrap().state,
        ScheduledState::Cancelled
    );
    assert_eq!(
        kernel.scheduled.get(ambiguous.id).await.unwrap().state,
        ScheduledState::OutcomeUnknown
    );
    let sibling = kernel.scheduled.get(sibling.id).await.unwrap();
    assert_eq!(
        sibling.state,
        ScheduledState::Cancelled,
        "startup must cancel the ambiguous stop's pending sibling"
    );
    assert_eq!(sibling.error.unwrap().code, "superseded");
    for (session, stop_at) in [
        (cancelled_session, cancelled_stop),
        (ambiguous_session, ambiguous_stop),
    ] {
        assert!(
            usage_resumes(&kernel, session).await.iter().all(|send| {
                !matches!(
                    &send.created_by,
                    ScheduledBy::UsageLimit {
                        stop_at: Some(at),
                        ..
                    } if *at == stop_at && send.state == ScheduledState::Pending
                )
            }),
            "startup must preserve the existing disposition for stop {stop_at:?}"
        );
        assert_eq!(
            kernel
                .sessions
                .get(session)
                .await
                .unwrap()
                .interrupted
                .unwrap()
                .at,
            stop_at
        );
    }
    kernel.start_scheduled_sends();
    assert_eq!(
        final_record(&kernel, sentinel.id).await.state,
        ScheduledState::Sent
    );
    assert_eq!(turns_started(&kernel, ambiguous_session).await, []);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_preserves_an_old_cancelled_usage_retry_without_recreating_it() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let old_stop = Timestamp(T0.0 - 31 * 24 * 60 * 60 * 1000);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        old_stop,
        None,
        UsageLimitKind::Unknown,
    );
    let mut cancelled = seeded_usage_send(
        &row,
        Timestamp(T0.0 + 60_000),
        old_stop,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    cancelled.state = ScheduledState::Cancelled;
    cancelled.created_at = old_stop;
    cancelled.updated_at = old_stop;
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], vec![cancelled.clone()]).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let retained = kernel
        .scheduled
        .get(cancelled.id)
        .await
        .expect("an old cancelled retry stays while its usage stop is present");
    assert_eq!(retained.state, ScheduledState::Cancelled);
    assert!(
        usage_resumes(&kernel, id)
            .await
            .iter()
            .all(|send| send.state != ScheduledState::Pending),
        "a stop older than terminal history must not regain an automatic retry"
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sending_retry_loses_actor_admission_to_a_person_send() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let current_stop = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        current_stop,
        None,
        UsageLimitKind::Unknown,
    );
    let retry = seeded_usage_send(
        &row,
        T0,
        current_stop,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], vec![retry.clone()]).await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let (reached, release) = kernel.scheduled.delivery_gate().arm();
    let mut sub = subscribe(&kernel);
    kernel.start_scheduled_sends();
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("scheduled delivery reaches the gate")
        .expect("gate reports its arrival");
    assert_eq!(
        kernel.scheduled.get(retry.id).await.unwrap().state,
        ScheduledState::Sending
    );

    let response = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session: id,
                input: TurnInput::text("I'm back"),
                options: SendOptions::default(),
                source_label: None,
            },
        )
        .await
        .expect("person's send is accepted first");
    let ResponseBody::TurnStarted { turn } = response else {
        panic!("not a turn: {response:?}");
    };

    release.send(()).expect("release scheduled delivery");
    let (states, _) = states_until_final(&mut sub, retry.id).await;
    assert_eq!(states, [ScheduledState::Sending, ScheduledState::Cancelled]);
    let refused = kernel.scheduled.get(retry.id).await.unwrap();
    assert_eq!(refused.error.unwrap().code, "superseded");
    crate::wait::turn_ended(&kernel, id, turn).await;
    assert_eq!(turns_started(&kernel, id).await, [turn]);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_schedule_cancels_the_first_persisted_caller_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    kernel.deps.usage_resume.set(Some(false)).await.unwrap();
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), vec![row], Vec::new()).await;

    let kernel = open_unstarted(home.path(), clock).await;
    let (persisted, release) = kernel.scheduled.expedite_persisted_gate().arm();
    let scheduled = Arc::clone(&kernel.scheduled);
    let expedite = tokio::spawn(async move {
        scheduled
            .expedite_usage_resumes(&[(id, stop_at)], ScheduledCreator::Person)
            .await
    });
    tokio::time::timeout(Duration::from_secs(20), persisted)
        .await
        .expect("the first caller retry persists")
        .expect("gate reports persistence");

    let ctx = RequestCtx::internal();
    let mut replace = std::pin::pin!(request_schedule(
        &kernel,
        &ctx,
        id,
        "replacement after the reset",
        Timestamp(T0.0 + 60_000),
    ));
    assert!(futures::poll!(replace.as_mut()).is_pending());
    release
        .send(())
        .expect("release the persisted caller retry");
    let replacement = replace.await;
    let retry = expedite.await.unwrap().pop().unwrap().unwrap();

    let cancelled = kernel.scheduled.get(retry).await.unwrap();
    assert_eq!(cancelled.state, ScheduledState::Cancelled, "{cancelled:?}");
    assert_eq!(cancelled.error.unwrap().code, "superseded");
    assert_eq!(replacement.state, ScheduledState::Pending);
    assert_eq!(turns_started(&kernel, id).await, []);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_schedule_prefers_a_newer_stop_over_a_stale_mark() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), clock).await;
    kernel.deps.usage_resume.set(Some(false)).await.unwrap();
    let id = session(&kernel, cwd.path()).await;
    let hit_limit = async |previous| {
        failing_turn(&kernel, id, "!limit 100\n!fail limit").await;
        wait_for("the new usage-limit stop", || async {
            let row = kernel.sessions.get(id).await.unwrap();
            let stop = row.interrupted?;
            (stop.cause == InterruptionCause::UsageLimit && Some(stop.at) > previous)
                .then_some(stop.at)
        })
        .await
    };

    let old_stop = hit_limit(None).await;
    let older = kernel
        .scheduled
        .expedite_usage_resumes(&[(id, old_stop)], ScheduledCreator::Person)
        .await
        .pop()
        .unwrap()
        .unwrap();
    let old_mark = kernel.scheduled.usage_mark(id);

    let new_stop = hit_limit(Some(old_stop)).await;

    let (persisted, release) = kernel.scheduled.expedite_persisted_gate().arm();
    let scheduled = Arc::clone(&kernel.scheduled);
    let expedite = tokio::spawn(async move {
        scheduled
            .expedite_usage_resumes(&[(id, new_stop)], ScheduledCreator::Person)
            .await
    });
    tokio::time::timeout(Duration::from_secs(20), persisted)
        .await
        .expect("the newer caller retry persists")
        .expect("gate reports persistence");
    assert_eq!(kernel.scheduled.usage_mark(id), old_mark);

    let ctx = RequestCtx::internal();
    let mut replace = std::pin::pin!(request_schedule(
        &kernel,
        &ctx,
        id,
        "replacement for the newer stop",
        Timestamp(T0.0 + 60_000),
    ));
    assert!(futures::poll!(replace.as_mut()).is_pending());
    release
        .send(())
        .expect("release the persisted caller retry");
    let replacement = replace.await;
    let newer = expedite.await.unwrap().pop().unwrap().unwrap();

    assert_eq!(replacement.state, ScheduledState::Pending);
    let cancelled = kernel.scheduled.get(newer).await.unwrap();
    assert_eq!(cancelled.state, ScheduledState::Cancelled, "{cancelled:?}");
    assert_eq!(cancelled.error.unwrap().code, "superseded");
    assert_eq!(
        kernel.scheduled.get(older).await.unwrap().state,
        ScheduledState::Pending
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_replacement_schedule_preserves_a_newer_usage_hit() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_unstarted(home.path(), clock).await;
    let id = session(&kernel, cwd.path()).await;
    failing_turn(&kernel, id, "!limit 100\n!fail limit").await;
    let older = wait_for("the original usage retry", || async {
        usage_resumes(&kernel, id).await.into_iter().next()
    })
    .await;
    let old_stop = kernel
        .sessions
        .get(id)
        .await
        .unwrap()
        .interrupted
        .unwrap()
        .at;
    let old_mark = kernel.scheduled.usage_mark(id);

    let (persisted, release) = kernel.scheduled.expedite_persisted_gate().arm();
    let scheduled = Arc::clone(&kernel.scheduled);
    let expedite = tokio::spawn(async move {
        scheduled
            .expedite_usage_resumes(&[(id, old_stop)], ScheduledCreator::Person)
            .await
    });
    tokio::time::timeout(Duration::from_secs(20), persisted)
        .await
        .expect("expedited retry persists while holding the scheduler lock")
        .expect("gate reports persistence");

    let ctx = RequestCtx::internal();
    let mut replace = std::pin::pin!(request_schedule(
        &kernel,
        &ctx,
        id,
        "replacement for the original stop",
        Timestamp(T0.0 + 60_000),
    ));
    assert!(futures::poll!(replace.as_mut()).is_pending());

    let (published, resume_actor) = kernel.sessions.turn_idle_pause().arm(id);
    failing_turn(&kernel, id, "!limit 100\n!fail limit").await;
    tokio::time::timeout(Duration::from_secs(20), published)
        .await
        .expect("newer hit publishes before the scheduler lock is released")
        .expect("actor reports publication");
    let newer_stop = kernel
        .sessions
        .get(id)
        .await
        .unwrap()
        .interrupted
        .unwrap()
        .at;
    let newer_mark = kernel.scheduled.usage_mark(id);
    assert!(newer_stop > old_stop);
    assert_ne!(newer_mark, old_mark);
    resume_actor.send(()).expect("release the session actor");
    release.send(()).expect("release the scheduler lock");

    let replacement = replace.await;
    let expedited = expedite.await.unwrap().pop().unwrap().unwrap();
    assert_eq!(replacement.state, ScheduledState::Pending);
    assert_eq!(kernel.scheduled.usage_mark(id), newer_mark);
    for obsolete in [older.id, expedited] {
        let cancelled = kernel.scheduled.get(obsolete).await.unwrap();
        assert_eq!(cancelled.state, ScheduledState::Cancelled, "{cancelled:?}");
        assert_eq!(cancelled.error.unwrap().code, "superseded");
    }
    let newer = wait_for("the newer usage hit's retry", || async {
        usage_resumes(&kernel, id).await.into_iter().find(|send| {
            matches!(send.created_by, ScheduledBy::UsageLimit {
                stop_at: Some(at), ..
            } if at == newer_stop)
        })
    })
    .await;
    assert_eq!(newer.state, ScheduledState::Pending);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accepted_schedule_supersedes_a_sending_usage_retry() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let id = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(id).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let retry = seeded_usage_send(
        &row,
        T0,
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    let mut sibling = seeded_usage_send(&row, Timestamp(T0.0 + 30_000), stop_at, 1, "sibling");
    sibling.creator = Some(ScheduledCreator::Person);
    let mut legacy = sibling.clone();
    legacy.id = ScheduledSendId::new();
    let ScheduledBy::UsageLimit { stop_at, .. } = &mut legacy.created_by else {
        unreachable!();
    };
    *stop_at = None;
    kernel.shutdown().await;
    seed_scheduled_rows(
        home.path(),
        vec![row],
        vec![retry.clone(), sibling.clone(), legacy.clone()],
    )
    .await;

    let kernel = open_unstarted(home.path(), Arc::clone(&clock)).await;
    let (reached, release) = kernel.scheduled.delivery_gate().arm();
    kernel.start_scheduled_sends();
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("scheduled delivery reaches the gate")
        .expect("gate reports its arrival");
    assert_eq!(
        kernel.scheduled.get(retry.id).await.unwrap().state,
        ScheduledState::Sending
    );

    let replacement = request_schedule(
        &kernel,
        &RequestCtx::internal(),
        id,
        "replacement after the reset",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    assert_eq!(replacement.state, ScheduledState::Pending);
    release.send(()).expect("release scheduled delivery");
    for id in [sibling.id, legacy.id] {
        let pending = kernel.scheduled.get(id).await.unwrap();
        assert_eq!(
            pending.state,
            ScheduledState::Cancelled,
            "the replacement schedule cancels the pending retry: {pending:?}"
        );
        assert_eq!(pending.error.unwrap().code, "superseded");
    }

    let refused = final_record(&kernel, retry.id).await;
    assert_eq!(refused.state, ScheduledState::Cancelled, "{refused:?}");
    assert_eq!(
        refused.error.as_ref().map(|error| error.code.as_str()),
        Some("superseded")
    );
    assert_eq!(turns_started(&kernel, id).await, []);
    assert_eq!(
        kernel.scheduled.get(replacement.id).await.unwrap().state,
        ScheduledState::Pending
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_callers_can_schedule_only_within_their_creator_floor() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let ask = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let full_access = session_with_mode(&kernel, cwd.path(), PermissionMode::FullAccess).await;
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        ask,
        PermissionMode::Ask,
    );
    let caller = session_ctx(ask, process);
    let due_at = Timestamp(T0.0 + 60_000);

    let refused = kernel
        .handle(
            &caller,
            RequestBody::ScheduleSend {
                session: full_access,
                input: TurnInput::text("must be refused"),
                options: SendOptions::default(),
                due_at,
                every_s: None,
            },
        )
        .await
        .expect_err("ask caller cannot schedule for full_access");
    assert_eq!(refused.code, ErrorCode::Unauthorized);
    assert_eq!(listed(&kernel, full_access).await, Vec::new());

    let allowed = request_schedule(&kernel, &caller, ask, "same floor", due_at).await;
    assert_eq!(
        allowed.creator,
        Some(ScheduledCreator::Session {
            tree: vec![ask],
            floor: PermissionMode::Ask,
            process: Some(CreatorProcess {
                pid: process.pid,
                start_time: process.start_time,
            }),
            notify: Some(ask),
        })
    );
    assert_eq!(listed(&kernel, ask).await, [allowed]);
    kernel.shutdown().await;
}

#[test]
fn scheduled_caller_child_helper() {
    if std::env::var_os("FLEET_TEST_SCHEDULED_CHILD").is_some() {
        let mut line = String::new();
        std::io::stdin()
            .read_line(&mut line)
            .expect("parent releases scheduled caller child");
    }
}

fn scheduled_caller_child() -> (Child, ProcessIdentity) {
    let child = Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "scheduled_sends::scheduled_caller_child_helper",
            "--test-threads=1",
        ])
        .env("FLEET_TEST_SCHEDULED_CHILD", "1")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("scheduled caller child");
    let pid = child.id().expect("scheduled caller child pid");
    let process = ProcessIdentity {
        pid,
        start_time: fleet_proc::process_start_time(pid).expect("child start time"),
    };
    (child, process)
}

// The new text of an edited send is delivered with its creator's authority,
// so sharing the creator's tree is not enough: the editor must reach the
// target itself. A narrowed process in the same tree cannot rewrite what a
// full_access one scheduled for a full_access session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_editor_in_the_creator_tree_must_still_reach_the_target() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let shared = session_with_mode(&kernel, cwd.path(), PermissionMode::FullAccess).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::FullAccess).await;
    let creator_process = current_process();
    let _creator_binding = kernel.deps.credentials.bind_process(
        creator_process.pid,
        creator_process.start_time,
        shared,
        PermissionMode::FullAccess,
    );
    let (mut child, editor_process) = scheduled_caller_child();
    let _editor_binding = kernel.deps.credentials.bind_process(
        editor_process.pid,
        editor_process.start_time,
        shared,
        PermissionMode::FullAccess,
    );
    // The editor's process was narrowed: same tree, lower floor.
    kernel
        .deps
        .credentials
        .lower_floor(editor_process, PermissionMode::Ask);
    let send = request_schedule(
        &kernel,
        &session_ctx(shared, creator_process),
        target,
        "scheduled at full access",
        Timestamp(T0.0 + 60_000),
    )
    .await;

    let refused = kernel
        .handle(
            &session_ctx(shared, editor_process),
            RequestBody::UpdateScheduledSend {
                id: send.id,
                due_at: None,
                text: Some("rewritten by a narrowed process".into()),
                expected_revision: None,
            },
        )
        .await
        .expect_err("a narrowed editor rewrote a full_access send");
    assert_eq!(refused.code, ErrorCode::Unauthorized, "{}", refused.message);
    assert_eq!(
        kernel.scheduled.get(send.id).await.unwrap().text(),
        "scheduled at full access"
    );
    // The creator itself still can.
    kernel
        .handle(
            &session_ctx(shared, creator_process),
            RequestBody::UpdateScheduledSend {
                id: send.id,
                due_at: None,
                text: Some("edited by its creator".into()),
                expected_revision: None,
            },
        )
        .await
        .expect("the creator edits its own send");
    child.kill().await.ok();
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_creator_process_edits_and_narrowing_it_after_the_edit_refuses_delivery() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let shared = session_with_mode(&kernel, cwd.path(), PermissionMode::FullAccess).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::FullAccess).await;
    let creator_process = current_process();
    let _creator_binding = kernel.deps.credentials.bind_process(
        creator_process.pid,
        creator_process.start_time,
        shared,
        PermissionMode::FullAccess,
    );
    let (mut child, other_process) = scheduled_caller_child();
    let _other_binding = kernel.deps.credentials.bind_process(
        other_process.pid,
        other_process.start_time,
        shared,
        PermissionMode::FullAccess,
    );
    let send = request_schedule(
        &kernel,
        &session_ctx(shared, creator_process),
        target,
        "scheduled at full access",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    let update = |text: &str| RequestBody::UpdateScheduledSend {
        id: send.id,
        due_at: None,
        text: Some(text.into()),
        expected_revision: None,
    };

    // Another process of the same tree, at the same floor, still may not.
    let refused = kernel
        .handle(
            &session_ctx(shared, other_process),
            update("from another process"),
        )
        .await
        .expect_err("another process edited the creator's send");
    assert_eq!(refused.code, ErrorCode::Unauthorized, "{}", refused.message);

    // The creator's own process may.
    kernel
        .handle(
            &session_ctx(shared, creator_process),
            update("edited by its creator"),
        )
        .await
        .expect("the creator's process edits its own send");

    // Then the creator's process is narrowed: the edited send is refused at
    // delivery.
    kernel
        .deps
        .credentials
        .lower_floor(creator_process, PermissionMode::Ask);
    clock.advance(2 * MINUTE);
    let failed = final_record(&kernel, send.id).await;
    assert_eq!(failed.state, ScheduledState::Failed);
    assert_eq!(failed.error.unwrap().code, "unauthorized");
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());

    child.kill().await.ok();
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_creator_can_edit_its_pending_send_from_a_replacement_process() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator = session(&kernel, cwd.path()).await;
    let target = session(&kernel, cwd.path()).await;
    let (mut child, original) = scheduled_caller_child();
    let binding = kernel.deps.credentials.bind_process(
        original.pid,
        original.start_time,
        creator,
        PermissionMode::Ask,
    );
    let send = request_schedule(
        &kernel,
        &session_ctx(creator, original),
        target,
        "before restart",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    drop(binding);
    child.kill().await.unwrap();
    kernel.shutdown().await;
    drop(kernel);

    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let replacement = current_process();
    let bind = |session| {
        kernel.deps.credentials.bind_process(
            replacement.pid,
            replacement.start_time,
            session,
            PermissionMode::Ask,
        )
    };
    let edit = || RequestBody::UpdateScheduledSend {
        id: send.id,
        due_at: None,
        text: Some("after restart".into()),
        expected_revision: Some(send.revision),
    };
    let other = bind(target);
    for attributed in [target, creator] {
        let refused = kernel
            .handle(&session_ctx(attributed, replacement), edit())
            .await
            .expect_err("neither the target nor stale creator attribution grants ownership");
        assert_eq!(refused.code, ErrorCode::Unauthorized);
    }
    drop(other);

    kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            creator,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap();
    let _resumed = bind(creator);
    kernel
        .handle(&session_ctx(creator, replacement), edit())
        .await
        .expect("the resumed creator can edit its pending send");
    assert_eq!(
        kernel.scheduled.get(send.id).await.unwrap().text(),
        "after restart"
    );

    kernel
        .deps
        .credentials
        .lower_floor(replacement, PermissionMode::Plan);
    clock.advance(2 * MINUTE);
    let failed = final_record(&kernel, send.id).await;
    assert_eq!(failed.state, ScheduledState::Failed);
    assert_eq!(failed.error.unwrap().code, "unauthorized");
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_creator_tree_can_update_or_cancel_its_scheduled_sends() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let caller_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let process = current_process();
    let _caller_binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        caller_session,
        PermissionMode::Ask,
    );
    let caller = session_ctx(caller_session, process);
    let (mut child, child_process) = scheduled_caller_child();
    let _creator_binding = kernel.deps.credentials.bind_process(
        child_process.pid,
        child_process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let creator = session_ctx(creator_session, child_process);
    let due_at = Timestamp(T0.0 + 60_000);

    let person_send = request_schedule(
        &kernel,
        &caller_ctx(Caller::Person),
        caller_session,
        "person-owned",
        due_at,
    )
    .await;
    assert_eq!(person_send.creator, Some(ScheduledCreator::Person));
    let other_tree_send = request_schedule(
        &kernel,
        &creator,
        creator_session,
        "other-tree-owned",
        due_at,
    )
    .await;
    let no_creator_send = request_schedule(
        &kernel,
        &RequestCtx::internal(),
        caller_session,
        "legacy-no-creator",
        due_at,
    )
    .await;
    let unknown_creator_send = request_schedule(
        &kernel,
        &RequestCtx::internal(),
        caller_session,
        "future-creator",
        due_at,
    )
    .await;
    let process_only_send = request_schedule(
        &kernel,
        &RequestCtx::internal(),
        creator_session,
        "process-only-owner",
        due_at,
    )
    .await;
    let own_update = request_schedule(&kernel, &caller, caller_session, "own-update", due_at).await;
    let own_cancel = request_schedule(&kernel, &caller, caller_session, "own-cancel", due_at).await;

    kernel.shutdown().await;
    drop(kernel);

    // Model a pre-creator row and a row written by a future daemon. They are
    // loaded from the store before the caller attempts either mutation.
    let mut no_creator_send = no_creator_send;
    no_creator_send.creator = None;
    let mut unknown_creator_send = unknown_creator_send;
    unknown_creator_send.creator = Some(ScheduledCreator::Unknown);
    let mut process_only_send = process_only_send;
    process_only_send.creator = Some(ScheduledCreator::Session {
        tree: vec![creator_session],
        floor: PermissionMode::Ask,
        process: Some(CreatorProcess {
            pid: process.pid,
            start_time: process.start_time,
        }),
        notify: None,
    });
    {
        let store = Store::open(Paths::new(home.path()).db, StoreConfig::default()).unwrap();
        for send in [
            no_creator_send.clone(),
            unknown_creator_send.clone(),
            process_only_send.clone(),
        ] {
            store
                .write(WriteCmd::PutScheduledSend(Box::new(send)))
                .await
                .unwrap();
        }
        store.flush().await.unwrap();
    }

    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let _caller_binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        caller_session,
        PermissionMode::Ask,
    );
    let caller = session_ctx(caller_session, process);

    for (id, target_session, original_text) in [
        (person_send.id, caller_session, "person-owned"),
        (other_tree_send.id, creator_session, "other-tree-owned"),
        (no_creator_send.id, caller_session, "legacy-no-creator"),
        (unknown_creator_send.id, caller_session, "future-creator"),
    ] {
        let update = kernel
            .handle(
                &caller,
                RequestBody::UpdateScheduledSend {
                    id,
                    due_at: None,
                    text: Some("unauthorized edit".into()),
                    expected_revision: None,
                },
            )
            .await
            .expect_err("non-owner cannot update this scheduled send");
        assert_eq!(update.code, ErrorCode::Unauthorized);
        assert!(
            update.message.contains(&id.to_string()),
            "update refusal does not name scheduled send {id}: {}",
            update.message
        );
        assert!(
            update
                .message
                .contains(&format!("session {target_session}")),
            "update refusal does not name target session {target_session}: {}",
            update.message
        );
        let cancel = kernel
            .handle(&caller, RequestBody::CancelScheduledSend { id })
            .await
            .expect_err("non-owner cannot cancel this scheduled send");
        assert_eq!(cancel.code, ErrorCode::Unauthorized);
        assert!(
            cancel.message.contains(&id.to_string()),
            "cancel refusal does not name scheduled send {id}: {}",
            cancel.message
        );
        assert!(
            cancel
                .message
                .contains(&format!("session {target_session}")),
            "cancel refusal does not name target session {target_session}: {}",
            cancel.message
        );
        let still_pending = kernel.scheduled.get(id).await.unwrap();
        assert_eq!(still_pending.state, ScheduledState::Pending);
        assert_eq!(still_pending.text(), original_text);
    }

    let person = caller_ctx(Caller::Person);
    let person_updated = kernel
        .handle(
            &person,
            RequestBody::UpdateScheduledSend {
                id: other_tree_send.id,
                due_at: None,
                text: Some("person updated another tree".into()),
                expected_revision: None,
            },
        )
        .await
        .expect("person can update another tree's send");
    let ResponseBody::ScheduledSend(person_updated) = person_updated else {
        panic!("unexpected person update response: {person_updated:?}");
    };
    assert_eq!(person_updated.text(), "person updated another tree");
    let person_cancelled = kernel
        .handle(
            &person,
            RequestBody::CancelScheduledSend {
                id: other_tree_send.id,
            },
        )
        .await
        .expect("person can cancel another tree's send");
    let ResponseBody::ScheduledSend(person_cancelled) = person_cancelled else {
        panic!("unexpected person cancel response: {person_cancelled:?}");
    };
    assert_eq!(person_cancelled.state, ScheduledState::Cancelled);

    // A persisted creator process can own a send whose captured tree is
    // disjoint from this caller's current tree.
    let process_updated = kernel
        .handle(
            &caller,
            RequestBody::UpdateScheduledSend {
                id: process_only_send.id,
                due_at: None,
                text: Some("same process updated".into()),
                expected_revision: None,
            },
        )
        .await
        .expect("same process can update its send");
    let ResponseBody::ScheduledSend(process_updated) = process_updated else {
        panic!("unexpected process update response: {process_updated:?}");
    };
    assert_eq!(process_updated.text(), "same process updated");
    let process_cancelled = kernel
        .handle(
            &caller,
            RequestBody::CancelScheduledSend {
                id: process_only_send.id,
            },
        )
        .await
        .expect("same process can cancel its send");
    let ResponseBody::ScheduledSend(process_cancelled) = process_cancelled else {
        panic!("unexpected process cancel response: {process_cancelled:?}");
    };
    assert_eq!(process_cancelled.state, ScheduledState::Cancelled);

    let updated = kernel
        .handle(
            &caller,
            RequestBody::UpdateScheduledSend {
                id: own_update.id,
                due_at: None,
                text: Some("updated by owner".into()),
                expected_revision: Some(own_update.revision),
            },
        )
        .await
        .expect("creator can update its own send");
    let ResponseBody::ScheduledSend(updated) = updated else {
        panic!("unexpected update response: {updated:?}");
    };
    assert_eq!(updated.text(), "updated by owner");

    let cancelled = kernel
        .handle(
            &caller,
            RequestBody::CancelScheduledSend { id: own_cancel.id },
        )
        .await
        .expect("creator can cancel its own send");
    let ResponseBody::ScheduledSend(cancelled) = cancelled else {
        panic!("unexpected cancel response: {cancelled:?}");
    };
    assert_eq!(cancelled.state, ScheduledState::Cancelled);

    child.kill().await.expect("stop child caller");
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scheduled_send_is_refused_after_its_creator_session_is_narrowed() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig {
        plan: true,
        ..FakeConfig::default()
    })));
    let kernel = open_with(home.path(), Arc::clone(&clock), drivers).await;
    let creator_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let send = request_schedule(
        &kernel,
        &session_ctx(creator_session, process),
        target,
        "must not reach the wider target",
        Timestamp(T0.0 + 60_000),
    )
    .await;

    kernel
        .sessions
        .update_settings(
            creator_session,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .expect("narrow creator session");
    assert_eq!(
        kernel
            .sessions
            .get(creator_session)
            .await
            .unwrap()
            .permission_mode,
        PermissionMode::Plan
    );

    clock.advance(2 * MINUTE);
    let refused = final_record(&kernel, send.id).await;
    assert_eq!(refused.state, ScheduledState::Failed);
    assert_eq!(refused.error.unwrap().code, "unauthorized");
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scheduled_send_is_refused_after_its_creator_process_floor_drops() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let send = request_schedule(
        &kernel,
        &session_ctx(creator_session, process),
        target,
        "must honor the process floor",
        Timestamp(T0.0 + 60_000),
    )
    .await;

    kernel
        .deps
        .credentials
        .lower_floor(process, PermissionMode::Plan);
    assert_eq!(
        kernel.deps.credentials.sticky_floor(process),
        Some(PermissionMode::Plan)
    );
    assert_eq!(
        kernel
            .sessions
            .get(creator_session)
            .await
            .unwrap()
            .permission_mode,
        PermissionMode::Ask,
        "only the sticky process floor changed"
    );

    clock.advance(2 * MINUTE);
    let refused = final_record(&kernel, send.id).await;
    assert_eq!(refused.state, ScheduledState::Failed);
    assert_eq!(refused.error.unwrap().code, "unauthorized");
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unchanged_session_creator_can_deliver_its_scheduled_send() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let send = request_schedule(
        &kernel,
        &session_ctx(creator_session, process),
        target,
        "creator authority remains valid",
        Timestamp(T0.0 + 60_000),
    )
    .await;

    clock.advance(2 * MINUTE);
    let sent = final_record(&kernel, send.id).await;
    assert_eq!(sent.state, ScheduledState::Sent);
    let turn = sent.turn.expect("the delivered record names its turn");
    crate::wait::turn_ended(&kernel, target, turn).await;
    assert_eq!(turns_started(&kernel, target).await, [turn]);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_creator_cannot_deliver_a_persisted_scheduled_send() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let send = request_schedule(
        &kernel,
        &RequestCtx::internal(),
        target,
        "unknown creator must not send",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    kernel.shutdown().await;
    drop(kernel);

    let mut send = send;
    send.creator = Some(ScheduledCreator::Unknown);
    {
        let store = Store::open(Paths::new(home.path()).db, StoreConfig::default()).unwrap();
        store
            .write(WriteCmd::PutScheduledSend(Box::new(send.clone())))
            .await
            .unwrap();
        store.flush().await.unwrap();
    }

    let kernel = open(home.path(), Arc::clone(&clock)).await;
    clock.advance(2 * MINUTE);
    let refused = final_record(&kernel, send.id).await;
    assert_eq!(refused.state, ScheduledState::Failed);
    let error = refused
        .error
        .expect("the unknown creator refusal is recorded");
    assert_eq!(error.code, "unauthorized");
    assert!(
        error
            .message
            .contains(&format!("scheduled send {}", send.id)),
        "unknown-creator refusal does not name scheduled send {}: {}",
        send.id,
        error.message
    );
    assert!(
        error.message.contains(&format!("session {target}")),
        "unknown-creator refusal does not name target session {target}: {}",
        error.message
    );
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_due_send_waiting_on_a_busy_target_rechecks_authority_before_delivery() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let target = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let active = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), target, TurnInput::text("!wait"))
        .await
        .expect("hold target busy");
    wait_for("target turn is running", || async {
        matches!(
            kernel.sessions.get(target).await.unwrap().state,
            fleet_core::model::SessionState::Running { turn } if turn == active
        )
        .then_some(())
    })
    .await;
    let send = request_schedule(
        &kernel,
        &session_ctx(creator_session, process),
        target,
        "recheck before delivery",
        Timestamp(T0.0 + 60_000),
    )
    .await;

    // A running turn holds the send beyond two minutes.
    clock.advance(5 * MINUTE);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        kernel.scheduled.get(send.id).await.unwrap().state,
        ScheduledState::Pending
    );
    assert_eq!(turns_started(&kernel, target).await, [active]);

    // The delivery checks the creator's authority when the turn ends.
    kernel
        .sessions
        .update_settings(
            target,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::FullAccess),
            None,
        )
        .await
        .expect("raise target mode while the scheduled send waits");
    kernel
        .sessions
        .interrupt(target)
        .await
        .expect("release held target turn");
    crate::wait::turn_ended(&kernel, target, active).await;
    let refused = wait_for("the waiting send to be refused", || async {
        let current = kernel.scheduled.get(send.id).await.unwrap();
        if current.state.is_terminal() {
            Some(current)
        } else {
            clock.advance(Duration::from_secs(5));
            None
        }
    })
    .await;
    assert_eq!(refused.state, ScheduledState::Failed);
    assert_eq!(refused.error.unwrap().code, "unauthorized");
    assert_eq!(turns_started(&kernel, target).await, [active]);
    kernel.shutdown().await;
}

// A turn that starts after the scheduler's check and before delivery: the
// send goes back to pending after the race wait and is sent when the turn ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_turn_started_before_delivery_puts_the_send_back_to_pending() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let send = schedule(
        &kernel,
        target,
        "after the turn",
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    let (reached, release) = kernel.scheduled.delivery_gate().arm();
    clock.advance(2 * MINUTE);
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("the send reaches the delivery gate")
        .expect("the gate reports its arrival");
    let active = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), target, TurnInput::text("!wait"))
        .await
        .expect("hold target busy");
    wait_for("target turn is running", || async {
        matches!(
            kernel.sessions.get(target).await.unwrap().state,
            fleet_core::model::SessionState::Running { turn } if turn == active
        )
        .then_some(())
    })
    .await;
    release.send(()).expect("release the delivery");
    let back = wait_for("the send to leave sending", || async {
        let current = kernel.scheduled.get(send.id).await.unwrap();
        (current.state != ScheduledState::Sending).then_some(current)
    })
    .await;
    assert_eq!(back.state, ScheduledState::Pending, "{back:?}");

    kernel.sessions.interrupt(target).await.unwrap();
    crate::wait::turn_ended(&kernel, target, active).await;
    let sent = wait_for("the send to be sent", || async {
        let current = kernel.scheduled.get(send.id).await.unwrap();
        if current.state.is_terminal() {
            Some(current)
        } else {
            clock.advance(Duration::from_secs(5));
            None
        }
    })
    .await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recurring_failure_notices_reset_on_success_and_report_deletion() {
    use futures::FutureExt as _;

    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let other_session = session_with_mode(&kernel, cwd.path(), PermissionMode::Ask).await;
    let target = session(&kernel, cwd.path()).await;
    let process = current_process();
    let _creator = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let _other = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        other_session,
        PermissionMode::Ask,
    );
    let mut sub = subscribe(&kernel);
    let ResponseBody::ScheduledSend(send) = recurring_request(
        &kernel,
        &session_ctx(creator_session, process),
        target,
        "from one of two sessions",
        SendOptions {
            if_state: Some(vec![SessionStateKind::Parked]),
            steer: false,
        },
        60,
    )
    .await
    .unwrap() else {
        panic!("expected a scheduled send");
    };
    let notice = |body: &EventBody| {
        if let EventBody::Session { event, .. } = body
            && let EventKind::Notice { notice } = &event.kind
            && notice.code == "scheduled_send_failed"
        {
            Some((event.session, notice.message.clone()))
        } else {
            None
        }
    };
    kernel.sessions.park(creator_session).await.unwrap();
    let mut notices = Vec::new();
    let mut expected = Vec::new();
    let mut due = send.due_at;
    let reasons = [
        Some("actual state is Idle"),
        Some("actual state is Idle"),
        None,
        Some("actual state is Stopped"),
        Some("was deleted"),
    ];
    for (index, reason) in reasons.into_iter().enumerate() {
        match index {
            2 => kernel.sessions.park(target).await.unwrap(),
            3 => kernel.sessions.stop(target).await.unwrap(),
            4 => {
                let delete = WriteCmd::DeleteSession(target);
                kernel.deps.store.write(delete).await.unwrap();
            }
            _ => {}
        }
        clock.advance(MINUTE);
        let row = event_value(&mut sub, |body| {
            notices.extend(notice(body));
            match body {
                EventBody::ScheduledSendUpserted(row)
                    if row.id == send.id && (row.due_at > due || row.state.is_terminal()) =>
                {
                    Some((**row).clone())
                }
                _ => None,
            }
        })
        .await;
        due = row.due_at;
        let (state, error) = if index == 4 {
            assert_eq!(row.error.as_ref().unwrap().code, "not_found");
            (row.state, row.error)
        } else {
            assert_eq!(row.state, ScheduledState::Pending);
            let last = row.last_occurrence.unwrap();
            (last.state, last.error)
        };
        if let Some(reason) = reason {
            assert_eq!(state, ScheduledState::Failed);
            let message = error.unwrap().message;
            assert!(message.contains(reason), "{message}");
            if index != 1 {
                let text = format!(
                    "Scheduled message {} to {target} was not sent: {message}. \
                     Look at the scheduled send before you send it again.",
                    send.id
                );
                expected.push((creator_session, text));
            }
        } else {
            assert_eq!(state, ScheduledState::Sent);
        }
    }

    while !expected.iter().all(|item| notices.contains(item)) {
        notices.push(event_value(&mut sub, notice).await);
    }
    kernel.shutdown().await;
    while let Some(Some(delivery)) = sub.next().now_or_never() {
        assert!(!matches!(delivery, Delivery::Lagged));
        if let Delivery::Event(entry) = delivery {
            notices.extend(notice(&entry.body));
        }
    }
    notices.sort();
    expected.sort();
    assert_eq!(notices, expected);
}

// The session of a pending send is deleted: the scheduler drops that send
// and goes on to the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recurring_delete_does_not_stop_later_sends() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let deleted = session(&kernel, cwd.path()).await;
    let other = session(&kernel, cwd.path()).await;
    let lost = recurring(&kernel, deleted, "to a deleted session").await;
    clock.advance(MINUTE);
    let (_, last) = occurrence(&kernel, lost.id).await;
    let turn = serde_json::from_value(last["turn"].clone()).unwrap();
    crate::wait::turn_ended(&kernel, deleted, turn).await;
    let later = schedule(
        &kernel,
        other,
        "after it",
        SendOptions::default(),
        Timestamp(T0.0 + 150_000),
    )
    .await;
    kernel.sessions.park(deleted).await.unwrap();
    kernel
        .deps
        .store
        .write(WriteCmd::DeleteSession(deleted))
        .await
        .unwrap();
    clock.advance(2 * MINUTE);
    let sent = final_record(&kernel, later.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    assert!(
        kernel
            .scheduled
            .get(lost.id)
            .await
            .is_err_and(|error| error.code == ErrorCode::NotFound)
    );
    kernel.shutdown().await;
}

// The harness refuses the start as busy before it takes the input: the send
// goes back to pending, the same as when the actor is busy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_harness_busy_refusal_puts_the_send_back_to_pending() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let mut req = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Fake),
        worktree: None,
        cwd: Some(cwd.path().to_owned()),
        model: None,
        reasoning_effort: None,
        speed: None,
        permission_mode: Some(PermissionMode::Ask),
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    };
    req.harness.agent = Some("fake:busy_implement=1".into());
    let target = kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .expect("create")
        .id;
    let send = schedule(
        &kernel,
        target,
        fleet_core::plan::IMPLEMENT_PROMPT,
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(2 * MINUTE);
    // Reserved, then refused at once: wait for both writes, not for `sending`.
    let back = wait_for("the reservation and its outcome", || async {
        let current = kernel.scheduled.get(send.id).await.unwrap();
        (current.revision >= send.revision + 2 && current.state != ScheduledState::Sending)
            .then_some(current)
    })
    .await;
    assert_eq!(back.state, ScheduledState::Pending, "{back:?}");
    assert_eq!(back.turn, None);
    kernel.shutdown().await;
}

// A harness that refuses a cold start as busy puts the send back to pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_start_refused_as_busy_puts_the_send_back_to_pending() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let mut req = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Fake),
        worktree: None,
        cwd: Some(cwd.path().to_owned()),
        model: None,
        reasoning_effort: None,
        speed: None,
        permission_mode: Some(PermissionMode::Ask),
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    };
    req.harness.agent = Some("fake:busy_implement=1".into());
    let target = kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .expect("create")
        .id;
    kernel.sessions.park(target).await.unwrap();
    let send = schedule(
        &kernel,
        target,
        fleet_core::plan::IMPLEMENT_PROMPT,
        SendOptions::default(),
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(2 * MINUTE);
    let back = wait_for("the reservation and its outcome", || async {
        let current = kernel.scheduled.get(send.id).await.unwrap();
        (current.revision >= send.revision + 2 && current.state != ScheduledState::Sending)
            .then_some(current)
    })
    .await;
    assert_eq!(back.state, ScheduledState::Pending, "{back:?}");
    assert_eq!(back.turn, None);
    kernel.shutdown().await;
}

// The session of the endpoint's probe candidate is deleted: the other usage
// retry on that endpoint becomes the candidate and is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_probe_candidate_lets_the_next_usage_retry_go() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    let sessions = [
        session(&kernel, cwd.path()).await,
        session(&kernel, cwd.path()).await,
    ];
    let endpoint = create_endpoint(&kernel).await;
    for id in &sessions {
        set_endpoint(&kernel, *id, endpoint).await;
    }
    let stop_at = Timestamp(T0.0 - 3_600_000);
    let rows = futures::future::join_all(sessions.iter().map(|id| async {
        with_usage_stop(
            kernel.sessions.get(*id).await.unwrap(),
            stop_at,
            None,
            UsageLimitKind::Unknown,
        )
    }))
    .await;
    // The earlier due time makes the first one the candidate.
    let sends = [60_000, 90_000].map(|after| {
        seeded_usage_send(
            &rows[usize::from(after != 60_000)],
            Timestamp(T0.0 + after),
            stop_at,
            1,
            fleet_daemon::scheduled::USAGE_RESUME_TEXT,
        )
    });
    kernel.shutdown().await;
    seed_scheduled_rows(home.path(), rows, sends.to_vec()).await;

    let kernel = open_endpoint_routing_fake(home.path(), Arc::clone(&clock)).await;
    kernel
        .deps
        .store
        .write(WriteCmd::DeleteSession(sessions[0]))
        .await
        .unwrap();
    let sibling = wait_for("the other retry to be sent", || async {
        let current = kernel.scheduled.get(sends[1].id).await.unwrap();
        if current.state.is_terminal() {
            Some(current)
        } else {
            clock.advance(Duration::from_secs(10));
            None
        }
    })
    .await;
    assert_eq!(sibling.state, ScheduledState::Sent, "{sibling:?}");
    kernel.shutdown().await;
}

// The target's session is deleted after the send is reserved: the send is
// announced failed and its creator gets the notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_after_reservation_announces_the_failure_and_notifies() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let creator_session = session(&kernel, cwd.path()).await;
    let target = session(&kernel, cwd.path()).await;
    let process = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        process.pid,
        process.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let send = request_schedule(
        &kernel,
        &session_ctx(creator_session, process),
        target,
        "to a session deleted later",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    kernel.sessions.park(target).await.unwrap();
    let mut sub = subscribe(&kernel);
    let (reached, release) = kernel.scheduled.delivery_gate().arm();
    clock.advance(2 * MINUTE);
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("the send reaches the delivery gate")
        .expect("the gate reports its arrival");
    kernel
        .deps
        .store
        .write(WriteCmd::DeleteSession(target))
        .await
        .unwrap();
    release.send(()).expect("release the delivery");

    let (mut failed, mut notices) = (Vec::new(), Vec::new());
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(delivery) = sub.next().await {
            let Delivery::Event(e) = delivery else {
                continue;
            };
            match &*e.body {
                EventBody::ScheduledSendUpserted(record)
                    if record.id == send.id && record.state == ScheduledState::Failed =>
                {
                    failed.push(record.error.clone().map(|error| error.code));
                }
                EventBody::Session { event, .. } => {
                    if let fleet_core::event::EventKind::Notice { notice } = &event.kind
                        && notice.code == "scheduled_send_failed"
                    {
                        notices.push(event.session);
                    }
                }
                _ => {}
            }
        }
    })
    .await;
    assert_eq!(failed, [Some("not_found".into())]);
    assert_eq!(notices, [creator_session]);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn creator_tree_memory_counts_against_the_scheduler_budget_after_restart() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let stop_at = Timestamp(T0.0 - 1);
    let row = with_usage_stop(
        kernel.sessions.get(target).await.unwrap(),
        stop_at,
        None,
        UsageLimitKind::Unknown,
    );
    let automatic = seeded_usage_send(
        &row,
        Timestamp(T0.0 + 300_000),
        stop_at,
        1,
        fleet_daemon::scheduled::USAGE_RESUME_TEXT,
    );
    kernel.shutdown().await;
    drop(kernel);

    // A persisted row may contain larger input than a request can create, so
    // write this fixture directly. Its text fills the budget except for the
    // one SessionId retained by its creator tree.
    let budget = 64 * 1024 * 1024;
    let text_len = budget - std::mem::size_of::<SessionId>() - automatic.text().len();
    let send = ScheduledSend {
        id: ScheduledSendId::new(),
        session: target,
        project: None,
        input: TurnInput::text("x".repeat(text_len)),
        options: SendOptions::default(),
        due_at: Timestamp(T0.0 + 60 * 60_000),
        every_s: None,
        last_occurrence: None,
        created_by: ScheduledBy::Client {
            client: "legacy-test".into(),
        },
        creator: Some(ScheduledCreator::Session {
            tree: vec![SessionId::new()],
            floor: PermissionMode::Plan,
            process: None,
            notify: None,
        }),
        state: ScheduledState::Pending,
        turn: None,
        error: None,
        created_at: T0,
        updated_at: T0,
        revision: 0,
        by_person: false,
        client: None,
    };
    seed_scheduled_rows(home.path(), vec![row], vec![automatic.clone(), send]).await;

    let kernel = open_unstarted(home.path(), clock).await;
    let refused = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::ScheduleSend {
                session: target,
                input: TurnInput::text("x"),
                options: SendOptions::default(),
                due_at: Timestamp(T0.0 + 2 * 60 * 60_000),
                every_s: None,
            },
        )
        .await
        .expect_err("loaded creator tree exhausts the scheduler's open-record budget");
    assert_eq!(refused.code, ErrorCode::ResourceExhausted);
    let refused = kernel
        .scheduled
        .expedite_usage_resumes(
            &[(target, stop_at)],
            ScheduledCreator::Session {
                tree: vec![SessionId::new()],
                floor: PermissionMode::Ask,
                process: None,
                notify: None,
            },
        )
        .await
        .pop()
        .unwrap()
        .expect_err("a caller-created usage send must also fit the open-record budget");
    assert_eq!(refused.code, ErrorCode::ResourceExhausted);
    assert_eq!(kernel.scheduled.get(automatic.id).await.unwrap(), automatic);
    kernel.shutdown().await;
}

#[test]
fn event_bus_stats_include_scheduled_creator_tree_capacity() {
    let session = SessionId::new();
    let mut send = ScheduledSend {
        id: ScheduledSendId::new(),
        session,
        project: None,
        input: TurnInput::text("same event payload"),
        options: SendOptions::default(),
        due_at: T0,
        every_s: None,
        last_occurrence: None,
        created_by: ScheduledBy::Client {
            client: "client".into(),
        },
        creator: None,
        state: ScheduledState::Pending,
        turn: None,
        error: None,
        created_at: T0,
        updated_at: T0,
        revision: 0,
        by_person: false,
        client: None,
    };
    let without_creator = EventBus::new(Epoch(1), BusConfig::default());
    without_creator.publish(EventBody::ScheduledSendUpserted(Box::new(send.clone())));
    let base_bytes = without_creator.stats().journal_bytes;

    let tree = vec![SessionId::new(); 128];
    let tree_capacity_bytes = tree.capacity() * std::mem::size_of::<SessionId>();
    send.creator = Some(ScheduledCreator::Session {
        tree,
        floor: PermissionMode::Ask,
        process: None,
        notify: None,
    });
    let with_creator = EventBus::new(Epoch(1), BusConfig::default());
    with_creator.publish(EventBody::ScheduledSendUpserted(Box::new(send)));

    assert_eq!(
        with_creator.stats().journal_bytes - base_bytes,
        tree_capacity_bytes,
        "public journal accounting includes the retained authority snapshot"
    );
}

/// A scheduled send carries its creator's provenance: an
/// agent's is not the person's, so it does not reopen a stopped session; the
/// person's (the control) does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_persons_scheduled_send_reopens_a_stopped_session() {
    let (home, cwd) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let clock = ManualClock::new(T0);
    let kernel = open(home.path(), Arc::clone(&clock)).await;
    let target = session(&kernel, cwd.path()).await;
    let control = session(&kernel, cwd.path()).await;
    let creator_session = session(&kernel, cwd.path()).await;
    let creator = current_process();
    let _binding = kernel.deps.credentials.bind_process(
        creator.pid,
        creator.start_time,
        creator_session,
        PermissionMode::Ask,
    );
    let person = caller_ctx(Caller::Person);
    let broken = session(&kernel, cwd.path()).await;
    let due = Timestamp(T0.0 + 60_000);
    let to_failed = request_schedule(&kernel, &person, broken, "to a failed one", due).await;
    kernel.sessions.stop(broken).await.unwrap();
    let mut row = kernel.sessions.get(broken).await.unwrap();
    let reason = "boom".into();
    row.state = fleet_core::model::SessionState::Failed { reason };
    row.interrupted = Some(Box::new(Interruption {
        at: T0,
        cause: InterruptionCause::Crash,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }));
    let state = row.state.clone();
    kernel
        .deps
        .store
        .write(WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    kernel.sessions.stop(target).await.unwrap();
    kernel.sessions.stop(control).await.unwrap();
    let agents = request_schedule(
        &kernel,
        &session_ctx(creator_session, creator),
        target,
        "from an agent",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    let persons = request_schedule(
        &kernel,
        &caller_ctx(Caller::Person),
        control,
        "from the person",
        Timestamp(T0.0 + 60_000),
    )
    .await;
    clock.advance(2 * MINUTE);
    let failed = final_record(&kernel, agents.id).await;
    assert_eq!(failed.state, ScheduledState::Failed, "{failed:?}");
    assert_eq!(turns_started(&kernel, target).await, Vec::<TurnId>::new());
    assert_eq!(
        kernel.sessions.get(target).await.unwrap().state,
        fleet_core::model::SessionState::Stopped,
        "an agent's scheduled send wakes no stopped session"
    );
    let agent = session_ctx(creator_session, creator);
    let session_only = fleet_protocol::StopScope::Session;
    for scope in [session_only, fleet_protocol::StopScope::Tree] {
        let resume = RequestBody::ResumeSession { id: broken, scope };
        let refused = kernel.handle(&agent, resume).await.unwrap_err();
        assert!(refused.message.contains("only a person"), "{refused:?}");
    }
    // Nor does the recovery of interrupted sessions, automatic or asked for.
    for automatic in [true, false] {
        let (sessions, broker) = (&kernel.sessions, &kernel.broker);
        let ids = vec![broken];
        let out = sessions.resume_interrupted(&person, broker, ids, false, true, automatic);
        let out = out.await.unwrap();
        assert_eq!((out.resumed.len(), out.failed.len()), (0, 1));
    }
    let not_sent = final_record(&kernel, to_failed.id).await;
    assert_eq!(not_sent.state, ScheduledState::Failed, "{not_sent:?}");
    assert_eq!(kernel.sessions.get(broken).await.unwrap().state, state);
    let sent = final_record(&kernel, persons.id).await;
    assert_eq!(sent.state, ScheduledState::Sent, "{sent:?}");
    kernel.shutdown().await;
}
