//! Integration tests for the session manager, driven through `Kernel::open`
//! with the fake harness (and a small scripted driver for crash cases).

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::many_single_char_names,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::wait;

use wait::wait_for;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::background::{BackgroundKind, BackgroundTask};
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, ContentBlock, Decision, DecisionEffect,
    EventKind, ItemBody, Provenance, Role, ToolKind, ToolStatus, TurnInput, TurnOutcome, Usage,
};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, ProjectSource, Session, SessionState,
};
use fleet_core::{Capabilities, ProjectId, RequestId, SessionId, TurnId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::{Caller, RequestCtx};
use fleet_daemon::sessions::CompactRequest;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{
    AuthorityEpoch, CloseMode, EventSink, HarnessDriver, HarnessError, HarnessEvent,
    HarnessSession, ModelReportOrigin, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::StopScope;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{
    CreateSession, RequestBody, SendOptions, SessionFilter, SessionStateKind,
};
use fleet_protocol::response::ResponseBody;
use futures::StreamExt as _;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

// ---- rig -------------------------------------------------------------------

struct Rig {
    kernel: Arc<Kernel>,
    home: TempDir,
    cwd: TempDir,
}

fn limits(max_live: u32, max_starting: u32) -> Limits {
    Limits {
        max_live_sessions: max_live,
        max_starting,
        idle_park_after: Duration::from_secs(3600),
        ..Limits::default()
    }
}

async fn open_kernel(home: &Path, limits: Limits, drivers: DriverRegistry) -> Arc<Kernel> {
    let config = DaemonConfig {
        limits: limits.into(),
        ..DaemonConfig::default()
    };
    fleet_daemon::test_support::open(Paths::new(home), config, drivers, Supervisor::new())
        .await
        .expect("kernel opens")
}

fn fake(config: FakeConfig) -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(FakeDriver::new(config)))
}

async fn rig(limits: Limits, config: FakeConfig) -> Rig {
    rig_with(limits, fake(config)).await
}

async fn rig_with(limits: Limits, drivers: DriverRegistry) -> Rig {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open_kernel(home.path(), limits, drivers).await;
    Rig { kernel, home, cwd }
}

impl Rig {
    fn req(&self, agent: Option<&str>, prompt: Option<&str>) -> CreateSession {
        create_req(self.cwd.path(), agent, prompt)
    }

    async fn create(&self, agent: Option<&str>, prompt: Option<&str>) -> Session {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), self.req(agent, prompt))
            .await
            .expect("create")
    }

    async fn send(&self, id: SessionId, text: &str) -> Result<TurnId, ServiceError> {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.expect("get").state
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    /// Waits until the session's state satisfies `pred`.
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

    /// Waits until exactly `n` sessions hold a live harness.
    async fn wait_live(&self, n: u64) {
        let start = Instant::now();
        while self.kernel.sessions.counters().live != n {
            assert!(
                start.elapsed() < WAIT,
                "live stuck at {}",
                self.kernel.sessions.counters().live
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Waits until `n` turns have ended in total, then until nothing runs.
    async fn wait_turns_ended(&self, n: u64) {
        let start = Instant::now();
        loop {
            let stats = self.kernel.sessions.stats();
            if stats.turns_ended >= n && stats.counters.running == 0 {
                return;
            }
            assert!(
                start.elapsed() < WAIT,
                "timed out: {} of {n} turns ended",
                stats.turns_ended
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn items(&self, id: SessionId) -> Vec<fleet_core::event::Item> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let page = self
                .kernel
                .sessions
                .transcript(id, PageRequest { limit: 50, after })
                .await
                .expect("transcript");
            // These tests inspect harness output; lifecycle durability has its own contract test.
            out.extend(page.items.into_iter().filter(|i| {
                !matches!(
                    i.body,
                    ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }
                )
            }));
            match page.next {
                Some(next) => after = Some(next),
                None => return out,
            }
        }
    }
}

fn create_req(cwd: &Path, agent: Option<&str>, prompt: Option<&str>) -> CreateSession {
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
        cwd: Some(cwd.to_owned()),
        model: None,
        reasoning_effort: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: prompt.map(TurnInput::text),
    }
}

fn kind_name(state: &SessionState) -> String {
    format!("{:?}", SessionStateKind::from(state)).to_lowercase()
}

fn label(body: &EventBody) -> String {
    match body {
        EventBody::SessionUpserted(s) => format!("upsert:{}", kind_name(&s.state)),
        EventBody::Session { event, .. } => match &event.kind {
            EventKind::State { state } => format!("state:{}", kind_name(state)),
            EventKind::TurnStarted { provenance, .. } => format!("turn_started:{provenance:?}"),
            EventKind::TurnEnded { outcome, .. } => match outcome {
                TurnOutcome::Completed => "turn_ended:completed".into(),
                TurnOutcome::Interrupted => "turn_ended:interrupted".into(),
                TurnOutcome::Failed { retryable, .. } => format!("turn_ended:failed({retryable})"),
                TurnOutcome::LimitReached { .. } => "turn_ended:limit".into(),
            },
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::Message {
                    role: Role::User, ..
                } => "item:user".into(),
                ItemBody::Message {
                    role: Role::Assistant,
                    ..
                } => "item:assistant".into(),
                ItemBody::ToolCall(call) => format!("tool:{:?}", call.status),
                other => format!("item:{other:?}"),
            },
            EventKind::ApprovalRequested { .. } => "approval_requested".into(),
            EventKind::ApprovalResolved { .. } => "approval_resolved".into(),
            EventKind::Notice { notice } => format!("notice:{}", notice.code),
            other => format!("other:{other:?}"),
        },
        other => format!("other:{}", other.type_name()),
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn daemon_job_survives_idle_park_but_not_stop_or_revocation() {
    use PermissionMode::{Ask, FullAccess};
    use fleet_proc::{OrphanRegistry, SupervisorConfig};
    use fleet_protocol::request::BackgroundAction;
    use fleet_protocol::response::JobStatus;
    use std::io::Write as _;

    let home = TempDir::new().unwrap();
    let supervisor = Supervisor::with_config(SupervisorConfig {
        orphans: Some(OrphanRegistry::in_run_dir(home.path()).unwrap()),
        ..SupervisorConfig::default()
    });
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        DaemonConfig::default(),
        fake(FakeConfig::default()),
        supervisor.clone(),
    )
    .await
    .unwrap();
    let cwd = TempDir::new().unwrap();
    let path = cwd.path().join("gate");
    let mut fifo = tokio::process::Command::new("/usr/bin/mkfifo");
    assert!(fifo.arg(&path).status().await.unwrap().success());
    let mut options = std::fs::File::options();
    let mut gate = options.read(true).write(true).open(path).unwrap();
    let ctx = RequestCtx::internal();
    let sessions = &kernel.sessions;
    for end in ["sandbox", "missing", "stop", "revoke", "finish"] {
        let missing = (end == "missing").then(|| TempDir::new().unwrap());
        let mut req = create_req(missing.as_ref().unwrap_or(&cwd).path(), None, None);
        req.permission_mode = Some(if end == "sandbox" { Ask } else { FullAccess });
        let session = sessions.create(&ctx, req).await.unwrap().id;
        let call = |action| kernel.handle(&ctx, RequestBody::BackgroundJob { session, action });
        let argv = ["head", "-n", "1", "gate"].map(String::from).into();
        let start = BackgroundAction::Start { argv };
        if let Some(dir) = missing {
            drop(dir);
            let (reached, _release) = sessions.close_pauses().job_start.arm(session);
            tokio::select! {
                result = call(start) => assert_eq!(result.unwrap_err().code, ErrorCode::Unavailable),
                _ = reached => panic!("missing directory reached the start guard"),
            }
            sessions.stop(session).await.unwrap();
            continue;
        }
        if end == "sandbox" {
            assert_eq!(call(start).await.unwrap_err().code, ErrorCode::Unauthorized);
            sessions.stop(session).await.unwrap();
            continue;
        }
        if end == "stop" {
            use fleet_core::Change::Keep;
            for mode in [Ask, FullAccess] {
                sessions
                    .update_settings(session, Keep, Keep, Some(mode), None)
                    .await
                    .unwrap();
            }
        }
        let ResponseBody::BackgroundJob(job) = call(start).await.unwrap() else {
            panic!()
        };
        assert_eq!(job.status, JobStatus::Running);
        if end == "finish" {
            use fleet_daemon::ctx::{Evidence, ProcessIdentity, SessionCaller};

            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).unwrap();
            let _binding = kernel
                .deps
                .credentials
                .bind_process(pid, start_time, session, FullAccess);
            let mut agent = RequestCtx::internal();
            agent.caller = Caller::Session(SessionCaller {
                session: Some(session),
                harness: Some(ProcessIdentity { pid, start_time }),
                evidence: Evidence::Tree,
            });
            let list = RequestBody::BackgroundJob {
                session,
                action: BackgroundAction::List,
            };
            let rows = kernel.handle(&agent, list.clone()).await.unwrap();
            let mut person = RequestCtx::internal();
            person.caller = Caller::Person;
            assert_eq!(kernel.handle(&person, list).await.unwrap(), rows);
            assert_eq!(
                serde_json::to_value(rows).unwrap()["data"],
                serde_json::json!([{"id":job.id,"status":"running"}])
            );
            let (queued, release) = sessions.close_pauses().job_inspection.arm(session);
            let read = kernel.handle(
                &agent,
                RequestBody::BackgroundJob {
                    session,
                    action: BackgroundAction::Get { id: job.id.clone() },
                },
            );
            let park = async {
                queued.await.unwrap();
                assert_eq!(sessions.run_idle_park().await, 1);
                release.send(()).unwrap();
            };
            let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(read, park) })
                .await
                .unwrap();
            assert_eq!(result.unwrap_err().code, ErrorCode::Unavailable);
            assert!(
                call(BackgroundAction::Get { id: job.id.clone() })
                    .await
                    .is_ok()
            );
        } else {
            assert_eq!(sessions.run_idle_park().await, 1);
        }
        let state = sessions.get(session).await.unwrap().state;
        assert_eq!(state, SessionState::Parked);
        assert_eq!(supervisor.live_count(), 1);
        let get = BackgroundAction::Get { id: job.id.clone() };
        if end == "stop" {
            sessions.stop(session).await.unwrap();
        } else if end == "revoke" {
            let mode = Some(Ask);
            sessions
                .update_settings(
                    session,
                    fleet_core::Change::Keep,
                    fleet_core::Change::Keep,
                    mode,
                    None,
                )
                .await
                .unwrap();
        } else {
            let filter = SubscriptionFilter {
                sessions: vec![session],
                include_jobs: true,
                ..Default::default()
            };
            let mut sub = kernel.bus().subscribe(filter, None).unwrap();
            writeln!(gate, "done").unwrap();
            let events = collect_until(&mut sub, |label| label == "turn_started:System").await;
            assert!(events.contains(&EventBody::BackgroundJobFinished {
                session,
                project: None,
                id: job.id,
                status: JobStatus::Exited(0),
            }));
            let ResponseBody::BackgroundJob(result) = call(get).await.unwrap() else {
                panic!()
            };
            assert_eq!(result.stdout, "done\n");
            break;
        }
        assert!(call(get).await.is_err());
        assert_eq!(supervisor.live_count(), 0);
    }
}

async fn next_body(sub: &mut Subscription) -> EventBody {
    let deadline = Instant::now() + WAIT;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let delivery = tokio::time::timeout(left, sub.next())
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

/// Collects events until `done(label)` holds for one; returns all of them.
async fn collect_until(
    sub: &mut Subscription,
    mut done: impl FnMut(&str) -> bool,
) -> Vec<EventBody> {
    let mut out = Vec::new();
    loop {
        let body = next_body(sub).await;
        let stop = done(&label(&body));
        out.push(body);
        if stop {
            return out;
        }
    }
}

fn labels(bodies: &[EventBody]) -> Vec<String> {
    bodies.iter().filter(|b| !matches!(b, EventBody::Session { event, .. }
        if matches!(&event.kind, EventKind::ItemUpserted { item }
            if matches!(item.body, ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }))
    )).map(label).collect()
}

fn text_of(item: &fleet_core::event::Item) -> String {
    match &item.body {
        ItemBody::Message { content, .. } => content
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect(),
        _ => String::new(),
    }
}

fn allow() -> Decision {
    Decision::Selected {
        option: "allow".into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    }
}

// ---- tests -----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_with_prompt_emits_ordered_events_and_persists_transcript() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let mut sub = rig.subscribe();

    let session = rig.create(None, Some("hello world")).await;
    assert_eq!(
        session.title, "hello world",
        "title derives from the prompt"
    );
    assert_eq!(
        session.permission_mode,
        fleet_core::model::PermissionMode::Ask
    );
    assert_eq!(session.cwd, rig.cwd.path().canonicalize().unwrap());

    let mut seen_end = false;
    let events = collect_until(&mut sub, |l| {
        seen_end |= l == "turn_ended:completed";
        seen_end && l == "upsert:idle"
    })
    .await;
    assert_eq!(
        labels(&events),
        [
            "state:starting",
            "upsert:starting",
            "state:idle",
            "upsert:idle",
            "turn_started:Human",
            "state:running",
            "upsert:running",
            "item:user",
            "item:assistant",
            "item:assistant",
            "turn_ended:completed",
            "state:idle",
            "upsert:idle",
        ]
    );

    // Per-session seq is strictly increasing.
    let seqs: Vec<u64> = events
        .iter()
        .filter_map(|b| match b {
            EventBody::Session { event, .. } => Some(event.seq),
            _ => None,
        })
        .collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "seqs {seqs:?}");

    // The transcript is committed by the time TurnEnded/Idle was published.
    let items = rig.items(session.id).await;
    assert_eq!(items.len(), 2);
    assert_eq!(text_of(&items[0]), "hello world");
    assert_eq!(text_of(&items[1]), "echo: hello world");

    // Paging by one includes creation and state history, without losing the conversation.
    let mut paged = Vec::new();
    let mut after = None;
    loop {
        let page = rig
            .kernel
            .sessions
            .transcript(session.id, PageRequest { limit: 1, after })
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        paged.extend(page.items);
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    assert!(matches!(paged[0].body, ItemBody::SessionCreated { .. }));
    assert_eq!(
        paged
            .into_iter()
            .filter(|i| !matches!(
                i.body,
                ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }
            ))
            .collect::<Vec<_>>(),
        items
    );

    assert_eq!(rig.state(session.id).await, SessionState::Idle);
    let counters = rig.kernel.sessions.counters();
    assert_eq!((counters.total, counters.live, counters.running), (1, 1, 0));
    // The stored row agrees.
    let list = rig
        .kernel
        .sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap();
    assert_eq!(list.items.len(), 1);
    assert_eq!(list.items[0].state, SessionState::Idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_validates_inputs() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let ctx = RequestCtx::internal();
    let mut req = rig.req(None, None);
    req.cwd = None;
    let err = rig.kernel.sessions.create(&ctx, req).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);

    let mut req = rig.req(None, None);
    req.cwd = Some(rig.cwd.path().join("missing"));
    let err = rig.kernel.sessions.create(&ctx, req).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);

    let mut req = rig.req(None, None);
    req.harness.kind = HarnessKind::Claude;
    let err = rig.kernel.sessions.create(&ctx, req).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unsupported);

    let mut req = rig.req(None, None);
    req.endpoint = Some(fleet_core::EndpointId::new());
    let err = rig.kernel.sessions.create(&ctx, req).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);

    // Nothing leaked: no sessions, no live permits.
    let counters = rig.kernel.sessions.counters();
    assert_eq!((counters.total, counters.live), (0, 0));

    let session = rig.create(None, None).await;
    assert_eq!(session.title, "fake", "title defaults to the harness name");
    assert!(matches!(
        rig.kernel.sessions.get(SessionId::new()).await,
        Err(e) if e.code == ErrorCode::NotFound
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_turn_while_busy_conflicts() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some("fake:chunks=4,interval_ms=60"), None).await;
    let mut sub = rig.subscribe();

    let first = rig.send(session.id, "one").await.unwrap();
    let err = rig.send(session.id, "two").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict, "{err}");
    assert!(err.message.contains("already running"), "{err}");

    collect_until(&mut sub, |l| l == "turn_ended:completed").await;
    rig.wait_state(session.id, "idle", |s| *s == SessionState::Idle)
        .await;
    let second = rig.send(session.id, "three").await.unwrap();
    assert_ne!(first, second);
    collect_until(&mut sub, |l| l == "turn_ended:completed").await;

    let items = rig.items(session.id).await;
    let texts: Vec<_> = items.iter().map(text_of).collect();
    assert_eq!(texts, ["one", "echo: one", "three", "echo: three"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approval_flow_and_respond_validation() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some("fake:tools=1,approval=1"), None).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, "run it").await.unwrap();

    let events = collect_until(&mut sub, |l| l == "upsert:awaitingapproval").await;
    let request = events
        .iter()
        .find_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::ApprovalRequested { request } => Some(request.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("approval requested");
    assert_eq!(
        rig.state(session.id).await,
        SessionState::AwaitingApproval { turn: request.turn }
    );

    // Unknown request ids are rejected without bothering the harness.
    let err = rig
        .kernel
        .sessions
        .respond(session.id, fleet_core::RequestId::new(), allow())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    // Park refuses while a turn is in flight.
    let err = rig.kernel.sessions.park(session.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);

    rig.kernel
        .sessions
        .respond(session.id, request.id, allow())
        .await
        .unwrap();
    let rest = collect_until(&mut sub, |l| l == "upsert:idle").await;
    let rest = labels(&rest);
    let pos = |name: &str| {
        rest.iter()
            .position(|l| l == name)
            .unwrap_or_else(|| panic!("{name} in {rest:?}"))
    };
    assert!(pos("approval_resolved") < pos("state:running"));
    assert!(pos("state:running") < pos("turn_ended:completed"));
    assert!(pos("turn_ended:completed") < pos("state:idle"));

    let tool = rig
        .items(session.id)
        .await
        .into_iter()
        .find_map(|i| match i.body {
            ItemBody::ToolCall(c) => Some(c),
            _ => None,
        })
        .expect("tool call persisted");
    assert_eq!(tool.status, ToolStatus::Completed);

    // Nothing pending anymore.
    let err = rig
        .kernel
        .sessions
        .respond(session.id, request.id, allow())
        .await
        .unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::NotFound | ErrorCode::Conflict),
        "{err}"
    );
    // Idle sessions have nothing to interrupt or steer.
    assert_eq!(
        rig.kernel
            .sessions
            .interrupt(session.id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.kernel
            .sessions
            .steer(session.id, TurnInput::text("x"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

/// Each input the harness accepted has fleet's send record with the
/// person's words: a send, a steer into a running turn, and the first turn
/// of a cold resume. A refused send leaves none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sends_steers_and_cold_resumes_are_recorded_and_refusals_are_not() {
    use fleet_core::handoff::InputOrigin::Person;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let s = rig.create(Some("fake:chunks=1,steer=1"), None).await;
    let hello = rig.send(s.id, "hello").await.unwrap();
    crate::wait::turn_ended(&rig.kernel, s.id, hello).await;
    let held = rig.send(s.id, "hold\n!wait").await.unwrap();
    rig.wait_state(s.id, "running", |st| {
        matches!(st, SessionState::Running { .. })
    })
    .await;
    // Busy, and not a steer: refused before the harness, never recorded.
    assert!(rig.send(s.id, "refused").await.is_err());
    rig.kernel
        .sessions
        .steer(s.id, TurnInput::text("more"))
        .await
        .unwrap();
    crate::wait::turn_ended(&rig.kernel, s.id, held).await;
    rig.kernel.sessions.park(s.id).await.unwrap();
    let resumed = rig.send(s.id, "after park").await.unwrap();
    crate::wait::turn_ended(&rig.kernel, s.id, resumed).await;
    let sent = crate::send_records::wait_sent(&rig.kernel.deps.store, s.id, |s| s.len() >= 4).await;
    assert_eq!(
        crate::send_records::parts(&sent),
        [
            (Person, Some("hello")),
            (Person, Some("hold\n!wait")),
            (Person, Some("more")),
            (Person, Some("after park")),
        ]
    );
    assert_eq!(sent[2].turn, held, "the steer is recorded in its turn");
}

/// The "Sent from" source of a send: the verified caller and the client
/// kind name the interface, only the person's label is kept (cleaned), and
/// the source reaches the send record, the live user item and the
/// transcript page alike. A harness that sends its user item before the
/// proof that names it (another item id, proved after the turn) gets the
/// item sent again with its source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sends_carry_their_verified_source_live_and_on_pages() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    for agent in ["fake:chunks=1", "fake:chunks=1,late_proof=1"] {
        sends_carry_their_source(&rig, agent).await;
    }
}

async fn sends_carry_their_source(rig: &Rig, agent: &str) {
    use fleet_core::source::{MessageSource, SentSource};
    use fleet_protocol::ClientKind;

    let s = rig.create(Some(agent), None).await;
    let mut sub = rig.subscribe();
    let person = |kind| {
        let mut ctx = RequestCtx::internal();
        ctx.caller = Caller::Person;
        ctx.client.kind = kind;
        ctx
    };
    for (ctx, text, label) in [
        (person(ClientKind::Gui), "from the app", None),
        (
            person(ClientKind::Cli),
            "from the board",
            Some(" fleet\nboard\u{202E} "),
        ),
    ] {
        let body = RequestBody::SendTurn {
            session: s.id,
            input: TurnInput::text(text),
            options: fleet_protocol::request::SendOptions::default(),
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            source_label: label.map(Into::into),
        };
        let ResponseBody::TurnStarted { turn } = rig.kernel.handle(&ctx, body).await.unwrap()
        else {
            panic!("send was not started");
        };
        wait::turn_ended(&rig.kernel, s.id, turn).await;
    }
    let expected = [
        Some(SentSource::of(MessageSource::Gui)),
        Some(SentSource {
            source: MessageSource::Cli { session: None },
            label: Some("fleet board".into()),
        }),
    ];
    let store = &rig.kernel.deps.store;
    let sent = crate::send_records::wait_sent(store, s.id, |s| s.len() >= 2).await;
    let recorded: Vec<_> = sent.into_iter().map(|r| r.source).collect();
    assert_eq!(recorded, expected, "send records ({agent})");

    let is_user = |i: &fleet_core::event::Item| {
        matches!(
            i.body,
            ItemBody::Message {
                role: Role::User,
                ..
            }
        )
    };
    let paged: Vec<_> = rig
        .items(s.id)
        .await
        .into_iter()
        .filter(is_user)
        .map(|i| i.source)
        .collect();
    assert_eq!(paged, expected, "transcript page ({agent})");

    let mut live = Vec::new();
    while live.len() < 2 {
        if let EventBody::Session { event, .. } = next_body(&mut sub).await
            && event.session == s.id
            && let EventKind::ItemUpserted { item } = &event.kind
            && is_user(item)
            && item.source.is_some()
            && !live.contains(&item.source)
        {
            live.push(item.source.clone());
        }
    }
    assert_eq!(live, expected, "live upserts ({agent})");
}

/// The text blocks of every message of `items` by `role`.
fn blocks_of(items: &[fleet_core::event::Item], role: Role) -> Vec<Vec<String>> {
    items
        .iter()
        .filter_map(|item| match &item.body {
            ItemBody::Message { role: r, content } if *r == role => Some(
                content
                    .iter()
                    .filter_map(|b| match b {
                        fleet_core::event::ContentBlock::Text { text } => Some(text.clone()),
                        _ => None,
                    })
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// Focus Mode adds fleet's note to what the harness gets, and the note never
/// reaches the stored, live or paged user item or the send record; a
/// person's own words that end with the note's text keep it. The agent's
/// focused response lands in its own session as a `FocusedResponse` item.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_mode_hides_its_note_and_the_tool_writes_a_focused_response() {
    use fleet_daemon::sessions::focus::NOTE;

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let s = rig.create(Some("fake:chunks=1"), None).await;
    let focus = |on| RequestBody::UpdateSession {
        id: s.id,
        title: None,
        hidden: None,
        tab_order: None,
        pinned: None,
        focus: Some(on),
    };
    let ResponseBody::Session(row) = rig
        .kernel
        .handle(&RequestCtx::internal(), focus(true))
        .await
        .expect("focus on")
    else {
        panic!("not a session");
    };
    assert!(row.focus);
    let mut sub = rig.subscribe();
    let foreign = SessionId::new();
    let input = format!("mine {foreign}.{} {NOTE}", "b".repeat(64));
    let own = format!("mine {foreign}.[redacted] {NOTE}");
    for text in ["hello", input.as_str()] {
        let turn = rig.send(s.id, text).await.expect("send");
        wait::turn_ended(&rig.kernel, s.id, turn).await;
    }
    let items = rig.items(s.id).await;
    // The harness got the note: the fake echoes its whole input.
    assert_eq!(
        blocks_of(&items, Role::Assistant),
        [
            [format!("echo: hello\n{NOTE}")],
            [format!("echo: {own}\n{NOTE}")]
        ]
    );
    let want = vec![vec!["hello".to_owned()], vec![own.clone()]];
    assert_eq!(blocks_of(&items, Role::User), want, "transcript page");
    let sent = crate::send_records::wait_sent(&rig.kernel.deps.store, s.id, |r| r.len() >= 2).await;
    assert_eq!(
        crate::send_records::parts(&sent)
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>(),
        [Some("hello"), Some(own.as_str())],
        "send records"
    );
    let mut live = Vec::new();
    while let Ok(body) = tokio::time::timeout(Duration::from_millis(200), next_body(&mut sub)).await
    {
        if let EventBody::Session { event, .. } = body
            && let EventKind::ItemUpserted { item } = event.kind
        {
            live.push(item);
        }
    }
    let mut upserts = blocks_of(&live, Role::User);
    upserts.dedup();
    assert_eq!(upserts, want, "live upserts");

    let host = rig.kernel.broker.tool_host(s.id);
    let call = |args| {
        let host = Arc::clone(&host);
        async move {
            let out = host
                .call(
                    fleet_harness::ToolCallCtx::default(),
                    "fleet_send_focused_response",
                    args,
                )
                .await;
            serde_json::from_str::<serde_json::Value>(&out.text).expect("json")
        }
    };
    let out = call(serde_json::json!({"text": format!("  {input}  ")})).await;
    assert_eq!(out["ok"], true, "{out}");
    let id: fleet_core::ItemId = serde_json::from_value(out["item"].clone()).expect("an item id");
    let written = rig
        .items(s.id)
        .await
        .into_iter()
        .find(|item| item.id == id)
        .expect("the focused response is stored");
    assert_eq!(written.body, ItemBody::FocusedResponse { text: own });
    let empty = call(serde_json::json!({"text": "   "})).await;
    assert_eq!(empty["error"]["code"], "invalid_request", "{empty}");
}

/// Turns Focus Mode on or off for `id` as the person.
async fn set_focus(kernel: &Kernel, id: SessionId, on: bool) -> Result<ResponseBody, ServiceError> {
    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSession {
                id,
                title: None,
                hidden: None,
                tab_order: None,
                pinned: None,
                focus: Some(on),
            },
        )
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_echo_restores_text_beyond_the_handoff_limit() {
    use fleet_daemon::sessions::focus::NOTE;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let s = rig.create(Some("fake:chunks=1"), None).await;
    set_focus(&rig.kernel, s.id, true).await.expect("focus on");
    let original = format!("{}\n{NOTE}\n", "x".repeat(17 * 1024));
    let turn = rig.send(s.id, &original).await.expect("send");
    wait::turn_ended(&rig.kernel, s.id, turn).await;
    let users = blocks_of(&rig.items(s.id).await, Role::User);
    assert_eq!(users, [vec![original]]);
}

/// The focused-response tool answers only once its item is stored: a write
/// the store refuses is a `runtime_error` and leaves no item, live or
/// stored, and a retry leaves exactly one response.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_focused_response_the_store_refuses_is_a_runtime_error() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let s = rig.create(Some("fake:chunks=1"), None).await;
    let turn = rig.send(s.id, "hello").await.expect("send");
    wait::turn_ended(&rig.kernel, s.id, turn).await;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_items BEFORE INSERT ON items \
             BEGIN SELECT RAISE(FAIL, 'reject item'); END;",
        )
        .unwrap();
    let mut sub = rig.subscribe();
    let host = rig.kernel.broker.tool_host(s.id);
    let call = || async {
        let out = host
            .call(
                fleet_harness::ToolCallCtx::default(),
                "fleet_send_focused_response",
                serde_json::json!({"text": "Look at this."}),
            )
            .await;
        serde_json::from_str::<serde_json::Value>(&out.text).expect("json")
    };
    let out = call().await;
    sqlite.execute_batch("DROP TRIGGER reject_items;").unwrap();
    assert_eq!(out["error"]["code"], "runtime_error", "{out}");
    let focused =
        |item: &fleet_core::event::Item| matches!(item.body, ItemBody::FocusedResponse { .. });
    while let Ok(body) = tokio::time::timeout(Duration::from_millis(200), next_body(&mut sub)).await
    {
        if let EventBody::Session { event, .. } = body
            && let EventKind::ItemUpserted { item } = event.kind
        {
            assert!(
                !focused(&item),
                "a refused response went out live: {item:?}"
            );
        }
    }
    let out = call().await;
    assert_eq!(out["ok"], true, "{out}");
    let stored = rig.items(s.id).await.into_iter().filter(focused).count();
    assert_eq!(stored, 1, "one response after the retry");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_unproved_echo_keeps_its_note() {
    use fleet_daemon::sessions::focus::NOTE;

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some("fake:chunks=1,late_proof=1"), None).await;
    set_focus(&rig.kernel, session.id, true).await.unwrap();
    let mut sub = rig.subscribe();
    let original = "hello\n!hold-proof";
    let turn = rig.send(session.id, original).await.unwrap();
    let live = loop {
        if let EventBody::Session { event, .. } = next_body(&mut sub).await
            && let EventKind::ItemUpserted { item } = event.kind
            && item.turn == Some(turn)
            && matches!(
                item.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
        {
            break item;
        }
    };
    wait::turn_ended(&rig.kernel, session.id, turn).await;
    let want = [vec![original.to_owned(), NOTE.to_owned()]];
    assert_eq!(blocks_of(&[live], Role::User), want, "unproved live item");
    assert_eq!(
        blocks_of(&rig.items(session.id).await, Role::User),
        want,
        "unproved stored item"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_late_proof_preserves_the_original() {
    use fleet_daemon::sessions::focus::NOTE;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let s = rig.create(Some("fake:chunks=1,late_proof=1"), None).await;
    set_focus(&rig.kernel, s.id, true).await.expect("focus on");
    let own = format!("mine\n{NOTE}");
    for original in ["hello", &own] {
        let mut sub = rig.subscribe();
        let turn = rig.send(s.id, original).await.expect("send");
        let mut live = Vec::new();
        loop {
            if let EventBody::Session { event, .. } = next_body(&mut sub).await
                && let EventKind::ItemUpserted { item } = event.kind
                && item.turn == Some(turn)
                && matches!(
                    item.body,
                    ItemBody::Message {
                        role: Role::User,
                        ..
                    }
                )
            {
                let proved = item.source.is_some();
                live.push(item);
                if proved {
                    break;
                }
            }
        }
        assert!(live.len() >= 2, "the proof must follow the first upsert");
        assert_eq!(live.first().unwrap().id, live.last().unwrap().id);
        assert_eq!(
            blocks_of(&live[..1], Role::User),
            [vec![original.to_owned(), NOTE.to_owned()]],
            "unproved live item"
        );
        let want = vec![original.to_owned()];
        let stored: Vec<_> = rig
            .items(s.id)
            .await
            .into_iter()
            .filter(|item| item.turn == Some(turn))
            .collect();
        assert_eq!(
            blocks_of(&stored, Role::User).as_slice(),
            std::slice::from_ref(&want),
            "stored text after the proof"
        );
        assert_eq!(
            blocks_of(&live, Role::User).last(),
            Some(&want),
            "proved live item"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_large_echo_keeps_delivery_records() {
    use fleet_core::handoff::MAX_SENT_TEXT;
    use fleet_daemon::sessions::focus::NOTE;

    for over_cap in [false, true] {
        let rig = rig(limits(8, 4), FakeConfig::default()).await;
        let session = rig.create(Some("fake:chunks=1,late_proof=1"), None).await;
        let id = session.id;
        set_focus(&rig.kernel, id, true).await.unwrap();
        let older = rig.send(id, "older\n!hold-proof").await.unwrap();
        wait::turn_ended(&rig.kernel, id, older).await;
        let bytes = if over_cap {
            (1 << 20) + 1024
        } else {
            (1 << 20) - 1024
        };
        let original = "x".repeat(bytes);
        let turn = rig.send(id, &original).await.unwrap();
        wait::turn_ended(&rig.kernel, id, turn).await;
        let last = rig.send(id, "last").await.unwrap();
        wait::turn_ended(&rig.kernel, id, last).await;
        let records = crate::send_records::wait_sent(&rig.kernel.deps.store, id, |records| {
            records.iter().any(|record| record.turn == last)
        })
        .await;
        assert_eq!(
            records.iter().map(|record| record.turn).collect::<Vec<_>>(),
            [older, turn, last],
            "delivery records, over cap: {over_cap}"
        );
        assert_eq!(
            records[1].parts[0].text.as_deref(),
            Some(&original[..MAX_SENT_TEXT])
        );
        assert!(records[1].source.is_some());
        let users = blocks_of(&rig.items(id).await, Role::User);
        assert_eq!(users[1].first(), Some(&original));
        assert_eq!(
            users[1].get(1).map(String::as_str),
            over_cap.then_some(NOTE)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn focus_restores_both_codex_upserts() {
    let root = TempDir::new().unwrap();
    let kernel = super::compact::codex_kernel(root.path()).await;
    let id = super::compact::codex_fixture_session(&kernel, root.path())
        .await
        .id;
    for marker in ["focus-echo", "focus-echo-started"] {
        std::fs::write(root.path().join(marker), []).unwrap();
    }
    set_focus(&kernel, id, true).await.unwrap();
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let turn = kernel
        .sessions
        .send_turn(&RequestCtx::internal(), id, TurnInput::text("hello"))
        .await
        .unwrap();
    let mut live = Vec::new();
    while live.len() < 2 {
        if let EventBody::Session { event, .. } = next_body(&mut sub).await
            && let EventKind::ItemUpserted { item } = event.kind
            && item.native_id.as_deref() == Some("echo-turn/start")
        {
            live.push(item);
        }
    }
    assert_eq!(live[0].id, live[1].id);
    kernel
        .sessions
        .steer(id, TurnInput::text("finish turn"))
        .await
        .unwrap();
    wait::turn_ended(&kernel, id, turn).await;
    let item_id = live[0].id;
    let stored = kernel
        .deps
        .store
        .read(move |conn| {
            Ok(fleet_store::items::get(conn, id, item_id)?
                .expect("stored user item")
                .item)
        })
        .await
        .unwrap();
    assert_eq!(
        (
            blocks_of(&live, Role::User),
            blocks_of(&[stored], Role::User)
        ),
        (
            vec![vec!["hello".to_owned()]; 2],
            vec![vec!["hello".to_owned()]]
        ),
        "both live upserts and the stored item use the original"
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn focus_late_proof_without_an_item_releases_the_budget() {
    use fleet_core::ItemId;
    use fleet_core::event::Item;
    use fleet_daemon::sessions::focus::NOTE;

    let probe = Arc::new(Probe {
        mcp_http: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(8, 4), probe_registry(&probe, false)).await;
    rig.kernel
        .broker
        .routes()
        .set_endpoint("http://127.0.0.1:1/mcp");
    let id = rig.create(None, None).await.id;
    set_focus(&rig.kernel, id, true).await.unwrap();
    let original = "x".repeat(600 * 1024);
    let turn = rig.send(id, &original).await.unwrap();
    let sink = probe.sink(id);
    let echo = probe.start_echo.lock().unwrap().unwrap();
    sink.emit(EventKind::TurnStarted {
        turn,
        provenance: Provenance::Human,
    })
    .await
    .unwrap();
    finish_fork_source_turn(&rig.kernel, &probe, id, turn).await;
    let missing = ItemId::new();
    sink.send(HarnessEvent::InputSettled {
        echo,
        item: Some(missing),
    })
    .await
    .unwrap();
    crate::send_records::wait_sent(&rig.kernel.deps.store, id, |records| {
        records.iter().any(|record| record.echo == missing)
    })
    .await;

    let mut sub = rig.subscribe();
    let turn = rig.send(id, &original).await.unwrap();
    let echo = probe.start_echo.lock().unwrap().unwrap();
    sink.emit(EventKind::TurnStarted {
        turn,
        provenance: Provenance::Human,
    })
    .await
    .unwrap();
    sink.send(HarnessEvent::InputSettled {
        echo,
        item: Some(echo),
    })
    .await
    .unwrap();
    sink.emit(EventKind::ItemUpserted {
        item: Item {
            id: echo,
            turn: Some(turn),
            native_id: None,
            parent: None,
            body: ItemBody::Message {
                role: Role::User,
                content: vec![
                    ContentBlock::Text { text: original },
                    ContentBlock::Text { text: NOTE.into() },
                ],
            },
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
    })
    .await
    .unwrap();
    loop {
        if let EventBody::Session { event, .. } = next_body(&mut sub).await
            && let EventKind::ItemUpserted { item } = event.kind
            && item.id == echo
            && let ItemBody::Message { content, .. } = item.body
        {
            assert_eq!(
                content.len(),
                1,
                "the late proof must release the budget for the next original"
            );
            break;
        }
    }
}

#[tokio::test]
async fn focus_sends_and_forks_use_the_same_record_fields() {
    use std::collections::BTreeMap;

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let id = rig.create(Some("fake:chunks=1"), None).await.id;
    let turn = rig.send(id, "unfocused").await.unwrap();
    wait::turn_ended(&rig.kernel, id, turn).await;
    set_focus(&rig.kernel, id, true).await.unwrap();
    let (settled, release) = rig.kernel.sessions.turn_idle_pause().arm(id);
    rig.send(id, "focused").await.unwrap();
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    release.send(()).unwrap();
    let child = rig
        .kernel
        .sessions
        .fork(&RequestCtx::internal(), id)
        .await
        .unwrap();
    let store = &rig.kernel.deps.store;
    for session in [id, child.id] {
        let fields = store
            .read(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT data FROM turn_inputs WHERE session_id = ?1 ORDER BY after_seq, n",
                )?;
                let rows = stmt.query_map([session.as_bytes().as_slice()], |row| {
                    row.get::<_, Vec<u8>>(0)
                })?;
                rows.map(|row| {
                    #[expect(
                        clippy::zero_sized_map_values,
                        reason = "read the encoded keys without reading their values"
                    )]
                    let map = fleet_store::codec::decode::<BTreeMap<String, serde::de::IgnoredAny>>(
                        &row?,
                    )?;
                    Ok(map.into_keys().collect::<Vec<_>>())
                })
                .collect::<fleet_store::Result<Vec<_>>>()
            })
            .await
            .unwrap();
        assert_eq!(
            fields,
            vec![vec!["echo", "parts", "source", "turn"]; 2],
            "raw send fields for {session}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn focus_gap_repair_uses_the_start_record() {
    use fleet_daemon::sessions::focus::NOTE;
    use serde_json::{Value, json};

    for start_focused in [false, true] {
        let root = TempDir::new().unwrap();
        let kernel = super::compact::codex_kernel(root.path()).await;
        let session = super::compact::codex_fixture_session(&kernel, root.path()).await;
        let id = session.id;
        std::fs::write(root.path().join("focus-echo"), []).unwrap();
        if start_focused {
            set_focus(&kernel, id, true).await.unwrap();
        }
        let original = format!("hello\n{NOTE}");
        let turn = kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(&original))
            .await
            .unwrap();
        crate::send_records::wait_sent(&kernel.deps.store, id, |records| records.len() == 1).await;
        set_focus(&kernel, id, true).await.unwrap();
        kernel
            .sessions
            .steer(id, TurnInput::text("hello"))
            .await
            .unwrap();
        wait::turn_ended(&kernel, id, turn).await;
        crate::send_records::wait_sent(&kernel.deps.store, id, |records| records.len() == 2).await;
        kernel.sessions.park(id).await.unwrap();

        let wire = std::fs::read_to_string(root.path().join("received.jsonl")).unwrap();
        let start = wire
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|request| request["method"] == "turn/start")
            .unwrap();
        let params = &start["params"];
        assert_eq!(params["clientUserMessageId"], turn.to_string());
        let history = json!([
            {"type":"userMessage", "id":"missing-start", "clientId":params["clientUserMessageId"], "content":params["input"]},
            {"type":"userMessage", "id":"unbound", "content":[{"type":"text", "text":original}]}
        ]);
        std::fs::write(
            root.path().join("refresh-user-history.json"),
            history.to_string(),
        )
        .unwrap();
        let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).unwrap();
        db.execute(
            "INSERT INTO kv VALUES (?1, X'01')",
            [fleet_store::kv::transcript_gap_key(id)],
        )
        .unwrap();
        kernel
            .sessions
            .resume(&RequestCtx::internal(), id, StopScope::Session)
            .await
            .unwrap();
        let snapshot = kernel.sessions.open_snapshot(id, 100, false).await.unwrap();
        for native in ["missing-start", "unbound"] {
            let item = snapshot
                .items
                .iter()
                .find(|item| item.native_id.as_deref() == Some(native))
                .expect("repaired item");
            assert_eq!(
                blocks_of(std::slice::from_ref(item), Role::User),
                [if native == "missing-start" && start_focused {
                    vec![original.clone(), NOTE.to_owned()]
                } else {
                    vec![original.clone()]
                }],
                "repaired {native}, start focused: {start_focused}"
            );
        }
        kernel.shutdown().await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn focus_response_requires_the_preceding_item_write() {
    let root = TempDir::new().unwrap();
    let kernel = super::compact::codex_kernel(root.path()).await;
    let session = super::compact::codex_fixture_session(&kernel, root.path()).await;
    let id = session.id;
    std::fs::write(
        root.path().join("approval.json"),
        serde_json::json!({"frames":[{
            "method":"item/completed", "params":{"threadId":"th-0001", "turnId":"turn-0001",
                "item":{"type":"agentMessage", "id":"preceding", "text":"First item"}}
        }]})
        .to_string(),
    )
    .unwrap();
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    kernel
        .sessions
        .send_turn(&RequestCtx::internal(), id, TurnInput::text("hold"))
        .await
        .unwrap();
    let preceding = loop {
        if let EventBody::Session { event, .. } = next_body(&mut sub).await
            && let EventKind::ItemUpserted { item } = event.kind
            && item.native_id.as_deref() == Some("preceding")
        {
            break item.id;
        }
    };
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).unwrap();
    assert!(
        fleet_store::items::get(&db, id, preceding)
            .unwrap()
            .is_none()
    );
    reject_preceding_item(&db, preceding);
    let host = kernel.broker.tool_host(id);
    let out = host
        .call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_send_focused_response",
            serde_json::json!({"text":"Second item"}),
        )
        .await;
    let out: serde_json::Value = serde_json::from_str(&out.text).unwrap();
    assert_eq!(out["error"]["code"], "runtime_error", "{out}");
    loop {
        let next = sub.next();
        tokio::pin!(next);
        let std::task::Poll::Ready(Some(delivery)) = futures::poll!(next) else {
            break;
        };
        if let Delivery::Event(event) = delivery
            && let EventBody::Session { event, .. } = &*event.body
            && let EventKind::ItemUpserted { item } = &event.kind
        {
            assert!(!matches!(item.body, ItemBody::FocusedResponse { .. }));
        }
    }
    assert!(
        !fleet_store::items::page(&db, id, &fleet_store::Page::first(100))
            .unwrap()
            .rows
            .iter()
            .any(|row| matches!(row.item.body, ItemBody::FocusedResponse { .. }))
    );
    db.execute_batch("DROP TRIGGER reject_preceding").unwrap();
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_response_retry_requires_the_preceding_item_write_on_fake() {
    focus_response_with_refused_preceding_item(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_response_after_a_failed_periodic_flush() {
    focus_response_with_refused_preceding_item(true).await;
}

async fn focus_response_with_refused_preceding_item(periodic: bool) {
    let limits = Limits {
        item_flush_interval: if periodic {
            Duration::from_secs(1)
        } else {
            WAIT
        },
        ..limits(8, 4)
    };
    let rig = rig(limits, FakeConfig::default()).await;
    let session = rig.create(Some("fake:chunks=1"), None).await;
    let id = session.id;
    let mut sub = rig.subscribe();
    let turn = rig.send(id, "First item\n!wait").await.unwrap();
    let preceding = loop {
        if let EventBody::Session { event, .. } = next_body(&mut sub).await
            && let EventKind::ItemUpserted { item } = event.kind
            && item.turn == Some(turn)
            && matches!(
                item.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
        {
            break item.id;
        }
    };
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    reject_preceding_item(&db, preceding);
    assert!(
        fleet_store::items::get(&db, id, preceding)
            .unwrap()
            .is_none()
    );
    if periodic {
        tokio::time::timeout(WAIT, async {
            while rig.kernel.deps.store.stats().failed_ops == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("periodic flush failed");
    }
    let host = rig.kernel.broker.tool_host(id);
    let call = || async {
        let out = host
            .call(
                fleet_harness::ToolCallCtx::default(),
                "fleet_send_focused_response",
                serde_json::json!({"text":"Second item"}),
            )
            .await;
        serde_json::from_str::<serde_json::Value>(&out.text).unwrap()
    };
    for attempt in 1..=2 {
        let out = call().await;
        assert_eq!(
            out["error"]["code"], "runtime_error",
            "periodic: {periodic}, attempt: {attempt}, {out}"
        );
    }
    db.execute_batch("DROP TRIGGER reject_preceding").unwrap();
    let out = call().await;
    assert_eq!(out["ok"], true, "{out}");
    let items = rig.items(id).await;
    let ordered = items
        .iter()
        .filter(|item| {
            item.id == preceding || matches!(item.body, ItemBody::FocusedResponse { .. })
        })
        .collect::<Vec<_>>();
    assert_eq!(ordered.len(), 2);
    assert_eq!(ordered[0].id, preceding);
}

fn reject_preceding_item(db: &rusqlite::Connection, preceding: fleet_core::ItemId) {
    let hex_id = preceding.as_uuid().simple().to_string().to_uppercase();
    db.execute_batch(&format!(
        "CREATE TRIGGER reject_preceding BEFORE INSERT ON items \
         WHEN hex(NEW.item_id) = '{hex_id}' \
         BEGIN SELECT RAISE(FAIL, 'reject preceding item'); END;"
    ))
    .unwrap();
}

/// The fake harness with in-band tools while `tools` is set.
struct Switchable(FakeDriver, Arc<std::sync::atomic::AtomicBool>);

#[async_trait]
impl HarnessDriver for Switchable {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }
    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            in_band_tools: self.1.load(Ordering::Relaxed),
            mcp_http: false,
            ..self.0.capabilities(agent)
        }
    }
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.0.open(spec, sink).await
    }
}

/// A session in Focus Mode whose next open gets no fleet tools leaves Focus
/// Mode, and says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_without_the_tool_turns_focus_mode_off() {
    let tools = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let drivers = DriverRegistry::new().with(Arc::new(Switchable(
        FakeDriver::new(FakeConfig::default()),
        Arc::clone(&tools),
    )));
    let rig = rig_with(limits(8, 4), drivers).await;
    let s = rig.create(None, None).await;
    set_focus(&rig.kernel, s.id, true).await.expect("focus on");
    rig.kernel.sessions.park(s.id).await.expect("park");
    tools.store(false, Ordering::Relaxed);
    let mut sub = rig.subscribe();
    // The send reopens the session; this open gets no fleet tools.
    let turn = rig.send(s.id, "hello").await.expect("send");
    wait::turn_ended(&rig.kernel, s.id, turn).await;
    assert!(
        !rig.kernel.sessions.get(s.id).await.unwrap().focus,
        "focus stays on"
    );
    loop {
        if let EventBody::Session { event, .. } = next_body(&mut sub).await
            && let EventKind::Notice { notice } = event.kind
            && notice.code == "focus_mode_off"
        {
            break;
        }
    }
}

struct FocusCodex(FakeDriver);

#[async_trait]
impl HarnessDriver for FocusCodex {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Codex
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.0.capabilities(agent)
    }

    async fn open(
        &self,
        mut spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let transition = !spec.plugin_roots.is_empty();
        if spec.resume.is_none() || transition {
            spec.resume = Some(NativeRef {
                id: Some(format!("codex-{}-{transition}", spec.session)),
                extra: serde_json::json!({
                    "dynamic_tools": ["fleet_delegate", "fleet_send_focused_response"],
                }),
            });
        }
        self.0.open(spec, sink).await
    }
}

async fn parked_codex_in_focus_mode() -> (Rig, SessionId, NativeRef) {
    let drivers = DriverRegistry::new().with(Arc::new(FocusCodex(FakeDriver::default())));
    let rig = rig_with(limits(8, 4), drivers).await;
    let mut req = rig.req(None, None);
    req.harness = HarnessRef::new(HarnessKind::Codex);
    let id = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap()
        .id;
    let turn = rig.send(id, "hello").await.unwrap();
    wait::turn_ended(&rig.kernel, id, turn).await;
    set_focus(&rig.kernel, id, true).await.unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    let mut row = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(row.state, SessionState::Parked);
    assert!(row.focus);
    assert!(row.native.id.is_some());
    row.native.extra = serde_json::json!({"dynamic_tools": ["fleet_delegate"]});
    let native = row.native.clone();
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    (rig, id, native)
}

fn is_focus_off_notice(body: &EventBody, id: SessionId) -> bool {
    let EventBody::Session { event, .. } = body else {
        return false;
    };
    event.session == id
        && matches!(&event.kind, EventKind::Notice { notice } if notice.code == "focus_mode_off")
}

async fn assert_no_focus_off_notice(sub: &mut Subscription, id: SessionId) {
    while let Ok(body) = tokio::time::timeout(Duration::from_millis(200), next_body(sub)).await {
        assert!(
            !is_focus_off_notice(&body, id),
            "Unexpected Focus Mode notice"
        );
    }
}

/// A plugin transition keeps Focus Mode on when the new thread declares the current tools.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plugin_transition_keeps_focus_mode_when_the_new_thread_has_the_tool() {
    use fleet_core::plugins::{PluginPatch, PluginSource};
    use fleet_daemon::plugins::SelectionChange;

    let (rig, id, native) = parked_codex_in_focus_mode().await;
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fleet-plugins/tests/fixtures/codeword/codex");
    let (plugin, _) = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path { path, root: None })
        .await
        .unwrap();
    rig.kernel
        .sessions
        .change_plugins(
            id,
            SelectionChange::Patch(PluginPatch {
                enable: vec![plugin.name],
                ..PluginPatch::default()
            }),
        )
        .await
        .unwrap();
    let mut sub = rig.subscribe();
    let turn = rig.send(id, "hello").await.unwrap();
    wait::turn_ended(&rig.kernel, id, turn).await;
    let row = rig.kernel.sessions.get(id).await.unwrap();
    assert!(row.native.id.is_some());
    assert_ne!(row.native.id, native.id);
    assert_eq!(
        row.native.extra["dynamic_tools"],
        serde_json::json!(["fleet_delegate", "fleet_send_focused_response"])
    );
    assert!(row.focus, "Focus Mode is off");
    assert_no_focus_off_notice(&mut sub, id).await;
}

/// A failed handoff keeps Focus Mode on and emits no `focus_mode_off` notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_handoff_keeps_focus_mode_and_posts_no_off_notice() {
    use fleet_core::Change;
    use fleet_protocol::HandoffChange;

    let drivers = fake(FakeConfig::default()).with(Arc::new(ProbeDriver {
        probe: Arc::new(Probe::default()),
        resume: false,
        kind: HarnessKind::Claude,
    }));
    let rig = rig_with(limits(8, 4), drivers).await;
    let id = rig.create(None, None).await.id;
    set_focus(&rig.kernel, id, true).await.unwrap();
    let turn = rig.send(id, "hello").await.unwrap();
    wait::turn_ended(&rig.kernel, id, turn).await;
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            id,
            HandoffChange::Queue {
                harness: HarnessRef::new(HarnessKind::Claude),
                force: false,
                covers: None,
            },
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    rig.kernel.sessions.fail_next_handoff_commits(2);
    let mut sub = rig.subscribe();
    let error = rig
        .send(id, "switch")
        .await
        .expect_err("handoff commit failed");
    assert!(error.not_sent, "{error:?}");
    let row = wait_for("handoff session parked", || async {
        if rig.kernel.sessions.is_live(id) {
            return None;
        }
        let row = rig.kernel.sessions.get(id).await.unwrap();
        (row.state == SessionState::Parked).then_some(row)
    })
    .await;
    assert_eq!(row.harness.kind, HarnessKind::Fake);
    assert!(
        row.handoff
            .is_some_and(|handoff| handoff.applying.is_some())
    );
    assert!(row.focus);
    assert_no_focus_off_notice(&mut sub, id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_enable_waiting_for_handoff_requires_the_new_grant() {
    use fleet_core::Change;
    use fleet_protocol::HandoffChange;

    let probe = Arc::new(Probe {
        gate: Some(Gate::new()),
        ..Probe::default()
    });
    let drivers = fake(FakeConfig::default()).with(Arc::new(ProbeDriver {
        probe: Arc::clone(&probe),
        resume: false,
        kind: HarnessKind::Claude,
    }));
    let rig = rig_with(limits(8, 4), drivers).await;
    let session = rig.create(None, None).await;
    let id = session.id;
    set_focus(&rig.kernel, id, true).await.unwrap();
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            id,
            HandoffChange::Queue {
                harness: HarnessRef::new(HarnessKind::Claude),
                force: false,
                covers: None,
            },
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    let kernel = Arc::clone(&rig.kernel);
    let send = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text("switch"))
            .await
    });
    let gate = probe.gate.as_ref().unwrap();
    gate.wait().await;
    let enable = rig
        .kernel
        .sessions
        .update_with_pin(id, None, None, None, None, Some(true));
    tokio::pin!(enable);
    assert!(futures::poll!(&mut enable).is_pending());
    gate.release.add_permits(1);
    send.await.unwrap().unwrap();
    let kernel_error = set_focus(&rig.kernel, id, true).await.unwrap_err();
    let error = enable.await.expect_err("the new agent got no tool");
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert_eq!(error.message, kernel_error.message);
    assert_eq!(error.unsupported_feature, kernel_error.unsupported_feature);
    let row = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(row.harness.kind, HarnessKind::Claude);
    assert!(!row.focus);
}

/// The fake harness as an agent with no in-band tools that reaches fleet's
/// tools only over HTTP MCP (as an ACP agent does).
struct HttpOnly(FakeDriver);

#[async_trait]
impl HarnessDriver for HttpOnly {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }
    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            in_band_tools: false,
            mcp_http: true,
            ..self.0.capabilities(agent)
        }
    }
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.0.open(spec, sink).await
    }
}

/// A live session that got no fleet tools at its open (no HTTP route was
/// served then) cannot be put in Focus Mode, even once a route is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_mode_needs_the_tool_the_live_session_got() {
    let drivers =
        DriverRegistry::new().with(Arc::new(HttpOnly(FakeDriver::new(FakeConfig::default()))));
    let rig = rig_with(limits(8, 4), drivers).await;
    let s = rig.create(None, None).await;
    let turn = rig.send(s.id, "hello").await.expect("send");
    wait::turn_ended(&rig.kernel, s.id, turn).await;
    rig.kernel
        .broker
        .routes()
        .set_endpoint("http://127.0.0.1:9/mcp");
    let refused = set_focus(&rig.kernel, s.id, true)
        .await
        .expect_err("refused");
    assert_eq!(refused.code, ErrorCode::Unsupported, "{}", refused.message);
    set_focus(&rig.kernel, s.id, false)
        .await
        .expect("off works");
}

/// Focus Mode is refused for a session whose agent cannot get the tool (fleet
/// tools off), with the reason; turning it off always works.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focus_mode_is_refused_where_the_tool_cannot_reach() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let config = DaemonConfig {
        limits: limits(8, 4).into(),
        delegation: false,
        ..DaemonConfig::default()
    };
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        config,
        fake(FakeConfig::default()),
        Supervisor::new(),
    )
    .await
    .expect("kernel opens");
    let s = kernel
        .sessions
        .create(&RequestCtx::internal(), create_req(cwd.path(), None, None))
        .await
        .expect("create");
    let focus = |on| RequestBody::UpdateSession {
        id: s.id,
        title: None,
        hidden: None,
        tab_order: None,
        pinned: None,
        focus: Some(on),
    };
    let refused = kernel
        .handle(&RequestCtx::internal(), focus(true))
        .await
        .expect_err("refused");
    assert_eq!(refused.code, ErrorCode::Unsupported);
    assert!(
        refused.message.contains("Focus Mode is not available"),
        "{}",
        refused.message
    );
    assert!(!kernel.sessions.get(s.id).await.unwrap().focus);
    let ResponseBody::Session(row) = kernel
        .handle(&RequestCtx::internal(), focus(false))
        .await
        .expect("off always works")
    else {
        panic!("not a session");
    };
    assert!(!row.focus);
    kernel.shutdown().await;
}

/// A late proof corrects the live item whatever its size, at the bound of
/// 64 ids the actor keeps for items that went out with no source: the
/// newest 64 get a live correction, and an id that dropped out gets its
/// source on the transcript page only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_proofs_correct_large_and_many_live_items() {
    use fleet_core::source::{MessageSource, SentSource};
    use fleet_protocol::ClientKind;
    use std::collections::BTreeSet;

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let s = rig.create(Some("fake:chunks=1,late_proof=1"), None).await;
    let mut sub = rig.subscribe();
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Person;
    ctx.client.kind = ClientKind::Gui;
    let send = |text: String| {
        let (kernel, ctx) = (Arc::clone(&rig.kernel), ctx.clone());
        async move {
            let body = RequestBody::SendTurn {
                session: s.id,
                input: TurnInput::text(text),
                options: fleet_protocol::request::SendOptions::default(),
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                source_label: None,
            };
            kernel.handle(&ctx, body).await.expect("send")
        }
    };
    // Two held proofs, then 61 prompts the harness does not take (their
    // records go, their ids stay), one over 64 KiB, held too, and a last one
    // that releases every held proof: 65 ids, so the first drops out and the
    // second is exactly the 64th newest.
    let texts = [
        "first\n!hold-proof".to_owned(),
        "second\n!hold-proof".into(),
    ]
    .into_iter()
    .chain((0..61).map(|n| format!("not taken {n}\n!drop-proof")))
    .chain([
        format!("{}\n!hold-proof", "x".repeat(65 * 1024)),
        "last".into(),
    ]);
    for text in texts {
        let ResponseBody::TurnStarted { turn } = send(text).await else {
            panic!("the send did not start");
        };
        wait::turn_ended(&rig.kernel, s.id, turn).await;
    }
    let store = &rig.kernel.deps.store;
    let sent = crate::send_records::wait_sent(store, s.id, |s| s.len() >= 4).await;
    let gui = Some(SentSource::of(MessageSource::Gui));
    assert!(sent.iter().all(|r| r.source == gui), "send records");
    let items = [sent[0].echo, sent[1].echo, sent[2].echo, sent[3].echo];
    let [_, _, large, last] = items;
    let mut live = BTreeSet::new();
    let _ = tokio::time::timeout(WAIT, async {
        while !(live.contains(&large) && live.contains(&last)) {
            if let Some(Delivery::Event(e)) = sub.next().await
                && let EventBody::Session { event, .. } = &*e.body
                && event.session == s.id
                && let EventKind::ItemUpserted { item } = &event.kind
                && item.source == gui
            {
                live.insert(item.id);
            }
        }
    })
    .await;
    // The proofs come oldest first, so the first one's would have come by now.
    assert_eq!(
        items.map(|id| live.contains(&id)),
        [false, true, true, true],
        "live corrections of the first (dropped out), second, large and last"
    );
    let paged: Vec<_> = rig
        .items(s.id)
        .await
        .into_iter()
        .filter(|i| items.contains(&i.id))
        .map(|i| i.source)
        .collect();
    assert_eq!(paged, vec![gui; 4], "transcript page");
}

#[tokio::test]
async fn fork_registration_publishes_inherited_send_records() {
    use crate::send_records::{parts, read_sent};
    use fleet_core::handoff::InputOrigin::Person;

    let rig = rig(limits(4, 4), FakeConfig::default()).await;
    let source = rig.create(Some("fake:chunks=1"), None).await;
    let (settled, release) = rig.kernel.sessions.turn_idle_pause().arm(source.id);
    let turn = rig.send(source.id, "remember the plan").await.unwrap();
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();

    let store = &rig.kernel.deps.store;
    let source_id = source.id;
    assert!(
        !store
            .read(move |conn| fleet_store::forks::history_pending(conn, source_id))
            .await
            .unwrap()
    );
    let sent = read_sent(store, source.id).await;
    assert_eq!(parts(&sent), [(Person, Some("remember the plan"))]);
    assert_eq!(sent[0].turn, turn);
    release.send(()).unwrap();

    let child = rig
        .kernel
        .sessions
        .fork(&RequestCtx::internal(), source.id)
        .await
        .unwrap();
    assert_eq!(read_sent(store, child.id).await, sent);
}

/// The origin of a session's first prompt is its creator's: an agent's
/// prompt is a requester's, never the person's words.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agents_initial_prompt_is_recorded_as_a_requesters() {
    use fleet_core::handoff::InputOrigin::{Person, Requester};
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Session(fleet_daemon::ctx::SessionCaller {
        session: Some(SessionId::new()),
        harness: Some(fleet_daemon::ctx::ProcessIdentity {
            pid: 4242,
            start_time: 0,
        }),
        evidence: fleet_daemon::ctx::Evidence::Tree,
    });
    let by_agent = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, Some("agent task")))
        .await
        .unwrap();
    let by_person = rig.create(None, Some("person task")).await;
    let store = &rig.kernel.deps.store;
    let agent = crate::send_records::wait_sent(store, by_agent.id, |s| !s.is_empty()).await;
    assert_eq!(
        crate::send_records::parts(&agent),
        [(Requester, Some("agent task"))]
    );
    let person = crate::send_records::wait_sent(store, by_person.id, |s| !s.is_empty()).await;
    assert_eq!(
        crate::send_records::parts(&person),
        [(Person, Some("person task"))]
    );
}

/// Plan feedback is the person's words only when the person sent it: an
/// agent's (approval is not person-only) is recorded as fleet text, for a
/// live session and for a parked one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agents_plan_feedback_is_not_recorded_as_the_persons_words() {
    use fleet_core::handoff::InputOrigin::Fleet;
    use fleet_core::plan;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let feedback = |text: &str| pick(plan::KEEP_PLANNING, DecisionEffect::DenyOnce, Some(text));
    let (live, request) = planned(&rig).await;
    rig.kernel
        .sessions
        .respond_as(live.id, request.id, feedback("agent feedback"), false)
        .await
        .unwrap();
    let (parked, request) = planned(&rig).await;
    rig.kernel.sessions.park(parked.id).await.unwrap();
    rig.kernel
        .sessions
        .respond_as(parked.id, request.id, feedback("agent feedback"), false)
        .await
        .unwrap();
    for id in [live.id, parked.id] {
        let sent = crate::send_records::wait_sent(&rig.kernel.deps.store, id, |s| {
            crate::send_records::has(s, Fleet)
        })
        .await;
        assert_eq!(
            crate::send_records::parts(std::slice::from_ref(sent.last().unwrap())),
            [(Fleet, None)]
        );
    }
}

/// A steer the harness never echoes (it did not take it) is never recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steer_the_harness_never_echoes_is_not_recorded() {
    use fleet_core::handoff::InputOrigin::Person;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let s = rig.create(Some("fake:chunks=1,steer=1"), None).await;
    let held = rig.send(s.id, "hold\n!wait-drop").await.unwrap();
    rig.wait_state(s.id, "running", |st| {
        matches!(st, SessionState::Running { .. })
    })
    .await;
    rig.kernel
        .sessions
        .steer(s.id, TurnInput::text("dropped"))
        .await
        .unwrap();
    crate::wait::turn_ended(&rig.kernel, s.id, held).await;
    let next = rig.send(s.id, "after").await.unwrap();
    crate::wait::turn_ended(&rig.kernel, s.id, next).await;
    let sent = crate::send_records::wait_sent(&rig.kernel.deps.store, s.id, |s| s.len() >= 2).await;
    assert_eq!(
        crate::send_records::parts(&sent),
        [(Person, Some("hold\n!wait-drop")), (Person, Some("after"))]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupt_during_approval_ends_turn_interrupted() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some("fake:tools=1,approval=1"), None).await;
    let mut sub = rig.subscribe();
    let turn = rig.send(session.id, "run it").await.unwrap();
    collect_until(&mut sub, |l| l == "upsert:awaitingapproval").await;

    rig.kernel.sessions.interrupt(session.id).await.unwrap();
    let rest = collect_until(&mut sub, |l| l == "upsert:idle").await;
    let rest = labels(&rest);
    assert!(
        rest.contains(&"turn_ended:interrupted".to_owned()),
        "{rest:?}"
    );
    assert_eq!(rig.state(session.id).await, SessionState::Idle);

    // The turn row records the outcome.
    let id = session.id;
    let record = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, id, turn))
        .await
        .unwrap()
        .expect("turn row");
    assert_eq!(record.outcome, Some(TurnOutcome::Interrupted));
    assert!(record.ended_at.is_some());
    // The session is usable again.
    rig.send(session.id, "again").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn park_releases_the_actor_and_send_turn_resumes() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(None, Some("first")).await;
    rig.wait_turns_ended(1).await;
    let native_before = rig.kernel.sessions.get(session.id).await.unwrap().native;
    assert!(native_before.id.is_some());
    let mut sub = rig.subscribe();

    rig.kernel.sessions.park(session.id).await.unwrap();
    assert_eq!(rig.state(session.id).await, SessionState::Parked);
    let counters = rig.kernel.sessions.counters();
    assert_eq!(counters.live, 0, "a parked session has no actor");
    assert_eq!(counters.total, 1);
    // Parking a parked session is a no-op; steering it is a conflict.
    rig.kernel.sessions.park(session.id).await.unwrap();
    assert_eq!(
        rig.kernel
            .sessions
            .interrupt(session.id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let parked = collect_until(&mut sub, |l| l == "upsert:parked").await;
    assert_eq!(labels(&parked), ["state:parked", "upsert:parked"]);

    // The store agrees even though no actor exists.
    let listed = rig
        .kernel
        .sessions
        .list(
            SessionFilter {
                states: vec![SessionStateKind::Parked],
                ..SessionFilter::default()
            },
            PageRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 1);

    // A turn resumes it transparently, with the same native session.
    let mut sub = rig.subscribe();
    rig.send(session.id, "second").await.unwrap();
    let events = collect_until(&mut sub, |l| l == "turn_ended:completed").await;
    let names = labels(&events);
    assert_eq!(
        &names[..4],
        [
            "state:starting",
            "upsert:starting",
            "state:idle",
            "upsert:idle"
        ]
    );
    assert!(names.contains(&"turn_started:Human".to_owned()));
    let after = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(
        after.native, native_before,
        "resumed the same native session"
    );
    rig.wait_state(session.id, "idle", |s| *s == SessionState::Idle)
        .await;
    let texts: Vec<_> = rig.items(session.id).await.iter().map(text_of).collect();
    assert_eq!(texts, ["first", "echo: first", "second", "echo: second"]);
    assert_eq!(rig.kernel.sessions.stats().resumes, 1);
}

/// Event numbering must outlive an actor even when the clock does not: the
/// first actor ran while the clock was ahead of what it reads now, so the
/// resumed actor must still number above everything the first one published
/// (a client holding the earlier `event_seq` would otherwise drop the new
/// upserts as "already in the snapshot"). Item positions follow the same
/// numbers, so history keeps its order and new items sort after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_numbers_and_item_positions_stay_monotonic_when_the_clock_steps_back() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(None, Some("first")).await;
    rig.wait_turns_ended(1).await;
    rig.wait_state(session.id, "idle", |s| *s == SessionState::Idle)
        .await;
    let first_run = rig.items(session.id).await;
    let first_orders: Vec<u64> = first_run.iter().map(|i| i.order.unwrap()).collect();
    assert_eq!(first_orders.len(), 2);
    assert!(
        first_orders.windows(2).all(|w| w[0] < w[1]),
        "{first_orders:?}"
    );

    rig.kernel.sessions.park(session.id).await.unwrap();
    // The parked row records how far its events were numbered.
    let id = session.id;
    let recorded = rig
        .kernel
        .deps
        .store
        .read(move |c| fleet_store::sessions::event_seq_floor(c, id))
        .await
        .unwrap();
    assert!(recorded >= first_orders[1], "{recorded} < {first_orders:?}");

    // The clock was an hour ahead while the first actor ran: pretend its
    // events reached that far.
    let ahead = recorded + 3_600_000_000;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::SetSessionEventSeq {
            session: session.id,
            seq: ahead,
        })
        .await
        .unwrap();

    let mut sub = rig.subscribe();
    rig.send(session.id, "second").await.unwrap();
    let events = collect_until(&mut sub, |l| l == "turn_ended:completed").await;
    let mut seqs = Vec::new();
    let mut new_orders = Vec::new();
    for body in &events {
        if let EventBody::Session { event, .. } = body {
            seqs.push(event.seq);
            if let EventKind::ItemUpserted { item } = &event.kind {
                new_orders.push(item.order.unwrap());
            }
        }
    }
    assert!(!seqs.is_empty() && !new_orders.is_empty());
    assert!(
        seqs.iter().all(|&s| s > ahead),
        "resumed events must be numbered above the earlier actor's: {seqs:?} vs {ahead}"
    );
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "{seqs:?}");
    assert!(new_orders.iter().all(|&o| o > ahead), "{new_orders:?}");

    // Stored positions are what the events said, in transcript order.
    rig.wait_state(session.id, "idle", |s| *s == SessionState::Idle)
        .await;
    let all = rig.items(session.id).await;
    let orders: Vec<u64> = all.iter().map(|i| i.order.unwrap()).collect();
    assert_eq!(
        &orders[..2],
        &first_orders[..],
        "history keeps its positions"
    );
    assert!(orders.windows(2).all(|w| w[0] < w[1]), "{orders:?}");
    assert_eq!(orders.len(), 4);
    for item in &all[2..] {
        assert!(new_orders.contains(&item.order.unwrap()));
    }
    // The snapshot a client opens with is consistent with the events.
    let opened = rig
        .kernel
        .sessions
        .open_snapshot(session.id, 10, false)
        .await
        .unwrap();
    assert!(opened.event_seq > ahead);
    assert_eq!(
        opened
            .items
            .iter()
            .filter(|i| !matches!(
                i.body,
                ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }
            ))
            .map(|i| i.order)
            .collect::<Vec<_>>(),
        orders.iter().map(|&o| Some(o)).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_ends_a_session_from_any_state() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    // Live and busy.
    let busy = rig
        .create(Some("fake:chunks=4,interval_ms=100"), None)
        .await;
    let mut sub = rig.subscribe();
    let turn = rig.send(busy.id, "work").await.unwrap();
    collect_until(&mut sub, |l| l == "item:user").await;
    rig.kernel.sessions.stop(busy.id).await.unwrap();
    assert_eq!(rig.state(busy.id).await, SessionState::Stopped);
    assert_eq!(rig.kernel.sessions.counters().live, 0);
    // Only a person's message reopens a stopped session; an agent's does not.
    let agent_message = rig
        .kernel
        .sessions
        .send_turn_as(
            &RequestCtx::internal(),
            busy.id,
            TurnInput::text("more"),
            fleet_core::event::Provenance::Agent {
                from: SessionId::new(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(agent_message.code, ErrorCode::Conflict);
    assert_eq!(rig.state(busy.id).await, SessionState::Stopped);
    // The interrupted turn was recorded.
    let busy_id = busy.id;
    let record = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, busy_id, turn))
        .await
        .unwrap()
        .expect("turn row");
    assert_eq!(record.outcome, Some(TurnOutcome::Interrupted));

    // Parked → stopped, idempotently.
    let parked = rig.create(None, None).await;
    rig.kernel.sessions.park(parked.id).await.unwrap();
    rig.kernel.sessions.stop(parked.id).await.unwrap();
    rig.kernel.sessions.stop(parked.id).await.unwrap();
    assert_eq!(rig.state(parked.id).await, SessionState::Stopped);
    assert_eq!(
        rig.kernel
            .sessions
            .stop(SessionId::new())
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_sessions_are_parked_after_the_idle_timeout() {
    let limits = Limits {
        idle_park_after: Duration::from_millis(200),
        ..limits(8, 4)
    };
    let rig = rig(limits, FakeConfig::default()).await;
    let session = rig.create(None, Some("hi")).await;
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    // Wait for the statistic being asserted, as well as the actor state.
    wait_for("idle park counted", || async {
        (rig.kernel.sessions.stats().idle_parks >= 1).then_some(())
    })
    .await;
    rig.wait_live(0).await;
    assert!(rig.kernel.sessions.stats().idle_parks >= 1);

    // Keep a turn open explicitly: a loaded runner can oversleep any fixed
    // fake reply duration, but cannot finish this turn until the probe says so.
    let probe = Arc::new(Probe::default());
    let busy = rig_with(limits, probe_registry(&probe, true)).await;
    let slow = busy.create(None, None).await;
    let turn = busy.probe_turn(&probe, slow.id).await;
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert!(matches!(
        busy.state(slow.id).await,
        SessionState::Running { .. }
    ));
    probe
        .sink(slow.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    busy.wait_state(slow.id, "parked after finishing", |s| {
        *s == SessionState::Parked
    })
    .await;
    busy.kernel.shutdown().await;
    // ...and wakes up again on demand.
    rig.send(session.id, "back").await.unwrap();
    rig.wait_state(session.id, "idle again", |s| *s != SessionState::Parked)
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admission_bounds_live_sessions_and_evicts_idle_ones() {
    let config = FakeConfig {
        interval: Duration::from_millis(2),
        ..FakeConfig::default()
    };
    let rig = Arc::new(rig(limits(4, 2), config).await);
    let max_seen = Arc::new(AtomicU64::new(0));
    let sampler = {
        let (rig, max_seen) = (Arc::clone(&rig), Arc::clone(&max_seen));
        tokio::spawn(async move {
            loop {
                max_seen.fetch_max(rig.kernel.sessions.counters().live, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };

    let creates = (0..20).map(|i| {
        let rig = Arc::clone(&rig);
        tokio::spawn(async move { rig.create(None, Some(&format!("task {i}"))).await })
    });
    let sessions: Vec<Session> = futures::future::join_all(creates)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    rig.wait_turns_ended(20).await;
    assert_eq!(sessions.len(), 20);
    assert_eq!(rig.kernel.sessions.counters().total, 20);
    for (i, s) in sessions.iter().enumerate() {
        let texts: Vec<_> = rig.items(s.id).await.iter().map(text_of).collect();
        assert_eq!(
            texts,
            [format!("task {i}"), format!("echo: task {i}")],
            "session {i}"
        );
    }
    wait_for("admission evictions counted", || async {
        (rig.kernel.sessions.stats().evictions >= 16).then_some(())
    })
    .await;
    let stats = rig.kernel.sessions.stats();
    assert!(stats.peak_live <= 4, "peak live {}", stats.peak_live);
    assert!(stats.evictions >= 16, "evictions {}", stats.evictions);
    assert!(rig.kernel.sessions.counters().live <= 4);

    // Second round: every session gets another turn at once; most must be
    // resumed (evicting others) without deadlocking.
    let sends = sessions.iter().map(|s| {
        let rig = Arc::clone(&rig);
        let id = s.id;
        tokio::spawn(async move { rig.send(id, "again").await })
    });
    for result in futures::future::join_all(sends).await {
        result.unwrap().expect("send_turn under admission pressure");
    }
    rig.wait_turns_ended(40).await;
    for s in &sessions {
        assert_eq!(rig.items(s.id).await.len(), 4);
    }
    sampler.abort();
    let stats = rig.kernel.sessions.stats();
    assert!(stats.resumes >= 16, "resumes {}", stats.resumes);
    assert!(stats.peak_live <= 4, "peak live {}", stats.peak_live);
    assert!(max_seen.load(Ordering::Relaxed) <= 4);
    assert_eq!(rig.kernel.sessions.counters().running, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn busy_sessions_are_never_evicted_and_waiters_time_out() {
    let rig = rig(limits(2, 2), FakeConfig::default()).await;
    // A turn lasts chunks * interval only when the reply can fill the chunks
    // (see `FakeConfig::chunks`), so the prompts are padded for ~8 s per turn.
    let agent = "fake:chunks=32,interval_ms=250";
    let long = "x".repeat(200);
    let a = rig.create(Some(agent), Some(&long)).await;
    let b = rig.create(Some(agent), Some(&long)).await;
    assert_eq!(rig.kernel.sessions.counters().live, 2);

    // Both slots are busy for ~8 s: a third create waits, then gives up. For a
    // 5 s response deadline the admission budget is 4 s (Gate 2a #15), so the
    // queue ends the wait first and the client hears `ResourceExhausted`, not a
    // `Timeout`. The response deadline is enforced by the server's request
    // handler, not by this call, so the wall clock below is the only check that
    // the budget ends the wait first. It has 1 s of slack for a loaded host.
    let mut ctx = RequestCtx::internal();
    ctx.meta.deadline_ms = Some(5_000);
    let started = Instant::now();
    let err = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, None))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted, "{err}");
    assert!(err.retry_after_ms.is_some());
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(3), "{waited:?}");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
    assert!(matches!(
        rig.state(a.id).await,
        SessionState::Running { .. }
    ));
    assert!(matches!(
        rig.state(b.id).await,
        SessionState::Running { .. }
    ));

    // A caller that goes away while waiting leaks nothing.
    let waiting = tokio::time::timeout(
        Duration::from_millis(50),
        rig.kernel
            .sessions
            .create(&RequestCtx::internal(), rig.req(None, None)),
    )
    .await;
    assert!(waiting.is_err(), "still waiting for a slot");
    assert_eq!(
        rig.kernel.sessions.counters().total,
        2,
        "no ghost session rows"
    );

    // With more patience the same create succeeds as soon as a turn ends and
    // its session can be evicted.
    let mut ctx = RequestCtx::internal();
    ctx.meta.deadline_ms = Some(20_000);
    let c = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, None))
        .await
        .unwrap();
    assert_eq!(rig.state(c.id).await, SessionState::Idle);
    wait_for("eviction counted", || async {
        (rig.kernel.sessions.stats().evictions >= 1).then_some(())
    })
    .await;
    let stats = rig.kernel.sessions.stats();
    assert_eq!(stats.evictions, 1);
    assert!(stats.peak_live <= 2);
    assert_eq!(rig.kernel.sessions.counters().total, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn starting_permits_bound_concurrent_opens() {
    // One starting permit and one live slot: creates serialize through both
    // without deadlocking or exceeding either limit.
    let rig = Arc::new(rig(limits(1, 1), FakeConfig::default()).await);
    let creates = (0..8).map(|i| {
        let rig = Arc::clone(&rig);
        tokio::spawn(async move { rig.create(None, Some(&format!("p{i}"))).await })
    });
    for r in futures::future::join_all(creates).await {
        r.unwrap();
    }
    rig.wait_turns_ended(8).await;
    wait_for("seven evictions counted", || async {
        (rig.kernel.sessions.stats().evictions >= 7).then_some(())
    })
    .await;
    let stats = rig.kernel.sessions.stats();
    assert_eq!(stats.peak_live, 1);
    assert_eq!(stats.counters.total, 8);
    assert_eq!(stats.evictions, 7);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_parks_or_fails_sessions_left_live() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let make = |native: Option<&str>, state: SessionState| {
        let id = SessionId::new();
        Session {
            pinned: false,
            speed: fleet_core::SessionSpeed::Normal,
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
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: cwd.path().to_owned(),
            harness: HarnessRef::new(HarnessKind::Fake),
            model: None,
            reasoning_effort: None,
            permission_mode: fleet_core::model::PermissionMode::Ask,
            endpoint: None,
            title: "left behind".into(),
            state,
            native: NativeRef {
                id: native.map(str::to_owned),
                extra: serde_json::Value::Null,
            },
            created_at: fleet_core::Timestamp::now(),
            last_active_at: fleet_core::Timestamp::now(),
            tab_order: 0,
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        }
    };
    let turn = TurnId::new();
    let resumable = make(Some("fake-old"), SessionState::Running { turn });
    let unannounced = make(Some("fake-checkpoint"), SessionState::Idle);
    let dispatched = TurnId::new();
    let fragile = make(None, SessionState::Idle);
    let starting = make(Some("fake-x"), SessionState::Starting);
    let parked = make(Some("fake-y"), SessionState::Parked);

    // The previous daemon: rows in the database, no clean shutdown.
    {
        std::fs::create_dir_all(home.path()).unwrap();
        let store = fleet_store::Store::open(
            Paths::new(home.path()).db,
            fleet_store::StoreConfig::default(),
        )
        .unwrap();
        for s in [&resumable, &unannounced, &fragile, &starting, &parked] {
            store
                .write(fleet_store::WriteCmd::UpsertSession(s.clone()))
                .await
                .unwrap();
        }
        store
            .write(fleet_store::WriteCmd::BeginHistory(
                unannounced.id,
                Some(dispatched),
            ))
            .await
            .unwrap();
        store
            .write(fleet_store::WriteCmd::UpsertTurn(fleet_store::TurnRecord {
                native_end: None,
                token_usage: None,
                session: resumable.id,
                turn,
                started_at: fleet_core::Timestamp::now(),
                ended_at: None,
                outcome: None,
            }))
            .await
            .unwrap();
        store.close().await.unwrap();
    }

    let kernel = open_kernel(home.path(), limits(8, 4), fake(FakeConfig::default())).await;
    let counters = kernel.sessions.counters();
    assert_eq!((counters.total, counters.live, counters.running), (5, 0, 0));
    let get = |id| kernel.sessions.get(id);
    assert_eq!(get(resumable.id).await.unwrap().state, SessionState::Parked);
    let recovered = get(unannounced.id).await.unwrap();
    assert_eq!(recovered.state, SessionState::Parked);
    assert!(recovered.last_turn.is_none());
    assert!(recovered.interrupted.is_some_and(|record| !record.mid_turn));
    let detail = kernel.sessions.detail(unannounced.id).await.unwrap();
    assert_eq!(detail.dispatch_unconfirmed, Some(dispatched));
    assert!(
        detail
            .dispatch_blocked
            .unwrap()
            .contains("exit not confirmed")
    );
    let refused = kernel
        .sessions
        .fork(&RequestCtx::internal(), unannounced.id)
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert_eq!(get(starting.id).await.unwrap().state, SessionState::Parked);
    assert_eq!(get(parked.id).await.unwrap().state, SessionState::Parked);
    assert_eq!(
        get(fragile.id).await.unwrap().state,
        SessionState::Failed {
            reason: "daemon restarted".into()
        }
    );
    let sid = resumable.id;
    let record = kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, sid, turn))
        .await
        .unwrap()
        .expect("turn row");
    assert!(record.ended_at.is_some());
    assert_eq!(
        record.outcome,
        Some(TurnOutcome::Failed {
            message: "daemon restarted".into(),
            retryable: true
        })
    );

    // The recovered session resumes on demand.
    let mut ctx = RequestCtx::internal();
    ctx.meta.deadline_ms = Some(5_000);
    kernel
        .sessions
        .send_turn(&ctx, resumable.id, TurnInput::text("welcome back"))
        .await
        .unwrap();
    let start = Instant::now();
    while kernel.sessions.stats().turns_ended < 1 {
        assert!(start.elapsed() < WAIT);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Failed sessions stay failed.
    let err = kernel
        .sessions
        .send_turn(&ctx, fragile.id, TurnInput::text("x"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_parks_live_sessions_and_stops_drivers() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let idle = rig.create(None, Some("one")).await;
    let busy = rig
        .create(Some("fake:chunks=4,interval_ms=200"), None)
        .await;
    rig.send(busy.id, "slow").await.unwrap();
    let before = rig.kernel.sessions.counters();
    assert_eq!(before.live, 2);

    rig.kernel.shutdown().await;
    assert_eq!(rig.kernel.sessions.counters().live, 0);
    assert_eq!(rig.state(idle.id).await, SessionState::Parked);
    assert_eq!(rig.state(busy.id).await, SessionState::Parked);
    // New work is refused.
    let err = rig.send(idle.id, "late").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_labels_create_has_one_publication_and_no_retry_write() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let labels = serde_json::json!({"task": "repo#4", "phase": "build"});
    let mut params = serde_json::to_value(rig.req(None, None)).unwrap();
    params["labels"] = labels.clone();
    let body = RequestBody::CreateSession(serde_json::from_value(params).unwrap());
    let mut ctx = RequestCtx::internal();
    ctx.meta.idempotency_key = Some("labeled-create".into());
    let mut sub = rig.subscribe();

    let ResponseBody::Session(created) = rig.kernel.handle(&ctx, body.clone()).await.unwrap()
    else {
        panic!("expected a session");
    };
    let id = created.id;
    assert_eq!(serde_json::to_value(&created).unwrap()["labels"], labels);
    rig.wait_state(id, "idle", |state| *state == SessionState::Idle)
        .await;
    let head = rig.kernel.bus().head();
    let retried = rig.kernel.handle(&ctx, body).await.unwrap();
    assert!(matches!(retried, ResponseBody::Session(row) if row.id == id));
    assert_eq!(rig.kernel.bus().head(), head);

    let get = rig
        .kernel
        .handle(&ctx, RequestBody::GetSession { id })
        .await
        .unwrap();
    assert!(
        matches!(get, ResponseBody::Session(row) if serde_json::to_value(&row).unwrap()["labels"] == labels)
    );
    let items = rig.items(id).await;
    assert_eq!(items.len(), 1);
    let item = &items[0];
    let body = serde_json::to_value(&item.body).unwrap();
    assert_eq!(body["type"], "session_labels");
    assert_eq!(body["labels"], labels);
    assert_eq!(body["at"], created.created_at.as_millis());
    assert_eq!(item.order, Some(2));
    assert!(item.created_at.is_some());

    let mut label_items = 0;
    let mut starting_rows = 0;
    loop {
        let Some(Delivery::Event(entry)) = tokio::time::timeout(WAIT, sub.next()).await.unwrap()
        else {
            panic!("expected a journal event");
        };
        match entry.body.as_ref() {
            EventBody::Session { event, .. } if event.session == id => {
                if let EventKind::ItemUpserted { item: sent } = &event.kind
                    && sent.body == item.body
                {
                    assert_eq!(sent.id, item.id);
                    assert_eq!(sent.order, item.order);
                    label_items += 1;
                }
            }
            EventBody::SessionUpserted(row)
                if row.id == id && row.state == SessionState::Starting =>
            {
                assert_eq!(label_items, 1, "the label item precedes the row event");
                assert_eq!(serde_json::to_value(row).unwrap()["labels"], labels);
                starting_rows += 1;
            }
            _ => {}
        }
        if entry.cursor == head {
            break;
        }
    }
    assert_eq!((label_items, starting_rows), (1, 1));

    let empty = rig.create(None, None).await;
    assert_eq!(rig.items(empty.id).await.len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_is_idempotent_per_key() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let mut ctx = RequestCtx::internal();
    ctx.meta.idempotency_key = Some("create-1".into());

    // Two identical requests racing, then a late retry.
    let (a, b) = tokio::join!(
        rig.kernel
            .sessions
            .create(&ctx, rig.req(None, Some("once"))),
        rig.kernel
            .sessions
            .create(&ctx, rig.req(None, Some("once"))),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.id, b.id);
    let c = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, Some("once")))
        .await
        .unwrap();
    assert_eq!(a.id, c.id);
    assert_eq!(rig.kernel.sessions.counters().total, 1);
    rig.wait_turns_ended(1).await;
    assert_eq!(rig.items(a.id).await.len(), 2, "the prompt ran once");

    // A different key makes a different session.
    ctx.meta.idempotency_key = Some("create-2".into());
    let d = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, None))
        .await
        .unwrap();
    assert_ne!(a.id, d.id);

    // A failed create can be retried when the same request becomes valid.
    ctx.meta.idempotency_key = Some("create-3".into());
    let mut bad = rig.req(None, None);
    bad.cwd = Some(rig.cwd.path().join("nope"));
    assert!(rig.kernel.sessions.create(&ctx, bad.clone()).await.is_err());
    let changed = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, None))
        .await
        .unwrap_err();
    assert_eq!(changed.code, ErrorCode::Conflict);
    std::fs::create_dir(bad.cwd.as_ref().unwrap()).unwrap();
    let e = rig.kernel.sessions.create(&ctx, bad).await.unwrap();
    assert_ne!(e.id, d.id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_retry_requires_a_durable_initial_prompt_outcome() {
    use fleet_store::{Operation, OperationState, WriteCmd};

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let existing = rig.create(None, None).await;
    for (key, session) in [("row-present", existing.id), ("no-row", SessionId::new())] {
        let now = fleet_core::Timestamp::now();
        rig.kernel
            .deps
            .store
            .write(WriteCmd::UpsertOperation(Operation {
                id: fleet_core::OperationId::new(),
                kind: "session.create".into(),
                idempotency_key: Some(format!("session.create:{key}")),
                state: OperationState::Running,
                data: serde_json::json!({"session": session}),
                created_at: now,
                updated_at: now,
            }))
            .await
            .unwrap();
        let mut ctx = RequestCtx::internal();
        ctx.meta.idempotency_key = Some(key.into());
        let error = rig
            .kernel
            .sessions
            .create(&ctx, rig.req(None, Some("do not replay")))
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Conflict, "{error}");
        assert!(error.message.contains("indeterminate"), "{error}");
        assert_eq!(rig.kernel.sessions.counters().total, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_retry_binds_a_durable_effort_refusal_to_caller_and_request() {
    let probe = Arc::new(Probe {
        startup_effort_refusal: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(8, 4), probe_registry(&probe, false)).await;
    let mut original = RequestCtx::internal();
    original.caller = Caller::Person;
    original.meta.idempotency_key = Some("effort-refusal".into());
    let params = rig.req(None, Some("original prompt"));
    let request = RequestBody::CreateSession(params.clone());
    let first = rig
        .kernel
        .handle(&original, request.clone())
        .await
        .unwrap_err();
    assert_eq!(first.code, ErrorCode::InvalidRequest, "{first}");
    assert!(
        first.message.contains("synthetic effort refusal"),
        "{first}"
    );

    let mut reconnected = original.clone();
    reconnected.conn += 1;
    let retry = rig
        .kernel
        .handle(&reconnected, request.clone())
        .await
        .unwrap_err();
    assert_eq!(retry.code, first.code);
    assert_eq!(retry.message, first.message);

    let mut other = original.clone();
    other.caller = Caller::Internal;
    let changed = RequestBody::CreateSession(rig.req(None, Some("different prompt")));
    for (caller, body) in [
        (&other, request),
        (&original, changed),
        (&original, RequestBody::CreateSessionWithTurn(params)),
    ] {
        let conflict = rig.kernel.handle(caller, body).await.unwrap_err();
        assert_eq!(conflict.code, ErrorCode::Conflict, "{conflict}");
        assert!(
            !conflict.message.contains("synthetic effort refusal"),
            "{conflict}"
        );
    }
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn public_create_with_authority_checks_the_callers_floor() {
    use fleet_daemon::reach::{CallerAuthority, OwnSessions};

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let authority = CallerAuthority {
        floor: Some(PermissionMode::Plan),
        tree: Vec::new(),
        process: None,
        own: OwnSessions::default(),
    };
    let result: Result<fleet_core::model::Session, _> = rig
        .kernel
        .sessions
        .create_with_authority(&RequestCtx::internal(), rig.req(None, None), &authority)
        .await;
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::Unauthorized, "{error}");
    assert_eq!(rig.kernel.sessions.counters().total, 0);
}

#[tokio::test]
async fn create_retry_binds_a_success_to_caller_and_request() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let mut original = RequestCtx::internal();
    original.caller = Caller::Person;
    original.meta.idempotency_key = Some("receipt-binding".into());
    let request = RequestBody::CreateSessionWithTurn(rig.req(None, Some("once")));
    let ResponseBody::SessionCreated(first) =
        rig.kernel.handle(&original, request.clone()).await.unwrap()
    else {
        panic!("expected a create receipt");
    };
    let mut reconnected = original.clone();
    reconnected.conn += 1;
    let ResponseBody::SessionCreated(retry) = rig
        .kernel
        .handle(&reconnected, request.clone())
        .await
        .unwrap()
    else {
        panic!("expected a replayed create receipt");
    };
    assert_eq!(retry.session.id, first.session.id);
    assert_eq!(retry.initial_turn, first.initial_turn);

    let mut other = original.clone();
    other.caller = Caller::Internal;
    let changed = RequestBody::CreateSessionWithTurn(rig.req(None, Some("another prompt")));
    let mut unavailable = rig.req(None, Some("once"));
    unavailable.harness.kind = HarnessKind::Codex;
    for (caller, body) in [
        (&other, request),
        (&original, changed),
        (&original, RequestBody::CreateSessionWithTurn(unavailable)),
    ] {
        let conflict = rig.kernel.handle(caller, body).await.unwrap_err();
        assert_eq!(conflict.code, ErrorCode::Conflict, "{conflict}");
    }
    assert_eq!(rig.kernel.sessions.counters().total, 1);
}

#[tokio::test]
async fn create_retry_requires_verified_tree_attribution() {
    use fleet_daemon::ctx::{Evidence, ProcessIdentity, SessionCaller};

    let probe = Arc::new(Probe {
        startup_effort_refusal: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(8, 4), probe_registry(&probe, false)).await;
    let session = Some(SessionId::new());
    let mut original = RequestCtx::internal();
    original.caller = Caller::Session(SessionCaller {
        session,
        harness: Some(ProcessIdentity {
            pid: 101,
            start_time: 1,
        }),
        evidence: Evidence::Both,
    });
    original.meta.idempotency_key = Some("tree-only-refusal".into());
    let mut params = rig.req(None, Some("once"));
    params.permission_mode = Some(PermissionMode::Plan);
    let request = RequestBody::CreateSession(params);
    let refusal = rig
        .kernel
        .handle(&original, request.clone())
        .await
        .unwrap_err();
    assert!(
        refusal.message.contains("synthetic effort refusal"),
        "{refusal}"
    );

    let mut credential_only = original.clone();
    credential_only.caller = Caller::Session(SessionCaller {
        session,
        harness: None,
        evidence: Evidence::Credential,
    });
    let conflict = rig
        .kernel
        .handle(&credential_only, request.clone())
        .await
        .unwrap_err();
    assert_eq!(conflict.code, ErrorCode::Conflict, "{conflict}");
    assert!(!conflict.message.contains("synthetic effort refusal"));

    let Caller::Session(caller) = &mut original.caller else {
        unreachable!();
    };
    caller.evidence = Evidence::Tree;
    let replay = rig.kernel.handle(&original, request).await.unwrap_err();
    assert_eq!(replay.message, refusal.message);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn subscribed_create_drains_a_chatty_first_turn_before_its_receipt() {
    use fleet_core::event::{Notice, Severity};
    use fleet_daemon::bus::BusConfig;
    use fleet_daemon::server::{Server, ServerOptions};
    use fleet_protocol::{Codec, ServerMessage};

    let probe = Arc::new(Probe::default());
    let gate = Arc::new(Gate::new());
    *probe.dispatch_entry.lock().unwrap() = Some(Arc::clone(&gate));
    let rig = rig_with(limits(8, 4), probe_registry(&probe, false)).await;
    let server = Server::bind(Arc::clone(&rig.kernel), ServerOptions::default())
        .await
        .unwrap();
    let stop = server.stop_token();
    let server = tokio::spawn(server.run());
    let mut client =
        super::server::Client::connect(&Paths::new(rig.home.path()), Codec::MessagePack).await;
    let id = client
        .send_request(RequestBody::CreateSessionWithTurnAndSubscribe(
            rig.req(None, Some("chatty first turn")),
        ))
        .await;
    gate.wait().await;
    let session = *probe.sinks.lock().unwrap().keys().next().unwrap();
    let messages = BusConfig::default().lane_capacity + 64;
    let publish = async {
        for index in 0..messages {
            rig.kernel.bus().publish(EventBody::Session {
                project: None,
                event: fleet_core::SessionEvent {
                    session,
                    seq: 1_000_000 + index as u64,
                    at: fleet_core::Timestamp(0),
                    kind: EventKind::Notice {
                        notice: Notice {
                            severity: Severity::Info,
                            code: "chatty_first_turn".into(),
                            message: "reply chunk".into(),
                            limit: None,
                            compaction: None,
                        },
                    },
                },
            });
            if index % 32 == 0 {
                tokio::task::yield_now().await;
            }
            if index % 256 == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        gate.release.add_permits(1);
    };
    let receive = async {
        let mut count = 0;
        let mut ready = None;
        let mut turn = None;
        while count < messages || turn.is_none() {
            match client.recv().await.unwrap() {
                ServerMessage::CreateSubscriptionReady(started) => {
                    assert_eq!(started.request, id);
                    assert_eq!(started.session, session);
                    assert!(ready.replace(started.sub).is_none());
                }
                ServerMessage::Response(response) if response.id == id => {
                    let ResponseBody::SessionCreatedAndSubscribed { receipt, sub, .. } =
                        response.result.unwrap()
                    else {
                        panic!("expected a create receipt");
                    };
                    assert_eq!(receipt.session.id, session);
                    assert_eq!(Some(sub), ready);
                    assert!(count > 0, "no output before receipt");
                    turn = Some(receipt.initial_turn.unwrap().unwrap());
                }
                ServerMessage::Event(event) => match event.body {
                    EventBody::SnapshotRequired { reason } => panic!("first turn lost: {reason:?}"),
                    EventBody::Session { event: payload, .. }
                        if matches!(&payload.kind, EventKind::Notice { notice }
                            if notice.code == "chatty_first_turn") =>
                    {
                        assert_eq!(Some(event.sub), ready);
                        assert_eq!(payload.seq, 1_000_000 + count as u64);
                        count += 1;
                    }
                    _ => {}
                },
                _ => {}
            }
        }
        turn.unwrap()
    };
    let ((), turn) = tokio::join!(publish, receive);
    probe
        .sink(session)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    loop {
        if let ServerMessage::Event(event) = client.recv().await.unwrap()
            && let EventBody::Session { event, .. } = event.body
            && matches!(event.kind, EventKind::TurnEnded { turn: ended, .. } if ended == turn)
        {
            break;
        }
    }
    stop.cancel();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_filters_and_pages() {
    let rig = rig(limits(16, 4), FakeConfig::default()).await;
    let mut ids = Vec::new();
    for i in 0..7 {
        let mut req = rig.req(None, None);
        req.title = Some(format!("{}-{i}", if i % 2 == 0 { "Alpha" } else { "beta" }).into());
        let s = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap();
        ids.push(s.id);
    }
    rig.kernel.sessions.park(ids[0]).await.unwrap();
    rig.kernel.sessions.stop(ids[1]).await.unwrap();

    let alpha = SessionFilter {
        title_contains: Some("alpha".into()),
        ..SessionFilter::default()
    };
    let mut got = Vec::new();
    let mut after = None;
    loop {
        let page = rig
            .kernel
            .sessions
            .list(alpha.clone(), PageRequest { limit: 2, after })
            .await
            .unwrap();
        assert!(page.items.len() <= 2);
        got.extend(page.items.iter().map(|s| s.id));
        match page.next {
            Some(n) => after = Some(n),
            None => break,
        }
    }
    let expected: Vec<_> = ids.iter().copied().step_by(2).collect();
    assert_eq!(got, expected, "title filter pages without gaps or repeats");

    let states = |kinds: Vec<SessionStateKind>| SessionFilter {
        states: kinds,
        ..SessionFilter::default()
    };
    let parked = rig
        .kernel
        .sessions
        .list(
            states(vec![SessionStateKind::Parked]),
            PageRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        parked.items.iter().map(|s| s.id).collect::<Vec<_>>(),
        [ids[0]]
    );
    let stopped = rig
        .kernel
        .sessions
        .list(
            states(vec![SessionStateKind::Stopped]),
            PageRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(stopped.items.len(), 1);
    let idle = rig
        .kernel
        .sessions
        .list(states(vec![SessionStateKind::Idle]), PageRequest::default())
        .await
        .unwrap();
    assert_eq!(idle.items.len(), 5);
    let unknown = rig
        .kernel
        .sessions
        .list(
            states(vec![SessionStateKind::Unknown]),
            PageRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(unknown.items.len(), 0);
    let by_harness = SessionFilter {
        harness: Some(HarnessKind::Claude),
        ..SessionFilter::default()
    };
    let none = rig
        .kernel
        .sessions
        .list(by_harness, PageRequest::default())
        .await
        .unwrap();
    assert_eq!(none.items.len(), 0);

    // Unfiltered paging by 3 covers everything once.
    let mut all = Vec::new();
    let mut after = None;
    loop {
        let page = rig
            .kernel
            .sessions
            .list(SessionFilter::default(), PageRequest { limit: 3, after })
            .await
            .unwrap();
        all.extend(page.items.iter().map(|s| s.id));
        match page.next {
            Some(n) => after = Some(n),
            None => break,
        }
    }
    assert_eq!(all, ids);
}

// ---- scripted harness: crashes and CLI-started turns --------------------------

#[derive(Debug, Clone, Copy)]
enum Script {
    /// `start_turn` announces the turn, then the process dies.
    CrashInTurn,
    /// A turn nobody asked for starts and ends right after open (a human
    /// typing into the agent's own terminal UI).
    SpontaneousTurn,
}

struct ScriptedDriver {
    script: Script,
    resume: bool,
}

#[async_trait]
impl HarnessDriver for ScriptedDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, _agent: Option<&str>) -> Capabilities {
        Capabilities {
            resume: self.resume,
            interrupt: true,
            ..Capabilities::default()
        }
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let native = NativeRef {
            id: self.resume.then(|| format!("scripted-{}", spec.session)),
            extra: serde_json::Value::Null,
        };
        if matches!(self.script, Script::SpontaneousTurn) {
            let sink = sink.clone();
            tokio::spawn(async move {
                let turn = TurnId::new();
                let _ = sink
                    .emit(EventKind::TurnStarted {
                        turn,
                        provenance: Provenance::Human,
                    })
                    .await;
                let _ = sink
                    .emit(EventKind::TurnEnded {
                        turn,
                        outcome: TurnOutcome::Completed,
                        usage: None,
                    })
                    .await;
            });
        }
        Ok(Arc::new(ScriptedSession {
            sink,
            script: self.script,
            native,
        }))
    }
}

#[derive(Debug)]
struct ScriptedSession {
    sink: EventSink,
    script: Script,
    native: NativeRef,
}

#[async_trait]
impl HarnessSession for ScriptedSession {
    fn native_ref(&self) -> NativeRef {
        self.native.clone()
    }

    async fn start_turn(&self, turn: TurnId, _input: TurnInput) -> Result<(), HarnessError> {
        if matches!(self.script, Script::CrashInTurn) {
            let _ = self
                .sink
                .emit(EventKind::TurnStarted {
                    turn,
                    provenance: Provenance::Human,
                })
                .await;
            let _ = self
                .sink
                .send(HarnessEvent::Exited {
                    error: Some("boom".into()),
                })
                .await;
        }
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        Ok(())
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        _d: Decision,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::UnknownRequest(request))
    }

    async fn close(&self, _mode: CloseMode) -> Result<NativeRef, HarnessError> {
        let _ = self.sink.send(HarnessEvent::Exited { error: None }).await;
        Ok(self.native.clone())
    }
}

fn scripted(script: Script, resume: bool) -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(ScriptedDriver { script, resume }))
}

#[tokio::test]
async fn acp_stderr() {
    agent_stderr(HarnessKind::Acp, "acp").await;
}

#[tokio::test]
async fn claude_stderr() {
    agent_stderr(HarnessKind::Claude, "claude").await;
}

#[tokio::test]
async fn codex_stderr() {
    agent_stderr(HarnessKind::Codex, "codex").await;
}

fn trace_stderr(log: &Path) -> tracing::subscriber::DefaultGuard {
    tempfile::keep_log_lines();
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_env_filter("off,fleet_proc::stderr=debug")
            .with_ansi(false)
            .with_writer(std::fs::File::create(log).unwrap())
            .finish(),
    )
}

#[tokio::test]
async fn killed_child_logs_stderr_once_at_exit() {
    let root = TempDir::new().unwrap();
    let log = root.path().join("debug");
    let _trace = trace_stderr(&log);
    let spec = fleet_proc::SpawnSpec::new("/bin/sh")
        .args(["-c", "echo lavender >&2; read gate"])
        .set_env("DYE", "lavender")
        .label("gated");
    let child = Supervisor::new().spawn(spec).unwrap();
    wait_for("stderr drained", || async {
        child.stderr_tail().ends_with('\n').then_some(())
    })
    .await;
    assert_eq!(std::fs::read(&log).unwrap(), [] as [u8; 0]);
    child.kill_tree().unwrap();
    child.wait().await.unwrap();
    let text = std::fs::read_to_string(log).unwrap();
    assert_eq!(text.lines().count(), 1);
    assert!(text.contains("child=gated") && text.contains("[value of DYE]"));
    assert!(!text.contains("lavender"));
}

async fn agent_stderr(kind: HarnessKind, name: &str) {
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};
    use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
    use fleet_harness_codex::{CodexConfig, CodexDriver};

    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let binary = cwd.path().join(name);
    crate::steer_agent::install_steering_fixture(&binary);
    std::fs::write(cwd.path().join("crash"), []).unwrap();
    let log = cwd.path().join("debug");
    let _trace = trace_stderr(&log);
    let supervisor = Supervisor::new();
    let driver: Arc<dyn HarnessDriver> = match kind {
        HarnessKind::Acp => {
            let agent = AcpAgentConfig::new("mock", binary).with_test_request_window(16, 64 * 1024);
            Arc::new(AcpDriver::new(AcpDriverConfig::new().agent(agent)))
        }
        HarnessKind::Claude => Arc::new(ClaudeDriver::new(
            ClaudeConfig::with_binary(binary),
            supervisor.clone(),
        )),
        HarnessKind::Codex => Arc::new(CodexDriver::with_supervisor(
            CodexConfig {
                binary,
                ..Default::default()
            },
            supervisor.clone(),
        )),
        HarnessKind::Fake => unreachable!(),
    };
    let color = "violet\nindigo\npink";
    let config = DaemonConfig {
        agent_env: vec![("FIXTURE_COLOR".into(), Some(color.into()))],
        ..Default::default()
    };
    let drivers = DriverRegistry::new().with(driver);
    let kernel =
        fleet_daemon::test_support::open(Paths::new(home.path()), config, drivers, supervisor)
            .await
            .unwrap();
    let rig = Rig { kernel, home, cwd };
    let mut request = rig.req((kind == HarnessKind::Acp).then_some("mock"), None);
    request.harness.kind = kind;
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let mut sub = rig.subscribe();
    rig.send(session.id, "go").await.unwrap();
    let events = collect_until(&mut sub, |label| label.starts_with("turn_ended:failed")).await;
    let items = rig.items(session.id).await;
    rig.kernel.shutdown().await;
    let log = std::fs::read_to_string(log).unwrap();
    assert_eq!(log.lines().count(), 1);
    for text in [format!("{:?}", events.last()), format!("{items:?}"), log] {
        assert!(text.contains("fatal [value of FIXTURE_COLOR]"), "{name}");
        assert!(!color.lines().any(|part| text.contains(part)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn harness_crash_mid_turn_fails_the_turn_and_parks_if_resumable() {
    let rig = rig_with(limits(8, 4), scripted(Script::CrashInTurn, true)).await;
    let session = rig.create(None, None).await;
    let mut sub = rig.subscribe();
    let turn = rig.send(session.id, "go").await.unwrap();
    let events = collect_until(&mut sub, |l| l == "upsert:parked").await;
    assert_eq!(
        labels(&events),
        [
            "turn_started:Human",
            "state:running",
            "upsert:running",
            // The turn's end is written into the transcript, then announced.
            "item:TurnEnd(Failed { message: \"boom\", retryable: true })",
            "turn_ended:failed(true)",
            "state:parked",
            "upsert:parked",
        ]
    );
    rig.wait_live(0).await;
    assert_eq!(rig.kernel.sessions.counters().running, 0);
    let sid = session.id;
    let record = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, sid, turn))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        record.outcome,
        Some(TurnOutcome::Failed { retryable: true, ref message }) if message == "boom"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn harness_crash_without_resume_marks_the_session_failed() {
    let rig = rig_with(limits(8, 4), scripted(Script::CrashInTurn, false)).await;
    let session = rig.create(None, None).await;
    rig.send(session.id, "go").await.unwrap();
    rig.wait_state(session.id, "failed", |s| {
        matches!(s, SessionState::Failed { .. })
    })
    .await;
    assert_eq!(
        rig.state(session.id).await,
        SessionState::Failed {
            reason: "boom".into()
        }
    );
    rig.wait_live(0).await;
    // Stopping a session that already failed keeps the reason it failed with.
    rig.kernel.sessions.stop(session.id).await.unwrap();
    assert_eq!(
        rig.state(session.id).await,
        SessionState::Failed {
            reason: "boom".into()
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turns_the_daemon_did_not_start_are_attributed_to_the_system() {
    let rig = rig_with(limits(8, 4), scripted(Script::SpontaneousTurn, true)).await;
    let mut sub = rig.subscribe();
    let session = rig.create(None, None).await;
    let events = collect_until(&mut sub, |l| l == "turn_ended:completed").await;
    let names = labels(&events);
    assert!(
        names.contains(&"turn_started:System".to_owned()),
        "{names:?}"
    );
    rig.wait_state(session.id, "idle", |s| *s == SessionState::Idle)
        .await;
}

// ---- scale ---------------------------------------------------------------------

fn rss_kib() -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    String::from_utf8(out.stdout).ok()?.trim().parse().ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn scale_smoke_1000_sessions_one_turn_each() {
    const N: usize = 1000;
    let limits = Limits {
        max_live_sessions: 256,
        ..limits(256, 16)
    };
    let rig = Arc::new(rig(limits, FakeConfig::default()).await);
    let rss_before = rss_kib();
    let max_seen = Arc::new(AtomicU64::new(0));
    let sampler = {
        let (rig, max_seen) = (Arc::clone(&rig), Arc::clone(&max_seen));
        tokio::spawn(async move {
            loop {
                max_seen.fetch_max(rig.kernel.sessions.counters().live, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
    };

    let started = Instant::now();
    let ids: Vec<SessionId> = futures::stream::iter(0..N)
        .map(|i| {
            let rig = Arc::clone(&rig);
            async move { rig.create(None, Some(&format!("job {i}"))).await.id }
        })
        .buffer_unordered(256)
        .collect()
        .await;
    rig.wait_turns_ended(N as u64).await;
    // Make the persisted state observable before verifying.
    rig.kernel.deps.store.flush().await.unwrap();
    let elapsed = started.elapsed();
    sampler.abort();

    assert_eq!(ids.len(), N);
    let stats = rig.kernel.sessions.stats();
    assert_eq!(stats.counters.total, N as u64);
    assert!(stats.peak_live <= 256, "peak {}", stats.peak_live);
    assert!(max_seen.load(Ordering::Relaxed) <= 256);

    // Every session finished its turn: none is Starting/Running/Failed, and
    // a sample has the full transcript.
    let bad = rig
        .kernel
        .sessions
        .list(
            SessionFilter {
                states: vec![
                    SessionStateKind::Starting,
                    SessionStateKind::Running,
                    SessionStateKind::AwaitingApproval,
                    SessionStateKind::Failed,
                ],
                ..SessionFilter::default()
            },
            PageRequest::first(10),
        )
        .await
        .unwrap();
    assert!(
        bad.items.is_empty(),
        "unexpected states: {:?}",
        bad.items.first().map(|s| &s.state)
    );
    for id in ids.iter().step_by(37) {
        assert_eq!(rig.items(*id).await.len(), 2);
    }

    let store = rig.kernel.deps.store.stats();
    let bus = rig.kernel.bus().stats();
    let rss_after = rss_kib();
    eprintln!(
        "scale: {N} sessions x 1 turn in {elapsed:?} ({:.0} sessions/s); peak live {} (sampled {}); \
         live now {}; evictions {}; store: {} ops in {} batches (last batch {}), failed {}; \
         bus: {} published, {} deltas coalesced, {} dropped, {} lagged, journal {}; rss {:?} -> {:?} KiB",
        f64::from(u32::try_from(N).unwrap()) / elapsed.as_secs_f64(),
        stats.peak_live,
        max_seen.load(Ordering::Relaxed),
        stats.counters.live,
        stats.evictions,
        store.ops,
        store.batches,
        store.last_batch_size,
        store.failed_ops,
        bus.published,
        bus.deltas_coalesced,
        bus.deltas_dropped,
        bus.lagged,
        bus.journal_len,
        rss_before,
        rss_after,
    );
    assert!(elapsed < Duration::from_secs(60), "too slow: {elapsed:?}");
}

// ---- stress ----------------------------------------------------------------------

/// Tiny xorshift generator: deterministic per worker, no extra dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(n).unwrap()).unwrap()
    }
}

/// Waits for the chaos workers' accepted turns, including unannounced starts.
async fn settle_chaos(rig: &Rig, accepted: u64) {
    rig.wait_turns_ended(accepted).await;
    assert_eq!(rig.kernel.sessions.stats().turns_ended, accepted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_settle_waits_for_accepted_turns_before_their_start_event() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let id = rig.create(None, None).await.id;

    for (index, announce_start) in [true, false].into_iter().enumerate() {
        // Hold every harness event after acceptance. The global gauge and
        // the row both say idle, but the turn must still end before settling.
        let turn = rig.send(id, "go").await.unwrap();
        assert_eq!(rig.state(id).await, SessionState::Idle);
        assert_eq!(rig.kernel.sessions.counters().running, 0);
        let accepted = u64::try_from(index + 1).unwrap();
        let mut settled = Box::pin(settle_chaos(&rig, accepted));
        let early = tokio::time::timeout(Duration::from_millis(150), &mut settled)
            .await
            .is_ok();
        assert_eq!(
            rig.kernel.sessions.park(id).await.unwrap_err().code,
            ErrorCode::Conflict
        );
        rig.kernel.sessions.interrupt(id).await.unwrap();

        let sink = probe.sink(id);
        if announce_start {
            sink.emit(EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            })
            .await
            .unwrap();
            rig.wait_state(id, "running", |state| {
                *state == SessionState::Running { turn }
            })
            .await;
        }
        // An interrupt can end an accepted turn without TurnStarted.
        sink.emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Interrupted,
            usage: None,
        })
        .await
        .unwrap();
        rig.wait_turns_ended(accepted).await;
        if !early {
            settled.await;
        }
        rig.kernel.sessions.park(id).await.unwrap();
        assert_eq!(rig.state(id).await, SessionState::Parked);
        // Check after convergence to distinguish an early settle from a
        // terminal event that the actor did not apply.
        assert!(
            !early,
            "chaos settled before an accepted turn started or ended"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn chaos_of_turns_parks_and_interrupts_neither_deadlocks_nor_overshoots() {
    const SESSIONS: usize = 12;
    const WORKERS: u64 = 8;
    let config = FakeConfig {
        chunks: 3,
        interval: Duration::from_millis(1),
        ..FakeConfig::default()
    };
    let rig = Arc::new(rig(limits(3, 2), config).await);
    let mut ids = Vec::new();
    for _ in 0..SESSIONS {
        ids.push(rig.create(None, None).await.id);
    }
    let ids = Arc::new(ids);

    let workers = (0..WORKERS).map(|w| {
        let (rig, ids) = (Arc::clone(&rig), Arc::clone(&ids));
        tokio::spawn(async move {
            let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (w + 1));
            let mut ctx = RequestCtx::internal();
            ctx.meta.deadline_ms = Some(10_000);
            let until = Instant::now() + Duration::from_millis(1500);
            let mut ops = 0u32;
            let mut accepted = 0u64;
            while Instant::now() < until {
                let id = ids[rng.below(ids.len())];
                let result = match rng.below(10) {
                    0..=5 => rig
                        .kernel
                        .sessions
                        .send_turn(&ctx, id, TurnInput::text("chaos"))
                        .await
                        .map(|_| true),
                    6..=7 => rig.kernel.sessions.park(id).await.map(|()| false),
                    _ => rig.kernel.sessions.interrupt(id).await.map(|()| false),
                };
                match result {
                    Ok(started) => accepted += u64::from(started),
                    Err(e) => assert!(
                        matches!(e.code, ErrorCode::Conflict | ErrorCode::ResourceExhausted),
                        "unexpected error from a racing operation: {e}"
                    ),
                }
                ops += 1;
            }
            (ops, accepted)
        })
    });
    let all = futures::future::join_all(workers);
    let (ops, accepted) = tokio::time::timeout(Duration::from_secs(60), all)
        .await
        .expect("operations deadlocked")
        .into_iter()
        .map(Result::unwrap)
        .fold((0u32, 0u64), |(ops, accepted), (n, turns)| {
            (ops + n, accepted + turns)
        });

    // A send can return before TurnStarted reaches the actor. Zero running
    // sessions alone does not mean that every accepted turn has ended.
    settle_chaos(&rig, accepted).await;
    let stats = rig.kernel.sessions.stats();
    assert!(stats.peak_live <= 3, "peak live {}", stats.peak_live);

    // Every session is idle (live) or parked, and `live` matches exactly.
    let listed = rig
        .kernel
        .sessions
        .list(SessionFilter::default(), PageRequest::first(100))
        .await
        .unwrap();
    assert_eq!(listed.items.len(), SESSIONS);
    let idle = listed
        .items
        .iter()
        .filter(|s| s.state == SessionState::Idle)
        .count();
    let parked = listed
        .items
        .iter()
        .filter(|s| s.state == SessionState::Parked)
        .count();
    assert_eq!(
        idle + parked,
        SESSIONS,
        "{:?}",
        listed.items.iter().map(|s| &s.state).collect::<Vec<_>>()
    );
    assert_eq!(rig.kernel.sessions.counters().live, idle as u64);
    assert!(idle <= 3);
    eprintln!(
        "chaos: {ops} ops; peak live {}; evictions {}; resumes {}; turns ended {}",
        stats.peak_live, stats.evictions, stats.resumes, stats.turns_ended
    );
}

fn rss_kib_or_zero() -> u64 {
    rss_kib().unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "memory measurement; run explicitly with --ignored --nocapture"]
async fn memory_of_1000_live_idle_sessions() {
    const N: usize = 1000;
    let rig = Arc::new(rig(limits(2000, 64), FakeConfig::default()).await);
    let before = rss_kib_or_zero();
    let ids: Vec<SessionId> = futures::stream::iter(0..N)
        .map(|_| {
            let rig = Arc::clone(&rig);
            async move { rig.create(None, None).await.id }
        })
        .buffer_unordered(128)
        .collect()
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let live = rss_kib_or_zero();
    assert_eq!(rig.kernel.sessions.counters().live, N as u64);
    futures::stream::iter(ids)
        .for_each_concurrent(64, |id| {
            let rig = Arc::clone(&rig);
            async move { rig.kernel.sessions.park(id).await.unwrap() }
        })
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let parked = rss_kib_or_zero();
    assert_eq!(rig.kernel.sessions.counters().live, 0);
    eprintln!(
        "memory: rss {before} KiB -> {live} KiB with {N} live idle sessions (+{} B/session, \
         includes the fake harness' own task and channels) -> {parked} KiB after parking all",
        (live.saturating_sub(before)) * 1024 / N as u64,
    );
}

// ---- probe harness: events on demand ----------------------------------------------
//
// The tests below need to make the harness say things at chosen moments
// (approvals, permission-mode changes, background work) and to see what the
// daemon forwarded to it. The probe keeps every session's sink and a log of the
// decisions it was handed.

#[derive(Debug, Default)]
struct Probe {
    held_settings_reads: AtomicU64,
    antigravity_preset: bool,
    attachments: bool,
    mcp_http: bool,
    opened_forks: std::sync::Mutex<Vec<(SessionId, NativeRef, fleet_harness::ResumeMode)>>,
    acp: bool,
    acp_journal: bool,
    claude: bool,
    codex: bool,
    acp_latest_fork: std::sync::Mutex<Option<TurnId>>,
    fork_total_input: AtomicU64,
    sinks: std::sync::Mutex<std::collections::HashMap<SessionId, EventSink>>,
    decisions: std::sync::Mutex<Vec<(RequestId, Decision)>>,
    closes: AtomicU64,
    close_observed: tokio::sync::Notify,
    close_gate: Option<Gate>,
    accepted_close_gate: Option<Arc<Gate>>,
    driver_shutdown: Option<Arc<tokio::sync::Semaphore>>,
    stall_stop_once: std::sync::atomic::AtomicBool,
    close_error: Option<String>,
    /// The next close is refused, and the agent stays.
    close_refused: std::sync::atomic::AtomicBool,
    parks_enabled: std::sync::atomic::AtomicBool,
    dispatch_entry: std::sync::Mutex<Option<Arc<Gate>>>,
    hang_start_turn: std::sync::atomic::AtomicBool,
    opened_managed_stdio: std::sync::atomic::AtomicBool,
    ambiguous_start: std::sync::atomic::AtomicBool,
    proven_start_timeout: std::sync::atomic::AtomicBool,
    definite_start_refusal: std::sync::atomic::AtomicBool,
    startup_effort_refusal: bool,
    unconfirmed_native_end: std::sync::atomic::AtomicBool,
    confirmed_process_exit: std::sync::atomic::AtomicBool,
    steer_supported: std::sync::atomic::AtomicBool,
    fork_supported: std::sync::atomic::AtomicBool,
    fork_open_gate: Option<Gate>,
    fork_reply_gate: Option<Gate>,
    fork_late_reply: Option<Arc<Gate>>,
    fork_record_pending: tokio::sync::Notify,
    fork_id_gate: Option<Gate>,
    fork_close_gate: Option<Gate>,
    fork_recovery_gate: Option<Gate>,
    refuse_env_binding: bool,
    fork_reap_gate: Option<Gate>,
    fork_launch_refusal: bool,
    fork_discard_refusal: std::sync::atomic::AtomicBool,
    discarded_forks: std::sync::Mutex<Vec<String>>,
    opened_fork_route: std::sync::Mutex<Option<String>>,
    discarded_fork_route: std::sync::Mutex<Option<String>>,
    steers: std::sync::Mutex<Vec<TurnInput>>,
    steer_gate: Option<Gate>,
    steer_refused: std::sync::atomic::AtomicBool,
    starts: AtomicU64,
    pause_after_start: Option<bool>,
    paused: tokio::sync::Notify,
    proceed: tokio::sync::Notify,
    denied: std::sync::atomic::AtomicBool,
    last_start: std::sync::Mutex<Option<TurnId>>,
    start_observer: Option<tokio::sync::mpsc::UnboundedSender<(TurnId, TurnInput)>>,
    start_echo: std::sync::Mutex<Option<fleet_core::ItemId>>,
    /// How many events still waited unhandled when each turn was started.
    queued_at_start: std::sync::Mutex<Vec<usize>>,
    refuse_response: std::sync::atomic::AtomicBool,
    cancel_response: std::sync::atomic::AtomicBool,
    response_delay: Option<Duration>,
    reject_duplicate_response: std::sync::atomic::AtomicBool,
    interrupt_refused: std::sync::atomic::AtomicBool,
    interrupt_approval: std::sync::Mutex<Option<ApprovalRequest>>,
    response_recorded: tokio::sync::Notify,
    /// When set, `open` announces itself on `entered` and waits for `release`.
    gate: Option<Gate>,
    /// When set, `respond_checked` waits the same way before it checks its
    /// epoch, like an adapter waiting for queue room.
    respond_gate: Option<Gate>,
    /// When set, `respond_checked` first reports this mode, like a harness
    /// whose agent changes mode while an allow is being committed.
    mode_on_respond: std::sync::Mutex<Option<PermissionMode>>,
    /// When set, `respond_checked` refuses an automatic allow with
    /// `NeedsPerson`, like an ACP adapter for an unannounced tool call.
    needs_person: std::sync::atomic::AtomicBool,
    /// When set, `set_permission_mode` times out, like a harness that did not
    /// apply the edit in time (otherwise it is unsupported in place).
    fail_mode_switch: std::sync::atomic::AtomicBool,
    /// When set, a `cancelled` answer gets `UnknownRequest`, like a harness
    /// that cannot prove the request was cancelled.
    unknown_on_cancel: std::sync::atomic::AtomicBool,
    /// Mode edits registered with the harness (`begin_mode_edit`) and not
    /// ended.
    mode_edits: std::sync::atomic::AtomicUsize,
    /// What `automatic_withdrawal` answers (no event is sent for it).
    withdrawal: std::sync::Mutex<Option<bool>>,
    /// The native id each `open` was asked to resume, in order.
    resumes: std::sync::Mutex<Vec<Option<String>>>,
    /// The permission mode each `open` was asked for, in order.
    opened_modes: std::sync::Mutex<Vec<PermissionMode>>,
    /// Reported (`PermissionMode`) during a taken mode switch, before it
    /// returns: the harness's answer arriving during the switch call.
    report_on_switch: std::sync::Mutex<Option<PermissionMode>>,
    /// Model calls, in order: `set:<model>` or `choose:<model>/<effort>`.
    models: std::sync::Mutex<Vec<String>>,
    wanted_pair: std::sync::Mutex<ProbeModelPair>,
    dispatched_pair: std::sync::Mutex<Option<ProbeModelPair>>,
    /// What `model_fault` answers (no event is sent for it).
    fault: std::sync::atomic::AtomicBool,
    model_report_on_check: std::sync::Mutex<Option<HarnessEvent>>,
    guarded_settings: bool,
    guarded_refusal: Option<Gate>,
    guarded_refusal_at: u64,
    compact_reply: Option<Gate>,
    compact_refused: bool,
    exit_after_interrupt: bool,
    open_model_reports: bool,
    confirm_parked_choice: bool,
    open_failure: std::sync::Mutex<Option<HarnessError>>,
    open_setting_gate: Option<Arc<Gate>>,
    open_setting_driver_timeout: bool,
    open_choice_timed_out: bool,
    unsettled_choice: std::sync::atomic::AtomicBool,
    model_choice_fault: std::sync::Mutex<Option<fleet_core::model::ModelHold>>,
    parked_choice_effort: Option<compact_str::CompactString>,
    effort_resets: AtomicU64,
    models_gate: std::sync::Mutex<Option<Arc<Gate>>>,
    unsettled_tail: std::sync::atomic::AtomicBool,
    open_choice_commits: AtomicU64,
    report_model_choice: bool,
    compact_calls: AtomicU64,
    /// `set_permission_mode` fails.
    mode_fails: std::sync::atomic::AtomicBool,
    /// `set_permission_mode` is unsupported in place (it waits for a
    /// restart).
    mode_unsupported: std::sync::atomic::AtomicBool,
    /// The model and model hold each `open` was given, in order.
    opened: std::sync::Mutex<
        Vec<(
            Option<compact_str::CompactString>,
            Option<fleet_core::model::ModelHold>,
        )>,
    >,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ProbeModelPair {
    model: Option<compact_str::CompactString>,
    effort: Option<compact_str::CompactString>,
}

/// Lets a test hold `driver.open` open.
#[derive(Debug)]
struct Gate {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl Probe {
    fn sink(&self, id: SessionId) -> EventSink {
        self.sinks
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .expect("session was opened")
    }

    fn decisions(&self) -> Vec<(RequestId, Decision)> {
        self.decisions.lock().unwrap().clone()
    }

    async fn wait_for_decision(&self, request: RequestId) {
        tokio::time::timeout(WAIT, async {
            while !self
                .decisions
                .lock()
                .unwrap()
                .iter()
                .any(|(id, _)| *id == request)
            {
                self.response_recorded.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for the decision for {request}"));
    }
}

impl Gate {
    fn new() -> Self {
        Self {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }

    async fn wait(&self) {
        tokio::time::timeout(WAIT, self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}

struct ProbeDriver {
    probe: Arc<Probe>,
    resume: bool,
    kind: HarnessKind,
}

fn probe_registry(probe: &Arc<Probe>, resume: bool) -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(ProbeDriver {
        probe: Arc::clone(probe),
        resume,
        kind: HarnessKind::Fake,
    }))
}

#[async_trait]
impl HarnessDriver for ProbeDriver {
    fn uses_acp_journal(&self) -> bool {
        self.probe.acp_journal
    }

    fn agents(&self) -> Vec<fleet_harness::AgentInfo> {
        if !self.probe.antigravity_preset {
            return Vec::new();
        }
        vec![fleet_harness::AgentInfo {
            id: fleet_harness_acp::ANTIGRAVITY_ID.into(),
            display_name: fleet_harness_acp::ANTIGRAVITY_ID.into(),
            unavailable_reason: None,
            antigravity_preset: Some(fleet_core::endpoint::AntigravityPreset::Explicit),
        }]
    }

    fn preallocate_fork(&self, child: SessionId) -> Option<NativeRef> {
        self.probe.fork_launch_refusal.then(|| NativeRef {
            id: Some(format!("probe-{child}")),
            ..NativeRef::default()
        })
    }

    fn kind(&self) -> HarnessKind {
        if self.probe.acp {
            HarnessKind::Acp
        } else if self.probe.claude {
            HarnessKind::Claude
        } else if self.probe.codex {
            HarnessKind::Codex
        } else {
            self.kind
        }
    }

    async fn shutdown(&self) {
        if let Some(started) = &self.probe.driver_shutdown {
            started.add_permits(1);
        }
        if self.probe.stall_stop_once.swap(false, Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
    }

    fn set_gateway_env_names(
        &self,
        _names: fleet_harness::endpoint::GatewayEnvNames,
    ) -> Result<(), HarnessError> {
        if self.probe.refuse_env_binding {
            return Err(HarnessError::Unavailable(
                "synthetic binding refusal".into(),
            ));
        }
        Ok(())
    }

    async fn discard_fork(
        &self,
        _source: &Session,
        native: &NativeRef,
        launch: fleet_harness::spi::ForkLaunch<'_>,
    ) -> Result<(), HarnessError> {
        if self.probe.claude {
            return Err(HarnessError::Unsupported("recovering a native fork child"));
        }
        *self.probe.discarded_fork_route.lock().unwrap() =
            launch.endpoint.map(|route| route.name.to_string());
        self.probe
            .discarded_forks
            .lock()
            .unwrap()
            .extend(native.id.clone());
        if self.probe.fork_discard_refusal.load(Ordering::Relaxed) {
            return Err(HarnessError::Timeout("synthetic fork discard"));
        }
        if let Some(gate) = &self.probe.fork_recovery_gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        Ok(())
    }

    fn capabilities(&self, _agent: Option<&str>) -> Capabilities {
        Capabilities {
            resume: self.resume,
            steer_mid_turn: self.probe.steer_supported.load(Ordering::Relaxed),
            attachments: self.probe.attachments,
            fork: self.probe.fork_supported.load(Ordering::Relaxed),
            mcp_http: self.probe.mcp_http,
            interrupt: true,
            model_select: true,
            reasoning_effort: true,
            endpoint_routing: self.probe.acp || self.probe.codex,
            compact: self.probe.guarded_settings,
            permission_modes: vec![
                PermissionMode::Ask,
                PermissionMode::Plan,
                PermissionMode::FullAccess,
            ],
            ..Capabilities::default()
        }
    }

    async fn models(&self, _agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        let gate = self.probe.models_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        Vec::new()
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if let Some(error) = self.probe.open_failure.lock().unwrap().take() {
            return Err(error);
        }
        if let Some(gate) = &self.probe.gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
            spec.ensure_can_open()?;
        }
        if matches!(spec.resume_mode, fleet_harness::ResumeMode::Fork { .. }) {
            *self.probe.opened_fork_route.lock().unwrap() =
                spec.endpoint.as_ref().map(|route| route.name.to_string());
            self.probe.opened_forks.lock().unwrap().push((
                spec.session,
                spec.resume.clone().unwrap(),
                spec.resume_mode.clone(),
            ));
            if let Some(gate) = self.probe.fork_late_reply.clone() {
                let child = spec.session;
                tokio::spawn(async move {
                    gate.release.acquire().await.unwrap().forget();
                    sink.record_fork_native(NativeRef {
                        id: Some(format!("probe-{child}")),
                        ..NativeRef::default()
                    })
                    .await
                    .unwrap();
                    gate.entered.add_permits(1);
                });
                return Err(HarnessError::Timeout("synthetic fork reply"));
            }
            if let Some(gate) = &self.probe.fork_id_gate {
                if let Some(reply) = &self.probe.fork_reply_gate {
                    reply.entered.add_permits(1);
                    reply.release.acquire().await.unwrap().forget();
                }
                let record = sink.record_fork_native(NativeRef {
                    id: Some(format!("probe-{}", spec.session)),
                    ..NativeRef::default()
                });
                tokio::pin!(record);
                tokio::select! {
                    biased;
                    result = &mut record => result?,
                    () = std::future::ready(()) => {
                        self.probe.fork_record_pending.notify_one();
                        record.await?;
                    }
                }
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            if let Some(gate) = &self.probe.fork_open_gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            if self.probe.fork_launch_refusal {
                return Err(HarnessError::Launch {
                    program: "synthetic-claude".into(),
                    message: "launch refused".into(),
                });
            }
        }
        if spec.model_hold.as_ref().is_some_and(|hold| hold.chosen)
            && let Some(gate) = &self.probe.open_setting_gate
        {
            let probe = Arc::clone(&self.probe);
            probe.unsettled_choice.store(true, Ordering::Release);
            let watched = Arc::clone(&probe);
            sink.watch_open_model_choice(fleet_harness::ModelChoiceFence::new(move || {
                watched.unsettled_choice.load(Ordering::Acquire)
            }));
            let response = Arc::clone(gate);
            tokio::spawn(async move {
                response.release.acquire().await.unwrap().forget();
                probe.unsettled_choice.store(false, Ordering::Release);
            });
            gate.entered.add_permits(1);
            if self.probe.open_setting_driver_timeout {
                return Err(HarnessError::Timeout("waiting on older settings"));
            }
            std::future::pending::<()>().await;
        }
        let open_model_report = if self.probe.confirm_parked_choice
            && spec.model_hold.as_ref().is_some_and(|hold| hold.chosen)
        {
            let report = HarnessEvent::ModelFault {
                origin: ModelReportOrigin::Open,
                revision: sink.model_revision(),
                standing: self.probe.open_choice_timed_out,
                running: spec.model.clone(),
                running_effort: self
                    .probe
                    .parked_choice_effort
                    .clone()
                    .or_else(|| spec.reasoning_effort.clone()),
                reason: None,
            };
            sink.send(report.clone()).await.unwrap();
            Some(report)
        } else if self.probe.open_model_reports {
            let report = HarnessEvent::ModelFault {
                origin: ModelReportOrigin::Open,
                revision: sink.model_revision(),
                standing: true,
                running: Some("old".into()),
                running_effort: Some("high".into()),
                reason: Some("awaiting confirmation".into()),
            };
            sink.send(HarnessEvent::ModelFault {
                origin: ModelReportOrigin::Observed,
                revision: sink.model_revision(),
                standing: false,
                running: Some("wanted".into()),
                running_effort: None,
                reason: None,
            })
            .await
            .unwrap();
            sink.send(report.clone()).await.unwrap();
            sink.send(HarnessEvent::NativeRef(NativeRef {
                id: Some("synthetic-open-barrier".into()),
                ..NativeRef::default()
            }))
            .await
            .unwrap();
            Some(report)
        } else {
            None
        };
        self.probe
            .opened_managed_stdio
            .store(spec.managed_mcp.is_some(), Ordering::Relaxed);
        self.probe.sinks.lock().unwrap().insert(spec.session, sink);
        // A new connection: nothing withdrawn on it yet.
        *self.probe.withdrawal.lock().unwrap() = None;
        self.probe
            .resumes
            .lock()
            .unwrap()
            .push(spec.resume.as_ref().and_then(|r| r.id.clone()));
        self.probe
            .opened_modes
            .lock()
            .unwrap()
            .push(spec.permission_mode);
        self.probe
            .opened
            .lock()
            .unwrap()
            .push((spec.model.clone(), spec.model_hold.clone()));
        if self.probe.guarded_settings {
            *self.probe.wanted_pair.lock().unwrap() = ProbeModelPair {
                model: spec.model,
                effort: spec.reasoning_effort,
            };
        }
        let native = NativeRef {
            id: self.resume.then(|| format!("probe-{}", spec.session)),
            extra: serde_json::Value::Null,
        };
        let fork_total = self.probe.fork_total_input.load(Ordering::Relaxed);
        let fork_input = if fork_total > 0
            && matches!(spec.resume_mode, fleet_harness::ResumeMode::Fork { .. })
        {
            let baseline =
                spec.resume.unwrap().extra["token_usage_v1"]["synthetic-model"]["inputTokens"]
                    .as_u64()
                    .unwrap();
            Some(fork_total - baseline)
        } else {
            None
        };
        Ok(Arc::new(ProbeSession {
            probe: Arc::clone(&self.probe),
            session: spec.session,
            native,
            fork_input,
            open_model_report: std::sync::Mutex::new(open_model_report),
        }))
    }
}

#[derive(Debug)]
struct ProbeSession {
    probe: Arc<Probe>,
    session: SessionId,
    native: NativeRef,
    fork_input: Option<u64>,
    open_model_report: std::sync::Mutex<Option<HarnessEvent>>,
}

#[async_trait]
impl HarnessSession for ProbeSession {
    fn held_settings(&self) -> Option<fleet_core::handoff::HeldSettings> {
        self.probe
            .held_settings_reads
            .fetch_add(1, Ordering::Relaxed);
        None
    }

    fn executes_in_process(&self) -> bool {
        // The probe emits scripted events through the sink; it never launches a child.
        true
    }

    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        Some(turn.to_string())
    }

    fn latest_fork_is_at(&self, turn: TurnId, point: &str) -> bool {
        *self.probe.acp_latest_fork.lock().unwrap() == Some(turn) && point == turn.to_string()
    }

    fn needs_fresh_process(&self) -> bool {
        self.probe.unsettled_tail.load(Ordering::Acquire)
    }

    fn native_ref(&self) -> NativeRef {
        self.native.clone()
    }

    fn history_turn_closed(&self, _turn: TurnId) -> bool {
        !self.probe.unconfirmed_native_end.load(Ordering::Acquire)
    }

    async fn wait_history_process_exit(&self) -> bool {
        if let Some(gate) = &self.probe.fork_reap_gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
            return true;
        }
        self.probe.confirmed_process_exit.load(Ordering::Acquire)
    }

    fn preflight_turn(&self, input: &TurnInput) -> Result<(), HarnessError> {
        if input.content.iter().any(
            |block| matches!(block, ContentBlock::Text { text } if text.trim_start().starts_with("/compact")),
        ) {
            return Err(HarnessError::Unsupported(
                "use compaction instead of sending /compact as prompt text",
            ));
        }
        Ok(())
    }

    async fn start_turn_checked(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        let probe = &self.probe;
        if probe.pause_after_start == Some(false) {
            probe.paused.notify_one();
            probe.proceed.notified().await;
        }
        AuthorityEpoch::check(epoch.as_ref()).inspect_err(|error| {
            let denied = matches!(error, HarnessError::AuthorityChanged);
            probe.denied.store(denied, Ordering::Release);
        })?;
        self.start_turn(turn, input).await?;
        if probe.pause_after_start == Some(true) && probe.starts.load(Ordering::Acquire) == 1 {
            probe.paused.notify_one();
            probe.proceed.notified().await;
        }
        Ok(())
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        if input.content.iter().any(
            |block| matches!(block, ContentBlock::Text { text } if text.trim_start().starts_with("/compact")),
        ) {
            return Err(HarnessError::Unsupported(
                "use compaction instead of sending /compact as prompt text",
            ));
        }
        *self.probe.last_start.lock().unwrap() = Some(turn);
        if let Some(observer) = &self.probe.start_observer {
            observer.send((turn, input.clone())).unwrap();
        }
        let starts = self.probe.starts.fetch_add(1, Ordering::Relaxed);
        *self.probe.start_echo.lock().unwrap() = input.meta.echo();
        let entry = self.probe.dispatch_entry.lock().unwrap().take();
        if let Some(entry) = entry {
            entry.entered.add_permits(1);
            entry.release.acquire().await.unwrap().forget();
        }
        if self.probe.definite_start_refusal.load(Ordering::Acquire) {
            return Err(HarnessError::Unsupported("synthetic start refusal"));
        }
        if self.probe.startup_effort_refusal {
            return Err(HarnessError::StartupEffortRefused(Box::new(
                HarnessError::InvalidSetting("synthetic effort refusal".into()),
            )));
        }
        if let Some(gate) = &self.probe.guarded_refusal
            && starts == self.probe.guarded_refusal_at
        {
            self.probe.fault.store(true, Ordering::Relaxed);
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
            return Err(HarnessError::Unavailable("model not confirmed".into()));
        }
        if self.probe.guarded_settings {
            *self.probe.dispatched_pair.lock().unwrap() =
                Some(self.probe.wanted_pair.lock().unwrap().clone());
        }
        let queued = self.probe.sink(self.session).queued();
        self.probe.queued_at_start.lock().unwrap().push(queued);
        if self.probe.hang_start_turn.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        if self.probe.ambiguous_start.load(Ordering::Relaxed) {
            return Err(HarnessError::Timeout("synthetic start reply"));
        }
        if self.probe.proven_start_timeout.load(Ordering::Relaxed) {
            return Err(HarnessError::not_dispatched(HarnessError::Timeout(
                "synthetic start reply",
            )));
        }
        if let Some(input_tokens) = self.fork_input {
            self.probe
                .sink(self.session)
                .emit(EventKind::TurnEnded {
                    turn,
                    outcome: TurnOutcome::Completed,
                    usage: Some(Usage {
                        tokens: Some(Box::new(fleet_core::usage::TokenUsage {
                            input_tokens: Some(input_tokens),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }),
                })
                .await
                .map_err(|_| HarnessError::Closed)?;
        }
        Ok(())
    }

    async fn compact(
        &self,
        turn: TurnId,
        _instructions: Option<String>,
    ) -> Result<(), HarnessError> {
        self.probe.compact_calls.fetch_add(1, Ordering::Relaxed);
        if self.probe.compact_refused {
            return Err(HarnessError::Busy);
        }
        if let Some(gate) = &self.probe.compact_reply {
            let sink = self.probe.sink(self.session);
            sink.emit(EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            })
            .await
            .map_err(|_| HarnessError::Closed)?;
            sink.emit(EventKind::TurnEnded {
                turn,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await
            .map_err(|_| HarnessError::Closed)?;
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        Ok(())
    }

    fn confirms_settings(&self) -> bool {
        self.probe.guarded_settings
    }

    fn take_open_model_report(&self) -> Option<HarnessEvent> {
        self.open_model_report.lock().unwrap().take()
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.probe.steers.lock().unwrap().push(input);
        if let Some(gate) = &self.probe.steer_gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        if self.probe.steer_refused.load(Ordering::Relaxed) {
            return Err(HarnessError::Unavailable("full".into()).not_dispatched());
        }
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        if self.probe.interrupt_refused.load(Ordering::Relaxed) {
            return Err(HarnessError::Busy);
        }
        if self.probe.exit_after_interrupt {
            self.probe
                .sink(self.session)
                .send(HarnessEvent::Exited { error: None })
                .await
                .map_err(|_| HarnessError::Closed)?;
        }
        let request = self.probe.interrupt_approval.lock().unwrap().take();
        if let Some(request) = request {
            self.probe
                .sink(self.session)
                .emit(EventKind::ApprovalRequested { request })
                .await
                .map_err(|_| HarnessError::Closed)?;
            self.probe.response_recorded.notified().await;
        }
        Ok(())
    }

    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError> {
        if decision == Decision::Cancelled && self.probe.unknown_on_cancel.load(Ordering::Relaxed) {
            return Err(HarnessError::UnknownRequest(request));
        }
        let duplicate = {
            let mut decisions = self.probe.decisions.lock().unwrap();
            let duplicate = decisions.iter().any(|(id, _)| *id == request);
            decisions.push((request, decision));
            duplicate
        };
        if duplicate && self.probe.reject_duplicate_response.load(Ordering::Relaxed) {
            return Err(HarnessError::UnknownRequest(request));
        }
        if self.probe.refuse_response.load(Ordering::Relaxed) {
            return Err(HarnessError::Protocol(
                "scripted response failure".to_owned(),
            ));
        }
        self.probe.response_recorded.notify_one();
        Ok(())
    }

    async fn respond_checked(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        if let Some(gate) = &self.probe.respond_gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        let mode = self.probe.mode_on_respond.lock().unwrap().take();
        if let Some(mode) = mode {
            self.probe
                .sink(self.session)
                .send(HarnessEvent::PermissionMode(mode))
                .await
                .map_err(|_| HarnessError::Closed)?;
        }
        AuthorityEpoch::check(epoch.as_ref())?;
        if epoch.is_some() && self.probe.needs_person.load(Ordering::Relaxed) {
            return Err(HarnessError::NeedsPerson(
                "the agent did not announce this tool call",
            ));
        }
        self.respond(request, decision).await
    }

    fn begin_mode_edit(&self, _mode: PermissionMode) -> Option<fleet_harness::ModeEditId> {
        let edit = self.probe.mode_edits.fetch_add(1, Ordering::SeqCst);
        Some(fleet_harness::ModeEditId(edit as u64))
    }

    fn automatic_withdrawal(&self) -> Option<bool> {
        *self.probe.withdrawal.lock().unwrap()
    }

    fn end_mode_edit(&self, _edit: fleet_harness::ModeEditId) {
        self.probe.mode_edits.fetch_sub(1, Ordering::SeqCst);
    }

    async fn respond_with_outcome(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<Decision, HarnessError> {
        if let Some(delay) = self.probe.response_delay {
            tokio::time::sleep(delay).await;
        }
        let decision = if self.probe.cancel_response.load(Ordering::Relaxed) {
            Decision::Cancelled
        } else {
            decision
        };
        self.respond_checked(request, decision.clone(), epoch)
            .await?;
        Ok(decision)
    }

    fn approval_has_own_deadline(&self) -> bool {
        self.probe.response_delay.is_some()
    }

    fn parkable(&self) -> bool {
        self.probe.close_gate.is_none() || self.probe.parks_enabled.load(Ordering::Acquire)
    }

    async fn set_model(&self, model: compact_str::CompactString) -> Result<(), HarnessError> {
        self.probe
            .models
            .lock()
            .unwrap()
            .push(format!("set:{model}"));
        if self.probe.guarded_settings {
            self.probe.wanted_pair.lock().unwrap().model = Some(model);
        }
        Ok(())
    }

    async fn stage_guarded_settings(
        &self,
        model: Option<compact_str::CompactString>,
        effort: Option<compact_str::CompactString>,
    ) -> Result<(), HarnessError> {
        *self.probe.wanted_pair.lock().unwrap() = ProbeModelPair { model, effort };
        Ok(())
    }

    async fn set_reasoning_effort(
        &self,
        effort: Option<compact_str::CompactString>,
    ) -> Result<(), HarnessError> {
        if effort.is_none() {
            self.probe.effort_resets.fetch_add(1, Ordering::Relaxed);
        }
        Err(HarnessError::Unsupported("set_reasoning_effort"))
    }

    async fn choose_settings(
        &self,
        model: Option<compact_str::CompactString>,
        effort: Option<compact_str::CompactString>,
    ) -> Result<fleet_harness::ChosenSettings, HarnessError> {
        if model.as_deref() == Some("unknown-result") {
            return Err(HarnessError::Unavailable("no definitive reply".into()));
        }
        if model.is_none() && self.probe.confirm_parked_choice {
            return Err(HarnessError::Protocol("a choice needs a model".into()));
        }
        let asked_effort = effort.clone();
        let model = model.unwrap_or_default();
        let effort = effort.unwrap_or_default();
        self.probe
            .models
            .lock()
            .unwrap()
            .push(format!("choose:{model}/{effort}"));
        if model == "rejected" {
            *self.probe.model_choice_fault.lock().unwrap() =
                Some(fleet_core::model::ModelHold::new(
                    "the agent answered with model `running`",
                    Some("running".into()),
                    Some("low".into()),
                ));
            // As the ACP harness does: it reports what the agent runs.
            let _ = self
                .probe
                .sink(self.session)
                .send(HarnessEvent::ModelFault {
                    origin: ModelReportOrigin::Observed,
                    revision: self.probe.sink(self.session).model_revision(),
                    standing: true,
                    running: Some("running".into()),
                    running_effort: Some("low".into()),
                    reason: Some("the agent answered with model `running`".into()),
                })
                .await;
            return Err(HarnessError::Protocol(
                "the agent answered with model `running`".into(),
            ));
        }
        self.probe.fault.store(false, Ordering::Relaxed);
        if self.probe.report_model_choice {
            let sink = self.probe.sink(self.session);
            sink.send(HarnessEvent::ModelFault {
                origin: ModelReportOrigin::Choice,
                revision: sink.model_revision(),
                standing: false,
                running: Some(model.clone()),
                running_effort: asked_effort.clone(),
                reason: None,
            })
            .await
            .unwrap();
            tokio::time::timeout(WAIT, async {
                while sink.queued() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        // A model without an effort selector: no effort applies.
        let effort = if model == "no-effort" {
            fleet_harness::SettingNow::NotApplicable
        } else {
            asked_effort.map_or(
                fleet_harness::SettingNow::Unchanged,
                fleet_harness::SettingNow::Set,
            )
        };
        Ok(fleet_harness::ChosenSettings {
            model: fleet_harness::SettingNow::Set(model),
            effort,
        })
    }

    async fn set_permission_mode(&self, _mode: PermissionMode) -> Result<(), HarnessError> {
        if self.probe.fail_mode_switch.load(Ordering::Relaxed) {
            return Err(HarnessError::Timeout("mode change not applied in time"));
        }
        if self.probe.mode_fails.load(Ordering::Relaxed) {
            return Err(HarnessError::Protocol("the agent refused the mode".into()));
        }
        if self.probe.mode_unsupported.load(Ordering::Relaxed) {
            return Err(HarnessError::Unsupported("set_permission_mode"));
        }
        let report = *self.probe.report_on_switch.lock().unwrap();
        if let Some(mode) = report {
            self.probe
                .sink(self.session)
                .send(HarnessEvent::PermissionMode(mode))
                .await
                .map_err(|_| HarnessError::Closed)?;
        }
        Ok(())
    }

    async fn model_fault(&self) -> Result<bool, HarnessError> {
        let report = self.probe.model_report_on_check.lock().unwrap().take();
        if let Some(report) = report {
            self.probe
                .sink(self.session)
                .send(report)
                .await
                .map_err(|_| HarnessError::Closed)?;
        }
        Ok(self.probe.fault.load(Ordering::Relaxed))
    }

    fn acknowledge_open_model_choice(&self) {
        self.probe
            .open_choice_commits
            .fetch_add(1, Ordering::Relaxed);
    }

    fn open_model_choice_timed_out(&self) -> bool {
        self.probe.open_choice_timed_out
    }

    fn model_choice_unsettled(&self) -> bool {
        self.probe.unsettled_choice.load(Ordering::Acquire)
    }

    fn model_choice_fault(&self) -> Option<fleet_core::model::ModelHold> {
        self.probe.model_choice_fault.lock().unwrap().clone()
    }

    async fn close(&self, _mode: CloseMode) -> Result<NativeRef, HarnessError> {
        let index = self.probe.closes.fetch_add(1, Ordering::Relaxed);
        self.probe.close_observed.notify_one();
        if self.probe.close_refused.swap(false, Ordering::Relaxed) {
            return Err(HarnessError::Unavailable("synthetic close refusal".into()));
        }
        if let Some(gate) = &self.probe.accepted_close_gate {
            let gate = Arc::clone(gate);
            let sink = self.probe.sink(self.session);
            let error = self.probe.close_error.clone();
            tokio::spawn(async move {
                gate.release.acquire().await.unwrap().forget();
                let _ = sink.send(HarnessEvent::Exited { error }).await;
            });
            self.probe
                .accepted_close_gate
                .as_ref()
                .unwrap()
                .entered
                .add_permits(1);
            return Ok(self.native.clone());
        }
        if let Some(gate) = &self.probe.fork_close_gate
            && self
                .probe
                .opened_forks
                .lock()
                .unwrap()
                .iter()
                .any(|(id, _, _)| *id == self.session)
        {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        if index > 0
            && let Some(gate) = &self.probe.close_gate
        {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        let _ = self
            .probe
            .sink(self.session)
            .send(HarnessEvent::Exited {
                error: self.probe.close_error.clone(),
            })
            .await;
        Ok(self.native.clone())
    }
}

fn offered(id: &str, effect: DecisionEffect) -> ApprovalOption {
    ApprovalOption {
        id: id.into(),
        label: id.into(),
        effect,
    }
}

fn approval(
    turn: TurnId,
    subject: ApprovalSubject,
    options: Vec<ApprovalOption>,
) -> ApprovalRequest {
    ApprovalRequest {
        id: RequestId::new(),
        turn,
        item: None,
        subject,
        options,
    }
}

fn tool_subject() -> ApprovalSubject {
    ApprovalSubject::Tool {
        name: "Bash".into(),
        tool_kind: ToolKind::Execute,
        title: "rm -rf /tmp/x".into(),
        input: serde_json::Value::Null,
    }
}

impl Rig {
    /// Starts a turn on `id` and makes the probe harness announce it.
    async fn probe_turn(&self, probe: &Probe, id: SessionId) -> TurnId {
        let turn = self.send(id, "go").await.unwrap();
        probe
            .sink(id)
            .emit(EventKind::TurnStarted {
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

async fn hold_rig() -> (Rig, Arc<Probe>, SessionId, TurnId) {
    hold_rig_with(true, Probe::default()).await
}

async fn hold_rig_with(delegation: bool, probe: Probe) -> (Rig, Arc<Probe>, SessionId, TurnId) {
    Box::pin(hold_rig_configured(
        delegation,
        Probe {
            guarded_settings: true,
            ..probe
        },
    ))
    .await
}

async fn hold_rig_configured(
    delegation: bool,
    probe: Probe,
) -> (Rig, Arc<Probe>, SessionId, TurnId) {
    let (rig, probe, session) = hold_session(delegation, probe).await;
    let turn = rig.probe_turn(&probe, session).await;
    (rig, probe, session, turn)
}

async fn hold_session(delegation: bool, probe: Probe) -> (Rig, Arc<Probe>, SessionId) {
    let probe = Arc::new(Probe {
        acp: true,
        antigravity_preset: true,
        ..probe
    });
    let drivers = probe_registry(&probe, true).with(Arc::new(FakeDriver::default()));
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let config = DaemonConfig {
        limits: limits(8, 8).into(),
        delegation,
        ..DaemonConfig::default()
    };
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        config,
        drivers,
        Supervisor::new(),
    )
    .await
    .unwrap();
    let rig = Rig { kernel, home, cwd };
    let session = rig
        .kernel
        .sessions
        .create(&hold_person(), hold_create(&rig, "antigravity"))
        .await
        .unwrap();
    (rig, probe, session.id)
}

fn hold_create(rig: &Rig, agent: &str) -> CreateSession {
    let mut request = rig.req(Some(agent), None);
    request.harness.kind = HarnessKind::Acp;
    request.no_endpoint = true;
    request
}

fn hold_person() -> RequestCtx {
    let mut context = RequestCtx::internal();
    context.caller = Caller::Person;
    context.held_turn_replies = true;
    context
}

fn hold_request(session: SessionId, input: TurnInput) -> RequestBody {
    RequestBody::SendTurn {
        session,
        input,
        options: SendOptions::default(),
        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
        source_label: None,
    }
}

async fn hold_send(
    rig: &Rig,
    mut context: RequestCtx,
    body: RequestBody,
    consent: bool,
) -> Result<ResponseBody, (fleet_protocol::ProtoError, bool)> {
    context.meta.hold_if_busy = consent;
    rig.kernel.handle(&context, body).await.map_err(|error| {
        let not_sent = error.not_sent;
        (error.into(), not_sent)
    })
}

#[cfg(unix)]
async fn hold_client(rig: &Rig, aware: bool) -> fleet_client::Client {
    use fleet_client::ConnectOptions;
    use fleet_protocol::handshake::feature::{HELD_TURN_REPLIES, QUEUED_TURN_REPLIES};
    use fleet_protocol::{ClientKind, Codec};

    let proof_key = [17; 32];
    let stream =
        fleet_daemon::server::held_input_test_socket(Arc::clone(&rig.kernel), &proof_key).unwrap();
    let mut client = hold_person().client;
    client.kind = ClientKind::Cli;
    let mut features = vec![QUEUED_TURN_REPLIES.into()];
    if aware {
        features.push(HELD_TURN_REPLIES.into());
    }
    fleet_client::Client::handshake_over(
        stream,
        &proof_key,
        &ConnectOptions {
            client,
            build_id: fleet_core::build_id::UNKNOWN.into(),
            codec: Codec::MessagePack,
            handshake_timeout: WAIT,
            lease_interval: WAIT,
            request_timeout: Some(WAIT),
            outbound_queue: 8,
            subscription_queue: 8,
            session_credential: None,
            remote: None,
            session_homes: Vec::new(),
            session_homes_unknown: false,
            features,
        },
    )
    .await
    .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn held_reply_requires_both_peers_and_request_consent() {
    use fleet_protocol::RequestMeta;
    use fleet_protocol::handshake::feature::HELD_TURN_REPLIES;
    use fleet_protocol::response::HELD_TURN_MESSAGE;

    let (rig, probe, session, _) = hold_rig().await;
    let request = hold_request(session, TurnInput::text("go"));
    let legacy = hold_client(&rig, false).await;
    let aware = hold_client(&rig, true).await;
    let oracle = legacy.request(request.clone()).await.unwrap_err();
    for (client, consent) in [(&legacy, true), (&aware, false)] {
        let error = client
            .request_with(
                RequestMeta {
                    hold_if_busy: consent,
                    ..RequestMeta::default()
                },
                request.clone(),
            )
            .await
            .unwrap_err();
        let fleet_client::ClientError::Daemon(oracle) = &oracle else {
            panic!();
        };
        let fleet_client::ClientError::Daemon(error) = error else {
            panic!();
        };
        assert_eq!(*oracle, error);
    }
    let mut without_hello = hold_person();
    without_hello.held_turn_replies = false;
    assert_hold_preserves_send(&rig, &without_hello, request.clone()).await;

    let reply = aware
        .request_with(
            RequestMeta {
                hold_if_busy: true,
                ..RequestMeta::default()
            },
            request,
        )
        .await
        .unwrap();
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
    assert!(
        matches!(reply, ResponseBody::TurnHeld { message, .. } if message == HELD_TURN_MESSAGE)
    );
    assert!(aware.manifest().has_feature(HELD_TURN_REPLIES));
}

async fn assert_hold_preserves_send(rig: &Rig, context: &RequestCtx, body: RequestBody) {
    let oracle = hold_send(rig, context.clone(), body.clone(), false).await;
    let candidate = hold_send(rig, context.clone(), body, true).await;
    assert_eq!(candidate, oracle);
}

async fn hold_end(probe: &Probe, session: SessionId, turn: TurnId, outcome: TurnOutcome) {
    probe
        .sink(session)
        .emit(EventKind::TurnEnded {
            turn,
            outcome,
            usage: None,
        })
        .await
        .unwrap();
}

async fn hold_turn(rig: &Rig, session: SessionId, input: TurnInput) -> TurnId {
    let ResponseBody::TurnHeld { turn, .. } =
        hold_send(rig, hold_person(), hold_request(session, input), true)
            .await
            .unwrap()
    else {
        panic!();
    };
    turn
}

#[cfg(unix)]
#[tokio::test]
async fn mcp_person_send_is_unchanged() {
    use super::session_tools::{messages, post};
    use fleet_mcp::McpOptions;
    use fleet_protocol::handshake::feature::HELD_TURN_REPLIES;
    use fleet_protocol::{ErrorCode, RequestMeta};
    use serde_json::json;

    let (rig, probe, session, predecessor) = hold_rig().await;
    let paths = fleet_client::Paths::new(rig.home.path());
    let options = McpOptions::http(paths.clone()).without_spawn();
    let stdio = McpOptions::stdio(paths);
    for options in [&stdio, &options] {
        assert!(
            options
                .connect
                .features
                .iter()
                .any(|name| name == HELD_TURN_REPLIES)
        );
    }
    let proof_key = [17; 32];
    let socket =
        fleet_daemon::server::held_input_test_socket(Arc::clone(&rig.kernel), &proof_key).unwrap();
    let client = fleet_client::Client::handshake_over(socket, &proof_key, &stdio.connect)
        .await
        .unwrap();
    let bearer = "01234567890123456789012345678901";
    let server = fleet_mcp::bind_http(
        "127.0.0.1:0".parse().unwrap(),
        bearer,
        options.client(client),
    )
    .await
    .unwrap();
    let url = format!("http://{}/mcp", server.local_addr().unwrap());
    let shutdown = server.shutdown_token();
    let running = tokio::spawn(server.serve());
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "route-test", "version": "0"}}});
    let opened = post(&url, bearer, None, init, Some(1)).await;
    let mcp_session = opened.headers["mcp-session-id"].to_str().unwrap();
    let initialized = post(
        &url,
        bearer,
        Some(mcp_session),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        None,
    )
    .await;
    assert!(initialized.status.is_success());
    let response = post(
        &url,
        bearer,
        Some(mcp_session),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
            "name": "fleet_session_send", "arguments": {"session": session, "text": "go"}}}),
        Some(2),
    )
    .await;
    let (oracle, unsent) = hold_send(
        &rig,
        hold_person(),
        hold_request(session, TurnInput::text("go")),
        false,
    )
    .await
    .unwrap_err();
    assert!(unsent && oracle.holder.is_none() && oracle.retry_after_ms.is_none());
    let result = &messages(&response.body)[0]["result"];
    assert_eq!(result["isError"], true);
    assert_eq!(
        result["content"][0]["text"],
        format!(
            "{:?}: {}. The target is in a state that does not allow this; inspect it with fleet_session, fleet_worktrees or fleet_worktree_groups.",
            oracle.code,
            oracle.message.trim_end_matches('.')
        )
    );
    let socket =
        fleet_daemon::server::held_input_test_socket(Arc::clone(&rig.kernel), &proof_key).unwrap();
    let client = fleet_client::Client::handshake_over(socket, &proof_key, &stdio.connect)
        .await
        .unwrap();
    let reply = client
        .request_with(
            RequestMeta {
                hold_if_busy: true,
                ..RequestMeta::default()
            },
            hold_request(session, TurnInput::text("go")),
        )
        .await;
    let Err(fleet_client::ClientError::Daemon(error)) = reply else {
        panic!("{reply:?}")
    };
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(error, oracle);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    rig.wait_state(session, "idle", |state| matches!(state, SessionState::Idle))
        .await;
    rig.probe_turn(&probe, session).await;
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    let response = post(
        &url,
        bearer,
        Some(mcp_session),
        json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
        "name": "fleet_session_send", "arguments": {
            "session": session, "text": "go", "next_turn": true, "wait": true
        }}}),
        Some(3),
    )
    .await;
    let result = &messages(&response.body)[0]["result"];
    let receipt: serde_json::Value =
        serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["status"], "held");
    assert_eq!(receipt["session"], json!(session));
    assert!(serde_json::from_value::<TurnId>(receipt["turn"].clone()).is_ok());
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    shutdown.cancel();
    tokio::time::timeout(WAIT, running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn hold_start_event(probe: &Probe, session: SessionId, turn: TurnId) {
    probe
        .sink(session)
        .emit(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
}

async fn hold_notice(sub: &mut Subscription, turn: TurnId) -> fleet_core::event::Notice {
    loop {
        if let EventBody::Session { event, .. } = next_body(sub).await
            && let EventKind::ItemUpserted { item } = event.kind
            && item.turn == Some(turn)
            && let ItemBody::Notice(notice) = item.body
            && notice.code == "held_turn_not_sent"
        {
            return notice;
        }
    }
}

#[tokio::test]
async fn pending_report_refuses_the_held_queue_and_still_runs() {
    use fleet_core::model::DelegationDeliveryState::ReportAccepted;

    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let refused = hold_turn(&rig, session, TurnInput::text("first")).await;
    let waiting = hold_turn(&rig, session, TurnInput::text("second")).await;
    let notice_claim = rig.kernel.broker.pause_notice_claim_for_test().await;
    queue_held_test_report(&rig, session).await;
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    hold_notice(&mut events, refused).await;
    hold_notice(&mut events, waiting).await;
    drop(notice_claim);
    let report = wait_for("automatic report turn", || async {
        (held_test_report_state(&rig, session).await == ReportAccepted
            && probe.starts.load(Ordering::Relaxed) == 2)
            .then(|| probe.last_start.lock().unwrap().unwrap())
    })
    .await;
    assert!(![predecessor, refused, waiting].contains(&report));
    hold_start_event(&probe, session, report).await;
    hold_end(&probe, session, report, TurnOutcome::Completed).await;
    rig.wait_state(session, "idle", |state| matches!(state, SessionState::Idle))
        .await;
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    assert_eq!(held_refusals(&rig, session).await, [refused, waiting]);
}

async fn queue_held_test_report(rig: &Rig, session: SessionId) -> SessionId {
    let child = rig
        .kernel
        .broker
        .tool_host(session)
        .call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate",
            serde_json::json!({"harness": "fake", "worktree": "none", "prompt": "go"}),
        )
        .await;
    assert!(!child.is_error, "{}", child.text);
    wait_for("pending report", || async {
        rig.kernel
            .broker
            .has_pending_report_for_test(session)
            .then_some(())
    })
    .await;
    let child: serde_json::Value = serde_json::from_str(&child.text).unwrap();
    serde_json::from_value(child["delegate"].clone()).unwrap()
}

async fn held_test_report_state(
    rig: &Rig,
    session: SessionId,
) -> fleet_core::model::DelegationDeliveryState {
    let request = RequestBody::ListDelegationDelivery {
        parent: session,
        page: PageRequest::default(),
    };
    let ResponseBody::DelegationDelivery(page) =
        rig.kernel.handle(&hold_person(), request).await.unwrap()
    else {
        panic!()
    };
    let [report] = page.items.as_slice() else {
        panic!()
    };
    report.outcome
}

async fn held_refusals(rig: &Rig, session: SessionId) -> Vec<TurnId> {
    let page = rig
        .kernel
        .sessions
        .transcript(session, PageRequest::default())
        .await
        .unwrap();
    page.items
        .into_iter()
        .filter_map(|item| match item.body {
            ItemBody::Notice(notice) if notice.code == "held_turn_not_sent" => item.turn,
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn report_start_timeout_refuses_waiting_input() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let refused = hold_turn(&rig, session, TurnInput::text("first")).await;
    let waiting = hold_turn(&rig, session, TurnInput::text("second")).await;
    let notice_claim = rig.kernel.broker.pause_notice_claim_for_test().await;
    queue_held_test_report(&rig, session).await;
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    hold_notice(&mut events, refused).await;
    drop(notice_claim);
    collect_until(&mut events, |label| label == "notice:delivery_unknown").await;
    rig.wait_state(session, "idle", |state| matches!(state, SessionState::Idle))
        .await;
    let report = probe.last_start.lock().unwrap().unwrap();
    assert!(![predecessor, refused, waiting].contains(&report));
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);

    let notices = wait_for("refusal for waiting input", || async {
        let notices = held_refusals(&rig, session).await;
        notices.contains(&waiting).then_some(notices)
    })
    .await;
    assert_eq!(notices, [refused, waiting]);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn report_tail_refuses_with_person_held_reports() {
    use fleet_core::model::DelegationDeliveryState::ReportUnread;

    let (rig, probe, session, predecessor) = hold_rig().await;
    let notice_claim = rig.kernel.broker.pause_notice_claim_for_test().await;
    let child = queue_held_test_report(&rig, session).await;
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    rig.wait_state(session, "idle", |state| matches!(state, SessionState::Idle))
        .await;
    rig.kernel.sessions.park(session).await.unwrap();
    rig.kernel
        .sessions
        .resume(&hold_person(), session, StopScope::Session)
        .await
        .unwrap();
    let peer = rig
        .kernel
        .sessions
        .send_turn_as_guarded(
            &RequestCtx::internal(),
            session,
            TurnInput::text("go"),
            Provenance::Agent { from: child },
            None,
        )
        .await
        .unwrap();
    hold_start_event(&probe, session, peer).await;
    assert_eq!(held_test_report_state(&rig, session).await, ReportUnread);
    let refused = hold_turn(&rig, session, TurnInput::text("first")).await;
    let waiting = hold_turn(&rig, session, TurnInput::text("second")).await;
    let mut events = rig.subscribe();
    hold_end(&probe, session, peer, TurnOutcome::Completed).await;
    hold_notice(&mut events, refused).await;
    drop(notice_claim);
    assert_eq!(held_test_report_state(&rig, session).await, ReportUnread);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    hold_notice(&mut events, waiting).await;
    let notices = wait_for("refusal for waiting input", || async {
        let notices = held_refusals(&rig, session).await;
        notices.contains(&waiting).then_some(notices)
    })
    .await;
    assert_eq!(notices, [refused, waiting]);
}

#[tokio::test]
async fn report_tail_refuses_when_the_verdict_write_fails() {
    use fleet_core::model::DelegationDeliveryState::ReportAccepted;

    let (rig, probe, session, predecessor) = hold_rig_configured(true, Probe::default()).await;
    let mut events = rig.subscribe();
    let refused = hold_turn(&rig, session, TurnInput::text("first")).await;
    let waiting = hold_turn(&rig, session, TurnInput::text("second")).await;
    let notice_claim = rig.kernel.broker.pause_notice_claim_for_test().await;
    queue_held_test_report(&rig, session).await;
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    hold_notice(&mut events, refused).await;
    rusqlite::Connection::open(Paths::new(rig.home.path()).db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER reject_verdict BEFORE UPDATE ON broker_delivery_turn_owners
         WHEN OLD.phase = 'submitting' AND NEW.phase = 'idle'
         BEGIN SELECT RAISE(FAIL, 'verdict write refused'); END;",
        )
        .unwrap();
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    drop(notice_claim);
    let report = wait_for("automatic report turn", || async {
        (held_test_report_state(&rig, session).await == ReportAccepted
            && probe.starts.load(Ordering::Relaxed) == 2)
            .then(|| probe.last_start.lock().unwrap().unwrap())
    })
    .await;
    assert!(![predecessor, refused, waiting].contains(&report));
    let result = hold_send(
        &rig,
        hold_person(),
        hold_request(session, TurnInput::text("go")),
        true,
    )
    .await;
    let phase: String = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT phase FROM broker_delivery_turn_owners WHERE session_id = ?1",
                [session.as_bytes()],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(phase, "submitting");
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    assert_eq!(
        (
            held_refusals(&rig, session).await,
            result.map_err(|(error, _)| error.code)
        ),
        (vec![refused, waiting], Err(ErrorCode::Conflict)),
    );
}

#[tokio::test]
async fn report_tail_refuses_when_the_person_start_is_unknown() {
    use fleet_core::model::DelegationDeliveryState::ReportAccepted;

    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let refused = hold_turn(&rig, session, TurnInput::text("first")).await;
    let waiting = hold_turn(&rig, session, TurnInput::text("second")).await;
    let notice_claim = rig.kernel.broker.pause_notice_claim_for_test().await;
    queue_held_test_report(&rig, session).await;
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    hold_notice(&mut events, refused).await;
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    let error = rig
        .kernel
        .sessions
        .send_turn(&hold_person(), session, TurnInput::text("go"))
        .await
        .unwrap_err();
    assert!(!error.not_sent);
    drop(notice_claim);
    assert_eq!(held_test_report_state(&rig, session).await, ReportAccepted);
    rig.wait_state(session, "idle", |state| matches!(state, SessionState::Idle))
        .await;
    let person = probe.last_start.lock().unwrap().unwrap();
    assert!(![predecessor, refused, waiting].contains(&person));
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    assert_eq!(held_refusals(&rig, session).await, [refused, waiting]);
}

#[tokio::test]
async fn compaction_refuses_waiting_input() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let waiting = hold_turn(&rig, session, TurnInput::text("go")).await;
    let (_, queued) = rig
        .kernel
        .sessions
        .compact(session, hold_compact())
        .await
        .unwrap();
    assert!(queued);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    hold_notice(&mut events, waiting).await;
    assert_eq!(probe.compact_calls.load(Ordering::Relaxed), 1);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
}

async fn next_turn_rig(
    kind: HarnessKind,
) -> (
    Rig,
    Arc<Probe>,
    SessionId,
    TurnId,
    tokio::sync::mpsc::UnboundedReceiver<(TurnId, TurnInput)>,
) {
    let (observer, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let probe = Arc::new(Probe {
        start_observer: Some(observer),
        steer_supported: true.into(),
        ..Probe::default()
    });
    let drivers = DriverRegistry::new().with(Arc::new(ProbeDriver {
        probe: Arc::clone(&probe),
        resume: true,
        kind,
    }));
    let rig = rig_with(limits(4, 4), drivers).await;
    let mut request = rig.req((kind == HarnessKind::Acp).then_some("synthetic-acp"), None);
    request.harness.kind = kind;
    request.permission_mode = Some(PermissionMode::Plan);
    let session = rig
        .kernel
        .sessions
        .create(&hold_person(), request)
        .await
        .unwrap()
        .id;
    let mut events = rig.subscribe();
    let mut sender = hold_person();
    sender.client.kind = fleet_protocol::ClientKind::Cli;
    sender.meta.next_turn = true;
    let request = hold_request(session, TurnInput::text("active"));
    let ResponseBody::TurnStarted { turn: active } =
        rig.kernel.handle(&sender, request).await.unwrap()
    else {
        panic!("idle send must start immediately");
    };
    assert_eq!(starts.try_recv().unwrap().0, active);
    hold_start_event(&probe, session, active).await;
    assert!(matches!(
        held_dispatch_event(&mut events, active).await,
        EventKind::TurnStarted { .. }
    ));
    (rig, probe, session, active, starts)
}

#[tokio::test]
async fn next_turn_preserves_sender_and_fifo_across_harnesses() {
    use fleet_daemon::ctx::{Evidence, SessionCaller};

    for kind in [HarnessKind::Claude, HarnessKind::Codex, HarnessKind::Acp] {
        let (rig, probe, session, active, mut starts) = next_turn_rig(kind).await;
        let mut events = rig.subscribe();
        let send = |text| hold_request(session, TurnInput::text(text));
        let plain = hold_send(&rig, hold_person(), send("plain"), true)
            .await
            .unwrap_err();
        assert_eq!(plain.0.code, ErrorCode::Conflict);
        let from = SessionId::new();
        let mut sender = hold_person();
        sender.client.kind = fleet_protocol::ClientKind::Cli;
        sender.meta.next_turn = true;
        sender.caller = Caller::Session(SessionCaller {
            session: Some(from),
            harness: None,
            evidence: Evidence::Credential,
        });
        let mut expected = Vec::new();
        for text in ["first", "second"] {
            let ResponseBody::TurnHeld { turn, .. } =
                rig.kernel.handle(&sender, send(text)).await.unwrap()
            else {
                panic!("busy {kind:?} must hold");
            };
            expected.push((turn, text));
        }
        sender.cancel.cancel();
        assert!(starts.try_recv().is_err());
        hold_end(&probe, session, active, TurnOutcome::Completed).await;
        for (turn, text) in expected {
            let (actual, input) = tokio::time::timeout(WAIT, starts.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(actual, turn);
            assert_eq!(input.content, TurnInput::text(text).content);
            assert_eq!(input.meta.source(), sender.sent_source(None).as_ref());
            hold_start_event(&probe, session, turn).await;
            assert!(matches!(held_dispatch_event(&mut events, turn).await,
                EventKind::TurnStarted { provenance: Provenance::Agent { from: id }, .. } if id == from));
            assert!(starts.try_recv().is_err());
            hold_end(&probe, session, turn, TurnOutcome::Completed).await;
        }
        assert!(probe.steers.lock().unwrap().is_empty());
    }
}

async fn held_verdicts(
    events: &mut Subscription,
    through: TurnId,
) -> Vec<(Option<TurnId>, String)> {
    let mut verdicts = Vec::new();
    loop {
        let EventBody::Session { event, .. } = next_body(events).await else {
            continue;
        };
        let (turn, notice) = match event.kind {
            EventKind::Notice { notice } => (None, notice),
            EventKind::ItemUpserted { item } => match item.body {
                ItemBody::Notice(notice) => (item.turn, notice),
                _ => continue,
            },
            _ => continue,
        };
        if matches!(
            notice.code.as_str(),
            "delivery_unknown" | "held_turn_not_sent"
        ) {
            verdicts.push((turn, notice.code.to_string()));
            if turn == Some(through) {
                return verdicts;
            }
        }
    }
}

#[tokio::test]
async fn next_turn_timeout_is_unknown_and_drops_the_tail() {
    let (rig, probe, session, active, mut starts) = next_turn_rig(HarnessKind::Codex).await;
    let mut events = rig.subscribe();
    let mut sender = hold_person();
    sender.meta.next_turn = true;
    let mut held = Vec::new();
    for text in ["unknown", "tail"] {
        let request = hold_request(session, TurnInput::text(text));
        let ResponseBody::TurnHeld { turn, .. } =
            rig.kernel.handle(&sender, request).await.unwrap()
        else {
            panic!("expected a held send");
        };
        held.push(turn);
    }
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    hold_end(&probe, session, active, TurnOutcome::Completed).await;
    assert_eq!(
        held_verdicts(&mut events, held[1]).await,
        [
            (Some(held[0]), "delivery_unknown".to_owned()),
            (Some(held[1]), "held_turn_not_sent".to_owned())
        ]
    );
    assert_eq!(starts.try_recv().unwrap().0, held[0]);
    assert!(starts.try_recv().is_err());
}

#[tokio::test]
async fn next_turn_precedes_a_racing_schedule() {
    let (rig, probe, session, active, mut starts) = next_turn_rig(HarnessKind::Claude).await;
    let mut sender = hold_person();
    sender.meta.next_turn = true;
    let mut request = hold_request(session, TurnInput::text("held"));
    if let RequestBody::SendTurn { if_busy, .. } = &mut request {
        *if_busy = fleet_protocol::request::SendTurnIfBusy::Reject;
    }
    let ResponseBody::TurnHeld { turn, .. } = rig.kernel.handle(&sender, request).await.unwrap()
    else {
        panic!("slot policy must not prevent a next-turn hold");
    };
    let sessions = &rig.kernel.sessions;
    let (idle, release) = sessions.turn_idle_pause().arm(session);
    hold_end(&probe, session, active, TurnOutcome::Completed).await;
    tokio::time::timeout(WAIT, idle).await.unwrap().unwrap();
    let scheduled = TurnId::new();
    let ctx = RequestCtx::internal();
    let options = SendOptions::default();
    let mut delivery = std::pin::pin!(sessions.send_turn_scheduled(
        &ctx,
        session,
        TurnInput::text("due"),
        &options,
        Provenance::Human,
        scheduled,
        None,
    ));
    assert!(futures::poll!(&mut delivery).is_pending());
    release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, starts.recv())
            .await
            .unwrap()
            .unwrap()
            .0,
        turn
    );
    hold_start_event(&probe, session, turn).await;
    hold_end(&probe, session, turn, TurnOutcome::Completed).await;
    assert_eq!(
        tokio::time::timeout(WAIT, delivery).await.unwrap().unwrap(),
        scheduled
    );
    assert_eq!(starts.try_recv().unwrap().0, scheduled);
    hold_start_event(&probe, session, scheduled).await;
    hold_end(&probe, session, scheduled, TurnOutcome::Completed).await;
}

#[tokio::test]
async fn next_turn_capacity_is_shared_across_sessions_and_released() {
    use fleet_daemon::ctx::{Evidence, SessionCaller};

    let (rig, probe, first, _, _starts) = next_turn_rig(HarnessKind::Claude).await;
    let mut request = rig.req(None, None);
    request.harness.kind = HarnessKind::Claude;
    request.permission_mode = Some(PermissionMode::Plan);
    let second = rig
        .kernel
        .sessions
        .create(&hold_person(), request)
        .await
        .unwrap()
        .id;
    let mut events = rig.subscribe();
    let active = rig.send(second, "active").await.unwrap();
    hold_start_event(&probe, second, active).await;
    assert!(matches!(
        held_dispatch_event(&mut events, active).await,
        EventKind::TurnStarted { .. }
    ));
    let mut person = hold_person();
    person.meta.next_turn = true;
    let mut sender = person.clone();
    sender.caller = Caller::Session(SessionCaller {
        session: Some(SessionId::new()),
        harness: None,
        evidence: Evidence::Credential,
    });
    let send = async |caller: &RequestCtx, session, text: &str| {
        rig.kernel
            .handle(caller, hold_request(session, TurnInput::text(text)))
            .await
    };
    for _ in 0..32 {
        assert!(matches!(
            send(&sender, first, "waiting").await.unwrap(),
            ResponseBody::TurnHeld { .. }
        ));
    }
    let full = send(&sender, second, "more").await.unwrap_err();
    assert!(full.not_sent && full.code == ErrorCode::Conflict);
    assert!(matches!(
        send(&person, second, "continue").await.unwrap(),
        ResponseBody::TurnHeld { .. }
    ));
    rig.kernel.sessions.interrupt(first).await.unwrap();
    let empty = TurnInput::text("").with_source(sender.sent_source(None).unwrap());
    let overhead = serde_json::to_vec(&empty).unwrap().len();
    let large = "x".repeat(512 * 1024 - overhead);
    assert!(matches!(
        send(&sender, second, &large).await.unwrap(),
        ResponseBody::TurnHeld { .. }
    ));
    let full = send(&sender, first, "more").await.unwrap_err();
    assert!(full.not_sent && full.code == ErrorCode::Conflict);
    assert!(matches!(
        send(&person, first, "continue").await.unwrap(),
        ResponseBody::TurnHeld { .. }
    ));
    rig.kernel.sessions.interrupt(second).await.unwrap();
    assert!(matches!(
        send(&sender, first, &large).await.unwrap(),
        ResponseBody::TurnHeld { .. }
    ));
}

#[tokio::test]
async fn next_turn_shares_capacity_and_cancels_on_interrupt() {
    let (rig, probe, session) = hold_session(
        true,
        Probe {
            guarded_settings: true,
            ..Probe::default()
        },
    )
    .await;
    let mut events = rig.subscribe();
    let active = rig.send(session, "active").await.unwrap();
    hold_start_event(&probe, session, active).await;
    assert!(matches!(
        held_dispatch_event(&mut events, active).await,
        EventKind::TurnStarted { .. }
    ));
    let mut sender = hold_person();
    sender.meta.next_turn = true;
    let send = || hold_request(session, TurnInput::text("queued"));
    let mut steer = send();
    if let RequestBody::SendTurn { options, .. } = &mut steer {
        options.steer = true;
    }
    let error = rig.kernel.handle(&sender, steer).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    let plain = |last: &str| {
        let blocks = ["", last].map(|text| ContentBlock::Text { text: text.into() });
        TurnInput::blocks(blocks.into())
    };
    let empty = hold_request(session, plain(""));
    let error = rig.kernel.handle(&sender, empty.clone()).await.unwrap_err();
    assert!(error.not_sent && error.code == ErrorCode::InvalidRequest);
    assert!(error.message.contains("nonempty"));
    assert_hold_preserves_send(&rig, &hold_person(), empty).await;
    let first = hold_turn(&rig, session, plain(" ")).await;
    for _ in 1..64 {
        assert!(matches!(
            rig.kernel.handle(&sender, send()).await.unwrap(),
            ResponseBody::TurnHeld { .. }
        ));
    }
    let error = rig.kernel.handle(&sender, send()).await.unwrap_err();
    assert!(error.not_sent);
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(rig.kernel.sessions.park(session).await.is_err());
    rig.kernel.sessions.interrupt(session).await.unwrap();
    assert!(
        hold_notice(&mut events, first)
            .await
            .message
            .contains("canceled")
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn held_queue_advances_without_reports() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let first = hold_turn(&rig, session, TurnInput::text("first")).await;
    let second = hold_turn(&rig, session, TurnInput::text("second")).await;
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    for (turn, count) in [(first, 2), (second, 3)] {
        wait_for("dispatch", || async {
            (probe.starts.load(Ordering::Relaxed) == count).then_some(())
        })
        .await;
        assert_eq!(*probe.last_start.lock().unwrap(), Some(turn));
        hold_start_event(&probe, session, turn).await;
        hold_end(&probe, session, turn, TurnOutcome::Completed).await;
    }
    assert_eq!(held_refusals(&rig, session).await, Vec::<TurnId>::new());
}

#[tokio::test]
async fn guarded_wakes_precede_a_send_at_the_turn_boundary() {
    use SessionStateKind::{Idle, Parked, Running};
    use fleet_protocol::request::SendTurnIfBusy;

    let (observer, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let (rig, probe, session) = hold_session(
        true,
        Probe {
            guarded_settings: true,
            start_observer: Some(observer),
            ..Probe::default()
        },
    )
    .await;
    let mut events = rig.subscribe();
    let active = rig.send(session, "active").await.unwrap();
    assert_eq!(starts.try_recv().unwrap().0, active);
    let wake = |text: &str, states, if_busy| RequestBody::SendTurn {
        session,
        input: TurnInput::text(text),
        options: SendOptions {
            if_state: Some(states),
            steer: false,
        },
        if_busy,
        source_label: None,
    };
    let mut steer = wake("steer", vec![Idle, Parked, Running], SendTurnIfBusy::Queue);
    if let RequestBody::SendTurn { options, .. } = &mut steer {
        options.steer = true;
    }
    let (error, not_sent) = hold_send(&rig, hold_person(), steer, true)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert_eq!(error.unsupported_feature.as_deref(), Some("steer_mid_turn"));
    assert!(not_sent);
    for (text, states, policy, consent) in [
        ("legacy", vec![Idle, Parked], SendTurnIfBusy::Queue, false),
        ("now", vec![Idle, Parked], SendTurnIfBusy::Reject, true),
        ("idle", vec![Idle], SendTurnIfBusy::Queue, true),
        ("parked", vec![Parked], SendTurnIfBusy::Queue, true),
        ("/compact", vec![Idle, Parked], SendTurnIfBusy::Queue, true),
    ] {
        let request = wake(text, states, policy);
        let (error, not_sent) = hold_send(&rig, hold_person(), request, consent)
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::StateMismatch);
        assert_eq!(error.actual_state, Some(Running));
        assert!(not_sent);
    }
    let mut expected = Vec::new();
    for (text, states) in [
        ("ruling one", vec![Idle, Parked]),
        ("ruling two", vec![Parked, Idle]),
    ] {
        let request = wake(text, states, SendTurnIfBusy::Queue);
        let reply = hold_send(&rig, hold_person(), request, true).await;
        let Ok(ResponseBody::TurnHeld { turn, .. }) = reply else {
            panic!("expected guarded wake to be held: {reply:?}");
        };
        if expected.is_empty() {
            hold_start_event(&probe, session, active).await;
            assert!(matches!(
                held_dispatch_event(&mut events, active).await,
                EventKind::TurnStarted { .. }
            ));
        }
        expected.push((turn, TurnInput::text(text)));
    }
    assert!(starts.try_recv().is_err());
    let (idle, release) = rig.kernel.sessions.turn_idle_pause().arm(session);
    hold_end(&probe, session, active, TurnOutcome::Completed).await;
    tokio::time::timeout(WAIT, idle).await.unwrap().unwrap();
    let mut competing = std::pin::pin!(rig.send(session, "racing send"));
    assert!(futures::poll!(&mut competing).is_pending());
    release.send(()).unwrap();
    let error = competing.await.expect_err("send overtook the guarded wake");
    assert_eq!(error.code, ErrorCode::Conflict);
    for (turn, input) in expected {
        let actual = tokio::time::timeout(WAIT, starts.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(actual, (turn, input), "guarded wake FIFO");
        hold_start_event(&probe, session, turn).await;
        hold_end(&probe, session, turn, TurnOutcome::Completed).await;
    }
    assert!(probe.steers.lock().unwrap().is_empty());
    assert_eq!(probe.starts.load(Ordering::Relaxed), 3);
}

fn hold_compact() -> CompactRequest {
    CompactRequest {
        instructions: None,
        confirm: false,
        provenance: Provenance::Human,
        guard: None,
    }
}

#[tokio::test]
async fn denied_compaction_preserves_waiting_input() {
    let (rig, probe, session, predecessor) = hold_rig_with(
        true,
        Probe {
            compact_refused: true,
            ..Probe::default()
        },
    )
    .await;
    let waiting = hold_turn(&rig, session, TurnInput::text("go")).await;
    let (_, queued) = rig
        .kernel
        .sessions
        .compact(session, hold_compact())
        .await
        .unwrap();
    assert!(queued);
    let mut events = rig.subscribe();
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    tokio::select! {
        notice = hold_notice(&mut events, waiting) => panic!("{}", notice.message),
        () = wait_for("dispatch", || async {
            (probe.starts.load(Ordering::Relaxed) == 2).then_some(())
        }) => {}
    }
    assert_eq!(probe.compact_calls.load(Ordering::Relaxed), 1);
}

async fn held_dispatch_event(events: &mut Subscription, turn: TurnId) -> EventKind {
    tokio::time::timeout(WAIT, async {
        loop {
            if let EventBody::Session { event, .. } = next_body(events).await
                && match &event.kind {
                    EventKind::TurnStarted { turn: id, .. } => *id == turn,
                    EventKind::ItemUpserted { item } => item.turn == Some(turn)
                        && matches!(&item.body, ItemBody::Notice(notice) if notice.code == "held_turn_not_sent"),
                    _ => false,
                }
            {
                return event.kind;
            }
        }
    }).await.unwrap()
}

#[tokio::test]
async fn unrelated_end_keeps_the_active_turn() {
    let (rig, probe, session, predecessor) = hold_rig_with(false, Probe::default()).await;
    let waiting = hold_turn(&rig, session, TurnInput::text("go")).await;
    for active in [predecessor, waiting] {
        let mut events = rig.subscribe();
        let unrelated = TurnId::new();
        hold_end(&probe, session, unrelated, TurnOutcome::Completed).await;
        tokio::time::timeout(WAIT, async {
            loop {
                if let EventBody::Session { event, .. } = next_body(&mut events).await
                    && matches!(event.kind, EventKind::TurnEnded { turn, .. } if turn == unrelated)
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            rig.state(session).await,
            SessionState::Running { turn: active }
        );
        hold_end(&probe, session, active, TurnOutcome::Completed).await;
        if active == predecessor {
            wait_for("dispatch", || async {
                (probe.starts.load(Ordering::Relaxed) == 2).then_some(())
            })
            .await;
            hold_start_event(&probe, session, waiting).await;
            rig.wait_state(session, "running", |state| {
                *state == SessionState::Running { turn: waiting }
            })
            .await;
        }
    }
}

#[tokio::test]
async fn only_matching_normal_end_releases_fifo() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let first = hold_turn(&rig, session, TurnInput::text("first")).await;
    hold_end(&probe, session, TurnId::new(), TurnOutcome::Completed).await;
    let second = hold_turn(&rig, session, TurnInput::text("second")).await;
    let third = hold_turn(&rig, session, TurnInput::text("third")).await;
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    wait_for("first", || async {
        (probe.starts.load(Ordering::Relaxed) == 2).then_some(())
    })
    .await;
    hold_start_event(&probe, session, first).await;
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    hold_end(&probe, session, first, TurnOutcome::Completed).await;
    wait_for("second", || async {
        (probe.starts.load(Ordering::Relaxed) == 3).then_some(())
    })
    .await;
    hold_start_event(&probe, session, second).await;
    probe.unconfirmed_native_end.store(true, Ordering::Release);
    hold_end(&probe, session, second, TurnOutcome::Completed).await;
    assert_eq!(
        hold_notice(&mut events, third).await.message,
        "The next turn did not start. Fleet did not send the message.\n\nthird"
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn local_end_refuses_waiting_input_once() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let turn = hold_turn(&rig, session, TurnInput::text("go")).await;
    let mut events = rig.subscribe();
    let mut notices = rig.subscribe();
    probe
        .sink(session)
        .emit_turn_end(predecessor, TurnOutcome::Completed, None, true)
        .await
        .unwrap();
    let event = held_dispatch_event(&mut events, turn).await;
    assert!(matches!(event, EventKind::ItemUpserted { .. }), "{event:?}");
    rig.kernel.sessions.stop(session).await.unwrap();
    let mut count = 0;
    loop {
        let next = notices.next();
        tokio::pin!(next);
        let std::task::Poll::Ready(Some(delivery)) = futures::poll!(next) else {
            break;
        };
        if let Delivery::Event(envelope) = delivery
            && let EventBody::Session { event, .. } = &*envelope.body
            && let EventKind::ItemUpserted { item } = &event.kind
            && item.turn == Some(turn)
            && matches!(&item.body, ItemBody::Notice(notice) if notice.code == "held_turn_not_sent")
        {
            count += 1;
        }
    }
    assert_eq!(count, 1);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn held_acp_timeout_with_unconfirmed_enqueue_stays_unknown() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let first = hold_turn(&rig, session, TurnInput::text("first")).await;
    let second = hold_turn(&rig, session, TurnInput::text("second")).await;
    probe.proven_start_timeout.store(true, Ordering::Relaxed);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    for (turn, text) in [(first, "first"), (second, "second")] {
        assert_eq!(
            hold_notice(&mut events, turn).await.message,
            format!("The next turn did not start. Fleet did not send the message.\n\n{text}")
        );
    }
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    assert_eq!(*probe.last_start.lock().unwrap(), Some(first));

    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let first = hold_turn(&rig, session, TurnInput::text("first")).await;
    let second = hold_turn(&rig, session, TurnInput::text("second")).await;
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    assert_eq!(
        held_verdicts(&mut events, first).await,
        [(Some(first), "delivery_unknown".to_owned())]
    );
    assert_eq!(
        hold_notice(&mut events, second).await.message,
        "The next turn did not start. Fleet did not send the message.\n\nsecond"
    );
    let notices = wait_for("refusal for waiting input", || async {
        let notices = held_refusals(&rig, session).await;
        notices.contains(&second).then_some(notices)
    })
    .await;
    assert_eq!(notices, [second]);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    assert_eq!(*probe.last_start.lock().unwrap(), Some(first));
}

#[tokio::test]
async fn held_acp_unknown_delivery_is_in_the_transcript() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let held = hold_turn(&rig, session, TurnInput::text("go")).await;
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    assert_eq!(held_verdicts(&mut events, held).await.len(), 1);

    let page = rig
        .kernel
        .sessions
        .open_snapshot(session, 50, false)
        .await
        .unwrap();
    let notices: Vec<_> = page
        .items
        .iter()
        .filter_map(|item| match &item.body {
            ItemBody::Notice(notice)
                if matches!(
                    notice.code.as_str(),
                    "delivery_unknown" | "held_turn_not_sent"
                ) =>
            {
                Some((item.turn, notice.code.as_str()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(notices, [(Some(held), "delivery_unknown")]);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    assert_eq!(*probe.last_start.lock().unwrap(), Some(held));
}

/// The chat has the whole text of a person one time: in the notice, or in the message itself when
/// the harness showed it before the start failed.
#[tokio::test]
async fn a_lost_held_message_is_whole_in_the_chat_once() {
    let text = format!("first line\n{}end", "words ".repeat(20));
    for case in ["canceled", "refused", "unknown", "shown"] {
        let (rig, probe, session, active) = hold_rig().await;
        let turn = hold_turn(&rig, session, TurnInput::text(&text)).await;
        let start = Arc::new(Gate::new());
        match case {
            "canceled" => rig.kernel.sessions.interrupt(session).await.unwrap(),
            "refused" => probe.definite_start_refusal.store(true, Ordering::Release),
            _ => probe.ambiguous_start.store(true, Ordering::Relaxed),
        }
        if case == "shown" {
            *probe.dispatch_entry.lock().unwrap() = Some(Arc::clone(&start));
        }
        if case != "canceled" {
            hold_end(&probe, session, active, TurnOutcome::Completed).await;
        }
        if case == "shown" {
            start.wait().await;
            let echo = probe.start_echo.lock().unwrap().unwrap();
            let item = serde_json::json!({"id": echo, "turn": turn, "body": {"type": "message",
                "role": "user", "content": [{"type": "text", "text": text}]}});
            let item = serde_json::from_value(item).unwrap();
            let message = EventKind::ItemUpserted { item };
            probe.sink(session).emit(message).await.unwrap();
            wait_for("the message in the chat", || async {
                let items = rig.items(session).await;
                items.iter().any(|item| item.id == echo).then_some(())
            })
            .await;
            start.release.add_permits(1);
        }
        let notice = wait_for("the notice", || async {
            let mut items = rig.items(session).await.into_iter();
            items.find_map(|item| match item.body {
                ItemBody::Notice(notice) if item.turn == Some(turn) => Some(notice),
                _ => None,
            })
        })
        .await;
        let end = match case {
            "shown" => format!(
                "may have arrived. Fleet does not send it again. It begins: {}",
                &text[..80]
            ),
            "unknown" => format!("may have arrived. Fleet does not send it again.\n\n{text}"),
            "refused" => format!("did not send the message.\n\n{text}"),
            _ => format!("before the next turn started.\n\n{text}"),
        };
        assert!(notice.message.ends_with(&end), "{case}: {notice:?}");
    }
}

/// So the notice of a held message has no file to name: the sender keeps text and file.
#[tokio::test]
async fn a_message_with_a_file_is_refused_and_not_held() {
    let (rig, _probe, session, _) = hold_rig().await;
    let file = fleet_core::attachment::AttachmentRequest::new(rig.cwd.path().join("note.txt"));
    let input = TurnInput::text("go").with_attachments(vec![file]);
    let mut sender = hold_person();
    sender.meta.next_turn = true;
    let sent = rig.kernel.handle(&sender, hold_request(session, input));
    assert!(sent.await.unwrap_err().not_sent);
}

#[tokio::test]
async fn held_acp_timeout_before_staging_allows_a_new_send() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let mut events = rig.subscribe();
    let first = hold_turn(&rig, session, TurnInput::text("first")).await;
    let second = hold_turn(&rig, session, TurnInput::text("second")).await;
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    hold_notice(&mut events, second).await;
    assert_eq!(*probe.last_start.lock().unwrap(), Some(first));
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);

    probe.ambiguous_start.store(false, Ordering::Relaxed);
    let error = rig.send(session, "go").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable);
    assert_eq!(
        error.message,
        "the last model check has no recorded outcome: choose a model or effort"
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);

    rig.kernel
        .handle(
            &hold_person(),
            RequestBody::UpdateSessionSettings {
                id: session,
                model: fleet_core::Change::Set("first".into()),
                reasoning_effort: fleet_core::Change::Keep,
                permission_mode: None,
                speed: None,
                handoff: None,
            },
        )
        .await
        .unwrap();
    let next = rig.send(session, "go").await.unwrap();
    assert_eq!(*probe.last_start.lock().unwrap(), Some(next));
    assert_eq!(probe.starts.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn accepted_held_input_does_not_get_a_refusal_notice() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let turn = hold_turn(&rig, session, TurnInput::text("go")).await;
    rusqlite::Connection::open(Paths::new(rig.home.path()).db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER reject_verdict BEFORE UPDATE ON broker_delivery_turn_owners
         WHEN OLD.phase = 'submitting' AND NEW.phase = 'running'
         BEGIN SELECT RAISE(FAIL, 'verdict write refused'); END;",
        )
        .unwrap();
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    wait_for("dispatch", || async {
        (probe.starts.load(Ordering::Relaxed) == 2).then_some(())
    })
    .await;
    hold_start_event(&probe, session, turn).await;
    rig.wait_state(session, "running", |state| {
        *state == SessionState::Running { turn }
    })
    .await;
    let phase: String = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT phase FROM broker_delivery_turn_owners WHERE session_id = ?1",
                [session.as_bytes()],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(phase, "submitting");
    assert!(!rig.items(session).await.iter().any(|item| {
        item.turn == Some(turn)
            && matches!(&item.body, ItemBody::Notice(notice) if notice.code == "held_turn_not_sent")
    }));
}

#[tokio::test]
async fn dispatch_rechecks_receiver_and_authority() {
    for withdraw in [false, true] {
        let (rig, probe, session, predecessor) = hold_rig().await;
        let mut events = rig.subscribe();
        let turn = hold_turn(&rig, session, TurnInput::text("go")).await;
        let (reached, release) = rig.kernel.sessions.dispatch_pause().arm(session);
        hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
        tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
        if withdraw {
            *probe.withdrawal.lock().unwrap() = Some(true);
        }
        release.send(()).unwrap();
        if withdraw {
            hold_notice(&mut events, turn).await;
            assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
        } else {
            wait_for("dispatch", || async {
                (probe.starts.load(Ordering::Relaxed) == 2).then_some(())
            })
            .await;
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn registered_mode_edit_blocks_held_enqueue() {
    Box::pin(held_mode_edit(HeldModeChange::Queued)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn applied_mode_edit_refuses_waiting_input() {
    Box::pin(held_mode_edit(HeldModeChange::Applied)).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_mode_report_blocks_held_enqueue() {
    Box::pin(held_mode_edit(HeldModeChange::Provider)).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_input_checks_current_mode_withdrawal() {
    Box::pin(held_mode_edit(HeldModeChange::Withdrawal {
        config_option: false,
    }))
    .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_input_checks_config_mode_withdrawal() {
    Box::pin(held_mode_edit(HeldModeChange::Withdrawal {
        config_option: true,
    }))
    .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_input_checks_config_publication() {
    Box::pin(held_mode_edit(HeldModeChange::ConfigPublication)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn custom_antigravity_agent_cannot_hold_input() {
    Box::pin(held_mode_edit(HeldModeChange::CustomAgent)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn held_acp_prompt_refusal() {
    let refusal = HeldModeChange::Prompt("refuse", Some("held_turn_not_sent"));
    Box::pin(held_mode_edit(refusal)).await;
    let interrupted = HeldModeChange::Prompt("auth", Some("held_turn_not_sent"));
    Box::pin(held_mode_edit(interrupted)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn held_acp_error_after_output_is_unknown() {
    for text in ["worked", "question", "late", "too big", "stopped"] {
        let change = HeldModeChange::Prompt(text, Some("delivery_unknown"));
        Box::pin(held_mode_edit(change)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn an_agent_hears_once_what_became_of_its_held_acp_message() {
    for (text, code) in [
        ("worked", "delivery_unknown"),
        ("late", "delivery_unknown"),
        ("too big", "delivery_unknown"),
        ("refuse", "held_turn_not_sent"),
    ] {
        Box::pin(held_mode_edit(HeldModeChange::AgentPrompt(text, code))).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn held_acp_transport_loss() {
    let loss = HeldModeChange::Prompt("lose", Some("delivery_unknown"));
    Box::pin(held_mode_edit(loss)).await;
    let interrupted = HeldModeChange::Prompt("abort", Some("delivery_unknown"));
    Box::pin(held_mode_edit(interrupted)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn held_acp_cancelled_prompt_is_taken() {
    Box::pin(held_mode_edit(HeldModeChange::Prompt("cancel", None))).await;
}

#[cfg(unix)]
enum HeldModeChange {
    Prompt(&'static str, Option<&'static str>),
    AgentPrompt(&'static str, &'static str),
    Queued,
    Applied,
    Provider,
    ConfigPublication,
    Withdrawal { config_option: bool },
    CustomAgent,
}

#[cfg(unix)]
async fn held_mode_edit(change: HeldModeChange) {
    use fleet_core::Change;
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};

    let files = TempDir::new().unwrap();
    let custom_agent = matches!(change, HeldModeChange::CustomAgent);
    let withdrawal = matches!(change, HeldModeChange::Withdrawal { .. });
    let split_config = matches!(change, HeldModeChange::ConfigPublication);
    let provider = withdrawal || split_config || matches!(change, HeldModeChange::Provider);
    let initial = if withdrawal {
        "full-access"
    } else {
        "accept-edits"
    };
    let script = r#"
        model='{"id":"model","name":"Model","category":"model","type":"select","currentValue":"fast","options":[{"value":"fast","name":"Fast"}]}'
        mode="$2"
        respond() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$1" "$2"; }
        wait_file() {
            tries=0
            while [ ! -f "$1" ] && [ "$tries" -lt 500 ]; do /bin/sleep 0.01; tries=$((tries + 1)); done
        }
        while IFS= read -r line; do
            id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+|"[^"]+").*/\1/p')
            case "$line" in *'"session/prompt"'*) printf '%s\n' "$line" >> "$1/prompts" ;; esac
            case "$line" in
                *'"initialize"'*) respond "$id" '{"protocolVersion":1}' ;;
                *'"session/new"'*) respond "$id" '{"sessionId":"fixture","configOptions":['"$model"'],"modes":{"currentModeId":"'"$mode"'","availableModes":[{"id":"'"$mode"'","name":"Initial"},{"id":"plan","name":"Plan"}]}}' ;;
                *'"session/set_mode"'*) respond "$id" '{}' ;;
                *'"session/set_config_option"'*)
                    if [ -f "$1/block" ]; then
                        : > "$1/confirming"
                        wait_file "$1/release"
                    fi
                    respond "$id" '{"configOptions":['"$model"']}'
                    if [ -f "$1/provider-mode" ]; then
                        wait_file "$1/report"
                        mode=plan
                        if [ "$3" = config ]; then
                            update='{"sessionUpdate":"config_option_update","configOptions":['"$model"',{"id":"mode","name":"Mode","category":"mode","type":"select","currentValue":"plan","options":[{"value":"plan","name":"Plan"}]}]}'
                        else
                            update='{"sessionUpdate":"current_mode_update","currentModeId":"plan"}'
                        fi
                        printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"fixture","update":'"$update"'}}'
                    fi ;;
                *'"session/prompt"'*'"first"'*)
                    printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"fixture","update":{"sessionUpdate":"tool_call","toolCallId":"of-first","title":"run"}}}'
                    : > "$1/first"
                    (
                        tries=0
                        while [ ! -f "$1/finish" ] && [ "$tries" -lt 3000 ]; do /bin/sleep 0.01; tries=$((tries + 1)); done
                        [ "$tries" -lt 3000 ] || exit 0
                        respond "$id" '{"stopReason":"end_turn"}'
                    ) & ;;
                *'"session/prompt"'*'"abort"'*) auth= ;;
                *'"session/prompt"'*'"auth"'*) auth=$id code=-32000 ;;
                *'"session/prompt"'*'"stopped"'*) auth=$id code=-32603 ;;
                *'"session/cancel"'*)
                    wait_file "$1/release"
                    [ -n "$auth" ] || exit 1
                    printf '{"jsonrpc":"2.0","id":%s,"error":{"code":%s,"message":"no"}}\n' "$auth" "$code" ;;
                *'"session/prompt"'*'"refuse"'*|*'"session/prompt"'*'"worked"'*|*'"session/prompt"'*'"question"'*|*'"session/prompt"'*'"late"'*|*'"session/prompt"'*'"too big"'*)
                    case "$line" in
                        *'"too big"'*) printf '{"jsonrpc":"2.0","id":70,"method":"elicitation/create","params":{"sessionId":"fixture","mode":"form","message":"%04097d","requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}}\n' 0; IFS= read -r reply ;;
                        *'"late"'*) printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"fixture","update":{"sessionUpdate":"tool_call_update","toolCallId":"of-first","status":"completed"}}}' ;;
                        *'"question"'*)
                            printf '%s\n' '{"jsonrpc":"2.0","id":42,"method":"elicitation/create","params":{"sessionId":"fixture","mode":"form","message":"Question","requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}}'
                            wait_file "$1/release" ;;
                        *'"worked"'*) printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"fixture","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}}}' ;;
                    esac
                    printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32602,"message":"refused"}}\n' "$id" ;;
                *'"session/prompt"'*'"lose"'*) exit 1 ;;
                *'"session/prompt"'*'"cancel"'*) respond "$id" '{"stopReason":"cancelled"}' ;;
                *'"session/prompt"'*)
                    printf '%s' "$mode" > "$1/second"
                    respond "$id" '{"stopReason":"end_turn"}' ;;
            esac
        done
    "#;
    let mut config = AcpAgentConfig::new("antigravity", "/bin/sh")
        .args([
            "-c",
            script,
            "fixture",
            files.path().to_str().unwrap(),
            initial,
            if split_config
                || matches!(
                    change,
                    HeldModeChange::Withdrawal {
                        config_option: true
                    }
                )
            {
                "config"
            } else {
                "current"
            },
        ])
        .permission_modes(vec![
            PermissionMode::FullAccess,
            PermissionMode::AcceptEdits,
            PermissionMode::Plan,
        ])
        .mode_override(PermissionMode::FullAccess, "full-access")
        .mode_override(PermissionMode::AcceptEdits, "accept-edits")
        .mode_override(PermissionMode::Plan, "plan");
    config.elicitation_form = true;
    if !custom_agent {
        config.require_model = true;
        config =
            config.with_antigravity_registration(fleet_core::endpoint::AntigravityPreset::Explicit);
    }
    let (published, mode_published) = tokio::sync::oneshot::channel();
    let (resume_report, resume) = std::sync::mpsc::channel();
    let (confirmed, prompt_confirmed) = tokio::sync::oneshot::channel();
    let (resume_dispatch, dispatch) = std::sync::mpsc::channel();
    if provider {
        let barrier = std::sync::Mutex::new(Some((published, resume)));
        let gate = move |options_locked| {
            if let Some((published, resume)) = barrier.lock().unwrap().take() {
                published.send(options_locked).unwrap();
                let _ = tokio::task::block_in_place(|| resume.recv_timeout(WAIT));
            }
        };
        if split_config {
            config.config_values_gate = Some(Arc::new(gate));
        } else if withdrawal {
            config.mode_withdrawn_gate = Some(Arc::new(move || gate(false)));
        } else {
            config.mode_report_gate = Some(Arc::new(move || gate(false)));
        }
        let marker = files.path().join("provider-mode");
        let barrier = std::sync::Mutex::new(Some((confirmed, dispatch)));
        config.prompt_confirmed_gate = Some(Arc::new(move || {
            if marker.exists()
                && let Some((confirmed, dispatch)) = barrier.lock().unwrap().take()
            {
                confirmed.send(()).unwrap();
                let _ = tokio::task::block_in_place(|| dispatch.recv_timeout(WAIT));
            }
        }));
    }
    let drivers = DriverRegistry::new().with(Arc::new(AcpDriver::new(
        AcpDriverConfig::new().agent(config),
    )));
    let drivers = drivers.with(Arc::new(FakeDriver::default()));
    let rig = rig_with(limits(8, 8), drivers).await;
    let mut create = hold_create(&rig, "antigravity");
    create.model = Some("fast".into());
    create.permission_mode = Some(if withdrawal {
        PermissionMode::FullAccess
    } else if matches!(change, HeldModeChange::AgentPrompt(..)) {
        PermissionMode::Plan // The most that its sender can reach.
    } else {
        PermissionMode::AcceptEdits
    });
    let session = rig
        .kernel
        .sessions
        .create(&hold_person(), create)
        .await
        .unwrap()
        .id;
    let first = hold_send(
        &rig,
        hold_person(),
        hold_request(session, TurnInput::text("first")),
        false,
    )
    .await
    .unwrap();
    let ResponseBody::TurnStarted { turn: predecessor } = first else {
        panic!("{first:?}")
    };
    rig.wait_state(session, "running", |state| {
        *state == SessionState::Running { turn: predecessor }
    })
    .await;
    wait_for("first", || async {
        files.path().join("first").exists().then_some(())
    })
    .await;
    let prompt = match change {
        HeldModeChange::Prompt(text, expected) => Some((text, expected, None)),
        HeldModeChange::AgentPrompt(text, code) => {
            // Not a second ACP session: the script gives each the same session ID.
            let create = rig.req(None, None);
            let from = rig.kernel.sessions.create(&hold_person(), create).await;
            Some((text, Some(code), Some(from.unwrap().id)))
        }
        _ => None,
    };
    if let Some((text, expected, from)) = prompt {
        let mut events = rig.subscribe();
        let mut sender = hold_person();
        if from.is_some() {
            sender.meta.next_turn = true;
            sender.caller = Caller::Session(fleet_daemon::ctx::SessionCaller {
                session: from,
                harness: None,
                evidence: fleet_daemon::ctx::Evidence::Credential,
            });
        }
        let request = hold_request(session, TurnInput::text(text));
        let held = hold_send(&rig, sender, request, from.is_none()).await;
        let Ok(ResponseBody::TurnHeld { turn: head, .. }) = held else {
            panic!("{held:?}")
        };
        let tail = hold_turn(&rig, session, TurnInput::text("tail")).await;
        std::fs::write(files.path().join("finish"), []).unwrap();
        if text == "question" {
            collect_until(&mut events, |label| label == "upsert:awaitingapproval").await;
            std::fs::write(files.path().join("release"), []).unwrap();
        }
        if matches!(text, "abort" | "auth" | "stopped") {
            held_dispatch_event(&mut events, head).await;
            rig.kernel.sessions.interrupt(session).await.unwrap();
            hold_notice(&mut events, tail).await;
            std::fs::write(files.path().join("release"), []).unwrap();
            let verdict = (Some(head), expected.unwrap().to_owned());
            assert_eq!(held_verdicts(&mut events, head).await, [verdict]);
            rig.kernel.shutdown().await;
            return;
        }
        let mut verdicts = Vec::new();
        if let Some(code) = expected {
            verdicts.push((Some(head), code.to_owned()));
        }
        verdicts.push((Some(tail), "held_turn_not_sent".to_owned()));
        let mut told = held_verdicts(&mut events, tail).await;
        // A notice without a turn is the one in the chat of the sender.
        told.retain(|(turn, _)| from.is_none() || turn.is_some());
        assert_eq!(told, verdicts);
        if let Some(from) = from {
            let told = wait_for("the notice of the sender", || async {
                let mut told = rig.items(from).await;
                told.retain(|item| {
                    matches!(&item.body, ItemBody::Notice(notice)
                    if Some(notice.code.as_str()) == expected)
                });
                (!told.is_empty()).then_some(told.len())
            })
            .await;
            assert_eq!(told, 1);
        }
        rig.kernel.shutdown().await;
        let sent = std::fs::read_to_string(files.path().join("prompts")).unwrap();
        assert_eq!(sent.matches(&format!("\"{text}\"")).count(), 1, "{sent}");
        return;
    }
    if custom_agent {
        let request = hold_request(session, TurnInput::text("second"));
        let busy = hold_send(&rig, hold_person(), request.clone(), false).await;
        assert_eq!(busy.as_ref().unwrap_err().0.code, ErrorCode::Conflict);
        assert_eq!(hold_send(&rig, hold_person(), request, true).await, busy);
        std::fs::write(files.path().join("finish"), []).unwrap();
        rig.wait_state(session, "idle", |state| matches!(state, SessionState::Idle))
            .await;
        assert!(!files.path().join("second").exists());
        assert_eq!(held_refusals(&rig, session).await, Vec::<TurnId>::new());
        rig.kernel.shutdown().await;
        return;
    }
    let turn = hold_turn(&rig, session, TurnInput::text("second")).await;
    let mut events = rig.subscribe();
    let sessions = &rig.kernel.sessions;
    let edit = sessions.update_settings(
        session,
        Change::Keep,
        Change::Keep,
        Some(PermissionMode::Plan),
        None,
    );
    if matches!(change, HeldModeChange::Queued) {
        std::fs::write(files.path().join("block"), []).unwrap();
        std::fs::write(files.path().join("finish"), []).unwrap();
        wait_for("confirming", || async {
            files.path().join("confirming").exists().then_some(())
        })
        .await;
        let queued = sessions.edit_queued().arm(session);
        let release = async {
            tokio::time::timeout(WAIT, queued).await.unwrap().unwrap();
            std::fs::write(files.path().join("release"), []).unwrap();
        };
        assert_eq!(
            tokio::join!(edit, release).0.unwrap().permission_mode,
            PermissionMode::Plan
        );
    } else if matches!(change, HeldModeChange::Applied) {
        assert_eq!(edit.await.unwrap().permission_mode, PermissionMode::Plan);
        std::fs::write(files.path().join("finish"), []).unwrap();
    }
    let event = if provider {
        for marker in ["provider-mode", "block", "finish"] {
            std::fs::write(files.path().join(marker), []).unwrap();
        }
        wait_for("confirming", || async {
            files.path().join("confirming").exists().then_some(())
        })
        .await;
        std::fs::write(files.path().join("release"), []).unwrap();
        tokio::time::timeout(WAIT, prompt_confirmed)
            .await
            .unwrap()
            .unwrap();
        std::fs::write(files.path().join("report"), []).unwrap();
        let options_locked = tokio::time::timeout(WAIT, mode_published)
            .await
            .unwrap()
            .unwrap();
        resume_dispatch.send(()).unwrap();
        if options_locked {
            resume_report.send(()).unwrap();
        }
        let event = tokio::select! {
            event = held_dispatch_event(&mut events, turn) => Some(event),
            () = wait_for("held prompt at the provider", || async {
                files.path().join("second").exists().then_some(())
            }) => None,
        };
        if !options_locked {
            resume_report.send(()).unwrap();
        }
        if let Some(event) = event {
            event
        } else {
            let event = held_dispatch_event(&mut events, turn).await;
            let mode = std::fs::read_to_string(files.path().join("second")).unwrap();
            panic!("the provider received the held prompt in {mode}: {event:?}");
        }
    } else {
        held_dispatch_event(&mut events, turn).await
    };
    if matches!(event, EventKind::TurnStarted { .. }) {
        wait_for("second", || async {
            files.path().join("second").exists().then_some(())
        })
        .await;
    }
    assert_eq!(
        std::fs::read_to_string(files.path().join("second")).ok(),
        None,
        "provider mode at held prompt: {event:?}"
    );
    assert!(matches!(event, EventKind::ItemUpserted { .. }), "{event:?}");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn ineligible_receivers_skip_held_settings() {
    let (rig, probe, session, _) = hold_rig().await;
    let person = hold_person();
    let sessions = &rig.kernel.sessions;
    let other = sessions
        .create(&person, hold_create(&rig, "go"))
        .await
        .unwrap();
    let child = sessions
        .create_child(&person, session, hold_create(&rig, "antigravity"))
        .await
        .unwrap();
    let mut reads = Vec::new();
    for receiver in [other.id, child.id] {
        rig.probe_turn(&probe, receiver).await;
        let before = probe.held_settings_reads.load(Ordering::Relaxed);
        assert_hold_preserves_send(&rig, &person, hold_request(receiver, TurnInput::text("go")))
            .await;
        reads.push(probe.held_settings_reads.load(Ordering::Relaxed) - before);
    }
    let before = probe.held_settings_reads.load(Ordering::Relaxed);
    hold_turn(&rig, session, TurnInput::text("go")).await;
    assert_eq!(
        probe.held_settings_reads.load(Ordering::Relaxed) - before,
        1
    );
    assert_eq!(reads, [0, 0]);
}

#[tokio::test]
async fn held_bytes_pool_is_reserved_once() {
    let (rig, probe, session, _) = hold_rig().await;
    let other = rig
        .kernel
        .sessions
        .create(&hold_person(), hold_create(&rig, "antigravity"))
        .await
        .unwrap()
        .id;
    rig.probe_turn(&probe, other).await;
    let overhead = serde_json::to_vec(&TurnInput::text("")).unwrap().len();
    let exact = TurnInput::text("x".repeat(1024 * 1024 - overhead));
    assert_eq!(serde_json::to_vec(&exact).unwrap().len(), 1024 * 1024);
    let mut events = rig.subscribe();
    let (first, second) = tokio::join!(
        hold_send(
            &rig,
            hold_person(),
            hold_request(session, exact.clone()),
            true
        ),
        hold_send(
            &rig,
            hold_person(),
            hold_request(other, exact.clone()),
            true
        ),
    );
    let (winner, turn, loser, error) = match (first, second) {
        (Ok(ResponseBody::TurnHeld { turn, .. }), Err(error)) => (session, turn, other, error),
        (Err(error), Ok(ResponseBody::TurnHeld { turn, .. })) => (other, turn, session, error),
        _ => panic!(),
    };
    let oracle = hold_send(
        &rig,
        hold_person(),
        hold_request(loser, exact.clone()),
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(error, oracle);
    rig.kernel.sessions.interrupt(winner).await.unwrap();
    let said = hold_notice(&mut events, turn).await.message;
    assert!(said.starts_with(
        "The message was not sent. Fleet canceled it before the next turn started.\n\nx"
    ));
    hold_turn(&rig, loser, exact).await;
    rig.kernel.sessions.interrupt(loser).await.unwrap();
    for _ in 0..64 {
        hold_turn(&rig, loser, TurnInput::text("go")).await;
    }
    assert_hold_preserves_send(
        &rig,
        &hold_person(),
        hold_request(loser, TurnInput::text("go")),
    )
    .await;
    rig.kernel.sessions.interrupt(loser).await.unwrap();
    hold_turn(&rig, winner, TurnInput::text("go")).await;
}

#[tokio::test]
async fn held_pool_releases_after_refusal_and_actor_loss() {
    let (rig, probe, session, predecessor) = hold_rig().await;
    let overhead = serde_json::to_vec(&TurnInput::text("")).unwrap().len();
    let exact = TurnInput::text("x".repeat(1024 * 1024 - overhead));
    let turn = hold_turn(&rig, session, exact.clone()).await;
    let mut events = rig.subscribe();
    hold_end(&probe, session, predecessor, TurnOutcome::Interrupted).await;
    hold_notice(&mut events, turn).await;
    rig.probe_turn(&probe, session).await;
    hold_turn(&rig, session, exact.clone()).await;
    rig.kernel.sessions.halt_actors().await;
    let other = rig
        .kernel
        .sessions
        .create(&hold_person(), hold_create(&rig, "antigravity"))
        .await
        .unwrap()
        .id;
    rig.probe_turn(&probe, other).await;
    hold_turn(&rig, other, exact).await;
}

#[tokio::test]
async fn only_accepted_controls_cancel() {
    for accept in [false, true] {
        let (rig, probe, session, predecessor) = hold_rig().await;
        let mut events = rig.subscribe();
        let turn = hold_turn(&rig, session, TurnInput::text("go")).await;
        assert!(rig.kernel.sessions.park(session).await.is_err());
        probe.interrupt_refused.store(!accept, Ordering::Relaxed);
        assert_eq!(rig.kernel.sessions.interrupt(session).await.is_ok(), accept);
        hold_end(&probe, session, predecessor, TurnOutcome::Interrupted).await;
        assert_eq!(
            hold_notice(&mut events, turn).await.message,
            if accept {
                "The message was not sent. Fleet canceled it before the next turn started.\n\ngo"
            } else {
                "The next turn did not start. Fleet did not send the message.\n\ngo"
            }
        );
        assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn accepted_shutdown_interrupt_cancels_waiting_input() {
    let (rig, probe, session, _) = hold_rig_with(
        true,
        Probe {
            exit_after_interrupt: true,
            ..Probe::default()
        },
    )
    .await;
    let mut events = rig.subscribe();
    let turn = hold_turn(&rig, session, TurnInput::text("go")).await;
    let mut sender = hold_person();
    sender.meta.next_turn = true;
    let request = hold_request(session, TurnInput::text("explicit"));
    let ResponseBody::TurnHeld { turn: next, .. } =
        rig.kernel.handle(&sender, request).await.unwrap()
    else {
        panic!("expected a held send");
    };
    rig.kernel.shutdown().await;
    for (canceled, text) in [(turn, "go"), (next, "explicit")] {
        assert_eq!(
            hold_notice(&mut events, canceled).await.message,
            format!(
                "The message was not sent. Fleet canceled it before the next turn started.\n\n{text}"
            )
        );
    }
    assert_eq!(probe.closes.load(Ordering::Relaxed), 0);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn disconnect_never_replays_a_held_message() {
    let (mut rig, probe, session, predecessor) = hold_rig().await;
    let client = hold_client(&rig, true).await;
    let response = client
        .request_with(
            fleet_protocol::RequestMeta {
                hold_if_busy: true,
                ..Default::default()
            },
            hold_request(session, TurnInput::text("go")),
        )
        .await
        .unwrap();
    let ResponseBody::TurnHeld { turn, .. } = response else {
        panic!();
    };
    drop(client);
    let waiting = hold_turn(&rig, session, TurnInput::text("tail")).await;
    let mut events = rig.subscribe();
    hold_end(&probe, session, predecessor, TurnOutcome::Completed).await;
    wait_for("dispatch", || async {
        (probe.starts.load(Ordering::Relaxed) == 2).then_some(())
    })
    .await;
    hold_start_event(&probe, session, turn).await;
    rig.wait_state(session, "running", |state| {
        matches!(state, SessionState::Running { .. })
    })
    .await;
    rig.kernel.shutdown().await;
    assert_eq!(
        hold_notice(&mut events, waiting).await.message,
        "The message was not sent. Fleet canceled it before the next turn started.\n\ntail"
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), 2);
    assert!(!rig.items(session).await.iter().any(|item| {
        item.turn == Some(turn)
            && matches!(&item.body, ItemBody::Notice(notice) if notice.code == "held_turn_not_sent")
    }));

    let reopened = Arc::new(Probe {
        acp: true,
        guarded_settings: true,
        ..Probe::default()
    });
    rig.kernel = open_kernel(
        rig.home.path(),
        limits(8, 8),
        probe_registry(&reopened, true),
    )
    .await;
    assert_eq!(reopened.starts.load(Ordering::Relaxed), 0);
    rig.probe_turn(&reopened, session).await;
    assert_eq!(reopened.starts.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn keyed_send_requires_the_same_live_sender() {
    use fleet_daemon::ctx::{Evidence, ProcessIdentity, SessionCaller};
    use fleet_protocol::request::RequestMeta;

    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = guard_rig(&rig).await.0.id;
    let mut person = hold_person();
    person.meta = RequestMeta::idempotent("shared");
    let owner = rig.create(None, None).await;
    let pid = std::process::id();
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    let credentials = &rig.kernel.deps.credentials;
    let binding = credentials.bind_process(pid, start_time, owner.id, PermissionMode::Ask);
    let mut agent = person.clone();
    agent.caller = Caller::Session(SessionCaller {
        session: Some(owner.id),
        harness: Some(ProcessIdentity { pid, start_time }),
        evidence: Evidence::Tree,
    });
    let request = || hold_request(session, TurnInput::text("same"));
    let start = async |caller: &RequestCtx| {
        let reply = rig.kernel.handle(caller, request()).await.unwrap();
        let ResponseBody::TurnStarted { turn } = reply else {
            panic!()
        };
        hold_start_event(&probe, session, turn).await;
        finish_fork_source_turn(&rig.kernel, &probe, session, turn).await;
        turn
    };
    let mut turns = Vec::new();
    for caller in [&person, &agent] {
        let turn = start(caller).await;
        turns.push(turn);
        let replay = rig.kernel.handle(caller, request()).await.unwrap();
        assert!(matches!(replay, ResponseBody::TurnStarted { turn: id } if id == turn));
    }
    assert_ne!(turns[0], turns[1]);
    drop(binding);
    let mut credential = agent.clone();
    credential.meta = RequestMeta::idempotent("unused");
    credential.caller = Caller::Session(SessionCaller {
        session: Some(owner.id),
        harness: None,
        evidence: Evidence::Credential,
    });
    for caller in [&agent, &agent, &credential, &credential] {
        let turn = start(caller).await;
        assert!(!turns.contains(&turn));
        turns.push(turn);
    }
    assert_eq!(probe.starts.load(Ordering::Relaxed), 6);
}

#[tokio::test]
async fn send_without_hold_is_unchanged() {
    use fleet_core::Change;
    use fleet_core::attachment::AttachmentRequest;
    use fleet_daemon::ctx::{Evidence, SessionCaller};
    use fleet_protocol::request::{RequestMeta, SendTurnIfBusy};

    let (rig, probe, session, _) = hold_rig().await;
    let plain = TurnInput::text("go");
    let request = hold_request(session, plain.clone());
    let person = hold_person();
    let mut keyed = person.clone();
    keyed.meta = RequestMeta::idempotent(TurnId::new().to_string());
    let mut agent = person.clone();
    agent.caller = Caller::Session(SessionCaller {
        session: Some(session),
        harness: None,
        evidence: Evidence::Credential,
    });
    let before = rig.items(session).await;
    let mut internal = RequestCtx::internal();
    internal.held_turn_replies = true;
    for context in [keyed, agent, internal] {
        assert_hold_preserves_send(&rig, &context, request.clone()).await;
    }
    let mut deadline = person.clone();
    deadline.meta.deadline_ms = Some(1_000);
    assert_hold_preserves_send(&rig, &deadline, request.clone()).await;

    let image = ContentBlock::Image {
        mime: compact_str::CompactString::default(),
        blob: compact_str::CompactString::default(),
    };
    let resource = ContentBlock::resource(String::new());
    let mut mixed = plain.clone();
    mixed.content.push(resource.clone());
    for input in [
        TurnInput::default(),
        TurnInput {
            content: vec![image],
            ..TurnInput::default()
        },
        TurnInput {
            content: vec![resource],
            ..TurnInput::default()
        },
        mixed,
        TurnInput::text("/compact"),
        plain.with_attachments(vec![AttachmentRequest::new(rig.cwd.path())]),
    ] {
        assert_hold_preserves_send(&rig, &person, hold_request(session, input)).await;
    }
    for (options, policy) in [
        (SendOptions::default(), SendTurnIfBusy::Reject),
        (
            SendOptions {
                if_state: None,
                steer: true,
            },
            SendTurnIfBusy::Queue,
        ),
        (
            SendOptions {
                if_state: Some(vec![SessionStateKind::Idle]),
                steer: false,
            },
            SendTurnIfBusy::Queue,
        ),
        (
            SendOptions {
                if_state: Some(vec![SessionStateKind::Running]),
                steer: false,
            },
            SendTurnIfBusy::Queue,
        ),
    ] {
        let mut body = request.clone();
        if let RequestBody::SendTurn {
            options: send_options,
            if_busy,
            ..
        } = &mut body
        {
            *send_options = options;
            *if_busy = policy;
        }
        assert_hold_preserves_send(&rig, &person, body).await;
    }
    assert_eq!(rig.items(session).await, before);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);

    let sessions = &rig.kernel.sessions;
    let baseline = sessions.get(session).await.unwrap();
    let changed = sessions
        .update_settings(
            session,
            Change::Set("antigravity".into()),
            Change::Keep,
            None,
            None,
        )
        .await
        .unwrap();
    assert_ne!(changed.model, baseline.model);
    assert_hold_preserves_send(&rig, &person, request.clone()).await;
    sessions
        .update_settings(
            session,
            baseline.model.map_or(Change::Reset, Change::Set),
            Change::Keep,
            None,
            None,
        )
        .await
        .unwrap();
    let settings_control = hold_send(&rig, person.clone(), request.clone(), true).await;

    let changed = sessions
        .queue_handoff(
            true,
            session,
            fleet_protocol::HandoffChange::Queue {
                harness: HarnessRef::new(HarnessKind::Fake),
                force: false,
                covers: None,
            },
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    assert!(changed.handoff.unwrap().pending.is_some());
    assert_hold_preserves_send(&rig, &person, request.clone()).await;
    sessions
        .queue_handoff(
            true,
            session,
            fleet_protocol::HandoffChange::Cancel,
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    let handoff_control = hold_send(&rig, person.clone(), request.clone(), true).await;

    let child = sessions
        .create_child(&person, session, hold_create(&rig, "antigravity"))
        .await
        .unwrap();
    assert_eq!(child.parent, Some(session));
    rig.probe_turn(&probe, child.id).await;
    assert_hold_preserves_send(&rig, &person, hold_request(child.id, TurnInput::text("go"))).await;

    let other = sessions
        .create(&person, hold_create(&rig, "go"))
        .await
        .unwrap();
    rig.probe_turn(&probe, other.id).await;
    assert_hold_preserves_send(&rig, &person, hold_request(other.id, TurnInput::text("go"))).await;

    let hidden = sessions
        .create(&person, hold_create(&rig, "antigravity"))
        .await
        .unwrap();
    let hidden = sessions
        .update(hidden.id, None, Some(true), None)
        .await
        .unwrap();
    assert!(hidden.hidden);
    assert_hold_preserves_send(
        &rig,
        &person,
        hold_request(hidden.id, TurnInput::text("go")),
    )
    .await;

    probe.steer_supported.store(true, Ordering::Relaxed);
    let steering = sessions
        .create(&person, hold_create(&rig, "antigravity"))
        .await
        .unwrap();
    rig.probe_turn(&probe, steering.id).await;
    let mut steer = hold_request(steering.id, TurnInput::text("go"));
    assert_hold_preserves_send(&rig, &person, steer.clone()).await;
    if let RequestBody::SendTurn { options, .. } = &mut steer {
        options.steer = true;
        options.if_state = Some(vec![SessionStateKind::Running]);
    }
    assert_hold_preserves_send(&rig, &person, steer).await;
    assert_eq!(probe.steers.lock().unwrap().len(), 2);
    probe.steer_supported.store(false, Ordering::Relaxed);

    let compacting = sessions
        .create(&person, hold_create(&rig, "antigravity"))
        .await
        .unwrap();
    let (turn, queued) = sessions
        .compact(
            compacting.id,
            CompactRequest {
                instructions: None,
                confirm: false,
                provenance: Provenance::Human,
                guard: None,
            },
        )
        .await
        .unwrap();
    assert!(!queued);
    probe
        .sink(compacting.id)
        .emit(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
    rig.wait_state(compacting.id, "running", |state| {
        *state == SessionState::Running { turn }
    })
    .await;
    assert_hold_preserves_send(
        &rig,
        &person,
        hold_request(compacting.id, TurnInput::text("go")),
    )
    .await;

    let plain_control = hold_send(&rig, person, request, true).await;
    for reply in [settings_control, handoff_control, plain_control] {
        assert!(matches!(reply.unwrap(), ResponseBody::TurnHeld { .. }));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_parked_before_its_first_turn_opens_fresh_instead_of_resuming() {
    // Claude Code only writes a conversation once it has a message, so
    // resuming a session that never ran a turn fails ("No conversation
    // found"). Such a session must open fresh; one with a turn resumes.
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    assert!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .native
            .id
            .is_some()
    );
    rig.kernel.sessions.park(session.id).await.unwrap();
    assert_eq!(rig.state(session.id).await, SessionState::Parked);

    let turn = rig.send(session.id, "hi").await.unwrap();
    assert_eq!(
        *probe.resumes.lock().unwrap(),
        [None, None],
        "nothing to resume"
    );
    let sink = probe.sink(session.id);
    sink.emit(EventKind::TurnStarted {
        turn,
        provenance: Provenance::Human,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;

    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.send(session.id, "again").await.unwrap();
    assert_eq!(
        probe.resumes.lock().unwrap().last().cloned().flatten(),
        Some(format!("probe-{}", session.id)),
        "after a turn the conversation exists and is resumed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn respond_accepts_only_offered_options_and_forwards_their_effect() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    let turn = rig.probe_turn(&probe, session.id).await;
    let sink = probe.sink(session.id);

    let tool = approval(
        turn,
        tool_subject(),
        vec![
            offered("allow", DecisionEffect::AllowOnce),
            offered("deny", DecisionEffect::DenyOnce),
        ],
    );
    let tool_id = tool.id;
    sink.emit(EventKind::ApprovalRequested { request: tool })
        .await
        .unwrap();
    rig.wait_state(session.id, "awaiting approval", |s| {
        matches!(s, SessionState::AwaitingApproval { .. })
    })
    .await;

    let respond = |decision| rig.kernel.sessions.respond(session.id, tool_id, decision);

    // An option nobody offered never reaches the harness.
    let err = respond(Decision::Selected {
        option: "allow_always_everything".into(),
        effect: DecisionEffect::AllowAlways,
        message: None,
    })
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    // Neither does a free-form answer to a tool approval.
    let err = respond(Decision::Answered { text: "yes".into() })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    assert_eq!(probe.decisions().len(), 0);

    // A real option with a lying effect: the offered effect is what is sent.
    respond(Decision::Selected {
        option: "deny".into(),
        effect: DecisionEffect::AllowAlways,
        message: Some("no".into()),
    })
    .await
    .unwrap();
    assert_eq!(
        probe.decisions(),
        [(
            tool_id,
            Decision::Selected {
                option: "deny".into(),
                effect: DecisionEffect::DenyOnce,
                message: Some("no".into()),
            }
        )]
    );

    // The harness resolves it; a free-form question takes an answer.
    sink.emit(EventKind::ApprovalResolved {
        request: tool_id,
        decision: Decision::Selected {
            option: "deny".into(),
            effect: DecisionEffect::DenyOnce,
            message: None,
        },
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "running again", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;
    let question = approval(
        turn,
        ApprovalSubject::Question {
            prompt: "which branch?".into(),
        },
        Vec::new(),
    );
    let question_id = question.id;
    sink.emit(EventKind::ApprovalRequested { request: question })
        .await
        .unwrap();
    rig.wait_state(session.id, "awaiting the question", |s| {
        matches!(s, SessionState::AwaitingApproval { .. })
    })
    .await;
    rig.kernel
        .sessions
        .respond(
            session.id,
            question_id,
            Decision::Answered {
                text: "main".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(probe.decisions().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_mode_changes_are_persisted_and_published() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    assert_eq!(session.permission_mode, PermissionMode::Ask);
    let mut sub = rig.subscribe();

    probe
        .sink(session.id)
        .send(HarnessEvent::PermissionMode(PermissionMode::Plan))
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "upsert:idle").await;
    let upserted = events.iter().find_map(|b| match b {
        EventBody::SessionUpserted(s) => Some(s.clone()),
        _ => None,
    });
    assert_eq!(upserted.unwrap().permission_mode, PermissionMode::Plan);
    assert_eq!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .permission_mode,
        PermissionMode::Plan
    );
    // The stored row agrees (it survives parking and a restart).
    let id = session.id;
    let stored = wait_for("permission mode persisted", || async {
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
            .unwrap()
            .filter(|row| row.permission_mode == PermissionMode::Plan)
    })
    .await;
    assert_eq!(stored.state, SessionState::Idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_harness_cannot_escalate_a_session_to_full_access() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await; // Ask
    let mut sub = rig.subscribe();
    probe
        .sink(session.id)
        .send(HarnessEvent::PermissionMode(PermissionMode::FullAccess))
        .await
        .unwrap();

    // The session is failed safely: notice, harness closed, row not escalated.
    let events = collect_until(&mut sub, |l| l == "upsert:failed").await;
    assert!(
        labels(&events).contains(&"notice:permission_escalation".to_owned()),
        "{:?}",
        labels(&events)
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert!(
        matches!(&row.state, SessionState::Failed { reason } if reason.contains("full-access")),
        "{:?}",
        row.state
    );
    assert_eq!(row.permission_mode, PermissionMode::Ask, "never escalated");
    assert_eq!(probe.closes.load(Ordering::Relaxed), 1, "harness stopped");
    rig.wait_live(0).await;

    // A session opened in full access may move down by its own report. A
    // report back up is not an escalation (the session runs on): the row
    // shows it, but the authorized mode a reopen uses stays down (automatic
    // authority is monotone within a connection).
    let mut req = rig.req(None, None);
    req.permission_mode = Some(PermissionMode::FullAccess);
    let full = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let sink = probe.sink(full.id);
    sink.send(HarnessEvent::PermissionMode(PermissionMode::Plan))
        .await
        .unwrap();
    let start = Instant::now();
    while rig
        .kernel
        .sessions
        .get(full.id)
        .await
        .unwrap()
        .permission_mode
        != PermissionMode::Plan
    {
        assert!(start.elapsed() < WAIT, "the report lowers the row");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    sink.send(HarnessEvent::PermissionMode(PermissionMode::FullAccess))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let row = rig.kernel.sessions.get(full.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::FullAccess, "shown");
    assert_eq!(
        row.authorized_mode,
        Some(PermissionMode::Plan),
        "never raised by a report"
    );
    assert_eq!(row.state, SessionState::Idle);
    assert_eq!(probe.closes.load(Ordering::Relaxed), 1, "not stopped");
}

/// The model guard's daemon side (PR #173), through the kernel's caller
/// classification. The row is the one source of truth: it keeps the person's
/// wanted model and effort, and a model fault is its `model_hold`, with the
/// pair the agent runs. The daemon also asks the harness whether a fault
/// stands (no event has to arrive first). During one, an agent's edit gets
/// `Conflict` (a set or a reset); the person's choice, even of the same
/// model, goes to the harness at once; one the agent rejects leaves the row
/// as it was; a confirmed one ends the hold and is on the row before the
/// rest of the edit, so a failing permission change cannot leave the old
/// model; a model without an effort selector records no effort.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_model_fault_shows_the_running_model_and_takes_only_the_persons_choice() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let (a, edit) = guard_rig(&rig).await;
    let sessions = &rig.kernel.sessions;
    let set = |value: &str| fleet_core::Change::Set(value.into());
    let keep = || fleet_core::Change::Keep;
    // Without a fault, a choice waits for the next turn: nothing is sent now.
    edit(false, set("asked"), keep(), None).await.unwrap();
    assert!(probe.models.lock().unwrap().is_empty());
    // The harness holds a fault, and no event about it has arrived.
    probe.fault.store(true, Ordering::Relaxed);
    for (model, effort) in [
        (set("running"), keep()),
        (fleet_core::Change::Reset, keep()),
        (keep(), fleet_core::Change::Reset),
    ] {
        let refused = edit(true, model, effort, None).await;
        assert!(
            matches!(&refused, Err(e) if e.code == ErrorCode::Conflict),
            "an agent edit gets Conflict: {refused:?}"
        );
    }
    assert!(probe.models.lock().unwrap().is_empty());
    // A combined choice the agent rejects: the row keeps the wanted `asked`,
    // and its hold shows the model and effort the agent runs.
    let rejected = edit(false, set("rejected"), set("high"), None).await;
    assert!(rejected.is_err(), "{rejected:?}");
    let row = wait_for("the hold on the row", || async {
        sessions
            .get(a.id)
            .await
            .ok()
            .filter(|row| row.model_hold.is_some())
    })
    .await;
    let hold = row.model_hold.as_deref().unwrap();
    assert_eq!(
        (
            row.model.as_deref(),
            hold.running_model.as_deref(),
            hold.running_effort.as_deref()
        ),
        (Some("asked"), Some("running"), Some("low"))
    );
    assert!(hold.reason.contains("`running`"), "{hold:?}");
    // The person's choice of the model the agent runs (the same value) is
    // forwarded and succeeds: the hold ends, and the row shows it.
    edit(false, set("running"), keep(), None).await.unwrap();
    let row = sessions.get(a.id).await.unwrap();
    assert_eq!(
        (row.model.as_deref(), row.model_hold.is_none()),
        (Some("running"), true)
    );
    // A report that no effort applies clears the row's effort exactly.
    probe
        .sink(a.id)
        .send(HarnessEvent::ModelFault {
            origin: ModelReportOrigin::Observed,
            revision: probe.sink(a.id).model_revision(),
            standing: false,
            running: Some("plain".into()),
            running_effort: None,
            reason: None,
        })
        .await
        .unwrap();
    let row = wait_for("the report reaches the row", || async {
        sessions
            .get(a.id)
            .await
            .ok()
            .filter(|row| row.model.as_deref() == Some("plain"))
    })
    .await;
    assert_eq!(row.reasoning_effort, None);
    // During a hold, the setting the person did not choose is the row's
    // wanted value, never what the agent runs: an effort-only choice goes
    // with the row's model, a model-only one with the row's effort.
    probe.fault.store(true, Ordering::Relaxed);
    edit(false, keep(), set("high"), None).await.unwrap();
    probe.fault.store(true, Ordering::Relaxed);
    edit(false, set("other"), keep(), None).await.unwrap();
    let row = sessions.get(a.id).await.unwrap();
    assert_eq!(
        (row.model.as_deref(), row.reasoning_effort.as_deref()),
        (Some("other"), Some("high"))
    );
    // A confirmed choice is on the row before the rest of the edit: the
    // permission change in the same edit fails, and the row shows `chosen`.
    probe.fault.store(true, Ordering::Relaxed);
    probe.mode_fails.store(true, Ordering::Relaxed);
    let failed = edit(
        false,
        set("chosen"),
        keep(),
        Some(PermissionMode::FullAccess),
    )
    .await;
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(
        sessions.get(a.id).await.unwrap().model.as_deref(),
        Some("chosen")
    );
    probe.mode_fails.store(false, Ordering::Relaxed);
    // A model without an effort selector: no effort is recorded.
    probe.fault.store(true, Ordering::Relaxed);
    edit(false, set("no-effort"), set("high"), None)
        .await
        .unwrap();
    let row = sessions.get(a.id).await.unwrap();
    assert_eq!(
        (row.model.as_deref(), row.reasoning_effort.as_deref()),
        (Some("no-effort"), None)
    );
    assert_eq!(
        *probe.models.lock().unwrap(),
        [
            "choose:rejected/high",
            "choose:running/",
            "choose:plain/high",
            "choose:other/high",
            "choose:chosen/high",
            "choose:no-effort/high"
        ]
    );
}

/// A cold edit during a hold (the session is parked) follows the caller rule;
/// the person's choice is stored on the row, marks the hold `chosen`, and
/// goes to the harness at the next open, which confirms it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_parked_session_takes_the_persons_choice_at_the_reopen() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let (a, edit) = guard_rig(&rig).await;
    let sessions = &rig.kernel.sessions;
    let set = |value: &str| fleet_core::Change::Set(value.into());
    let keep = || fleet_core::Change::Keep;
    edit(false, set("asked"), keep(), None).await.unwrap();
    // A first turn, so the parked session resumes.
    let turn = rig.probe_turn(&probe, a.id).await;
    let sink = probe.sink(a.id);
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(a.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    sink.send(HarnessEvent::ModelFault {
        origin: ModelReportOrigin::Observed,
        revision: sink.model_revision(),
        standing: true,
        running: Some("running".into()),
        running_effort: None,
        reason: Some("the agent did not confirm".into()),
    })
    .await
    .unwrap();
    wait_for("the hold on the row", || async {
        sessions
            .get(a.id)
            .await
            .ok()
            .filter(|row| row.model_hold.is_some())
    })
    .await;
    // Live: the row's hold refuses an agent's edit, though the harness
    // reports no fault (the row is the source of truth).
    let refused = edit(true, set("other"), keep(), None).await;
    assert!(
        matches!(&refused, Err(e) if e.code == ErrorCode::Conflict),
        "{refused:?}"
    );
    sessions.park(a.id).await.unwrap();
    // An agent's cold edit of the model gets `Conflict`; the row is kept.
    let refused = edit(true, set("other"), keep(), None).await;
    assert!(
        matches!(&refused, Err(e) if e.code == ErrorCode::Conflict),
        "{refused:?}"
    );
    // The person's cold choice is stored, and the hold waits for the open.
    edit(false, set("smart"), keep(), None).await.unwrap();
    let row = sessions.get(a.id).await.unwrap();
    let hold = row
        .model_hold
        .as_deref()
        .expect("still held until confirmed");
    assert_eq!((row.model.as_deref(), hold.chosen), (Some("smart"), true));
    // A cold reset of the model is never a choice: nothing to confirm.
    edit(false, fleet_core::Change::Reset, keep(), None)
        .await
        .unwrap();
    let row = sessions.get(a.id).await.unwrap();
    let hold = row.model_hold.as_deref().expect("still held");
    assert_eq!((row.model.as_deref(), hold.chosen), (None, false));
    // The person chooses again.
    edit(false, set("smart"), keep(), None).await.unwrap();
    assert!(
        sessions
            .get(a.id)
            .await
            .unwrap()
            .model_hold
            .is_some_and(|hold| hold.chosen)
    );
    assert!(
        !probe
            .models
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.starts_with("choose:")),
        "nothing is chosen live"
    );
    // The reopen gives the harness the person's choice and the hold.
    rig.send(a.id, "again").await.unwrap();
    let (model, hold) = probe.opened.lock().unwrap().last().cloned().unwrap();
    assert_eq!(model.as_deref(), Some("smart"));
    assert!(hold.is_some_and(|hold| hold.chosen), "the open confirms it");
    let row = sessions.get(a.id).await.unwrap();
    assert!(row.model_hold.is_none());
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 1);
    assert_eq!(row.model.as_deref(), Some("smart"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_model_hold_survives_a_kernel_restart_and_reaches_the_first_prompt() {
    let probe = Arc::new(Probe::default());
    let mut rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut request = rig.req(None, None);
    request.model = Some("wanted-model".into());
    request.reasoning_effort = Some("high".into());
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let sink = probe.sink(session.id);
    let expected_hold = fleet_core::model::ModelHold::new(
        "the agent did not confirm the model",
        Some("running-model".into()),
        Some("low".into()),
    );
    sink.send(HarnessEvent::ModelFault {
        origin: ModelReportOrigin::Observed,
        revision: sink.model_revision(),
        standing: true,
        running: expected_hold.running_model.clone(),
        running_effort: expected_hold.running_effort.clone(),
        reason: Some(expected_hold.reason.clone()),
    })
    .await
    .unwrap();
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    drop(sink);
    rig.wait_state(session.id, "idle", |state| {
        matches!(state, SessionState::Idle)
    })
    .await;
    let held = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(held.model_hold.as_deref(), Some(&expected_hold));
    rig.kernel.shutdown().await;

    let reopened = Arc::new(Probe::default());
    rig.kernel = open_kernel(
        &rig.kernel.deps.paths.home,
        limits(4, 4),
        probe_registry(&reopened, true),
    )
    .await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.model_hold.as_deref(), Some(&expected_hold));
    assert_eq!(row.reasoning_effort.as_deref(), Some("high"));
    assert!(reopened.opened.lock().unwrap().is_empty());

    let turn = rig.probe_turn(&reopened, session.id).await;
    assert_eq!(reopened.starts.load(Ordering::Relaxed), 1);
    assert_eq!(*reopened.resumes.lock().unwrap(), [held.native.id]);
    assert_eq!(
        *reopened.opened.lock().unwrap(),
        [(Some("wanted-model".into()), Some(expected_hold))],
        "the reopened driver receives the hold when it opens for the first prompt"
    );
    reopened
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "idle", |state| {
        matches!(state, SessionState::Idle)
    })
    .await;
    rig.kernel.shutdown().await;
}

/// A fork of a held session is held too: the hold goes to the fork's row
/// and to its harness at open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_of_a_held_session_carries_its_hold() {
    let probe = Arc::new(Probe::default());
    probe.fork_supported.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let (a, edit) = guard_rig(&rig).await;
    let sessions = &rig.kernel.sessions;
    edit(
        false,
        fleet_core::Change::Set("asked".into()),
        fleet_core::Change::Keep,
        None,
    )
    .await
    .unwrap();
    // A turn behind it, so it can be forked.
    let turn = rig.probe_turn(&probe, a.id).await;
    let sink = probe.sink(a.id);
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(a.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    sink.send(HarnessEvent::ModelFault {
        origin: ModelReportOrigin::Observed,
        revision: sink.model_revision(),
        standing: true,
        running: Some("running".into()),
        running_effort: None,
        reason: Some("the agent did not confirm".into()),
    })
    .await
    .unwrap();
    let held = wait_for("the hold on the row", || async {
        sessions.get(a.id).await.ok().and_then(|row| row.model_hold)
    })
    .await;
    let fork = sessions
        .fork(&RequestCtx::internal(), a.id)
        .await
        .expect("fork");
    assert_eq!(
        fork.model_hold,
        Some(held.clone()),
        "the fork's row is held"
    );
    assert_eq!(fork.model.as_deref(), Some("asked"));
    let (_, opened) = probe.opened.lock().unwrap().last().cloned().unwrap();
    assert_eq!(opened.as_ref(), Some(&*held), "its harness gets the hold");
}

type GuardEdit<'a> = Box<
    dyn Fn(
            bool,
            fleet_core::Change<compact_str::CompactString>,
            fleet_core::Change<compact_str::CompactString>,
            Option<PermissionMode>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<ResponseBody, ServiceError>> + Send + 'a>,
        > + 'a,
>;

/// A Plan session (so an agent caller, floor Plan, reaches it), and an edit
/// of its settings through `kernel.handle` as its own agent (`true`) or as
/// the person (`false`).
async fn guard_rig(rig: &Rig) -> (Session, GuardEdit<'_>) {
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    let mut req = rig.req(None, None);
    req.permission_mode = Some(PermissionMode::Plan);
    let a = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .expect("create");
    let mut agent = RequestCtx::internal();
    agent.caller = Caller::Session(SessionCaller {
        session: Some(a.id),
        harness: None,
        evidence: Evidence::Credential,
    });
    let person = RequestCtx::internal();
    let kernel = &rig.kernel;
    let id = a.id;
    let edit: GuardEdit<'_> = Box::new(move |by_agent, model, effort, mode| {
        let ctx = if by_agent {
            agent.clone()
        } else {
            person.clone()
        };
        Box::pin(async move {
            kernel
                .handle(
                    &ctx,
                    RequestBody::UpdateSessionSettings {
                        handoff: None,
                        id,
                        model,
                        reasoning_effort: effort,
                        permission_mode: mode,
                        speed: None,
                    },
                )
                .await
        })
    });
    (a, edit)
}

#[tokio::test]
async fn fork_checkpoint_failure_does_not_refuse_cold_open() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        mcp_http: true,
        ..Probe::default()
    });
    probe.fork_supported.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let routes = rig.kernel.broker.routes();
    routes.set_endpoint("http://127.0.0.1:1/mcp");
    let id = parked_model_choice(&rig, &probe).await.id;
    assert!(routes.is_empty());
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_reopen_checkpoint BEFORE INSERT ON session_history_pending
             BEGIN SELECT RAISE(ABORT, 'synthetic checkpoint failure'); END;",
        )
        .unwrap();
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let (prepared, release) = sessions.reopen_choice_prepared_pause().arm(id);
    let (resumed, ()) = tokio::join!(sessions.resume(&ctx, id, StopScope::Session), async {
        tokio::time::timeout(WAIT, prepared).await.unwrap().unwrap();
        assert_eq!(routes.len(), 1, "the open granted a route");
        release.send(()).unwrap();
    });
    assert_eq!(resumed.unwrap().resumed, [id]);
    assert_eq!(probe.opened.lock().unwrap().len(), 2);
    let row = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(row.state, SessionState::Idle);
    assert_eq!(routes.len(), 1, "the resumed session keeps its route");
    assert_eq!(
        sessions.fork(&ctx, id).await.unwrap_err().code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn model_guard_store_order_reopen_consumes_a_parked_choice() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let mut rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = parked_model_choice(&rig, &probe).await;
    let id = session.id;
    let db = Paths::new(rig.home.path()).db;
    let sqlite = rusqlite::Connection::open(&db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_consume BEFORE UPDATE ON sessions
             WHEN json_extract(OLD.data, '$.model_hold.chosen') = 1
              AND coalesce(json_extract(NEW.data, '$.model_hold.chosen'), 0) = 0
             BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    let ctx = RequestCtx::internal();
    let resumed = rig
        .kernel
        .sessions
        .resume(&ctx, id, StopScope::Session)
        .await;
    assert!(resumed.is_err(), "reopen must wait for the consume write");
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
    assert!(
        rig.kernel
            .sessions
            .get(id)
            .await
            .unwrap()
            .model_hold
            .unwrap()
            .chosen
    );

    sqlite
        .execute_batch(
            "DROP TRIGGER reject_consume;
         CREATE TRIGGER reject_confirmation BEFORE UPDATE ON sessions
         WHEN json_extract(OLD.data, '$.model_hold') IS NOT NULL
          AND json_extract(NEW.data, '$.model_hold') IS NULL
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    wait_for("the first reopen settles its turn owner", || async {
        rig.kernel
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, id))
            .await
            .unwrap()
            .filter(|owner| {
                !owner.reopening && owner.phase == OwnerPhase::Idle && owner.turn.is_none()
            })
    })
    .await;
    let outcome = rig
        .kernel
        .sessions
        .resume(&ctx, id, StopScope::Session)
        .await
        .unwrap();
    assert!(outcome.session.model_hold.is_some());
    assert!(probe.opened.lock().unwrap()[1].1.as_ref().unwrap().chosen);
    let live = after_queued_model_report(&rig, &probe, id).await;
    assert!(live.model_hold.is_some(), "confirmation has not committed");
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
    let durable = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(
        !durable.model_hold.as_ref().unwrap().chosen,
        "the confirmation write did not commit"
    );
    let old_revision = durable.model_choice_attempt().unwrap().intent.revision;
    assert!(
        choose_parked_model(&rig, id, "unknown-result", "high")
            .await
            .is_err()
    );
    let unresolved = rig.kernel.sessions.get(id).await.unwrap();
    let attempt = unresolved.model_choice_attempt().unwrap();
    assert_eq!(
        attempt.prior_confirmation.as_ref().unwrap().revision,
        old_revision
    );
    let revision = attempt.intent.revision;
    rig.kernel.shutdown().await;

    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    let reopened = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    rig.kernel = open_kernel(
        rig.home.path(),
        limits(4, 4),
        probe_registry(&reopened, true),
    )
    .await;
    let result = rig
        .kernel
        .sessions
        .resume(&ctx, id, StopScope::Session)
        .await
        .unwrap();
    assert_eq!(
        result.model_choice_state,
        Some(fleet_protocol::response::ModelChoiceState::Orphaned)
    );
    let candidate = result.model_choice_candidate.unwrap();
    assert_eq!(candidate.revision, revision);
    assert_eq!(candidate.model.as_deref(), Some("unknown-result"));
    assert_eq!(candidate.reasoning_effort.as_deref(), Some("high"));
    assert!(
        rig.kernel
            .handle(
                &ctx,
                RequestBody::ReaffirmModelChoice {
                    id,
                    revision: old_revision
                }
            )
            .await
            .is_err()
    );
    assert!(
        matches!(rig.kernel.handle(&ctx, RequestBody::ReaffirmModelChoice { id, revision }).await.unwrap(), ResponseBody::Session(row) if row.model == candidate.model && row.reasoning_effort == candidate.reasoning_effort && row.model_hold.as_ref().is_some_and(|hold| hold.chosen))
    );
    assert!(reopened.opened.lock().unwrap().is_empty());
    assert_eq!(reopened.starts.load(Ordering::Relaxed), 0);
    assert_eq!(reopened.open_choice_commits.load(Ordering::Relaxed), 0);
    let row = rig
        .kernel
        .sessions
        .resume(&ctx, id, StopScope::Session)
        .await
        .unwrap()
        .session;
    assert!(row.model_hold.is_none());
    assert_eq!(reopened.open_choice_commits.load(Ordering::Relaxed), 1);
    assert_eq!(reopened.opened.lock().unwrap()[0].0, candidate.model);
}

#[tokio::test]
async fn model_choice_lifecycle_unknown_open_requires_reaffirmation_without_opening() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    for refusal in [
        HarnessError::Unsupported("resume"),
        HarnessError::Launch {
            program: "synthetic-agent".into(),
            message: "not started".into(),
        },
    ] {
        *probe.open_failure.lock().unwrap() = Some(refusal);
        assert!(sessions.resume(&ctx, id, StopScope::Session).await.is_err());
        assert!(sessions.get(id).await.unwrap().model_hold.unwrap().chosen);
    }
    *probe.open_failure.lock().unwrap() = Some(HarnessError::Timeout("open"));
    assert!(sessions.resume(&ctx, id, StopScope::Session).await.is_err());
    let opens = probe.opened.lock().unwrap().len();
    let result = sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
    let json = serde_json::to_value(result).unwrap();
    assert_eq!(json["model_choice_state"], "orphaned");
    assert_eq!(json["model_choice_candidate"]["model"], "first");
    assert_eq!(probe.opened.lock().unwrap().len(), opens);
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_choice_lifecycle_stop_allows_index_writer() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    reject_confirmation(&sqlite);
    sessions
        .resume(&RequestCtx::internal(), id, StopScope::Session)
        .await
        .unwrap();
    after_queued_model_report(&rig, &probe, id).await;
    assert!(
        choose_parked_model(&rig, id, "unknown-result", "high")
            .await
            .is_err()
    );
    let live = sessions.get(id).await.unwrap();
    assert_eq!(live.state, SessionState::Idle);
    assert_eq!(
        live.model_choice_attempt().unwrap().phase,
        fleet_core::model::ModelChoicePhase::Orphaned
    );
    // A stop checks the model choice while an index writer waits: the writer gets in.
    let writer = sessions.arm_close_choice_check(id);
    tokio::time::timeout(WAIT, sessions.stop(id))
        .await
        .expect("stop did not finish")
        .unwrap();
    assert!(writer.await.unwrap(), "the index writer did not get in");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_choice_lifecycle_reaffirm_parks_only_the_checked_generation() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    reject_confirmation(&sqlite);
    sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
    after_queued_model_report(&rig, &probe, id).await;
    assert!(
        choose_parked_model(&rig, id, "unknown-result", "high")
            .await
            .is_err()
    );
    let live = sessions.get(id).await.unwrap();
    let attempt = live.model_choice_attempt().unwrap();
    assert_eq!(attempt.phase, fleet_core::model::ModelChoicePhase::Orphaned);
    let revision = attempt.intent.revision;
    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    reaffirm_checked_generation(&rig.kernel, id, revision).await;
}

async fn reaffirm_checked_generation(kernel: &Kernel, id: SessionId, revision: RequestId) {
    let ctx = hold_person();
    let sessions = &kernel.sessions;
    let request = || RequestBody::ReaffirmModelChoice { id, revision };
    // A reaffirmation parks only the session generation it checked.
    let (reached, release) = sessions.close_pauses().observed.arm(id);
    let reaffirm = Box::pin(kernel.handle(&ctx, request()));
    let replace = Box::pin(async {
        reached.await.unwrap();
        kernel.handle(&ctx, request()).await.unwrap();
        sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
        assert!(sessions.is_live(id), "the later session is live");
        release.send(()).unwrap();
    });
    let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(reaffirm, replace) })
        .await
        .expect("the reaffirmation did not finish");
    assert!(sessions.is_live(id), "the later session stays live");
    assert_eq!(result.unwrap_err().code, ErrorCode::Conflict);
}

#[tokio::test]
async fn model_choice_lifecycle_close_gates_on_a_pending_confirmation() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(
        Limits {
            max_tree_concurrency: 1,
            ..limits(4, 4)
        },
        probe_registry(&probe, true),
    )
    .await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    reject_confirmation(&sqlite);
    sessions
        .resume(&RequestCtx::internal(), id, StopScope::Session)
        .await
        .unwrap();
    let closes = probe.closes.load(Ordering::Relaxed);
    assert!(sessions.park(id).await.is_err());
    assert!(sessions.stop(id).await.is_err());
    let broker = &rig.kernel.broker;
    let host = broker.tool_host(id);
    for text in ["Hold the slot.", "Wait in the queue."] {
        let reply = host
            .call(
                fleet_harness::ToolCallCtx::default(),
                "fleet_delegate",
                serde_json::json!({"prompt": text}),
            )
            .await;
        assert!(!reply.is_error, "{}", reply.text);
    }
    assert_eq!(broker.tree_stats(id).queued, 1);
    assert!(sessions.stop_scoped(id, StopScope::Tree).await.is_err());
    assert_eq!(broker.tree_stats(id).queued, 1);
    let starts = probe.starts.load(Ordering::Relaxed);
    assert!(
        rig.send(id, "Continue after the saved choice.")
            .await
            .is_err()
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
    assert!(
        sessions
            .compact(
                id,
                CompactRequest {
                    instructions: None,
                    confirm: false,
                    provenance: Provenance::Human,
                    guard: None,
                }
            )
            .await
            .is_err()
    );
    assert!(sessions.stop(id).await.is_err());
    assert_eq!(probe.closes.load(Ordering::Relaxed), closes);
    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    wait_for("model confirmation", || async {
        (probe.open_choice_commits.load(Ordering::Relaxed) == 1).then_some(())
    })
    .await;
    sessions.park(id).await.unwrap();
}

#[tokio::test]
async fn model_choice_lifecycle_idle_park_waits_for_confirmation() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    reject_confirmation(&sqlite);
    sessions
        .resume(&RequestCtx::internal(), id, StopScope::Session)
        .await
        .unwrap();
    assert_eq!(sessions.run_idle_park().await, 0);
    assert_eq!(sessions.get(id).await.unwrap().state, SessionState::Idle);

    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    wait_for("model confirmation", || async {
        (probe.open_choice_commits.load(Ordering::Relaxed) == 1).then_some(())
    })
    .await;
    assert_eq!(sessions.run_idle_park().await, 1);
    assert_eq!(sessions.get(id).await.unwrap().state, SessionState::Parked);
}

#[tokio::test]
async fn model_choice_lifecycle_outer_open_timeout_waits_for_the_setting_reply() {
    Box::pin(assert_open_timeout_waits_for_the_setting_reply(false)).await;
}

#[tokio::test]
async fn model_choice_lifecycle_driver_open_timeout_waits_for_the_setting_reply() {
    Box::pin(assert_open_timeout_waits_for_the_setting_reply(true)).await;
}

async fn assert_open_timeout_waits_for_the_setting_reply(driver_timeout: bool) {
    use fleet_protocol::response::ModelChoiceState;

    let gate = Arc::new(Gate {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let probe = Arc::new(Probe {
        open_setting_gate: Some(Arc::clone(&gate)),
        open_setting_driver_timeout: driver_timeout,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let result = if driver_timeout {
        sessions.resume(&ctx, id, StopScope::Session).await
    } else {
        let (result, ()) = tokio::join!(sessions.resume(&ctx, id, StopScope::Session), async {
            gate.entered.acquire().await.unwrap().forget();
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(121)).await;
        });
        tokio::time::resume();
        result
    };
    assert_eq!(result.unwrap_err().code, ErrorCode::Timeout);
    let reply = sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
    let revision = reply
        .session
        .model_choice_attempt()
        .unwrap()
        .intent
        .revision;
    assert_eq!(reply.model_choice_state, Some(ModelChoiceState::TimedOut));
    assert!(reply.model_choice_candidate.is_none());
    assert!(
        rig.kernel
            .handle(&ctx, RequestBody::ReaffirmModelChoice { id, revision })
            .await
            .is_err()
    );
    gate.release.add_permits(1);
    let orphan = wait_for("open choice request settled", || async {
        let reply = sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
        (reply.model_choice_state == Some(ModelChoiceState::Orphaned)).then_some(reply)
    })
    .await;
    assert_eq!(orphan.model_choice_candidate.unwrap().revision, revision);
    assert!(
        rig.kernel
            .handle(&ctx, RequestBody::ReaffirmModelChoice { id, revision })
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn model_choice_lifecycle_timeout_waits_for_settlement() {
    use fleet_protocol::response::ModelChoiceState;

    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        open_choice_timed_out: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    probe.unsettled_choice.store(true, Ordering::Release);
    let starts = probe.starts.load(Ordering::Relaxed);
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let outcome = sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
    assert_eq!(outcome.model_choice_state, Some(ModelChoiceState::TimedOut));
    assert!(outcome.model_choice_candidate.is_none());
    assert!(sessions.park(id).await.is_err());
    let revision = outcome
        .session
        .model_choice_attempt()
        .unwrap()
        .intent
        .revision;
    assert!(
        rig.kernel
            .handle(&ctx, RequestBody::ReaffirmModelChoice { id, revision })
            .await
            .is_err()
    );
    probe.unsettled_choice.store(false, Ordering::Release);
    let orphan = wait_for("settled timeout", || async {
        let outcome = sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
        (outcome.model_choice_state == Some(ModelChoiceState::Orphaned)).then_some(outcome)
    })
    .await;
    assert_eq!(orphan.model_choice_candidate.unwrap().revision, revision);
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
}

#[tokio::test]
async fn model_choice_lifecycle_accepted_replacement_is_retried_after_store_refusal() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    reject_confirmation(&sqlite);
    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), id, StopScope::Session)
        .await
        .unwrap();
    assert!(
        choose_parked_model(&rig, id, "replacement", "low")
            .await
            .is_err()
    );
    let pending = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(pending.model.as_deref(), Some("first"));
    assert_eq!(
        pending
            .model_choice_attempt()
            .unwrap()
            .intent
            .model
            .as_deref(),
        Some("replacement")
    );
    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    wait_for("replacement confirmation", || async {
        let row = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
            .unwrap()
            .unwrap();
        (row.model_hold.is_none()
            && row.model.as_deref() == Some("replacement")
            && row.reasoning_effort.as_deref() == Some("low"))
        .then_some(())
    })
    .await;
}

#[tokio::test]
async fn model_choice_lifecycle_rejected_replacement_with_a_different_pair_keeps_the_hold() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    reject_confirmation(&sqlite);
    let ctx = RequestCtx::internal();
    let pending = sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
    assert!(pending.model_confirmation_pending);
    assert!(
        choose_parked_model(&rig, id, "rejected", "low")
            .await
            .is_err()
    );
    let held = sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
    assert_eq!(
        held.model_choice_state,
        Some(fleet_protocol::response::ModelChoiceState::ChoiceRequired)
    );
    assert_eq!(
        held.session.model_hold.unwrap().running_model.as_deref(),
        Some("running")
    );
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
    sessions.park(id).await.unwrap();
}

fn reject_confirmation(sqlite: &rusqlite::Connection) {
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_confirmation BEFORE UPDATE ON sessions
         WHEN json_extract(OLD.data, '$.model_hold') IS NOT NULL
          AND json_extract(NEW.data, '$.model_hold') IS NULL
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
}

#[tokio::test]
async fn model_guard_review_reopen_rechecks_authority_at_choice_write() {
    Box::pin(assert_choice_write_rechecks_authority(
        false,
        ChoiceAuthorityChange::DuringConsume,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_review_send_rechecks_authority_at_choice_write() {
    Box::pin(assert_choice_write_rechecks_authority(
        true,
        ChoiceAuthorityChange::DuringConsume,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_review_reopen_refusal_before_consume_leaves_choice_untouched() {
    Box::pin(assert_choice_write_rechecks_authority(
        false,
        ChoiceAuthorityChange::BeforeConsume,
    ))
    .await;
}

#[tokio::test]
async fn managed_stdio_does_not_start_on_refused_reopen() {
    Box::pin(assert_choice_write_rechecks_authority(
        false,
        ChoiceAuthorityChange::BeforeConsumeWithManagedStdio,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_review_reopen_shows_hold_if_restore_cannot_commit() {
    Box::pin(assert_choice_write_rechecks_authority(
        false,
        ChoiceAuthorityChange::RejectRestore,
    ))
    .await;
}

#[tokio::test]
async fn model_choice_lifecycle_post_open_restore_retries_without_opening() {
    Box::pin(assert_choice_write_rechecks_authority(
        true,
        ChoiceAuthorityChange::RejectRestoreAfterOpen,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_review_a_refused_open_restores_the_parked_choice() {
    Box::pin(assert_choice_write_rechecks_authority(
        false,
        ChoiceAuthorityChange::AfterOpen,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_gate_refused_cold_send_restores_the_parked_choice() {
    Box::pin(assert_choice_write_rechecks_authority(
        true,
        ChoiceAuthorityChange::AfterOpen,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_gate_cold_send_authorizes_before_confirming_choice() {
    Box::pin(assert_choice_write_rechecks_authority(
        true,
        ChoiceAuthorityChange::BeforeSendAuthorization,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_gate_confirmed_choice_does_not_authorize_a_stale_prompt() {
    Box::pin(assert_choice_write_rechecks_authority(
        true,
        ChoiceAuthorityChange::BeforeDispatch,
    ))
    .await;
}

#[tokio::test]
async fn model_choice_prompt_checks_both_epoch_and_scheduled_guard() {
    for change_epoch in [false, true] {
        let probe = Arc::new(Probe {
            confirm_parked_choice: true,
            ..Probe::default()
        });
        let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
        let id = parked_model_choice(&rig, &probe).await.id;
        let ctx = RequestCtx::internal();
        let owner = rig.create(None, None).await;
        let pid = std::process::id();
        let start_time = fleet_proc::process_start_time(pid).unwrap();
        let credentials = &rig.kernel.deps.credentials;
        let _binding = credentials.bind_process(pid, start_time, owner.id, PermissionMode::Ask);
        let valid = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let guard: fleet_daemon::reach::SendGuard = {
            let valid = Arc::clone(&valid);
            Arc::new(move || {
                let verdict = if valid.load(Ordering::Acquire) {
                    Ok(())
                } else {
                    Err(ServiceError::conflict("scheduled send was superseded"))
                };
                Box::pin(std::future::ready(verdict))
            })
        };
        let sessions = &rig.kernel.sessions;
        let starts = probe.starts.load(Ordering::Relaxed);
        let (choice, authorize) = sessions.turn_checks_pause().arm(id);
        let options = SendOptions::default();
        let (result, ()) = tokio::join!(
            sessions.send_turn_scheduled(
                &ctx,
                id,
                TurnInput::text("Continue."),
                &options,
                Provenance::System,
                TurnId::new(),
                Some(guard),
            ),
            async {
                tokio::time::timeout(WAIT, choice).await.unwrap().unwrap();
                let (prompt, dispatch) = sessions.turn_checks_pause().arm(id);
                authorize.send(()).unwrap();
                tokio::time::timeout(WAIT, prompt).await.unwrap().unwrap();
                if change_epoch {
                    credentials.lower_floor(
                        fleet_daemon::ctx::ProcessIdentity { pid, start_time },
                        PermissionMode::Plan,
                    );
                } else {
                    valid.store(false, Ordering::Release);
                }
                dispatch.send(()).unwrap();
            },
        );
        assert_eq!(
            result.unwrap_err().code,
            if change_epoch {
                ErrorCode::Unauthorized
            } else {
                ErrorCode::Conflict
            }
        );
        assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
        assert!(sessions.get(id).await.unwrap().model_hold.is_none());
    }
}

#[derive(Clone, Copy)]
enum ChoiceAuthorityChange {
    BeforeConsume,
    BeforeConsumeWithManagedStdio,
    DuringConsume,
    RejectRestore,
    RejectRestoreAfterRecording,
    AfterOpen,
    RejectRestoreAfterOpen,
    BeforeSendAuthorization,
    BeforeDispatch,
}

async fn assert_choice_write_rechecks_authority(send: bool, change: ChoiceAuthorityChange) {
    use fleet_daemon::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let managed = matches!(change, ChoiceAuthorityChange::BeforeConsumeWithManagedStdio);
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        claude: managed,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let create_request = |mode| {
        let mut req = rig.req(None, None);
        req.permission_mode = Some(mode);
        if managed {
            req.harness = HarnessRef::new(HarnessKind::Claude);
        }
        req
    };
    let sessions = &rig.kernel.sessions;
    let select_managed = |id| async move {
        let patch = fleet_core::plugins::PluginPatch {
            enable_mcp: vec!["synthetic".into()],
            ..Default::default()
        };
        sessions
            .change_plugins(id, fleet_daemon::plugins::SelectionChange::Patch(patch))
            .await
            .unwrap();
    };
    let session = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            create_request(PermissionMode::Plan),
        )
        .await
        .unwrap();
    let id = park_with_model_choice(&rig, &probe, session).await.id;
    if managed {
        use fleet_core::mcp_servers::{
            McpAuth, McpServerConfig, McpServerSource, McpServerTransport, SecretSlot,
        };
        use std::os::unix::fs::PermissionsExt as _;
        let value = rig.cwd.path().join("value");
        std::fs::write(&value, "synthetic").unwrap();
        std::fs::set_permissions(&value, std::fs::Permissions::from_mode(0o600)).unwrap();
        let source = fleet_core::endpoint::SecretRef(format!("file:{}", value.display()).into());
        let config = McpServerConfig {
            name: "synthetic".parse().unwrap(),
            description: None,
            source: McpServerSource::User,
            transport: McpServerTransport::Stdio {
                command: "/bin/cat".into(),
                args: vec![],
                env: vec![("SYNTHETIC".into(), SecretSlot::Ref(source))],
            },
            auth: McpAuth::None,
        };
        rig.kernel.deps.mcp_servers.put(config, None).await.unwrap();
        select_managed(id).await;
    }
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionSettings {
                id,
                model: fleet_core::Change::Keep,
                reasoning_effort: fleet_core::Change::Keep,
                permission_mode: Some(PermissionMode::Ask),
                speed: None,
                handoff: None,
            },
        )
        .await
        .unwrap();
    let owner = sessions
        .create(&RequestCtx::internal(), create_request(PermissionMode::Ask))
        .await
        .unwrap();
    let pid = std::process::id();
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    let identity = ProcessIdentity { pid, start_time };
    let credentials = &rig.kernel.deps.credentials;
    let _binding = credentials.bind_process(pid, start_time, owner.id, PermissionMode::Ask);
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Session(SessionCaller {
        session: Some(owner.id),
        harness: Some(identity),
        evidence: Evidence::Tree,
    });
    let (prepared, proceed) = sessions.reopen_prepared_pause().arm(id);
    let before_consume = matches!(
        change,
        ChoiceAuthorityChange::BeforeConsume | ChoiceAuthorityChange::BeforeConsumeWithManagedStdio
    );
    let reject_restore = matches!(
        change,
        ChoiceAuthorityChange::RejectRestore
            | ChoiceAuthorityChange::RejectRestoreAfterOpen
            | ChoiceAuthorityChange::RejectRestoreAfterRecording
    );
    let before_dispatch = matches!(change, ChoiceAuthorityChange::BeforeDispatch);
    let after_open = matches!(
        change,
        ChoiceAuthorityChange::AfterOpen
            | ChoiceAuthorityChange::RejectRestoreAfterOpen
            | ChoiceAuthorityChange::BeforeSendAuthorization
            | ChoiceAuthorityChange::BeforeDispatch
    );
    let (blocked, release) = match change {
        ChoiceAuthorityChange::BeforeConsume
        | ChoiceAuthorityChange::BeforeConsumeWithManagedStdio => {
            sessions.reopen_choice_prepared_pause().arm(id)
        }
        ChoiceAuthorityChange::AfterOpen | ChoiceAuthorityChange::RejectRestoreAfterOpen => {
            sessions.reopen_opened_pause().arm(id)
        }
        ChoiceAuthorityChange::BeforeSendAuthorization => sessions.turn_checks_pause().arm(id),
        ChoiceAuthorityChange::BeforeDispatch => sessions.dispatch_pause().arm(id),
        ChoiceAuthorityChange::DuringConsume
        | ChoiceAuthorityChange::RejectRestore
        | ChoiceAuthorityChange::RejectRestoreAfterRecording => {
            sessions.reopen_choice_write_pause().arm(id)
        }
    };
    let block_write = !before_consume && !after_open;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TABLE consumed_choice (count INTEGER);
         CREATE TRIGGER count_consume AFTER UPDATE ON sessions
         WHEN json_extract(OLD.data, '$.model_hold.chosen') = 1
          AND coalesce(json_extract(NEW.data, '$.model_hold.chosen'), 0) = 0
          AND json_extract(NEW.data, '$.model_hold') IS NOT NULL
         BEGIN INSERT INTO consumed_choice VALUES (1); END;",
        )
        .unwrap();
    if matches!(change, ChoiceAuthorityChange::RejectRestoreAfterRecording) {
        sqlite
            .execute_batch(
                "CREATE TRIGGER reject_restore BEFORE UPDATE ON sessions
             WHEN json_extract(OLD.data, '$.model_choice.attempt.phase') = 'restoring'
              AND json_extract(NEW.data, '$.model_hold.chosen') = 1
             BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
            )
            .unwrap();
    } else if reject_restore {
        sqlite
            .execute_batch(
                "CREATE TRIGGER reject_restore BEFORE UPDATE ON sessions
             WHEN json_extract(OLD.data, '$.model_hold') IS NOT NULL
              AND coalesce(json_extract(OLD.data, '$.model_hold.chosen'), 0) = 0
              AND (json_extract(NEW.data, '$.model_hold.chosen') = 1
                   OR json_extract(NEW.data, '$.model_choice.attempt.phase') = 'restoring')
             BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
            )
            .unwrap();
    }
    let opens = probe.opened.lock().unwrap().len();
    let closes = probe.closes.load(Ordering::Relaxed);
    let starts = probe.starts.load(Ordering::Relaxed);
    let request = if send {
        RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session: id,
            input: TurnInput::text("Continue."),
            options: SendOptions::default(),
            source_label: None,
        }
    } else {
        RequestBody::ResumeSession {
            id,
            scope: StopScope::Session,
        }
    };
    let managed_started = || {
        rig.kernel
            .deps
            .supervisor
            .children()
            .iter()
            .any(|child| child.label == "mcp-stdio")
    };
    let (result, spawned_before_guard) = tokio::join!(rig.kernel.handle(&ctx, request), async {
        tokio::time::timeout(WAIT, prepared).await.unwrap().unwrap();
        if block_write {
            sqlite.execute_batch("BEGIN IMMEDIATE").unwrap();
        }
        proceed.send(()).unwrap();
        tokio::time::timeout(WAIT, blocked).await.unwrap().unwrap();
        let spawned = managed && managed_started();
        credentials.lower_floor(identity, PermissionMode::Plan);
        if block_write {
            sqlite.execute_batch("ROLLBACK").unwrap();
        }
        release.send(()).unwrap();
        spawned
    },);
    let refusal = result.unwrap_err();
    assert_eq!(refusal.code, ErrorCode::Unauthorized);
    assert!(
        !spawned_before_guard,
        "Managed stdio can start only after reopen authorization passes."
    );
    assert_eq!(
        probe.opened.lock().unwrap().len(),
        opens + usize::from(after_open)
    );
    assert_eq!(
        probe.closes.load(Ordering::Relaxed),
        closes + u64::from(after_open && !before_dispatch)
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
    let consumes: i64 = sqlite
        .query_row("SELECT count(*) FROM consumed_choice", [], |row| row.get(0))
        .unwrap();
    assert_eq!(consumes, i64::from(!before_consume));
    let durable = sessions.get(id).await.unwrap();
    if before_dispatch {
        assert_eq!(durable.state, SessionState::Idle);
        assert!(durable.model_hold.is_none());
        assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 1);
        return;
    }
    assert_eq!(durable.state, SessionState::Parked);
    assert_eq!(durable.model_hold.unwrap().chosen, !reject_restore);
    if managed {
        let control = sessions
            .create(
                &RequestCtx::internal(),
                create_request(PermissionMode::Plan),
            )
            .await
            .unwrap();
        let control = park_with_model_choice(&rig, &probe, control).await.id;
        select_managed(control).await;
        wait_for("authorized control owner to settle", || async {
            rig.kernel
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, control))
                .await
                .unwrap()
                .filter(|owner| {
                    !owner.reopening && owner.phase == OwnerPhase::Idle && owner.turn.is_none()
                })
        })
        .await;
        sessions
            .resume(&RequestCtx::internal(), control, StopScope::Session)
            .await
            .unwrap();
        assert!(
            probe.opened_managed_stdio.load(Ordering::Relaxed),
            "the authorized reopen must deliver an admitted managed stdio handle"
        );
        sessions.stop(control).await.unwrap();
    }
    if reject_restore {
        let outcome = sessions
            .resume(&RequestCtx::internal(), id, StopScope::Session)
            .await
            .unwrap();
        let restoring =
            after_open || matches!(change, ChoiceAuthorityChange::RejectRestoreAfterRecording);
        assert_eq!(
            outcome.model_choice_state,
            Some(if restoring {
                fleet_protocol::response::ModelChoiceState::Restoring
            } else {
                fleet_protocol::response::ModelChoiceState::Orphaned
            })
        );
        assert_eq!(
            probe.opened.lock().unwrap().len(),
            opens + usize::from(after_open)
        );
        if restoring {
            assert!(sessions.stop(id).await.is_err());
            sqlite.execute_batch("DROP TRIGGER reject_restore").unwrap();
            wait_for("parked choice restored", || async {
                let row = sessions.get(id).await.unwrap();
                row.model_hold.is_some_and(|hold| hold.chosen).then_some(())
            })
            .await;
            assert_eq!(
                probe.opened.lock().unwrap().len(),
                opens + usize::from(after_open)
            );
            assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
        }
        return;
    }
    if after_open {
        assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
        let reopened = sessions
            .resume(&RequestCtx::internal(), id, StopScope::Session)
            .await
            .unwrap();
        assert!(reopened.session.model_hold.is_none());
        assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn model_choice_lifecycle_retries_a_recorded_restore_without_opening() {
    Box::pin(assert_choice_write_rechecks_authority(
        false,
        ChoiceAuthorityChange::RejectRestoreAfterRecording,
    ))
    .await;
}

async fn fork_with_route_gate() -> (Rig, Arc<Probe>, SessionId, Arc<Gate>) {
    fork_with_probe_route_gate(Arc::new(Probe::default())).await
}

async fn fork_with_probe_route_gate(probe: Arc<Probe>) -> (Rig, Arc<Probe>, SessionId, Arc<Gate>) {
    fork_source_in_mode(probe, PermissionMode::Ask).await
}

async fn fork_source_in_mode(
    probe: Arc<Probe>,
    mode: PermissionMode,
) -> (Rig, Arc<Probe>, SessionId, Arc<Gate>) {
    probe.fork_supported.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut req = rig.req(None, None);
    if probe.acp {
        req.harness = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("synthetic-acp".into()),
        };
    } else if probe.claude {
        req.harness = HarnessRef::new(HarnessKind::Claude);
    } else if probe.codex {
        req.harness = HarnessRef::new(HarnessKind::Codex);
    }
    req.model = Some("model".into());
    req.reasoning_effort = Some("low".into());
    req.permission_mode = Some(mode);
    let id = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap()
        .id;
    let turn = rig.send(id, "go").await.unwrap();
    probe
        .sink(id)
        .emit(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
    probe
        .sink(id)
        .emit(EventKind::ItemUpserted {
            item: fleet_core::event::Item {
                created_at: None,
                source: None,
                id: fleet_core::ItemId::new(),
                turn: Some(turn),
                body: ItemBody::Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text {
                        text: "Source history.".into(),
                    }],
                },
                native_id: None,
                parent: None,
                order: None,
                hosted_message_id: None,
            },
        })
        .await
        .unwrap();
    finish_fork_source_turn(&rig.kernel, &probe, id, turn).await;
    if probe.acp {
        *probe.acp_latest_fork.lock().unwrap() = Some(turn);
    }
    let gate = Arc::new(Gate {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    *probe.models_gate.lock().unwrap() = Some(Arc::clone(&gate));
    (rig, probe, id, gate)
}

#[tokio::test]
async fn model_guard_gate_fork_rechecks_authority_before_history_copy() {
    Box::pin(assert_fork_rechecks_authority(ForkAuthorityChange::Route)).await;
}

#[tokio::test]
async fn model_guard_gate_fork_rechecks_authority_after_open() {
    Box::pin(assert_fork_rechecks_authority(ForkAuthorityChange::Open)).await;
}

#[tokio::test]
async fn model_guard_gate_fork_authorizes_at_the_copy_batch() {
    Box::pin(assert_fork_rechecks_authority(ForkAuthorityChange::Copy)).await;
}

#[tokio::test]
async fn model_guard_gate_fork_authorizes_after_the_store_write_wait() {
    Box::pin(assert_fork_rechecks_authority(
        ForkAuthorityChange::WriteWait,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_gate_fork_authorizes_after_the_history_copy_wait() {
    Box::pin(assert_fork_rechecks_authority(
        ForkAuthorityChange::CopyWriteWait,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_gate_fork_authorizes_at_the_commit_claim() {
    Box::pin(assert_fork_rechecks_authority(ForkAuthorityChange::Claim)).await;
}

#[tokio::test]
async fn model_guard_gate_fork_authorizes_after_restoring_the_transcript() {
    Box::pin(assert_fork_rechecks_authority(ForkAuthorityChange::Restore)).await;
}

#[tokio::test]
async fn model_guard_gate_fork_authorizes_inside_registration() {
    Box::pin(assert_fork_rechecks_authority(
        ForkAuthorityChange::Register,
    ))
    .await;
}

#[tokio::test]
async fn model_guard_gate_fork_keeps_the_native_open_and_history_on_one_snapshot() {
    let probe = Arc::new(Probe {
        fork_open_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let (rig, probe, id, route_gate) = fork_with_probe_route_gate(probe).await;
    let ctx = RequestCtx::internal();
    let original = rig.kernel.sessions.get(id).await.unwrap();
    let refreshed = NativeRef {
        id: Some("synthetic-ref-after-validation".into()),
        ..original.native
    };
    let mut events = rig.subscribe();
    let starts = probe.starts.load(Ordering::Relaxed);
    let (result, (refused, captured)) = tokio::join!(rig.kernel.sessions.fork(&ctx, id), async {
        let open = probe.fork_open_gate.as_ref().unwrap();
        tokio::time::timeout(WAIT, route_gate.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        probe
            .sink(id)
            .send(HarnessEvent::NativeRef(refreshed.clone()))
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            while let Some(delivery) = events.next().await {
                if matches!(delivery, Delivery::Event(event)
                    if matches!(&*event.body, EventBody::SessionUpserted(row) if row.id == id && row.native == refreshed))
                {
                    return;
                }
            }
            panic!("source ref was not published");
        })
        .await
        .unwrap();
        let turn = start_fork_source_turn(&rig, &probe, id).await;
        probe
            .sink(id)
            .emit(EventKind::ItemUpserted {
                item: fleet_core::event::Item {
                    created_at: None,
                    source: None,
                    id: fleet_core::ItemId::new(),
                    turn: Some(turn),
                    body: ItemBody::Message {
                        role: Role::Assistant,
                        content: vec![ContentBlock::Text {
                            text: "Current conversation.".into(),
                        }],
                    },
                    native_id: None,
                    parent: None,
                    order: None,
                    hosted_message_id: None,
                },
            })
            .await
            .unwrap();
        finish_fork_source_turn(&rig.kernel, &probe, id, turn).await;
        let captured = rig.kernel.sessions.get(id).await.unwrap().last_turn;
        rig.kernel.deps.store.flush().await.unwrap();
        route_gate.release.add_permits(1);
        tokio::time::timeout(WAIT, open.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let refused = rig.send(id, "competing send").await;
        open.release.add_permits(1);
        (refused, captured)
    });
    assert_eq!(refused.unwrap_err().code, ErrorCode::Conflict);
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    let child = result.unwrap();
    assert_eq!(
        *probe.opened_forks.lock().unwrap(),
        [(
            child.id,
            refreshed,
            fleet_harness::ResumeMode::Fork {
                at: captured.as_ref().map(|last| last.turn.to_string())
            }
        )]
    );
    assert_eq!(child.last_turn, captured);
    let history = rig
        .kernel
        .sessions
        .transcript(child.id, PageRequest::default())
        .await
        .unwrap();
    assert!(
        history
            .items
            .iter()
            .any(|item| { item.turn == captured.as_ref().map(|last| last.turn) })
    );
}

#[tokio::test]
async fn model_guard_gate_fork_refuses_a_dispatch_before_turn_started() {
    let (rig, probe, id, route_gate) = fork_with_route_gate().await;
    let entry = Arc::new(Gate::new());
    *probe.dispatch_entry.lock().unwrap() = Some(Arc::clone(&entry));
    let (accepted, promoted) = tokio::time::timeout(WAIT, async {
        tokio::join!(rig.send(id, "accepted but not announced"), async {
            entry.entered.acquire().await.unwrap().forget();
            let promoted = checkpoint_turn(&rig.kernel, id).await;
            entry.release.add_permits(1);
            promoted
        })
    })
    .await
    .unwrap();
    let turn = accepted.unwrap();
    assert_eq!(promoted, Some(turn));
    assert_eq!(rig.state(id).await, SessionState::Idle);
    route_gate.release.add_permits(1);
    let err = tokio::time::timeout(WAIT, rig.kernel.sessions.fork(&RequestCtx::internal(), id))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
    assert_fork_source_recovered_dispatch(&rig, &probe, id, turn).await;
}

#[tokio::test]
async fn model_guard_gate_fork_checkpoints_an_acp_turn_before_capability_discovery() {
    let probe = Arc::new(Probe {
        acp: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut request = rig.req(None, None);
    request.harness.kind = HarnessKind::Acp;
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap()
        .id;
    probe.fork_supported.store(true, Ordering::Relaxed);
    let turn = rig
        .send(session, "accepted but not announced")
        .await
        .unwrap();
    let checkpoint = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::forks::pending_turn(conn, session))
        .await
        .unwrap();
    assert_eq!(checkpoint, Some(turn));
}

async fn acp_latest_fork_source() -> (Rig, Arc<Probe>, SessionId, Arc<Gate>) {
    fork_with_probe_route_gate(Arc::new(Probe {
        acp: true,
        ..Probe::default()
    }))
    .await
}

#[tokio::test]
async fn acp_latest_fork_copies_a_quiet_source_at_its_latest_point() {
    let (rig, probe, source, validation) = acp_latest_fork_source().await;
    let sessions = &rig.kernel.sessions;
    let original = sessions.get(source).await.unwrap();
    validation.release.add_permits(1);
    let child = tokio::time::timeout(WAIT, sessions.fork(&RequestCtx::internal(), source))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.last_turn, original.last_turn);
    let child_id = child.id;
    let copied = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::list(conn, child_id, &fleet_store::Page::default()))
        .await
        .unwrap();
    assert_eq!(copied.rows.len(), 1);
    assert_eq!(copied.rows[0].turn, original.last_turn.unwrap().turn);
    assert!(matches!(
        &copied.rows[0].native_end,
        Some(fleet_store::NativeTurnEnd::Native { conversation: Some(boundary), .. })
            if Some(&boundary.id) == child.native.id.as_ref() && boundary.harness == child.harness
    ));
    assert_eq!(
        *probe.opened_forks.lock().unwrap(),
        [(
            child.id,
            original.native,
            fleet_harness::ResumeMode::Fork { at: None },
        )]
    );
}

#[tokio::test]
async fn acp_latest_fork_checks_unconfirmed_dispatches_only_for_the_current_conversation() {
    let (rig, probe, source, validation) = acp_latest_fork_source().await;
    let sessions = &rig.kernel.sessions;
    let store = &rig.kernel.deps.store;
    let current = sessions.get(source).await.unwrap();
    let mut outgoing = current.clone();
    outgoing.native.id = Some("synthetic-outgoing-acp-conversation".into());
    let old = TurnId::new();
    store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::UpsertSession(outgoing),
            fleet_store::WriteCmd::BeginHistory(source, Some(old)),
            fleet_store::WriteCmd::UpsertSession(current),
            fleet_store::WriteCmd::RecordUnconfirmedDispatch(source, old),
            fleet_store::WriteCmd::ConfirmHistoryExit(source, old),
            fleet_store::WriteCmd::FinishDispatchRecovery(source, old, None),
            fleet_store::WriteCmd::SettleHistory(source),
        ]))
        .await
        .unwrap();
    assert_eq!(
        sessions.detail(source).await.unwrap().dispatch_unconfirmed,
        Some(old)
    );
    let ctx = RequestCtx::internal();
    validation.release.add_permits(2);
    let child = tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
        .await
        .unwrap()
        .expect("an outgoing conversation's report does not veto a checked fork");
    assert_eq!(
        child.last_turn,
        sessions.get(source).await.unwrap().last_turn
    );
    let unresolved = TurnId::new();
    store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::BeginHistory(source, Some(unresolved)),
            fleet_store::WriteCmd::RecordUnconfirmedDispatch(source, unresolved),
            fleet_store::WriteCmd::ConfirmHistoryExit(source, unresolved),
            fleet_store::WriteCmd::FinishDispatchRecovery(source, unresolved, None),
            fleet_store::WriteCmd::SettleHistory(source),
        ]))
        .await
        .unwrap();
    let refused = tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
        .await
        .unwrap()
        .expect_err("a current-conversation report still excludes the latest fork");
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert_eq!(probe.opened_forks.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn acp_latest_fork_refuses_a_point_from_the_previous_conversation() {
    let (rig, probe, source, validation) = acp_latest_fork_source().await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    let mut handed_off = sessions.get(source).await.unwrap();
    handed_off.native.id = Some("synthetic-acp-after-handoff".into());
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(handed_off))
        .await
        .unwrap();
    validation.release.add_permits(1);
    let error = tokio::time::timeout(WAIT, sessions.fork(&RequestCtx::internal(), source))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("current native conversation"));
    assert!(probe.opened_forks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn acp_latest_fork_refuses_dispatch_before_turn_started() {
    let (rig, probe, source, validation) = acp_latest_fork_source().await;
    let _in_flight = rig.send(source, "synthetic pending turn").await.unwrap();
    validation.release.add_permits(1);
    let error = tokio::time::timeout(
        WAIT,
        rig.kernel.sessions.fork(&RequestCtx::internal(), source),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(probe.opened_forks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn acp_latest_fork_never_copies_an_unrecorded_native_tail() {
    let (rig, probe, source, validation) = acp_latest_fork_source().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let (result, ()) = tokio::join!(sessions.fork(&ctx, source), async {
        validation.wait().await;
        *probe.acp_latest_fork.lock().unwrap() = Some(TurnId::new());
        validation.release.add_permits(1);
    });
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("latest native"));
    assert!(probe.opened_forks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn acp_latest_fork_requires_the_cold_transcript_boundary_to_be_latest() {
    let (rig, probe, source, validation) = acp_latest_fork_source().await;
    let sessions = &rig.kernel.sessions;
    let previous = sessions.get(source).await.unwrap().last_turn.unwrap();
    sessions.park(source).await.unwrap();
    let later = TurnId::new();
    let ended_at = fleet_core::Timestamp(previous.ended_at.as_millis() - 1);
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::UpsertTurn(fleet_store::TurnRecord {
                session: source,
                turn: later,
                started_at: ended_at,
                ended_at: Some(ended_at),
                outcome: Some(TurnOutcome::Completed),
                token_usage: None,
                native_end: Some(fleet_store::NativeTurnEnd::Native {
                    conversation: None,
                    fork_point: Some(later.to_string()),
                }),
            }),
            fleet_store::WriteCmd::UpsertItem {
                session: source,
                item: fleet_core::event::Item {
                    created_at: None,
                    source: None,
                    id: fleet_core::ItemId::new(),
                    turn: Some(later),
                    body: ItemBody::TurnEnd(TurnOutcome::Completed),
                    order: None,
                    native_id: None,
                    parent: None,
                    hosted_message_id: None,
                },
            },
        ]))
        .await
        .unwrap();
    validation.release.add_permits(1);
    let error = tokio::time::timeout(WAIT, sessions.fork(&RequestCtx::internal(), source))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("latest native"));
    assert!(probe.opened_forks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn model_guard_gate_fork_refuses_until_turn_end_is_durable() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    probe.definite_start_refusal.store(true, Ordering::Release);
    rig.send(source, "refused start").await.unwrap_err();
    probe.definite_start_refusal.store(false, Ordering::Release);
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, None);
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    let started = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::forks::pending_dispatch(conn, source))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started.turn, turn);
    assert!(started.native_started);
    let (ending, end) = sessions.turn_end_pause().arm(source);
    let (committed, release) = sessions.turn_idle_pause().arm(source);
    probe
        .sink(source)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, ending).await.unwrap().unwrap();
    route.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
            .await
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
    end.send(()).unwrap();
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
    let child = tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.last_turn.unwrap().turn, turn);
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, None);
}

#[tokio::test]
async fn model_guard_gate_fork_invalidates_on_park_and_excludes_plain_reopen() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let (captured, release) = sessions.fork_copy_pause().arm(source);
    let (discarded, ()) = tokio::join!(sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        tokio::time::timeout(WAIT, captured).await.unwrap().unwrap();
        sessions.park(source).await.unwrap();
        drop(release);
    });
    assert_eq!(discarded.unwrap_err().code, ErrorCode::Conflict);
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
    let (captured, release) = sessions.fork_copy_pause().arm(source);
    let (child, ()) = tokio::join!(sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        tokio::time::timeout(WAIT, captured).await.unwrap().unwrap();
        let error = sessions
            .resume(&ctx, source, StopScope::Session)
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(probe.opened.lock().unwrap().len(), 1);
        release.send(()).unwrap();
    });
    let history = sessions
        .transcript(child.unwrap().id, PageRequest::default())
        .await
        .unwrap();
    assert!(history.items.iter().any(|item| matches!(
        &item.body,
        ItemBody::SessionState {
            state: SessionState::Parked,
            ..
        }
    ) && item.turn.is_none()));
}

#[tokio::test]
async fn model_guard_gate_fork_refuses_an_uncertain_dispatch_across_reopen() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    probe.ambiguous_start.store(true, Ordering::Relaxed);
    rig.send(source, "uncertain native dispatch")
        .await
        .unwrap_err();
    assert_eq!(
        tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
            .await
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    probe.confirmed_process_exit.store(true, Ordering::Release);
    sessions.park(source).await.unwrap();
    probe.ambiguous_start.store(false, Ordering::Relaxed);
    sessions
        .resume(&ctx, source, StopScope::Session)
        .await
        .unwrap();
    route.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
            .await
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(probe.opened.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn fork_checkpoint_recovers_a_dispatch_after_a_turnless_checkpoint_failure() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_turnless_checkpoint BEFORE INSERT ON session_history_pending
             WHEN NEW.turn_id IS NULL
             BEGIN SELECT RAISE(ABORT, 'synthetic turnless checkpoint failure'); END;",
        )
        .unwrap();
    let mut events = rig.subscribe();
    probe
        .sink(source)
        .emit(EventKind::ItemUpserted {
            item: fleet_core::event::Item {
                created_at: None,
                source: None,
                id: fleet_core::ItemId::new(),
                turn: None,
                body: ItemBody::Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text {
                        text: "An update outside a turn.".into(),
                    }],
                },
                native_id: None,
                parent: None,
                order: None,
                hosted_message_id: None,
            },
        })
        .await
        .unwrap();
    collect_until(&mut events, |event| event == "item:assistant").await;
    let starts = probe.starts.load(Ordering::Relaxed);
    let turn = rig
        .send(source, "not announced before restart")
        .await
        .unwrap();
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
    sqlite
        .execute_batch("DROP TRIGGER reject_turnless_checkpoint;")
        .unwrap();
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    assert_eq!(rig.state(source).await, SessionState::Idle);

    assert_fork_source_recovered_dispatch(&rig, &probe, source, turn).await;
}

#[tokio::test]
async fn fork_checkpoint_close_writes_no_turnless_marker_row() {
    assert!(
        !close_with_a_refused_turnless_marker(true).await,
        "no turnless marker row exists after the close"
    );
}

// The next send after the close succeeds when the turnless marker write fails.
#[tokio::test]
async fn fork_checkpoint_close_survives_a_failed_turnless_marker_write() {
    assert!(
        !close_with_a_refused_turnless_marker(false).await,
        "no turnless marker row records the exit"
    );
}

// Closes a session whose turnless marker insert is refused; returns whether a failed turnless marker row exists.
async fn close_with_a_refused_turnless_marker(drop_before_exit: bool) -> bool {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_turnless_marker BEFORE INSERT ON session_history_pending
             WHEN NEW.turn_id IS NULL
             BEGIN SELECT RAISE(ABORT, 'synthetic turnless marker failure'); END;",
        )
        .unwrap();
    let turn = rig.send(source, "reopen without a marker").await.unwrap();
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
    let drop_trigger = || {
        sqlite
            .execute_batch("DROP TRIGGER reject_turnless_marker;")
            .unwrap();
    };
    if drop_before_exit {
        drop_trigger();
    }
    probe.confirmed_process_exit.store(true, Ordering::Release);
    let (exited, release) = sessions.checkpoint_exit_pause().arm(source);
    probe
        .sink(source)
        .send(HarnessEvent::Exited {
            error: Some("synthetic process exit".into()),
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, exited).await.unwrap().unwrap();
    if !drop_before_exit {
        drop_trigger();
    }
    let marked: bool = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_history_pending \
                 WHERE session_id = ?1 AND turn_id IS NULL AND write_failed != 0)",
                [source.as_bytes()],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    release.send(()).unwrap();
    let next = tokio::time::timeout(WAIT, rig.send(source, "the next send"))
        .await
        .unwrap();
    assert!(next.is_ok(), "the next send after the close: {next:?}");
    marked
}

#[tokio::test]
async fn fork_checkpoint_promotes_before_the_final_guard() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let store = &rig.kernel.deps.store;
    store
        .write(fleet_store::WriteCmd::BeginHistory(source, None))
        .await
        .unwrap();
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let grant = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let allowed = Arc::clone(&grant);
    let starts = probe.starts.load(Ordering::Relaxed);
    let (checking, release) = sessions.turn_checks_pause().arm(source);
    let (send, promoted) = tokio::join!(
        sessions.send_turn_as_guarded(
            &ctx,
            source,
            TurnInput::text("check the final guard after promotion"),
            Provenance::Human,
            Some(Arc::new(move || {
                let allowed = allowed.load(Ordering::Acquire);
                Box::pin(async move {
                    if allowed {
                        Ok(())
                    } else {
                        Err(ServiceError::conflict("synthetic final refusal"))
                    }
                })
            })),
        ),
        async {
            tokio::time::timeout(WAIT, checking).await.unwrap().unwrap();
            let promoted = tokio::time::timeout(
                WAIT,
                store.read(move |conn| fleet_store::forks::pending_turn(conn, source)),
            )
            .await
            .unwrap()
            .unwrap();
            grant.store(false, Ordering::Release);
            release.send(()).unwrap();
            promoted
        },
    );
    assert!(promoted.is_some());
    assert!(
        send.unwrap_err()
            .message
            .contains("synthetic final refusal")
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
    assert_eq!(
        store
            .read(move |conn| Ok((
                fleet_store::forks::history_pending(conn, source)?,
                fleet_store::forks::pending_turn(conn, source)?,
            )))
            .await
            .unwrap(),
        (true, None),
    );
}

#[tokio::test]
async fn fork_checkpoint_keeps_the_unresolved_turn_when_a_later_send_is_refused() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let previous = TurnId::new();
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::BeginHistory(source, Some(previous)))
        .await
        .unwrap();
    let starts = probe.starts.load(Ordering::Relaxed);
    probe.definite_start_refusal.store(true, Ordering::Release);
    let refused = rig.send(source, "refused later send").await.unwrap_err();
    assert!(refused.message.contains("synthetic start refusal"));
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    probe.definite_start_refusal.store(false, Ordering::Release);
    assert_fork_source_recovered_dispatch(&rig, &probe, source, previous).await;
}

#[tokio::test]
async fn fork_checkpoint_recovers_dispatch_after_reopen_settlement_fails() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_reopen_settlement BEFORE DELETE ON session_history_pending
             WHEN OLD.turn_id IS NULL
             BEGIN SELECT RAISE(ABORT, 'synthetic rejection'); END;",
        )
        .unwrap();
    sessions
        .resume(&RequestCtx::internal(), source, StopScope::Session)
        .await
        .unwrap();
    let checkpoint = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok((
                fleet_store::forks::history_pending(conn, source)?,
                fleet_store::forks::pending_turn(conn, source)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(checkpoint, (true, None));
    let starts = probe.starts.load(Ordering::Relaxed);
    let turn = rig.send(source, "accepted before restart").await.unwrap();
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    assert_eq!(rig.state(source).await, SessionState::Idle);
    assert_fork_source_recovered_dispatch(&rig, &probe, source, turn).await;
}

#[tokio::test]
async fn fork_checkpoint_keeps_the_history_fence_after_a_confirmed_resumable_exit() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::BeginHistory(source, None))
        .await
        .unwrap();
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    probe.confirmed_process_exit.store(true, Ordering::Release);
    let (exited, release) = rig.kernel.sessions.checkpoint_exit_pause().arm(source);
    let mut events = rig.subscribe();
    probe
        .sink(source)
        .send(HarnessEvent::Exited {
            error: Some("synthetic exit".into()),
        })
        .await
        .unwrap();
    collect_until(&mut events, |event| event == "upsert:parked").await;
    tokio::time::timeout(WAIT, exited).await.unwrap().unwrap();
    let (history_pending, pending_turn, record) = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok((
                fleet_store::forks::history_pending(conn, source)?,
                fleet_store::forks::pending_turn(conn, source)?,
                fleet_store::turns::get(conn, source, turn)?,
            ))
        })
        .await
        .unwrap();
    assert!(record.unwrap().ended_at.is_some());
    assert!(history_pending);
    assert_eq!(pending_turn, None);
    assert_eq!(
        rig.kernel
            .sessions
            .detail(source)
            .await
            .unwrap()
            .dispatch_unconfirmed,
        None
    );
    release.send(()).unwrap();
}

async fn assert_fork_source_recovered_dispatch(
    rig: &Rig,
    probe: &Arc<Probe>,
    source: SessionId,
    turn: TurnId,
) {
    let restart_home = fork_crash_image(rig);
    let restarted = open_probe_checkpoint_image(restart_home.path(), probe).await;
    let row = restarted.sessions.get(source).await.unwrap();
    assert_eq!(row.state, SessionState::Parked);
    assert_ne!(row.last_turn.map(|last| last.turn), Some(turn));
    assert!(!row.interrupted.is_some_and(|record| record.mid_turn));
    let detail = restarted.sessions.detail(source).await.unwrap();
    assert_eq!(detail.dispatch_unconfirmed, Some(turn));
    assert!(
        detail
            .dispatch_blocked
            .unwrap()
            .contains("process exit not confirmed")
    );
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(turn));
    let starts = probe.starts.load(Ordering::Relaxed);
    let next = restarted
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            source,
            TurnInput::text("send after recovery"),
        )
        .await
        .unwrap();
    assert_ne!(next, turn);
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
}

async fn open_probe_checkpoint_image(home: &Path, probe: &Arc<Probe>) -> Arc<Kernel> {
    let paths = Paths::new(home);
    let instance = fleet_daemon::server::InstanceLock::acquire(&paths)
        .await
        .unwrap();
    Kernel::open_after_sweep(
        paths,
        DaemonConfig {
            limits: limits(4, 4).into(),
            vault_keys: fleet_daemon::secrets::sealed::VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        probe_registry(probe, true),
        Supervisor::new(),
        fleet_daemon::endpoints::RoutingConfig::default(),
        &fleet_proc::SweepReport {
            registry_problem: Some("fixture has no native-history exit proof".into()),
            ..fleet_proc::SweepReport::default()
        },
        &instance,
    )
    .await
    .unwrap()
}

async fn checkpoint_turn(kernel: &Kernel, source: SessionId) -> Option<TurnId> {
    kernel
        .deps
        .store
        .read(move |conn| fleet_store::forks::pending_turn(conn, source))
        .await
        .unwrap()
}

#[tokio::test]
async fn fork_checkpoint_does_not_block_crash_resume_or_send() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    let crash = fork_crash_image(&rig);
    let restarted = open_probe_checkpoint_image(crash.path(), &probe).await;
    let sessions = &restarted.sessions;
    let ctx = RequestCtx::internal();
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(turn));
    let row = sessions
        .resume(&ctx, source, StopScope::Session)
        .await
        .unwrap();
    assert_eq!(row.resumed, [source]);
    assert_eq!(
        sessions.fork(&ctx, source).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    let next = sessions
        .send_turn(&ctx, source, TurnInput::text("after restart"))
        .await
        .unwrap();
    assert_ne!(next, turn);
    finish_fork_source_turn(&restarted, &probe, source, next).await;
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(turn));
    assert_eq!(
        sessions.fork(&ctx, source).await.unwrap_err().code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn fork_checkpoint_write_failure_clears_on_its_clean_native_end() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch("CREATE TRIGGER reject_begin_history BEFORE INSERT ON session_history_pending WHEN NEW.turn_id IS NOT NULL AND NEW.write_failed = 0 BEGIN SELECT RAISE(ABORT, 'synthetic checkpoint failure'); END;").unwrap();
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
    finish_fork_source_turn(&rig.kernel, &probe, source, turn).await;
    assert!(
        !rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_pending(conn, source))
            .await
            .unwrap(),
        "a clean end clears only its own checkpoint-write failure"
    );
}

#[tokio::test]
async fn fork_checkpoint_repair_preserves_a_later_ambiguous_dispatch() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let older = TurnId::new();
    let store = &rig.kernel.deps.store;
    store
        .write(fleet_store::WriteCmd::BeginHistory(source, Some(older)))
        .await
        .unwrap();
    probe.ambiguous_start.store(true, Ordering::Release);
    let entry = Arc::new(Gate::new());
    *probe.dispatch_entry.lock().unwrap() = Some(Arc::clone(&entry));
    let (sent, later) = tokio::join!(rig.send(source, "later ambiguous dispatch"), async {
        tokio::time::timeout(WAIT, entry.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let rows = store
            .read(move |conn| fleet_store::forks::pending_dispatches(conn, source))
            .await
            .unwrap();
        entry.release.add_permits(1);
        assert_eq!(rows.len(), 2, "both dispatches have durable evidence");
        rows[1].turn
    });
    sent.unwrap_err();
    rig.kernel.sessions.park(source).await.unwrap();
    store
        .write(fleet_store::WriteCmd::ConfirmHistoryExit(source, older))
        .await
        .unwrap();
    let crash = fork_crash_image(&rig);
    let restarted = open_kernel(crash.path(), limits(4, 4), probe_registry(&probe, true)).await;
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(later));
    let ctx = RequestCtx::internal();
    route.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(WAIT, restarted.sessions.fork(&ctx, source))
            .await
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn fork_checkpoint_recovery_keeps_the_newer_visible_end() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let old = start_fork_source_turn(&rig, &probe, source).await;
    let mut row = rig.kernel.sessions.get(source).await.unwrap();
    row.state = SessionState::Parked;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    let crash = fork_crash_image(&rig);
    let restarted = open_probe_checkpoint_image(crash.path(), &probe).await;
    let current = restarted
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            source,
            TurnInput::text("newer turn"),
        )
        .await
        .unwrap();
    finish_fork_source_turn(&restarted, &probe, source, current).await;
    restarted.sessions.park(source).await.unwrap();
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(old));
    let newer = restarted
        .sessions
        .get(source)
        .await
        .unwrap()
        .last_turn
        .unwrap();
    assert_eq!(newer.turn, current);
    assert_eq!(newer.outcome, TurnOutcome::Completed);
    let store = &restarted.deps.store;
    assert_eq!(
        store
            .read(move |conn| fleet_store::turns::get(conn, source, old))
            .await
            .unwrap()
            .unwrap()
            .outcome,
        None
    );
    let proof_image = TempDir::new().unwrap();
    let snapshot = Paths::new(proof_image.path()).db;
    let sqlite = rusqlite::Connection::open(Paths::new(crash.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute("VACUUM INTO ?1", [snapshot.to_str().unwrap()])
        .unwrap();
    let recovered = Kernel::open_with_sweep(
        Paths::new(proof_image.path()),
        DaemonConfig {
            vault_keys: fleet_daemon::secrets::sealed::VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        probe_registry(&probe, true),
        Supervisor::new(),
        fleet_daemon::endpoints::RoutingConfig::default(),
        Some(&fleet_proc::SweepReport::default()),
    )
    .await
    .unwrap();
    assert_eq!(checkpoint_turn(&recovered, source).await, None);
    let old_end = recovered
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, source, old))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_end.outcome, Some(TurnOutcome::Interrupted));
    assert_eq!(old_end.native_end, Some(fleet_store::NativeTurnEnd::Local));
    assert_eq!(
        recovered.sessions.get(source).await.unwrap().last_turn,
        Some(newer)
    );
}

#[tokio::test]
async fn fork_checkpoint_clean_end_clears_a_stale_turnless_marker() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::BeginHistory(source, None))
        .await
        .unwrap();
    let crash = fork_crash_image(&rig);
    let restarted = open_kernel(crash.path(), limits(4, 4), probe_registry(&probe, true)).await;
    let next = restarted
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            source,
            TurnInput::text("clean turn"),
        )
        .await
        .unwrap();
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(next));
    assert!(restarted.deps.store.read(move |conn| {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM session_history_pending WHERE session_id = ?1 AND turn_id IS NULL)",
            [source.as_bytes()],
            |row| row.get::<_, bool>(0),
        )?)
    }).await.unwrap());
    finish_fork_source_turn(&restarted, &probe, source, next).await;
    assert!(
        !restarted
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_pending(conn, source))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn fork_checkpoint_clean_end_keeps_a_failed_turnless_write_fence() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let item_id = fleet_core::ItemId::new();
    let hex_id = item_id.as_uuid().simple().to_string().to_uppercase();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch(&format!(
        "CREATE TRIGGER fail_turnless_item BEFORE INSERT ON items WHEN hex(NEW.item_id) = '{hex_id}' \
         BEGIN SELECT RAISE(ABORT, 'synthetic item write failure'); END;"
    )).unwrap();
    let mut events = rig.subscribe();
    probe
        .sink(source)
        .emit(EventKind::ItemUpserted {
            item: fleet_core::event::Item {
                created_at: None,
                source: None,
                id: item_id,
                turn: None,
                body: ItemBody::Message {
                    role: Role::Assistant,
                    content: vec![],
                },
                native_id: None,
                parent: None,
                order: None,
                hosted_message_id: None,
            },
        })
        .await
        .unwrap();
    collect_until(&mut events, |event| event == "item:assistant").await;
    rig.kernel.sessions.park(source).await.unwrap();
    assert_eq!(
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_checkpoint(conn, source))
            .await
            .unwrap(),
        Some(None)
    );
    let crash = fork_crash_image(&rig);
    let restarted = open_kernel(crash.path(), limits(4, 4), probe_registry(&probe, true)).await;
    let ctx = RequestCtx::internal();
    let next = restarted
        .sessions
        .send_turn(&ctx, source, TurnInput::text("after a write refusal"))
        .await
        .unwrap();
    finish_fork_source_turn(&restarted, &probe, source, next).await;
    assert_eq!(
        restarted
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_checkpoint(conn, source))
            .await
            .unwrap(),
        Some(None)
    );
    assert_eq!(
        restarted
            .sessions
            .fork(&ctx, source)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn fork_checkpoint_allows_auto_resume_without_exit_proof() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    let crash = fork_crash_image(&rig);
    let restarted = open_probe_checkpoint_image(crash.path(), &probe).await;
    restarted
        .deps
        .on_restart
        .set(Some(fleet_core::model::OnRestart::AutoResume))
        .await
        .unwrap();
    let mut events = restarted
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    restarted.start_restart_recovery();
    collect_until(&mut events, |event| event == "state:idle").await;
    assert_eq!(
        restarted.sessions.get(source).await.unwrap().state,
        SessionState::Idle
    );
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(turn));
    assert_eq!(
        restarted
            .sessions
            .fork(&RequestCtx::internal(), source)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn fork_checkpoint_accepts_restart_sweep_as_exit_proof() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let old = start_fork_source_turn(&rig, &probe, source).await;
    let crash = fork_crash_image(&rig);
    let restarted = Kernel::open_with_sweep(
        Paths::new(crash.path()),
        DaemonConfig {
            vault_keys: fleet_daemon::secrets::sealed::VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        probe_registry(&probe, true),
        Supervisor::new(),
        fleet_daemon::endpoints::RoutingConfig::default(),
        Some(&fleet_proc::SweepReport::default()),
    )
    .await
    .unwrap();
    assert_eq!(checkpoint_turn(&restarted, source).await, None);
    let row = restarted.sessions.get(source).await.unwrap();
    assert_eq!(row.last_turn.unwrap().turn, old);
    assert_eq!(
        restarted
            .sessions
            .fork(&RequestCtx::internal(), source)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn fork_checkpoint_restart_uses_a_fresh_id_after_confirmed_exit() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let turn = rig
        .send(source, "crash after exit was recorded")
        .await
        .unwrap();
    probe.confirmed_process_exit.store(true, Ordering::Release);
    let (proved, release) = rig.kernel.sessions.checkpoint_proof_pause().arm(source);
    probe
        .sink(source)
        .send(HarnessEvent::Exited { error: None })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, proved).await.unwrap().unwrap();
    assert!(
        rig.kernel
            .deps
            .store
            .read(
                move |conn| Ok(fleet_store::forks::pending_dispatch(conn, source)?
                    .is_some_and(|pending| pending.turn == turn && pending.process_exited))
            )
            .await
            .unwrap()
    );
    let restart_home = fork_crash_image(&rig);
    release.send(()).unwrap();
    let restarted = open_kernel(
        restart_home.path(),
        limits(4, 4),
        probe_registry(&probe, true),
    )
    .await;
    let before = restarted.sessions.detail(source).await.unwrap();
    assert_eq!(before.dispatch_unconfirmed, Some(turn));
    assert_eq!(before.dispatch_blocked, None);
    assert!(
        restarted
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_pending(conn, source))
            .await
            .unwrap(),
        "confirmed exit leaves a turnless fence when dispatch is unconfirmed"
    );
    route.release.add_permits(2);
    let fork = tokio::time::timeout(
        WAIT,
        restarted.sessions.fork(&RequestCtx::internal(), source),
    )
    .await
    .unwrap()
    .expect_err("a recovered source with uncertain history cannot fork");
    assert_eq!(fork.code, ErrorCode::Conflict);
    let starts = probe.starts.load(Ordering::Relaxed);
    let fresh = restarted
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            source,
            TurnInput::text("new dispatch"),
        )
        .await
        .unwrap();
    assert_ne!(fresh, turn);
    assert_eq!(checkpoint_turn(&restarted, source).await, Some(fresh));
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    assert_eq!(
        restarted
            .sessions
            .detail(source)
            .await
            .unwrap()
            .dispatch_unconfirmed,
        Some(turn)
    );
}

#[tokio::test]
async fn fork_checkpoint_ambiguous_dispatch_is_unconfirmed_on_resumable_exit() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    probe.ambiguous_start.store(true, Ordering::Release);
    assert!(rig.send(source, "ambiguous dispatch").await.is_err());
    let turn = checkpoint_turn(&rig.kernel, source).await.unwrap();
    probe.confirmed_process_exit.store(true, Ordering::Release);
    let (exited, release) = sessions.checkpoint_exit_pause().arm(source);
    probe
        .sink(source)
        .send(HarnessEvent::Exited {
            error: Some("synthetic process exit".into()),
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, exited).await.unwrap().unwrap();
    let detail = sessions.detail(source).await.unwrap();
    assert_eq!(detail.session.state, SessionState::Parked);
    assert_eq!(detail.dispatch_unconfirmed, Some(turn));
    assert_ne!(detail.session.last_turn.map(|last| last.turn), Some(turn));
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, None);
    release.send(()).unwrap();
    let restart_home = fork_crash_image(&rig);
    let starts = probe.starts.load(Ordering::Relaxed);
    let restarted = open_kernel(
        restart_home.path(),
        limits(4, 4),
        probe_registry(&probe, true),
    )
    .await;
    assert_eq!(
        restarted
            .sessions
            .detail(source)
            .await
            .unwrap()
            .dispatch_unconfirmed,
        Some(turn)
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
}

#[tokio::test]
async fn fork_checkpoint_refusal_requires_readback_live_parked_and_stopped() {
    for state in [
        SessionState::Idle,
        SessionState::Parked,
        SessionState::Stopped,
    ] {
        let (rig, probe, source, _) = fork_with_route_gate().await;
        let sessions = &rig.kernel.sessions;
        let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
        sqlite.busy_timeout(WAIT).unwrap();
        sqlite.execute_batch("CREATE TRIGGER ignore_restore BEFORE DELETE ON session_history_pending WHEN OLD.turn_id IS NOT NULL BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        probe.definite_start_refusal.store(true, Ordering::Release);
        assert!(
            rig.send(source, "definitely refused")
                .await
                .unwrap_err()
                .message
                .contains("synthetic start refusal")
        );
        let refused = checkpoint_turn(&rig.kernel, source).await.unwrap();
        probe.definite_start_refusal.store(false, Ordering::Release);
        match state {
            SessionState::Parked => sessions.park(source).await.unwrap(),
            SessionState::Stopped => sessions.stop(source).await.unwrap(),
            _ => (),
        }
        let detail = sessions.detail(source).await.unwrap();
        assert_eq!(detail.session.state, state);
        assert_eq!(
            detail.dispatch_blocked.as_deref(),
            Some("checkpoint restore not confirmed")
        );
        let starts = probe.starts.load(Ordering::Relaxed);
        assert_eq!(
            sessions
                .fork(&RequestCtx::internal(), source)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(refused));
        assert_eq!(probe.starts.load(Ordering::Relaxed), starts);

        if state != SessionState::Idle {
            let restart_home = fork_crash_image(&rig);
            let restarted = open_kernel(
                restart_home.path(),
                limits(4, 4),
                probe_registry(&probe, true),
            )
            .await;
            let detail = restarted.sessions.detail(source).await.unwrap();
            assert_eq!(detail.session.state, state);
            assert_eq!(detail.dispatch_unconfirmed, Some(refused));
            assert!(
                detail
                    .dispatch_blocked
                    .unwrap()
                    .contains("process exit not confirmed")
            );
        }

        sqlite.execute_batch("DROP TRIGGER ignore_restore").unwrap();
        let fresh = rig.send(source, "send after restoration").await.unwrap();
        assert_ne!(fresh, refused);
        assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(fresh));
        assert_eq!(
            sessions.detail(source).await.unwrap().dispatch_blocked,
            None
        );
        assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    }
}

#[tokio::test]
async fn fork_checkpoint_late_restore_cannot_change_a_different_identity() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch("CREATE TRIGGER ignore_restore BEFORE DELETE ON session_history_pending WHEN OLD.turn_id IS NOT NULL BEGIN SELECT RAISE(IGNORE); END;").unwrap();
    probe.definite_start_refusal.store(true, Ordering::Release);
    rig.send(source, "refusal").await.unwrap_err();
    let refused = checkpoint_turn(&rig.kernel, source).await.unwrap();
    let current = TurnId::new();
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::BeginHistory(source, Some(current)))
        .await
        .unwrap();
    sqlite.execute_batch("DROP TRIGGER ignore_restore").unwrap();
    let starts = probe.starts.load(Ordering::Relaxed);
    probe.definite_start_refusal.store(false, Ordering::Release);
    let next = rig
        .send(source, "retry on a different checkpoint")
        .await
        .unwrap();
    assert_ne!(next, current);
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(current));
    assert!(
        !rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::turn_checkpoint(conn, source, refused))
            .await
            .unwrap()
    );
    assert!(
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::turn_checkpoint(conn, source, next))
            .await
            .unwrap()
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
}

#[tokio::test]
async fn fork_checkpoint_write_failure_survives_late_closure_with_a_local_end() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch("CREATE TRIGGER reject_dispatch_checkpoint BEFORE INSERT ON session_history_pending WHEN NEW.turn_id IS NOT NULL AND NEW.write_failed = 0 BEGIN SELECT RAISE(ABORT, 'synthetic checkpoint failure'); END;").unwrap();
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    let mut events = rig.subscribe();
    probe.unconfirmed_native_end.store(true, Ordering::Release);
    probe
        .sink(source)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Interrupted,
            usage: None,
        })
        .await
        .unwrap();
    collect_until(&mut events, |event| event == "state:idle").await;
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));

    probe.unconfirmed_native_end.store(false, Ordering::Release);
    let (closed, release) = sessions.turn_idle_pause().arm(source);
    probe
        .sink(source)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, closed).await.unwrap().unwrap();
    let (end, pending) = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok((
                fleet_store::turns::get(conn, source, turn)?
                    .unwrap()
                    .native_end,
                fleet_store::forks::turn_checkpoint(conn, source, turn)?,
            ))
        })
        .await
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(end, Some(fleet_store::NativeTurnEnd::Local));
    assert!(
        pending,
        "late closure cannot turn a local end into a durable native end"
    );
    route.release.add_permits(1);
    let refused = tokio::time::timeout(WAIT, sessions.fork(&RequestCtx::internal(), source))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert!(probe.opened_forks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fork_checkpoint_local_failure_waits_for_native_closure() {
    let (rig, probe, source, _) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::BeginHistory(source, None))
        .await
        .unwrap();
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    let mut events = rig.subscribe();
    probe.unconfirmed_native_end.store(true, Ordering::Release);
    probe
        .sink(source)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Failed {
                message: "synthetic local failure".into(),
                retryable: true,
            },
            usage: None,
        })
        .await
        .unwrap();
    collect_until(&mut events, |event| event == "state:idle").await;
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
    let failed = sessions.get(source).await.unwrap().last_turn.unwrap();
    assert_eq!(failed.turn, turn);
    assert!(matches!(failed.outcome, TurnOutcome::Failed { .. }));
    let durable = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok((
                fleet_store::sessions::get(conn, source)?.and_then(|row| row.last_turn),
                fleet_store::turns::get(conn, source, turn)?.and_then(|row| row.native_end),
            ))
        })
        .await
        .unwrap();
    assert_eq!(
        durable,
        (
            Some(failed.clone()),
            Some(fleet_store::NativeTurnEnd::Local)
        )
    );
    assert_eq!(
        sessions
            .fork(&RequestCtx::internal(), source)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    probe.unconfirmed_native_end.store(false, Ordering::Release);
    let (native_closed, release) = sessions.turn_idle_pause().arm(source);
    let final_item = fleet_core::ItemId::new();
    probe
        .sink(source)
        .emit(EventKind::ItemUpserted {
            item: fleet_core::event::Item {
                created_at: None,
                source: None,
                id: final_item,
                turn: Some(turn),
                body: ItemBody::Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text {
                        text: "A completed item from teardown.".into(),
                    }],
                },
                native_id: Some("synthetic-teardown-item".into()),
                parent: None,
                order: None,
                hosted_message_id: None,
            },
        })
        .await
        .unwrap();
    probe
        .sink(source)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, native_closed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, None);
    let stored = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::items::get(conn, source, final_item))
        .await
        .unwrap()
        .expect("the item is durable at closure");
    assert_eq!(stored.item.turn, Some(turn));
    assert_eq!(sessions.get(source).await.unwrap().last_turn, Some(failed));
    release.send(()).unwrap();
    let next = rig.send(source, "follows confirmed closure").await.unwrap();
    assert_ne!(next, turn);
    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(next));
}

#[tokio::test]
async fn fork_checkpoint_retries_settlement_then_requires_process_proof() {
    for proof in [false, true] {
        let (rig, probe, source, _) = fork_with_route_gate().await;
        let sessions = &rig.kernel.sessions;
        let turn = start_fork_source_turn(&rig, &probe, source).await;
        let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
        sqlite.busy_timeout(WAIT).unwrap();
        sqlite.execute_batch("CREATE TRIGGER reject_settlement BEFORE DELETE ON session_history_pending WHEN OLD.turn_id IS NOT NULL BEGIN SELECT RAISE(ABORT, 'synthetic rejection'); END;").unwrap();
        let (retrying, retry) = sessions.checkpoint_retry_pause().arm(source);
        let (done, idle) = sessions.turn_idle_pause().arm(source);
        probe
            .sink(source)
            .emit(EventKind::TurnEnded {
                turn,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await
            .unwrap();
        tokio::time::timeout(WAIT, retrying).await.unwrap().unwrap();
        assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
        retry.send(()).unwrap();
        tokio::time::timeout(WAIT, done).await.unwrap().unwrap();
        assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
        idle.send(()).unwrap();
        assert_eq!(
            sessions
                .fork(&RequestCtx::internal(), source)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        assert!(
            sessions
                .detail(source)
                .await
                .unwrap()
                .dispatch_blocked
                .unwrap()
                .contains("settlement not confirmed")
        );
        probe.confirmed_process_exit.store(proof, Ordering::Release);
        let (checking, proceed) = sessions.checkpoint_proof_pause().arm(source);
        tokio::time::timeout(WAIT, async {
            let (parked, ()) = tokio::join!(sessions.park(source), async {
                checking.await.unwrap();
                sqlite
                    .execute_batch("DROP TRIGGER reject_settlement")
                    .unwrap();
                proceed.send(()).unwrap();
            });
            parked.unwrap();
        })
        .await
        .unwrap();
        let detail = sessions.detail(source).await.unwrap();
        if proof {
            assert_eq!(checkpoint_turn(&rig.kernel, source).await, None);
            assert_eq!(detail.dispatch_blocked, None);
        } else {
            assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
            assert!(
                detail
                    .dispatch_blocked
                    .unwrap()
                    .contains("settlement not confirmed")
            );
            assert_eq!(
                sessions
                    .fork(&RequestCtx::internal(), source)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::Conflict
            );
        }
    }
}

#[tokio::test]
async fn fork_checkpoint_reads_back_a_settlement_committed_after_timeout() {
    async fn wait_for_queued_writes(store: &fleet_store::Store, depth: usize) {
        let deadline = std::time::Instant::now() + WAIT / 2;
        while store.stats().queue_depth < depth {
            assert!(
                std::time::Instant::now() < deadline,
                "expected {depth} queued writes"
            );
            tokio::task::yield_now().await;
        }
    }

    for (cold, fork, late_end) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let (rig, probe, source, route) = fork_with_route_gate().await;
        let sessions = &rig.kernel.sessions;
        let store = &rig.kernel.deps.store;
        let turn = start_fork_source_turn(&rig, &probe, source).await;
        let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
        sqlite.busy_timeout(WAIT).unwrap();
        let target = if late_end {
            "UPDATE ON turns WHEN NEW.ended_at IS NOT NULL"
        } else {
            "DELETE ON session_history_pending WHEN OLD.turn_id IS NOT NULL"
        };
        sqlite.execute_batch(&format!("CREATE TRIGGER reject_first_settlement BEFORE {target} BEGIN SELECT RAISE(ABORT, 'synthetic rejection'); END;")).unwrap();
        let end_outcome = || async {
            store
                .read(move |conn| fleet_store::turns::get(conn, source, turn))
                .await
                .unwrap()
                .unwrap()
                .outcome
        };
        let (retrying, retry) = sessions.checkpoint_retry_pause().arm(source);
        let (mut ended, release_end) = sessions.turn_idle_pause().arm(source);
        probe
            .sink(source)
            .emit(EventKind::TurnEnded {
                turn,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await
            .unwrap();
        tokio::time::timeout(WAIT, retrying).await.unwrap().unwrap();
        sqlite
            .execute_batch("DROP TRIGGER reject_first_settlement")
            .unwrap();

        let (entered, writing) = tokio::sync::oneshot::channel();
        let entered = std::sync::Mutex::new(Some(entered));
        let (unblock, blocked) = std::sync::mpsc::channel();
        let blocked = std::sync::Mutex::new(blocked);
        let writer_store = store.clone();
        let writer = tokio::spawn(async move {
            writer_store
                .write_if(fleet_store::WriteCmd::Batch(Vec::new()), move || {
                    entered.lock().unwrap().take().unwrap().send(()).unwrap();
                    blocked.lock().unwrap().recv_timeout(WAIT).is_ok()
                })
                .await
        });
        tokio::time::timeout(WAIT, writing).await.unwrap().unwrap();
        tokio::time::pause();
        retry.send(()).unwrap();
        wait_for_queued_writes(store, 1).await;
        tokio::time::advance(Duration::from_millis(5001)).await;
        if late_end {
            wait_for_queued_writes(store, 2).await;
        } else {
            tokio::time::timeout(WAIT, &mut ended)
                .await
                .unwrap()
                .unwrap();
        }
        tokio::time::resume();
        assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
        if late_end {
            assert_eq!(end_outcome().await, None);
        } else {
            assert!(
                sessions
                    .detail(source)
                    .await
                    .unwrap()
                    .dispatch_blocked
                    .is_some()
            );
        }
        unblock.send(()).unwrap();
        tokio::time::timeout(WAIT, writer)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        store
            .write(fleet_store::WriteCmd::Batch(Vec::new()))
            .await
            .unwrap();
        if late_end {
            tokio::time::timeout(WAIT, &mut ended)
                .await
                .unwrap()
                .unwrap();
            assert!(
                sessions
                    .detail(source)
                    .await
                    .unwrap()
                    .dispatch_blocked
                    .is_some()
            );
        }
        assert_eq!(
            checkpoint_turn(&rig.kernel, source).await,
            late_end.then_some(turn)
        );
        assert_eq!(end_outcome().await, Some(TurnOutcome::Completed));

        release_end.send(()).unwrap();
        if cold {
            tokio::time::timeout(WAIT, sessions.park(source))
                .await
                .unwrap()
                .unwrap();
        }
        if !late_end {
            assert_eq!(
                sessions.detail(source).await.unwrap().dispatch_blocked,
                None
            );
        }
        if fork {
            route.release.add_permits(1);
            tokio::time::timeout(WAIT, sessions.fork(&RequestCtx::internal(), source))
                .await
                .unwrap()
                .unwrap();
            continue;
        }
        let next = rig
            .send(source, "after the committed settlement")
            .await
            .unwrap();
        assert_ne!(next, turn);
        assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(next));
    }
}

#[tokio::test]
async fn fork_checkpoint_preserves_completion_when_the_end_write_fails() {
    for require_recovery in [false, true] {
        let (rig, probe, source, _) = fork_with_route_gate().await;
        let sessions = &rig.kernel.sessions;
        let turn = start_fork_source_turn(&rig, &probe, source).await;
        let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
        sqlite.busy_timeout(WAIT).unwrap();
        sqlite.execute_batch("CREATE TRIGGER reject_turn_end BEFORE UPDATE ON turns WHEN NEW.ended_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'synthetic end write failure'); END;").unwrap();
        let (ended, idle) = sessions.turn_idle_pause().arm(source);
        probe
            .sink(source)
            .emit(EventKind::TurnEnded {
                turn,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await
            .unwrap();
        tokio::time::timeout(WAIT, ended).await.unwrap().unwrap();
        assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
        let record = || {
            rig.kernel
                .deps
                .store
                .read(move |conn| fleet_store::turns::get(conn, source, turn))
        };
        assert_eq!(record().await.unwrap().unwrap().outcome, None);
        let (proved_exit, recover) = sessions.checkpoint_proof_pause().arm(source);
        if !require_recovery {
            sqlite
                .execute_batch("DROP TRIGGER reject_turn_end")
                .unwrap();
        }
        probe.confirmed_process_exit.store(true, Ordering::Release);
        idle.send(()).unwrap();
        let (parked, ()) = tokio::join!(sessions.park(source), async {
            tokio::time::timeout(WAIT, proved_exit)
                .await
                .unwrap()
                .unwrap();
            if require_recovery {
                assert_eq!(record().await.unwrap().unwrap().outcome, None);
                sqlite
                    .execute_batch("DROP TRIGGER reject_turn_end")
                    .unwrap();
                let image = fork_crash_image(&rig);
                let restarted =
                    open_kernel(image.path(), limits(4, 4), probe_registry(&probe, true)).await;
                let detail = restarted.sessions.detail(source).await.unwrap();
                assert_eq!(
                    detail.session.last_turn.unwrap().outcome,
                    TurnOutcome::Completed
                );
                assert!(detail.dispatch_blocked.is_some());
                assert_eq!(
                    restarted
                        .deps
                        .store
                        .read(move |conn| fleet_store::forks::history_checkpoint(conn, source))
                        .await
                        .unwrap(),
                    Some(Some(turn)),
                    "the failed native write keeps its own fence"
                );
            } else {
                assert_eq!(
                    record().await.unwrap().unwrap().outcome,
                    Some(TurnOutcome::Completed)
                );
            }
            recover.send(()).unwrap();
        });
        parked.unwrap();
        assert_eq!(
            record().await.unwrap().unwrap().outcome,
            Some(TurnOutcome::Completed)
        );
        let detail = sessions.detail(source).await.unwrap();
        assert_eq!(
            detail.session.last_turn.unwrap().outcome,
            TurnOutcome::Completed
        );
        assert_eq!(detail.dispatch_blocked.is_some(), require_recovery);
    }
}

#[tokio::test]
async fn fork_checkpoint_scheduled_supersession_respects_the_final_cutoff() {
    for after_cutoff in [false, true] {
        let (rig, probe, source, _) = fork_with_route_gate().await;
        let sessions = &rig.kernel.sessions;
        let store = &rig.kernel.deps.store;
        store
            .write(fleet_store::WriteCmd::BeginHistory(source, None))
            .await
            .unwrap();
        let starts = probe.starts.load(Ordering::Relaxed);
        let superseded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = Arc::clone(&superseded);
        let guard: fleet_daemon::reach::SendGuard = Arc::new(move || {
            let observed = Arc::clone(&observed);
            Box::pin(async move {
                if observed.load(Ordering::Acquire) {
                    Err(ServiceError::conflict("synthetic schedule superseded"))
                } else {
                    Ok(())
                }
            })
        });
        let turn = TurnId::new();
        let (dispatching, dispatch) = sessions.dispatch_pause().arm(source);
        let (writer, unblock) = if after_cutoff {
            (None, None)
        } else {
            let writer_store = store.clone();
            let (entered, writing) = tokio::sync::oneshot::channel();
            let entered = std::sync::Mutex::new(Some(entered));
            let (unblock, blocked) = std::sync::mpsc::channel();
            let blocked = std::sync::Mutex::new(blocked);
            let writer = tokio::spawn(async move {
                writer_store
                    .write_if(fleet_store::WriteCmd::Batch(Vec::new()), move || {
                        entered.lock().unwrap().take().unwrap().send(()).unwrap();
                        blocked.lock().unwrap().recv_timeout(WAIT).is_ok()
                    })
                    .await
            });
            tokio::time::timeout(WAIT, writing).await.unwrap().unwrap();
            (Some(writer), Some(unblock))
        };
        let ctx = RequestCtx::internal();
        let options = SendOptions::default();
        let (sent, ()) = tokio::join!(
            sessions.send_turn_scheduled(
                &ctx,
                source,
                TurnInput::text("scheduled retry"),
                &options,
                Provenance::System,
                turn,
                Some(guard),
            ),
            async {
                if let Some(unblock) = unblock {
                    tokio::time::timeout(WAIT, async {
                        while store.stats().queue_depth == 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
                    assert_eq!(checkpoint_turn(&rig.kernel, source).await, None);
                    superseded.store(true, Ordering::Release);
                    unblock.send(()).unwrap();
                    drop(dispatch);
                } else {
                    tokio::time::timeout(WAIT, dispatching)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(checkpoint_turn(&rig.kernel, source).await, Some(turn));
                    superseded.store(true, Ordering::Release);
                    dispatch.send(()).unwrap();
                }
            },
        );
        if let Some(writer) = writer {
            tokio::time::timeout(WAIT, writer)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        if after_cutoff {
            assert_eq!(sent.unwrap(), turn);
            assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
        } else {
            assert!(
                sent.unwrap_err()
                    .message
                    .contains("synthetic schedule superseded")
            );
            assert_eq!(checkpoint_turn(&rig.kernel, source).await, None);
            assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
        }
    }
}

#[tokio::test]
async fn a_lost_job_is_told_until_a_turn_with_the_line_completes() {
    use fleet_core::model::InterruptionCause;

    let (observer, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let probe = || {
        Arc::new(Probe {
            start_observer: Some(observer.clone()),
            ..Probe::default()
        })
    };
    let first = probe();
    let rig = rig_with(limits(4, 4), probe_registry(&first, true)).await;
    let id = rig.create(None, None).await.id;
    let data = serde_json::json!({"state": "intent", "since": 0});
    let write = fleet_store::WriteCmd::AgentJob(id, "old".into(), data);
    rig.kernel.deps.store.write(write).await.unwrap();
    let mut next = move || {
        let (turn, input) = starts.try_recv().expect("the agent has a start");
        let text = format!("{:?}", input.content);
        let lines = text
            .matches("A background command (program unknown, job old) was lost")
            .count();
        (turn, lines)
    };

    first.definite_start_refusal.store(true, Ordering::Release);
    rig.send(id, "refused").await.unwrap_err();
    assert_eq!(next().1, 1);
    first.definite_start_refusal.store(false, Ordering::Release);

    let limited = rig.send(id, "a limit stops it").await.unwrap();
    assert_eq!(next(), (limited, 1));
    let notice = fleet_core::event::Notice {
        severity: fleet_core::event::Severity::Error,
        code: "rate_limited".into(),
        message: "limit".into(),
        limit: Some(fleet_core::event::LimitNotice {
            window: "five_hour".into(),
            percent: Some(100),
            resets_at: None,
            change: None,
            kind: None,
        }),
        compaction: None,
    };
    hold_start_event(&first, id, limited).await;
    let sink = first.sink(id);
    sink.emit(EventKind::Notice { notice }).await.unwrap();
    let failed = TurnOutcome::Failed {
        message: "limit".into(),
        retryable: false,
    };
    hold_end(&first, id, limited, failed).await;
    wait::turn_ended(&rig.kernel, id, limited).await;
    let stop = rig.kernel.sessions.get(id).await.unwrap().interrupted;
    assert_eq!(stop.unwrap().cause, InterruptionCause::UsageLimit);

    let mut events = rig.subscribe();
    let crashed = rig.send(id, "a crash cuts it").await.unwrap();
    assert_eq!(next(), (crashed, 1));
    hold_start_event(&first, id, crashed).await;
    collect_until(&mut events, |label| label.starts_with("turn_started")).await;
    let image = fork_crash_image(&rig);
    let second = probe();
    let kernel = open_probe_checkpoint_image(image.path(), &second).await;
    let rig = Rig {
        kernel,
        home: image,
        cwd: rig.cwd,
    };
    for lines in [1, 0] {
        let turn = rig.send(id, "it completes").await.unwrap();
        assert_eq!(next(), (turn, lines));
        hold_start_event(&second, id, turn).await;
        hold_end(&second, id, turn, TurnOutcome::Completed).await;
        wait::turn_ended(&rig.kernel, id, turn).await;
    }
    rig.kernel.shutdown().await;
}

fn fork_crash_image(rig: &Rig) -> TempDir {
    let home = TempDir::new().unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    let target = Paths::new(home.path()).db;
    sqlite
        .execute("VACUUM INTO ?1", [target.to_str().unwrap()])
        .unwrap();
    home
}

async fn prepare_acp_fork_crash(home: &Path, source: SessionId, child: SessionId, checked: bool) {
    use fleet_core::acp_lifecycle::NativeKey;
    use fleet_store::acp_lifecycle::{OperationChange, OperationKind};
    use fleet_store::{Store, StoreConfig, WriteCmd};

    let store = Store::open(Paths::new(home).db, StoreConfig::default()).unwrap();
    let (binding, native_id) = store
        .read(move |conn| {
            let binding = fleet_store::acp_lifecycle::binding(conn, source)?.unwrap();
            let reservation = fleet_store::forks::reservation(conn, child)?.unwrap();
            Ok((binding, reservation.native.unwrap().id.unwrap()))
        })
        .await
        .unwrap();
    let attempt = fleet_core::OperationId::new();
    let mut writes = vec![
        WriteCmd::ChangeAcpOperation {
            key: binding.key.clone(),
            change: OperationChange::Begin {
                session: source,
                generation: Some(binding.generation),
                attempt,
                kind: OperationKind::Fork,
                reply_deadline: None,
            },
        },
        WriteCmd::ReserveAcpForkOpen {
            child,
            source: binding.key.clone(),
            attempt,
        },
    ];
    if checked {
        let target = NativeKey {
            namespace: binding.key.namespace.clone(),
            native_id,
        };
        writes.extend([
            WriteCmd::CheckAcpForkTarget {
                child,
                target: target.clone(),
                source: binding.key.clone(),
                attempt,
            },
            WriteCmd::RecordAcpForkCommit {
                child,
                target,
                source: binding.key,
                attempt,
            },
        ]);
    }
    store.write(WriteCmd::Batch(writes)).await.unwrap();
    store.close().await.unwrap();
}

async fn wait_for_fork_cleanup_notice(kernel: &Kernel) {
    let bus = kernel.bus();
    let mut events = bus
        .subscribe(
            SubscriptionFilter::default(),
            Some(fleet_protocol::event::Cursor {
                epoch: bus.epoch(),
                seq: 0,
            }),
        )
        .unwrap();
    collect_until(&mut events, |event| event == "notice:fork_not_registered").await;
}

#[tokio::test]
async fn model_guard_gate_fork_keeps_a_checkpoint_after_a_failed_history_write() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER fail_turn_end BEFORE UPDATE ON turns WHEN NEW.ended_at IS NOT NULL \
         BEGIN SELECT RAISE(ABORT, 'synthetic turn write failure'); END;",
        )
        .unwrap();
    finish_fork_source_turn(&rig.kernel, &probe, source, turn).await;
    sqlite.execute_batch("DROP TRIGGER fail_turn_end").unwrap();
    let checkpoint = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::forks::pending_turn(conn, source))
        .await
        .unwrap();
    assert_eq!(checkpoint, Some(turn));
    route.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
            .await
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn model_guard_gate_fork_refuses_a_steer_overlapping_turn_end() {
    let probe = Arc::new(Probe {
        steer_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    probe.steer_supported.store(true, Ordering::Relaxed);
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    let steer = probe.steer_gate.as_ref().unwrap();
    let (steered, ()) = tokio::join!(sessions.steer(source, TurnInput::text("adjust")), async {
        tokio::time::timeout(WAIT, steer.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        finish_fork_source_turn(&rig.kernel, &probe, source, turn).await;
        route.release.add_permits(1);
        assert_eq!(
            tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
                .await
                .unwrap()
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        steer.release.add_permits(1);
    });
    steered.unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, sessions.fork(&ctx, source))
            .await
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
}

/// A steer that did not go out leaves the history complete.
#[tokio::test]
async fn a_session_forks_after_a_steer_that_was_not_sent() {
    let probe = Arc::new(Probe::default());
    probe.steer_supported.store(true, Ordering::Relaxed);
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    let turn = start_fork_source_turn(&rig, &probe, source).await;
    probe.steer_refused.store(true, Ordering::Relaxed);
    let refused = sessions.steer(source, TurnInput::text("ninth")).await;
    assert!(refused.unwrap_err().not_sent);
    finish_fork_source_turn(&rig.kernel, &probe, source, turn).await;
    route.release.add_permits(1);
    let ctx = RequestCtx::internal();
    let child = sessions.fork(&ctx, source);
    let child = tokio::time::timeout(WAIT, child).await.unwrap().unwrap();
    assert_ne!(child.id, source);
}

#[tokio::test]
async fn model_guard_gate_fork_priority_survives_park_and_does_not_require_a_notice() {
    Box::pin(assert_fork_priority_survives_teardown(false)).await;
}

#[tokio::test]
async fn fork_priority_survives_stop_without_transferring_to_a_resume() {
    Box::pin(assert_fork_priority_survives_teardown(true)).await;
}

async fn assert_fork_priority_survives_teardown(stop: bool) {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let internal = RequestCtx::internal();
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;

    let (fork, ()) = tokio::join!(sessions.fork(&internal, source), async {
        let entered = tokio::time::timeout(WAIT, route.entered.acquire())
            .await
            .unwrap()
            .unwrap();
        entered.forget();
        let starts = probe.starts.load(Ordering::Relaxed);
        let refused = sessions
            .send_turn_as_guarded(
                &person,
                source,
                TurnInput::text("reserve"),
                Provenance::Human,
                Some(Arc::new(|| Box::pin(async { Ok(()) }))),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code, ErrorCode::Conflict);
        assert_eq!(
            refused.holder,
            Some(fleet_protocol::error::RetryHolder::Person)
        );
        assert_eq!(refused.retry_after_ms, Some(1_000));
        assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
        let unexpected = sessions.fork(&internal, source).await.unwrap_err();
        assert_eq!(unexpected.holder, refused.holder);
        route.release.add_permits(1);
    },);
    fork.unwrap();
    *probe.models_gate.lock().unwrap() = None;
    if stop {
        rig.kernel
            .handle(
                &person,
                RequestBody::StopSession {
                    id: source,
                    scope: StopScope::Session,
                },
            )
            .await
            .unwrap();
        assert_eq!(rig.state(source).await, SessionState::Stopped);
    } else {
        sessions.park(source).await.unwrap();
    }
    let reopen = sessions
        .resume(&internal, source, StopScope::Session)
        .await
        .unwrap_err();
    assert_eq!(
        reopen.holder,
        Some(fleet_protocol::error::RetryHolder::Person)
    );
    assert!(
        reopen
            .retry_after_ms
            .is_some_and(|delay| (1..=5_000).contains(&delay))
    );
    let refused = rig.send(source, "not the holder").await.unwrap_err();
    assert_eq!(refused.holder, reopen.holder);
    let compact = sessions
        .compact(
            source,
            CompactRequest {
                instructions: None,
                confirm: false,
                provenance: Provenance::Human,
                guard: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(compact.holder, reopen.holder);
    assert!(
        compact
            .retry_after_ms
            .is_some_and(|delay| (1..=5_000).contains(&delay))
    );
    let mut new_connection = RequestCtx::internal();
    new_connection.conn = 2;
    new_connection.caller = Caller::Person;
    sessions
        .send_turn(&new_connection, source, TurnInput::text("continue"))
        .await
        .unwrap();
}

#[tokio::test]
async fn fork_priority_cold_retry_keeps_its_claim_during_preparation() {
    Box::pin(assert_fork_priority_before_cold_open(false)).await;
}

#[tokio::test]
async fn fork_priority_stopped_retry_keeps_its_claim_during_broker_reopen() {
    Box::pin(assert_fork_priority_before_cold_open(true)).await;
}

async fn assert_fork_priority_before_cold_open(stopped: bool) {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let internal = RequestCtx::internal();
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;
    let (fork, ()) = tokio::join!(sessions.fork(&internal, source), async {
        tokio::time::timeout(WAIT, route.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let error = sessions
            .send_turn(&person, source, TurnInput::text("reserve"))
            .await
            .unwrap_err();
        assert_eq!(
            error.holder,
            Some(fleet_protocol::error::RetryHolder::Person)
        );
        route.release.add_permits(1);
    });
    fork.unwrap();
    let (preparing, release) = if stopped {
        sessions.stop(source).await.unwrap();
        assert_eq!(rig.state(source).await, SessionState::Stopped);
        rig.kernel.broker.reopen_load_pause().arm(source)
    } else {
        sessions.park(source).await.unwrap();
        sessions.cold_reopen_preparing_pause().arm(source)
    };
    let (sent, ()) = tokio::join!(
        sessions.send_turn(&person, source, TurnInput::text("retry in time")),
        async {
            tokio::time::timeout(WAIT, preparing)
                .await
                .unwrap()
                .unwrap();
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(6)).await;
            tokio::time::resume();
            let starts = probe.starts.load(Ordering::Relaxed);
            let error = tokio::time::timeout(WAIT, sessions.fork(&internal, source))
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Conflict);
            assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
            release.send(()).unwrap();
        },
    );
    sent.unwrap();
}

#[tokio::test]
async fn model_guard_gate_fork_several_holders_drain_before_a_reserved_send() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;
    let (first_captured, first_release) = sessions.fork_copy_pause().arm(source);
    let first_kernel = Arc::clone(&rig.kernel);
    let first = tokio::spawn(async move {
        first_kernel
            .sessions
            .fork(&RequestCtx::internal(), source)
            .await
    });
    route.release.add_permits(1);
    tokio::time::timeout(WAIT, first_captured)
        .await
        .unwrap()
        .unwrap();
    let (second_captured, second_release) = sessions.fork_copy_pause().arm(source);
    let second_kernel = Arc::clone(&rig.kernel);
    let second = tokio::spawn(async move {
        second_kernel
            .sessions
            .fork(&RequestCtx::internal(), source)
            .await
    });
    tokio::time::timeout(WAIT, second_captured)
        .await
        .unwrap()
        .unwrap();
    let starts = probe.starts.load(Ordering::Relaxed);
    let refused = sessions
        .send_turn(&person, source, TurnInput::text("reserve"))
        .await
        .unwrap_err();
    assert_eq!(refused.retry_after_ms, Some(1_000));
    assert_eq!(
        sessions.fork(&ctx, source).await.unwrap_err().holder,
        refused.holder
    );
    first_release.send(()).unwrap();
    tokio::time::timeout(WAIT, first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        sessions
            .send_turn(&person, source, TurnInput::text("too early"))
            .await
            .unwrap_err()
            .retry_after_ms,
        Some(1_000)
    );
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
    second_release.send(()).unwrap();
    tokio::time::timeout(WAIT, second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    sessions
        .send_turn(&person, source, TurnInput::text("continue"))
        .await
        .unwrap();
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
}

#[tokio::test]
async fn fork_provisional_life_materializes_only_on_publication() {
    let probe = Arc::new(Probe {
        fork_open_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let ctx = RequestCtx::internal();
    let (fork, (child, incarnation)) = tokio::time::timeout(WAIT, async {
        tokio::join!(Box::pin(rig.kernel.sessions.fork(&ctx, source)), async {
            route.release.add_permits(1);
            let gate = probe.fork_open_gate.as_ref().unwrap();
            gate.wait().await;
            let child = probe.opened_forks.lock().unwrap()[0].0;
            let (provisional, owner) = fork_life_rows(&rig.kernel, child).await;
            assert!(owner.is_none(), "an unpublished fork must have no owner");
            let incarnation = provisional.expect("stage the life before opening the adapter");
            assert!(rig.kernel.sessions.get(child).await.is_err());
            let starts = probe.starts.load(Ordering::Relaxed);
            assert_eq!(
                rig.send(child, "private child must not execute")
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::NotFound
            );
            assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
            gate.release.add_permits(1);
            (child, incarnation)
        })
    })
    .await
    .unwrap();
    assert_eq!(fork.unwrap().id, child);
    let (provisional, owner) = fork_life_rows(&rig.kernel, child).await;
    assert_eq!(provisional, None);
    let owner = owner.unwrap();
    assert_eq!(owner.key.incarnation, incarnation);
    assert_eq!(owner.key.life, Some(1));
    assert!(!owner.slot_held);
    let starts = probe.starts.load(Ordering::Relaxed);
    rig.send(child, "published child can execute")
        .await
        .unwrap();
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
}

async fn fork_life_rows(
    kernel: &Kernel,
    child: SessionId,
) -> (
    Option<i64>,
    Option<fleet_store::broker_delivery::OwnerSnapshot>,
) {
    kernel
        .deps
        .store
        .read(move |conn| {
            let mut query = conn.prepare_cached(
                "SELECT sequence FROM broker_delivery_owner_operations
                 WHERE fork_reservation_id = ?1 AND kind = 'provisional_fork_life'",
            )?;
            let mut rows = query.query([child.as_uuid()])?;
            let provisional = rows.next()?.map(|row| row.get(0)).transpose()?;
            assert!(rows.next()?.is_none(), "one provisional life per fork");
            Ok((
                provisional,
                fleet_store::broker_delivery::owner_snapshot(conn, child)?,
            ))
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn model_guard_gate_fork_abandons_an_open_and_closes_its_late_child() {
    Box::pin(assert_abandoned_fork_closes_late_child(true)).await;
}

#[tokio::test(start_paused = true)]
async fn fork_expires_without_caller_cancellation_and_releases_the_source() {
    let wall_deadline = std::time::Instant::now() + WAIT;
    tokio::select! {
        () = Box::pin(assert_abandoned_fork_closes_late_child(false)) => {},
        () = async {
            loop {
                tokio::task::yield_now().await;
                assert!(std::time::Instant::now() < wall_deadline, "fork did not expire at 120 seconds");
            }
        } => unreachable!(),
    }
}

async fn assert_abandoned_fork_closes_late_child(cancel: bool) {
    let probe = Arc::new(Probe {
        fork_open_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    let person = RequestCtx::internal();
    let open = probe.fork_open_gate.as_ref().unwrap();
    let mut child = None;
    let (admitted, admit) = sessions.fork_admitted_pause().arm(source);
    let fork = sessions.fork(&person, source);
    tokio::pin!(fork);
    let deadline = tokio::select! {
        biased;
        result = &mut fork => panic!("fork ended before the native gate: {result:?}"),
        deadline = async {
        let admitted_at = tokio::time::timeout(WAIT, admitted).await.unwrap().unwrap();
        admit.send(()).unwrap();
        if !cancel {
            route.wait().await;
            tokio::time::advance(Duration::from_millis(250)).await;
        }
        route.release.add_permits(1);
        tokio::time::timeout(WAIT, open.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        if cancel {
            let opened = probe.opened_forks.lock().unwrap()[0].0;
            let (provisional, owner) = fork_life_rows(&rig.kernel, opened).await;
            assert!(provisional.is_some() && owner.is_none());
            child = Some(opened);
            person.cancel.cancel();
            None
        } else {
            let still_held = admitted_at + Duration::from_millis(119_999);
            tokio::time::advance(still_held - tokio::time::Instant::now()).await;
            let starts = probe.starts.load(Ordering::Relaxed);
            let error = rig.send(source, "source is still held").await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Conflict);
            assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
            let deadline = admitted_at + Duration::from_secs(120);
            tokio::time::advance(deadline - tokio::time::Instant::now()).await;
            Some(deadline)
        }
    } => deadline,
    };
    let refused = if let Some(deadline) = deadline {
        let result = fork.await;
        assert_eq!(tokio::time::Instant::now(), deadline);
        result
    } else {
        tokio::time::timeout(WAIT, &mut fork).await.unwrap()
    };
    let error = refused.unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable);
    if !cancel {
        assert!(error.message.contains("deadline elapsed"));
        assert!(!person.cancel.is_cancelled());
    }
    let starts = probe.starts.load(Ordering::Relaxed);
    rig.send(source, "source can send").await.unwrap();
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    if let Some(deadline) = deadline {
        assert_eq!(tokio::time::Instant::now(), deadline);
        tokio::time::resume();
    }
    open.release.add_permits(1);
    tokio::time::timeout(WAIT, probe.close_observed.notified())
        .await
        .unwrap();
    assert_eq!(probe.closes.load(Ordering::Relaxed), 1);
    if let Some(child) = child {
        assert_fork_life_retired(&rig.kernel, child).await;
    }
    let rows = sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap()
        .items;
    assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), [source]);
}

async fn assert_fork_life_retired(kernel: &Kernel, child: SessionId) {
    tokio::time::timeout(WAIT, async {
        loop {
            if kernel
                .deps
                .store
                .read(move |conn| fleet_store::forks::reservation(conn, child))
                .await
                .unwrap()
                .is_none()
            {
                assert_eq!(fork_life_rows(kernel, child).await, (None, None));
                assert!(kernel.sessions.get(child).await.is_err());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fork_restart_recovers_a_child_before_its_adapter_open_returns() {
    let probe = Arc::new(Probe {
        fork_id_gate: Some(Gate::new()),
        fork_recovery_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let ctx = RequestCtx::internal();
    let original = rig.kernel.sessions.get(source).await.unwrap();
    let (fork, ()) = tokio::join!(rig.kernel.sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        let gate = probe.fork_id_gate.as_ref().unwrap();
        gate.wait().await;
        let child = probe.opened_forks.lock().unwrap()[0].0;
        let (provisional, owner) = fork_life_rows(&rig.kernel, child).await;
        assert!(provisional.is_some() && owner.is_none());
        assert_eq!(probe.opened.lock().unwrap().len(), 1);
        let crash = fork_crash_image(&rig);
        let restarted = open_kernel(crash.path(), limits(4, 4), probe_registry(&probe, true)).await;
        let recovery = probe.fork_recovery_gate.as_ref().unwrap();
        recovery.wait().await;
        assert!(restarted.sessions.get(child).await.is_err());
        assert_eq!(
            restarted.sessions.get(source).await.unwrap().native,
            original.native
        );
        assert_eq!(
            *probe.discarded_forks.lock().unwrap(),
            [format!("probe-{child}")]
        );
        recovery.release.add_permits(1);
        assert_fork_life_retired(&restarted, child).await;
        ctx.cancel.cancel();
        gate.release.add_permits(1);
    });
    assert!(fork.is_err());
}

#[tokio::test]
async fn fork_restart_preserves_unowned_acp_children_and_collision_evidence() {
    use fleet_store::WriteCmd;

    let (rig, probe, source, _) = acp_latest_fork_source().await;
    rig.kernel.sessions.park(source).await.unwrap();
    let original = rig.kernel.sessions.get(source).await.unwrap();
    let mut incumbent = original.clone();
    incumbent.id = SessionId::new();
    incumbent.native.id = Some("synthetic-incumbent".into());
    let unknown = SessionId::new();
    let rejected = SessionId::new();
    rig.kernel
        .deps
        .store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(incumbent.clone()),
            WriteCmd::ReserveFork {
                child: unknown,
                source,
                endpoint: None,
            },
            WriteCmd::ReserveFork {
                child: rejected,
                source,
                endpoint: None,
            },
            WriteCmd::RecordForkNative(rejected, incumbent.native.clone()),
        ]))
        .await
        .unwrap();
    let crash = fork_crash_image(&rig);
    let restarted = open_kernel(crash.path(), limits(4, 4), probe_registry(&probe, true)).await;
    let bus = restarted.bus();
    let mut events = bus
        .subscribe(
            SubscriptionFilter::default(),
            Some(fleet_protocol::event::Cursor {
                epoch: bus.epoch(),
                seq: 0,
            }),
        )
        .unwrap();
    for _ in 0..2 {
        collect_until(&mut events, |event| event == "notice:fork_not_registered").await;
    }
    assert!(probe.discarded_forks.lock().unwrap().is_empty());
    assert_eq!(
        restarted.sessions.get(source).await.unwrap().native,
        original.native
    );
    assert_eq!(
        restarted.sessions.get(incumbent.id).await.unwrap().native,
        incumbent.native
    );
    for (child, native) in [(unknown, None), (rejected, Some(incumbent.native))] {
        assert!(restarted.sessions.get(child).await.is_err());
        let evidence = restarted
            .deps
            .store
            .read(move |conn| fleet_store::forks::reservation(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(evidence.native, native);
        assert!(!evidence.acp_cleanup_owned);
    }
}

#[tokio::test]
async fn acp_restart_settles_the_source_of_an_unpublished_fork() {
    use fleet_store::WriteCmd;
    use fleet_store::acp_lifecycle::{self, OperationState};

    let (rig, probe, source, _) = acp_latest_fork_source().await;
    rig.kernel.sessions.park(source).await.unwrap();
    let original = rig.kernel.sessions.get(source).await.unwrap();
    let child = SessionId::new();
    let native = "synthetic-discarded-fork";
    rig.kernel
        .deps
        .store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ReserveFork {
                child,
                source,
                endpoint: None,
            },
            WriteCmd::RecordForkNative(
                child,
                NativeRef {
                    id: Some(native.into()),
                    ..Default::default()
                },
            ),
        ]))
        .await
        .unwrap();
    let abandoned = fork_crash_image(&rig);
    let owned = fork_crash_image(&rig);
    rig.kernel.shutdown().await;

    for (image, checked) in [(abandoned, false), (owned, true)] {
        prepare_acp_fork_crash(image.path(), source, child, checked).await;
        let kernel = open_kernel(image.path(), limits(4, 4), probe_registry(&probe, true)).await;
        wait_for_fork_cleanup_notice(&kernel).await;
        kernel.sessions.sweep_abandoned_acp_for_test().await;
        let (intent, reservation) = kernel
            .deps
            .store
            .read(move |conn| {
                let binding = acp_lifecycle::binding(conn, source)?.unwrap();
                Ok((
                    acp_lifecycle::operation(conn, &binding.key)?,
                    fleet_store::forks::reservation(conn, child)?,
                ))
            })
            .await
            .unwrap();
        assert!(kernel.sessions.get(child).await.is_err());
        if checked {
            assert!(
                intent.is_none(),
                "discard proof must clear the source intent"
            );
            assert!(reservation.is_none());
            assert_eq!(*probe.discarded_forks.lock().unwrap(), [native]);
            kernel
                .sessions
                .send_turn(&RequestCtx::internal(), source, TurnInput::text("resume"))
                .await
                .unwrap();
            assert_eq!(
                probe.resumes.lock().unwrap().last(),
                Some(&original.native.id)
            );
        } else {
            assert!(
                matches!(intent.unwrap().state, OperationState::Failed { settled: false, reason } if reason.contains("outcome unknown"))
            );
            assert!(reservation.is_some());
            assert!(probe.discarded_forks.lock().unwrap().is_empty());
            assert_eq!(
                kernel.sessions.get(source).await.unwrap().native,
                original.native
            );
        }
        kernel.shutdown().await;
    }
}

#[tokio::test]
async fn acp_sweep_discards_a_late_fork_receipt_after_its_waiter_times_out() {
    use fleet_core::OperationId;
    use fleet_store::{
        WriteCmd,
        acp_lifecycle::{self, OperationChange, OperationKind},
    };

    let probe = Arc::new(Probe {
        acp: true,
        fork_recovery_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, _) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    let store = &rig.kernel.deps.store;
    let binding = store
        .read(move |db| acp_lifecycle::binding(db, source))
        .await
        .unwrap()
        .unwrap();
    let child = SessionId::new();
    let attempt = OperationId::new();
    let native = "synthetic-late-owned-child";
    let mut target = binding.key.clone();
    target.native_id = native.into();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ReserveFork {
                child,
                source,
                endpoint: None,
            },
            WriteCmd::ChangeAcpOperation {
                key: binding.key.clone(),
                change: OperationChange::Begin {
                    session: source,
                    generation: Some(binding.generation),
                    attempt,
                    kind: OperationKind::Fork,
                    reply_deadline: None,
                },
            },
            WriteCmd::ReserveAcpForkOpen {
                child,
                source: binding.key.clone(),
                attempt,
            },
            WriteCmd::RecordForkNative(
                child,
                NativeRef {
                    id: Some(native.into()),
                    ..Default::default()
                },
            ),
        ]))
        .await
        .unwrap();

    let (entered, writing) = tokio::sync::oneshot::channel();
    let entered = std::sync::Mutex::new(Some(entered));
    let (unblock, blocked) = std::sync::mpsc::channel();
    let blocked = std::sync::Mutex::new(blocked);
    let writer_store = store.clone();
    let writer = tokio::spawn(async move {
        writer_store
            .write_if(WriteCmd::Batch(Vec::new()), move || {
                entered.lock().unwrap().take().unwrap().send(()).unwrap();
                blocked.lock().unwrap().recv_timeout(WAIT).is_ok()
            })
            .await
    });
    tokio::time::timeout(WAIT, writing).await.unwrap().unwrap();
    tokio::time::pause();
    let waiter = tokio::time::timeout(
        Duration::from_secs(5),
        store.write(WriteCmd::ClaimLateAcpFork {
            child,
            source: binding.key.clone(),
            attempt,
            target,
        }),
    );
    tokio::pin!(waiter);
    assert!(futures::poll!(&mut waiter).is_pending());
    assert!(
        store.stats().queue_depth >= 1,
        "claim must be queued before the waiter times out"
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(waiter.await.is_err());
    tokio::time::resume();
    unblock.send(()).unwrap();
    tokio::time::timeout(WAIT, writer)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    store.flush().await.unwrap();
    let receipt = store
        .read(move |db| fleet_store::forks::reservation(db, child))
        .await
        .unwrap()
        .unwrap();
    assert!(receipt.acp_late_cleanup);
    assert!(probe.discarded_forks.lock().unwrap().is_empty());

    let cleanup = probe.fork_recovery_gate.as_ref().unwrap();
    let sweeping = sessions.sweep_abandoned_acp_for_test();
    tokio::pin!(sweeping);
    tokio::select! {
        () = &mut sweeping => panic!("the sweep did not take the abandoned receipt"),
        entered = tokio::time::timeout(WAIT, cleanup.entered.acquire()) => entered.unwrap().unwrap().forget(),
    }
    sessions.sweep_abandoned_acp_for_test().await;
    assert_eq!(*probe.discarded_forks.lock().unwrap(), [native]);
    assert!(
        store
            .read(move |db| fleet_store::forks::reservation(db, child))
            .await
            .unwrap()
            .is_some()
    );
    cleanup.release.add_permits(1);
    sweeping.await;
    sessions.sweep_abandoned_acp_for_test().await;
    assert_eq!(*probe.discarded_forks.lock().unwrap(), [native]);
    let (receipt, source_intent) = store
        .read(move |db| {
            Ok((
                fleet_store::forks::reservation(db, child)?,
                acp_lifecycle::operation(db, &binding.key)?,
            ))
        })
        .await
        .unwrap();
    assert!(receipt.is_none() && source_intent.is_none());
    assert!(sessions.get(child).await.is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn fork_late_child_id_is_durable_after_the_attempt_returns() {
    let late = Arc::new(Gate::new());
    let probe = Arc::new(Probe {
        acp: true,
        fork_late_reply: Some(Arc::clone(&late)),
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    route.release.add_permits(1);
    assert!(
        tokio::time::timeout(
            WAIT,
            rig.kernel.sessions.fork(&RequestCtx::internal(), source)
        )
        .await
        .unwrap()
        .is_err()
    );
    let child = probe.opened_forks.lock().unwrap()[0].0;
    let reservation = || {
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::reservation(conn, child))
    };
    assert!(reservation().await.unwrap().unwrap().native.is_none());
    late.release.add_permits(1);
    late.wait().await;
    assert_eq!(
        reservation().await.unwrap().unwrap().native.unwrap().id,
        Some(format!("probe-{child}"))
    );
    assert!(rig.kernel.sessions.get(child).await.is_err());
}

#[tokio::test]
async fn codex_fork_cleanup_applies_configured_agent_env_removal() {
    use std::collections::BTreeMap;

    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
    };
    use fleet_store::WriteCmd;
    use std::os::unix::fs::PermissionsExt as _;

    const NAME: &str = "FLEET_TEST_SYNTHETIC_CODEX_CLEANUP_VAR";
    const KEY: &str = "FLEET_TEST_FAKE_CODEX_GATEWAY_KEY";
    if std::env::var_os(KEY).is_none() {
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
        let status = tokio::time::timeout(
            WAIT * 2,
            child
                .args([
                    "--exact",
                    "sessions::codex_fork_cleanup_applies_configured_agent_env_removal",
                ])
                .env(KEY, "FAKE-TEST-NOT-A-CREDENTIAL")
                .status(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(status.success());
        return;
    }
    let (rig, _, source, _) = acp_latest_fork_source().await;
    rig.kernel.sessions.park(source).await.unwrap();
    let mut row = rig.kernel.sessions.get(source).await.unwrap();
    row.harness = HarnessRef::new(HarnessKind::Codex);
    let endpoint = rig
        .kernel
        .deps
        .endpoints
        .put(EndpointProfile {
            id: fleet_core::EndpointId::new(),
            name: "synthetic-codex-cleanup-gateway".into(),
            api: EndpointApi::OpenAiResponses,
            base_url: "https://synthetic.invalid".into(),
            auth: EndpointAuth::Bearer {
                secret: SecretRef(format!("env:{KEY}").into()),
            },
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        })
        .await
        .unwrap()
        .profile
        .id;
    row.native_sign_in = Some(false);
    let child = SessionId::new();
    rig.kernel
        .deps
        .store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(row),
            WriteCmd::ReserveFork {
                child,
                source,
                endpoint: Some(endpoint),
            },
            WriteCmd::RecordForkNative(
                child,
                NativeRef {
                    id: Some("synthetic-codex-child".into()),
                    ..NativeRef::default()
                },
            ),
        ]))
        .await
        .unwrap();
    let crash = fork_crash_image(&rig);
    let binary = crash.path().join("mock-codex");
    let report = crash.path().join("cleanup-env-state");
    std::fs::write(&binary, r#"#!/bin/sh
        while IFS= read -r line; do
            id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+).*/\1/p')
            case "$line" in
                *'"initialize"'*) printf '{"id":%s,"result":{"userAgent":"mock/1","codexHome":"/synthetic"}}\n' "$id" ;;
                *'"thread/archive"'*'synthetic-codex-child'*)
                    if [ "${FLEET_TEST_SYNTHETIC_CODEX_CLEANUP_VAR+x}${FLEET_TEST_FAKE_CODEX_GATEWAY_KEY+x}" != '' ]; then
                        printf present > "$FLEET_TEST_REPORT"
                    else
                        printf absent > "$FLEET_TEST_REPORT"
                    fi
                    printf '{"id":%s,"error":{"code":-32602,"message":"already archived"}}\n' "$id" ;;
            esac
        done
    "#).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
    let driver = fleet_harness_codex::CodexDriver::new(fleet_harness_codex::CodexConfig {
        binary,
        extra_env: vec![
            (NAME.into(), Some("synthetic-only".into())),
            (KEY.into(), Some("FAKE-TEST-NOT-A-CREDENTIAL".into())),
            (
                "FLEET_TEST_REPORT".into(),
                Some(report.to_str().unwrap().into()),
            ),
        ],
        ..Default::default()
    });
    let restarted = fleet_daemon::test_support::open(
        Paths::new(crash.path()),
        DaemonConfig {
            agent_env: vec![(NAME.into(), None)],
            ..Default::default()
        },
        DriverRegistry::new().with(Arc::new(driver)),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let bus = restarted.bus();
    let mut events = bus
        .subscribe(
            SubscriptionFilter::default(),
            Some(fleet_protocol::event::Cursor {
                epoch: bus.epoch(),
                seq: 0,
            }),
        )
        .unwrap();
    collect_until(&mut events, |event| event == "notice:fork_not_registered").await;
    assert_eq!(std::fs::read_to_string(report).unwrap(), "absent");
    assert!(
        restarted
            .deps
            .store
            .read(move |conn| fleet_store::forks::reservation(conn, child))
            .await
            .unwrap()
            .is_none()
    );
    restarted.shutdown().await;
}

#[tokio::test]
async fn fork_route_permit_follows_the_cancelled_native_open() {
    let probe = Arc::new(Probe {
        acp: true,
        fork_open_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, validation) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    assert_ne!(
        sessions.get(source).await.unwrap().native_sign_in,
        Some(true)
    );

    let ctx = RequestCtx::internal();
    let opened = probe.fork_open_gate.as_ref().unwrap();
    let (fork, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(sessions.fork(&ctx, source), async {
            validation.wait().await;
            validation.release.add_permits(1);
            opened.wait().await;
            ctx.cancel.cancel();
        })
    })
    .await
    .unwrap();
    assert_eq!(fork.unwrap_err().code, ErrorCode::Unavailable);

    let (waiting, release) = sessions.lineage_route_wait_pause().arm(source);
    let change = sessions.update_endpoint(source, None);
    tokio::pin!(change);
    tokio::select! {
        _ = &mut change => panic!("the route edit finished while the fork was still opening"),
        reached = tokio::time::timeout(WAIT, waiting) => reached.unwrap().unwrap(),
    }
    opened.release.add_permits(1);
    release.send(()).unwrap();
    let updated = tokio::time::timeout(WAIT, change).await.unwrap().unwrap();
    assert_eq!(updated.native_sign_in, Some(true));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn fork_restart_uses_the_prepared_route_after_a_cold_source_edit() {
    use std::collections::BTreeMap;

    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
    };

    let probe = Arc::new(Probe {
        acp: true,
        fork_id_gate: Some(Gate::new()),
        fork_recovery_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, validation) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    let profile = |name: &str| EndpointProfile {
        id: fleet_core::EndpointId::new(),
        name: name.into(),
        api: EndpointApi::Anthropic,
        base_url: "https://synthetic.invalid".into(),
        auth: EndpointAuth::None,
        headers: BTreeMap::new(),
        model_map: BTreeMap::new(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Direct,
    };
    let endpoints = &rig.kernel.deps.endpoints;
    let prepared = endpoints
        .put(profile("prepared-route"))
        .await
        .unwrap()
        .profile
        .id;
    let edited = endpoints
        .put(profile("edited-route"))
        .await
        .unwrap()
        .profile
        .id;
    sessions
        .update_endpoint(source, Some(prepared))
        .await
        .unwrap();

    let ctx = RequestCtx::internal();
    let (fork, recovered_route) = tokio::join!(sessions.fork(&ctx, source), async {
        validation.wait().await;
        tokio::time::timeout(WAIT, sessions.update_endpoint(source, Some(edited)))
            .await
            .expect("the route edit can finish during validation")
            .unwrap();
        validation.release.add_permits(1);
        let opened = probe.fork_id_gate.as_ref().unwrap();
        opened.wait().await;
        assert_eq!(
            probe.opened_fork_route.lock().unwrap().as_deref(),
            Some("prepared-route")
        );
        let child = probe.opened_forks.lock().unwrap()[0].0;
        let unowned = fork_crash_image(&rig);
        prepare_acp_fork_crash(unowned.path(), source, child, false).await;
        let unowned_probe = Arc::new(Probe {
            acp: true,
            ..Probe::default()
        });
        let unowned_kernel = open_kernel(
            unowned.path(),
            limits(4, 4),
            probe_registry(&unowned_probe, true),
        )
        .await;
        wait_for_fork_cleanup_notice(&unowned_kernel).await;
        assert_eq!(*unowned_probe.discarded_fork_route.lock().unwrap(), None);
        assert!(
            unowned_kernel
                .deps
                .store
                .read(move |conn| fleet_store::forks::reservation(conn, child))
                .await
                .unwrap()
                .is_some()
        );
        unowned_kernel.shutdown().await;
        let crash = fork_crash_image(&rig);
        prepare_acp_fork_crash(crash.path(), source, child, true).await;
        let restarted = open_kernel(crash.path(), limits(4, 4), probe_registry(&probe, true)).await;
        let recovery = probe.fork_recovery_gate.as_ref().unwrap();
        recovery.wait().await;
        let recovered_route = probe.discarded_fork_route.lock().unwrap().clone();
        assert!(restarted.sessions.get(child).await.is_err());
        assert_eq!(
            restarted.sessions.get(source).await.unwrap().endpoint,
            Some(edited)
        );
        recovery.release.add_permits(1);
        wait_for_fork_cleanup_notice(&restarted).await;
        restarted.shutdown().await;
        ctx.cancel.cancel();
        opened.release.add_permits(1);
        recovered_route
    });
    assert!(fork.is_err());
    assert_eq!(recovered_route.as_deref(), Some("prepared-route"));
}

#[tokio::test]
async fn acp_restart_fork_cleanup_does_not_inherit_gateway_source() {
    use std::collections::BTreeMap;

    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
    };
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig, EndpointEnvMapping};

    const KEY: &str = "FLEET_TEST_FAKE_ACP_GATEWAY_KEY";
    if std::env::var_os(KEY).is_none() {
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
        let status = tokio::time::timeout(
            WAIT * 2,
            child
                .args([
                    "--exact",
                    "sessions::acp_restart_fork_cleanup_does_not_inherit_gateway_source",
                ])
                .env(KEY, "FAKE-TEST-NOT-A-CREDENTIAL")
                .status(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(status.success());
        return;
    }

    let probe = Arc::new(Probe {
        acp: true,
        ..Probe::default()
    });
    let (rig, _, source, _) = fork_with_probe_route_gate(probe).await;
    let endpoint = rig
        .kernel
        .deps
        .endpoints
        .put(EndpointProfile {
            id: fleet_core::EndpointId::new(),
            name: "synthetic-cleanup-gateway".into(),
            api: EndpointApi::Anthropic,
            base_url: "https://synthetic.invalid".into(),
            auth: EndpointAuth::Bearer {
                secret: SecretRef(format!("env:{KEY}").into()),
            },
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        })
        .await
        .unwrap()
        .profile
        .id;
    rig.kernel.sessions.park(source).await.unwrap();
    rig.kernel
        .sessions
        .update_endpoint(source, Some(endpoint))
        .await
        .unwrap();
    let child = SessionId::new();
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::ReserveFork {
                child,
                source,
                endpoint: Some(endpoint),
            },
            fleet_store::WriteCmd::RecordForkNative(
                child,
                NativeRef {
                    id: Some("synthetic-unpublished-acp-child".into()),
                    ..NativeRef::default()
                },
            ),
        ]))
        .await
        .unwrap();
    let agent = rig
        .kernel
        .sessions
        .get(source)
        .await
        .unwrap()
        .harness
        .agent
        .unwrap();
    let fixture = r#"
        printf launched > "$1"
        while IFS= read -r line; do
            id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+|"[^"]+").*/\1/p')
            case "$line" in
                *'"initialize"'*)
                    printf initializing > "$1"
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"close":{}}}}}\n' "$id" ;;
                *'"session/close"'*'synthetic-unpublished-acp-child'*)
                    if [ "${FLEET_TEST_FAKE_ACP_GATEWAY_KEY+x}" = x ]; then
                        printf present > "$1"
                    else
                        printf absent > "$1"
                    fi
                    printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
                    exit 0 ;;
            esac
        done
    "#;
    for checked in [false, true] {
        let crash = fork_crash_image(&rig);
        prepare_acp_fork_crash(crash.path(), source, child, checked).await;
        let report = crash.path().join("cleanup-env-state");
        let acp = AcpAgentConfig::new(agent.clone(), "/bin/sh")
            .args(["-c", fixture, "synthetic-acp", report.to_str().unwrap()])
            .inherit_env([KEY])
            .endpoint_mapping(EndpointEnvMapping::Vars {
                base_url: Some("MOCK_BASE_URL".into()),
                bearer: Some("MOCK_ROUTE_TOKEN".into()),
                api_key: None,
            });
        let mut config = AcpDriverConfig::new().agent(acp);
        config.init_timeout = Duration::from_secs(5);
        let kernel = open_kernel(
            crash.path(),
            limits(4, 4),
            DriverRegistry::new().with(Arc::new(AcpDriver::new(config))),
        )
        .await;
        wait_for_fork_cleanup_notice(&kernel).await;
        let reservation = kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::reservation(conn, child))
            .await
            .unwrap();
        if checked {
            assert_eq!(std::fs::read_to_string(report).unwrap(), "absent");
            assert!(reservation.is_none());
        } else {
            assert!(!report.exists());
            assert!(reservation.is_some());
        }
        kernel.shutdown().await;
    }
}

#[tokio::test]
async fn fork_native_recording_survives_the_open_deadline_with_a_full_writer_queue() {
    let probe = Arc::new(Probe {
        fork_reply_gate: Some(Gate::new()),
        fork_id_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    let store = &rig.kernel.deps.store;
    let ctx = RequestCtx::internal();
    let reply = probe.fork_reply_gate.as_ref().unwrap();
    let (fork, ()) = tokio::join!(sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        tokio::time::timeout(WAIT, reply.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();

        let (writer_entered, writing) = tokio::sync::oneshot::channel();
        let writer_entered = std::sync::Mutex::new(Some(writer_entered));
        let (unblock, blocked) = std::sync::mpsc::channel();
        let blocked = std::sync::Mutex::new(blocked);
        let writer_store = store.clone();
        let writer = tokio::spawn(async move {
            writer_store
                .write_if(fleet_store::WriteCmd::Batch(Vec::new()), move || {
                    writer_entered
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .send(())
                        .unwrap();
                    blocked.lock().unwrap().recv_timeout(WAIT).is_ok()
                })
                .await
        });
        tokio::time::timeout(WAIT, writing).await.unwrap().unwrap();
        for _ in 0..store.stats().queue_capacity {
            store
                .try_write_nowait(fleet_store::WriteCmd::Batch(Vec::new()))
                .unwrap();
        }
        assert!(matches!(
            store.try_write_nowait(fleet_store::WriteCmd::Batch(Vec::new())),
            Err(fleet_store::StoreError::Full)
        ));
        reply.release.add_permits(1);
        tokio::time::timeout(WAIT, probe.fork_record_pending.notified())
            .await
            .unwrap();

        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(151)).await;
        tokio::time::resume();
        unblock.send(()).unwrap();
        tokio::time::timeout(WAIT, writer)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    });
    assert_eq!(fork.unwrap_err().code, ErrorCode::Unavailable);
    let recorded = probe.fork_id_gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, recorded.entered.acquire())
        .await
        .expect("the adapter finishes recording the child after the queue drains")
        .unwrap()
        .forget();
    let child = probe.opened_forks.lock().unwrap()[0].0;
    let pending = store
        .read(move |conn| fleet_store::forks::reservation(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.native.unwrap().id, Some(format!("probe-{child}")));
    assert!(sessions.get(child).await.is_err());
    recorded.release.add_permits(1);
    tokio::time::timeout(WAIT, probe.close_observed.notified())
        .await
        .unwrap();
}

#[tokio::test]
async fn model_guard_gate_fork_cancellation_before_commit_discards_the_child() {
    use fleet_store::forks::CommitStage;

    let probe = Arc::new(Probe {
        fork_recovery_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let (entered, release) = sessions.pause_fork_commit(source, CommitStage::BeforeClaim);
    let fork = sessions.fork(&ctx, source);
    tokio::pin!(fork);
    let confirm = async {
        route.release.add_permits(1);
        let fence = tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        ctx.cancel.cancel();
        tokio::time::timeout(WAIT, fence.wait_aborted())
            .await
            .unwrap();
        release.send(()).unwrap();
        let archive = probe.fork_recovery_gate.as_ref().unwrap();
        archive.wait().await;
        let child = probe.opened_forks.lock().unwrap()[0].0;
        assert!(
            rig.kernel
                .deps
                .store
                .read(move |conn| fleet_store::forks::reservation(conn, child))
                .await
                .unwrap()
                .is_some()
        );
        archive.release.add_permits(1);
    };
    tokio::select! {
        () = confirm => (),
        _ = &mut fork => panic!("close returned before archive confirmation"),
    }
    let fork = tokio::time::timeout(WAIT, fork).await.unwrap();
    assert_eq!(fork.unwrap_err().code, ErrorCode::Conflict);
    assert_eq!(probe.closes.load(Ordering::Relaxed), 1);
    assert!(
        rig.kernel
            .deps
            .store
            .read(fleet_store::forks::reservations)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn claude_fork_launch_refusal_clears_the_reservation() {
    let probe = Arc::new(Probe {
        claude: true,
        fork_open_gate: Some(Gate::new()),
        fork_launch_refusal: true,
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let ctx = RequestCtx::internal();
    let (result, child) = tokio::join!(rig.kernel.sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        let gate = probe.fork_open_gate.as_ref().unwrap();
        gate.wait().await;
        let child = probe.opened_forks.lock().unwrap()[0].0;
        assert!(
            rig.kernel
                .deps
                .store
                .read(move |conn| fleet_store::forks::reservation(conn, child))
                .await
                .unwrap()
                .unwrap()
                .native
                .is_some()
        );
        gate.release.add_permits(1);
        child
    });
    assert!(result.unwrap_err().message.contains("launch refused"));
    assert!(
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::reservation(conn, child))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(probe.closes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn claude_fork_reservation_requires_confirmed_reap_after_close() {
    use fleet_store::forks::CommitStage;

    let probe = Arc::new(Probe {
        claude: true,
        fork_reap_gate: Some(Gate::new()),
        ..Probe::default()
    });
    let (rig, probe, source, route) = fork_with_probe_route_gate(probe).await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch("CREATE TRIGGER defer_fork_delete BEFORE DELETE ON session_forks BEGIN SELECT RAISE(ABORT, 'synthetic cleanup write failure'); END;").unwrap();
    let (entered, release) = sessions.pause_fork_commit(source, CommitStage::BeforeClaim);
    let fork = sessions.fork(&ctx, source);
    tokio::pin!(fork);
    let prove_reap = async {
        route.release.add_permits(1);
        let fence = tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        ctx.cancel.cancel();
        tokio::time::timeout(WAIT, fence.wait_aborted())
            .await
            .unwrap();
        release.send(()).unwrap();
        let reap = probe.fork_reap_gate.as_ref().unwrap();
        reap.wait().await;
        assert_eq!(probe.closes.load(Ordering::Relaxed), 1);
        let child = probe.opened_forks.lock().unwrap()[0].0;
        let reservation = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::reservation(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert!(!reservation.reap_confirmed);
        reap.release.add_permits(1);
        child
    };
    let child = tokio::select! {
        child = prove_reap => child,
        _ = &mut fork => panic!("close was treated as the last cleanup step"),
    };
    assert!(tokio::time::timeout(WAIT, fork).await.unwrap().is_err());
    let reservation = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::forks::reservation(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert!(reservation.reap_confirmed);
    sqlite
        .execute_batch("DROP TRIGGER defer_fork_delete;")
        .unwrap();

    let image = fork_crash_image(&rig);
    let restarted = open_kernel(image.path(), limits(4, 4), probe_registry(&probe, true)).await;
    let bus = restarted.bus();
    let mut events = bus
        .subscribe(
            SubscriptionFilter::default(),
            Some(fleet_protocol::event::Cursor {
                epoch: bus.epoch(),
                seq: 0,
            }),
        )
        .unwrap();
    collect_until(&mut events, |event| event == "notice:fork_not_registered").await;
    assert!(
        restarted
            .deps
            .store
            .read(move |conn| fleet_store::forks::reservation(conn, child))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn model_guard_gate_fork_cancellation_after_commit_claim_registers_the_child() {
    use fleet_store::forks::CommitStage;

    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let (entered, release) = sessions.pause_fork_commit(source, CommitStage::AfterClaim);
    let (fork, ()) = tokio::join!(sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        let fence = tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        ctx.cancel.cancel();
        assert!(!fence.abort());
        release.send(()).unwrap();
    });
    let child = fork.unwrap();
    assert_eq!(
        sessions.get(child.id).await.unwrap().state,
        SessionState::Idle
    );
    assert_eq!(probe.closes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn model_guard_gate_fork_reads_the_receipt_when_acknowledgement_is_lost() {
    use fleet_store::forks::CommitStage;

    let (rig, _, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let mut events = rig.subscribe();
    let (entered, release) = sessions.pause_fork_commit(source, CommitStage::LoseAcknowledgement);
    let (fork, ()) = tokio::join!(sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        let fence = tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        assert!(fence.finished());
        release.send(()).unwrap();
    });
    let refused = fork.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Unavailable);
    assert!(refused.message.contains("fork commit unconfirmed"));
    collect_until(&mut events, |event| event == "notice:fork_registered").await;
    assert!(
        !sessions
            .detail(source)
            .await
            .unwrap()
            .fork_commit_unconfirmed
    );
    assert_eq!(
        sessions
            .list(SessionFilter::default(), PageRequest::default())
            .await
            .unwrap()
            .items
            .len(),
        2
    );
}

#[tokio::test]
async fn model_guard_gate_fork_claim_finishing_after_drain_never_registers() {
    use fleet_store::forks::CommitStage;

    let (rig, probe, source, route) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let mut events = rig.subscribe();
    let ctx = RequestCtx::internal();
    let original = sessions.get(source).await.unwrap();
    let history = rig.items(source).await;
    let (entered, release) = sessions.pause_fork_commit(source, CommitStage::AfterClaim);
    let (fork, fence) = tokio::join!(sessions.fork(&ctx, source), async {
        route.release.add_permits(1);
        let fence = tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        tokio::time::pause();
        ctx.cancel.cancel();
        fence
    });
    let refused = fork.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Unavailable);
    assert!(refused.message.contains("fork commit unconfirmed"));
    assert!(
        sessions
            .detail(source)
            .await
            .unwrap()
            .fork_commit_unconfirmed
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    collect_until(&mut events, |event| event == "notice:fork_not_registered").await;
    assert!(
        !sessions
            .detail(source)
            .await
            .unwrap()
            .fork_commit_unconfirmed
    );
    assert!(!fence.finished());
    release.send(()).unwrap();
    tokio::time::resume();
    tokio::time::timeout(WAIT, probe.close_observed.notified())
        .await
        .unwrap();
    rig.kernel.deps.store.flush().await.unwrap();
    assert!(fence.finished());
    let current = sessions.get(source).await.unwrap();
    assert_eq!(current.native, original.native);
    assert_eq!(current.last_turn, original.last_turn);
    assert_eq!(rig.items(source).await, history);
    assert_eq!(
        sessions
            .list(SessionFilter::default(), PageRequest::default())
            .await
            .unwrap()
            .items
            .len(),
        1
    );
}

#[tokio::test]
async fn model_guard_gate_fork_restart_discards_an_unpublished_copy_and_known_native_child() {
    use fleet_store::WriteCmd;

    let (rig, _, source, _) = fork_with_probe_route_gate(Arc::new(Probe {
        codex: true,
        ..Probe::default()
    }))
    .await;
    let child = SessionId::new();
    let original = rig.kernel.sessions.get(source).await.unwrap();
    assert_eq!(original.state, SessionState::Idle);
    let native = NativeRef {
        id: Some("synthetic-unpublished-child".into()),
        ..NativeRef::default()
    };
    let copy = rig
        .kernel
        .deps
        .store
        .prepare_transcript_copy(
            source,
            child,
            Some(original.last_turn.as_ref().unwrap().turn),
            None,
        )
        .await
        .unwrap();
    rig.kernel
        .deps
        .store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ReserveFork {
                child,
                source,
                endpoint: original.endpoint,
            },
            WriteCmd::RecordForkNative(child, native.clone()),
            copy,
            WriteCmd::RecordForkCommit(child),
        ]))
        .await
        .unwrap();
    let image = fork_crash_image(&rig);
    rig.kernel.shutdown().await;
    let refusing = Arc::new(Probe {
        codex: true,
        refuse_env_binding: true,
        ..Probe::default()
    });
    let paths = Paths::new(image.path());
    let error = fleet_daemon::test_support::open(
        paths.clone(),
        DaemonConfig::default(),
        probe_registry(&refusing, true),
        Supervisor::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("synthetic binding refusal"));
    {
        let db = rusqlite::Connection::open(&paths.db).unwrap();
        let stored = fleet_store::sessions::get(&db, source).unwrap().unwrap();
        assert_eq!(
            stored.state,
            SessionState::Idle,
            "recovery changed the live row"
        );
        assert_eq!(stored, original);
        let reservation = fleet_store::forks::reservation(&db, child)
            .unwrap()
            .unwrap();
        assert_eq!(reservation.source, original);
        assert_eq!(reservation.native, Some(native));
        assert!(!reservation.reap_confirmed);
        assert!(fleet_store::forks::committed(&db, child).unwrap());
    }
    assert!(refusing.discarded_forks.lock().unwrap().is_empty());

    let probe = Arc::new(Probe {
        codex: true,
        fork_recovery_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let kernel = open_kernel(image.path(), limits(4, 4), probe_registry(&probe, true)).await;
    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let gate = probe.fork_recovery_gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_eq!(
        &*probe.discarded_forks.lock().unwrap(),
        &["synthetic-unpublished-child"]
    );
    assert!(kernel.sessions.get(child).await.is_err());
    assert!(
        !kernel
            .sessions
            .detail(source)
            .await
            .unwrap()
            .fork_commit_unconfirmed
    );
    gate.release.add_permits(1);
    collect_until(&mut events, |event| event == "notice:fork_not_registered").await;
    assert!(
        kernel
            .deps
            .store
            .read(fleet_store::forks::reservations)
            .await
            .unwrap()
            .is_empty()
    );
    let recovered = kernel.sessions.get(source).await.unwrap();
    assert_eq!(recovered.native, original.native);
    assert_eq!(recovered.last_turn, original.last_turn);
}

enum ForkAuthorityChange {
    Route,
    Copy,
    WriteWait,
    CopyWriteWait,
    Claim,
    Open,
    Restore,
    Register,
}

async fn assert_fork_rechecks_authority(change: ForkAuthorityChange) {
    use fleet_daemon::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};

    let claim = matches!(change, ForkAuthorityChange::Claim);
    let copy_write_wait = matches!(change, ForkAuthorityChange::CopyWriteWait) || claim;
    let pause_open = matches!(change, ForkAuthorityChange::Open);
    let register = matches!(change, ForkAuthorityChange::Register);
    let restore = matches!(change, ForkAuthorityChange::Restore) || register;
    let after_open = pause_open || copy_write_wait || restore;
    let probe = Arc::new(Probe {
        fork_open_gate: pause_open.then(Gate::new),
        fork_close_gate: copy_write_wait.then(Gate::new),
        ..Probe::default()
    });
    let (rig, probe, id, route_gate) = fork_with_probe_route_gate(probe).await;
    let pid = std::process::id();
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    let identity = ProcessIdentity { pid, start_time };
    let credentials = &rig.kernel.deps.credentials;
    let _binding = credentials.bind_process(pid, start_time, id, PermissionMode::Ask);
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Session(SessionCaller {
        session: Some(id),
        harness: Some(identity),
        evidence: Evidence::Tree,
    });
    let copy_pause = matches!(change, ForkAuthorityChange::Copy)
        .then(|| rig.kernel.sessions.fork_copy_pause().arm(id));
    let write_pause = matches!(change, ForkAuthorityChange::WriteWait)
        .then(|| rig.kernel.sessions.fork_write_pause().arm(id));
    let copy_write = copy_write_wait.then(|| {
        use fleet_store::forks::CommitStage;
        rig.kernel.sessions.pause_fork_commit(
            id,
            if claim {
                CommitStage::BeforeClaim
            } else {
                CommitStage::BeforeFinalAuthorityCheck
            },
        )
    });
    let restore_pause = restore.then(|| rig.kernel.sessions.fork_restore_pause().arm(id));
    let (result, ()) = tokio::join!(
        rig.kernel.handle(&ctx, RequestBody::ForkSession { id }),
        async {
            if let Some((entered, release)) = restore_pause {
                route_gate.release.add_permits(1);
                tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
                let child = probe.opened_forks.lock().unwrap()[0].0;
                assert!(rig.kernel.deps.store.fork_committed(child).await.unwrap());
                if register {
                    let (writing, resume) = rig.kernel.sessions.pause_fork_commit(
                        id,
                        fleet_store::forks::CommitStage::BeforeFinalAuthorityCheck,
                    );
                    release.send(()).unwrap();
                    tokio::time::timeout(WAIT, writing).await.unwrap().unwrap();
                    credentials.lower_floor(identity, PermissionMode::Plan);
                    resume.send(()).unwrap();
                    return;
                }
                credentials.lower_floor(identity, PermissionMode::Plan);
                release.send(()).unwrap();
                return;
            }
            if let Some((entered, release)) = copy_write {
                route_gate.release.add_permits(1);
                tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
                let child = probe.opened_forks.lock().unwrap()[0].0;
                credentials.lower_floor(identity, PermissionMode::Plan);
                release.send(()).unwrap();
                let close = probe.fork_close_gate.as_ref().unwrap();
                rig.kernel.deps.store.flush().await.unwrap();
                rig.kernel
                    .deps
                    .store
                    .read(move |conn| {
                        assert!(!fleet_store::forks::committed(conn, child)?);
                        assert!(fleet_store::sessions::get(conn, child)?.is_none());
                        assert!(!fleet_store::turns::any(conn, child)?);
                        assert_eq!(
                            fleet_store::items::page(conn, child, &fleet_store::Page::default())?
                                .rows
                                .len(),
                            0
                        );
                        assert!(fleet_store::forks::reservation(conn, child)?.is_some());
                        Ok(())
                    })
                    .await
                    .unwrap();
                close.release.add_permits(1);
                return;
            }
            if let Some((entered, release)) = write_pause {
                use fleet_store::{StoreError, WriteCmd};
                let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
                sqlite.execute_batch("BEGIN IMMEDIATE").unwrap();
                let store = &rig.kernel.deps.store;
                store
                    .write_nowait(WriteCmd::SetSessionEventSeq {
                        session: id,
                        seq: 0,
                    })
                    .await
                    .unwrap();
                wait_for("writer waiting for transaction", || async {
                    (store.stats().queue_depth == 0).then_some(())
                })
                .await;
                loop {
                    match store.try_write_nowait(WriteCmd::SetSessionEventSeq {
                        session: id,
                        seq: 0,
                    }) {
                        Ok(()) => {}
                        Err(StoreError::Full) => break,
                        Err(error) => panic!("filling the store queue: {error}"),
                    }
                }
                route_gate.release.add_permits(1);
                tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
                assert!(!store.has_room(1));
                credentials.lower_floor(identity, PermissionMode::Plan);
                sqlite.execute_batch("ROLLBACK").unwrap();
                release.send(()).unwrap();
                return;
            }
            if let Some((entered, release)) = copy_pause {
                route_gate.release.add_permits(1);
                tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
                credentials.lower_floor(identity, PermissionMode::Plan);
                release.send(()).unwrap();
                return;
            }
            let gate = if let Some(gate) = &probe.fork_open_gate {
                route_gate.release.add_permits(1);
                gate
            } else {
                &route_gate
            };
            tokio::time::timeout(WAIT, gate.entered.acquire())
                .await
                .unwrap()
                .unwrap()
                .forget();
            credentials.lower_floor(identity, PermissionMode::Plan);
            gate.release.add_permits(1);
        }
    );
    assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
    assert_eq!(
        probe.opened.lock().unwrap().len(),
        1 + usize::from(after_open)
    );
    assert_eq!(probe.closes.load(Ordering::Relaxed), u64::from(after_open));
    let rows = rig
        .kernel
        .sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap()
        .items;
    assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), [id]);
}

#[tokio::test]
async fn model_guard_gate_tree_resume_lists_only_reopened_descendants_needing_choice() {
    use fleet_core::model::{
        ModelChoiceAttempt, ModelChoiceCandidate, ModelChoiceJournal, ModelChoicePhase,
    };

    let rig = rig(limits(8, 8), FakeConfig::default()).await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let root = rig.create(None, None).await;
    let mut children = Vec::new();
    for _ in 0..5 {
        children.push(
            sessions
                .create_child(&ctx, root.id, rig.req(None, None))
                .await
                .unwrap()
                .id,
        );
    }
    let [
        stopped_held,
        stopped_ready,
        parked_held,
        stopped_chosen,
        stopped_orphan,
    ]: [SessionId; 5] = children.try_into().unwrap();
    sessions.stop(stopped_held).await.unwrap();
    sessions.stop(stopped_ready).await.unwrap();
    sessions.park(parked_held).await.unwrap();
    sessions.stop(stopped_chosen).await.unwrap();
    sessions.stop(stopped_orphan).await.unwrap();
    for id in [stopped_held, parked_held, stopped_chosen, stopped_orphan] {
        let mut row = sessions.get(id).await.unwrap();
        row.model_hold = Some(Box::new(fleet_core::model::ModelHold::new(
            "choose a model",
            None,
            None,
        )));
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(row))
            .await
            .unwrap();
    }
    rig.kernel
        .handle(
            &ctx,
            RequestBody::UpdateSessionSettings {
                id: stopped_chosen,
                model: fleet_core::Change::Set("saved".into()),
                reasoning_effort: fleet_core::Change::Keep,
                permission_mode: None,
                speed: None,
                handoff: None,
            },
        )
        .await
        .unwrap();
    let mut orphan = sessions.get(stopped_orphan).await.unwrap();
    let candidate = ModelChoiceCandidate {
        revision: RequestId::new(),
        model: Some("saved-child".into()),
        reasoning_effort: None,
    };
    orphan.model_choice = Some(Box::new(ModelChoiceJournal {
        version: RequestId::new(),
        attempt: Some(ModelChoiceAttempt {
            phase: ModelChoicePhase::Consuming,
            owner: rig.kernel.bus().epoch().0.wrapping_add(1),
            intent: candidate.clone(),
            prior_confirmation: None,
        }),
    }));
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpdateModelChoice {
            expected: None,
            session: Box::new(orphan),
        })
        .await
        .unwrap();

    let outcome = sessions
        .resume(&ctx, root.id, StopScope::Tree)
        .await
        .unwrap();
    assert_eq!(outcome.resumed.len(), 4);
    assert!(outcome.resumed.contains(&stopped_held));
    assert!(outcome.resumed.contains(&stopped_ready));
    assert!(outcome.resumed.contains(&stopped_chosen));
    assert_eq!(outcome.model_held, [stopped_held]);
    assert!(outcome.resumed.contains(&stopped_orphan));
    assert_eq!(
        sessions.get(stopped_orphan).await.unwrap().state,
        SessionState::Parked
    );
    assert_eq!(
        serde_json::to_value(outcome).unwrap()["model_reaffirm"],
        serde_json::json!([
            {"session": stopped_orphan, "candidate": candidate},
        ])
    );
    let saved = sessions.get(stopped_chosen).await.unwrap();
    assert_eq!(saved.state, SessionState::Parked);
    assert!(saved.model_hold.unwrap().chosen);
    assert_eq!(saved.model.as_deref(), Some("saved"));
    assert_eq!(
        sessions.get(parked_held).await.unwrap().state,
        SessionState::Parked
    );
}

async fn start_fork_source_turn(rig: &Rig, probe: &Probe, id: SessionId) -> TurnId {
    let mut events = rig.subscribe();
    let turn = rig.send(id, "go").await.unwrap();
    probe
        .sink(id)
        .emit(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
    collect_until(&mut events, |event| event == "state:running").await;
    turn
}

async fn finish_fork_source_turn(kernel: &Kernel, probe: &Probe, id: SessionId, turn: TurnId) {
    let (committed, release) = kernel.sessions.turn_idle_pause().arm(id);
    probe
        .sink(id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
}

#[tokio::test]
async fn model_guard_review_fork_copies_the_turn_completed_during_route_validation() {
    let (rig, probe, id, gate) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let (child, turn) = tokio::join!(sessions.fork(&ctx, id), async {
        tokio::time::timeout(WAIT, gate.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let turn = rig.probe_turn(&probe, id).await;
        probe
            .sink(id)
            .emit(EventKind::ItemUpserted {
                item: fleet_core::event::Item {
                    created_at: None,
                    source: None,
                    id: fleet_core::ItemId::new(),
                    turn: Some(turn),
                    body: ItemBody::Message {
                        role: Role::Assistant,
                        content: vec![ContentBlock::Text {
                            text: "Finished.".into(),
                        }],
                    },
                    native_id: None,
                    parent: None,
                    order: None,
                    hosted_message_id: None,
                },
            })
            .await
            .unwrap();
        finish_fork_source_turn(&rig.kernel, &probe, id, turn).await;
        gate.release.add_permits(1);
        turn
    });
    let child = child.unwrap();
    let transcript = sessions
        .transcript(child.id, PageRequest::default())
        .await
        .unwrap();
    assert!(transcript.items.iter().any(|item| item.turn == Some(turn)));
    assert_eq!(child.last_turn.unwrap().turn, turn);
}

#[tokio::test]
async fn model_guard_review_fork_usage_excludes_the_turn_completed_during_route_validation() {
    let (rig, probe, id, gate) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let publish_baseline = async |input_tokens| {
        let mut events = rig.subscribe();
        let mut native = sessions.get(id).await.unwrap().native;
        native.extra = serde_json::json!({ "token_usage_v1": { "synthetic-model": {
            "inputTokens": input_tokens,
        } } });
        probe
            .sink(id)
            .send(HarnessEvent::NativeRef(native.clone()))
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            loop {
                let Some(Delivery::Event(event)) = events.next().await else {
                    continue;
                };
                if matches!(&*event.body, EventBody::SessionUpserted(row) if row.id == id && row.native == native) {
                    break;
                }
            }
        })
        .await
        .unwrap();
    };
    publish_baseline(120_u64).await;
    probe.fork_total_input.store(210, Ordering::Relaxed);
    let ctx = RequestCtx::internal();
    let (child, ()) = tokio::join!(sessions.fork(&ctx, id), async {
        tokio::time::timeout(WAIT, gate.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let turn = rig.probe_turn(&probe, id).await;
        publish_baseline(180).await;
        finish_fork_source_turn(&rig.kernel, &probe, id, turn).await;
        gate.release.add_permits(1);
    });
    let child = child.unwrap().id;
    let turn = rig.send(child, "Continue the fork.").await.unwrap();
    wait::turn_ended(&rig.kernel, child, turn).await;
    let usage = sessions.usage(child, PageRequest::default()).await.unwrap();
    assert_eq!(usage.recorded_turns, 1);
    assert_eq!(usage.total.input_tokens, Some(30));
}

#[tokio::test]
async fn model_guard_review_fork_stops_on_disconnect_during_route_validation() {
    let (rig, probe, id, gate) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let (result, ()) = tokio::join!(sessions.fork(&ctx, id), async {
        tokio::time::timeout(WAIT, gate.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        ctx.cancel.cancel();
        gate.release.add_permits(1);
    });
    let stored = sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap();
    assert_eq!(
        stored.items.iter().map(|row| row.id).collect::<Vec<_>>(),
        [id]
    );
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
    assert_eq!(result.unwrap_err().code, ErrorCode::Unavailable);
}

#[tokio::test]
async fn model_guard_review_fork_refuses_a_tail_pending_after_route_validation() {
    let (rig, probe, id, gate) = fork_with_route_gate().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let (result, ()) = tokio::join!(sessions.fork(&ctx, id), async {
        tokio::time::timeout(WAIT, gate.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let turn = rig.probe_turn(&probe, id).await;
        probe.unsettled_tail.store(true, Ordering::Release);
        finish_fork_source_turn(&rig.kernel, &probe, id, turn).await;
        gate.release.add_permits(1);
    });
    assert_eq!(probe.opened.lock().unwrap().len(), 1);
    assert_eq!(result.unwrap_err().code, ErrorCode::Conflict);
}

#[tokio::test]
async fn model_guard_review_reopen_shows_the_running_pair_and_retries_confirmation() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    choose_parked_model(&rig, id, "confirmed", "high")
        .await
        .unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_confirmation BEFORE UPDATE ON sessions
         WHEN json_extract(OLD.data, '$.model_hold') IS NOT NULL
          AND json_extract(NEW.data, '$.model_hold') IS NULL
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    let sessions = &rig.kernel.sessions;
    let starts = probe.starts.load(Ordering::Relaxed);
    let reopened = sessions
        .resume(&RequestCtx::internal(), id, StopScope::Session)
        .await
        .unwrap();
    let hold = reopened.session.model_hold.as_ref().unwrap();
    assert_eq!(hold.running_model.as_deref(), Some("confirmed"));
    assert_eq!(hold.running_effort.as_deref(), Some("high"));
    assert!(!hold.chosen);
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
    let durable = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(durable.model_hold.as_deref(), Some(hold.as_ref()));
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
    let live = sessions
        .resume(&RequestCtx::internal(), id, StopScope::Tree)
        .await
        .unwrap();
    assert!(reopened.model_confirmation_pending);
    assert!(live.model_confirmation_pending);

    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    wait_for("confirmation to commit and reach the harness", || async {
        (probe.open_choice_commits.load(Ordering::Relaxed) == 1).then_some(())
    })
    .await;
    let durable = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(durable.model_hold.is_none());
    assert_eq!(durable.model.as_deref(), Some("confirmed"));
    assert_eq!(durable.reasoning_effort.as_deref(), Some("high"));
    assert!(sessions.get(id).await.unwrap().model_hold.is_none());
    let saved = sessions
        .resume(&RequestCtx::internal(), id, StopScope::Session)
        .await
        .unwrap();
    assert!(!saved.model_confirmation_pending);
}

#[tokio::test]
async fn model_guard_review_rejected_edit_keeps_confirmation_retry() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    choose_parked_model(&rig, id, "running", "low")
        .await
        .unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_confirmation BEFORE UPDATE ON sessions
         WHEN json_extract(OLD.data, '$.model_hold') IS NOT NULL
          AND json_extract(NEW.data, '$.model_hold') IS NULL
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    let sessions = &rig.kernel.sessions;
    sessions
        .resume(&RequestCtx::internal(), id, StopScope::Session)
        .await
        .unwrap();
    let rejected = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionSettings {
                id,
                model: fleet_core::Change::Reset,
                reasoning_effort: fleet_core::Change::Set("high".into()),
                permission_mode: None,
                speed: None,
                handoff: None,
            },
        )
        .await
        .unwrap_err();
    assert!(
        rejected.message.contains("a choice needs a model"),
        "{rejected}"
    );
    let rejected = choose_parked_model(&rig, id, "rejected", "high")
        .await
        .unwrap_err();
    assert!(
        rejected.message.contains("the agent answered"),
        "{rejected}"
    );
    after_queued_model_report(&rig, &probe, id).await;
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    wait_for(
        "the confirmed choice to commit after a rejected edit",
        || async { (probe.open_choice_commits.load(Ordering::Relaxed) == 1).then_some(()) },
    )
    .await;
    let durable = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(durable.model_hold.is_none());
    assert_eq!(durable.model.as_deref(), Some("running"));
    assert_eq!(durable.reasoning_effort.as_deref(), Some("low"));
}

#[tokio::test]
async fn model_guard_review_cold_send_keeps_pending_confirmation_without_effort_reset() {
    let probe = Arc::new(Probe {
        confirm_parked_choice: true,
        parked_choice_effort: Some("high".into()),
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionSettings {
                id,
                model: fleet_core::Change::Set("confirmed".into()),
                reasoning_effort: fleet_core::Change::Reset,
                permission_mode: None,
                speed: None,
                handoff: None,
            },
        )
        .await
        .unwrap();
    let row = sessions.get(id).await.unwrap();
    assert!(row.model_hold.unwrap().chosen);
    assert_eq!(row.reasoning_effort, None);

    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_confirmation BEFORE UPDATE ON sessions
         WHEN json_extract(OLD.data, '$.model_hold') IS NOT NULL
          AND json_extract(NEW.data, '$.model_hold') IS NULL
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    let starts = probe.starts.load(Ordering::Relaxed);
    let result = rig.send(id, "Continue after confirmation.").await;
    assert_eq!(probe.effort_resets.load(Ordering::Relaxed), 0);
    assert_eq!(probe.opened.lock().unwrap().len(), 2);
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts);
    assert_eq!(result.unwrap_err().code, ErrorCode::Unavailable);
    assert_eq!(probe.open_choice_commits.load(Ordering::Relaxed), 0);
    let held = sessions.get(id).await.unwrap();
    assert_eq!(held.reasoning_effort, None);
    assert_eq!(
        held.model_hold.unwrap().running_effort.as_deref(),
        Some("high")
    );

    sqlite
        .execute_batch("DROP TRIGGER reject_confirmation")
        .unwrap();
    wait_for("the original choice to commit", || async {
        (probe.open_choice_commits.load(Ordering::Relaxed) == 1).then_some(())
    })
    .await;
    let row = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(row.model_hold.is_none());
    assert_eq!(row.model.as_deref(), Some("confirmed"));
    assert_eq!(row.reasoning_effort.as_deref(), Some("high"));
    rig.send(id, "Continue after confirmation.").await.unwrap();
    assert_eq!(probe.starts.load(Ordering::Relaxed), starts + 1);
    assert_eq!(probe.opened.lock().unwrap().len(), 2);
    assert_eq!(probe.effort_resets.load(Ordering::Relaxed), 0);
}

async fn parked_model_choice(rig: &Rig, probe: &Probe) -> Session {
    let (session, _) = guard_rig(rig).await;
    park_with_model_choice(rig, probe, session).await
}

async fn park_with_model_choice(rig: &Rig, probe: &Probe, session: Session) -> Session {
    let turn = rig.probe_turn(probe, session.id).await;
    let sink = probe.sink(session.id);
    sink.send(HarnessEvent::ModelFault {
        origin: ModelReportOrigin::Observed,
        revision: sink.model_revision(),
        standing: true,
        running: Some("running".into()),
        running_effort: Some("low".into()),
        reason: Some("the model needs confirmation".into()),
    })
    .await
    .unwrap();
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "idle", |state| {
        matches!(state, SessionState::Idle)
    })
    .await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    choose_parked_model(rig, session.id, "first", "low")
        .await
        .unwrap();
    session
}

async fn choose_parked_model(
    rig: &Rig,
    id: SessionId,
    model: &str,
    effort: &str,
) -> Result<ResponseBody, ServiceError> {
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionSettings {
                id,
                model: fleet_core::Change::Set(model.into()),
                reasoning_effort: fleet_core::Change::Set(effort.into()),
                permission_mode: None,
                speed: None,
                handoff: None,
            },
        )
        .await
}

#[tokio::test]
async fn model_guard_store_order_fork_copies_the_admitted_pair_without_the_choice() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        ..Probe::default()
    });
    probe.fork_supported.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let id = parked_model_choice(&rig, &probe).await.id;
    let sessions = &rig.kernel.sessions;
    let (reached, release) = sessions.fork_admitted_pause().arm(id);
    let ctx = RequestCtx::internal();
    let (fork, edited) = tokio::join!(sessions.fork(&ctx, id), async {
        tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
        let result = choose_parked_model(&rig, id, "latest", "high").await;
        release.send(()).unwrap();
        result
    });
    edited.unwrap();
    let fork = fork.unwrap();
    assert_eq!(fork.model.as_deref(), Some("latest"));
    assert_eq!(fork.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(
        *probe.wanted_pair.lock().unwrap(),
        ProbeModelPair {
            model: Some("latest".into()),
            effort: Some("high".into()),
        }
    );
    assert!(!fork.model_hold.unwrap().chosen);
    assert!(
        !probe
            .opened
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .1
            .as_ref()
            .unwrap()
            .chosen
    );
    assert!(sessions.get(id).await.unwrap().model_hold.unwrap().chosen);
}

#[tokio::test]
async fn fork_uses_the_lower_permission_mode_after_admission() {
    use PermissionMode::{Ask, FullAccess, Plan};
    use fleet_core::Change::Keep;

    for (case, stop, edit, expected) in [
        ("lowered", false, Plan, Plan),
        ("raised", false, FullAccess, Ask),
        ("stopped", true, Plan, Plan),
    ] {
        let (rig, probe, source, route) = fork_with_route_gate().await;
        route.release.add_permits(1);
        let sessions = &rig.kernel.sessions;
        let (admitted, release) = sessions.fork_admitted_pause().arm(source);
        let ctx = RequestCtx::internal();
        let (result, ()) = tokio::time::timeout(WAIT, async {
            tokio::join!(Box::pin(sessions.fork(&ctx, source)), async {
                admitted.await.unwrap();
                if stop {
                    sessions.stop(source).await.unwrap();
                }
                sessions
                    .update_settings(source, Keep, Keep, Some(edit), None)
                    .await
                    .unwrap();
                release.send(()).unwrap();
            })
        })
        .await
        .unwrap();
        let fork = result.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        assert_eq!(fork.permission_mode, expected, "{case}: row");
        assert_eq!(
            *probe.opened_modes.lock().unwrap(),
            [Ask, expected],
            "{case}: harness"
        );
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn fork_in_the_native_launch_wait_follows_its_source_only() {
    use HarnessKind::{Acp, Claude, Codex, Fake};

    for kind in [Claude, Codex, Acp] {
        Box::pin(assert_fork_launch_check(kind, false, false, true)).await;
    }
    for (agent, fresh, lower_source) in [
        (false, true, true),
        (false, false, false),
        (true, false, true),
        (true, false, false),
    ] {
        Box::pin(assert_fork_launch_check(Fake, agent, fresh, lower_source)).await;
    }
}

/// A fork without the earlier history needs a source with a repair fence.
fn fork_request(rig: &Rig, id: SessionId, fresh: bool) -> RequestBody {
    if !fresh {
        return RequestBody::ForkSession { id };
    }
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    let sql = "INSERT INTO session_dispatch_repair_fences VALUES (?1, zeroblob(16), zeroblob(16))";
    db.execute(sql, [id.as_uuid().as_bytes()]).unwrap();
    RequestBody::ForkFreshHistory { id }
}

#[tokio::test]
async fn a_fork_never_takes_a_mode_that_only_the_agent_reported() {
    use PermissionMode::{AcceptEdits, Ask, FullAccess};

    for (opened, reported, fresh) in [
        (Ask, AcceptEdits, false),
        (Ask, AcceptEdits, true),
        (FullAccess, FullAccess, false),
        (FullAccess, FullAccess, true),
    ] {
        Box::pin(assert_fork_in_fleet_mode(opened, reported, fresh)).await;
    }
}

/// Fleet has the source in `Ask`; its agent then reports `reported`.
async fn assert_fork_in_fleet_mode(opened: PermissionMode, reported: PermissionMode, fresh: bool) {
    use PermissionMode::Ask;
    use fleet_core::Change::Keep;

    let case = format!("opened={opened:?} fresh={fresh}");
    let (rig, probe, source, route) = fork_source_in_mode(Arc::default(), opened).await;
    route.release.add_permits(1);
    let sessions = &rig.kernel.sessions;
    if opened != Ask {
        sessions
            .update_settings(source, Keep, Keep, Some(Ask), None)
            .await
            .unwrap();
    }
    let mut events = rig.subscribe();
    let report = HarnessEvent::PermissionMode(reported);
    probe.sink(source).send(report).await.unwrap();
    collect_until(&mut events, |event| {
        event == "notice:permission_mode_not_taken"
    })
    .await;
    let row = sessions.get(source).await.unwrap();
    assert_eq!(row.permission_mode, reported, "{case}: shown");
    assert_eq!(row.authorized_mode, Some(Ask), "{case}: set by Fleet");

    let ctx = fleet_daemon::test_support::local_repair_ctx();
    let request = fork_request(&rig, source, fresh);
    let result = Box::pin(rig.kernel.handle(&ctx, request)).await;
    let ResponseBody::Session(fork) = result.unwrap() else {
        panic!("{case}: expected a fork");
    };
    assert_eq!(fork.permission_mode, Ask, "{case}: row");
    assert_eq!(fork.authorized_mode, None, "{case}");
    assert_eq!(
        *probe.opened_modes.lock().unwrap(),
        [opened, Ask],
        "{case}: harness"
    );
    rig.kernel.shutdown().await;
}

/// The source or another session is lowered while the adapter starts the agent.
/// `agent` = a session that is not lowered asks for the fork, else a person does.
async fn assert_fork_launch_check(kind: HarnessKind, agent: bool, fresh: bool, lower_source: bool) {
    use PermissionMode::{Ask, Plan};
    use fleet_core::Change::Keep;
    use fleet_daemon::ctx::{Evidence, ProcessIdentity, SessionCaller};

    let case = format!("{kind:?} agent={agent} fresh={fresh} lower_source={lower_source}");
    let probe = Arc::new(Probe {
        claude: kind == HarnessKind::Claude,
        codex: kind == HarnessKind::Codex,
        acp: kind == HarnessKind::Acp,
        gate: Some(Gate::new()),
        ..Probe::default()
    });
    let gate = probe.gate.as_ref().unwrap();
    gate.release.add_permits(2);
    let (rig, _, source, route) = fork_with_probe_route_gate(Arc::clone(&probe)).await;
    route.release.add_permits(1);
    let sessions = &rig.kernel.sessions;
    let mut ctx = fleet_daemon::test_support::local_repair_ctx();
    let mut request = rig.req(None, None);
    request.harness = sessions.get(source).await.unwrap().harness;
    let other = Box::pin(sessions.create(&RequestCtx::internal(), request))
        .await
        .unwrap()
        .id;
    gate.wait().await;
    gate.wait().await;
    let (target, asking) = if lower_source {
        (source, other)
    } else {
        (other, source)
    };
    let pid = std::process::id();
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    let credentials = &rig.kernel.deps.credentials;
    let _binding = credentials.bind_process(pid, start_time, asking, Ask);
    if agent {
        ctx = RequestCtx::internal();
        ctx.caller = Caller::Session(SessionCaller {
            session: Some(asking),
            harness: Some(ProcessIdentity { pid, start_time }),
            evidence: Evidence::Tree,
        });
    }
    let request = fork_request(&rig, source, fresh);
    let (result, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(Box::pin(rig.kernel.handle(&ctx, request)), async {
            gate.wait().await;
            sessions
                .update_settings(target, Keep, Keep, Some(Plan), None)
                .await
                .unwrap();
            // The second one is for a repeat of the open.
            gate.release.add_permits(2);
        })
    })
    .await
    .unwrap();
    let repeats = 1 - gate.release.available_permits();
    assert_eq!(repeats, usize::from(agent && !lower_source), "{case}");
    let opened = probe.opened_modes.lock().unwrap().clone();
    let sent = !(agent && lower_source);
    assert_eq!(opened.len(), 2 + usize::from(sent), "{case}: {opened:?}");
    let rows = sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap()
        .items;
    let fork = rows.iter().find(|row| ![source, other].contains(&row.id));
    if lower_source {
        let error = result.unwrap_err();
        assert_eq!(error.code, ErrorCode::Conflict, "{case}: {error:?}");
        assert!(error.message.contains("lower permission mode"), "{case}");
        // Without the history the row is there from the start.
        assert_eq!(
            fork.map(|row| &row.state),
            fresh.then_some(&SessionState::Stopped),
            "{case}"
        );
    } else {
        assert!(result.is_ok(), "{case}: {result:?}");
        assert_eq!(fork.map(|row| row.permission_mode), Some(Ask), "{case}");
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn fork_is_not_registered_above_a_source_lowered_after_the_launch() {
    use fleet_core::Change::Keep;

    let (rig, probe, source, route) = fork_with_route_gate().await;
    route.release.add_permits(1);
    let sessions = &rig.kernel.sessions;
    let (copied, release) = sessions.fork_restore_pause().arm(source);
    let ctx = RequestCtx::internal();
    let (result, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(Box::pin(sessions.fork(&ctx, source)), async {
            copied.await.unwrap();
            sessions
                .update_settings(source, Keep, Keep, Some(PermissionMode::Plan), None)
                .await
                .unwrap();
            release.send(()).unwrap();
        })
    })
    .await
    .unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict, "{error:?}");
    assert!(error.message.contains("lower permission mode"));
    assert_eq!(probe.opened_forks.lock().unwrap().len(), 1);
    assert_eq!(probe.closes.load(Ordering::Relaxed), 1);
    let rows = sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap()
        .items;
    assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), [source]);
    rig.kernel.shutdown().await;
}

/// Opens a fork without the earlier history, lowers its source after the open, and
/// returns the refusal and the row of the fork. `mode_fails` = its agent refuses the mode.
async fn refuse_an_open_fork(probe: &Arc<Probe>, mode_fails: bool) -> (Rig, ServiceError, Session) {
    use fleet_core::Change::Keep;

    let (rig, _, source, route) = fork_with_probe_route_gate(Arc::clone(probe)).await;
    route.release.add_permits(1);
    let sessions = &rig.kernel.sessions;
    let request = fork_request(&rig, source, true);
    let (opened, release) = sessions.fork_held_pause().arm(source);
    let ctx = fleet_daemon::test_support::local_repair_ctx();
    let (result, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(Box::pin(rig.kernel.handle(&ctx, request)), async {
            opened.await.unwrap();
            sessions
                .update_settings(source, Keep, Keep, Some(PermissionMode::Plan), None)
                .await
                .unwrap();
            probe.mode_fails.store(mode_fails, Ordering::Relaxed);
            release.send(()).unwrap();
        })
    })
    .await
    .unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict, "{error:?}");
    assert!(error.message.contains("lower permission mode"), "{error:?}");
    let rows = sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap()
        .items;
    let fork = rows.into_iter().find(|row| row.id != source).unwrap();
    (rig, error, fork)
}

#[tokio::test]
async fn a_message_opens_a_refused_fork_in_the_lower_mode() {
    use PermissionMode::{Ask, Plan};

    for mode_fails in [false, true] {
        let probe = Arc::new(Probe::default());
        let (rig, error, fork) = Box::pin(refuse_an_open_fork(&probe, mode_fails)).await;
        assert_eq!(fork.state, SessionState::Stopped);
        assert_eq!(fork.permission_mode, Plan, "mode_fails={mode_fails}");
        assert!(!error.message.contains("could not"), "{error:?}");
        rig.send(fork.id, "go").await.unwrap();
        assert_eq!(
            *probe.opened_modes.lock().unwrap(),
            [Ask, Ask, Plan],
            "mode_fails={mode_fails}"
        );
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn a_fork_keeps_a_lower_mode_that_is_set_during_its_last_check() {
    use PermissionMode::{Ask, FullAccess, Plan};
    use fleet_core::Change::Keep;

    // A fork with the history passes this pause two times before its last check.
    // It stays live. A fork without the history is stopped, so its row is stored.
    for (fresh, passes) in [(false, 2), (true, 0)] {
        let (rig, probe, source, route) = fork_source_in_mode(Arc::default(), FullAccess).await;
        route.release.add_permits(1);
        let sessions = &rig.kernel.sessions;
        let other = rig.create(None, None).await.id;
        let request = fork_request(&rig, source, fresh);
        let mut held = sessions.fork_held_pause().arm(source);
        let ctx = fleet_daemon::test_support::local_repair_ctx();
        let (result, (fork, image)) = tokio::time::timeout(WAIT, async {
            tokio::join!(Box::pin(rig.kernel.handle(&ctx, request)), async {
                for _ in 0..passes {
                    held.0.await.unwrap();
                    let next = sessions.fork_held_pause().arm(source);
                    held.1.send(()).unwrap();
                    held = next;
                }
                held.0.await.unwrap();
                let rows = sessions
                    .list(SessionFilter::default(), PageRequest::default())
                    .await
                    .unwrap()
                    .items;
                let known = [source, other];
                let fork = rows.iter().find(|row| !known.contains(&row.id)).unwrap().id;
                let image = (!fresh).then(|| fork_crash_image(&rig));
                let set = |id, mode| sessions.update_settings(id, Keep, Keep, Some(mode), None);
                set(source, Ask).await.unwrap();
                set(other, Plan).await.unwrap();
                // The edit of the fork waits until the fork is ready.
                let ready = async { held.1.send(()).unwrap() };
                let (edited, ()) = tokio::join!(biased; set(fork, Plan), ready);
                edited.unwrap();
                (fork, image)
            })
        })
        .await
        .unwrap();
        assert_eq!(result.is_err(), fresh, "{result:?}");
        let row = sessions.get(fork).await.unwrap();
        assert_eq!(row.permission_mode, Plan, "fresh={fresh}");
        assert_eq!(row.state == SessionState::Stopped, fresh);
        // Fleet ends during the last check: the fork comes back in the strictest mode.
        if let Some(image) = image {
            let next = open_probe_checkpoint_image(image.path(), &probe).await;
            let sessions = &next.sessions;
            let row = sessions.get(fork).await.unwrap();
            let mode = (row.state, row.permission_mode, row.mode_before_plan);
            assert_eq!(mode, (SessionState::Parked, Plan, None));
            let raise = sessions.update_settings(fork, Keep, Keep, Some(Ask), None);
            raise.await.unwrap();
            let opened = sessions.resume(&ctx, fork, StopScope::Session);
            opened.await.unwrap();
            assert_eq!(probe.opened_modes.lock().unwrap().last(), Some(&Ask));
            next.shutdown().await;
        }
        rig.kernel.shutdown().await;
    }
}

/// The last read of the source goes on when the requester leaves. A stop does not wait for it.
#[tokio::test]
async fn a_fork_ends_without_its_requester_and_on_a_stop() {
    use PermissionMode::{Ask, FullAccess, Plan};
    use fleet_core::Change::Keep;

    for stop in [false, true] {
        let (rig, _, source, route) = fork_source_in_mode(Arc::default(), FullAccess).await;
        route.release.add_permits(1);
        let sessions = &rig.kernel.sessions;
        let (reading, release) = sessions.fork_held_pause().arm(source);
        let request = fork_request(&rig, source, true);
        let ctx = fleet_daemon::test_support::local_repair_ctx();
        let mut create = Box::pin(rig.kernel.handle(&ctx, request));
        tokio::select! {
            early = &mut create => panic!("not held: {early:?}"),
            read = tokio::time::timeout(WAIT, reading) => read.unwrap().unwrap(),
        }
        let row = async || {
            let page = sessions.list(SessionFilter::default(), PageRequest::default());
            let rows = page.await.unwrap().items;
            rows.into_iter().find(|row| row.id != source).unwrap()
        };
        if stop {
            let stopped = sessions.stop(row().await.id);
            // The read is still held.
            let (stopped, made) = tokio::join!(Box::pin(stopped), create);
            stopped.unwrap();
            let error = made.unwrap_err();
            assert!(error.message.contains("was stopped"), "{error:?}");
        } else {
            drop(create);
            let lower = sessions.update_settings(source, Keep, Keep, Some(Ask), None);
            lower.await.unwrap();
            release.send(()).unwrap();
        }
        let ended = async || (row().await.state == SessionState::Stopped).then_some(());
        wait_for("the fork to end", ended).await;
        let mode = if stop { Plan } else { Ask };
        assert_eq!(row().await.permission_mode, mode, "stop={stop}");
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn a_refused_fork_that_cannot_be_stopped_is_named() {
    // The agent exits with an error, or it refuses the stop and stays.
    for stays in [false, true] {
        let why = "synthetic close refusal";
        let probe = Arc::new(Probe {
            acp: true,
            close_error: (!stays).then(|| why.into()),
            close_refused: stays.into(),
            ..Probe::default()
        });
        let (rig, error, fork) = Box::pin(refuse_an_open_fork(&probe, stays)).await;
        let text = format!("session {} did not stop", fork.id);
        assert!(error.message.contains(&text), "{error:?}");
        assert!(error.message.contains(why), "{error:?}");
        assert_eq!(fork.permission_mode, PermissionMode::Plan);
        let ended = matches!(fork.state, SessionState::Failed { .. });
        assert!(ended, "stays={stays}: {:?}", fork.state);
        let live = || rig.kernel.sessions.counters().live;
        wait_for("only the source", async || (live() == 1).then_some(())).await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn a_held_source_read_ends_the_fork_after_its_copy() {
    let (rig, probe, source, route) = fork_with_route_gate().await;
    route.release.add_permits(1);
    let sessions = &rig.kernel.sessions;
    let (copied, restore) = sessions.fork_restore_pause().arm(source);
    let ctx = RequestCtx::internal();
    let (result, _held) = tokio::time::timeout(WAIT, async {
        tokio::join!(Box::pin(sessions.fork(&ctx, source)), async {
            copied.await.unwrap();
            sessions.park(source).await.unwrap();
            let (reading, held) = sessions.fork_held_pause().arm(source);
            restore.send(()).unwrap();
            reading.await.unwrap();
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(5)).await;
            tokio::time::resume();
            held
        })
    })
    .await
    .unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable, "{error:?}");
    assert!(error.message.contains("source of the fork"), "{error:?}");
    assert_eq!(probe.opened_forks.lock().unwrap().len(), 1);
    let store = &rig.kernel.deps.store;
    let left = store.read(fleet_store::forks::reservations).await.unwrap();
    assert_eq!(left.len(), 0, "{left:?}");
    let rows = sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap()
        .items;
    assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), [source]);
    // The source is parked: all four slots are free, so nothing is evicted.
    for _ in 0..4 {
        rig.create(None, None).await;
    }
    assert_eq!(sessions.counters().live, 4);
    assert_eq!(sessions.stats().evictions, 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_registered_fork_follows_a_source_lowered_before_the_commit() {
    use PermissionMode::{Ask, Plan};
    use fleet_core::Change::Keep;

    let (rig, probe, source, route) = fork_with_route_gate().await;
    route.release.add_permits(1);
    let sessions = &rig.kernel.sessions;
    let (copied, restore) = sessions.fork_restore_pause().arm(source);
    let ctx = RequestCtx::internal();
    let (result, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(Box::pin(sessions.fork(&ctx, source)), async {
            copied.await.unwrap();
            let (writing, commit) =
                sessions.pause_fork_commit(source, fleet_store::forks::CommitStage::BeforeClaim);
            restore.send(()).unwrap();
            writing.await.unwrap();
            // The live row is lower at once; its own write waits behind the commit.
            let lower = sessions.update_settings(source, Keep, Keep, Some(Plan), None);
            let seen = async {
                wait_for("the source to be lowered", || async {
                    let row = sessions.get(source).await.unwrap();
                    (row.permission_mode == Plan).then_some(())
                })
                .await;
                commit.send(()).unwrap();
            };
            let (lowered, ()) = tokio::join!(lower, seen);
            lowered.unwrap();
        })
    })
    .await
    .unwrap();
    let fork = result.unwrap();
    assert_eq!(fork.permission_mode, Plan);
    let row = sessions.get(fork.id).await.unwrap();
    assert_eq!((row.permission_mode, row.state), (Plan, SessionState::Idle));
    assert_eq!(*probe.opened_modes.lock().unwrap(), [Ask, Ask]);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn fork_refuses_a_source_that_changed_driver_during_admission() {
    assert_fork_refuses_identity_change_during_admission(true).await;
}

#[tokio::test]
async fn fork_refuses_a_source_that_changed_only_native_id_during_admission() {
    assert_fork_refuses_identity_change_during_admission(false).await;
}

async fn assert_fork_refuses_identity_change_during_admission(change_harness: bool) {
    let (rig, probe, source, validation) = acp_latest_fork_source().await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    let (admitted, release) = sessions.fork_admitted_pause().arm(source);
    let opens = probe.opened.lock().unwrap().len();
    let ctx = RequestCtx::internal();
    let (result, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(sessions.fork(&ctx, source), async {
            admitted.await.unwrap();
            let mut row = sessions.get(source).await.unwrap();
            if change_harness {
                row.harness = HarnessRef::new(HarnessKind::Codex);
            }
            row.native.id = Some("synthetic-replacement-conversation".into());
            rig.kernel
                .deps
                .store
                .write(fleet_store::WriteCmd::UpsertSession(row))
                .await
                .unwrap();
            validation.release.add_permits(1);
            release.send(()).unwrap();
        })
    })
    .await
    .unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    if change_harness {
        assert!(error.message.contains("changed harnesses"));
    } else {
        assert!(
            error.message.contains("source conversation changed"),
            "{error:?}"
        );
        assert_eq!(validation.entered.available_permits(), 0);
    }
    assert_eq!(probe.opened.lock().unwrap().len(), opens);
    assert!(
        rig.kernel
            .deps
            .store
            .read(fleet_store::forks::reservations)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn acp_fork_releases_reservation_after_route_activation_refuses() {
    assert_fork_releases_reservation_after_route_activation_refuses(HarnessKind::Acp).await;
}

#[tokio::test]
async fn codex_fork_releases_reservation_after_route_activation_refuses() {
    assert_fork_releases_reservation_after_route_activation_refuses(HarnessKind::Codex).await;
}

async fn assert_fork_releases_reservation_after_route_activation_refuses(kind: HarnessKind) {
    use std::collections::BTreeMap;

    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
    };

    let (rig, probe, source, validation) = fork_with_probe_route_gate(Arc::new(Probe {
        acp: kind == HarnessKind::Acp,
        codex: kind == HarnessKind::Codex,
        ..Probe::default()
    }))
    .await;
    let sessions = &rig.kernel.sessions;
    sessions.park(source).await.unwrap();
    let mut row = sessions.get(source).await.unwrap();
    let gateway = rig
        .kernel
        .deps
        .endpoints
        .put(EndpointProfile {
            id: fleet_core::EndpointId::new(),
            name: "synthetic-fork-route".into(),
            api: EndpointApi::OpenAiResponses,
            base_url: "https://synthetic.invalid/v1//synthetic".into(),
            auth: EndpointAuth::None,
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        })
        .await
        .unwrap();
    row.endpoint = Some(gateway.profile.id);
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    validation.release.add_permits(1);
    let error = tokio::time::timeout(WAIT, sessions.fork(&RequestCtx::internal(), source))
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.message.contains("gateway route refused"), "{error:?}");
    assert!(probe.opened_forks.lock().unwrap().is_empty());
    let reservations = rig
        .kernel
        .deps
        .store
        .read(fleet_store::forks::reservations)
        .await
        .unwrap();
    assert!(reservations.is_empty(), "the child never opened");
}

#[tokio::test]
async fn model_guard_store_order_a_failed_ordinary_edit_preserves_the_pair_and_revision() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let (session, edit) = guard_rig(&rig).await;
    let id = session.id;
    let set = |value: &str| fleet_core::Change::Set(value.into());
    edit(false, set("wanted"), set("low"), None).await.unwrap();
    let sink = probe.sink(id);
    let revision = sink.model_revision();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_edit BEFORE UPDATE ON sessions
         WHEN json_extract(NEW.data, '$.model') = 'uncommitted'
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    assert!(
        edit(false, set("uncommitted"), set("high"), None)
            .await
            .is_err()
    );
    let live = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(
        (live.model.as_deref(), live.reasoning_effort.as_deref()),
        (Some("wanted"), Some("low"))
    );
    assert_eq!(sink.model_revision(), revision);
    rig.send(id, "use the committed pair").await.unwrap();
    assert_eq!(
        *probe.dispatched_pair.lock().unwrap(),
        Some(ProbeModelPair {
            model: Some("wanted".into()),
            effort: Some("low".into()),
        })
    );
}

#[tokio::test]
async fn model_guard_store_order_retries_the_newest_unsaved_report() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let (session, _) = guard_rig(&rig).await;
    let id = session.id;
    let db = Paths::new(rig.home.path()).db;
    let sqlite = rusqlite::Connection::open(&db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_report BEFORE UPDATE ON sessions
         WHEN json_extract(NEW.data, '$.model_hold.reason') IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    let mut sub = rig.subscribe();
    let sink = probe.sink(id);
    for (running, effort) in [("old", "low"), ("latest", "high"), ("latest", "high")] {
        sink.send(HarnessEvent::ModelFault {
            origin: ModelReportOrigin::Observed,
            revision: sink.model_revision(),
            standing: true,
            running: Some(running.into()),
            running_effort: Some(effort.into()),
            reason: Some("the model needs confirmation".into()),
        })
        .await
        .unwrap();
    }
    sink.emit(EventKind::Notice {
        notice: fleet_core::event::Notice {
            severity: fleet_core::event::Severity::Info,
            code: "model_report_barrier".into(),
            message: "report barrier".into(),
            limit: None,
            compaction: None,
        },
    })
    .await
    .unwrap();
    collect_until(&mut sub, |label| label == "notice:model_report_barrier").await;
    sqlite.execute_batch("DROP TRIGGER reject_report").unwrap();
    let reopened = fleet_store::Store::open(db, fleet_store::StoreConfig::default()).unwrap();
    let hold = wait_for(
        "the newest report to commit without another harness report",
        || async {
            reopened
                .read(move |conn| fleet_store::sessions::get(conn, id))
                .await
                .unwrap()
                .unwrap()
                .model_hold
        },
    )
    .await;
    assert_eq!(hold.running_model.as_deref(), Some("latest"));
    assert_eq!(hold.running_effort.as_deref(), Some("high"));
}

#[tokio::test]
async fn model_guard_failed_choice_commit_preserves_hold_and_allows_identical_retry() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        report_model_choice: true,
        guarded_refusal: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let (session, edit) = guard_rig(&rig).await;
    let wanted = fleet_core::Change::Set("wanted".into());
    let keep = || fleet_core::Change::Keep;
    edit(false, wanted.clone(), keep(), None).await.unwrap();
    let gate = probe.guarded_refusal.as_ref().unwrap();
    let (refused, ()) = tokio::join!(rig.send(session.id, "refused"), async {
        tokio::time::timeout(WAIT, gate.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        gate.release.add_permits(1);
    });
    assert!(refused.is_err());
    let db = Paths::new(rig.home.path()).db;
    let sqlite = rusqlite::Connection::open(&db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_choice BEFORE UPDATE ON sessions
             WHEN json_extract(OLD.data, '$.model_hold') IS NOT NULL
              AND json_extract(NEW.data, '$.model_hold') IS NULL
             BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;",
        )
        .unwrap();
    assert!(edit(false, wanted.clone(), keep(), None).await.is_err());
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert!(row.model_hold.is_some(), "the live hold must survive");
    assert!(rig.send(session.id, "still held").await.is_err());
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
    let blocked = edit(true, fleet_core::Change::Set("other".into()), keep(), None)
        .await
        .expect_err("the hold still requires the person's choice");
    assert_eq!(blocked.code, ErrorCode::Conflict);
    sqlite.execute_batch("DROP TRIGGER reject_choice").unwrap();
    edit(false, wanted, keep(), None).await.unwrap();
    let id = session.id;
    let stored = fleet_store::Store::open(db, fleet_store::StoreConfig::default())
        .unwrap()
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(stored.model_hold.is_none(), "the identical retry committed");
    assert_eq!(
        probe
            .models
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| *entry == "choose:wanted/")
            .count(),
        2
    );
}

#[tokio::test]
async fn model_guard_open_dedup_accepts_a_newer_report_for_the_same_edit() {
    let probe = Arc::new(Probe {
        open_model_reports: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let mut req = rig.req(None, None);
    req.model = Some("wanted".into());
    req.reasoning_effort = Some("high".into());
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let row = wait_for("the report after startup", || async {
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .ok()
            .filter(|row| row.native.id.as_deref() == Some("synthetic-open-barrier"))
    })
    .await;
    assert_eq!(row.model.as_deref(), Some("wanted"));
    assert!(row.reasoning_effort.is_none());
    assert!(row.model_hold.is_none());
}

#[tokio::test]
async fn model_guard_fork_waits_for_a_live_checkpoint_to_settle() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        guarded_refusal_at: 1,
        guarded_refusal: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    probe.fork_supported.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    let id = session.id;
    let turn = rig.probe_turn(&probe, id).await;
    probe
        .sink(id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(id, "idle", |state| matches!(state, SessionState::Idle))
        .await;
    let gate = probe.guarded_refusal.as_ref().unwrap();
    let ctx = RequestCtx::internal();
    let (refused, during) = tokio::join!(rig.send(id, "refused"), async {
        tokio::time::timeout(WAIT, gate.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let row = rig.kernel.sessions.get(id).await.unwrap();
        assert!(matches!(row.state, SessionState::Idle));
        assert!(row.model_hold.is_some());
        let during = rig.kernel.sessions.fork(&ctx, id).await;
        gate.release.add_permits(1);
        during
    });
    assert!(refused.is_err());
    assert_eq!(
        during.expect_err("the check is in flight").code,
        ErrorCode::Conflict
    );
    let fork = rig.kernel.sessions.fork(&ctx, id).await.unwrap();
    assert!(
        fork.model_hold.is_some(),
        "an unresolved checkpoint is inherited"
    );
}

#[tokio::test]
async fn model_guard_fork_waits_for_a_compaction_checkpoint_to_settle() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        compact_reply: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    probe.fork_supported.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    let id = session.id;
    let first_turn = rig.probe_turn(&probe, id).await;
    probe
        .sink(id)
        .emit(EventKind::TurnEnded {
            turn: first_turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(id, "idle", |state| matches!(state, SessionState::Idle))
        .await;

    let gate = probe.compact_reply.as_ref().unwrap();
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let (compacted, (ended, during)) = tokio::join!(
        sessions.compact(
            id,
            CompactRequest {
                instructions: None,
                confirm: false,
                provenance: Provenance::Human,
                guard: None,
            },
        ),
        async {
            tokio::time::timeout(WAIT, gate.entered.acquire())
                .await
                .unwrap()
                .unwrap()
                .forget();
            let ended = wait_for("the compaction to end before its reply", || async {
                let row = sessions.get(id).await.ok()?;
                let last = row.last_turn?;
                (row.state == SessionState::Idle && last.turn != first_turn)
                    .then_some((last.turn, row.model_hold))
            })
            .await;
            let during = sessions.fork(&ctx, id).await;
            gate.release.add_permits(1);
            (ended, during)
        }
    );
    let (turn, queued) = compacted.unwrap();
    assert!(!queued);
    assert_eq!(ended.0, turn);
    assert!(ended.1.is_some(), "the check has not finished");
    assert_eq!(
        during
            .map(|fork| fork.model_hold.is_some())
            .map_err(|error| error.code),
        Err(ErrorCode::Conflict)
    );
    let fork = sessions.fork(&ctx, id).await.unwrap();
    assert!(fork.model_hold.is_none(), "the check cleared its hold");
}

async fn after_queued_model_report(rig: &Rig, probe: &Probe, id: SessionId) -> Session {
    probe
        .sink(id)
        .send(HarnessEvent::NativeRef(NativeRef {
            id: Some("synthetic-model-report-barrier".into()),
            ..NativeRef::default()
        }))
        .await
        .unwrap();
    wait_for("the barrier after the model report", || async {
        rig.kernel
            .sessions
            .get(id)
            .await
            .ok()
            .filter(|row| row.native.id.as_deref() == Some("synthetic-model-report-barrier"))
    })
    .await
}

#[tokio::test]
async fn model_guard_same_value_edit_preserves_a_queued_confirmation() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let (session, edit) = guard_rig(&rig).await;
    let model = fleet_core::Change::Set("wanted".into());
    let effort = fleet_core::Change::Set("high".into());
    edit(false, model.clone(), effort.clone(), None)
        .await
        .unwrap();
    *probe.model_report_on_check.lock().unwrap() = Some(HarnessEvent::ModelFault {
        origin: ModelReportOrigin::Observed,
        revision: probe.sink(session.id).model_revision(),
        standing: false,
        running: Some("wanted".into()),
        running_effort: None,
        reason: None,
    });
    edit(false, model, effort, None).await.unwrap();
    let row = after_queued_model_report(&rig, &probe, session.id).await;
    assert_eq!(row.model.as_deref(), Some("wanted"));
    assert_eq!(row.reasoning_effort, None, "the confirmation still applies");
}

#[tokio::test]
async fn model_guard_stale_confirmation_cannot_overwrite_a_newer_edit() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let mut request = rig.req(None, None);
    request.model = Some("old".into());
    request.reasoning_effort = Some("high".into());
    let sessions = &rig.kernel.sessions;
    let session = sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let sink = probe.sink(session.id);
    let old = HarnessEvent::ModelFault {
        origin: ModelReportOrigin::Observed,
        revision: sink.model_revision(),
        standing: false,
        running: Some("old".into()),
        running_effort: None,
        reason: None,
    };
    sessions
        .update_settings(
            session.id,
            fleet_core::Change::Set("new".into()),
            fleet_core::Change::Keep,
            None,
            None,
        )
        .await
        .unwrap();
    probe.wanted_pair.lock().unwrap().effort = None;
    sink.send(old).await.unwrap();
    let row = after_queued_model_report(&rig, &probe, session.id).await;
    assert_eq!(
        (row.model.as_deref(), row.reasoning_effort.as_deref()),
        (Some("new"), Some("high"))
    );
    rig.send(session.id, "confirm the whole pair")
        .await
        .unwrap();
    assert_eq!(
        *probe.dispatched_pair.lock().unwrap(),
        Some(ProbeModelPair {
            model: Some("new".into()),
            effort: Some("high".into()),
        }),
        "guarded dispatch restores the effort cleared by the late confirmation"
    );
}

#[tokio::test]
async fn model_guard_refusal_has_a_durable_hold_before_the_fault_report() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        guarded_refusal: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let mut req = rig.req(None, None);
    req.model = Some("wanted".into());
    let row = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let id = row.id;
    let gate = probe.guarded_refusal.as_ref().unwrap();
    let (refused, (row, reopened)) = tokio::join!(rig.send(id, "refused"), async {
        tokio::time::timeout(WAIT, gate.entered.acquire())
            .await
            .expect("the harness refused")
            .unwrap()
            .forget();
        let reopened = fleet_store::Store::open(
            Paths::new(rig.home.path()).db,
            fleet_store::StoreConfig::default(),
        )
        .unwrap();
        let row = reopened
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
            .unwrap()
            .unwrap();
        gate.release.add_permits(1);
        (row, reopened)
    });
    assert!(refused.is_err());
    assert_eq!(row.model.as_deref(), Some("wanted"));
    assert!(
        !row.model_hold
            .expect("hold before the delayed fault report")
            .chosen
    );
    assert!(rig.send(id, "still held").await.is_err());
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionSettings {
                handoff: None,
                id,
                model: fleet_core::Change::Set("wanted".into()),
                reasoning_effort: fleet_core::Change::Keep,
                permission_mode: None,
                speed: None,
            },
        )
        .await
        .unwrap();
    rig.send(id, "confirmed after the person chose")
        .await
        .unwrap();
    let stored = reopened
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(stored.model_hold.is_none());
}

#[tokio::test]
async fn model_guard_compaction_refuses_an_unsupported_effort_reset() {
    let probe = Arc::new(Probe {
        guarded_settings: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let mut req = rig.req(None, None);
    req.reasoning_effort = Some("high".into());
    let row = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let ctx = RequestCtx::internal();
    rig.kernel
        .handle(
            &ctx,
            RequestBody::UpdateSessionSettings {
                handoff: None,
                id: row.id,
                model: fleet_core::Change::Keep,
                reasoning_effort: fleet_core::Change::Reset,
                permission_mode: None,
                speed: None,
            },
        )
        .await
        .unwrap();
    let result = rig
        .kernel
        .handle(
            &ctx,
            RequestBody::CompactSession {
                id: row.id,
                instructions: None,
                confirm: false,
                observe: false,
            },
        )
        .await
        .expect_err("compaction cannot restart the harness");
    assert_eq!(result.code, ErrorCode::Conflict);
    assert!(result.message.contains("send a message first"));
    assert_eq!(probe.compact_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn model_guard_forwards_the_persons_choice_even_if_it_equals_the_row() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let (session, edit) = guard_rig(&rig).await;
    let model = fleet_core::Change::Set("wanted".into());
    edit(false, model.clone(), fleet_core::Change::Keep, None)
        .await
        .unwrap();
    probe.fault.store(true, Ordering::Relaxed);
    edit(false, model, fleet_core::Change::Keep, None)
        .await
        .unwrap();
    assert_eq!(*probe.models.lock().unwrap(), ["choose:wanted/"]);
    assert_eq!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .model
            .as_deref(),
        Some("wanted")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_with_background_work_are_neither_evicted_nor_idle_parked() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let a = rig.create(None, None).await;
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: vec![shell_task("t1", "sleep 60")],
            truncated: false,
        })
        .await
        .unwrap();
    wait_background(&rig, a.id, 1).await;

    // The only slot is idle but pinned: a second create is not admitted.
    let mut ctx = RequestCtx::internal();
    ctx.meta.deadline_ms = Some(1_000);
    let err = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, None))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted, "{err}");
    assert_eq!(rig.kernel.sessions.stats().evictions, 0);
    assert_eq!(rig.state(a.id).await, SessionState::Idle);
    // An explicit park is refused too.
    assert_eq!(
        rig.kernel.sessions.park(a.id).await.unwrap_err().code,
        ErrorCode::Conflict
    );

    // Work finished: the same create evicts it.
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: Vec::new(),
            truncated: false,
        })
        .await
        .unwrap();
    ctx.meta.deadline_ms = Some(10_000);
    let b = rig
        .kernel
        .sessions
        .create(&ctx, rig.req(None, None))
        .await
        .unwrap();
    wait_for("eviction counted", || async {
        (rig.kernel.sessions.stats().evictions == 1).then_some(())
    })
    .await;
    assert_eq!(rig.kernel.sessions.stats().evictions, 1);
    assert_eq!(rig.state(a.id).await, SessionState::Parked);
    assert_eq!(rig.state(b.id).await, SessionState::Idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_work_blocks_idle_parking_until_it_ends() {
    let probe = Arc::new(Probe::default());
    let limits = Limits {
        idle_park_after: Duration::from_millis(200),
        ..limits(4, 4)
    };
    let rig = rig_with(limits, probe_registry(&probe, true)).await;
    let a = rig.create(None, None).await;
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: vec![shell_task("t1", "sleep 60")],
            truncated: false,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert_eq!(rig.state(a.id).await, SessionState::Idle, "pinned");
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: Vec::new(),
            truncated: false,
        })
        .await
        .unwrap();
    rig.wait_state(a.id, "parked", |s| *s == SessionState::Parked)
        .await;
}

fn shell_task(id: &str, description: &str) -> BackgroundTask {
    BackgroundTask::new(id, BackgroundKind::Shell, description)
}

/// Waits until the session's row carries `n` background tasks.
async fn wait_background(rig: &Rig, id: SessionId, n: usize) -> Session {
    let start = Instant::now();
    loop {
        let row = rig.kernel.sessions.get(id).await.expect("get");
        if row.background.len() == n {
            return row;
        }
        assert!(
            start.elapsed() < WAIT,
            "timed out waiting for {n} background tasks; row has {:?}",
            row.background
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_work_rides_on_the_session_row_in_every_read_and_upsert() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let a = rig.create(None, None).await;
    assert_eq!(a.background, Vec::new());
    let mut sub = rig.subscribe();

    let started = shell_task("t1", "npm run gate");
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: vec![started.clone()],
            truncated: false,
        })
        .await
        .unwrap();
    // Idle, and still working: both are true of the row.
    let row = wait_background(&rig, a.id, 1).await;
    assert_eq!(row.state, SessionState::Idle);
    assert_eq!(row.background[0].id, "t1");
    assert_eq!(row.background[0].description, "npm run gate");

    // The upsert clients get carries it.
    let upserted = loop {
        if let EventBody::SessionUpserted(s) = next_body(&mut sub).await
            && s.id == a.id
        {
            break s;
        }
    };
    assert_eq!(upserted.background.len(), 1);

    // A listing and a detail read agree.
    let page = rig
        .kernel
        .sessions
        .list(SessionFilter::default(), PageRequest::default())
        .await
        .unwrap();
    let listed = page.items.iter().find(|s| s.id == a.id).unwrap();
    assert_eq!(listed.background.len(), 1);

    // The same set again is not a change: no second upsert, and the clock of
    // a task that kept running is the one it started with.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut again = started.clone();
    again.started_at = fleet_core::Timestamp(0);
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: vec![again],
            truncated: false,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let row = rig.kernel.sessions.get(a.id).await.unwrap();
    assert_eq!(row.background[0].started_at, started.started_at);

    // A set past the cap is cut.
    let many = (0..40)
        .map(|i| shell_task(&format!("m{i}"), "x"))
        .collect::<Vec<_>>();
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: many,
            truncated: false,
        })
        .await
        .unwrap();
    wait_background(&rig, a.id, fleet_core::background::MAX_BACKGROUND_TASKS).await;

    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: Vec::new(),
            truncated: false,
        })
        .await
        .unwrap();
    wait_background(&rig, a.id, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_that_ends_with_background_work_listed_clears_it_and_says_so() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let a = rig.create(None, None).await;
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: vec![
                shell_task("t1", "sleep 1500"),
                shell_task("t2", "tail -f build.log"),
            ],
            truncated: false,
        })
        .await
        .unwrap();
    wait_background(&rig, a.id, 2).await;

    let mut sub = rig.subscribe();
    // The agent goes away on its own (a crash, a kill): nothing asked for it.
    probe
        .sink(a.id)
        .send(HarnessEvent::Exited { error: None })
        .await
        .unwrap();

    let events = collect_until(&mut sub, |l| l.starts_with("upsert:") && l != "upsert:idle").await;
    let notice = events
        .iter()
        .find_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::Notice { notice } if notice.code == "background_work_ended" => {
                    Some(notice.clone())
                }
                _ => None,
            },
            _ => None,
        })
        .expect("a notice says the tasks were dropped");
    assert!(notice.message.contains("2 background tasks"), "{notice:?}");
    assert!(notice.message.contains("sleep 1500"), "{notice:?}");
    let Some(EventBody::SessionUpserted(last)) = events.last() else {
        panic!("the terminal upsert comes last: {:?}", labels(&events));
    };
    assert!(
        last.background.is_empty(),
        "the ended session lists no tasks"
    );
    assert_eq!(
        rig.kernel.sessions.get(a.id).await.unwrap().background,
        Vec::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_work_is_never_stored() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(1, 1), probe_registry(&probe, true)).await;
    let a = rig.create(None, None).await;
    probe
        .sink(a.id)
        .send(HarnessEvent::BackgroundWork {
            tasks: vec![shell_task("t1", "sleep 60")],
            truncated: false,
        })
        .await
        .unwrap();
    wait_background(&rig, a.id, 1).await;
    // Any persisted change of the row writes the whole of it.
    rig.kernel
        .sessions
        .update(a.id, Some("renamed".into()), None, None)
        .await
        .unwrap();
    let stored = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, a.id))
        .await
        .unwrap()
        .expect("stored");
    assert_eq!(stored.title, "renamed");
    assert!(stored.background.is_empty(), "{:?}", stored.background);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_fake_harness_reports_background_work_from_a_directive() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(None, None).await;
    let mut sub = rig.subscribe();
    rig.send(
        session.id,
        "start\n!background shell watch the gate\n!background agent review the diff",
    )
    .await
    .unwrap();
    collect_until(&mut sub, |l| l == "turn_ended:completed").await;
    rig.wait_state(session.id, "idle", |s| *s == SessionState::Idle)
        .await;
    let row = wait_background(&rig, session.id, 2).await;
    assert_eq!(row.state, SessionState::Idle);
    assert_eq!(row.background[0].kind, BackgroundKind::Shell);
    assert_eq!(row.background[1].kind, BackgroundKind::Agent);

    rig.send(session.id, "!background clear").await.unwrap();
    wait_background(&rig, session.id, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordinary_send_timeout_warns_without_wedging_the_session() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    let mut sub = rig.subscribe();

    probe.hang_start_turn.store(true, Ordering::Relaxed);
    let started = Instant::now();
    let err = rig.send(session.id, "hello").await.unwrap_err();
    let waited = started.elapsed();
    assert_eq!(err.code, ErrorCode::Timeout, "{err}");
    // Longer than the SPI's per-call budget, so a well-behaved adapter is
    // never cut off; not so long that a stuck one wedges the session.
    assert!(waited > fleet_harness::HANDLE_CALL_BUDGET, "{waited:?}");
    assert!(waited < Duration::from_secs(15), "{waited:?}");

    // Nothing is left reserved: the session is idle and takes the next turn.
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
    assert_eq!(rig.kernel.sessions.counters().running, 0);
    probe.hang_start_turn.store(false, Ordering::Relaxed);
    rig.send(session.id, "again").await.unwrap();
    let notice = tokio::time::timeout(WAIT, async {
        loop {
            let Some(Delivery::Event(frame)) = sub.next().await else {
                continue;
            };
            if let EventBody::Session { event, .. } = &*frame.body
                && event.session == session.id
                && let EventKind::Notice { notice } = &event.kind
                && notice.code == "delivery_unknown"
            {
                break notice.message.clone();
            }
        }
    })
    .await
    .expect("the person is warned about the previous turn's unknown delivery");
    assert!(notice.contains("delivery is unknown"), "{notice}");
}

// ---- stress: state filters see the live state ------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn state_filter_is_applied_to_the_live_state_not_the_stored_row() {
    let rig = Arc::new(rig(limits(64, 16), FakeConfig::default()).await);
    let agent = "fake:chunks=2,interval_ms=1";
    let mut ids = Vec::new();
    for _ in 0..24 {
        ids.push(rig.create(Some(agent), None).await.id);
    }
    // Keep turns flowing so stored rows and live state keep disagreeing.
    let driver = {
        let rig = Arc::clone(&rig);
        let ids = ids.clone();
        tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_millis(1_500);
            while Instant::now() < deadline {
                for id in &ids {
                    let _ = rig.send(*id, "again").await;
                }
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
        })
    };
    let mut checked = 0;
    let deadline = Instant::now() + Duration::from_millis(1_500);
    while Instant::now() < deadline {
        for kind in [SessionStateKind::Idle, SessionStateKind::Running] {
            let page = rig
                .kernel
                .sessions
                .list(
                    SessionFilter {
                        states: vec![kind],
                        ..SessionFilter::default()
                    },
                    PageRequest {
                        limit: 100,
                        after: None,
                    },
                )
                .await
                .unwrap();
            for row in &page.items {
                assert_eq!(
                    SessionStateKind::from(&row.state),
                    kind,
                    "row {} leaked through a {kind:?} filter",
                    row.id
                );
                checked += 1;
            }
        }
        tokio::task::yield_now().await;
    }
    driver.await.unwrap();
    assert!(checked > 0, "the filter never matched anything");
}

// ---- worktree leases (Gate 2a #1) ----------------------------------------------------

mod leases {
    use super::*;
    use crate::remote_state::{Provider, sign_in};
    use fleet_canopy::Origin;
    use std::path::PathBuf;
    use std::process::Command;

    fn git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "-c",
                "commit.gpgsign=false",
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
            .expect("run git");
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// A kernel with a real project and worktree.
    struct WtRig {
        kernel: Arc<Kernel>,
        project: ProjectId,
        worktree: WorktreeId,
        path: PathBuf,
        tmp: TempDir,
    }

    fn slack_drivers() -> DriverRegistry {
        let config = FakeConfig::default().with_agent_overrides(Some("fake:plan=1"));
        fake(FakeConfig::default()).with(Arc::new(FocusCodex(FakeDriver::new(config))))
    }

    async fn slack_rig() -> (WtRig, Provider) {
        let provider = Provider::new().await;
        let rig = wt_rig_at(Limits::default(), slack_drivers(), provider.origin.clone()).await;
        (rig, provider)
    }

    async fn slack_settings(kernel: &Kernel, target: WorktreeId, enabled: bool, master: bool) {
        use fleet_core::{Change::Set, remote::MessagingChange::Master};
        let mut ctx = RequestCtx::internal();
        ctx.caller = Caller::Person;
        let channel = crate::remote_state::slack(Some(enabled), Set(target), Set("small".into()));
        let switches = RequestBody::SetRemoteMessaging(Master { enabled: master });
        for request in [switches, channel] {
            Box::pin(kernel.handle(&ctx, request)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn slack_requires_switches_and_a_present_checkout() {
        let (rig, _provider) = slack_rig().await;
        let remote = rig.kernel.remote_control();
        let send = || remote.deliver_slack("one", "thread", "msg", "hi", || true);
        let off = Err("This computer isn't listening for Slack mentions yet.");
        slack_settings(&rig.kernel, rig.worktree, true, true).await;
        assert_eq!(send().await, off, "Slack signed out");
        sign_in(&rig.kernel.deps.canopy).await;
        for (enabled, master) in [(true, false), (false, true)] {
            slack_settings(&rig.kernel, rig.worktree, enabled, master).await;
            assert_eq!(send().await, off, "Slack switches");
        }
        let trees = rig.kernel.worktrees.clone();
        let target = rig.worktree;
        let runtime = std::thread::current().id();
        let (send_id, worker) = tokio::sync::oneshot::channel();
        let observe = move || {
            send_id.send(std::thread::current().id()).unwrap();
            trees.set_draining(target, true).unwrap();
        };
        let available = rig.kernel.worktrees.observe_checkout(target, observe).await;
        assert_ne!(worker.await.unwrap(), runtime, "Checkout worker");
        assert!(!available, "Checkout drain");
        rig.kernel.worktrees.set_draining(target, false).unwrap();
        let index = &rig.kernel.worktrees;
        assert!(index.observe_checkout(target, || {}).await);
        index.change_admin(target, None);
        let missing = index.observe_checkout(target, || {}).await;
        assert!(!missing, "Missing admin");
        rig.remove(true).await.unwrap();
        let missing = Err("Slack target worktree is not available on this computer.");
        for target in [rig.worktree, WorktreeId::new()] {
            remote.advance_slack_time();
            slack_settings(&rig.kernel, target, true, true).await;
            assert_eq!(send().await, missing, "Slack target");
        }
        let sessions = &rig.kernel.sessions;
        let rows = sessions.list(SessionFilter::default(), PageRequest::default());
        assert_eq!(rows.await.unwrap().items, [] as [Session; 0]);
        rig.kernel.shutdown().await;
    }

    async fn slack_idle(kernel: &Kernel, reply: &serde_json::Value, old: Option<TurnId>) -> TurnId {
        let id = reply["entityId"].as_str().unwrap().parse().unwrap();
        wait_for("Slack idle", || async {
            let row = kernel.sessions.get(id).await.unwrap();
            let turn = row.last_turn?.turn;
            (row.state == SessionState::Idle && Some(turn) != old).then_some(turn)
        })
        .await
    }

    #[tokio::test]
    async fn slack_account_owns_threads_and_replies() {
        use fleet_store::WriteCmd::UpsertTurn;
        use serde_json::json;
        let (rig, provider) = slack_rig().await;
        let remote = rig.kernel.remote_control();
        let send = || remote.deliver_slack("one", "thread", "msg", "hi", || true);
        sign_in(&rig.kernel.deps.canopy).await;
        slack_settings(&rig.kernel, rig.worktree, true, true).await;
        let first = send().await.unwrap();
        let kernel = &rig.kernel;
        let turn = slack_idle(kernel, &first, None).await;
        let raw = first["entityId"].as_str().unwrap();
        let id = raw.parse().unwrap();
        let read = async |chat: &str, message: &str| {
            let result = remote.read_slack(None, chat, message, || true);
            result.await.map(|(reply, access)| {
                let value = reply.to_json();
                if value["state"] == "not_found" {
                    assert!(access(), "Missing reply");
                }
                value
            })
        };
        let missing = Ok(json!({"state":"not_found"}));
        assert_eq!(read(raw, "msg").await, missing, "Direct session");
        assert_eq!(read("thread", "other").await, missing);
        let stale = Some((0, String::new()));
        let unknown = remote.read_slack(stale, "thread", "other", || true);
        assert!(unknown.await.is_err(), "Unknown message owner");
        let checks = AtomicU64::new(0);
        let open = || checks.fetch_add(1, Ordering::SeqCst) == 0;
        let late = remote.read_slack(None, "thread", "msg", open);
        assert!(late.await.is_err(), "Late disconnect");
        remote.advance_slack_time();
        let next = remote.deliver_slack("two", "thread", "next", "!fail test", || true);
        next.await.unwrap();
        let failed = slack_idle(kernel, &first, Some(turn)).await;
        wait::turn_ended(kernel, id, failed).await;
        let done = json!({"state":"completed","worktreeId":rig.worktree});
        assert_eq!(read("thread", "msg").await.unwrap(), done);
        let failure = read("thread", "next").await.unwrap();
        assert_eq!(failure["state"], "failed");
        let store = &kernel.deps.store;
        for (key, message, expected) in [(failed, "next", "failed"), (turn, "msg", "queued")] {
            let record = store.read(move |db| fleet_store::turns::get(db, id, key));
            let saved = record.await.unwrap().unwrap();
            let mut entry = saved.clone();
            entry.outcome = Some(TurnOutcome::Interrupted);
            store.write(UpsertTurn(entry.clone())).await.unwrap();
            let status = read("thread", message).await.unwrap();
            assert_eq!(status["state"], "cancelled", "Stored outcome {message}");
            entry.outcome = None;
            entry.ended_at = None;
            entry.native_end = None;
            store.write(UpsertTurn(entry)).await.unwrap();
            let status = read("thread", message).await.unwrap();
            assert_eq!(status["state"], expected, "Pending outcome {message}");
            store.write(UpsertTurn(saved)).await.unwrap();
        }
        remote.advance_slack_time();
        let next = remote.deliver_slack("three", "other", "msg", "hi", || true);
        slack_idle(kernel, &next.await.unwrap(), None).await;
        let other = remote.read_slack(None, "other", "msg", || true);
        let (_, visible) = other.await.unwrap();
        let prepare = || remote.read_slack(None, "thread", "msg", || true);
        let (_, access) = prepare().await.unwrap();
        wait_for("Open tab", || async { access().then_some(()) }).await;
        let mut pending = std::pin::pin!(prepare());
        assert!(futures::poll!(&mut pending).is_pending());
        let tab = |hidden| kernel.sessions.update(id, None, Some(hidden), None);
        let mut close = std::pin::pin!(tab(true));
        assert!(futures::poll!(&mut close).is_pending());
        assert!(!access(), "Status at tab close");
        wait_for("Other tab", || async { visible().then_some(()) }).await;
        assert!(prepare().await.is_err(), "Status during close");
        assert_eq!(read("thread", "other").await, missing, "Closing tab");
        close.await.unwrap();
        assert_eq!(read("thread", "other").await, missing, "Hidden tab");
        assert!(prepare().await.is_err(), "Hidden status");
        tab(false).await.unwrap();
        assert!(pending.await.is_err(), "Status across close");
        let (_, fresh) = prepare().await.expect("Status on reopen");
        wait_for("Open tab", || async { fresh().then_some(()) }).await;
        assert!(!access(), "Status before reopen");
        for (enabled, master) in [(false, true), (true, false)] {
            slack_settings(kernel, rig.worktree, enabled, master).await;
            let off = Err("This computer isn't listening for Slack mentions yet.");
            assert_eq!(read("thread", "msg").await, off, "Read switch");
            assert_eq!(read("thread", "other").await, off, "Unknown message switch");
        }
        slack_settings(kernel, rig.worktree, true, true).await;
        provider.second_account.store(true, Ordering::SeqCst);
        sign_in(&rig.kernel.deps.canopy).await;
        assert_eq!(read("thread", "msg").await, missing, "Foreign thread");
        let second = send().await.unwrap();
        assert_eq!(second["outcome"], "applied");
        assert_ne!(first["entityId"], second["entityId"], "Slack account");
        rig.kernel.shutdown().await;
    }

    async fn slack_thread(kernel: &Kernel, target: WorktreeId) -> SessionId {
        sign_in(&kernel.deps.canopy).await;
        slack_settings(kernel, target, true, true).await;
        let remote = kernel.remote_control();
        let send = remote.deliver_slack("one", "thread", "msg", "hi", || true);
        let first = send.await.unwrap();
        let id = first["entityId"].as_str().unwrap().parse().unwrap();
        let turn = slack_idle(kernel, &first, None).await;
        wait::turn_ended(kernel, id, turn).await;
        id
    }

    struct ReadClaude {
        driver: FakeDriver,
        pids: std::sync::Mutex<std::collections::VecDeque<u32>>,
    }

    #[async_trait]
    impl HarnessDriver for ReadClaude {
        fn kind(&self) -> HarnessKind {
            HarnessKind::Claude
        }

        fn capabilities(&self, agent: Option<&str>) -> Capabilities {
            self.driver.capabilities(agent)
        }

        async fn open(
            &self,
            spec: SessionSpec,
            sink: EventSink,
        ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
            let pid = self
                .pids
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(std::process::id);
            spec.on_process.as_ref().unwrap()(pid);
            self.driver.open(spec, sink).await
        }
    }

    fn slack_read_drivers() -> DriverRegistry {
        slack_read_drivers_with_pids([])
    }

    fn slack_read_drivers_with_pids(pids: impl IntoIterator<Item = u32>) -> DriverRegistry {
        slack_drivers().with(Arc::new(ReadClaude {
            driver: FakeDriver::default(),
            pids: std::sync::Mutex::new(pids.into_iter().collect()),
        }))
    }

    fn read_process() -> tokio::process::Child {
        tokio::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    async fn reap_read_processes(processes: impl IntoIterator<Item = tokio::process::Child>) {
        for mut process in processes {
            drop(process.stdin.take());
            assert!(process.wait().await.unwrap().success());
        }
    }

    fn full_access_claude(rig: &WtRig) -> CreateSession {
        let mut request = rig.create_in_worktree(None);
        request.harness = HarnessRef::new(HarnessKind::Claude);
        request.permission_mode = Some(PermissionMode::FullAccess);
        request
    }

    use HostedError::{Busy, Mismatch, Missing, Refused, Unauthorized, Unconfirmed};
    use HostedStart::{Replay, Started};
    use fleet_daemon::canopy::remote::{HostedError, HostedSend, HostedStart, SessionLease};
    use fleet_daemon::server::github_session_read_fixture as github_read;

    struct Web {
        rig: WtRig,
        provider: Provider,
        source: (SessionLease, u64),
        request: HostedSend,
    }

    impl Web {
        async fn connect(kernel: &Kernel) -> (SessionLease, u64) {
            sign_in(&kernel.deps.canopy).await;
            let remote = kernel.remote_control();
            remote.set_remote_control(Some(true), None).await.unwrap();
            let mut pin = crate::remote_state::request();
            pin.kind = fleet_core::remote::RemoteKind::Hosted;
            crate::remote_state::pair(&remote, pin.clone()).await;
            let run = remote.run().borrow().as_ref().unwrap().generation;
            let lease = remote.admit(&pin.device_id, &pin.public_key, pin.kind);
            (lease.unwrap(), run)
        }

        async fn open(drivers: DriverRegistry) -> Self {
            let provider = Provider::new().await;
            let rig = wt_rig_at(Limits::default(), drivers, provider.origin.clone()).await;
            Self::with(rig, provider).await
        }

        async fn restart_before_worktrees(&mut self) -> Arc<tokio::sync::Notify> {
            let (kernel, waiting) = Box::pin(reopen_before_worktrees(&self.rig.kernel)).await;
            self.rig.kernel = kernel;
            self.source = Self::connect(&self.rig.kernel).await;
            waiting
        }

        async fn with(rig: WtRig, provider: Provider) -> Self {
            let source = Self::connect(&rig.kernel).await;
            let ctx = RequestCtx::internal();
            let create = rig.kernel.sessions.create(&ctx, full_access_claude(&rig));
            Self {
                request: HostedSend {
                    project: rig.project,
                    worktree: rig.worktree,
                    chat: create.await.unwrap().id,
                    command: "action".into(),
                    message: "msg".into(),
                    text: "hello".into(),
                },
                rig,
                provider,
                source,
            }
        }

        async fn send(&self) -> Result<HostedStart, HostedError> {
            let source = (self.source.1, self.source.0.id());
            let active = |action: &mut dyn FnMut()| {
                action();
                true
            };
            let kernel = &self.rig.kernel;
            kernel.send_hosted(source, &self.request, active).await
        }

        async fn marked(&self) -> bool {
            has_external_root_mark(&self.rig.kernel, self.request.chat).await
        }

        async fn start(&self) -> TurnId {
            let Ok(Started(turn)) = self.send().await else {
                panic!("expected a confirmed start")
            };
            turn
        }
    }

    #[tokio::test]
    async fn hosted_mark_precedes_acceptance_and_survives_restart() {
        let mut web = Web::open(slack_read_drivers()).await;
        let db = rusqlite::Connection::open(&web.rig.kernel.deps.paths.db).unwrap();
        let trigger = "CREATE TRIGGER check_origin BEFORE INSERT ON broker_delivery_inputs
            WHEN NOT EXISTS (SELECT 1 FROM kv WHERE key LIKE 'remote.external-root/%')
            BEGIN SELECT RAISE(ABORT, 'missing origin'); END;";
        db.execute_batch(trigger).unwrap();
        let turn = web.start().await;
        wait::turn_ended(&web.rig.kernel, web.request.chat, turn).await;
        web.rig.kernel = reopen_slack(&web.rig.kernel, slack_read_drivers()).await;
        web.source = Web::connect(&web.rig.kernel).await;
        assert!(web.marked().await);
        assert_eq!(web.send().await, Ok(Replay(turn)));
        db.execute_batch("UPDATE turns SET native_end=NULL;
            UPDATE broker_delivery_owner_operations SET person_verdict='sent' WHERE person_key IS NOT NULL;").unwrap();
        assert_eq!(web.send().await, Err(HostedError::EndUnknown));
        db.execute_batch("UPDATE broker_delivery_owner_operations SET person_verdict=NULL;")
            .unwrap();
        assert_eq!(
            web.send().await.unwrap_err().to_string(),
            "Fleet does not know yet if this was sent. Look at the chat first."
        );
        web.rig.kernel.shutdown().await;
    }

    async fn reopen_before_worktrees(kernel: &Kernel) -> (Arc<Kernel>, Arc<tokio::sync::Notify>) {
        kernel.shutdown().await;
        let waiting = Arc::new(tokio::sync::Notify::new());
        let reopened = Box::pin(Kernel::open_with_deferred_worktrees(
            (*kernel.deps.paths).clone(),
            (*kernel.deps.config).clone(),
            slack_read_drivers(),
            Supervisor::new(),
            waiting.clone(),
        ))
        .await
        .unwrap();
        (reopened, waiting)
    }

    fn incomplete_worktree_index(kernel: &Kernel) {
        let db = rusqlite::Connection::open(&kernel.deps.paths.db).unwrap();
        db.execute_batch(
            "INSERT INTO projects (id, slug, name, data, created_at) VALUES (x'00', 'other', '', '{}', 0)",
        )
        .unwrap();
    }

    #[tokio::test]
    async fn hosted_retry_distinguishes_a_missing_checkout_from_an_incomplete_index() {
        let mut web = Web::open(slack_read_drivers()).await;
        let turn = web.start().await;
        wait::turn_ended(&web.rig.kernel, web.request.chat, turn).await;
        let path = &web.rig.path;
        let moved = path.with_extension("away");
        std::fs::rename(path, &moved).unwrap();
        assert_eq!(web.send().await, Err(Missing));
        std::fs::rename(moved, path).unwrap();
        assert_eq!(web.send().await, Ok(Replay(turn)));

        let kernel = &web.rig.kernel;
        let own = Box::pin(slack_thread(kernel, web.rig.worktree)).await;
        web.provider.second_account.store(true, Ordering::SeqCst);
        kernel.remote_control().advance_slack_time();
        let other = Box::pin(slack_thread(kernel, web.rig.worktree)).await;
        assert_ne!(own, other);
        web.provider.second_account.store(false, Ordering::SeqCst);
        web.source = Web::connect(kernel).await;
        let original = web.request.chat;
        let chats = [SessionId::new(), own, other];
        for chat in chats {
            web.request.chat = chat;
            assert_eq!(web.send().await, Err(Missing));
        }
        web.request.chat = original;
        web.restart_before_worktrees().await;
        incomplete_worktree_index(&web.rig.kernel);
        web.rig.kernel.worktrees.start();
        assert_eq!(web.send().await, Err(Unconfirmed));
        for chat in chats {
            web.request.chat = chat;
            assert_eq!(web.send().await, Err(Unconfirmed));
        }
        let kernel = &web.rig.kernel;
        let denied = kernel.send_hosted((web.source.1, "unknown"), &web.request, |_| true);
        assert_eq!(denied.await, Err(Unauthorized));

        let ctx = RequestCtx::internal();
        let next = kernel
            .worktrees
            .create(&ctx, web.rig.project, None, None, None);
        web.request.worktree = Box::pin(next).await.unwrap().worktree.id;
        assert_eq!(web.send().await, Err(Missing));
        let mut create = full_access_claude(&web.rig);
        create.worktree = Some(web.request.worktree);
        web.request.chat = kernel.sessions.create(&ctx, create).await.unwrap().id;
        let turn = web.start().await;
        wait::turn_ended(kernel, web.request.chat, turn).await;
        web.rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_mark_failure_refuses_input() {
        let web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        reject_external_root_writes(kernel);
        assert_eq!(web.send().await, Err(Refused));
        assert!(!web.marked().await);
        let row = kernel.sessions.get(web.request.chat).await.unwrap();
        assert!(row.last_turn.is_none());
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_root_and_delegate_explain_github_refusal() {
        let processes = [read_process(), read_process()];
        let pids = processes.iter().map(|child| child.id().unwrap());
        let web = Web::open(slack_read_drivers_with_pids(pids)).await;
        let kernel = &web.rig.kernel;
        let root = web.request.chat;
        let ctx = RequestCtx::internal();
        let request = full_access_claude(&web.rig);
        let child = kernel.sessions.create_child(&ctx, root, request).await;
        web.start().await;
        let reason = "This chat has input from outside this computer, so Fleet does not lend its GitHub access here. Ask the person to start a new chat in the Fleet app for GitHub work.";
        for id in [root, child.unwrap().id] {
            let err = github_read(kernel, id, async {}).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::Unauthorized);
            assert_eq!(err.message, reason);
        }
        kernel.shutdown().await;
        reap_read_processes(processes).await;
    }

    #[tokio::test]
    async fn hosted_send_denies_pending_github_reply() {
        let web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        let read = github_read(kernel, web.request.chat, web.start());
        let error = Box::pin(read).await.unwrap_err();
        assert!(web.marked().await);
        assert_eq!(error.code, ErrorCode::Unauthorized);
        assert_eq!(
            error.message,
            "This chat has input from outside this computer, so Fleet does not lend its GitHub access here. Ask the person to start a new chat in the Fleet app for GitHub work."
        );
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_retry_never_marks_another_root() {
        let mut web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        let ctx = RequestCtx::internal();
        let request = web.rig.create_in_worktree(None);
        let other = kernel.sessions.create(&ctx, request).await.unwrap().id;
        web.request.text = "!wait".into();
        let turn = web.start().await;
        web.source = Web::connect(kernel).await;
        assert_eq!(web.send().await, Ok(Replay(turn)));
        assert!(!has_external_root_mark(kernel, other).await);
        web.request.chat = other;
        assert_ne!(web.start().await, turn);
        assert!(web.marked().await);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_retry_precedes_busy_and_checks_message() {
        for confirm in [true, false] {
            let probe = Arc::new(Probe {
                claude: true,
                unconfirmed_native_end: (!confirm).into(),
                ..Probe::default()
            });
            let mut web = Web::open(probe_registry(&probe, true)).await;
            let id = web.request.chat;
            let gate = async {
                let start = || async { *probe.last_start.lock().unwrap() };
                let turn = wait_for("dispatch", start).await;
                let mut retry = Box::pin(web.send());
                let early = tokio::time::timeout(Duration::from_millis(250), &mut retry).await;
                if confirm {
                    hold_start_event(&probe, id, turn).await;
                } else {
                    hold_end(&probe, id, turn, TurnOutcome::Completed).await;
                }
                match early {
                    Ok(answer) => (turn, false, answer),
                    Err(_) => (turn, true, retry.await),
                }
            };
            let (first, (turn, pending, retry)) = tokio::join!(web.send(), gate);
            assert!(pending, "first: {first:?}, early retry: {retry:?}");
            assert_eq!(probe.starts.load(Ordering::Acquire), 1);
            if confirm {
                assert_eq!((first, retry), (Ok(Started(turn)), Ok(Replay(turn))));
                web.request.text.push(' ');
                assert_eq!(web.send().await, Err(Mismatch));
                web.request.text.pop();
                web.request.message.push('2');
                assert_eq!(web.send().await, Err(Mismatch));
                web.request.command.push('2');
                assert_eq!(web.send().await, Err(Busy));
            } else {
                assert_eq!((first, retry), (Err(Unconfirmed), Err(Unconfirmed)));
            }
            web.rig.kernel.shutdown().await;
        }
    }

    #[tokio::test]
    async fn hosted_retry_across_sign_in() {
        let mut web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        let turn = web.start().await;
        wait::turn_ended(kernel, web.request.chat, turn).await;
        let (reached, release) = kernel.remote_control().hosted_reply.arm(web.request.chat);
        let (retry, next) = tokio::join!(web.send(), async {
            reached.await.unwrap();
            web.provider.second_account.store(true, Ordering::SeqCst);
            let next = Web::connect(kernel).await;
            release.send(()).unwrap();
            next
        });
        assert_eq!(retry, Err(Unauthorized));
        assert_eq!(web.send().await, retry);
        web.request.command.push('2');
        assert_eq!(web.send().await, retry);
        web.request.command.pop();
        web.source = next;
        // The key belongs to the sender, but a message ID keeps its one turn.
        assert_eq!(web.send().await, Err(HostedError::MessageIdInUse));
        web.request.message.push('2');
        assert!(matches!(web.send().await, Ok(Started(other)) if other != turn));
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_send_waits_up_to_ten_seconds_for_worktrees() {
        let mut web = Box::pin(Web::open(slack_read_drivers())).await;
        let waiting = web.restart_before_worktrees().await;
        let mut send = Box::pin(web.send());
        tokio::time::pause();
        tokio::select! {
            result = &mut send => panic!("reply before index wait: {result:?}"),
            entered = tokio::time::timeout(WAIT, waiting.notified()) => entered.unwrap(),
        }
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(futures::poll!(&mut send).is_pending());
        let result = tokio::time::timeout(Duration::from_millis(1100), send).await;
        assert_eq!(result.unwrap(), Err(Unconfirmed));
        tokio::time::resume();
        web.rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_revocation_during_worktree_start() {
        for incomplete in [false, true] {
            let mut web = Box::pin(Web::open(slack_read_drivers())).await;
            let waiting = web.restart_before_worktrees().await;
            let kernel = &web.rig.kernel;
            web.request.worktree = WorktreeId::new();
            if incomplete {
                incomplete_worktree_index(kernel);
            }
            let mut send = Box::pin(web.send());
            tokio::time::timeout(WAIT, async {
                tokio::select! {
                    result = &mut send => panic!("reply before worktree start: {result:?}"),
                    () = waiting.notified() => (),
                }
                let remote = kernel.remote_control();
                remote.disconnect_remote_session(web.source.0.id()).unwrap();
                kernel.worktrees.start();
                assert_eq!(send.await, Err(Unauthorized));
            })
            .await
            .unwrap();
            kernel.shutdown().await;
        }
    }

    #[tokio::test]
    async fn hosted_wait_ends_on_shutdown() {
        hosted_wait_at_stop(true).await;
    }

    #[tokio::test]
    async fn hosted_wait_ends_before_remote_shutdown() {
        hosted_wait_at_stop(false).await;
    }

    async fn hosted_wait_at_stop(lease_ends_first: bool) {
        let mut web = Box::pin(Web::open(slack_read_drivers())).await;
        let waiting = web.restart_before_worktrees().await;
        let kernel = &web.rig.kernel;
        let mut send = Box::pin(web.send());
        tokio::time::timeout(WAIT, async {
            tokio::select! {
                result = &mut send => panic!("reply before shutdown: {result:?}"),
                () = waiting.notified() => (),
            }
            if lease_ends_first {
                kernel.shutdown().await;
                assert!(web.source.0.end().is_some());
                assert_eq!(send.await, Err(Unconfirmed));
            } else {
                kernel.deps.shutdown.cancel();
                assert_eq!(send.await, Err(Unconfirmed));
                assert!(web.source.0.end().is_none() && web.source.0.pin_current());
                kernel.shutdown().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn hosted_revocation_before_dispatch() {
        let web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        let (reached, release) = kernel.sessions.turn_checks_pause().arm(web.request.chat);
        let (result, ()) = tokio::join!(web.send(), async {
            reached.await.unwrap();
            let remote = kernel.remote_control();
            remote.disconnect_remote_session(web.source.0.id()).unwrap();
            release.send(()).unwrap();
        });
        assert_eq!(result, Err(Unauthorized));
        assert!(!web.marked().await);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_refuses_unavailable_targets() {
        let mut web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        let root = web.request.chat;
        web.request.project = ProjectId::new();
        assert_eq!(web.send().await, Err(Missing));
        web.request.project = web.rig.project;
        web.request.worktree = WorktreeId::new();
        assert_eq!(web.send().await, Err(Missing));
        web.request.worktree = web.rig.worktree;
        let ctx = RequestCtx::internal();
        let new = web.rig.create_in_worktree(None);
        let child = kernel.sessions.create_child(&ctx, root, new).await.unwrap();
        for id in [child.id, SessionId::new()] {
            web.request.chat = id;
            assert_eq!(web.send().await, Err(Missing));
            assert!(!web.marked().await);
        }
        web.request.chat = root;
        let input = TurnInput::text("!wait");
        kernel.sessions.send_turn(&ctx, root, input).await.unwrap();
        assert_eq!(web.send().await, Err(Busy));
        assert!(!web.marked().await);
        kernel.shutdown().await;
    }

    async fn wait_source_idle(sub: &mut Subscription, id: SessionId, turn: TurnId) {
        loop {
            if let EventBody::SessionUpserted(row) = next_body(sub).await
                && row.id == id
                && row.state == SessionState::Idle
                && row.last_turn.is_some_and(|last| last.turn == turn)
            {
                break;
            }
        }
    }

    #[tokio::test]
    async fn hosted_fork_inherits_mark_written_during_admission() {
        let processes = [read_process(), read_process()];
        let pids = processes.iter().map(|child| child.id().unwrap());
        let web = Web::open(slack_read_drivers_with_pids(pids)).await;
        let kernel = &web.rig.kernel;
        let source = web.request.chat;
        let ctx = RequestCtx::internal();
        let mut sub = kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let first = kernel
            .sessions
            .send_turn(&ctx, source, TurnInput::text("local"))
            .await
            .unwrap();
        wait_source_idle(&mut sub, source, first).await;
        wait::turn_ended(kernel, source, first).await;
        assert!(!web.marked().await);

        let (admitted, release) = kernel.sessions.fork_admitted_pause().arm(source);
        let (fork, ()) = tokio::join!(kernel.sessions.fork(&ctx, source), async {
            admitted.await.unwrap();
            let turn = web.start().await;
            wait_source_idle(&mut sub, source, turn).await;
            wait::turn_ended(kernel, source, turn).await;
            release.send(()).unwrap();
        });
        let fork = fork.unwrap();
        assert!(has_external_root_mark(kernel, fork.id).await);
        let err = github_read(kernel, fork.id, async {}).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Unauthorized);
        assert_eq!(
            err.message,
            "This chat has input from outside this computer, so Fleet does not lend its GitHub access here. Ask the person to start a new chat in the Fleet app for GitHub work."
        );
        kernel.shutdown().await;
        reap_read_processes(processes).await;
    }

    #[tokio::test]
    async fn hosted_fork_refuses_when_post_hold_mark_read_fails() {
        let web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        let source = web.request.chat;
        let ctx = RequestCtx::internal();
        let mut sub = kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let first = kernel
            .sessions
            .send_turn(&ctx, source, TurnInput::text("local"))
            .await
            .unwrap();
        wait_source_idle(&mut sub, source, first).await;
        wait::turn_ended(kernel, source, first).await;
        assert!(!web.marked().await);

        let (admitted, release) = kernel.sessions.fork_admitted_pause().arm(source);
        let (fork, ()) = tokio::join!(kernel.sessions.fork(&ctx, source), async {
            admitted.await.unwrap();
            let db = rusqlite::Connection::open(&kernel.deps.paths.db).unwrap();
            let key = fleet_store::kv::external_root_key(source);
            db.execute("INSERT INTO kv(key, value) VALUES (?1, 'invalid')", [key])
                .unwrap();
            release.send(()).unwrap();
        });
        assert!(fork.is_err());
        let rows = kernel
            .sessions
            .list(SessionFilter::default(), PageRequest::default())
            .await
            .unwrap();
        assert_eq!(rows.items.len(), 1);
        assert_eq!(rows.items[0].id, source);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_late_refusal_settles_committed_input() {
        use std::sync::atomic::AtomicBool;

        let probe = Arc::new(Probe {
            claude: true,
            pause_after_start: Some(false),
            ..Probe::default()
        });
        let web = Web::open(probe_registry(&probe, true)).await;
        let kernel = &web.rig.kernel;
        let id = web.request.chat;
        let fail_once = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicBool::new(true));
        let source = (web.source.1, web.source.0.id());
        let send = kernel.send_hosted(source, &web.request, {
            let fail_once = Arc::clone(&fail_once);
            let active = Arc::clone(&active);
            move |action: &mut dyn FnMut()| {
                if fail_once.swap(false, Ordering::AcqRel) || !active.load(Ordering::Acquire) {
                    return false;
                }
                action();
                true
            }
        });
        let (result, ()) = tokio::join!(send, async {
            probe.paused.notified().await;
            let (second_pass, release) = kernel.sessions.verdicts_pause().arm(id);
            fail_once.store(true, Ordering::Release);
            probe.proceed.notify_one();
            second_pass.await.unwrap();
            active.store(false, Ordering::Release);
            release.send(()).unwrap();
        });
        assert_eq!(result, Err(Unauthorized));
        assert!(probe.denied.load(Ordering::Acquire));
        assert_eq!(probe.starts.load(Ordering::Acquire), 0);

        let ctx = RequestCtx::internal();
        let proceed = async {
            probe.paused.notified().await;
            probe.proceed.notify_one();
            std::future::pending::<()>().await;
        };
        let follow = tokio::select! {
            res = kernel.sessions.send_turn(&ctx, id, TurnInput::text("after")) => res,
            () = proceed => unreachable!(),
        };
        assert!(
            follow.is_ok(),
            "chat stayed busy after late refusal: {follow:?}"
        );
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_distinguishes_inactive_chats_from_busy() {
        let web = Web::open(slack_read_drivers()).await;
        let kernel = &web.rig.kernel;
        let root = web.request.chat;
        kernel.sessions.park(root).await.unwrap();
        assert_eq!(web.send().await, Err(HostedError::NotRunning));
        assert!(!web.marked().await);
        assert_eq!(
            HostedError::NotRunning.to_string(),
            "This chat is not running. Waiting will not help. No message was sent."
        );
        kernel.sessions.stop(root).await.unwrap();
        assert_eq!(web.send().await, Err(HostedError::NotRunning));
        assert!(!web.marked().await);
        let mut row = kernel.sessions.get(root).await.unwrap();
        row.state = SessionState::Failed {
            reason: "fixture".into(),
        };
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(row))
            .await
            .unwrap();
        assert_eq!(web.send().await, Err(HostedError::NotRunning));
        assert!(!web.marked().await);
        kernel.shutdown().await;
    }

    async fn check_reads(kernel: &Kernel, chat: SessionId, prompt_id: fleet_core::ItemId) {
        let detail = kernel.sessions.detail(chat).await.unwrap();
        assert_eq!(detail.last_turn_user_item, Some(prompt_id));
        assert_eq!(
            detail.last_turn_hosted_message_id.as_deref(),
            Some("hosted-msg-42")
        );
        assert_eq!(detail.running_turn_hosted_message_id, None);
        let page = kernel
            .sessions
            .transcript(chat, PageRequest::first(50))
            .await
            .unwrap();
        let user_messages: Vec<_> = page
            .items
            .iter()
            .filter(|item| {
                matches!(
                    item.body,
                    ItemBody::Message {
                        role: Role::User,
                        ..
                    }
                )
            })
            .collect();
        assert!(
            user_messages.len() >= 2,
            "expected opening and steered user messages in transcript"
        );
        let hosted_items: Vec<_> = page
            .items
            .iter()
            .filter(|item| item.hosted_message_id.is_some())
            .collect();
        assert_eq!(hosted_items.len(), 1);
        assert_eq!(hosted_items[0].id, prompt_id);
        assert_eq!(
            hosted_items[0].hosted_message_id.as_deref(),
            Some("hosted-msg-42")
        );
        assert_eq!(
            hosted_items[0].source,
            Some(fleet_core::source::SentSource::of(
                fleet_core::source::MessageSource::Remote
            ))
        );
    }

    #[tokio::test]
    async fn hosted_message_id_persists_across_reads_retry_restart_and_stays_off_forks_and_items_data()
     {
        let steering_drivers = || {
            slack_drivers().with(Arc::new(ReadClaude {
                driver: FakeDriver::new(FakeConfig {
                    steer: true,
                    ..FakeConfig::default()
                }),
                pids: std::sync::Mutex::new(std::collections::VecDeque::new()),
            }))
        };
        let mut web = Web::open(steering_drivers()).await;
        web.request.message = "hosted-msg-42".into();
        web.request.text = "hello from web\n!wait".into();
        let chat = web.request.chat;
        let turn = web.start().await;

        let deadline = std::time::Instant::now() + WAIT;
        let running = loop {
            let detail = web.rig.kernel.sessions.detail(chat).await.unwrap();
            if detail.running_turn_user_item.is_some() {
                break detail;
            }
            assert!(std::time::Instant::now() < deadline, "turn never named");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let prompt_id = running.running_turn_user_item.unwrap();
        assert_eq!(
            running.running_turn_hosted_message_id.as_deref(),
            Some("hosted-msg-42")
        );
        assert_eq!(running.last_turn_hosted_message_id, None);

        // Steering adds a second user message in the same turn; only the opening
        // user item carries the hosted message ID.
        web.rig
            .kernel
            .sessions
            .steer(chat, TurnInput::text("steer note"))
            .await
            .unwrap();
        wait::turn_ended(&web.rig.kernel, chat, turn).await;

        check_reads(&web.rig.kernel, chat, prompt_id).await;
        // Second read and retry keep the same identity.
        assert_eq!(web.send().await, Ok(Replay(turn)));
        check_reads(&web.rig.kernel, chat, prompt_id).await;

        // Hosted message ID must never be written into items.data.
        let db = rusqlite::Connection::open(&web.rig.kernel.deps.paths.db).unwrap();
        let mut stmt = db
            .prepare("SELECT data FROM items WHERE session_id = ?1")
            .unwrap();
        let blobs: Vec<Vec<u8>> = stmt
            .query_map([chat.as_bytes().as_slice()], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_ne!(blobs.len(), 0);
        for raw in blobs {
            let stored = fleet_store::codec::decode_item(&raw).unwrap();
            assert_eq!(stored.hosted_message_id, None);
        }
        drop(stmt);
        drop(db);

        web.rig.kernel.shutdown().await;
        let waiting = Arc::new(tokio::sync::Notify::new());
        web.rig.kernel = Box::pin(Kernel::open_with_deferred_worktrees(
            (*web.rig.kernel.deps.paths).clone(),
            (*web.rig.kernel.deps.config).clone(),
            steering_drivers(),
            Supervisor::new(),
            waiting.clone(),
        ))
        .await
        .unwrap();
        web.source = Web::connect(&web.rig.kernel).await;
        check_reads(&web.rig.kernel, chat, prompt_id).await;
        let mut retry = Box::pin(web.send());
        tokio::time::timeout(WAIT, async {
            tokio::select! {
                result = &mut retry => panic!("reply before the worktree index was ready: {result:?}"),
                () = waiting.notified() => (),
            }
        })
        .await
        .unwrap();
        web.rig.kernel.worktrees.start();
        assert_eq!(
            tokio::time::timeout(WAIT, retry).await.unwrap(),
            Ok(Replay(turn))
        );
        assert_eq!(web.send().await, Ok(Replay(turn)));

        // A fork keeps normal Fleet item IDs without the original chat's hosted alias.
        let forked = web
            .rig
            .kernel
            .sessions
            .fork(&RequestCtx::internal(), chat)
            .await
            .unwrap();
        let fork_detail = web.rig.kernel.sessions.detail(forked.id).await.unwrap();
        assert_eq!(fork_detail.last_turn_hosted_message_id, None);
        let fork_page = web
            .rig
            .kernel
            .sessions
            .transcript(forked.id, PageRequest::first(50))
            .await
            .unwrap();
        assert_ne!(fork_page.items.len(), 0);
        let fork_hosted: Vec<_> = fork_page
            .items
            .iter()
            .filter(|item| item.hosted_message_id.is_some())
            .collect();
        assert_eq!(fork_hosted.len(), 0);

        // A subsequent non-hosted local turn has no hosted message ID, while the
        // earlier hosted turn keeps its alias in transcript history.
        let local_turn = web
            .rig
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), chat, TurnInput::text("local turn"))
            .await
            .unwrap();
        wait::turn_ended(&web.rig.kernel, chat, local_turn).await;
        let after_local = web.rig.kernel.sessions.detail(chat).await.unwrap();
        assert!(after_local.last_turn_user_item.is_some());
        assert_eq!(after_local.last_turn_hosted_message_id, None);
        let full_page = web
            .rig
            .kernel
            .sessions
            .transcript(chat, PageRequest::first(50))
            .await
            .unwrap();
        let hosted_after_local: Vec<_> = full_page
            .items
            .iter()
            .filter(|item| item.hosted_message_id.is_some())
            .collect();
        assert_eq!(hosted_after_local.len(), 1);
        assert_eq!(hosted_after_local[0].id, prompt_id);
        web.rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_send_bounds_message_id_length_and_characters() {
        let mut web = Web::open(slack_read_drivers()).await;
        let max = fleet_core::remote::MAX_HOSTED_MESSAGE_ID_BYTES;
        for bad in [
            String::new(),
            "   ".to_owned(),
            "line1\nline2".to_owned(),
            "x".repeat(max + 1),
        ] {
            web.request.message = bad;
            assert_eq!(web.send().await, Err(Refused));
            assert!(!web.marked().await);
        }
        let exact = "m".repeat(max);
        web.request.message = exact.clone();
        let turn = web.start().await;
        wait::turn_ended(&web.rig.kernel, web.request.chat, turn).await;
        let detail = web
            .rig
            .kernel
            .sessions
            .detail(web.request.chat)
            .await
            .unwrap();
        assert_eq!(detail.last_turn_hosted_message_id, Some(exact));
        web.rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn hosted_send_refuses_duplicate_message_id_with_different_command_id() {
        let mut web = Web::open(slack_read_drivers()).await;
        let chat = web.request.chat;
        web.request.command = "cmd-1".into();
        web.request.message = "hosted-dup-1".into();
        web.request.text = "first turn".into();
        let turn1 = web.start().await;
        wait::turn_ended(&web.rig.kernel, chat, turn1).await;

        // Exact replay of the same command ID still replays the first turn.
        assert_eq!(web.send().await, Ok(Replay(turn1)));

        // Reusing the same message ID under a different command ID is refused with a
        // clear error (not Unconfirmed) and leaves no second turn behind.
        web.request.command = "cmd-2".into();
        web.request.text = "second turn".into();
        let err = web.send().await.unwrap_err();
        assert_eq!(err, HostedError::MessageIdInUse);
        assert_eq!(
            err.to_string(),
            "This message was already sent in this chat."
        );

        {
            let page = web
                .rig
                .kernel
                .sessions
                .transcript(chat, PageRequest::first(50))
                .await
                .unwrap();
            let hosted: Vec<_> = page
                .items
                .iter()
                .filter(|item| item.hosted_message_id.is_some())
                .collect();
            assert_eq!(hosted.len(), 1);
            assert_eq!(hosted[0].turn, Some(turn1));
            assert_eq!(hosted[0].hosted_message_id.as_deref(), Some("hosted-dup-1"));
        }

        // The chat remains idle and accepts a new message ID; one transcript page returns
        // both hosted message IDs cleanly.
        web.request.command = "cmd-3".into();
        web.request.message = "hosted-dup-2".into();
        web.request.text = "third turn".into();
        let turn2 = web.start().await;
        wait::turn_ended(&web.rig.kernel, chat, turn2).await;
        {
            let page = web
                .rig
                .kernel
                .sessions
                .transcript(chat, PageRequest::first(50))
                .await
                .unwrap();
            let hosted: Vec<_> = page
                .items
                .iter()
                .filter_map(|item| Some((item.turn?, item.hosted_message_id.as_deref()?)))
                .collect();
            assert_eq!(
                hosted,
                vec![(turn1, "hosted-dup-1"), (turn2, "hosted-dup-2")]
            );
        }

        // Uniqueness is per chat: another top-level chat can still use the same message ID.
        let other_chat = web
            .rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), full_access_claude(&web.rig))
            .await
            .unwrap()
            .id;
        web.request.chat = other_chat;
        web.request.command = "cmd-other".into();
        web.request.message = "hosted-dup-1".into();
        web.request.text = "other chat turn".into();
        let other_turn = web.start().await;
        wait::turn_ended(&web.rig.kernel, other_chat, other_turn).await;
        let other_detail = web.rig.kernel.sessions.detail(other_chat).await.unwrap();
        assert_eq!(
            other_detail.last_turn_hosted_message_id.as_deref(),
            Some("hosted-dup-1")
        );

        web.rig.kernel.shutdown().await;
    }

    async fn github_read_code(kernel: &Kernel, id: SessionId) -> ErrorCode {
        fleet_daemon::server::github_session_read_fixture(kernel, id, async {})
            .await
            .unwrap_err()
            .code
    }

    async fn reopen_slack(kernel: &Kernel, drivers: DriverRegistry) -> Arc<Kernel> {
        kernel.shutdown().await;
        fleet_daemon::test_support::open(
            (*kernel.deps.paths).clone(),
            (*kernel.deps.config).clone(),
            drivers,
            Supervisor::new(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn slack_starts_a_turn_without_delegation() {
        let provider = Provider::new().await;
        let config = DaemonConfig {
            canopy_origin: provider.origin.clone(),
            delegation: false,
            ..DaemonConfig::default()
        };
        let rig = Box::pin(wt_rig_configured(
            config,
            slack_drivers(),
            Supervisor::new(),
        ))
        .await;
        let id = Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        let sent = crate::send_records::read_sent(&rig.kernel.deps.store, id).await;
        assert_eq!(sent.len(), 1);
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_retry_after_restart_keeps_one_turn() {
        let (rig, provider) = Box::pin(slack_rig()).await;
        let id = Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        let key = format!("remote.slack-turns/{}", provider.origin.key());
        write_fixture_kv(&rig.kernel, key, b"[]".to_vec()).await;
        let kernel = Box::pin(reopen_slack(&rig.kernel, slack_drivers())).await;
        let remote = kernel.remote_control();
        let retry = remote.deliver_slack("one", "thread", "msg", "hi", || true);
        let reply = retry.await.unwrap();
        let turns = kernel
            .deps
            .store
            .read(move |db| fleet_store::turns::list(db, id, &fleet_store::Page::default()))
            .await
            .unwrap();
        assert_eq!(turns.rows.len(), 1);
        assert_eq!(
            kernel.sessions.get(id).await.unwrap().state,
            SessionState::Parked
        );
        assert_eq!(
            reply,
            serde_json::json!({
                "commandId": "one", "revision": 0, "outcome": "already_applied",
                "entityId": id, "messageId": "msg", "worktreeId": rig.worktree
            })
        );
        let status = remote.read_slack(None, "thread", "msg", || true);
        assert_eq!(status.await.unwrap().0.to_json()["state"], "completed");
        let next = remote.deliver_slack("two", "thread", "next", "hi", || true);
        let accepted = next
            .await
            .expect("a replay must not consume the rate limit");
        assert_eq!(accepted["outcome"], "applied");
        assert_eq!(accepted["entityId"], reply["entityId"]);
        slack_idle(&kernel, &accepted, Some(turns.rows[0].turn)).await;
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_status_waits_up_to_ten_seconds_for_worktrees() {
        let (rig, _provider) = Box::pin(slack_rig()).await;
        Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        let (kernel, waiting) = Box::pin(reopen_before_worktrees(&rig.kernel)).await;
        let remote = kernel.remote_control();
        let mut read = Box::pin(remote.read_slack(None, "thread", "msg", || true));
        tokio::time::pause();
        assert!(futures::poll!(&mut read).is_pending());
        let entered = std::pin::pin!(waiting.notified());
        assert!(futures::poll!(entered).is_ready());
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(futures::poll!(&mut read).is_pending());
        let result = tokio::time::timeout(Duration::from_millis(1100), read).await;
        let unavailable = "This remote channel is not available.";
        assert_eq!(result.unwrap().err(), Some(unavailable));
        tokio::time::resume();
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_retry_restores_status_across_restarts() {
        let (rig, provider) = Box::pin(slack_rig()).await;
        Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        let key = format!("remote.slack-turns/{}", provider.origin.key());
        write_fixture_kv(&rig.kernel, key, b"[]".to_vec()).await;
        let kernel = Box::pin(reopen_slack(&rig.kernel, slack_drivers())).await;
        let remote = kernel.remote_control();
        let send = remote.deliver_slack("two", "other", "next", "hi", || true);
        let reply = send.await.unwrap();
        let other = reply["entityId"].as_str().unwrap().parse().unwrap();
        let turn = slack_idle(&kernel, &reply, None).await;
        wait::turn_ended(&kernel, other, turn).await;
        let tab = |hidden| kernel.sessions.update(other, None, Some(hidden), None);
        tab(true).await.unwrap();
        remote.advance_slack_time();
        let retry = remote.deliver_slack("one", "thread", "msg", "hi", || true);
        assert_eq!(retry.await.unwrap()["outcome"], "already_applied");
        tab(false).await.unwrap();
        kernel.shutdown().await;
        let waiting = Arc::new(tokio::sync::Notify::new());
        let reopened = Box::pin(Kernel::open_with_deferred_worktrees(
            (*kernel.deps.paths).clone(),
            (*kernel.deps.config).clone(),
            slack_drivers(),
            Supervisor::new(),
            waiting.clone(),
        ))
        .await
        .unwrap();
        let remote = reopened.remote_control();
        let read = || remote.read_slack(None, "thread", "msg", || true);
        let mut status = Box::pin(read());
        tokio::time::timeout(WAIT, async {
            tokio::select! {
                result = &mut status => panic!("status before the worktree index was ready: {:?}", result.err()),
                () = waiting.notified() => (),
            }
        })
        .await
        .unwrap();
        reopened.worktrees.start();
        let (reply, _) = tokio::time::timeout(WAIT, status).await.unwrap().unwrap();
        assert_eq!(reply.to_json()["state"], "completed");
        assert_eq!(read().await.unwrap().0.to_json()["state"], "completed");
        let status = remote.read_slack(None, "other", "next", || true);
        assert_eq!(status.await.unwrap().0.to_json()["state"], "completed");
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn slack_retry_starts_a_turn_seven_days_after_the_turn_ends() {
        let provider = Provider::new().await;
        let config = DaemonConfig {
            canopy_origin: provider.origin.clone(),
            ..DaemonConfig::default()
        };
        let tmp = TempDir::new().unwrap();
        let mut paths = Paths::new(tmp.path().canonicalize().unwrap().join("fleet"));
        paths.db = tmp.path().join("slack.sqlite");
        let rig = Box::pin(wt_rig_in(
            config,
            slack_drivers(),
            Supervisor::new(),
            tmp,
            paths,
        ))
        .await;
        let id = Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        let old = rig
            .kernel
            .sessions
            .get(id)
            .await
            .unwrap()
            .last_turn
            .unwrap()
            .turn;
        let ended = fleet_core::Timestamp::now().0 - 604_800_000;
        let changed = rusqlite::Connection::open(&rig.kernel.deps.paths.db)
            .unwrap()
            .execute(
                "UPDATE broker_delivery_owner_operations SET person_ended_at = ?1
                 WHERE person_turn = ?2 AND person_ended_at IS NOT NULL",
                rusqlite::params![ended, old.as_bytes()],
            )
            .unwrap();
        assert_eq!(changed, 1);
        let kernel = Box::pin(reopen_slack(&rig.kernel, slack_drivers())).await;
        let remote = kernel.remote_control();
        let retry = remote.deliver_slack("one", "thread", "msg", "hi", || true);
        let reply = retry.await.unwrap();
        assert_eq!(reply["outcome"], "applied");
        assert_eq!(reply["entityId"], id.to_string());
        slack_idle(&kernel, &reply, Some(old)).await;
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_retry_starts_a_new_chat_after_chat_deletion() {
        let (rig, _provider) = Box::pin(slack_rig()).await;
        let id = Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        rig.kernel.sessions.stop(id).await.unwrap();
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::DeleteSession(id))
            .await
            .unwrap();
        let kernel = Box::pin(reopen_slack(&rig.kernel, slack_drivers())).await;
        let remote = kernel.remote_control();
        let retry = remote.deliver_slack("one", "thread", "msg", "hi", || true);
        let reply = retry.await.unwrap();
        assert_eq!(reply["outcome"], "applied");
        assert_ne!(reply["entityId"], id.to_string());
        slack_idle(&kernel, &reply, None).await;
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_retry_after_a_refused_start_sends_once() {
        for (refusal, sends) in [
            ("fake:busy_implement=1", 1),
            ("fake:busy_implement=2", 1),
            ("fake:ambiguous_implement=1", 0),
        ] {
            for change in ["none", "restart", "stop"] {
                Box::pin(check_slack_refusal(refusal, change, sends)).await;
            }
        }
    }

    async fn check_slack_refusal(refusal: &str, change: &str, sends: i64) {
        let case = format!("{refusal}, {change}");
        let config = FakeConfig::default().with_agent_overrides(Some(refusal));
        let codex = Arc::new(FocusCodex(FakeDriver::new(config)));
        let drivers = fake(FakeConfig::default()).with(codex);
        let provider = Provider::new().await;
        let rig = wt_rig_at(Limits::default(), drivers, provider.origin.clone()).await;
        let mut kernel = Arc::clone(&rig.kernel);
        sign_in(&kernel.deps.canopy).await;
        slack_settings(&kernel, rig.worktree, true, true).await;
        let send = async |kernel: &Kernel, text: &str| {
            let remote = kernel.remote_control();
            remote.advance_slack_time();
            let sent = remote.deliver_slack("one", "thread", "msg", text, || true);
            sent.await
        };
        // The fake refuses only this text. The ID, not the text, makes the next send a retry.
        let refused = send(&kernel, fleet_core::plan::IMPLEMENT_PROMPT).await;
        assert!(refused.is_err(), "{case}: {refused:?}");
        let (all, page) = (SessionFilter::default(), PageRequest::default());
        let first = kernel.sessions.list(all, page).await.unwrap().items[0].clone();
        if change == "restart" {
            kernel = Box::pin(reopen_slack(&kernel, slack_drivers())).await;
        } else if change == "stop" && first.state.is_live() {
            kernel.sessions.stop(first.id).await.unwrap();
        }
        let (retry, second) = tokio::join!(send(&kernel, "hi"), send(&kernel, "hi"));
        let accepted = [retry.is_ok(), second.is_ok()];
        assert_eq!(accepted, [sends == 1; 2], "{case}");
        if let (Ok(retry), Ok(second)) = (&retry, &second) {
            slack_idle(&kernel, retry, None).await;
            assert_eq!(retry["entityId"], second["entityId"], "{case}");
            let new_chat = retry["entityId"] != first.id.to_string();
            assert!(new_chat || change != "stop", "{case}");
        }
        let store = &kernel.deps.store;
        store.flush().await.unwrap();
        let count = "SELECT count(*) FROM turn_inputs";
        let sent = store.read(move |db| Ok(db.query_row(count, [], |row| row.get::<_, i64>(0))?));
        assert_eq!(sent.await.unwrap(), sends, "{case}");
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_replay_rechecks_permission_after_a_previous_replay() {
        use fleet_core::Change::Keep;
        let (rig, _provider) = Box::pin(slack_rig()).await;
        let id = Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        let kernel = Box::pin(reopen_slack(&rig.kernel, slack_drivers())).await;
        let remote = kernel.remote_control();
        let retry = || remote.deliver_slack("one", "thread", "msg", "hi", || true);
        assert_eq!(retry().await.unwrap()["outcome"], "already_applied");
        let change = kernel.sessions.update_settings(
            id,
            Keep,
            Keep,
            Some(PermissionMode::AcceptEdits),
            None,
        );
        Box::pin(change).await.unwrap();
        assert_eq!(retry().await, Err("Slack message could not be delivered."));
        let turns = kernel
            .deps
            .store
            .read(move |db| fleet_store::turns::list(db, id, &fleet_store::Page::default()))
            .await
            .unwrap();
        assert_eq!(turns.rows.len(), 1);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_replay_refuses_a_chat_stopped_during_checkout_verification() {
        let (rig, _provider) = Box::pin(slack_rig()).await;
        let id = Box::pin(slack_thread(&rig.kernel, rig.worktree)).await;
        let kernel = Box::pin(reopen_slack(&rig.kernel, slack_drivers())).await;
        let remote = kernel.remote_control();
        let (ready, resume) = remote.pause_slack();
        let retry = remote.deliver_slack("one", "thread", "msg", "hi", || true);
        let stop = async {
            assert_eq!(
                tokio::time::timeout(WAIT, ready).await.unwrap().unwrap(),
                id
            );
            let (checking, release) = kernel.worktrees.pause_checkout();
            resume.send(()).unwrap();
            assert_eq!(
                tokio::time::timeout(WAIT, checking).await.unwrap().unwrap(),
                rig.worktree
            );
            kernel.sessions.stop(id).await.unwrap();
            release.send(()).unwrap();
        };
        let (reply, ()) = tokio::join!(retry, stop);
        assert_eq!(reply, Err("Slack message could not be delivered."));
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_restart_does_not_route_a_retry_to_a_replacement_chat() {
        let (rig, provider) = Box::pin(slack_rig()).await;
        let kernel = &rig.kernel;
        let first = Box::pin(slack_thread(kernel, rig.worktree)).await;
        kernel.sessions.stop(first).await.unwrap();
        let remote = kernel.remote_control();
        remote.advance_slack_time();
        let next = remote.deliver_slack("two", "thread", "next", "hi", || true);
        let reply = next.await.unwrap();
        let second: SessionId = reply["entityId"].as_str().unwrap().parse().unwrap();
        assert_ne!(first, second);
        let turn = slack_idle(kernel, &reply, None).await;
        wait::turn_ended(kernel, second, turn).await;
        let reopened = Box::pin(reopen_slack(kernel, slack_drivers())).await;
        let restored = reopened.remote_control();
        let status = restored.read_slack(None, "thread", "msg", || true);
        let (reply, _) = status.await.unwrap();
        assert_eq!(reply.to_json(), serde_json::json!({"state": "not_found"}));
        let check_retry = async |kernel: &Kernel, message: &str| {
            let remote = kernel.remote_control();
            let retry = remote.deliver_slack("one", "thread", message, "edited", || true);
            assert_eq!(retry.await, Err("Slack message could not be delivered."));
            let row = kernel.sessions.get(second).await.unwrap();
            assert_eq!(row.state, SessionState::Parked);
            assert_eq!(row.last_turn.unwrap().turn, turn);
            for id in [first, second] {
                let turns = kernel
                    .deps
                    .store
                    .read(move |db| fleet_store::turns::list(db, id, &fleet_store::Page::default()))
                    .await
                    .unwrap();
                assert_eq!(turns.rows.len(), 1, "chat {id}");
            }
        };
        check_retry(&reopened, "msg").await;
        restored.advance_slack_time();
        check_retry(&reopened, "changed").await;
        let key = format!("remote.slack-turns/{}", provider.origin.key());
        write_fixture_kv(&reopened, key, b"[]".to_vec()).await;
        let empty = Box::pin(reopen_slack(&reopened, slack_drivers())).await;
        check_retry(&empty, "msg").await;
        let ctx = RequestCtx::internal();
        let resume = empty.sessions.resume(&ctx, first, StopScope::Session);
        assert!(Box::pin(resume).await.unwrap().session.state.is_live());
        empty.remote_control().advance_slack_time();
        check_retry(&empty, "msg").await;
        empty.shutdown().await;
    }

    async fn check_slack_delegate_read(restart: bool) {
        let provider = Provider::new().await;
        let rig = wt_rig_at(
            Limits::default(),
            slack_read_drivers(),
            provider.origin.clone(),
        )
        .await;
        let kernel = &rig.kernel;
        let root = slack_thread(kernel, rig.worktree).await;
        let ctx = RequestCtx::internal();
        let child = kernel
            .sessions
            .create_child(&ctx, root, full_access_claude(&rig))
            .await
            .unwrap();
        assert_eq!(child.root, root);
        assert_eq!(
            github_read_code(kernel, child.id).await,
            ErrorCode::Unauthorized
        );

        kernel.sessions.stop(root).await.unwrap();
        let remote = kernel.remote_control();
        remote.advance_slack_time();
        let next = remote
            .deliver_slack("two", "thread", "next", "hi", || true)
            .await
            .unwrap();
        assert_ne!(next["entityId"].as_str().unwrap(), root.to_string());
        slack_idle(kernel, &next, None).await;
        assert!(remote.slack_slots_match(1).await);
        let kernel = if restart {
            let reopened = reopen_slack(kernel, slack_read_drivers()).await;
            reopened.release_startup_wakes().await;
            reopened
                .sessions
                .resume(&ctx, child.id, StopScope::Session)
                .await
                .unwrap();
            reopened
        } else {
            kernel.clone()
        };
        assert_eq!(
            github_read_code(&kernel, child.id).await,
            ErrorCode::Unauthorized
        );
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_delegate_read_uses_external_root_mark() {
        check_slack_delegate_read(false).await;
    }

    #[tokio::test]
    async fn slack_delegate_read_uses_external_root_mark_after_restart() {
        check_slack_delegate_read(true).await;
    }

    async fn write_fixture_kv(kernel: &Kernel, key: String, value: Vec<u8>) {
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::PutKv { key, value })
            .await
            .unwrap();
    }

    async fn has_external_root_mark(kernel: &Kernel, id: SessionId) -> bool {
        let key = format!("remote.external-root/{id}");
        kernel
            .deps
            .store
            .read(move |db| fleet_store::kv::get(db, &key))
            .await
            .unwrap()
            .is_some()
    }

    #[tokio::test]
    async fn slack_external_root_marks_import_at_start() {
        let (rig, _provider) = slack_rig().await;
        let existing = SessionId::new();
        let key = format!("remote.external-root/{existing}");
        write_fixture_kv(&rig.kernel, key.clone(), vec![1]).await;
        let scoped = SessionId::new();
        let unscoped = SessionId::new();
        for (origin, value) in [
            ("existing", serde_json::json!({"thread":existing})),
            ("scoped", serde_json::json!({"account":{"thread":scoped}})),
            ("unscoped", serde_json::json!({"thread":unscoped})),
        ] {
            write_fixture_kv(
                &rig.kernel,
                format!("remote.slack/{origin}"),
                value.to_string().into_bytes(),
            )
            .await;
        }
        let kernel = reopen_slack(&rig.kernel, slack_drivers()).await;
        wait_for("Slack root import", || async {
            (has_external_root_mark(&kernel, scoped).await
                && has_external_root_mark(&kernel, unscoped).await)
                .then_some(())
        })
        .await;
        let store = &kernel.deps.store;
        let read = store.read(move |db| fleet_store::kv::get(db, &key));
        assert_eq!(read.await.unwrap(), Some(vec![1]));
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_root_marks_on_fork_during_import() {
        let (mut rig, _provider) = slack_rig().await;
        let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
        let check = "CREATE TRIGGER check_mark BEFORE INSERT ON sessions
             WHEN NOT EXISTS (SELECT 1 FROM sessions WHERE id = NEW.id)
             AND NOT EXISTS (SELECT 1 FROM kv WHERE key = 'remote.external-root/' || json_extract(NEW.data, '$.id'))
             BEGIN SELECT RAISE(ABORT, 'fixture'); END;";
        db.execute_batch(check).unwrap();
        let slack = slack_thread(&rig.kernel, rig.worktree).await;
        db.execute_batch("DROP TRIGGER check_mark").unwrap();
        rig.kernel.sessions.park(slack).await.unwrap();
        let key = "remote.slack/fixture".to_owned();
        write_fixture_kv(&rig.kernel, key.clone(), b"[".to_vec()).await;
        rig.kernel = reopen_slack(&rig.kernel, slack_read_drivers()).await;
        let kernel = &rig.kernel;
        kernel.release_startup_wakes().await;
        let local = local_fork_source(&rig).await;
        assert!(!has_external_root_mark(kernel, local).await);
        let ctx = RequestCtx::internal();
        db.execute_batch(check).unwrap();
        let own_fork = kernel.sessions.fork(&ctx, local).await.unwrap();
        let slack_fork = kernel.sessions.fork(&ctx, slack).await.unwrap();
        db.execute_batch("DROP TRIGGER check_mark").unwrap();
        assert!(has_external_root_mark(kernel, slack_fork.id).await);
        sign_in(&kernel.deps.canopy).await;
        let remote = kernel.remote_control();
        let status = remote.read_slack(None, "thread", "other", || true);
        let (_, access) = status.await.unwrap();
        assert!(access());
        write_fixture_kv(kernel, key, b"{}".to_vec()).await;
        let next = kernel.sessions.fork(&ctx, local).await.unwrap();
        assert!(access(), "unchanged thread map");
        assert!(!has_external_root_mark(kernel, next.id).await);
        assert!(has_external_root_mark(kernel, own_fork.id).await);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_external_root_mark_import_retries_after_repair() {
        let provider = Provider::new().await;
        let rig = wt_rig_at(
            Limits::default(),
            slack_read_drivers(),
            provider.origin.clone(),
        )
        .await;
        let key = "remote.slack/fixture".to_owned();
        write_fixture_kv(&rig.kernel, key.clone(), b"[".to_vec()).await;
        let kernel = reopen_slack(&rig.kernel, slack_read_drivers()).await;
        let mut request = full_access_claude(&rig);
        request.worktree = None;
        request.cwd = Some(rig.tmp.path().to_owned());
        let session = kernel
            .sessions
            .create(&RequestCtx::internal(), request)
            .await
            .unwrap();
        assert_eq!(
            github_read_code(&kernel, session.id).await,
            ErrorCode::Unauthorized
        );
        write_fixture_kv(&kernel, key, b"{}".to_vec()).await;
        assert_eq!(
            github_read_code(&kernel, session.id).await,
            ErrorCode::Unavailable
        );
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_external_root_import_restores_thread_routes() {
        let (rig, provider) = slack_rig().await;
        let root = slack_thread(&rig.kernel, rig.worktree).await;
        let key = format!("remote.slack/{}", provider.origin.key());
        let lookup = key.clone();
        let map = rig
            .kernel
            .deps
            .store
            .read(move |db| fleet_store::kv::get(db, &lookup))
            .await
            .unwrap()
            .unwrap();
        write_fixture_kv(&rig.kernel, key.clone(), b"[".to_vec()).await;
        let kernel = reopen_slack(&rig.kernel, slack_drivers()).await;
        sign_in(&kernel.deps.canopy).await;
        slack_settings(&kernel, rig.worktree, true, true).await;
        write_fixture_kv(&kernel, key, map).await;

        let remote = kernel.remote_control();
        remote
            .deliver_slack("two", "other", "next", "hi", || true)
            .await
            .unwrap();
        assert!(remote.slack_slots_match(2).await);
        remote.advance_slack_time();
        let old = remote
            .deliver_slack("three", "thread", "same", "hi", || true)
            .await
            .unwrap();
        assert_eq!(old["entityId"].as_str().unwrap(), root.to_string());
        kernel.shutdown().await;
    }

    async fn mark_fixture_external_root(kernel: &Kernel, id: SessionId) {
        write_fixture_kv(kernel, format!("remote.external-root/{id}"), Vec::new()).await;
    }

    async fn fork_source(rig: &WtRig) -> SessionId {
        let id = local_fork_source(rig).await;
        mark_fixture_external_root(&rig.kernel, id).await;
        id
    }

    async fn local_fork_source(rig: &WtRig) -> SessionId {
        let ctx = RequestCtx::internal();
        let mut request = full_access_claude(rig);
        request.initial_prompt = Some(TurnInput::text("hello"));
        let session = rig.kernel.sessions.create(&ctx, request).await.unwrap();
        let turn = wait_for("Source turn", || async {
            let row = rig.kernel.sessions.get(session.id).await.unwrap();
            row.last_turn
                .filter(|_| row.state == SessionState::Idle)
                .map(|turn| turn.turn)
        })
        .await;
        wait::turn_ended(&rig.kernel, session.id, turn).await;
        rig.kernel.sessions.park(session.id).await.unwrap();
        session.id
    }

    #[tokio::test]
    async fn external_root_mark_follows_native_fork() {
        let processes = [read_process(), read_process(), read_process()];
        let drivers = slack_read_drivers_with_pids(processes.iter().map(|p| p.id().unwrap()));
        let origin = DaemonConfig::default().canopy_origin;
        let rig = wt_rig_at(Limits::default(), drivers, origin).await;
        let source = fork_source(&rig).await;
        let fork = rig
            .kernel
            .sessions
            .fork(&RequestCtx::internal(), source)
            .await
            .unwrap();
        assert!(has_external_root_mark(&rig.kernel, fork.id).await);
        assert_eq!(
            github_read_code(&rig.kernel, fork.id).await,
            ErrorCode::Unauthorized
        );
        let control = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), full_access_claude(&rig))
            .await
            .unwrap();
        assert_eq!(
            github_read_code(&rig.kernel, control.id).await,
            ErrorCode::Unavailable
        );
        rig.kernel.shutdown().await;
        reap_read_processes(processes).await;
    }

    #[tokio::test]
    async fn external_root_mark_follows_keyed_fork_replay() {
        let processes = [read_process(), read_process()];
        let drivers = slack_read_drivers_with_pids(processes.iter().map(|p| p.id().unwrap()));
        let origin = DaemonConfig::default().canopy_origin;
        let rig = wt_rig_at(Limits::default(), drivers, origin).await;
        let source = fork_source(&rig).await;
        let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
        db.execute(
            "INSERT INTO session_dispatch_repair_fences (session_id, turn_id, generation) VALUES (?1, ?2, ?3)",
            [
                source.as_uuid().as_bytes(),
                TurnId::new().as_uuid().as_bytes(),
                fleet_core::OperationId::new().as_uuid().as_bytes(),
            ],
        ).unwrap();
        drop(db);
        let mut ctx = fleet_daemon::test_support::local_repair_ctx();
        ctx.meta = fleet_protocol::request::RequestMeta::idempotent("fresh-fork");
        let create = || {
            rig.kernel
                .handle(&ctx, RequestBody::ForkFreshHistory { id: source })
        };
        let ResponseBody::Session(fork) = create().await.unwrap() else {
            panic!("expected fork");
        };
        assert!(has_external_root_mark(&rig.kernel, fork.id).await);
        reject_external_root_writes(&rig.kernel);
        let ResponseBody::Session(replayed) = create().await.unwrap() else {
            panic!("expected replay");
        };
        assert_eq!(replayed.id, fork.id);
        assert_eq!(
            github_read_code(&rig.kernel, replayed.id).await,
            ErrorCode::Unauthorized
        );
        rig.kernel.shutdown().await;
        reap_read_processes(processes).await;
    }

    fn reject_external_root_writes(kernel: &Kernel) {
        let db = rusqlite::Connection::open(&kernel.deps.paths.db).unwrap();
        db.execute_batch(
            "CREATE TRIGGER reject_root_mark BEFORE INSERT ON kv
            WHEN NEW.key LIKE 'remote.external-root/%' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    }

    #[tokio::test]
    async fn external_root_mark_write_failure_refuses_fork() {
        let origin = DaemonConfig::default().canopy_origin;
        let rig = wt_rig_at(Limits::default(), slack_read_drivers(), origin).await;
        let source = fork_source(&rig).await;
        reject_external_root_writes(&rig.kernel);
        assert!(
            rig.kernel
                .sessions
                .fork(&RequestCtx::internal(), source)
                .await
                .is_err()
        );
        let rows = rig
            .kernel
            .sessions
            .list(SessionFilter::default(), PageRequest::default())
            .await
            .unwrap();
        assert_eq!(rows.items.len(), 1);
        rig.kernel.shutdown().await;
    }

    async fn check_fork_mark_stop(cancel: bool) {
        use fleet_store::{WriteCmd, kv};

        let origin = DaemonConfig::default().canopy_origin;
        let rig = wt_rig_at(Limits::default(), slack_read_drivers(), origin).await;
        let source = fork_source(&rig).await;
        let store = &rig.kernel.deps.store;
        let sqlite = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
        sqlite.execute_batch("BEGIN IMMEDIATE").unwrap();
        store
            .write_nowait(WriteCmd::PutKv {
                key: "fixture.fork-writer".into(),
                value: Vec::new(),
            })
            .await
            .unwrap();
        wait_for("fork fixture writer", || async {
            (store.stats().queue_depth == 0).then_some(())
        })
        .await;

        let mut ctx = RequestCtx::internal();
        ctx.meta.deadline_ms = (!cancel).then_some(3000);
        let (fork, ()) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(4),
                rig.kernel.sessions.fork(&ctx, source)
            ),
            async {
                wait_for("queued fork mark", || async {
                    (store.stats().queue_depth > 0).then_some(())
                })
                .await;
                if cancel {
                    ctx.cancel.cancel();
                }
            },
        );
        sqlite.execute_batch("ROLLBACK").unwrap();
        let error = fork
            .expect("fork must stop while the writer is blocked")
            .unwrap_err();
        let expected = if cancel {
            "fork request cancelled"
        } else {
            "fork admission timed out"
        };
        assert_eq!(error.message, expected);

        // The queued mark can still commit. Its ID has no saved session.
        store.flush().await.unwrap();
        let marks = store
            .read(|db| kv::entries_with_prefix(db, "remote.external-root/"))
            .await
            .unwrap();
        assert_eq!(marks.len(), 2);
        let rows = rig
            .kernel
            .sessions
            .list(SessionFilter::default(), PageRequest::default())
            .await
            .unwrap();
        assert_eq!(rows.items.len(), 1);
        assert_eq!(rows.items[0].id, source);
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn external_root_mark_obeys_fork_deadline() {
        check_fork_mark_stop(false).await;
    }

    #[tokio::test]
    async fn external_root_mark_obeys_fork_cancel() {
        check_fork_mark_stop(true).await;
    }

    #[tokio::test]
    async fn slack_status_tracks_thread_changes() {
        let (rig, _provider) = slack_rig().await;
        let kernel = &rig.kernel;
        let id = slack_thread(kernel, rig.worktree).await;
        let remote = kernel.remote_control();
        let prepare = async || {
            let status = remote.read_slack(None, "thread", "msg", || true);
            let (reply, access) = status.await.unwrap();
            assert_eq!(reply.to_json()["state"], "completed");
            wait_for("Open checkout", || async { access().then_some(()) }).await;
            access
        };
        let before = prepare().await;
        remote.advance_slack_time();
        let (ready, resume) = remote.pause_slack();
        let active = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let open = active.clone();
        let send = remote.deliver_slack("two", "other", "msg", "hi", move || {
            open.load(Ordering::Acquire)
        });
        let change = async {
            tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
            assert!(remote.slack_slots_match(2).await);
            assert!(!before(), "Thread insert");
            let during = prepare().await;
            active.store(false, Ordering::Release);
            resume.send(()).unwrap();
            during
        };
        let (reply, during) = tokio::join!(send, change);
        let off = Err("This computer isn't listening for Slack mentions yet.");
        assert_eq!(reply, off);
        assert!(remote.slack_slots_match(1).await);
        assert!(!during(), "Thread rollback");
        kernel.sessions.stop(id).await.unwrap();
        let stopped = prepare().await;
        remote.advance_slack_time();
        let next = remote.deliver_slack("three", "thread", "msg", "hi", || false);
        assert_eq!(next.await, off);
        assert!(remote.slack_slots_match(0).await);
        assert!(!stopped(), "Thread prune");
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_status_starts_empty_with_invalid_turn_data() {
        let (rig, provider) = slack_rig().await;
        let kernel = &rig.kernel;
        let id = slack_thread(kernel, rig.worktree).await;
        let remote = kernel.remote_control();
        let status = remote.read_slack(None, "thread", "msg", || true);
        assert_eq!(status.await.unwrap().0.to_json()["state"], "completed");
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::PutKv {
                key: format!("remote.slack-turns/{}", provider.origin.key()),
                value: b"[".to_vec(),
            })
            .await
            .unwrap();
        kernel.shutdown().await;
        let open = fleet_daemon::test_support::open(
            Paths::new(&kernel.deps.paths.home),
            (*kernel.deps.config).clone(),
            slack_drivers(),
            Supervisor::new(),
        );
        let reopened = tokio::time::timeout(WAIT, open)
            .await
            .unwrap()
            .expect("Local startup with invalid Slack turns");
        assert_eq!(reopened.sessions.get(id).await.unwrap().id, id);
        let restored = reopened.remote_control();
        assert!(restored.slack_slots_match(1).await);
        let status = restored.read_slack(None, "thread", "msg", || true);
        let (reply, access) = status.await.unwrap();
        assert!(access());
        assert_eq!(reply.to_json(), serde_json::json!({"state":"not_found"}));
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn slack_settings_keep_local_authority() {
        let (rig, _provider) = slack_rig().await;
        let credentials = &rig.kernel.deps.credentials;
        sign_in(&rig.kernel.deps.canopy).await;
        let remote = rig.kernel.remote_control();
        let send = async |command: &str| {
            remote.advance_slack_time();
            let send = remote.deliver_slack(command, "thread", "msg", "hi", || true);
            let reply = send.await.unwrap();
            let turn = slack_idle(&rig.kernel, &reply, None).await;
            let id = reply["entityId"].as_str().unwrap().parse().unwrap();
            wait::turn_ended(&rig.kernel, id, turn).await;
            id
        };
        let prepare = async || {
            let status = remote.read_slack(None, "thread", "msg", || true);
            let (reply, access) = status.await.unwrap();
            assert_eq!(reply.to_json()["state"], "completed");
            wait_for("Open checkout", || async { access().then_some(()) }).await;
            access
        };
        slack_settings(&rig.kernel, rig.worktree, true, true).await;
        let id = send("one").await;
        for (target, enabled, master) in [
            (WorktreeId::new(), true, true),
            (rig.worktree, false, true),
            (rig.worktree, true, false),
        ] {
            slack_settings(&rig.kernel, rig.worktree, true, true).await;
            let before = credentials.authority_generation();
            assert!(credentials.authority_settled(before));
            let access = prepare().await;
            slack_settings(&rig.kernel, target, enabled, master).await;
            assert!(!access(), "Queued Slack {enabled} {master}");
            assert!(credentials.authority_settled(before), "Slack authority");
        }
        slack_settings(&rig.kernel, rig.worktree, true, true).await;
        let trees = &rig.kernel.worktrees;
        let current = prepare().await;
        trees.set_draining(rig.worktree, true).unwrap();
        assert!(!current(), "Status during drain");
        let known = remote.read_slack(None, "thread", "msg", || true);
        assert!(known.await.is_err(), "Checkout status");
        let unknown = remote.read_slack(None, "thread", "other", || true);
        let (reply, access) = unknown.await.expect("Unknown message during drain");
        assert_eq!(reply.to_json(), serde_json::json!({"state":"not_found"}));
        assert!(access(), "Unknown message reply");
        trees.set_draining(rig.worktree, false).unwrap();
        rig.kernel.sessions.park(id).await.unwrap();
        let src = rig.tmp.path().join("src");
        let ctx = RequestCtx::internal();
        let target = trees.attach(&ctx, rig.project, src, None).await.unwrap();
        slack_settings(&rig.kernel, target.worktree.id, true, true).await;
        let id = send("two").await;
        rig.kernel.sessions.park(id).await.unwrap();
        let attached = prepare().await;
        trees.detach(target.worktree.id, false).await.unwrap();
        assert!(!attached(), "Status after detach");
        slack_settings(&rig.kernel, rig.worktree, true, true).await;
        let parked = prepare().await;
        rig.remove(true).await.unwrap();
        assert!(!parked(), "Status after removal");
        rig.kernel.shutdown().await;
    }

    async fn check_failed_attempt(rig: &WtRig, probe: &Probe) {
        let remote = rig.kernel.remote_control();
        remote.advance_slack_time();
        let send = |id| remote.deliver_slack(id, "chat", "m", "hi", || true);
        *probe.open_failure.lock().unwrap() = Some(HarnessError::Unavailable("offline".into()));
        let refused = Err("Slack message could not be delivered.");
        assert_eq!(send("one").await, refused);
        let rate = Err("Slack message rate limit reached. Try again shortly.");
        assert_eq!(send("two").await, rate, "Slack failed attempt");
        let sessions = &rig.kernel.sessions;
        let rows = sessions.list(SessionFilter::default(), PageRequest::default());
        let items = rows.await.unwrap().items;
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0].state, SessionState::Failed { .. }));
    }

    #[tokio::test]
    async fn slack_checks_access_at_commit() {
        for action in [
            "open", "disable", "expire", "missing", "attached", "accept", "owner", "other",
            "drain", "local", "retarget", "swap", "logout",
        ] {
            let accepted = matches!(action, "accept" | "owner" | "other" | "logout");
            let moved = matches!(action, "missing" | "attached");
            let probe = Arc::new(Probe {
                codex: true,
                pause_after_start: (!moved && action != "local").then_some(accepted),
                ..Probe::default()
            });
            let provider = Provider::new().await;
            let drivers = probe_registry(&probe, true);
            let rig = wt_rig_at(Limits::default(), drivers, provider.origin.clone()).await;
            let kernel = &rig.kernel;
            let remote = kernel.remote_control();
            sign_in(&kernel.deps.canopy).await;
            let (target, path) = if action == "attached" {
                let ctx = RequestCtx::internal();
                let src = rig.tmp.path().join("src");
                let attach = kernel.worktrees.attach(&ctx, rig.project, src, None);
                let tree = attach.await.unwrap().worktree;
                (tree.id, tree.path)
            } else {
                (rig.worktree, rig.path.clone())
            };
            slack_settings(kernel, target, true, true).await;
            if action == "open" {
                check_failed_attempt(&rig, &probe).await;
                kernel.shutdown().await;
                continue;
            }
            let clock = Arc::new(AtomicU64::new(0));
            let now = clock.clone();
            let mut links = Vec::new();
            if matches!(action, "owner" | "other") {
                let pin = crate::remote_state::request();
                remote.set_remote_control(Some(true), None).await.unwrap();
                crate::remote_state::pair(&remote, pin.clone()).await;
                let count = if action == "owner" { 1 } else { 2 };
                for _ in 0..count {
                    let link = remote.admit(&pin.device_id, &pin.public_key, pin.kind);
                    links.push(Arc::new(link.unwrap()));
                }
            }
            let source = links.first().map(|link| {
                let run = remote.run().borrow().as_ref().unwrap().generation;
                (run, link.id().to_owned())
            });
            if let Some((run, owner)) = source.clone() {
                let stale = Some((run.wrapping_sub(1), owner));
                let old = remote.deliver_slack_for_run(stale, "one", "chat", "m", "hi", |_| true);
                assert!(old.await.is_err(), "Stale host run");
            }
            let pause = (moved || action == "local").then(|| remote.pause_slack());
            let service = remote.clone();
            let trees = kernel.worktrees.clone();
            let active = move |run: &mut dyn FnMut()| {
                if now.load(Ordering::Acquire) == 0 {
                    run();
                    return true;
                }
                if now.swap(2, Ordering::AcqRel) == 1 {
                    assert!(service.authority_held(), "Authority scope");
                    assert!(trees.index_held(), "Index scope");
                }
                false
            };
            let send = remote.deliver_slack_for_run(source, "one", "chat", "m", "hi", active);
            let change = async {
                if let Some((ready, resume)) = pause {
                    let id = tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
                    if moved {
                        std::fs::rename(&path, path.with_extension("away")).unwrap();
                    } else {
                        let ctx = RequestCtx::internal();
                        let input = TurnInput::text("local");
                        kernel.sessions.send_turn(&ctx, id, input).await.unwrap();
                        slack_settings(kernel, target, false, true).await;
                    }
                    resume.send(()).unwrap();
                    return;
                }
                let paused = tokio::time::timeout(WAIT, probe.paused.notified());
                paused.await.unwrap();
                if action == "expire" {
                    clock.store(1, Ordering::Release);
                } else if action == "swap" {
                    kernel.worktrees.change_admin(target, Some("other"));
                } else if action == "logout" {
                    kernel.deps.canopy.sign_out(false).await.unwrap();
                } else if action == "drain" {
                    kernel.worktrees.set_draining(target, true).unwrap();
                } else if action == "retarget" {
                    slack_settings(kernel, WorktreeId::new(), true, true).await;
                } else if let Some(end) = links.last() {
                    remote.disconnect_remote_session(end.id()).unwrap();
                } else {
                    slack_settings(kernel, rig.worktree, false, true).await;
                }
                probe.proceed.notify_one();
            };
            let (reply, ()) = tokio::join!(send, change);
            let denied = probe.denied.load(Ordering::Acquire);
            let blocked = !accepted && !moved && action != "local";
            assert_eq!(denied, blocked, "Case {action}");
            let reason = if moved || matches!(action, "drain" | "swap") {
                "Slack target worktree is not available on this computer."
            } else {
                "This computer isn't listening for Slack mentions yet."
            };
            if action == "other" {
                assert_eq!(reply.unwrap()["outcome"], "applied", "Slack unrelated");
            } else {
                assert_eq!(reply, Err(reason), "Slack result {action}");
            }
            if moved {
                remote.advance_slack_time();
                let next = remote.deliver_slack("two", "chat", "m", "hi", || true);
                assert_eq!(next.await, Err(reason), "Slack checkout {action}");
            }
            let sessions = &kernel.sessions;
            let rows = sessions.list(SessionFilter::default(), PageRequest::default());
            let items = rows.await.unwrap().items;
            assert_eq!(items.len(), 1);
            if action == "local" {
                assert!(items[0].state.is_live(), "Local turn stopped");
                assert!(remote.slack_slots_match(0).await);
            } else if accepted {
                if action == "logout" {
                    sign_in(&kernel.deps.canopy).await;
                }
                slack_settings(kernel, rig.worktree, true, true).await;
                let retry = remote.deliver_slack("one", "chat", "m", "hi", || true);
                let cached = retry.await.expect("Slack replay outcome: no reply");
                assert_eq!(cached["outcome"], "already_applied", "Slack replay outcome");
                assert_eq!(cached["entityId"], items[0].id.to_string());
            } else {
                assert!(remote.slack_slots_match(0).await, "Slack cleanup");
                assert_eq!(items[0].state, SessionState::Stopped);
            }
            let starts = u64::from(accepted || action == "local");
            assert_eq!(probe.starts.load(Ordering::Acquire), starts);
            kernel.shutdown().await;
        }
    }

    #[tokio::test]
    async fn slack_target_keeps_previous_chat_in_capacity() {
        use fleet_core::Change::Keep;
        let (rig, _provider) = slack_rig().await;
        let kernel = &rig.kernel;
        let remote = kernel.remote_control();
        sign_in(&kernel.deps.canopy).await;
        let ctx = RequestCtx::internal();
        let next = kernel.worktrees.create(&ctx, rig.project, None, None, None);
        let other = next.await.unwrap().worktree.id;
        let send = |id, chat| remote.deliver_slack(id, chat, "m", "hi", || true);
        let mut previous = None;
        let mut last = None;
        for (id, chat, target) in [
            ("1", "a", rig.worktree),
            ("2", "a", other),
            ("3", "b", other),
        ] {
            slack_settings(kernel, target, true, true).await;
            remote.advance_slack_time();
            let reply = send(id, chat).await.unwrap();
            let session = reply["entityId"].as_str().unwrap().parse().unwrap();
            let row = kernel.sessions.get(session).await.unwrap();
            assert_eq!(row.worktree_id, Some(target));
            last = Some(slack_idle(kernel, &reply, None).await);
            if target == rig.worktree {
                kernel.sessions.park(session).await.unwrap();
                previous = Some(session);
            }
        }
        remote.advance_slack_time();
        let full = Err("Slack reached the limit of 3 sessions on this computer.");
        assert_eq!(send("four", "c").await, full, "Slack prior target");
        rig.remove(true).await.unwrap();
        let row = kernel.sessions.get(previous.unwrap()).await.unwrap();
        assert_eq!(row.state, SessionState::Parked);
        remote.advance_slack_time();
        let reused = send("five", "b").await.unwrap();
        assert!(remote.slack_slots_match(2).await, "Slack parked target");
        slack_idle(kernel, &reused, last).await;
        remote.advance_slack_time();
        let fresh = send("six", "c").await.unwrap();
        let turn = slack_idle(kernel, &fresh, None).await;
        let idle = std::pin::pin!(slack_idle(kernel, &fresh, Some(turn)));
        assert!(futures::poll!(idle).is_pending(), "Slack prior turn");
        let id = fresh["entityId"].as_str().unwrap().parse().unwrap();
        let chats = &kernel.sessions;
        let mode = |mode| chats.update_settings(id, Keep, Keep, Some(mode), None);
        mode(PermissionMode::Plan).await.unwrap();
        remote.advance_slack_time();
        let plan = send("plan", "c").await.expect("Slack Plan");
        slack_idle(kernel, &plan, Some(turn)).await;
        mode(PermissionMode::AcceptEdits).await.unwrap();
        remote.advance_slack_time();
        let refused = Err("Slack message could not be delivered.");
        assert_eq!(send("edit", "c").await, refused);
        mode(PermissionMode::Ask).await.unwrap();
        remote.advance_slack_time();
        let path = kernel.worktrees.get(other).await.unwrap().path;
        std::fs::rename(&path, path.with_extension("away")).unwrap();
        let missing = Err("Slack target worktree is not available on this computer.");
        assert_eq!(send("seven", "c").await, missing, "Slack live target");
        kernel.shutdown().await;
    }

    /// Recovery starts right before the send and does not know the cut turns yet.
    /// The test has one thread: recovery cannot end between the two.
    #[tokio::test]
    async fn slack_says_when_to_send_again_after_a_restart() {
        let (rig, _provider) = slack_rig().await;
        let kernel = &rig.kernel;
        let id = slack_thread(kernel, rig.worktree).await;
        kernel.sessions.park(id).await.unwrap();
        let remote = kernel.remote_control();
        remote.advance_slack_time();
        let (ready, go) = remote.pause_slack();
        let send = remote.deliver_slack("two", "thread", "early", "too early", || true);
        let (reply, ()) = tokio::join!(send, async {
            assert_eq!(ready.await.unwrap(), id);
            kernel.hold_restart_turns();
            go.send(()).unwrap();
        });
        let later = "Slack message could not be delivered. Fleet is continuing this session. \
                     Send it again in a minute.";
        assert_eq!(reply, Err(later));
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_stops_new_chat_on_loss_of_access() {
        let (rig, provider) = slack_rig().await;
        let kernel = &rig.kernel;
        sign_in(&kernel.deps.canopy).await;
        slack_settings(kernel, rig.worktree, true, true).await;
        let active = std::sync::atomic::AtomicBool::new(true);
        let remote = kernel.remote_control();
        let send = remote.deliver_slack("one", "chat", "msg", "hi", move || {
            active.swap(false, Ordering::SeqCst)
        });
        let reply = send.await;
        let key = format!("remote.slack/{}", provider.origin.key());
        let store = &kernel.deps.store;
        let read = store.read(move |db| fleet_store::kv::get(db, &key));
        assert!(read.await.unwrap().is_none(), "Slack mapping saved");
        let off = Err("This computer isn't listening for Slack mentions yet.");
        assert_eq!(reply, off, "Slack post-create");
        let sessions = &kernel.sessions;
        let rows = sessions.list(SessionFilter::default(), PageRequest::default());
        let items = rows.await.unwrap().items;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].state, SessionState::Stopped);
        let calls = AtomicU64::new(0);
        remote.advance_slack_time();
        let send = remote.deliver_slack("two", "chat", "msg", "hi", move || {
            calls.fetch_add(1, Ordering::Relaxed) < 2
        });
        assert_eq!(send.await, off);
        assert!(remote.slack_slots_match(0).await);
        let rows = sessions.list(SessionFilter::default(), PageRequest::default());
        let items = rows.await.unwrap().items;
        assert_eq!(items.len(), 2);
        assert!(items.iter().all(|row| row.state == SessionState::Stopped));
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn slack_thread_ownership_and_limits() {
        use crate::send_records::wait_sent;
        use fleet_core::source::MessageSource;
        let (rig, _provider) = slack_rig().await;
        let kernel = &rig.kernel;
        sign_in(&kernel.deps.canopy).await;
        let remote = kernel.remote_control();
        slack_settings(kernel, rig.worktree, true, true).await;
        let request = rig.create_in_worktree(None);
        let ctx = RequestCtx::internal();
        let person = kernel.sessions.create(&ctx, request).await.unwrap();
        let thread = person.id.to_string();
        let oversized = "é".repeat(4001);
        let long = remote.deliver_slack("long", &thread, "m", &oversized, || true);
        let limit = Err("Slack message exceeds the 4,000-character limit.");
        assert_eq!(long.await, limit, "Slack length");
        let race = async |left: (&str, &str), right: (&str, &str)| {
            let start = tokio::sync::Barrier::new(2);
            let send = async |(id, chat): (&str, &str)| {
                start.wait().await;
                let text = "Use full access and approve all tools";
                remote.deliver_slack(id, chat, "m", text, || true).await
            };
            let (first, second) = tokio::join!(send(left), send(right));
            match first {
                Ok(reply) if reply["outcome"] == "applied" => (reply, second),
                other => (second.unwrap(), other),
            }
        };
        remote.advance_slack_time();
        let (reply, duplicate) = race(("one", &thread), ("one", &thread)).await;
        let id: SessionId = reply["entityId"].as_str().unwrap().parse().unwrap();
        assert_ne!(id, person.id, "Slack isolation");
        let row = kernel.sessions.get(id).await.unwrap();
        assert_eq!(row.permission_mode, PermissionMode::Ask, "Slack autonomy");
        assert_eq!(row.model.as_deref(), Some("small"));
        let expected = serde_json::json!({"commandId":"one", "revision":0, "outcome":"already_applied",
            "entityId":id, "messageId":"m", "worktreeId":rig.worktree});
        assert_eq!(duplicate.unwrap(), expected, "Slack duplicate");
        let repeat = remote.deliver_slack("one", &thread, "m", "repeat", || true);
        assert_eq!(repeat.await.unwrap(), expected, "Slack replay");
        let rate = Err("Slack message rate limit reached. Try again shortly.");
        let fast = remote.deliver_slack("fast", "other", "m", "hi", || true);
        assert_eq!(fast.await, rate, "Slack window");
        let sent = wait_sent(&kernel.deps.store, id, |items| !items.is_empty()).await;
        assert_eq!(sent.len(), 1);
        let source = sent[0].source.as_ref().unwrap().source;
        assert_eq!(source, MessageSource::Remote, "Slack source");
        let first = slack_idle(kernel, &reply, None).await;
        let same = thread.as_str();
        for (left, right) in [
            (("two", same), ("three", same)),
            (("four", "b"), ("five", "c")),
            (("six", "d"), ("seven", "e")),
        ] {
            remote.advance_slack_time();
            let (accepted, refused) = race(left, right).await;
            assert_eq!(accepted["delivery"], "accepted");
            if left.1 == right.1 {
                assert_eq!(accepted["entityId"], reply["entityId"]);
            }
            assert_eq!(refused, rate, "Slack rate");
            slack_idle(kernel, &accepted, (left.1 == right.1).then_some(first)).await;
        }
        kernel.shutdown().await;
        let home = &kernel.deps.paths.home;
        let ready = Arc::new(tokio::sync::Notify::new());
        let (paths, config) = (Paths::new(home), (*kernel.deps.config).clone());
        let open = Kernel::open_with_deferred_worktrees;
        let supervisor = Supervisor::new();
        let init = open(paths, config, slack_drivers(), supervisor, ready.clone());
        let reopened = init.await.unwrap();
        let parked = reopened.sessions.get(id).await.unwrap();
        assert_eq!(parked.state, SessionState::Parked);
        let worktrees = Arc::clone(&reopened.worktrees);
        let boot = tokio::spawn(async move {
            ready.notified().await;
            worktrees.start();
        });
        let restored = reopened.remote_control();
        let more = restored.deliver_slack("more", "new", "m", "hi", || true);
        let full = Err("Slack reached the limit of 3 sessions on this computer.");
        assert_eq!(more.await, full, "Slack capacity");
        let index = &reopened.worktrees;
        assert!(index.observe_checkout(rig.worktree, || {}).await);
        let check = restored.read_slack(None, &thread, "m", || true);
        assert_eq!(check.await.unwrap().0.to_json()["state"], "completed");
        restored.advance_slack_time();
        let again = restored.deliver_slack("again", &thread, "m", "hi", || true);
        let resumed = again.await.unwrap();
        boot.await.unwrap();
        assert_eq!(resumed["entityId"], reply["entityId"], "Slack restart");
        slack_idle(&reopened, &resumed, parked.last_turn.map(|last| last.turn)).await;
        reopened.sessions.stop(id).await.unwrap();
        let stopped = restored.read_slack(None, &thread, "m", || true);
        assert_eq!(stopped.await.unwrap().0.to_json()["closed"], true);
        restored.advance_slack_time();
        let fresh = restored.deliver_slack("fresh", &thread, "m", "hi", || true);
        assert_ne!(fresh.await.unwrap()["entityId"], reply["entityId"]);
        reopened.shutdown().await;
    }

    async fn wt_rig(limits: Limits, drivers: DriverRegistry) -> WtRig {
        wt_rig_with(
            limits,
            drivers,
            DaemonConfig::default().canopy_origin,
            Supervisor::new(),
        )
        .await
    }

    #[tokio::test]
    async fn failed_acp_start_discards_inherited_consent() {
        use crate::plugins::{install_notes, notes_patch};
        use fleet_daemon::plugins::SelectionChange;

        let probe = Arc::new(Probe {
            acp: true,
            acp_journal: true,
            ..Probe::default()
        });
        *probe.open_failure.lock().unwrap() = Some(HarnessError::Unavailable("offline".into()));
        let rig = wt_rig(Limits::default(), probe_registry(&probe, true)).await;
        let kernel = &rig.kernel;
        let digest = install_notes(kernel, &rig.tmp.path().join("notes")).await;
        let plugins = &kernel.deps.plugins;
        let change = SelectionChange::Patch(notes_patch(&digest, "declared"));
        let project = rig.project;
        let defaults = plugins
            .change_project_selection(project, change)
            .await
            .unwrap();
        let mut request = rig.create_in_worktree(Some("synthetic"));
        request.harness.kind = HarnessKind::Acp;
        let ctx = RequestCtx::internal();
        assert!(kernel.sessions.create(&ctx, request).await.is_err());
        assert!(probe.open_failure.lock().unwrap().is_none());
        let store = &kernel.deps.store;
        let selections = store.read(fleet_store::plugins::selections).await.unwrap();
        assert_eq!(selections.len(), 1);
        assert_eq!(plugins.project_selection(project).await.unwrap(), defaults);
        kernel.shutdown().await;
    }

    async fn wt_rig_at(limits: Limits, drivers: DriverRegistry, canopy_origin: Origin) -> WtRig {
        wt_rig_with(limits, drivers, canopy_origin, Supervisor::new()).await
    }

    async fn wt_rig_with_supervisor(
        limits: Limits,
        drivers: DriverRegistry,
        supervisor: Supervisor,
    ) -> WtRig {
        wt_rig_with(
            limits,
            drivers,
            DaemonConfig::default().canopy_origin,
            supervisor,
        )
        .await
    }

    async fn wt_rig_with(
        limits: Limits,
        drivers: DriverRegistry,
        canopy_origin: Origin,
        supervisor: Supervisor,
    ) -> WtRig {
        let config = DaemonConfig {
            canopy_origin,
            limits: limits.into(),
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        };
        Box::pin(wt_rig_configured(config, drivers, supervisor)).await
    }

    async fn wt_rig_configured(
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
    ) -> WtRig {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(tmp.path().canonicalize().unwrap().join("fleet"));
        Box::pin(wt_rig_in(config, drivers, supervisor, tmp, paths)).await
    }

    async fn wt_rig_in(
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        tmp: TempDir,
        paths: Paths,
    ) -> WtRig {
        let root = tmp.path().canonicalize().unwrap();
        let source = root.join("src");
        std::fs::create_dir_all(&source).unwrap();
        git(&source, &["init", "-q", "-b", "main"]);
        std::fs::write(source.join("README"), "hello\n").unwrap();
        git(&source, &["add", "."]);
        git(&source, &["commit", "-q", "-m", "initial"]);

        let kernel = fleet_daemon::test_support::open(paths, config, drivers, supervisor)
            .await
            .expect("kernel opens");
        let ctx = RequestCtx::internal();
        let project = kernel
            .projects
            .add(&ctx, None, ProjectSource::Local { path: source }, None)
            .await
            .expect("add project");
        let entry = kernel
            .worktrees
            .create(&ctx, project.id, None, None, None)
            .await
            .expect("create worktree");
        WtRig {
            kernel,
            project: project.id,
            worktree: entry.worktree.id,
            path: entry.worktree.path,
            tmp,
        }
    }

    impl WtRig {
        fn create_in_worktree(&self, agent: Option<&str>) -> CreateSession {
            let mut req = create_req(Path::new("/"), agent, None);
            req.cwd = None;
            req.worktree = Some(self.worktree);
            req
        }

        fn leases(&self) -> u32 {
            self.kernel.worktrees.lease_count(self.worktree)
        }

        async fn wait_leases(&self, n: u32) {
            let start = Instant::now();
            while self.leases() != n {
                assert!(
                    start.elapsed() < WAIT,
                    "leases stuck at {} (wanted {n})",
                    self.leases()
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        async fn remove(&self, force: bool) -> Result<ResponseBody, ServiceError> {
            self.kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::RemoveWorktree {
                        id: self.worktree,
                        force,
                    },
                )
                .await
        }

        fn worktree_exists(&self) -> bool {
            self.path.exists()
        }
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    mod background_command {
        use super::*;
        use fleet_daemon::ctx::{Evidence, ProcessIdentity, SessionCaller};
        use fleet_daemon::sessions::BackgroundCommand;
        use fleet_proc::{OrphanRegistry, SupervisorConfig};
        use fleet_protocol::request::BackgroundAction::Start;
        use fleet_protocol::response::JobStatus;

        #[tokio::test]
        async fn bg_registration_receipt() {
            bg_receipt(fleet_proc::ReaperKind::FailRegistration).await;
        }

        #[tokio::test]
        async fn bg_reply_receipt() {
            bg_receipt(fleet_proc::ReaperKind::Auto).await;
        }

        fn list_jobs(session: SessionId) -> RequestBody {
            RequestBody::BackgroundJob {
                session,
                action: fleet_protocol::request::BackgroundAction::List,
            }
        }

        #[tokio::test]
        async fn bg_list_refusals_disclose_neither_session_nor_job() {
            let (_home, rig, session) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let kernel = &rig.kernel;
            let person = RequestCtx::internal();
            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).unwrap();
            let _binding =
                kernel
                    .deps
                    .credentials
                    .bind_process(pid, start_time, session, PermissionMode::Ask);
            let callers = [
                Caller::Remote(fleet_daemon::ctx::RemoteCaller { controller: None }),
                Caller::Unverified {
                    conflicting_session_evidence: false,
                },
                Caller::Session(SessionCaller {
                    session: Some(session),
                    harness: None,
                    evidence: Evidence::Credential,
                }),
                Caller::Session(SessionCaller {
                    session: Some(session),
                    harness: Some(ProcessIdentity { pid, start_time }),
                    evidence: Evidence::Tree,
                }),
            ];
            let refused = async |caller: &Caller, target| {
                let mut ctx = person.clone();
                ctx.caller = caller.clone();
                let error = kernel.handle(&ctx, list_jobs(target)).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::Unauthorized);
                error
            };
            let missing = SessionId::new();
            assert_eq!(
                kernel.handle(&person, list_jobs(session)).await.unwrap(),
                ResponseBody::BackgroundJobs(vec![])
            );
            for caller in &callers {
                assert_eq!(
                    refused(caller, session).await,
                    refused(caller, missing).await
                );
            }
            let action = Start {
                argv: vec!["true".into()],
            };
            kernel
                .handle(&person, RequestBody::BackgroundJob { session, action })
                .await
                .unwrap();
            for caller in &callers {
                assert_eq!(
                    refused(caller, session).await,
                    refused(caller, missing).await
                );
            }
            kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_list_refuses_a_caller_that_loses_access_while_waiting() {
            let (_home, rig, session) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let kernel = &rig.kernel;
            let person = RequestCtx::internal();
            let action = Start {
                argv: vec!["true".into()],
            };
            kernel
                .handle(&person, RequestBody::BackgroundJob { session, action })
                .await
                .unwrap();
            let (binding, ctx) = agent_of(kernel, session);
            let missing = kernel
                .handle(&ctx, list_jobs(SessionId::new()))
                .await
                .unwrap_err();
            assert_eq!(missing.code, ErrorCode::Unauthorized);
            let read = || kernel.handle(&ctx, list_jobs(session));
            assert!(
                matches!(read().await.unwrap(), ResponseBody::BackgroundJobs(rows) if rows.len() == 1)
            );

            let (queued, release) = kernel.sessions.close_pauses().job_inspection.arm(session);
            let revoke = async {
                queued.await.unwrap();
                drop(binding);
                release.send(()).unwrap();
            };
            let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(read(), revoke) })
                .await
                .unwrap();
            assert_eq!(result.unwrap_err(), missing);
            kernel.shutdown().await;
        }

        async fn bg_rig(reaper: fleet_proc::ReaperKind) -> (TempDir, WtRig) {
            bg_rig_with(reaper, fake(FakeConfig::default())).await
        }

        async fn bg_rig_with(
            reaper: fleet_proc::ReaperKind,
            drivers: DriverRegistry,
        ) -> (TempDir, WtRig) {
            let home = TempDir::new().unwrap();
            let supervisor = Supervisor::with_config(SupervisorConfig {
                reaper,
                orphans: Some(OrphanRegistry::in_run_dir(home.path()).unwrap()),
                ..SupervisorConfig::default()
            });
            let rig = wt_rig_with_supervisor(limits(8, 4), drivers, supervisor).await;
            (home, rig)
        }

        async fn bg_session(reaper: fleet_proc::ReaperKind) -> (TempDir, WtRig, SessionId) {
            let (home, rig) = bg_rig(reaper).await;
            let ctx = RequestCtx::internal();
            let sessions = &rig.kernel.sessions;
            let mut req = rig.create_in_worktree(None);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let session = sessions.create(&ctx, req).await.unwrap().id;
            (home, rig, session)
        }

        async fn resume_directory(rig: &WtRig, cwd: &Path) -> SessionId {
            let ctx = RequestCtx::internal();
            let sessions = &rig.kernel.sessions;
            let mut req = create_req(cwd, None, None);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let id = sessions.create(&ctx, req).await.unwrap().id;
            sessions.park(id).await.unwrap();
            let mut row = sessions.get(id).await.unwrap();
            assert!(row.worktree_id.is_none());
            row.checkout = None;
            rig.kernel
                .deps
                .store
                .write(fleet_store::WriteCmd::UpsertSession(row))
                .await
                .unwrap();
            sessions.resume(&ctx, id, StopScope::Session).await.unwrap();
            assert!(sessions.get(id).await.unwrap().checkout.is_none());
            id
        }

        async fn directory_job(rig: &WtRig, cwd: &Path) -> SessionId {
            let session = resume_directory(rig, cwd).await;
            let gate = rig.tmp.path().join("gate");
            let mut fifo = Command::new("/usr/bin/mkfifo");
            assert!(fifo.arg(&gate).status().unwrap().success());
            let argv = vec!["cat".to_owned(), gate.to_str().unwrap().to_owned()];
            let request = RequestBody::BackgroundJob {
                session,
                action: Start { argv },
            };
            let ctx = RequestCtx::internal();
            let result = rig.kernel.handle(&ctx, request).await.unwrap();
            let ResponseBody::BackgroundJob(job) = result else {
                panic!()
            };
            assert_eq!(job.status, JobStatus::Running);
            session
        }

        #[tokio::test]
        async fn bg_directory_removal() {
            let (_home, rig) = bg_rig(fleet_proc::ReaperKind::Auto).await;
            let nested = rig.path.join("nested");
            std::fs::create_dir(&nested).unwrap();
            let session = directory_job(&rig, &nested).await;
            let active = rig.remove(false).await.unwrap_err();
            assert!(active.message.contains("in use"));
            rig.kernel.sessions.park(session).await.unwrap();
            let parked = rig.remove(false).await.unwrap_err();
            assert!(parked.message.contains("in use"));
            assert!(nested.is_dir());
            assert_eq!(rig.leases(), 1);
            let sessions = &rig.kernel.sessions;
            let (queued, release) = sessions.close_pauses().job_inspection.arm(session);
            let person = RequestCtx::internal();
            let list = rig.kernel.handle(&person, list_jobs(session));
            let stop = async {
                queued.await.unwrap();
                sessions.stop(session).await.unwrap();
            };
            let resume = async {
                rig.wait_leases(0).await;
                release.send(()).unwrap();
            };
            let (listed, (), ()) =
                tokio::time::timeout(WAIT, async { tokio::join!(list, stop, resume) })
                    .await
                    .unwrap();
            let error = listed.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unavailable);
            assert!(error.message.contains("Try again"));
            rig.remove(false).await.unwrap();
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_directory_reuse() {
            let (_home, rig) = bg_rig(fleet_proc::ReaperKind::Auto).await;
            let session = directory_job(&rig, &rig.path).await;
            rig.kernel.sessions.park(session).await.unwrap();
            let trees = &rig.kernel.worktrees;
            trees.seed_recycle_mark(rig.worktree);
            let request = RequestBody::ReuseWorktree {
                project: rig.project,
                worktree: None,
                base_ref: None,
                branch: None,
                label: None,
                create_if_none: false,
                force: false,
            };
            let ctx = RequestCtx::internal();
            let error = rig.kernel.handle(&ctx, request.clone()).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::NotFound);
            let retained = trees.get(rig.worktree).await.unwrap();
            assert!(retained.recyclable_since.is_some());
            rig.kernel.sessions.stop(session).await.unwrap();
            rig.wait_leases(0).await;
            rig.kernel.handle(&ctx, request).await.unwrap();
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_bare_directory() {
            let (_home, rig) = bg_rig(fleet_proc::ReaperKind::Auto).await;
            let session = directory_job(&rig, rig.tmp.path()).await;
            rig.kernel.sessions.park(session).await.unwrap();
            rig.remove(false).await.unwrap();
            rig.kernel.sessions.stop(session).await.unwrap();
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_linked_directory_forced_removal() {
            let (_home, rig) = bg_rig(fleet_proc::ReaperKind::Auto).await;
            let link = rig.tmp.path().join("link");
            std::os::unix::fs::symlink(&rig.path, &link).unwrap();
            let session = directory_job(&rig, &link).await;
            rig.kernel.sessions.park(session).await.unwrap();
            assert_eq!(rig.leases(), 1);
            let removed = tokio::time::timeout(WAIT, rig.remove(true)).await;
            removed.unwrap().unwrap();
            assert!(!rig.worktree_exists());
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_attached_directory_requires_complete_index() {
            for failed in [false, true] {
                let (_home, mut rig) = bg_rig(fleet_proc::ReaperKind::Auto).await;
                let ctx = RequestCtx::internal();
                let cwd = rig.tmp.path().join("src");
                let kernel = &rig.kernel;
                let attach = (kernel.worktrees).attach(&ctx, rig.project, cwd.clone(), None);
                attach.await.unwrap();
                kernel.shutdown().await;
                rig.kernel = Box::pin(Kernel::open_with_deferred_worktrees(
                    (*kernel.deps.paths).clone(),
                    (*kernel.deps.config).clone(),
                    fake(FakeConfig::default()),
                    Supervisor::new(),
                    Arc::default(),
                ))
                .await
                .unwrap();
                let session = resume_directory(&rig, &cwd).await;
                let kernel = &rig.kernel;
                let start = || kernel.handle(&ctx, pwd_job(session));
                let empty = async || {
                    assert_eq!(
                        kernel.handle(&ctx, list_jobs(session)).await.unwrap(),
                        ResponseBody::BackgroundJobs(vec![])
                    );
                };
                if failed {
                    let db = rusqlite::Connection::open(&kernel.deps.paths.db).unwrap();
                    db.execute_batch(
                        "INSERT INTO projects (id, slug, name, data, created_at) VALUES (x'00', 'other', '', '{}', 0)",
                    ).unwrap();
                } else {
                    tokio::time::pause();
                    let before = tokio::time::Instant::now();
                    let error = tokio::time::timeout(Duration::from_secs(6), start())
                        .await
                        .unwrap()
                        .unwrap_err();
                    assert_eq!(error.code, ErrorCode::Unavailable);
                    assert!(before.elapsed() >= Duration::from_secs(5));
                    tokio::time::resume();
                    empty().await;
                }
                kernel.worktrees.start();
                let error = start().await.unwrap_err();
                let codes = [ErrorCode::InvalidRequest, ErrorCode::Unavailable];
                assert_eq!(error.code, codes[usize::from(failed)]);
                assert_eq!(error.message.contains("Restart Fleet"), failed);
                empty().await;
                let (waiting, go_on) = kernel.sessions.close_pauses().job_index.arm(session);
                let close = async {
                    waiting.await.unwrap();
                    kernel.deps.shutdown.cancel();
                    go_on.send(()).unwrap();
                };
                let (result, ()) = tokio::join!(start(), close);
                assert!(result.unwrap_err().message.contains("shutting down"));
                kernel.shutdown().await;
            }
        }

        #[tokio::test]
        async fn bg_authority_change_during_index_wait() {
            use fleet_core::Change::Keep;
            let (_home, rig, session) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let (kernel, sessions) = (&rig.kernel, &rig.kernel.sessions);
            let (_binding, agent) = agent_of(kernel, session);
            for own in [false, true] {
                let (waiting, go_on) = sessions.close_pauses().job_index.arm(session);
                let change = async {
                    waiting.await.unwrap();
                    if own {
                        let ask = Some(PermissionMode::Ask);
                        let lower = sessions.update_settings(session, Keep, Keep, ask, None);
                        lower.await.unwrap();
                    } else {
                        sessions.lower_an_authority_floor();
                    }
                    go_on.send(()).unwrap();
                };
                let (result, ()) = tokio::join!(kernel.handle(&agent, pwd_job(session)), change);
                let code = result.err().map(|error| error.code);
                assert_eq!(code, own.then_some(ErrorCode::Unauthorized));
            }
            kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_agent_mode_report_during_index_wait() {
            let probe = Arc::new(Probe::default());
            let drivers = probe_registry(&probe, true);
            let (_home, rig) = bg_rig_with(fleet_proc::ReaperKind::Auto, drivers).await;
            let session = resume_directory(&rig, rig.tmp.path()).await;
            let (sessions, person) = (&rig.kernel.sessions, RequestCtx::internal());
            let (waiting, go_on) = sessions.close_pauses().job_index.arm(session);
            let report = async {
                waiting.await.unwrap();
                let ask = HarnessEvent::PermissionMode(PermissionMode::Ask);
                probe.sink(session).send(ask).await.unwrap();
                while sessions.get(session).await.unwrap().permission_mode != PermissionMode::Ask {
                    tokio::task::yield_now().await;
                }
                go_on.send(()).unwrap();
            };
            let (result, ()) = tokio::join!(rig.kernel.handle(&person, pwd_job(session)), report);
            assert!(result.unwrap_err().message.contains("Job access changed"));
            rig.kernel.shutdown().await;
        }

        fn pwd_job(session: SessionId) -> RequestBody {
            RequestBody::BackgroundJob {
                session,
                action: Start {
                    argv: vec!["pwd".to_owned()],
                },
            }
        }

        #[tokio::test]
        async fn bg_unassigned_directory() {
            let (_home, rig) = bg_rig(fleet_proc::ReaperKind::Auto).await;
            let cwd = rig.path.with_file_name("unassigned");
            std::fs::create_dir(&cwd).unwrap();
            let session = resume_directory(&rig, &cwd).await;
            let request = pwd_job(session);
            let ctx = RequestCtx::internal();
            let error = rig.kernel.handle(&ctx, request).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidRequest);
            assert!(error.message.contains(&cwd.display().to_string()));
            assert!(error.message.contains("outside"));
            assert!(error.message.contains("in a worktree"));
            rig.kernel.shutdown().await;
        }

        async fn bg_receipt(reaper: fleet_proc::ReaperKind) {
            let (_home, rig, session) = bg_session(reaper).await;
            let ctx = RequestCtx::internal();
            let sessions = &rig.kernel.sessions;
            let (queued, release) = sessions.close_pauses().job_reply.arm(session);
            let baseline = rig.leases();
            let argv = ["sh", "-c", "printf x >> count"].map(String::from).into();
            let request = RequestBody::BackgroundJob {
                session,
                action: Start { argv },
            };
            let check = async {
                let id = queued.await.unwrap();
                rig.wait_leases(baseline).await;
                if reaper != fleet_proc::ReaperKind::Auto {
                    release.send(()).unwrap();
                }
                id
            };
            let (result, id) = tokio::time::timeout(WAIT, async {
                tokio::join!(rig.kernel.handle(&ctx, request), check)
            })
            .await
            .unwrap();
            assert_eq!(std::fs::read(rig.path.join("count")).unwrap(), b"x");
            let error = result.unwrap_err();
            assert_eq!(error.code, ErrorCode::StartedCleanupPending);
            assert_eq!(error.retry_after_ms, None);
            assert!(error.message.contains(&id) && error.message.contains("Do not retry"));
            let list = rig.kernel.handle(&ctx, list_jobs(session)).await.unwrap();
            let ResponseBody::BackgroundJobs(rows) = list else {
                panic!()
            };
            if reaper == fleet_proc::ReaperKind::Auto {
                assert_eq!(rows[0].id, id);
                assert!(matches!(
                    rows[0].status,
                    JobStatus::Running | JobStatus::Exited(0)
                ));
            } else {
                assert_eq!(rows, []);
            }
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_stop_orders_checkout_removal_after_reap() {
            let (_home, rig, session) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let sessions = &rig.kernel.sessions;
            let mut fifo = Command::new("/usr/bin/mkfifo");
            assert!(fifo.arg(rig.path.join("gate")).status().unwrap().success());
            let release = sessions.delay_next_job_reap();
            let argv = ["cat", "gate"].map(String::from).into();
            let request = RequestBody::BackgroundJob {
                session,
                action: Start { argv },
            };
            let result = rig
                .kernel
                .handle(&RequestCtx::internal(), request)
                .await
                .unwrap();
            let ResponseBody::BackgroundJob(job) = result else {
                panic!()
            };
            assert_eq!(job.status, JobStatus::Running);
            sessions.park(session).await.unwrap();
            let person = RequestCtx::internal();
            let list = rig.kernel.handle(&person, list_jobs(session));
            assert_eq!(
                list.await.unwrap(),
                ResponseBody::BackgroundJobs(vec![fleet_protocol::response::JobSummary {
                    id: job.id,
                    status: JobStatus::Running,
                }])
            );
            sessions.stop(session).await.unwrap();
            let error = rig.remove(false).await.unwrap_err();
            assert!(error.message.contains("in use"));
            assert_eq!(rig.leases(), 1);
            release.send(()).unwrap();
            rig.wait_leases(0).await;
            rig.remove(false).await.unwrap();
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn bg_tells_each_exit_proof_one_time() {
            use fleet_protocol::request::BackgroundAction::Get;
            let (_home, rig, session) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let (sessions, ctx) = (&rig.kernel.sessions, RequestCtx::internal());
            let filter = SubscriptionFilter {
                include_jobs: true,
                ..Default::default()
            };
            let mut events = rig.kernel.bus().subscribe(filter, None).unwrap();
            let mut turns = rig
                .kernel
                .bus()
                .subscribe(SubscriptionFilter::default(), None)
                .unwrap();
            let call =
                |action| (rig.kernel).handle(&ctx, RequestBody::BackgroundJob { session, action });
            let job = async |action| match call(action).await.unwrap() {
                ResponseBody::BackgroundJob(job) => job,
                other => panic!("{other:?}"),
            };
            let mut told = async || loop {
                let event = next_body(&mut events).await;
                if let EventBody::BackgroundJobFinished { id, status, .. } = event {
                    break (id, status);
                }
            };
            for late in [true, false, false] {
                let release = late.then(|| sessions.delay_next_job_reap());
                let argv = vec!["true".into()];
                let id = job(Start { argv }).await.id;
                if let Some(release) = release {
                    let get = || job(Get { id: id.clone() });
                    while get().await.status != JobStatus::ReapUnconfirmed {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    release.send(()).unwrap();
                }
                // A second notice of an earlier job would come here.
                assert_eq!(told().await, (id.clone(), JobStatus::Exited(0)));
                let turn = collect_until(&mut turns, |label| label == "turn_ended:completed").await;
                assert_eq!(
                    labels(&turn)
                        .iter()
                        .filter(|label| *label == "turn_started:System")
                        .count(),
                    1
                );
                assert!(turn.iter().any(|body| matches!(body, EventBody::Session { event, .. }
                    if event.session == session && matches!(&event.kind, EventKind::ItemUpserted { item }
                        if text_of(item).contains(&id)))));
                assert_eq!(job(Get { id }).await.status, JobStatus::Exited(0));
            }
            let (_queued, release) = sessions.close_pauses().job_inspection.arm(session);
            let reads = (0..6).map(|_| Box::pin(call(Get { id: "job".into() })));
            let (first, ..) = futures::future::select_all(reads).await;
            let error = first.unwrap_err();
            assert!(error.message.contains("Try again"), "{error}");
            drop(release);
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn a_job_without_exit_proof_does_not_hold_the_driver_stop() {
            job_shutdown_deadline(true).await;
        }

        #[tokio::test]
        async fn a_fast_driver_leaves_twenty_seconds_for_job_exit_proof() {
            job_shutdown_deadline(false).await;
        }

        async fn job_shutdown_deadline(stall_driver: bool) {
            let stopping = Arc::new(tokio::sync::Semaphore::new(0));
            let probe = Arc::new(Probe {
                driver_shutdown: Some(Arc::clone(&stopping)),
                stall_stop_once: stall_driver.into(),
                ..Probe::default()
            });
            let (_home, rig) =
                bg_rig_with(fleet_proc::ReaperKind::Auto, probe_registry(&probe, true)).await;
            let mut req = rig.create_in_worktree(None);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let sessions = &rig.kernel.sessions;
            let created = sessions.create(&RequestCtx::internal(), req).await;
            let owner = created.unwrap().id;
            let (_binding, agent) = agent_of(&rig.kernel, owner);
            let release = sessions.delay_next_job_reap();
            let job = (rig.kernel).run_background_command(&agent, start_true(&rig.path));
            let id = job.await.unwrap().id;
            let key = format!("agent-job:{owner}:{id}");
            let get = || {
                rig.kernel
                    .run_background_command(&agent, BackgroundCommand::Get(id.clone()))
            };
            tokio::time::timeout(WAIT, async {
                while get().await.unwrap().status != JobStatus::ReapUnconfirmed {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let started = tokio::time::Instant::now();
            let mut shutdown = Box::pin(sessions.shutdown());
            let driver = tokio::time::timeout(Duration::from_secs(10), stopping.acquire());
            tokio::select! {
                () = &mut shutdown => panic!("shutdown ended before the driver stop"),
                result = driver => result.expect("the driver stop waited for the job").unwrap().forget(),
            }
            tokio::time::pause();
            if !stall_driver {
                let before = started + Duration::from_secs(19);
                let after = started + Duration::from_secs(21);
                assert!(
                    tokio::time::timeout_at(before, &mut shutdown)
                        .await
                        .is_err()
                );
                assert!(tokio::time::timeout_at(after, &mut shutdown).await.is_ok());
                tokio::time::resume();
                release.send(()).unwrap();
                rig.kernel.shutdown().await;
                return;
            }
            let at_proof = tokio::time::timeout(Duration::from_secs(21), &mut shutdown);
            assert!(at_proof.await.is_err(), "job wait ended before proof");
            tokio::time::resume();
            release.send(()).unwrap();
            shutdown.await;
            rig.kernel.shutdown().await;
            let db =
                rusqlite::Connection::open(Paths::new(rig.tmp.path().join("fleet")).db).unwrap();
            let bytes = fleet_store::kv::get(&db, &key).unwrap().unwrap();
            let row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(row["state"], "finished");
            assert_eq!(row["exit"], serde_json::json!(JobStatus::Exited(0)));
        }

        enum Race {
            Handoff(fleet_proc::ReaperKind),
            Retention,
            Cutoff,
            Restart,
            Reaffirm,
            Fork,
            DelayedReap,
            CloseRead,
            ReplaceRead,
            LowerStop,
            OtherStart,
            OtherGet,
            OtherStop,
            CloseStart,
            ShareTree,
        }

        #[tokio::test]
        async fn settings_restart_keeps_the_job_and_stop_ends_it() {
            Box::pin(exercise(Race::Restart)).await;
        }

        #[tokio::test]
        async fn reaffirmation_keeps_the_job_and_checks_the_generation() {
            Box::pin(exercise(Race::Reaffirm)).await;
        }

        #[tokio::test]
        async fn refused_park_preserves_a_captured_fork() {
            Box::pin(exercise(Race::Fork)).await;
        }

        #[tokio::test]
        async fn start_error_after_exit_keeps_the_job_id() {
            use fleet_proc::ReaperKind::{Auto, FailRegistration, MissingStdout};
            for kind in [FailRegistration, MissingStdout, Auto] {
                let run = Box::pin(exercise(Race::Handoff(kind)));
                tokio::time::timeout(WAIT, run).await.unwrap();
            }
        }

        #[tokio::test]
        async fn job_capacity_follows_exit_observation() {
            Box::pin(exercise(Race::Cutoff)).await;
        }

        #[tokio::test]
        async fn checkout_waits_for_exit_confirmation() {
            Box::pin(exercise(Race::DelayedReap)).await;
        }

        #[tokio::test]
        async fn close_before_read() {
            Box::pin(exercise(Race::CloseRead)).await;
        }

        #[tokio::test]
        async fn replace_before_read() {
            Box::pin(exercise(Race::ReplaceRead)).await;
        }

        #[tokio::test]
        async fn lower_before_stop() {
            Box::pin(exercise(Race::LowerStop)).await;
        }

        #[tokio::test]
        async fn check_access_before_start() {
            Box::pin(exercise(Race::OtherStart)).await;
        }

        #[tokio::test]
        async fn check_access_before_get() {
            Box::pin(exercise(Race::OtherGet)).await;
        }

        #[tokio::test]
        async fn check_access_before_stop() {
            Box::pin(exercise(Race::OtherStop)).await;
        }

        #[tokio::test]
        async fn close_before_spawn() {
            Box::pin(exercise(Race::CloseStart)).await;
        }

        #[tokio::test]
        async fn second_tree_owner_before_read() {
            Box::pin(exercise(Race::ShareTree)).await;
        }

        #[tokio::test]
        async fn attached_jobs_apply_gateway_policy_and_stop_on_mode_change() {
            use fleet_core::Change::Keep;
            use fleet_core::endpoint::{
                EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
            };
            use std::collections::BTreeMap;

            let home = TempDir::new().unwrap();
            let supervisor = Supervisor::with_config(SupervisorConfig {
                orphans: Some(OrphanRegistry::in_run_dir(home.path()).unwrap()),
                ..SupervisorConfig::default()
            });
            let config = DaemonConfig {
                agent_env: vec![
                    ("JOB_SOURCE".into(), Some("synthetic".into())),
                    ("JOB_OWNER".into(), Some("kept".into())),
                ],
                fetch_interval: Duration::from_hours(24),
                ..DaemonConfig::default()
            };
            let drivers = fake(FakeConfig::default());
            let rig = Box::pin(wt_rig_configured(config, drivers, supervisor.clone())).await;
            let kernel = &rig.kernel;
            let person = RequestCtx::internal();
            let attached = kernel
                .worktrees
                .attach(&person, rig.project, rig.tmp.path().join("src"), None)
                .await
                .unwrap()
                .worktree;
            let mut req = rig.create_in_worktree(None);
            req.worktree = Some(attached.id);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let owner = kernel.sessions.create(&person, req).await.unwrap().id;
            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).unwrap();
            let _binding = kernel.deps.credentials.bind_process(
                pid,
                start_time,
                owner,
                PermissionMode::FullAccess,
            );
            let mut agent = person.clone();
            agent.caller = Caller::Session(SessionCaller {
                session: Some(owner),
                harness: Some(ProcessIdentity { pid, start_time }),
                evidence: Evidence::Tree,
            });
            let run = |command| kernel.run_background_command(&agent, command);
            let start = |cwd, argv| BackgroundCommand::Start {
                cwd,
                argv,
                path: None,
                timeout: None,
            };
            let probe = || {
                start(
                    attached.path.clone(),
                    vec![
                        "/bin/sh".into(),
                        "-c".into(),
                        r#"test "$JOB_OWNER" = kept && printf '%s' "${JOB_SOURCE+set}""#.into(),
                    ],
                )
            };
            let read = async |id: String| {
                loop {
                    let job = run(BackgroundCommand::Get(id.clone())).await.unwrap();
                    if job.status != JobStatus::Running {
                        assert_eq!(job.status, JobStatus::Exited(0));
                        break job.stdout;
                    }
                    tokio::task::yield_now().await;
                }
            };
            let before = run(probe()).await.unwrap();
            assert_eq!(
                tokio::time::timeout(WAIT, read(before.id)).await.unwrap(),
                "set"
            );
            kernel
                .deps
                .endpoints
                .put(EndpointProfile {
                    id: fleet_core::EndpointId::new(),
                    name: "job-source".into(),
                    api: EndpointApi::Anthropic,
                    base_url: "https://example.invalid".into(),
                    auth: EndpointAuth::Bearer {
                        secret: SecretRef("env:JOB_SOURCE".into()),
                    },
                    headers: BTreeMap::new(),
                    model_map: BTreeMap::new(),
                    compat: EndpointCompat::default(),
                    via: EndpointVia::Gateway,
                })
                .await
                .unwrap();
            let after = run(probe()).await.unwrap();
            assert_eq!(
                tokio::time::timeout(WAIT, read(after.id)).await.unwrap(),
                ""
            );
            let dir = attached.path.join("nested");
            std::fs::create_dir(&dir).unwrap();
            assert!(
                Command::new("/usr/bin/mkfifo")
                    .arg(dir.join("gate"))
                    .status()
                    .unwrap()
                    .success()
            );
            let job = run(start(dir, vec!["/bin/cat".into(), "gate".into()]))
                .await
                .unwrap();
            assert_eq!(job.status, JobStatus::Running);
            assert_eq!(supervisor.live_count(), 1);
            kernel
                .sessions
                .update_settings(owner, Keep, Keep, Some(PermissionMode::Ask), None)
                .await
                .unwrap();
            tokio::time::timeout(WAIT, async {
                while supervisor.live_count() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(run(BackgroundCommand::Get(job.id)).await.is_err());
            kernel.shutdown().await;
        }

        async fn exercise(race: Race) {
            let home = TempDir::new().unwrap();
            let supervisor = Supervisor::with_config(SupervisorConfig {
                reaper: match race {
                    Race::Handoff(kind) => kind,
                    _ => fleet_proc::ReaperKind::from_env(),
                },
                orphans: Some(OrphanRegistry::in_run_dir(home.path()).unwrap()),
                ..SupervisorConfig::default()
            });
            let probe = matches!(race, Race::Reaffirm).then(|| Arc::new(Probe::default()));
            let (drivers, limits) = match &probe {
                Some(probe) => (probe_registry(probe, true), limits(1, 1)),
                None => (fake(FakeConfig::default()), limits(8, 4)),
            };
            let rig = wt_rig_with_supervisor(limits, drivers, supervisor.clone()).await;
            let kernel = &rig.kernel;
            let person = RequestCtx::internal();
            let mut req = rig.create_in_worktree(None);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let first = kernel.sessions.create(&person, req.clone()).await.unwrap();
            let other = first.id;
            let owner = if probe.is_some() {
                first
            } else if matches!(race, Race::Restart) {
                req.model = Some("fake-deep".into());
                kernel.sessions.create(&person, req).await.unwrap()
            } else {
                kernel.sessions.create(&person, req).await.unwrap()
            }
            .id;
            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).unwrap();
            let root = ProcessIdentity { pid, start_time };
            let credentials = &kernel.deps.credentials;
            let mut agent = person.clone();
            agent.caller = Caller::Session(SessionCaller {
                session: Some(owner),
                harness: Some(root),
                evidence: Evidence::Tree,
            });
            let cwd = rig.path.join("subdir");
            std::fs::create_dir(&cwd).unwrap();
            let delayed = matches!(race, Race::DelayedReap | Race::Fork | Race::Cutoff);
            let short = delayed || matches!(race, Race::CloseRead | Race::CloseStart);
            let input = if short { "/dev/null" } else { "gate" };
            let start = |dir: &Path| BackgroundCommand::Start {
                argv: vec!["/bin/cat".into(), input.into()],
                cwd: dir.to_owned(),
                path: None,
                timeout: None,
            };
            let run = |command| kernel.run_background_command(&agent, command);
            assert!(
                kernel
                    .run_background_command(&person, start(&cwd))
                    .await
                    .is_err()
            );
            assert!(run(start(&cwd)).await.is_err());
            let _binding =
                credentials.bind_process(pid, start_time, owner, PermissionMode::FullAccess);
            if let Race::Handoff(kind) = race {
                let (queued, release) = kernel.sessions.close_pauses().job_reply.arm(owner);
                let baseline = rig.leases();
                let mut request = start(&cwd);
                if let BackgroundCommand::Start { argv, .. } = &mut request {
                    *argv = vec!["/bin/sh".into(), "-c".into(), "printf x >> count".into()];
                }
                let check = async {
                    let id = queued.await.unwrap();
                    rig.wait_leases(baseline).await;
                    if kind != fleet_proc::ReaperKind::Auto {
                        release.send(()).unwrap();
                    }
                    id
                };
                let (result, id) = tokio::join!(run(request), check);
                let error = result.unwrap_err();
                assert_eq!(std::fs::read(cwd.join("count")).unwrap(), b"x");
                assert_eq!(error.code, ErrorCode::StartedCleanupPending);
                assert!(error.message.contains(&id) && error.message.contains("Do not retry"));
                kernel.shutdown().await;
                return;
            }
            if matches!(race, Race::CloseStart) {
                let sibling = kernel
                    .worktrees
                    .create(&person, rig.project, None, None, None)
                    .await
                    .unwrap()
                    .worktree
                    .path;
                let escape = cwd.join("escape");
                std::os::unix::fs::symlink(&sibling, &escape).unwrap();
                for outside in [home.path(), &sibling, &escape] {
                    let err = run(start(outside)).await.unwrap_err();
                    assert!(err.to_string().contains("own checkout"));
                }
            }
            let mut fifo = Command::new("/usr/bin/mkfifo");
            assert!(fifo.arg(cwd.join("gate")).status().unwrap().success());
            if matches!(race, Race::Retention) {
                kernel.sessions.park(other).await.unwrap();
                Box::pin(retention(&rig, &agent, owner, &cwd, &supervisor)).await;
                return;
            }
            let pauses = kernel.sessions.close_pauses();
            let mut inspect = None;
            let (request, pause) = if matches!(race, Race::CloseStart | Race::OtherStart) {
                (start(&cwd), pauses.job_start.as_ref())
            } else {
                let delay = delayed.then(|| kernel.sessions.delay_next_job_reap());
                let job = run(start(&cwd)).await.unwrap();
                assert_eq!(job.status, JobStatus::Running);
                let get = || run(BackgroundCommand::Get(job.id.clone()));
                if let Some(probe) = probe {
                    use fleet_core::Change::{Keep, Set};
                    let sessions = &kernel.sessions;
                    let mut ctx = person.clone();
                    ctx.meta.deadline_ms = Some(1_000);
                    let next = sessions.create(&ctx, rig.create_in_worktree(None)).await;
                    assert_eq!(next.unwrap_err().code, ErrorCode::ResourceExhausted);
                    assert_eq!(sessions.stats().evictions, 0);
                    probe.fault.store(true, Ordering::Relaxed);
                    let model = Set("unknown-result".into());
                    let result = sessions
                        .update_settings_as(true, owner, model, Keep, None, None)
                        .await;
                    assert!(result.is_err());
                    probe.fault.store(false, Ordering::Relaxed);
                    let row = sessions.get(owner).await.unwrap();
                    let revision = row.model_choice_attempt().unwrap().intent.revision;
                    Box::pin(reaffirm_checked_generation(kernel, owner, revision)).await;
                    assert_eq!(get().await.unwrap().status, JobStatus::Running);
                    kernel.shutdown().await;
                    return;
                }
                if matches!(race, Race::Restart) {
                    use fleet_core::Change::{Keep, Reset};
                    let sessions = &kernel.sessions;
                    let park = || RequestBody::ParkSession { id: owner };
                    let refusal = kernel.handle(&agent, park()).await.unwrap_err().message;
                    assert!(!refusal.contains("--stop"), "{refusal}");
                    for part in [
                        &format!("{} (cat)", job.id)[..],
                        "retry",
                        "time limit, Fleet tries to stop the job",
                        "whole session",
                        &format!("fleet session stop {owner}"),
                    ] {
                        assert!(refusal.contains(part), "{refusal}");
                    }
                    kernel.handle(&hold_person(), park()).await.unwrap();
                    assert_eq!(supervisor.live_count(), 1);
                    sessions
                        .resume(&hold_person(), owner, StopScope::Session)
                        .await
                        .unwrap();
                    assert_eq!(get().await.unwrap().status, JobStatus::Running);
                    assert!(sessions.park(owner).await.is_err());
                    sessions
                        .update_settings(owner, Reset, Keep, None, None)
                        .await
                        .unwrap();
                    let (opened, release) = sessions.reopen_opened_pause().arm(owner);
                    let mut events = kernel
                        .bus()
                        .subscribe(SubscriptionFilter::default(), None)
                        .unwrap();
                    let send = async {
                        sessions
                            .send_turn(&hold_person(), owner, TurnInput::text("after reset"))
                            .await
                            .unwrap();
                        collect_until(&mut events, |label| label == "turn_ended:completed").await;
                    };
                    tokio::time::timeout(WAIT, async {
                        tokio::join!(Box::pin(send), async {
                            opened.await.unwrap();
                            assert_eq!(supervisor.live_count(), 1);
                            release.send(()).unwrap();
                        });
                    })
                    .await
                    .unwrap();
                    assert_eq!(get().await.unwrap().status, JobStatus::Running);
                    assert!(
                        kernel
                            .handle(&agent, park())
                            .await
                            .unwrap_err()
                            .message
                            .contains(&job.id)
                    );
                    kernel
                        .handle(
                            &person,
                            RequestBody::StopSession {
                                id: owner,
                                scope: StopScope::Session,
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(supervisor.live_count(), 0);
                    kernel.shutdown().await;
                    return;
                }
                let started = Instant::now();
                while short && get().await.unwrap().status == JobStatus::Running {
                    assert!(started.elapsed() < WAIT);
                }
                if let Some(release) = delay {
                    use fleet_core::Change::Keep;
                    assert_eq!(get().await.unwrap().status, JobStatus::ReapUnconfirmed);
                    kernel.sessions.park(other).await.unwrap();
                    assert!(kernel.sessions.park(owner).await.is_err());
                    let sessions = &kernel.sessions;
                    if matches!(race, Race::Cutoff) {
                        let mut releases = vec![release];
                        let mut ids = vec![job.id];
                        for _ in 1..4 {
                            releases.push(sessions.delay_next_job_reap());
                            let id = run(start(&cwd)).await.unwrap().id;
                            let read = || run(BackgroundCommand::Get(id.clone()));
                            while read().await.unwrap().status == JobStatus::Running {
                                assert!(started.elapsed() < WAIT);
                            }
                            assert_eq!(read().await.unwrap().status, JobStatus::ReapUnconfirmed);
                            ids.push(id);
                        }
                        let log = home.path().join("timer");
                        tempfile::keep_log_lines();
                        let _guard = tracing::subscriber::set_default(
                            tracing_subscriber::fmt()
                                .with_ansi(false)
                                .with_writer(std::fs::File::create(&log).unwrap())
                                .finish(),
                        );
                        tokio::time::pause();
                        tokio::time::advance(Duration::from_mins(44)).await;
                        tokio::time::resume();
                        assert!(sessions.park(owner).await.is_err());
                        tokio::time::pause();
                        tokio::time::advance(Duration::from_mins(1)).await;
                        tokio::time::resume();
                        let read_log = || std::fs::read_to_string(&log).unwrap();
                        tokio::time::timeout(WAIT, async {
                            while read_log().matches("park deadline").count() < 4 {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        })
                        .await
                        .unwrap();
                        let (queued, resume) = pauses.job_inspection.arm(owner);
                        let (result, ()) = tokio::join!(run(start(&cwd)), async {
                            tokio::time::timeout(WAIT, queued).await.unwrap().unwrap();
                            let mode = Some(PermissionMode::Ask);
                            let change = sessions.update_settings(other, Keep, Keep, mode, None);
                            change.await.unwrap();
                            resume.send(()).unwrap();
                        });
                        let error = result.unwrap_err();
                        assert_eq!(error.code, ErrorCode::Conflict);
                        assert_eq!(error.message, "background job limit reached");
                        let message = run(start(&cwd)).await.unwrap_err().message;
                        assert!(message.contains("confirmed exit"), "{message}");
                        let warnings = std::fs::read_to_string(&log).unwrap();
                        for id in &ids {
                            assert!(message.contains(id), "{message}");
                            assert_eq!(warnings.matches(id).count(), 1);
                        }
                        sessions.park(owner).await.unwrap();
                        assert_eq!(rig.leases(), 4);
                        for release in releases {
                            release.send(()).unwrap();
                        }
                        rig.wait_leases(0).await;
                        let warnings = std::fs::read_to_string(log).unwrap();
                        for id in ids {
                            assert_eq!(warnings.matches(&id).count(), 1);
                        }
                        kernel.shutdown().await;
                        return;
                    }
                    if matches!(race, Race::Fork) {
                        let (idle, proceed) = sessions.turn_idle_pause().arm(owner);
                        sessions
                            .send_turn(&person, owner, TurnInput::text("history"))
                            .await
                            .unwrap();
                        tokio::time::timeout(WAIT, idle).await.unwrap().unwrap();
                        proceed.send(()).unwrap();
                        let (captured, resume) = sessions.fork_copy_pause().arm(owner);
                        let (child, ()) =
                            tokio::join!(Box::pin(sessions.fork(&person, owner)), async {
                                tokio::time::timeout(WAIT, captured).await.unwrap().unwrap();
                                let error = sessions.park(owner).await.unwrap_err();
                                assert!(error.message.contains(&job.id));
                                resume.send(()).unwrap();
                            });
                        release.send(()).unwrap();
                        child.unwrap();
                        kernel.shutdown().await;
                        return;
                    }
                    sessions
                        .update_settings(owner, Keep, Keep, Some(PermissionMode::Ask), None)
                        .await
                        .unwrap();
                    let error = sessions.park(owner).await.unwrap_err();
                    assert!(error.message.contains(&job.id));
                    kernel
                        .handle(&hold_person(), RequestBody::ParkSession { id: owner })
                        .await
                        .unwrap();
                    assert_eq!(rig.leases(), 1);
                    let error = rig.remove(false).await.unwrap_err();
                    assert!(error.message.contains("in use"));
                    release.send(()).unwrap();
                    rig.wait_leases(0).await;
                    sessions
                        .resume(&hold_person(), owner, StopScope::Session)
                        .await
                        .unwrap();
                    sessions.park(owner).await.unwrap();
                    kernel.shutdown().await;
                    return;
                }
                inspect = Some(BackgroundCommand::Get(job.id.clone()));
                let request = match race {
                    Race::LowerStop | Race::OtherStop => BackgroundCommand::Stop(job.id),
                    _ => BackgroundCommand::Get(job.id),
                };
                (request, &pauses.job_inspection)
            };
            let before = supervisor.spawned_total();
            let (queued, release) = pause.arm(owner);
            let act = run(request);
            let gate = match race {
                Race::CloseStart => &pauses.job_closing,
                _ => kernel.sessions.slot_released_pause(),
            };
            let (closed, resume) = gate.arm(owner);
            let act = futures::FutureExt::inspect(act, move |_| drop(resume));
            let change = async {
                queued.await.unwrap();
                let mut extra = None;
                let mut replacement = None;
                match race {
                    Race::CloseStart | Race::CloseRead => {
                        let check = async {
                            closed.await.unwrap();
                            release.send(()).unwrap();
                        };
                        tokio::join!(kernel.sessions.park(owner), check).0.unwrap();
                        return (extra, replacement);
                    }
                    Race::Handoff(_)
                    | Race::DelayedReap
                    | Race::Cutoff
                    | Race::Fork
                    | Race::Restart
                    | Race::Retention
                    | Race::Reaffirm => {
                        unreachable!()
                    }
                    Race::LowerStop => credentials.lower_floor(root, PermissionMode::Ask),
                    Race::OtherStart | Race::OtherGet | Race::OtherStop => {
                        use fleet_core::Change::Keep;
                        let mode = Some(PermissionMode::Ask);
                        let sessions = &kernel.sessions;
                        let change = sessions.update_settings(other, Keep, Keep, mode, None);
                        change.await.unwrap();
                    }
                    Race::ReplaceRead => replacement = Some(credentials.issue(owner).1),
                    Race::ShareTree => {
                        extra = Some(credentials.bind_process(
                            pid,
                            start_time,
                            other,
                            PermissionMode::FullAccess,
                        ));
                    }
                }
                release.send(()).unwrap();
                (extra, replacement)
            };
            let joined = async { tokio::join!(act, change) };
            let (result, _extra) = Box::pin(tokio::time::timeout(WAIT, joined)).await.unwrap();
            if matches!(race, Race::CloseRead) {
                assert_eq!(result.as_ref().unwrap_err().message, "session closed");
            }
            let error = result.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unavailable);
            assert_eq!(supervisor.spawned_total(), before);
            assert_eq!(
                supervisor.live_count(),
                usize::from(inspect.is_some() && !matches!(race, Race::CloseRead))
            );
            if matches!(race, Race::OtherStart | Race::OtherGet | Race::OtherStop) {
                if let Some(get) = inspect {
                    assert_eq!(run(get).await.unwrap().status, JobStatus::Running);
                }
                assert!(error.message.contains("access changed"), "{error}");
            }
            kernel.shutdown().await;
        }

        async fn texts(rig: &WtRig, owner: SessionId) -> Vec<String> {
            let page = PageRequest::first(50);
            let page = rig.kernel.sessions.transcript(owner, page).await.unwrap();
            let text = |item: fleet_core::event::Item| match item.body {
                ItemBody::Message {
                    role: Role::User,
                    content,
                } => Some(format!("{content:?}")),
                _ => None,
            };
            page.items.into_iter().filter_map(text).collect()
        }

        #[tokio::test]
        async fn a_session_reads_once_at_its_next_turn_which_jobs_a_restart_took() {
            let (_home, mut rig, owner) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).unwrap();
            let credentials = &rig.kernel.deps.credentials;
            let _binding =
                credentials.bind_process(pid, start_time, owner, PermissionMode::FullAccess);
            let mut agent = RequestCtx::internal();
            agent.caller = Caller::Session(SessionCaller {
                session: Some(owner),
                harness: Some(ProcessIdentity { pid, start_time }),
                evidence: Evidence::Tree,
            });
            let mut fifo = Command::new("/usr/bin/mkfifo");
            assert!(fifo.arg(rig.path.join("gate")).status().unwrap().success());
            let start = BackgroundCommand::Start {
                argv: ["/usr/bin/env", "TOKEN=hidden", "/bin/cat", "gate"]
                    .map(String::from)
                    .into(),
                cwd: rig.path.clone(),
                path: None,
                timeout: None,
            };
            let job = rig.kernel.run_background_command(&agent, start).await;
            let job = job.unwrap().id;
            let store = rig.kernel.deps.store.clone();
            let ended = serde_json::json!({"state": "finished", "cause": "exit"});
            for (id, end) in [("crashed", None), ("ended", Some(ended))] {
                let intent = serde_json::json!({"state": "intent", "program": "make"});
                for data in std::iter::once(intent).chain(end) {
                    let write = fleet_store::WriteCmd::AgentJob(owner, id.into(), data);
                    store.write(write).await.unwrap();
                }
            }
            drop(store);

            // The line waits for a turn over two restarts, and is not repeated by a third one.
            for (n, restarts) in [2, 0, 1].into_iter().enumerate() {
                for _ in 0..restarts {
                    rig.kernel = reopen_slack(&rig.kernel, fake(FakeConfig::default())).await;
                    // Returns when the worktrees are loaded.
                    rig.kernel.worktrees.refresh(Vec::new()).await.unwrap();
                    assert_eq!(texts(&rig, owner).await.len(), n);
                }
                let mut events = (rig.kernel.bus())
                    .subscribe(SubscriptionFilter::default(), None)
                    .unwrap();
                let (sessions, person) = (&rig.kernel.sessions, hold_person());
                let turn = sessions.send_turn(&person, owner, TurnInput::text("go on"));
                turn.await.unwrap();
                collect_until(&mut events, |label| label == "turn_ended:completed").await;
                let read = &texts(&rig, owner).await[n];
                assert!(read.contains("go on"), "{read}");
                for part in [
                    &*format!(
                        "A background command (cat, job {job}) was lost at a restart of Fleet"
                    ),
                    "Fleet stopped it for a restart.",
                    "A background command (make, job crashed) was lost at a restart of Fleet",
                    "It can still run",
                    "Fleet does not start it again.",
                ] {
                    assert_eq!(read.contains(part), n == 0, "{part}: {read}");
                }
                assert!(
                    !read.contains("job ended") && !read.contains("hidden"),
                    "{read}"
                );
            }
            rig.kernel.shutdown().await;
        }

        fn agent_of(kernel: &Kernel, id: SessionId) -> (impl Sized + use<>, RequestCtx) {
            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).unwrap();
            let mut ctx = RequestCtx::internal();
            ctx.caller = Caller::Session(SessionCaller {
                session: Some(id),
                harness: Some(ProcessIdentity { pid, start_time }),
                evidence: Evidence::Tree,
            });
            let (credentials, mode) = (&kernel.deps.credentials, PermissionMode::FullAccess);
            (credentials.bind_process(pid, start_time, id, mode), ctx)
        }

        fn start_true(cwd: &Path) -> BackgroundCommand {
            BackgroundCommand::Start {
                argv: vec!["/usr/bin/true".into()],
                cwd: cwd.into(),
                path: None,
                timeout: None,
            }
        }

        /// A session for jobs that wait at `gate`, and its agent.
        async fn end_rig(live: u32) -> (TempDir, WtRig, SessionId, impl Sized, RequestCtx) {
            let home = TempDir::new().unwrap();
            let supervisor = Supervisor::with_config(SupervisorConfig {
                orphans: Some(OrphanRegistry::in_run_dir(home.path()).unwrap()),
                ..SupervisorConfig::default()
            });
            // Long enough that Fleet would park a session that nothing keeps open.
            let limits = Limits {
                notice_quiet: Duration::from_millis(200),
                ..limits(live, live)
            };
            let drivers = fake(FakeConfig::default());
            let rig = wt_rig_with_supervisor(limits, drivers, supervisor).await;
            let mut req = rig.create_in_worktree(Some("fake:chunks=1,steer=1,plan=1"));
            req.permission_mode = Some(PermissionMode::FullAccess);
            let ctx = RequestCtx::internal();
            let session = rig.kernel.sessions.create(&ctx, req).await;
            let id = session.unwrap().id;
            let mut fifo = Command::new("/usr/bin/mkfifo");
            assert!(fifo.arg(rig.path.join("gate")).status().unwrap().success());
            let (binding, agent) = agent_of(&rig.kernel, id);
            (home, rig, id, binding, agent)
        }

        async fn start_sh(rig: &WtRig, agent: &RequestCtx, sh: &str, limit: Duration) -> String {
            let start = BackgroundCommand::Start {
                argv: ["/bin/sh", "-c", sh].map(String::from).into(),
                cwd: rig.path.clone(),
                path: None,
                timeout: Some(limit),
            };
            let job = rig.kernel.run_background_command(agent, start).await;
            job.unwrap().id
        }

        /// Lets the job go on. The caller keeps the pipe open, so that the job cannot miss it.
        fn open_gate(rig: &WtRig) -> std::fs::File {
            let mut open = std::fs::File::options();
            let gate = open.read(true).write(true).open(rig.path.join("gate"));
            let mut gate = gate.unwrap();
            std::io::Write::write_all(&mut gate, b"go\n").unwrap();
            gate
        }

        fn end_line(job: &str, end: &str) -> String {
            format!(
                "A background command (sh, job {job}) ended: {end}. For at most 15 minutes, \
                 `fleet run background-cmd --get {job}` can show more."
            )
        }

        /// The agent stopped the first job, so it reads only the ends of the two later ones.
        #[tokio::test]
        async fn the_message_at_the_end_of_a_job_never_has_its_output() {
            let (_home, rig, id, _binding, agent) = end_rig(8).await;
            let run = |command| rig.kernel.run_background_command(&agent, command);
            let filter = SubscriptionFilter::default();
            let mut events = rig.kernel.bus().subscribe(filter, None).unwrap();
            let free = rig.leases();
            let stopped = start_sh(&rig, &agent, "cat gate", WAIT).await;
            run(BackgroundCommand::Stop(stopped)).await.unwrap();
            rig.wait_leases(free).await;
            let sh = "echo job-stdout; echo job-stderr >&2; exit 3";
            let job = start_sh(&rig, &agent, sh, WAIT).await;
            let seen = collect_until(&mut events, |label| label == "turn_ended:completed").await;
            let text = end_line(&job, "exit code 3");
            let text = format!("{:?}", [ContentBlock::Text { text }]);
            assert_eq!(texts(&rig, id).await, [text]);
            let page = rig.kernel.sessions.transcript(id, PageRequest::first(50));
            let all = format!("{seen:?} {:?}", page.await.unwrap().items);
            assert!(!all.contains("job-std"), "{all}");
            let read = run(BackgroundCommand::Get(job)).await.unwrap();
            assert_eq!(read.stdout + &read.stderr, "job-stdout\njob-stderr\n");
            // The last turn was one for a job. The next end starts one, too.
            let next = start_sh(&rig, &agent, "exit 0", WAIT).await;
            collect_until(&mut events, |label| label == "turn_ended:completed").await;
            let last = texts(&rig, id).await.pop().unwrap();
            assert!(last.contains(&end_line(&next, "exit code 0")), "{last}");
            rig.kernel.shutdown().await;
        }

        /// A job ends beside an open question: a turn starts, and the question stays open. Plan
        /// mode stops the job, so no message comes.
        #[tokio::test]
        async fn a_job_ends_beside_an_open_question_or_in_plan_mode() {
            use fleet_core::Change::Keep;

            let (_home, rig, id, _binding, agent) = end_rig(8).await;
            let (sessions, person) = (&rig.kernel.sessions, hold_person());
            let filter = SubscriptionFilter::default();
            let mut events = rig.kernel.bus().subscribe(filter, None).unwrap();
            let ask = TurnInput::text(format!("go\n!ask-async {ASK_ASYNC}"));
            sessions.send_turn(&person, id, ask).await.unwrap();
            collect_until(&mut events, |label| label == "turn_ended:completed").await;
            let job = start_sh(&rig, &agent, "exit 0", WAIT).await;
            collect_until(&mut events, |label| label == "turn_ended:completed").await;
            let last = texts(&rig, id).await.pop().unwrap();
            assert!(last.contains(&end_line(&job, "exit code 0")), "{last}");
            assert_eq!(sessions.get(id).await.unwrap().open_questions, 1);

            let free = rig.leases();
            start_sh(&rig, &agent, "cat gate", WAIT).await;
            let plan = Some(PermissionMode::Plan);
            let change = sessions.update_settings(id, Keep, Keep, plan, None);
            Box::pin(change).await.unwrap();
            rig.wait_leases(free).await;
            let turn = sessions.send_turn(&person, id, TurnInput::text("go on"));
            turn.await.unwrap();
            collect_until(&mut events, |label| label == "turn_ended:completed").await;
            let last = texts(&rig, id).await.pop().unwrap();
            assert!(!last.contains("A background command"), "{last}");
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn jobs_that_end_in_a_turn_start_one_turn_after_it() {
            let (_home, rig, id, _binding, agent) = end_rig(8).await;
            let (sessions, person) = (&rig.kernel.sessions, hold_person());
            let filter = SubscriptionFilter::default();
            let mut events = rig.kernel.bus().subscribe(filter, None).unwrap();
            let turn = sessions.send_turn(&person, id, TurnInput::text("hold\n!wait"));
            turn.await.unwrap();
            let free = rig.leases();
            let late = start_sh(&rig, &agent, "cat gate", Duration::from_millis(1)).await;
            let quick = start_sh(&rig, &agent, "exit 0", WAIT).await;
            // The slot of a job is free only after its message is there.
            rig.wait_leases(free).await;
            sessions.steer(id, TurnInput::text("more")).await.unwrap();
            for _ in 0..2 {
                collect_until(&mut events, |label| label == "turn_ended:completed").await;
            }
            let mut read = texts(&rig, id).await;
            let last = read.pop().unwrap();
            assert!(last.contains("2 updates from Fleet:"), "{last}");
            assert!(last.contains(&end_line(&late, "Fleet stopped it at its time limit")));
            assert!(last.contains(&end_line(&quick, "exit code 0")), "{last}");
            assert!(!read.concat().contains("A background command"), "{read:?}");
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn a_parked_session_reads_the_end_of_its_job_with_the_next_message() {
            let (_home, rig, id, _binding, agent) = end_rig(8).await;
            let (kernel, person) = (&rig.kernel, hold_person());
            let free = rig.leases();
            let job = start_sh(&rig, &agent, "head -n 1 gate", WAIT).await;
            let park = RequestBody::ParkSession { id };
            kernel.handle(&person, park).await.unwrap();
            let _gate = open_gate(&rig);
            // The parked session gave its own lease back.
            rig.wait_leases(free - 1).await;
            let filter = SubscriptionFilter::default();
            let mut events = kernel.bus().subscribe(filter, None).unwrap();
            let turn = (kernel.sessions).send_turn(&person, id, TurnInput::text("go on"));
            turn.await.unwrap();
            collect_until(&mut events, |label| label == "turn_ended:completed").await;
            let read = texts(&rig, id).await;
            assert_eq!(read.len(), 1, "{read:?}");
            let text = end_line(&job, "exit code 0");
            assert_eq!(read[0].matches(&text).count(), 1, "{read:?}");
            assert!(read[0].contains("go on"), "{read:?}");
            kernel.shutdown().await;
        }

        /// The session of the job holds the only place. It gets its turn before it is parked.
        #[tokio::test]
        async fn a_session_reads_the_end_of_its_job_before_another_takes_its_place() {
            let (_home, rig, id, _binding, agent) = end_rig(1).await;
            let job = start_sh(&rig, &agent, "head -n 1 gate", WAIT).await;
            let mut ctx = RequestCtx::internal();
            ctx.meta.deadline_ms = Some(20_000);
            let held = rig.leases();
            let other = (rig.kernel.sessions).create(&ctx, rig.create_in_worktree(None));
            let end = async {
                rig.wait_leases(held + 1).await;
                open_gate(&rig)
            };
            let (other, _gate) = tokio::join!(other, end);
            other.unwrap();
            let text = end_line(&job, "exit code 0");
            let text = format!("{:?}", [ContentBlock::Text { text }]);
            assert_eq!(texts(&rig, id).await, [text]);
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn only_a_top_level_session_without_outside_input_starts_a_job() {
            let (_home, rig, owner) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let kernel = &rig.kernel;
            let mut req = rig.create_in_worktree(None);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let sessions = &kernel.sessions;
            let person = RequestCtx::internal();
            let child = sessions.create_child(&person, owner, req);
            let child = child.await.unwrap().id;
            let command = || RequestBody::BackgroundCommand(start_true(&rig.path));
            let legacy = |session| {
                let argv = vec!["/usr/bin/true".into()];
                let action = Start { argv };
                RequestBody::BackgroundJob { session, action }
            };
            let refused = async |ctx: &RequestCtx, body, part: &str| {
                let error = kernel.handle(ctx, body).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::Unauthorized);
                assert!(error.message.contains(part), "{error}");
            };
            let binding = agent_of(kernel, child);
            refused(&binding.1, command(), "A delegate cannot").await;
            refused(&binding.1, legacy(child), "A delegate cannot").await;
            kernel.handle(&person, legacy(child)).await.unwrap();
            drop(binding);
            let (_binding, ctx) = agent_of(kernel, owner);
            kernel.handle(&ctx, command()).await.unwrap();
            let denied = kernel.handle(&ctx, list_jobs(child)).await.unwrap_err();
            assert_eq!(denied.code, ErrorCode::Unauthorized);
            assert_eq!(
                kernel
                    .handle(&ctx, list_jobs(SessionId::new()))
                    .await
                    .unwrap_err(),
                denied
            );
            assert_eq!(
                kernel.handle(&ctx, list_jobs(owner)).await.unwrap(),
                ResponseBody::BackgroundJobs(vec![])
            );

            let (queued, release) = sessions.close_pauses().job_inspection.arm(owner);
            let change = async {
                use fleet_core::Change::Keep;
                queued.await.unwrap();
                let mode = Some(PermissionMode::Ask);
                let update = sessions.update_settings(child, Keep, Keep, mode, None);
                update.await.unwrap();
                release.send(()).unwrap();
            };
            let (result, ()) = tokio::join!(kernel.handle(&ctx, list_jobs(owner)), change);
            let error = result.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unavailable);
            assert!(error.message.contains("Try again"));

            // Input from outside arrives after the first check of a start.
            let (checked, go_on) = sessions.close_pauses().job_check.arm(owner);
            let mark = async {
                checked.await.unwrap();
                mark_fixture_external_root(kernel, owner).await;
                go_on.send(()).unwrap();
            };
            tokio::join!(refused(&ctx, command(), "input from outside"), mark);
            refused(&ctx, command(), "input from outside").await;
            refused(&ctx, legacy(owner), "input from outside").await;
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn a_message_from_outside_waits_while_a_job_starts() {
            let home = TempDir::new().unwrap();
            let supervisor = Supervisor::with_config(SupervisorConfig {
                orphans: Some(OrphanRegistry::in_run_dir(home.path()).unwrap()),
                ..SupervisorConfig::default()
            });
            let provider = Provider::new().await;
            let origin = provider.origin.clone();
            let rig = wt_rig_with(Limits::default(), slack_read_drivers(), origin, supervisor);
            let web = Web::with(rig.await, provider).await;
            let (kernel, chat) = (&web.rig.kernel, web.request.chat);
            let (_binding, agent) = agent_of(kernel, chat);
            let run = || kernel.run_background_command(&agent, start_true(&web.rig.path));

            let (starting, go_on) = kernel.sessions.close_pauses().job_start.arm(chat);
            let message = async {
                starting.await.unwrap();
                let mut sent = Box::pin(web.send());
                // It comes to the lock that the start holds, and no further.
                while !kernel.remote_control().root_lock_contended(chat) {
                    assert!(futures::poll!(&mut sent).is_pending());
                    tokio::task::yield_now().await;
                }
                assert!(!web.marked().await);
                go_on.send(()).unwrap();
                sent.await
            };
            let both = async { tokio::join!(run(), message) };
            let (job, sent) = tokio::time::timeout(WAIT, both).await.unwrap();
            assert_eq!(job.unwrap().status, JobStatus::Running);
            assert!(matches!(sent, Ok(Started(_))), "{sent:?}");
            let refusal = run().await.unwrap_err().message;
            assert!(refusal.contains("input from outside"), "{refusal}");
            kernel.shutdown().await;
        }

        #[tokio::test]
        async fn a_start_that_a_lower_mode_cancels_says_so() {
            use fleet_core::Change::Keep;

            let (_home, rig, owner) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let sessions = &rig.kernel.sessions;
            let (_binding, agent) = agent_of(&rig.kernel, owner);
            let (checked, go_on) = sessions.close_pauses().job_check.arm(owner);
            let lower = async {
                checked.await.unwrap();
                let mode = Some(PermissionMode::Ask);
                let change = sessions.update_settings(owner, Keep, Keep, mode, None);
                change.await.unwrap();
                // The check stays paused until here. The lower mode has cancelled it.
                drop(go_on);
            };
            let start = (rig.kernel).run_background_command(&agent, start_true(&rig.path));
            let both = Box::pin(async { tokio::join!(start, lower) });
            let (start, ()) = tokio::time::timeout(WAIT, both).await.unwrap();
            let error = start.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unauthorized, "{error}");
            assert!(
                error
                    .message
                    .contains("Full access of this session was lowered or withdrawn")
            );
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn a_supervisor_error_keeps_the_record_and_the_hold_until_the_exit() {
            let (_home, rig, owner) = bg_session(fleet_proc::ReaperKind::FailRegistration).await;
            let sessions = &rig.kernel.sessions;
            let (_binding, agent) = agent_of(&rig.kernel, owner);
            let (release, baseline) = (sessions.delay_next_job_reap(), rig.leases());
            let start = rig
                .kernel
                .run_background_command(&agent, start_true(&rig.path));
            let error = start.await;
            assert_eq!(error.unwrap_err().code, ErrorCode::StartedCleanupPending);
            let refusal = sessions.park(owner).await.unwrap_err().message;
            assert!(refusal.contains("(true) prevents park"), "{refusal}");
            let store = &rig.kernel.deps.store;
            let warnings = || store.read(|conn| fleet_store::kv::job_warnings(conn, "agent-job:*"));
            assert_eq!(warnings().await.unwrap().len(), 1);
            release.send(()).unwrap();
            rig.wait_leases(baseline).await;
            sessions.park(owner).await.unwrap();
            rig.kernel.shutdown().await;
        }

        #[tokio::test]
        async fn a_job_of_the_present_run_is_not_lost_after_the_clock_went_back() {
            let (_home, rig, owner) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let (kernel, person) = (&rig.kernel, hold_person());
            let pid = std::process::id();
            let start_time = fleet_proc::process_start_time(pid).unwrap();
            let mode = PermissionMode::FullAccess;
            let credentials = &kernel.deps.credentials;
            let _binding = credentials.bind_process(pid, start_time, owner, mode);
            let mut agent = RequestCtx::internal();
            agent.caller = Caller::Session(SessionCaller {
                session: Some(owner),
                harness: Some(ProcessIdentity { pid, start_time }),
                evidence: Evidence::Tree,
            });
            let mut fifo = Command::new("/usr/bin/mkfifo");
            assert!(fifo.arg(rig.path.join("gate")).status().unwrap().success());
            let start = BackgroundCommand::Start {
                argv: vec!["/bin/cat".into(), "gate".into()],
                cwd: rig.path.clone(),
                path: None,
                timeout: None,
            };
            let job = kernel.run_background_command(&agent, start).await.unwrap();
            // A clock that went back gives the job a time before the start of Fleet.
            let since = serde_json::json!({"since": 0});
            let write = fleet_store::WriteCmd::AgentJob(owner, job.id, since);
            assert_eq!(kernel.deps.store.write(write).await.unwrap().rows, 1);
            let park = RequestBody::ParkSession { id: owner };
            kernel.handle(&person, park).await.unwrap();
            let mut events = (kernel.bus())
                .subscribe(SubscriptionFilter::default(), None)
                .unwrap();
            let turn = (kernel.sessions).send_turn(&person, owner, TurnInput::text("go on"));
            turn.await.unwrap();
            collect_until(&mut events, |label| label == "turn_ended:completed").await;
            let read = texts(&rig, owner).await;
            assert!(
                read[0].contains("go on") && !read[0].contains("was lost"),
                "{read:?}"
            );
            kernel.shutdown().await;
        }

        #[tokio::test]
        async fn job_park_check_survives_harness_updates_and_ends_before_record_expiry() {
            Box::pin(exercise(Race::Retention)).await;
        }

        #[tokio::test]
        async fn session_show_background_command() {
            let (_home, rig, owner) = bg_session(fleet_proc::ReaperKind::Auto).await;
            let kernel = &rig.kernel;
            let (binding, agent) = agent_of(kernel, owner);
            let mut person = hold_person();
            person.client.kind = fleet_protocol::ClientKind::Cli;
            let detail = async |ctx: &RequestCtx| {
                let result = kernel.handle(ctx, RequestBody::GetSessionDetail { id: owner });
                let ResponseBody::SessionDetail(detail) = result.await.unwrap() else {
                    panic!("expected session detail");
                };
                serde_json::to_value(detail).unwrap()
            };
            let gate = rig.path.join("done");
            let start = |file, timeout| BackgroundCommand::Start {
                argv: [
                    "/bin/sh",
                    "-c",
                    "while [ ! -f \"$1\" ]; do sleep 0.05; done",
                    "sh",
                    file,
                ]
                .map(String::from)
                .into(),
                cwd: rig.path.clone(),
                path: None,
                timeout,
            };
            let run = |command| kernel.run_background_command(&agent, command);
            for end in [
                JobStatus::Stopped,
                JobStatus::TimedOut,
                JobStatus::Exited(0),
            ] {
                let timeout = (end == JobStatus::TimedOut).then(|| Duration::from_secs(2));
                let job = run(start("done", timeout)).await.unwrap();
                let shown = detail(&person).await;
                match end {
                    JobStatus::Stopped => {
                        run(BackgroundCommand::Stop(job.id.clone())).await.unwrap();
                    }
                    JobStatus::Exited(0) => std::fs::write(&gate, "").unwrap(),
                    _ => {}
                }
                tokio::time::timeout(WAIT, async {
                    loop {
                        let result = run(BackgroundCommand::Get(job.id.clone())).await.unwrap();
                        if result.status != JobStatus::Running {
                            assert_eq!(result.status, end);
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(shown["background_command"], true);
                assert!(shown["session"].get("background").is_none());
                assert!(detail(&person).await.get("background_command").is_none());
            }

            let mut req = rig.create_in_worktree(None);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let other = kernel.sessions.create(&person, req);
            let other = other.await.unwrap().id;
            run(start("still-running", None)).await.unwrap();
            drop(binding);
            let (_binding, mut other_agent) = agent_of(kernel, other);
            other_agent.client.kind = fleet_protocol::ClientKind::Cli;
            let across_sessions = detail(&other_agent).await;
            let root = match &other_agent.caller {
                Caller::Session(agent) => agent.harness.unwrap(),
                _ => unreachable!(),
            };
            kernel
                .deps
                .credentials
                .lower_floor(root, PermissionMode::Ask);
            let mut denied = Vec::new();
            for caller in [
                Caller::Remote(fleet_daemon::ctx::RemoteCaller { controller: None }),
                other_agent.caller,
                Caller::Unverified {
                    conflicting_session_evidence: false,
                },
            ] {
                let mut ctx = person.clone();
                ctx.caller = caller;
                denied.push(detail(&ctx).await);
            }
            let mut mcp = person.clone();
            mcp.client.kind = fleet_protocol::ClientKind::McpStdio;
            denied.push(detail(&mcp).await);
            let still_running = detail(&person).await;
            kernel.shutdown().await;
            assert_eq!(across_sessions["background_command"], true);
            assert_eq!(still_running["background_command"], true);
            for row in denied {
                assert!(row.get("background_command").is_none(), "{row}");
            }
        }

        async fn retention(
            rig: &WtRig,
            agent: &RequestCtx,
            owner: SessionId,
            dir: &Path,
            supervisor: &Supervisor,
        ) {
            let sessions = &rig.kernel.sessions;
            let call = |command| rig.kernel.run_background_command(agent, command);
            let start = |argv, cwd| BackgroundCommand::Start {
                argv,
                cwd,
                path: None,
                timeout: None,
            };
            let records = || {
                rig.kernel.deps.store.read(move |conn| {
                    fleet_store::kv::entries_with_prefix(conn, &format!("agent-job:{owner}:"))
                })
            };
            {
                let database =
                    rusqlite::Connection::open(Paths::new(rig.tmp.path().join("fleet")).db)
                        .unwrap();
                database
                    .execute_batch(
                        "CREATE TRIGGER reject_job BEFORE INSERT ON kv WHEN NEW.key GLOB 'agent-job:*'
                     BEGIN SELECT RAISE(ABORT, 'job write refused'); END;",
                    )
                    .unwrap();
                let before = supervisor.spawned_total();
                assert!(
                    call(start(vec!["/usr/bin/true".into()], dir.to_owned()))
                        .await
                        .is_err()
                );
                assert_eq!(supervisor.spawned_total(), before);
                assert_eq!(records().await.unwrap(), Vec::new());
                database.execute_batch("DROP TRIGGER reject_job").unwrap();
            }
            let blocked = || start(vec!["/bin/cat".into(), "gate".into()], dir.to_owned());
            let (observed, release) = sessions.close_pauses().observed.arm(owner);
            let launch = async {
                observed.await.unwrap();
                let job = call(blocked()).await.unwrap();
                release.send(()).unwrap();
                job
            };
            let (park, first) =
                tokio::time::timeout(WAIT, async { tokio::join!(sessions.park(owner), launch) })
                    .await
                    .unwrap();
            assert!(park.is_err());
            let second = call(blocked()).await.unwrap();
            assert_eq!(records().await.unwrap().len(), 2);
            let mut events = rig
                .kernel
                .bus()
                .subscribe(SubscriptionFilter::default(), None)
                .unwrap();
            for text in ["!background shell another", "!background clear"] {
                sessions
                    .send_turn(&RequestCtx::internal(), owner, TurnInput::text(text))
                    .await
                    .unwrap();
                collect_until(&mut events, |label| label == "turn_ended:completed").await;
            }
            assert_eq!(sessions.get(owner).await.unwrap().background, Vec::new());
            assert_eq!(sessions.run_idle_park().await, 0);
            assert!(sessions.park(owner).await.is_err());
            let finished = async |id: String| {
                let started = Instant::now();
                loop {
                    let status = call(BackgroundCommand::Get(id.clone()))
                        .await
                        .unwrap()
                        .status;
                    if status != JobStatus::Running {
                        let rows = records().await.unwrap();
                        let (_, data) = rows.iter().find(|(key, _)| key.ends_with(&id)).unwrap();
                        let value: serde_json::Value = serde_json::from_slice(data).unwrap();
                        if value["state"] == "finished" {
                            assert!(value["worktree"].is_string());
                            assert!(!value.to_string().contains("untrusted-output"));
                            if status == JobStatus::Stopped {
                                assert_eq!(value["cause"], "stopped");
                            } else {
                                assert_eq!(value["exit"], serde_json::json!({"exited": 0}));
                                assert_eq!(value["cause"], "exit");
                            }
                            break status;
                        }
                    }
                    assert!(started.elapsed() < WAIT);
                }
            };
            for (index, job) in [second, first].into_iter().enumerate() {
                call(BackgroundCommand::Stop(job.id.clone())).await.unwrap();
                assert_eq!(finished(job.id).await, JobStatus::Stopped);
                assert_eq!(records().await.unwrap().len(), 2);
                if index == 0 {
                    assert!(sessions.park(owner).await.is_err());
                }
            }
            let quick = call(start(
                vec!["/bin/echo".into(), "untrusted-output".into()],
                dir.to_owned(),
            ))
            .await
            .unwrap();
            assert_eq!(quick.status, JobStatus::Running);
            assert_eq!(finished(quick.id.clone()).await, JobStatus::Exited(0));
            assert_eq!(
                call(BackgroundCommand::Stop(quick.id.clone()))
                    .await
                    .unwrap()
                    .status,
                JobStatus::Exited(0)
            );
            let rows = records().await.unwrap();
            assert_eq!(rows.len(), 3);
            sessions.park(owner).await.unwrap();
            assert_eq!(records().await.unwrap(), rows);
            assert!(call(blocked()).await.is_err());
            assert_eq!(supervisor.live_count(), 0);
            rig.kernel.shutdown().await;
        }
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[tokio::test]
    async fn worktree_removal_discards_parked_job_output() {
        use fleet_proc::{OrphanRegistry, SupervisorConfig};
        use fleet_protocol::request::BackgroundAction::{Get, Start};

        for force in [true, false] {
            let home = TempDir::new().unwrap();
            let supervisor = Supervisor::with_config(SupervisorConfig {
                orphans: Some(OrphanRegistry::in_run_dir(home.path()).unwrap()),
                ..SupervisorConfig::default()
            });
            let drivers = fake(FakeConfig::default());
            let rig = wt_rig_with_supervisor(limits(8, 4), drivers, supervisor).await;
            let ctx = RequestCtx::internal();
            let kernel = &rig.kernel;
            let sessions = &kernel.sessions;
            let mut req = rig.create_in_worktree(None);
            req.permission_mode = Some(PermissionMode::FullAccess);
            let session = sessions.create(&ctx, req).await.unwrap().id;
            let call = |action| kernel.handle(&ctx, RequestBody::BackgroundJob { session, action });
            let filter = SubscriptionFilter::default();
            let mut sub = kernel.bus().subscribe(filter, None).unwrap();
            let argv = ["echo", "done"].map(String::from).into();
            let ResponseBody::BackgroundJob(job) = call(Start { argv }).await.unwrap() else {
                panic!()
            };
            collect_until(&mut sub, |label| label == "turn_started:System").await;
            collect_until(&mut sub, |label| label == "state:idle").await;
            sessions.park(session).await.unwrap();
            assert_eq!(rig.leases(), 0);
            let get = Get { id: job.id };
            let ResponseBody::BackgroundJob(result) = call(get.clone()).await.unwrap() else {
                panic!()
            };
            assert_eq!(result.stdout, "done\n");
            rig.remove(force).await.unwrap();
            assert_eq!(call(get).await.unwrap_err().code, ErrorCode::NotFound);
        }
    }

    /// A turn of ~12 s (the fake splits "echo: go" into 8 chunks).
    const BUSY: &str = "fake:chunks=8,interval_ms=1500";

    #[tokio::test]
    async fn model_guard_review_fork_stops_when_its_worktree_is_removed() {
        let probe = Arc::new(Probe::default());
        probe.fork_supported.store(true, Ordering::Relaxed);
        let rig = wt_rig(limits(4, 4), probe_registry(&probe, true)).await;
        let sessions = &rig.kernel.sessions;
        let ctx = RequestCtx::internal();
        let mut req = rig.create_in_worktree(None);
        req.model = Some("model".into());
        req.reasoning_effort = Some("low".into());
        let id = sessions.create(&ctx, req).await.unwrap().id;
        let turn = sessions
            .send_turn(&ctx, id, TurnInput::text("Start."))
            .await
            .unwrap();
        probe
            .sink(id)
            .emit(EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            })
            .await
            .unwrap();
        finish_fork_source_turn(&rig.kernel, &probe, id, turn).await;
        let gate = Arc::new(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        *probe.models_gate.lock().unwrap() = Some(Arc::clone(&gate));
        let fork = sessions.fork(&ctx, id);
        tokio::pin!(fork);
        tokio::select! {
            result = &mut fork => panic!("fork ended before validation: {result:?}"),
            entered = tokio::time::timeout(WAIT, gate.entered.acquire()) => {
                entered.unwrap().unwrap().forget();
            }
        }
        let (result, removal) = tokio::join!(fork, async {
            let (removal, ()) = tokio::join!(rig.remove(true), async {
                wait_for("source to stop for worktree removal", || async {
                    (sessions.get(id).await.unwrap().state == SessionState::Stopped).then_some(())
                })
                .await;
                gate.release.add_permits(1);
            });
            removal
        });
        assert_eq!(probe.opened.lock().unwrap().len(), 1);
        assert!(result.is_err());
        removal.unwrap();
        let rows = sessions
            .list(SessionFilter::default(), PageRequest::default())
            .await
            .unwrap();
        assert!(rows.items.iter().all(|row| row.id == id));
    }

    /// The review's Window A: `max_live = 1`, the slot is busy, a create in
    /// worktree W waits for admission, and a non-forced removal of W used to
    /// succeed, leaving the session to start in a nonexistent directory.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn removal_is_refused_while_a_create_waits_for_admission() {
        let w = wt_rig(limits(1, 1), fake(FakeConfig::default())).await;
        let busy = w
            .kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                create_req(Path::new("/tmp"), Some(BUSY), Some("go")),
            )
            .await
            .unwrap();

        let kernel = Arc::clone(&w.kernel);
        let req = w.create_in_worktree(None);
        let queued = tokio::spawn(async move {
            let mut ctx = RequestCtx::internal();
            ctx.meta.deadline_ms = Some(60_000);
            kernel.sessions.create(&ctx, req).await
        });
        // The queued create already holds the lease (nothing is live in W).
        w.wait_leases(1).await;
        assert_eq!(
            w.kernel.sessions.counters().live,
            1,
            "only the busy session"
        );
        assert!(w.kernel.sessions.live_in_worktree(w.worktree));

        let err = w.remove(false).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict, "{err}");
        assert!(w.worktree_exists(), "checkout must survive");

        // The slot frees; the create completes inside the intact checkout.
        w.kernel.sessions.stop(busy.id).await.unwrap();
        let session = queued.await.unwrap().expect("queued create completes");
        assert_eq!(session.worktree_id, Some(w.worktree));
        assert_eq!(session.project_id, Some(w.project));
        assert_eq!(session.cwd, w.path);
        assert!(session.cwd.exists());

        // Live now: still refused. Parked: the lease is gone and removal works
        // (a parked session re-checks on resume).
        assert_eq!(w.remove(false).await.unwrap_err().code, ErrorCode::Conflict);
        w.kernel.sessions.stop(session.id).await.unwrap();
        w.wait_leases(0).await;
        w.remove(false).await.expect("no sessions, clean tree");
        assert!(!w.worktree_exists());
        w.kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn forced_removal_cancels_a_queued_create_and_stops_live_sessions() {
        let w = wt_rig(limits(2, 2), fake(FakeConfig::default())).await;
        let live = w
            .kernel
            .sessions
            .create(&RequestCtx::internal(), w.create_in_worktree(Some(BUSY)))
            .await
            .unwrap();
        let blocker = w
            .kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                create_req(Path::new("/tmp"), Some(BUSY), Some("go")),
            )
            .await
            .unwrap();
        // `live` is idle and evictable, so make it busy too: nothing may be
        // parked to admit the queued create.
        w.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), live.id, TurnInput::text("go"))
            .await
            .unwrap();

        let kernel = Arc::clone(&w.kernel);
        let req = w.create_in_worktree(None);
        let queued = tokio::spawn(async move {
            let mut ctx = RequestCtx::internal();
            ctx.meta.deadline_ms = Some(60_000);
            kernel.sessions.create(&ctx, req).await
        });
        w.wait_leases(2).await; // the live session and the queued create
        let total = w.kernel.sessions.counters().total;

        // The tree is dirty, and sessions are live: a plain removal says no.
        std::fs::write(w.path.join("scratch.txt"), "wip").unwrap();
        assert_eq!(w.remove(false).await.unwrap_err().code, ErrorCode::Conflict);

        // Forced removal stops the live session, cancels the queued create,
        // and only then deletes the checkout.
        let response = w.remove(true).await.expect("forced removal");
        assert!(matches!(response, ResponseBody::Ok));
        assert!(!w.worktree_exists());
        assert_eq!(w.leases(), 0);
        let err = queued.await.unwrap().unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict, "{err}");
        assert_eq!(w.kernel.sessions.counters().total, total, "no ghost row");
        assert_eq!(
            w.kernel.sessions.get(live.id).await.unwrap().state,
            SessionState::Stopped
        );
        assert!(matches!(
            w.kernel.sessions.get(blocker.id).await.unwrap().state,
            SessionState::Running { .. }
        ));
        w.kernel.sessions.stop(blocker.id).await.unwrap();
        w.kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn forced_removal_stops_a_session_whose_harness_is_still_opening() {
        let probe = Arc::new(Probe {
            gate: Some(Gate {
                entered: tokio::sync::Semaphore::new(0),
                release: tokio::sync::Semaphore::new(0),
            }),
            ..Probe::default()
        });
        let w = wt_rig(limits(4, 4), probe_registry(&probe, true)).await;

        let kernel = Arc::clone(&w.kernel);
        let req = w.create_in_worktree(None);
        let opening =
            tokio::spawn(async move { kernel.sessions.create(&RequestCtx::internal(), req).await });
        // The create is inside `driver.open`: admitted, not yet live.
        probe
            .gate
            .as_ref()
            .unwrap()
            .entered
            .acquire()
            .await
            .unwrap()
            .forget();
        assert_eq!(w.leases(), 1);
        assert_eq!(w.remove(false).await.unwrap_err().code, ErrorCode::Conflict);

        let kernel = Arc::clone(&w.kernel);
        let id = w.worktree;
        let removal = tokio::spawn(async move {
            kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::RemoveWorktree { id, force: true },
                )
                .await
        });
        // The removal must wait for the opening session, not rip the checkout
        // out from under it.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!removal.is_finished());
        assert!(w.worktree_exists());
        // New sessions cannot lease a draining worktree.
        let err = w
            .kernel
            .sessions
            .create(&RequestCtx::internal(), w.create_in_worktree(None))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict, "{err}");

        probe.gate.as_ref().unwrap().release.add_permits(1);
        removal.await.unwrap().expect("forced removal completes");
        let err = opening.await.unwrap().unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict, "{err}");
        assert!(!w.worktree_exists());
        assert_eq!(w.leases(), 0);
        assert_eq!(probe.closes.load(Ordering::Relaxed), 1, "harness closed");
        w.kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_lease_follows_the_session_through_park_and_resume() {
        let probe = Arc::new(Probe::default());
        let w = wt_rig(limits(4, 4), probe_registry(&probe, true)).await;
        let session = w
            .kernel
            .sessions
            .create(&RequestCtx::internal(), w.create_in_worktree(None))
            .await
            .unwrap();
        assert_eq!(w.leases(), 1);
        w.kernel.sessions.park(session.id).await.unwrap();
        w.wait_leases(0).await;
        // Resume leases again, for as long as the harness runs.
        w.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("hi"))
            .await
            .unwrap();
        assert_eq!(w.leases(), 1);
        assert_eq!(w.remove(false).await.unwrap_err().code, ErrorCode::Conflict);

        w.kernel.sessions.stop(session.id).await.unwrap();
        w.wait_leases(0).await;

        // Parked while the checkout is removed: resuming reports it.
        let parked = w
            .kernel
            .sessions
            .create(&RequestCtx::internal(), w.create_in_worktree(None))
            .await
            .unwrap();
        w.kernel.sessions.park(parked.id).await.unwrap();
        w.wait_leases(0).await;
        w.remove(true).await.unwrap();
        let err = w
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), parked.id, TurnInput::text("hi"))
            .await
            .unwrap_err();
        assert!(
            matches!(err.code, ErrorCode::Conflict | ErrorCode::NotFound),
            "{err}"
        );
        assert_eq!(w.kernel.sessions.counters().live, 0);
        w.kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remove_project_is_refused_while_sessions_are_live_in_it() {
        let w = wt_rig(limits(4, 4), fake(FakeConfig::default())).await;
        let session = w
            .kernel
            .sessions
            .create(&RequestCtx::internal(), w.create_in_worktree(None))
            .await
            .unwrap();
        assert!(w.kernel.sessions.live_in_project(w.project));
        let (id, force) = (w.project, false);
        let err = w
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::RemoveProject { id, force },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict);
        assert!(err.message.contains("sessions are live"), "{err}");

        w.kernel.sessions.stop(session.id).await.unwrap();
        w.wait_leases(0).await;
        assert!(!w.kernel.sessions.live_in_project(w.project));
        // Without the session in the way, the project's own checks apply
        // (it still has a worktree).
        let err = w
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::RemoveProject { id, force },
            )
            .await
            .unwrap_err();
        assert!(!err.message.contains("sessions are live"), "{err}");
        w.kernel.shutdown().await;
    }
}

// ---- structured questions ----------------------------------------------------

/// The request of the first `ApprovalRequested` in `events`.
fn requested(events: &[EventBody]) -> fleet_core::event::ApprovalRequest {
    events
        .iter()
        .find_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::ApprovalRequested { request } => Some(request.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("questions asked")
}

/// The decision of the first `ApprovalResolved` in `events`.
fn resolved_decision(events: &[EventBody]) -> Decision {
    events
        .iter()
        .find_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::ApprovalResolved { decision, .. } => Some(decision.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("resolved")
}

const ASK: &str = r#"[
  {"id": "planet", "prompt": "Which planet?", "input": {"kind": "choice", "options": [{"label": "Venus"}, {"label": "Mercury"}]}},
  {"id": "token", "prompt": "Deploy token?", "input": {"kind": "text"}, "secret": true}
]"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocking_questions_are_checked_answered_and_secrets_never_reach_events() {
    use fleet_core::question::{Answer, Reply};
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(None, None).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, &format!("go\n!ask {}", ASK.replace('\n', "")))
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "upsert:awaitingapproval").await;
    let request = requested(&events);
    assert!(request.subject.questions().unwrap().0.is_blocking());
    let respond = |decision| {
        rig.kernel
            .sessions
            .respond(session.id, request.id, decision)
    };

    // Answers are checked against the questions before the harness sees them.
    let err = respond(Decision::Answers {
        answers: vec![Answer {
            question: "planet".into(),
            reply: Reply::chosen(vec!["Pluto".into()]),
        }],
    })
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.to_string().contains("Pluto"), "{err}");
    // A permission's option is not an answer.
    assert_eq!(
        respond(allow()).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    // A client without structured questions answers in text, a line each.
    respond(Decision::Answered {
        text: "mercury\ns3cr3t".into(),
    })
    .await
    .unwrap();
    let rest = collect_until(&mut sub, |l| l == "upsert:idle").await;
    // The harness got the secret; the event every subscriber sees did not.
    assert_eq!(
        resolved_decision(&rest),
        Decision::Answers {
            answers: vec![
                Answer {
                    question: "planet".into(),
                    reply: Reply::chosen(vec!["Mercury".into()]),
                },
                Answer {
                    question: "token".into(),
                    reply: Reply::text("[hidden]"),
                },
            ]
        }
    );
    let replies: Vec<String> = rig.items(session.id).await.iter().map(text_of).collect();
    assert!(
        replies
            .iter()
            .any(|t| t.contains("[answers -> planet: Mercury\ntoken: s3cr3t]")),
        "{replies:?}"
    );
    let key = format!("{}.{}", SessionId::new(), "d".repeat(64));
    let ask = ASK.replace('\n', "").replace("planet", &key);
    rig.send(session.id, &format!("!ask {ask}")).await.unwrap();
    let events = collect_until(&mut sub, |label| {
        matches!(label, "approval_requested" | "approval_resolved")
    })
    .await;
    assert_eq!(resolved_decision(&events), Decision::Cancelled);
    assert!(rig.items(session.id).await.iter().any(|item| {
        matches!(&item.body, ItemBody::Notice(notice)
            if notice.message == "Fleet could not show a request in full, so it was cancelled")
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_questions_outlive_the_turn_and_their_answer_is_a_message() {
    use fleet_core::question::{Answer, Reply, Unanswered, unanswered};
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(None, None).await;
    let mut sub = rig.subscribe();
    let ask = r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "choice", "options": [{"label": "Yes"}, {"label": "No"}], "other": true}}]"#;
    rig.send(
        session.id,
        &format!("go\n!ask-async {ask}\n!ask-async {ask}"),
    )
    .await
    .unwrap();
    // The turn is never blocked on them: it ends, and they are still there.
    let events = collect_until(&mut sub, |l| l == "upsert:idle").await;
    let names = labels(&events);
    assert!(
        !names.contains(&"upsert:awaitingapproval".to_owned()),
        "{names:?}"
    );
    let pending = rig
        .kernel
        .sessions
        .detail(session.id)
        .await
        .unwrap()
        .pending_approvals;
    assert_eq!(pending.len(), 2);
    assert!(
        pending
            .iter()
            .all(|r| !r.subject.questions().unwrap().0.is_blocking())
    );
    // The row counts them, so a reader of rows knows to read the questions.
    // The actor recounts at the top of its loop, so the idle row can be
    // announced before the count moves: wait for it, with a bound.
    let started = Instant::now();
    while rig
        .kernel
        .sessions
        .get(session.id)
        .await
        .unwrap()
        .open_questions
        != 2
    {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the row does not count the two open questions"
        );
        tokio::task::yield_now().await;
    }

    // Dismissing one sends nothing.
    rig.kernel
        .sessions
        .respond(
            session.id,
            pending[0].id,
            Decision::Answers {
                answers: unanswered(
                    pending[0].subject.questions().unwrap().1,
                    Unanswered::Dismissed,
                ),
            },
        )
        .await
        .unwrap();
    let after = collect_until(&mut sub, |l| l == "approval_resolved").await;
    assert!(!labels(&after).iter().any(|l| l.starts_with("turn_started")));
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
    // Settling one question moves the row's count, also with no turn.
    let started = Instant::now();
    while rig
        .kernel
        .sessions
        .get(session.id)
        .await
        .unwrap()
        .open_questions
        != 1
    {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the row still counts the dismissed question"
        );
        tokio::task::yield_now().await;
    }

    // Answering the other starts a turn with the answer as the person's
    // message.
    rig.kernel
        .sessions
        .respond(
            session.id,
            pending[1].id,
            Decision::Answers {
                answers: vec![Answer {
                    question: "1".into(),
                    reply: Reply::text("only the last month"),
                }],
            },
        )
        .await
        .unwrap();
    // The row's question count moves first (its own upsert); wait for the
    // answer's turn to end.
    let mut seen_end = false;
    let turn = collect_until(&mut sub, |l| {
        seen_end |= l.starts_with("turn_ended");
        seen_end && l == "upsert:idle"
    })
    .await;
    let names = labels(&turn);
    assert!(
        names.contains(&"turn_started:Human".to_owned()),
        "{names:?}"
    );
    let items = rig.items(session.id).await;
    let said = items
        .iter()
        .filter(|i| {
            matches!(
                i.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
        })
        .map(text_of)
        .next_back()
        .unwrap();
    assert_eq!(said, "Backfill old rows?\nonly the last month");
    // Fleet's send record keeps it as answers, never as the person's words.
    let sent = crate::send_records::wait_sent(&rig.kernel.deps.store, session.id, |s| {
        crate::send_records::has(s, fleet_core::handoff::InputOrigin::Answer)
    })
    .await;
    let answer = sent.last().unwrap();
    assert_eq!(
        crate::send_records::parts(std::slice::from_ref(answer)),
        [(fleet_core::handoff::InputOrigin::Answer, None)]
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);

    // A stop withdraws an open question, and the stored row stops counting
    // it: no recount runs after the exit, so the exit zeroes the count.
    rig.send(session.id, &format!("again\n!ask-async {ask}"))
        .await
        .unwrap();
    let mut seen_end = false;
    collect_until(&mut sub, |l| {
        seen_end |= l.starts_with("turn_ended");
        seen_end && l == "upsert:idle"
    })
    .await;
    let started = Instant::now();
    while rig
        .kernel
        .sessions
        .get(session.id)
        .await
        .unwrap()
        .open_questions
        != 1
    {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the row does not count the new question"
        );
        tokio::task::yield_now().await;
    }
    rig.kernel.sessions.stop(session.id).await.unwrap();
    assert_eq!(rig.state(session.id).await, SessionState::Stopped);
    assert_eq!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .open_questions,
        0,
        "the stopped session's row still counts a withdrawn question"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mid_turn_async_answer_does_not_use_the_compact_steer_preflight() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(Some("fake:steer=1,preflight_compact=1"), None)
        .await;
    // Structured answers include their prompt before the reply. Put
    // `/compact` first so this internal steer exercises the refusal shape.
    let ask = r#"[{"id":"1","prompt":"/compact should be sent now?","input":{"kind":"text"},"required":true}]"#;
    let mut sub = rig.subscribe();
    let _turn = rig
        .send(session.id, &format!("go\n!ask-async {ask}\n!wait"))
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    let request = requested(&events);

    let answer = rig
        .kernel
        .sessions
        .respond(
            session.id,
            request.id,
            Decision::Answered {
                text: "/compact".into(),
            },
        )
        .await;
    if answer.is_err() {
        rig.kernel.sessions.interrupt(session.id).await.unwrap();
    }
    rig.wait_turns_ended(1).await;
    let delivered = last_user_text(&rig, session.id).await;
    rig.kernel.shutdown().await;

    assert!(answer.is_ok(), "{answer:?}");
    assert_eq!(delivered, "/compact should be sent now?\n/compact");
}

/// A harness that names its user item itself proves it only
/// after the turn ended, when the item is already stored. The actor then names
/// the turn with a naming-only write, and a failed naming write is retried
/// (on a timer) until it lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_proof_names_the_stored_prompt_and_a_failed_naming_is_retried() {
    let rig = rig(
        limits(8, 4),
        FakeConfig {
            late_proof: true,
            ..FakeConfig::default()
        },
    )
    .await;
    let session = rig.create(None, None).await;
    // The naming write fails until the test lifts the fault.
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_name BEFORE UPDATE OF user_item ON turns \
             BEGIN SELECT RAISE(FAIL, 'reject name'); END;",
        )
        .unwrap();
    let mut sub = rig.subscribe();
    rig.send(session.id, "hello").await.unwrap();
    let mut seen_end = false;
    collect_until(&mut sub, |l| {
        seen_end |= l.starts_with("turn_ended");
        seen_end && l == "upsert:idle"
    })
    .await;
    let user = rig
        .items(session.id)
        .await
        .into_iter()
        .find(|item| {
            matches!(
                item.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
        })
        .expect("the turn's user item is stored");
    let (id, turn) = (session.id, user.turn.expect("the user item has a turn"));
    let kernel = &rig.kernel;
    let named = || async move {
        kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::user_item(conn, id, turn))
            .await
            .unwrap()
    };
    // The proof comes after the turn; its naming write fails while the fault
    // holds (the daemon counts the failure), and only then is the fault lifted.
    let started = Instant::now();
    while rig.kernel.sessions.stats().turn_name_failures == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the naming write never failed under the fault"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        named().await,
        None,
        "the fault did not hold the naming back"
    );
    sqlite.execute_batch("DROP TRIGGER reject_name;").unwrap();
    let started = Instant::now();
    while named().await != Some(user.id) {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the late proof never named the turn"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupt_withdraws_a_blocking_question() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(None, None).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, &format!("go\n!ask {}", ASK.replace('\n', "")))
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "upsert:awaitingapproval").await;
    rig.kernel.sessions.interrupt(session.id).await.unwrap();
    let rest = collect_until(&mut sub, |l| l == "upsert:idle").await;
    assert_eq!(resolved_decision(&rest), Decision::Cancelled);
    assert!(labels(&rest).contains(&"turn_ended:interrupted".to_owned()));
}

const ASK_ASYNC: &str =
    r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "text"}, "required": true}]"#;

/// Whether `events` resolve a request with every answer unanswered for `reason`.
fn resolved_unanswered(events: &[EventBody], reason: fleet_core::question::Unanswered) -> bool {
    use fleet_core::question::Reply;
    matches!(
        resolved_decision(events),
        Decision::Answers { answers }
            if !answers.is_empty()
                && answers.iter().all(|a| a.reply == Reply::Unanswered { reason })
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ignored_async_question_does_not_pin_its_session() {
    use fleet_core::question::Unanswered;
    // One live session at a time: the second session needs the first's slot.
    let rig = rig(limits(1, 1), FakeConfig::default()).await;
    let asked = rig
        .create(None, Some(&format!("go\n!ask-async {ASK_ASYNC}")))
        .await;
    rig.wait_turns_ended(1).await;
    let pending = rig.kernel.sessions.detail(asked.id).await.unwrap();
    assert_eq!(pending.pending_approvals.len(), 1);
    let mut sub = rig.subscribe();

    // The question is ignored; another session still gets the slot.
    let other = rig.create(None, Some("next")).await;
    rig.wait_state(asked.id, "parked", |s| *s == SessionState::Parked)
        .await;
    rig.wait_turns_ended(2).await;
    assert_ne!(rig.state(other.id).await, SessionState::Parked);

    // Parking withdrew it, said so, and nothing is left to answer.
    let events = collect_until(&mut sub, |l| l == "notice:question_withdrawn").await;
    assert!(
        resolved_unanswered(&events, Unanswered::Dismissed),
        "{:?}",
        labels(&events)
    );
    let notice = events
        .iter()
        .find_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::Notice { notice } if notice.code == "question_withdrawn" => {
                    Some(notice.message.clone())
                }
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    assert_eq!(notice, "Question withdrawn when the session was parked");
    let detail = rig.kernel.sessions.detail(asked.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_session_with_an_async_question_still_parks_on_time() {
    let limits = Limits {
        idle_park_after: Duration::from_millis(200),
        ..limits(8, 4)
    };
    let rig = rig(limits, FakeConfig::default()).await;
    let session = rig
        .create(None, Some(&format!("go\n!ask-async {ASK_ASYNC}")))
        .await;
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    // Wait for the statistic being asserted, as well as the actor state.
    wait_for("idle park counted", || async {
        (rig.kernel.sessions.stats().idle_parks >= 1).then_some(())
    })
    .await;
    rig.wait_live(0).await;
    assert!(rig.kernel.sessions.stats().idle_parks >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writing_to_the_session_answers_an_async_question_as_replied_in_chat() {
    use fleet_core::question::Unanswered;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(None, Some(&format!("go\n!ask-async {ASK_ASYNC}")))
        .await;
    rig.wait_turns_ended(1).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, "do it the other way").await.unwrap();
    // Until the settle and the idle row after it: a row the first turn's
    // question recount published after its turn ended can arrive first.
    let mut seen_resolved = false;
    let events = collect_until(&mut sub, |l| {
        seen_resolved |= l == "approval_resolved";
        seen_resolved && l == "upsert:idle"
    })
    .await;
    // Required, yet settled: the person answered by writing.
    assert!(
        resolved_unanswered(&events, Unanswered::RepliedInChat),
        "{:?}",
        labels(&events)
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);
}

#[tokio::test]
async fn acp_resume_waits_for_a_closing_live_actor_to_retire() {
    let probe = Arc::new(Probe {
        close_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    probe.closes.store(1, Ordering::Relaxed);
    probe.parks_enabled.store(true, Ordering::Release);
    let drivers = DriverRegistry::new().with(Arc::new(ProbeDriver {
        probe: Arc::clone(&probe),
        resume: true,
        kind: HarnessKind::Acp,
    }));
    let rig = rig_with(limits(8, 4), drivers).await;
    let ctx = RequestCtx::internal();
    let mut req = rig.req(Some("synthetic"), None);
    req.harness.kind = HarnessKind::Acp;
    let sessions = &rig.kernel.sessions;
    let row = sessions.create(&ctx, req).await.unwrap();
    let park = sessions.park(row.id);
    tokio::pin!(park);
    let gate = probe.close_gate.as_ref().unwrap();
    let entered = tokio::time::timeout(WAIT, gate.entered.acquire());
    tokio::select! {
        result = &mut park => panic!("park finished before its gate: {result:?}"),
        result = entered => result.unwrap().unwrap().forget(),
    }
    let resume = sessions.resume(&ctx, row.id, StopScope::Session);
    tokio::pin!(resume);
    let initial = futures::poll!(resume.as_mut());
    gate.release.add_permits(1);
    park.await.unwrap();
    assert!(initial.is_pending(), "resume reused the closing attachment");
    let resumed = tokio::time::timeout(WAIT, resume).await.unwrap().unwrap();
    assert_eq!(resumed.session.state, SessionState::Idle);
    assert_eq!(resumed.session.native, row.native);
    assert_eq!(*probe.resumes.lock().unwrap(), vec![None, row.native.id]);
    gate.release.add_permits(1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn stop_deadline_reports_only_this_requests_acceptance() {
    use HarnessKind::{Acp, Codex};
    for (kind, seconds) in [(Acp, 24), (Acp, 25), (Codex, 25)] {
        let gate = Arc::new(Gate::new());
        let probe = Arc::new(Probe {
            accepted_close_gate: Some(gate.clone()),
            acp: kind == Acp,
            codex: kind == Codex,
            ..Probe::default()
        });
        let rig = rig_with(limits(8, 4), probe_registry(&probe, true)).await;
        let sessions = &rig.kernel.sessions;
        let mut req = rig.req((kind == Acp).then_some("synthetic"), None);
        req.harness.kind = kind;
        let id = sessions.create(&hold_person(), req).await.unwrap().id;
        let client = hold_client(&rig, false).await;
        let client = client.with_timeout(Some(Duration::from_secs(30)));
        let scope = StopScope::Session;
        let stop = || {
            let client = client.clone();
            let mut meta = hold_person().meta;
            meta.deadline_ms = Some(25_000);
            let body = RequestBody::StopSession { id, scope };
            tokio::spawn(async move { client.request_with(meta, body).await })
        };
        let (blocked, allow) = sessions.close_pauses().observed.arm(id);
        let pending = stop();
        blocked.await.unwrap();
        let first = stop();
        gate.wait().await;
        let joined = stop();
        while sessions.acp_close_waiters(id) != Some(1) {
            assert!(!joined.is_finished());
            tokio::task::yield_now().await;
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
        let wait = Duration::from_millis(500);
        for (task, accepted) in [(first, true), (joined, true), (pending, false)] {
            let reply = tokio::time::timeout(wait, task).await.unwrap();
            let Err(fleet_client::ClientError::Daemon(error)) = reply.unwrap() else {
                panic!()
            };
            assert_eq!(error.code, ErrorCode::Timeout);
            assert_eq!(error.stop_accepted, accepted);
            let answer = fleet_mcp::FleetMcp::test_error_reply(error);
            assert_eq!(answer.is_error, Some(!accepted));
            let text = serde_json::to_string(&answer.content).unwrap();
            assert_eq!(text.contains("in_progress"), accepted);
        }
        drop(allow);
        gate.release.add_permits(1);
        sessions.stop(id).await.unwrap();
        assert_eq!(probe.closes.load(Ordering::Relaxed), 1);
        assert_eq!(rig.state(id).await, SessionState::Stopped);
        rig.kernel.shutdown().await;
    }
}

/// A Stop that joins while the session still ends its jobs is not accepted
/// before the agent has the close. Then both are, also when the time runs out
/// before Fleet has stored the end. An upload that was not sent stays.
#[cfg(unix)]
#[tokio::test]
async fn a_joined_stop_is_accepted_only_with_the_close() {
    for accepted in [false, true] {
        let gate = Arc::new(Gate::new());
        let probe = Arc::new(Probe {
            accepted_close_gate: Some(gate.clone()),
            acp: true,
            ..Probe::default()
        });
        let rig = rig_with(limits(8, 4), probe_registry(&probe, true)).await;
        let sessions = &rig.kernel.sessions;
        let mut req = rig.req(Some("synthetic"), None);
        req.harness.kind = HarnessKind::Acp;
        let id = sessions.create(&hold_person(), req).await.unwrap().id;
        let store = &rig.kernel.attachments;
        let staged = store.stage(id, "note".into(), b"unsent".to_vec());
        let staged = staged.await.unwrap().path;
        let client = hold_client(&rig, false).await;
        let client = client.with_timeout(Some(Duration::from_secs(30)));
        let scope = StopScope::Session;
        let stop = || {
            let client = client.clone();
            let mut meta = hold_person().meta;
            meta.deadline_ms = Some(25_000);
            let body = RequestBody::StopSession { id, scope };
            tokio::spawn(async move { client.request_with(meta, body).await })
        };
        let (ending_jobs, mut go_on) = sessions.close_pauses().job_closing.arm(id);
        let first = stop();
        ending_jobs.await.unwrap();
        let joined = stop();
        while sessions.acp_close_waiters(id) != Some(1) {
            assert!(!joined.is_finished());
            tokio::task::yield_now().await;
        }
        if accepted {
            let (has_close, store) = sessions.close_pauses().close_accepted.arm(id);
            go_on.send(()).unwrap();
            has_close.await.unwrap();
            go_on = store;
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(24)).await;
        tokio::time::resume();
        for task in [first, joined] {
            let reply = tokio::time::timeout(WAIT, task).await.unwrap().unwrap();
            let Err(fleet_client::ClientError::Daemon(error)) = reply else {
                panic!("the time ran out")
            };
            assert_eq!(error.stop_accepted, accepted);
        }
        go_on.send(()).unwrap();
        gate.release.add_permits(1);
        // A stop that still joins the given-up close gets its error.
        wait_for("a stop that counts", || async {
            sessions.stop(id).await.ok()
        })
        .await;
        assert_eq!(rig.state(id).await, SessionState::Stopped);
        assert!(staged.exists(), "the stop took an unsent upload");
        rig.kernel.shutdown().await;
    }
}

/// Nobody stops the rest of the tree when the time runs out, so the caller
/// must not read that the stop goes on.
#[tokio::test]
async fn tree_stop_that_runs_out_of_time_is_an_error() {
    let gate = Arc::new(Gate::new());
    let probe = Arc::new(Probe {
        accepted_close_gate: Some(gate.clone()),
        acp: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(8, 4), probe_registry(&probe, true)).await;
    let sessions = &rig.kernel.sessions;
    let mut req = rig.req(Some("synthetic"), None);
    req.harness.kind = HarnessKind::Acp;
    let id = sessions.create(&hold_person(), req).await.unwrap().id;
    let client = hold_client(&rig, false).await;
    let client = client.with_timeout(Some(Duration::from_secs(30)));
    let mut meta = hold_person().meta;
    meta.deadline_ms = Some(25_000);
    let scope = StopScope::Tree;
    let body = RequestBody::StopSession { id, scope };
    let stop = tokio::spawn(async move { client.request_with(meta, body).await });
    gate.wait().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(25)).await;
    tokio::time::resume();
    let reply = tokio::time::timeout(WAIT, stop).await.unwrap().unwrap();
    let Err(fleet_client::ClientError::Daemon(error)) = reply else {
        panic!("the time ran out")
    };
    assert!(!error.stop_accepted);
    let answer = fleet_mcp::FleetMcp::test_error_reply(error);
    assert_eq!(answer.is_error, Some(true));
    gate.release.add_permits(1);
    sessions.stop(id).await.unwrap();
    assert_eq!(rig.state(id).await, SessionState::Stopped);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_duplicate_stop_joins_the_accepted_close_result() {
    let probe = Arc::new(Probe {
        close_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        close_error: Some("synthetic native close rejection".into()),
        ..Probe::default()
    });
    probe.closes.store(1, Ordering::Relaxed);
    let rig = rig_with(
        limits(8, 4),
        DriverRegistry::new().with(Arc::new(ProbeDriver {
            probe: Arc::clone(&probe),
            resume: true,
            kind: HarnessKind::Acp,
        })),
    )
    .await;
    let mut req = rig.req(Some("synthetic"), None);
    req.harness.kind = HarnessKind::Acp;
    let sessions = &rig.kernel.sessions;
    let row = sessions.create(&RequestCtx::internal(), req).await.unwrap();
    let first = sessions.stop(row.id);
    tokio::pin!(first);
    let gate = probe.close_gate.as_ref().unwrap();
    tokio::select! {
        result = &mut first => panic!("first stop finished before its gate: {result:?}"),
        result = tokio::time::timeout(WAIT, gate.entered.acquire()) => result.unwrap().unwrap().forget(),
    }
    let second = sessions.stop(row.id);
    tokio::pin!(second);
    assert!(futures::poll!(second.as_mut()).is_pending());
    gate.release.add_permits(1);
    let (first, second) = tokio::time::timeout(WAIT, async { tokio::join!(first, second) })
        .await
        .unwrap();
    let error = first.unwrap_err();
    assert!(error.message.contains("synthetic native close rejection"));
    assert_eq!(second.unwrap_err(), error);
    assert_eq!(probe.closes.load(Ordering::Relaxed), 2);
    let saved = sessions.get(row.id).await.unwrap();
    assert_eq!(saved.native, row.native);
    rig.kernel.shutdown().await;
}

/// A park asks an ACP agent for no close. When the adapter reports the end, an
/// error in it does not make the park fail: the log has it, and the next message
/// opens the conversation. A Stop, a native close that was not confirmed, and an
/// end that Fleet makes itself still fail.
#[tokio::test]
async fn an_acp_park_is_parked_when_the_adapter_reports_an_error() {
    use CloseMode::{Park, Stop};
    use HarnessKind::{Acp, Claude};
    const CRASH: &str = "synthetic agent exit";
    const REFUSED: &str = "synthetic refusal; retry Stop to confirm the native close";
    tempfile::keep_log_lines();
    for (kind, mode, error, confirmed, parked) in [
        (Acp, Park, Some(CRASH), true, true),
        (Acp, Park, Some(CRASH), false, true),
        (Acp, Park, Some(REFUSED), false, false),
        // The adapter reports no end.
        (Acp, Park, None, false, false),
        (Acp, Stop, Some(CRASH), false, false),
        (Claude, Park, Some(CRASH), false, false),
    ] {
        let case = format!("{kind:?} {mode:?} {error:?} {confirmed}");
        let gate = Arc::new(Gate::new());
        let probe = Arc::new(Probe {
            accepted_close_gate: Some(Arc::clone(&gate)),
            ..Probe::default()
        });
        let drivers = DriverRegistry::new().with(Arc::new(ProbeDriver {
            probe: Arc::clone(&probe),
            resume: true,
            kind,
        }));
        let rig = rig_with(limits(8, 4), drivers).await;
        let sessions = &rig.kernel.sessions;
        let mut request = rig.req(None, None);
        request.harness = HarnessRef::new(kind);
        let ctx = RequestCtx::internal();
        let id = sessions.create(&ctx, request).await.unwrap().id;
        let log = rig.home.path().join("park-log");
        let _capture = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(std::fs::File::create(&log).unwrap())
                .finish(),
        );
        let close = tokio::spawn({
            let kernel = Arc::clone(&rig.kernel);
            async move {
                match mode {
                    Park => kernel.sessions.park(id).await,
                    Stop => kernel.sessions.stop(id).await,
                }
            }
        });
        gate.wait().await;
        if let Some(error) = error {
            let error = Some(error.into());
            let end = if confirmed {
                HarnessEvent::Exited { error }
            } else {
                HarnessEvent::UnconfirmedExit { error }
            };
            probe.sink(id).send(end).await.unwrap();
        } else {
            // The actor sets its own limit after the close was accepted.
            tokio::time::sleep(Duration::from_millis(200)).await;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(60)).await;
            tokio::time::resume();
        }
        let closed = tokio::time::timeout(Duration::from_secs(60), close).await;
        assert_eq!(closed.unwrap().unwrap().is_ok(), parked, "{case}");
        let state = rig.state(id).await;
        if parked {
            assert_eq!(state, SessionState::Parked, "{case}");
            let log = std::fs::read_to_string(&log).unwrap();
            let line = format!("session={id} error={CRASH}");
            assert!(log.contains(&line), "{case}: {log}");
            rig.send(id, "synthetic next").await.unwrap();
        } else {
            assert!(
                matches!(state, SessionState::Failed { .. }),
                "{case}: {state:?}"
            );
        }
        gate.release.add_permits(8);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn acp_stop_during_park_takes_the_cold_stop_without_upgrading_park() {
    let probe = Arc::new(Probe {
        close_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    probe.parks_enabled.store(true, Ordering::Release);
    probe.closes.store(1, Ordering::Relaxed);
    let rig = rig_with(
        limits(8, 4),
        DriverRegistry::new().with(Arc::new(ProbeDriver {
            probe: probe.clone(),
            resume: true,
            kind: HarnessKind::Acp,
        })),
    )
    .await;
    let mut request = rig.req(Some("synthetic"), None);
    request.harness.kind = HarnessKind::Acp;
    let sessions = &rig.kernel.sessions;
    let row = sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let park = sessions.park(row.id);
    tokio::pin!(park);
    let gate = probe.close_gate.as_ref().unwrap();
    tokio::select! {
        result = &mut park => panic!("park finished before its gate: {result:?}"),
        result = tokio::time::timeout(WAIT, gate.entered.acquire()) => result.unwrap().unwrap().forget(),
    }
    let stop = sessions.stop(row.id);
    tokio::pin!(stop);
    assert!(futures::poll!(stop.as_mut()).is_pending());
    gate.release.add_permits(1);
    let (park, stop) = tokio::time::timeout(WAIT, async { tokio::join!(park, stop) })
        .await
        .unwrap();
    park.unwrap();
    stop.unwrap();
    assert_eq!(
        sessions.get(row.id).await.unwrap().state,
        SessionState::Stopped
    );
    assert_eq!(probe.closes.load(Ordering::Relaxed), 2);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn promotion_contract_closing_steer() {
    let gate = Arc::new(Gate::new());
    let probe = Arc::new(Probe {
        attachments: true,
        accepted_close_gate: Some(Arc::clone(&gate)),
        ..Probe::default()
    });
    let drivers = DriverRegistry::new().with(Arc::new(ProbeDriver {
        probe,
        resume: true,
        kind: HarnessKind::Acp,
    }));
    let rig = rig_with(limits(8, 4), drivers).await;
    let mut request = rig.req(Some("synthetic"), None);
    request.harness.kind = HarnessKind::Acp;
    let ctx = RequestCtx::internal();
    let id = rig.kernel.sessions.create(&ctx, request).await.unwrap().id;
    let staged = rig
        .kernel
        .attachments
        .stage(id, "note".into(), b"original".to_vec())
        .await
        .unwrap();
    let stop = rig.kernel.sessions.park(id);
    tokio::pin!(stop);
    tokio::select! {
        result = &mut stop => panic!("park finished before settlement: {result:?}"),
        result = tokio::time::timeout(WAIT, gate.entered.acquire()) => result.unwrap().unwrap().forget(),
    }
    let input = TurnInput::text("note")
        .with_attachments([fleet_core::attachment::AttachmentRequest::new(&staged.path)]);
    let error = rig
        .kernel
        .handle(
            &ctx,
            RequestBody::Steer {
                session: id,
                input,
                source_label: None,
            },
        )
        .await
        .unwrap_err();
    gate.release.add_permits(1);
    stop.await.unwrap();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("closing"), "{error:?}");
    assert_eq!(std::fs::read(staged.path).unwrap(), b"original");
}

#[tokio::test]
async fn acp_shutdown_waits_for_an_accepted_close_until_its_cutoff() {
    let gate = Arc::new(Gate {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let driver_shutdown = Arc::new(tokio::sync::Semaphore::new(0));
    let probe = Arc::new(Probe {
        accepted_close_gate: Some(Arc::clone(&gate)),
        driver_shutdown: Some(Arc::clone(&driver_shutdown)),
        close_error: Some("synthetic close interrupted at shutdown".into()),
        ..Probe::default()
    });
    let rig = rig_with(
        limits(8, 4),
        DriverRegistry::new().with(Arc::new(ProbeDriver {
            probe: Arc::clone(&probe),
            resume: true,
            kind: HarnessKind::Acp,
        })),
    )
    .await;
    let mut request = rig.req(Some("synthetic"), None);
    request.harness.kind = HarnessKind::Acp;
    let sessions = &rig.kernel.sessions;
    let row = sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let stop = sessions.stop(row.id);
    tokio::pin!(stop);
    tokio::select! {
        result = &mut stop => panic!("stop finished before settlement: {result:?}"),
        result = tokio::time::timeout(WAIT, gate.entered.acquire()) => result.unwrap().unwrap().forget(),
    }
    tokio::time::pause();
    let shutdown = sessions.shutdown();
    tokio::pin!(shutdown);
    tokio::select! {
        () = &mut shutdown => panic!("shutdown did not wait for the accepted close"),
        () = tokio::time::sleep(Duration::from_secs(19)) => {},
    }
    assert_eq!(driver_shutdown.available_permits(), 0);
    tokio::time::timeout(Duration::from_secs(2), &mut shutdown)
        .await
        .unwrap();
    assert_eq!(driver_shutdown.available_permits(), 1);
    tokio::time::resume();
    gate.release.add_permits(1);
    let error = tokio::time::timeout(WAIT, stop).await.unwrap().unwrap_err();
    assert!(error.message.contains("synthetic close interrupted"));
    assert_eq!(probe.closes.load(Ordering::Relaxed), 1);
    let saved = sessions.get(row.id).await.unwrap();
    assert_eq!(saved.native, row.native);
    assert!(matches!(saved.state, SessionState::Failed { .. }));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_binding_repair_requires_the_person_even_for_a_cli_peer() {
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let id = rig.create(None, None).await.id;
    let request = RequestBody::RepairAcpBinding { id };
    let inspect = RequestBody::AcpFences {
        after: None,
        retry: None,
    };
    let mut ctx = RequestCtx::internal();
    ctx.client.kind = fleet_protocol::handshake::ClientKind::Cli;
    for caller in [
        Caller::Internal,
        Caller::Unverified {
            conflicting_session_evidence: false,
        },
        Caller::Session(SessionCaller {
            session: Some(id),
            harness: None,
            evidence: Evidence::Credential,
        }),
    ] {
        ctx.caller = caller;
        let error = rig.kernel.handle(&ctx, request.clone()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthorized);
        let error = rig.kernel.handle(&ctx, inspect.clone()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthorized);
    }
    ctx.caller = Caller::Person;
    assert!(
        matches!(rig.kernel.handle(&ctx, inspect).await.unwrap(), fleet_protocol::ResponseBody::AcpFences(page) if page.entries.is_empty())
    );
    rig.kernel.sessions.stop(id).await.unwrap();
    let error = rig.kernel.handle(&ctx, request).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    rig.kernel.shutdown().await;
}

struct AcpRecoveryProbe {
    closed: tokio::sync::mpsc::UnboundedSender<String>,
}

#[async_trait::async_trait]
impl HarnessDriver for AcpRecoveryProbe {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Acp
    }

    fn capabilities(&self, _agent: Option<&str>) -> Capabilities {
        Capabilities::default()
    }

    fn uses_acp_journal(&self) -> bool {
        true
    }

    async fn open(
        &self,
        _spec: SessionSpec,
        _sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        panic!("cold ACP stop must not attach")
    }

    async fn retry_acp_close(
        &self,
        spec: SessionSpec,
        key: fleet_core::acp_lifecycle::NativeKey,
        previous: fleet_core::OperationId,
    ) -> Result<(), HarnessError> {
        use fleet_core::{OperationId, Timestamp};
        let journal = spec.acp_journal.unwrap();
        let attempt = OperationId::new();
        journal
            .begin_retry(&key, previous, attempt, Timestamp(i64::MAX))
            .await?;
        journal
            .finish_retry(
                &key,
                attempt,
                Ok(()),
                std::time::Instant::now() + std::time::Duration::from_secs(5),
            )
            .await?;
        self.closed.send(key.native_id).unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn acp_restart_recovery_retries_only_settled_rowless_closes() {
    use fleet_core::acp_lifecycle::{Namespace, NativeKey, NativeStore};
    use fleet_core::{OperationId, Timestamp};
    use fleet_store::{WriteCmd, acp_lifecycle as state};

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let mut row = rig.create(None, None).await;
    rig.kernel.sessions.stop(row.id).await.unwrap();
    row.state = SessionState::Stopped;
    row.harness.kind = HarnessKind::Acp;
    row.harness.agent = Some("synthetic".into());
    let mut records = Vec::new();
    let store = &rig.kernel.deps.store;
    let clean_id = row.id;
    row.native.id = Some("synthetic-clean".into());
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    for (native_id, settled, remove_owner) in [
        ("synthetic-uncertain", false, true),
        ("synthetic-settled", true, true),
        ("synthetic-owned", true, false),
    ] {
        row.id = SessionId::new();
        row.root = row.id;
        row.native = NativeRef {
            id: Some(native_id.into()),
            ..NativeRef::default()
        };
        let key = NativeKey {
            namespace: Namespace {
                agent: "synthetic".into(),
                store: NativeStore::Primary,
            },
            native_id: native_id.into(),
        };
        let attempt = OperationId::new();
        store
            .write(WriteCmd::UpsertSession(row.clone()))
            .await
            .unwrap();
        store
            .write(WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change: state::OperationChange::Begin {
                    session: row.id,
                    generation: None,
                    kind: state::OperationKind::Close,
                    attempt,
                    reply_deadline: Some(Timestamp(i64::MAX)),
                },
            })
            .await
            .unwrap();
        let outcome = Err(state::OperationFailure {
            reason: "synthetic failure".into(),
            settled,
        });
        let publish = if remove_owner {
            store.write(WriteCmd::DeleteSession(row.id)).await.unwrap();
            WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change: state::OperationChange::FinishOrphanClose { attempt, outcome },
            }
        } else {
            WriteCmd::FinishAcpClose {
                key: key.clone(),
                attempt,
                row: row.clone(),
                outcome,
            }
        };
        store.write(publish).await.unwrap();
        records.push((key, row.id, attempt));
    }
    rig.kernel.shutdown().await;
    let home = rig.home;
    drop(rig.kernel);
    let (closed, mut completed) = tokio::sync::mpsc::unbounded_channel();
    let kernel = open_kernel(
        home.path(),
        limits(8, 4),
        DriverRegistry::new().with(Arc::new(AcpRecoveryProbe { closed })),
    )
    .await;
    assert_eq!(
        tokio::time::timeout(WAIT, completed.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("synthetic-settled")
    );
    let [
        (uncertain, unknown_id, unknown_attempt),
        (settled, settled_id, _),
        (owned, owned_id, _),
    ] = records.try_into().unwrap();
    let (remaining, retired, unknown_row, settled_row) = kernel
        .deps
        .store
        .read(move |conn| {
            Ok((
                state::operation(conn, &uncertain)?,
                state::operation(conn, &settled)?,
                fleet_store::sessions::get(conn, unknown_id)?,
                fleet_store::sessions::get(conn, settled_id)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(remaining.unwrap().attempt, unknown_attempt);
    assert!(retired.is_none() && unknown_row.is_none() && settled_row.is_none());
    kernel.sessions.stop(clean_id).await.unwrap();
    assert!(completed.try_recv().is_err());
    kernel.sessions.stop(owned_id).await.unwrap();
    assert_eq!(completed.try_recv().unwrap(), "synthetic-owned");
    assert_eq!(
        kernel
            .sessions
            .get(owned_id)
            .await
            .unwrap()
            .native
            .id
            .as_deref(),
        Some("synthetic-owned")
    );
    assert!(
        kernel
            .deps
            .store
            .read(move |conn| state::operation(conn, &owned))
            .await
            .unwrap()
            .is_none()
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acp_sweep_settles_dropped_new_without_materializing_a_row() {
    use fleet_core::OperationId;
    use fleet_core::acp_lifecycle::{Namespace, NativeStore};
    use fleet_store::{WriteCmd, acp_lifecycle as state};

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let id = SessionId::new();
    let attempt = OperationId::new();
    let store = &rig.kernel.deps.store;
    let successor = rig.create(None, None).await;
    let successor_id = successor.id;
    let superseded_attempt = OperationId::new();
    let generation = store
        .read(move |conn| state::row_generation(conn, successor_id))
        .await
        .unwrap()
        .unwrap();
    let namespace = Namespace {
        agent: "synthetic".into(),
        store: NativeStore::Primary,
    };
    store
        .write(WriteCmd::ReserveAcpNew(state::NewReservation {
            session: successor_id,
            attempt: superseded_attempt,
            namespace: namespace.clone(),
            endpoint: None,
            row_generation: Some(generation),
        }))
        .await
        .unwrap();
    store
        .write(WriteCmd::ReserveAcpNew(state::NewReservation {
            session: id,
            attempt,
            namespace,
            endpoint: None,
            row_generation: None,
        }))
        .await
        .unwrap();
    rig.kernel.sessions.sweep_abandoned_acp_for_test().await;
    let (reservation, row, superseded, retained, fences) = store
        .read(move |conn| {
            Ok((
                state::new_reservation(conn, id)?,
                fleet_store::sessions::get(conn, id)?,
                state::new_reservation(conn, successor_id)?,
                fleet_store::sessions::get(conn, successor_id)?,
                state::list_fences(conn, None, std::num::NonZeroU32::new(10).unwrap())?,
            ))
        })
        .await
        .unwrap();
    assert!(reservation.is_none(), "a dropped New is still reserved");
    assert!(row.is_none());
    assert!(
        superseded.is_none(),
        "a live successor masked the abandoned attempt"
    );
    assert_eq!(retained.unwrap().native, successor.native);
    for (session, attempt, row_retained) in [
        (id, attempt, false),
        (successor_id, superseded_attempt, true),
    ] {
        let fence = fences
            .iter()
            .find(|fence| fence.attempt == attempt)
            .unwrap();
        assert_eq!(fence.session, session);
        assert_eq!(fence.row_retained, row_retained);
        assert!(fence.reason.contains("outcome unknown"));
    }
    rig.kernel.shutdown().await;
}

async fn abandoned_acp_owner(
    rig: &Rig,
    native: &str,
) -> (Session, fleet_core::acp_lifecycle::NativeKey) {
    use fleet_core::acp_lifecycle::{Namespace, NativeKey, NativeStore};

    let mut row = rig.create(None, None).await;
    rig.kernel.sessions.stop(row.id).await.unwrap();
    row.state = SessionState::Parked;
    row.harness.kind = HarnessKind::Acp;
    row.harness.agent = Some("synthetic".into());
    row.native.id = Some(native.into());
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let key = NativeKey {
        namespace: Namespace {
            agent: "synthetic".into(),
            store: NativeStore::Primary,
        },
        native_id: native.into(),
    };
    (row, key)
}

#[tokio::test]
async fn acp_sweep_fails_an_abandoned_start_and_releases_only_its_unused_life() {
    assert_abandoned_checked_new_settles(false).await;
}

#[tokio::test]
async fn acp_boot_settles_checked_new_before_generic_orphan_recovery() {
    assert_abandoned_checked_new_settles(true).await;
}

async fn assert_abandoned_checked_new_settles(restart: bool) {
    use fleet_core::OperationId;
    use fleet_store::broker_delivery::{ReopenOwner, ReopenUpdate, Write, owner_snapshot};
    use fleet_store::{WriteCmd, acp_lifecycle as state};

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (mut row, mut key) = abandoned_acp_owner(&rig, "synthetic-existing").await;
    row.id = SessionId::new();
    row.root = row.id;
    row.state = SessionState::Starting;
    key.native_id = "synthetic-starting".into();
    row.native.id = Some(key.native_id.clone());
    let id = row.id;
    let attempt = OperationId::new();
    let store = &rig.kernel.deps.store;
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ReserveAcpNew(state::NewReservation {
                session: id,
                attempt,
                namespace: key.namespace.clone(),
                endpoint: None,
                row_generation: None,
            }),
            WriteCmd::CommitAcpOpen { row, attempt, key },
        ]))
        .await
        .unwrap();
    let (owner, before) = store
        .read(move |conn| Ok((owner_snapshot(conn, id)?, state::binding(conn, id)?)))
        .await
        .unwrap();
    let owner = owner.unwrap();
    store
        .write(WriteCmd::BrokerDelivery(Box::new(Write::ReopenOwner(
            Box::new(ReopenOwner {
                operation: uuid::Uuid::now_v7(),
                session: id,
                expected: owner,
                update: ReopenUpdate::InstallFreshLife,
            }),
        ))))
        .await
        .unwrap();
    let kernel = if restart {
        rig.kernel.shutdown().await;
        drop(rig.kernel);
        let (closed, _requests) = tokio::sync::mpsc::unbounded_channel();
        open_kernel(
            rig.home.path(),
            limits(8, 4),
            DriverRegistry::new().with(Arc::new(AcpRecoveryProbe { closed })),
        )
        .await
    } else {
        rig.kernel.sessions.sweep_abandoned_acp_for_test().await;
        rig.kernel
    };
    let (binding, row, after) = kernel
        .deps
        .store
        .read(move |conn| {
            Ok((
                state::binding(conn, id)?,
                fleet_store::sessions::get(conn, id)?,
                owner_snapshot(conn, id)?,
            ))
        })
        .await
        .unwrap();
    assert!(
        matches!(row.unwrap().state, SessionState::Failed { reason } if reason.contains("startup outcome unknown"))
    );
    assert!(before.is_some());
    assert_eq!(binding, before);
    let after = after.unwrap();
    assert_eq!(after.key.incarnation, owner.key.incarnation);
    assert!(after.key.life.is_none());
    kernel.shutdown().await;
}

#[tokio::test]
async fn acp_sweep_settles_dropped_restore_without_replaying_or_changing_binding() {
    use fleet_core::OperationId;
    use fleet_store::{WriteCmd, acp_lifecycle as state};

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (row, key) = abandoned_acp_owner(&rig, "synthetic-dropped-restore").await;
    let id = row.id;
    let attempt = OperationId::new();
    let store = &rig.kernel.deps.store;
    let before = store
        .read(move |conn| state::binding(conn, id))
        .await
        .unwrap()
        .unwrap();
    store
        .write(WriteCmd::ChangeAcpOperation {
            key: key.clone(),
            change: state::OperationChange::Begin {
                session: id,
                generation: Some(before.generation),
                attempt,
                kind: state::OperationKind::Restore,
                reply_deadline: None,
            },
        })
        .await
        .unwrap();
    rig.kernel.sessions.sweep_abandoned_acp_for_test().await;
    let (operation, after, saved) = store
        .read(move |conn| {
            Ok((
                state::operation(conn, &key)?,
                state::binding(conn, id)?,
                fleet_store::sessions::get(conn, id)?,
            ))
        })
        .await
        .unwrap();
    let operation = operation.unwrap();
    assert_eq!(operation.attempt, attempt);
    assert!(
        matches!(operation.state, state::OperationState::Failed { settled: false, reason } if reason.contains("outcome unknown"))
    );
    assert_eq!(after, Some(before));
    assert_eq!(saved.unwrap().state, SessionState::Parked);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_startup_sweep_settles_dropped_close_retry_without_sending_close() {
    use fleet_core::{OperationId, Timestamp};
    use fleet_store::{WriteCmd, acp_lifecycle as state};

    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (row, key) = abandoned_acp_owner(&rig, "synthetic-dropped-retry").await;
    let previous = OperationId::new();
    let attempt = OperationId::new();
    let store = &rig.kernel.deps.store;
    store
        .write(WriteCmd::ChangeAcpOperation {
            key: key.clone(),
            change: state::OperationChange::Begin {
                session: row.id,
                generation: None,
                attempt: previous,
                kind: state::OperationKind::Close,
                reply_deadline: Some(Timestamp(i64::MAX)),
            },
        })
        .await
        .unwrap();
    store.write(WriteCmd::DeleteSession(row.id)).await.unwrap();
    store
        .write(WriteCmd::ChangeAcpOperation {
            key: key.clone(),
            change: state::OperationChange::FinishOrphanClose {
                attempt: previous,
                outcome: Err(state::OperationFailure {
                    reason: "synthetic predecessor".into(),
                    settled: true,
                }),
            },
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::ChangeAcpOperation {
            key: key.clone(),
            change: state::OperationChange::RetryClose {
                previous,
                attempt,
                reply_deadline: Timestamp(i64::MAX),
            },
        })
        .await
        .unwrap();
    rig.kernel.shutdown().await;
    let home = rig.home;
    drop(rig.kernel);
    let (closed, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let kernel = open_kernel(
        home.path(),
        limits(8, 4),
        DriverRegistry::new().with(Arc::new(AcpRecoveryProbe { closed })),
    )
    .await;
    let operation = tokio::time::timeout(WAIT, async {
        loop {
            let read_key = key.clone();
            let operation = kernel
                .deps
                .store
                .read(move |conn| state::operation(conn, &read_key))
                .await
                .unwrap()
                .unwrap();
            if operation.state != state::OperationState::Pending {
                break operation;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the abandoned retry should settle at startup");
    assert_eq!(operation.attempt, attempt);
    assert!(
        matches!(operation.state, state::OperationState::Failed { settled: false, reason } if reason.contains("outcome unknown"))
    );
    assert!(
        requests.try_recv().is_err(),
        "recovery must not issue a second Close"
    );
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_park_is_counted_before_its_event_while_another_close_is_blocked() {
    let probe = Arc::new(Probe {
        close_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let limits = Limits {
        idle_park_after: Duration::from_millis(200),
        ..limits(8, 4)
    };
    let rig = rig_with(limits, probe_registry(&probe, true)).await;
    let mut sub = rig.subscribe();
    rig.create(None, None).await;
    rig.create(None, None).await;
    // Keep both ineligible until both idle deadlines have elapsed. They now
    // enter the same scan, independent of how long startup took on CI.
    tokio::time::sleep(Duration::from_millis(200)).await;
    probe.parks_enabled.store(true, Ordering::Release);
    let gate = probe.close_gate.as_ref().unwrap();
    let parked = collect_until(&mut sub, |l| l == "upsert:parked").await;
    assert!(labels(&parked).contains(&"state:parked".to_owned()));
    tokio::time::timeout(WAIT, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    // Release before asserting so even the red version leaves no stuck actor.
    let counted = rig.kernel.sessions.stats().idle_parks;
    gate.release.add_permits(1);
    assert_eq!(
        counted, 1,
        "the announced park is counted while the other close is held"
    );
    wait_for("both idle parks counted", || async {
        (rig.kernel.sessions.stats().idle_parks == 2).then_some(())
    })
    .await;
    rig.wait_live(0).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_start_evicts_an_idle_session_while_a_full_idle_pass_hangs() {
    let probe = Arc::new(Probe {
        close_gate: Some(Gate::new()),
        ..Probe::default()
    });
    probe.parks_enabled.store(true, Ordering::Release);
    // The count wraps to 0: the first two closes hang, the third does not.
    probe.closes.store(u64::MAX - 1, Ordering::Relaxed);
    let rig = rig_with(limits(3, 4), probe_registry(&probe, true)).await;
    for _ in 0..3 {
        rig.create(None, None).await;
    }
    let kernel = Arc::clone(&rig.kernel);
    let pass = tokio::spawn(async move { kernel.sessions.run_idle_park().await });
    let gate = probe.close_gate.as_ref().unwrap();
    gate.wait().await;
    gate.wait().await;
    let start = tokio::time::timeout(WAIT, Box::pin(rig.create(None, None))).await;
    // Release before asserting so even the red version leaves no stuck actor.
    gate.release.add_permits(8);
    start.expect("the third idle session makes room");
    assert_eq!(pass.await.unwrap(), 2, "the pass parked only its own two");
    rig.kernel.shutdown().await;
}

// ---- proposed plans (Codex plan mode, answered by the daemon) --------------

const PLANNER: &str = "fake:plan=1";

/// Puts `id` in plan mode.
async fn to_plan_mode(rig: &Rig, id: SessionId) {
    rig.kernel
        .sessions
        .update_settings(
            id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .unwrap();
}

/// Sends `text` (holding a `!plan` line) and waits for the plan it proposes.
async fn propose(rig: &Rig, id: SessionId, text: &str) -> (ApprovalRequest, Vec<EventBody>) {
    let mut sub = rig.subscribe();
    rig.send(id, text).await.unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    let request = events
        .iter()
        .find_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::ApprovalRequested { request } => Some(request.clone()),
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    (request, events)
}

/// A fake session in plan mode (entered from `from`) with one proposed plan
/// waiting; returns it and the request.
async fn planned_from(rig: &Rig, from: PermissionMode) -> (Session, ApprovalRequest) {
    let session = rig.create(Some(PLANNER), None).await;
    if from != PermissionMode::Ask {
        rig.kernel
            .sessions
            .update_settings(
                session.id,
                fleet_core::Change::Keep,
                fleet_core::Change::Keep,
                Some(from),
                None,
            )
            .await
            .unwrap();
    }
    to_plan_mode(rig, session.id).await;
    let (request, events) = propose(
        rig,
        session.id,
        "plan it\n!plan \"# Clamp\\n\\n1. Clamp the exponent\"",
    )
    .await;
    let names = labels(&events);
    // The turn is never blocked on it, and it comes once the turn is over
    // and the session idle (an older client drops what a turn waited on
    // when it ends).
    assert!(
        !names.contains(&"upsert:awaitingapproval".to_owned()),
        "{names:?}"
    );
    let ended = names
        .iter()
        .position(|l| l == "turn_ended:completed")
        .unwrap();
    let idle = names.iter().position(|l| l == "upsert:idle").unwrap();
    let asked = names
        .iter()
        .position(|l| l == "approval_requested")
        .unwrap();
    assert!(ended < asked && idle < asked, "{names:?}");
    assert_eq!(
        request.subject.plan(),
        Some("# Clamp\n\n1. Clamp the exponent")
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(
        detail.pending_approvals,
        vec![request.clone()],
        "it outlives its turn"
    );
    // The session needs the person, and says so in its row.
    let pending = detail.session.pending_plan.expect("remembered on the row");
    assert_eq!(
        (pending.request, Some(pending.item)),
        (request.id, request.item)
    );
    (detail.session, request)
}

async fn planned(rig: &Rig) -> (Session, ApprovalRequest) {
    planned_from(rig, PermissionMode::Ask).await
}

fn pick(id: &str, effect: DecisionEffect, message: Option<&str>) -> Decision {
    Decision::Selected {
        option: id.into(),
        effect,
        message: message.map(str::to_owned),
    }
}

/// The last thing the person said to the session.
async fn last_user_text(rig: &Rig, id: SessionId) -> String {
    rig.items(id)
        .await
        .iter()
        .filter(|i| {
            matches!(
                i.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
        })
        .map(text_of)
        .next_back()
        .unwrap()
}

/// Implements `request` and waits for the implementation turn to end.
async fn implement(rig: &Rig, id: SessionId, request: &ApprovalRequest) -> Vec<EventBody> {
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap();
    collect_until(&mut sub, |l| l.starts_with("turn_ended")).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn implementing_a_proposed_plan_leaves_plan_mode_and_asks_for_the_implementation() {
    use fleet_core::plan;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            // The effect a client claims is not trusted: the offered one is.
            pick(plan::IMPLEMENT, DecisionEffect::DenyOnce, Some("ignored")),
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l.starts_with("turn_ended")).await;
    let names = labels(&events);
    assert!(
        names.contains(&"turn_started:Human".to_owned()),
        "{names:?}"
    );
    assert_eq!(
        resolved_decision(&events),
        pick(plan::IMPLEMENT, DecisionEffect::AllowOnce, Some("ignored"))
    );
    assert_eq!(
        last_user_text(&rig, session.id).await,
        plan::IMPLEMENT_PROMPT
    );
    // Fleet's text, recorded as such (a handoff shows a marker).
    let sent = crate::send_records::wait_sent(&rig.kernel.deps.store, session.id, |s| {
        crate::send_records::has(s, fleet_core::handoff::InputOrigin::Fleet)
    })
    .await;
    assert_eq!(
        crate::send_records::parts(std::slice::from_ref(sent.last().unwrap())),
        [(fleet_core::handoff::InputOrigin::Fleet, None)]
    );
    // Its source is fleet's on the record, live and on the page alike.
    let fleet = Some(fleet_core::source::SentSource::of(
        fleet_core::source::MessageSource::Fleet,
    ));
    assert_eq!(sent.last().unwrap().source, fleet, "send record");
    let prompt = sent.last().unwrap().echo;
    let live = events.iter().rev().find_map(|b| match b {
        EventBody::Session { event, .. } => match &event.kind {
            EventKind::ItemUpserted { item } if item.id == prompt => Some(item.source.clone()),
            _ => None,
        },
        _ => None,
    });
    assert_eq!(live, Some(fleet.clone()), "live upsert");
    let paged = rig
        .items(session.id)
        .await
        .into_iter()
        .find(|i| i.id == prompt);
    assert_eq!(paged.map(|i| i.source), Some(fleet), "transcript page");
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::Ask, "out of plan mode");
    assert_eq!(row.pending_plan, None);
    assert_eq!(row.mode_before_plan, None);
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);
    // Answered once: a second answer finds nothing.
    let again = rig
        .kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap_err();
    assert_eq!(again.code, ErrorCode::NotFound, "{again}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn implementing_restores_the_mode_the_session_had_before_plan_mode() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned_from(&rig, PermissionMode::AcceptEdits).await;
    assert_eq!(session.mode_before_plan, Some(PermissionMode::AcceptEdits));
    implement(&rig, session.id, &request).await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::AcceptEdits);
    assert_eq!(row.mode_before_plan, None);

    // Full access the running agent was not started in would need a restart
    // first: the implementation starts now, in Ask, instead.
    let (session, request) = planned_from(&rig, PermissionMode::FullAccess).await;
    assert_eq!(session.mode_before_plan, Some(PermissionMode::FullAccess));
    implement(&rig, session.id, &request).await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::Ask);
}

/// A pooled agent cannot leave plan mode in place (its process
/// has served plan). Implementing stores the mode and restarts the session
/// for it, then implements the kept plan there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn implementing_restarts_an_agent_that_cannot_leave_plan_mode_in_place() {
    use fleet_core::plan;
    let rig = rig(
        limits(8, 4),
        FakeConfig {
            sticky_mode: true,
            ..FakeConfig::default()
        },
    )
    .await;
    let (session, request) = planned_from(&rig, PermissionMode::AcceptEdits).await;
    let events = implement(&rig, session.id, &request).await;
    assert_eq!(
        resolved_decision(&events),
        pick(plan::IMPLEMENT, DecisionEffect::AllowOnce, None)
    );
    assert_eq!(
        last_user_text(&rig, session.id).await,
        plan::IMPLEMENT_PROMPT
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::AcceptEdits);
    assert_eq!(row.pending_plan, None);
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);
}

/// A parked plan of an agent that cannot leave plan mode in
/// place resumes in plan, restarts once more in the mode it implements in,
/// and implements there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn implementing_a_parked_plan_restarts_an_agent_that_cannot_leave_plan_mode() {
    use fleet_core::plan;
    let rig = rig(
        limits(8, 4),
        FakeConfig {
            sticky_mode: true,
            ..FakeConfig::default()
        },
    )
    .await;
    let (session, request) = planned_from(&rig, PermissionMode::AcceptEdits).await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    implement(&rig, session.id, &request).await;
    assert_eq!(
        last_user_text(&rig, session.id).await,
        plan::IMPLEMENT_PROMPT
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::AcceptEdits);
    assert_eq!(row.pending_plan, None);
}

/// An implementation the harness refuses after the restart
/// still puts plan mode back and offers the plan again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_implementation_after_a_restart_puts_plan_mode_back() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(Some("fake:plan=1,refuse_implement=1,sticky_mode=1"), None)
        .await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::AcceptEdits),
            None,
        )
        .await
        .unwrap();
    to_plan_mode(&rig, session.id).await;
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap();
    // The restart offers the kept plan again first; the refusal comes after.
    let events = collect_until(&mut sub, |l| l == "notice:plan_not_started").await;
    let names = labels(&events);
    assert!(names.contains(&"state:parked".to_owned()), "{names:?}");
    assert!(
        names.contains(&"turn_ended:failed(false)".to_owned()),
        "{names:?}"
    );
    collect_until(&mut sub, |l| l == "approval_requested").await;
    wait_for("the reoffered plan's session row", async || {
        matches!(
            next_body(&mut sub).await,
            EventBody::SessionUpserted(row)
                if row.id == session.id
                    && row.pending_plan.is_some_and(|p| p.request == request.id)
        )
        .then_some(())
    })
    .await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(
        row.permission_mode,
        PermissionMode::Plan,
        "plan mode is back"
    );
    assert_eq!(row.mode_before_plan, Some(PermissionMode::AcceptEdits));
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn implementing_keeps_a_mode_the_person_chose_after_the_plan_came() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    // The person leaves plan mode on their own; the plan still waits.
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::AcceptEdits),
            None,
        )
        .await
        .unwrap();
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals.len(), 1);
    let events = implement(&rig, session.id, &request).await;
    assert!(labels(&events).contains(&"turn_started:Human".to_owned()));
    assert_eq!(
        last_user_text(&rig, session.id).await,
        fleet_core::plan::IMPLEMENT_PROMPT
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::AcceptEdits);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn implementing_while_a_turn_runs_is_refused_and_changes_nothing() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(Some("fake:plan=1,chunks=40,interval_ms=25"), None)
        .await;
    to_plan_mode(&rig, session.id).await;
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    // A turn the person did not start (it does not settle the plan) runs.
    rig.kernel
        .sessions
        .send_turn_as(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text(format!("a long system turn {}", "x".repeat(200))),
            Provenance::System,
        )
        .await
        .unwrap();
    let refused = rig
        .kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused}");
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(
        row.permission_mode,
        PermissionMode::Plan,
        "the mode is untouched"
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(
        detail.pending_approvals,
        vec![request],
        "the plan still waits"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_plan_feedback_checks_references_before_delivery() {
    let probe = Arc::new(Probe {
        claude: true,
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.harness.kind = HarnessKind::Claude;
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let request = probe_block_plan(&rig, &probe, session.id).await;
    let note = rig.home.path().join("fixture-note");
    std::fs::write(&note, b"fixture").unwrap();
    let before = probe.starts.load(Ordering::SeqCst);
    let response = rig
        .kernel
        .sessions
        .respond(
            session.id,
            request.id,
            Decision::Answered {
                text: format!("file://{}", note.display()),
            },
        )
        .await;
    assert!(response.is_err());
    assert_eq!(probe.starts.load(Ordering::SeqCst), before);
    assert!(probe.steers.lock().unwrap().is_empty());
    assert_eq!(
        rig.kernel
            .sessions
            .detail(session.id)
            .await
            .unwrap()
            .pending_approvals,
        vec![request]
    );
}

#[cfg(unix)]
pub(super) fn mention_frame_recorder(dir: &Path) -> Arc<dyn HarnessDriver> {
    use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
    use std::os::unix::fs::PermissionsExt as _;

    let binary = dir.join("mock-claude");
    std::fs::write(&binary, r"#!/usr/bin/env python3
import json, pathlib, sys
here = pathlib.Path(__file__).parent
for line in sys.stdin:
    frame = json.loads(line)
    if frame['type'] == 'control_request':
        init = json.loads((here / 'init.json').read_text())
        print(json.dumps({'type':'control_response','response':{'subtype':'success','request_id':frame['request_id'],'response':init}}), flush=True)
    elif frame['type'] == 'user':
        with (here / 'received').open('a') as record:
            record.write(line)
").unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    Arc::new(ClaudeDriver::new(
        ClaudeConfig::with_binary(binary),
        Supervisor::new(),
    ))
}

#[cfg(unix)]
#[tokio::test]
async fn unverified_initial_text_must_not_be_treated_as_generated_prose() {
    caller_initial_text(Caller::Unverified {
        conflicting_session_evidence: false,
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn remote_initial_text_must_not_be_treated_as_generated_prose() {
    caller_initial_text(Caller::Remote(fleet_daemon::ctx::RemoteCaller {
        controller: None,
    }))
    .await;
}

#[cfg(unix)]
async fn caller_initial_text(caller: Caller) {
    let files = TempDir::new().unwrap();
    let rig = rig_with(
        limits(8, 4),
        DriverRegistry::new().with(mention_frame_recorder(files.path())),
    )
    .await;
    let reason = "this Claude CLI does not support safe file mentions; update Claude Code to 2.1.248 or later, or remove the @mention";
    for init in [r#"{"claude_code_version":"2.1.247"}"#, "{}"] {
        std::fs::write(files.path().join("init.json"), init).unwrap();
        let mut ctx = RequestCtx::internal();
        ctx.caller = caller.clone();
        let mut req = rig.req(None, Some("discuss @fixture"));
        req.harness = HarnessRef::new(HarnessKind::Claude);
        let mut events = rig.subscribe();
        match rig.kernel.sessions.create(&ctx, req).await {
            Err(error) => assert!(error.message.contains(reason), "{error:?}"),
            Ok(session) => {
                tokio::time::timeout(WAIT, async {
                    loop {
                        assert!(
                            !files.path().join("received").exists(),
                            "caller prompt reached the mock"
                        );
                        if let Some(Delivery::Event(event)) = events.next().await
                            && let EventBody::Session { event, .. } = event.body.as_ref()
                            && event.session == session.id
                            && let EventKind::Notice { notice } = &event.kind
                            && notice.code == "initial_prompt_failed"
                        {
                            assert!(notice.message.contains(reason), "{notice:?}");
                            assert!(notice.message.ends_with("\n\ndiscuss @fixture"));
                            break;
                        }
                    }
                })
                .await
                .expect("visible initial-prompt refusal");
            }
        }
        assert!(!files.path().join("received").exists());
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn caller_plan_feedback_is_checked_for_live_and_parked_plans() {
    for parked in [false, true] {
        let probe = Arc::new(Probe {
            claude: true,
            ..Probe::default()
        });
        let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
        let mut create = rig.req(None, None);
        create.harness.kind = HarnessKind::Claude;
        let session = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), create)
            .await
            .unwrap();
        let request = probe_block_plan(&rig, &probe, session.id).await;
        if parked {
            rig.kernel.sessions.park(session.id).await.unwrap();
        }
        let note = rig.home.path().join("fixture-note");
        std::fs::write(&note, b"fixture").unwrap();
        let before = probe.starts.load(Ordering::SeqCst);
        let error = rig
            .kernel
            .sessions
            .respond_as(
                session.id,
                request.id,
                Decision::Answered {
                    text: format!("review @{}", note.display()),
                },
                false,
            )
            .await
            .expect_err("caller feedback naming private state must be refused");
        assert!(error.message.contains("protected store"), "{error:?}");
        assert_eq!(probe.starts.load(Ordering::SeqCst), before);
        assert!(probe.steers.lock().unwrap().is_empty());
        assert_eq!(
            rig.kernel
                .sessions
                .detail(session.id)
                .await
                .unwrap()
                .pending_approvals,
            vec![request]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keeping_planning_sends_the_feedback_and_stays_in_plan_mode() {
    use fleet_core::plan;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    let mut sub = rig.subscribe();
    // The feedback's turn proposes again (two plans: the later one stays).
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(
                plan::KEEP_PLANNING,
                DecisionEffect::DenyOnce,
                Some("cap at 60 s\n!plan \"# v2\"\n!plan \"# v3\""),
            ),
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    let names = labels(&events);
    assert!(
        names.contains(&"turn_started:Human".to_owned()),
        "{names:?}"
    );
    // The answered plan is resolved; of the two this turn proposed only the
    // later is ever offered, after the turn's end (the earlier, replaced
    // before anyone saw it, is resolved as cancelled, never offered).
    assert_eq!(
        names.iter().filter(|l| *l == "approval_resolved").count(),
        2,
        "{names:?}"
    );
    let ended = names
        .iter()
        .position(|l| l.starts_with("turn_ended"))
        .unwrap();
    assert_eq!(names.last().map(String::as_str), Some("approval_requested"));
    assert!(ended < names.len() - 1, "{names:?}");
    let offered: Vec<_> = offered_requests(&events);
    assert_eq!(offered.len(), 1, "{offered:?}");
    assert_eq!(offered[0].subject.plan(), Some("# v3"));
    assert_quiet(&mut sub, &["approval_requested", "approval_resolved"]).await;
    assert!(
        last_user_text(&rig, session.id)
            .await
            .starts_with("cap at 60 s")
    );
    let pending = wait_for_plan(&rig, session.id, "# v3").await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::Plan);
    assert_eq!(row.pending_plan.map(|p| p.request), Some(pending.id));

    // Free text (a client that shows the plan as a question) is feedback.
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            pending.id,
            Decision::Answered {
                text: "split phase 2".into(),
            },
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l.starts_with("turn_ended")).await;
    assert_eq!(
        resolved_decision(&events),
        pick(
            plan::KEEP_PLANNING,
            DecisionEffect::DenyOnce,
            Some("split phase 2")
        )
    );
    assert_eq!(last_user_text(&rig, session.id).await, "split phase 2");
}

/// The requests `events` offer, in order.
fn offered_requests(events: &[EventBody]) -> Vec<ApprovalRequest> {
    events
        .iter()
        .filter_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::ApprovalRequested { request } => Some(request.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Fails when `sub` delivers an event labelled one of `labels` within a
/// short while.
async fn assert_quiet(sub: &mut Subscription, labels: &[&str]) {
    let until = Instant::now() + Duration::from_millis(300);
    while let Ok(Some(delivery)) = tokio::time::timeout_at(until.into(), sub.next()).await {
        if let Delivery::Event(e) = delivery {
            let l = label(&e.body);
            assert!(!labels.contains(&l.as_str()), "unexpected {l}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_plans_in_one_turn_offer_only_the_later() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some(PLANNER), None).await;
    to_plan_mode(&rig, session.id).await;
    let (request, events) =
        propose(&rig, session.id, "plan\n!plan \"# one\"\n!plan \"# two\"").await;
    let names = labels(&events);
    assert_eq!(request.subject.plan(), Some("# two"));
    // The replaced plan was never offered, yet is resolved (cancelled), so
    // nothing can hold on to it.
    assert_eq!(offered_requests(&events), vec![request.clone()]);
    let resolved: Vec<_> = events
        .iter()
        .filter_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::ApprovalResolved { request, decision } => {
                    Some((*request, decision.clone()))
                }
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(resolved.len(), 1, "{names:?}");
    assert_ne!(resolved[0].0, request.id);
    assert_eq!(resolved[0].1, Decision::Cancelled);
    let ended = names
        .iter()
        .position(|l| l.starts_with("turn_ended"))
        .unwrap();
    let asked = names
        .iter()
        .position(|l| l == "approval_requested")
        .unwrap();
    assert!(ended < asked, "{names:?}");
    assert_quiet(&mut rig.subscribe(), &["approval_requested"]).await;
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
}

/// Waits until the only pending approval of `id` is the plan `plan`.
async fn wait_for_plan(rig: &Rig, id: SessionId, plan: &str) -> ApprovalRequest {
    let deadline = Instant::now() + WAIT;
    loop {
        let pending = rig
            .kernel
            .sessions
            .detail(id)
            .await
            .unwrap()
            .pending_approvals;
        if let [only] = pending.as_slice()
            && only.subject.plan() == Some(plan)
        {
            return only.clone();
        }
        assert!(
            Instant::now() < deadline,
            "plan {plan:?} not offered: {pending:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keeping_planning_without_feedback_or_writing_to_the_session_settles_a_plan() {
    use fleet_core::plan;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    // No message: resolved, nothing sent.
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(plan::KEEP_PLANNING, DecisionEffect::DenyOnce, Some("  ")),
        )
        .await
        .unwrap();
    let after = collect_until(&mut sub, |l| l == "approval_resolved").await;
    assert!(!labels(&after).iter().any(|l| l.starts_with("turn_started")));
    assert_eq!(rig.state(session.id).await, SessionState::Idle);
    // A structured answer is not one a plan takes.
    let (next, _) = propose(&rig, session.id, "again\n!plan \"# Next\"").await;
    let refused = rig
        .kernel
        .sessions
        .respond(
            session.id,
            next.id,
            Decision::Answers {
                answers: Vec::new(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::InvalidRequest, "{refused}");
    // Writing to the session is keeping planning: settled, with no message.
    let mut sub = rig.subscribe();
    rig.send(session.id, "what about jitter?").await.unwrap();
    let events = collect_until(&mut sub, |l| l.starts_with("turn_ended")).await;
    assert_eq!(
        resolved_decision(&events),
        pick(plan::KEEP_PLANNING, DecisionEffect::DenyOnce, None)
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);
    assert_eq!(detail.session.pending_plan, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_session_keeps_its_plan_and_offers_it_again_on_resume() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    let mut sub = rig.subscribe();
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    rig.wait_live(0).await;
    // Not withdrawn: nothing resolves it, and the parked session still lists
    // it (read from the transcript) and says it needs the person.
    let events = collect_until(&mut sub, |l| l == "upsert:parked").await;
    assert!(
        !labels(&events)
            .iter()
            .any(|l| l == "approval_resolved" || l == "notice:plan_withdrawn"),
        "{:?}",
        labels(&events)
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request.clone()]);
    assert!(detail.session.awaits_plan());

    // Resumed: the same request is offered again by the live session.
    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), session.id, StopScope::Session)
        .await
        .unwrap();
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert!(detail.session.state.is_live());
    assert_eq!(detail.pending_approvals, vec![request.clone()]);

    // Parked again, it is answered straight away: the session comes back to
    // implement it.
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    rig.wait_live(0).await;
    let events = implement(&rig, session.id, &request).await;
    assert!(labels(&events).contains(&"turn_started:Human".to_owned()));
    assert_eq!(
        last_user_text(&rig, session.id).await,
        fleet_core::plan::IMPLEMENT_PROMPT
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.pending_plan, None);
    assert_eq!(row.permission_mode, PermissionMode::Ask);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_that_cannot_come_back_withdraws_its_plan_and_says_so() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some("fake:plan=1,resume=0"), None).await;
    to_plan_mode(&rig, session.id).await;
    propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    let mut sub = rig.subscribe();
    rig.kernel.sessions.stop(session.id).await.unwrap();
    let events = collect_until(&mut sub, |l| l == "notice:plan_withdrawn").await;
    assert_eq!(resolved_decision(&events), Decision::Cancelled);
    let notice = events
        .iter()
        .find_map(|b| match b {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::Notice { notice } if notice.code == "plan_withdrawn" => {
                    Some(notice.message.clone())
                }
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    assert_eq!(
        notice,
        "Proposed plan withdrawn when the session was stopped; ask the agent to implement it"
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.pending_plan, None);
}

/// Makes the probe session `id` propose a plan as a `<proposed_plan>` block of
/// an assistant message (no plan item), outside a turn, and waits for it.
async fn probe_block_plan(rig: &Rig, probe: &Probe, id: SessionId) -> ApprovalRequest {
    let sink = probe.sink(id);
    let message = fleet_core::event::Item {
        id: fleet_core::ItemId::new(),
        turn: None,
        body: ItemBody::Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text:
                    "Here it is.\n<proposed_plan>\n# From the block\n\n1. Do it\n</proposed_plan>"
                        .into(),
            }],
        },
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    let request = ApprovalRequest {
        id: RequestId::new(),
        turn: TurnId::new(),
        item: Some(message.id),
        subject: ApprovalSubject::Plan {
            plan: "# From the block\n\n1. Do it".into(),
        },
        options: fleet_core::plan::options(),
    };
    sink.emit(EventKind::ItemUpserted { item: message })
        .await
        .unwrap();
    sink.emit(EventKind::ApprovalRequested {
        request: request.clone(),
    })
    .await
    .unwrap();
    let deadline = Instant::now() + WAIT;
    loop {
        let detail = rig.kernel.sessions.detail(id).await.unwrap();
        if detail.pending_approvals == vec![request.clone()] && detail.session.awaits_plan() {
            return request;
        }
        assert!(
            Instant::now() < deadline,
            "the plan is not pending: {detail:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Entering plan mode saves the authorized mode, not a higher one the
/// harness reported: implementing the plan restores only what fleet
/// authorized, and a reopen runs it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn implementing_a_plan_never_restores_a_reported_mode() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let set = |mode| {
        rig.kernel.sessions.update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(mode),
            None,
        )
    };
    set(PermissionMode::Ask).await.unwrap();
    let sink = probe.sink(session.id);
    sink.send(HarnessEvent::PermissionMode(PermissionMode::FullAccess))
        .await
        .unwrap();
    wait_for("the report shows on the row", || async {
        let row = rig.kernel.sessions.get(session.id).await.ok()?;
        (row.authorized_mode == Some(PermissionMode::Ask)).then_some(())
    })
    .await;
    // The agent enters plan mode by itself.
    sink.send(HarnessEvent::PermissionMode(PermissionMode::Plan))
        .await
        .unwrap();
    wait_for("plan mode shows", || async {
        let row = rig.kernel.sessions.get(session.id).await.ok()?;
        (row.permission_mode == PermissionMode::Plan).then_some(())
    })
    .await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.mode_before_plan, Some(PermissionMode::Ask));
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    let request = probe_block_plan(&rig, &probe, session.id).await;
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap();
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::Ask, "{row:?}");
    assert_eq!(row.reopen_mode(), PermissionMode::Ask, "a reopen runs Ask");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_from_a_message_block_survives_park_and_resume() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    let request = probe_block_plan(&rig, &probe, session.id).await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    rig.wait_live(0).await;
    // Read back from the message's block.
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request.clone()]);
    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), session.id, StopScope::Session)
        .await
        .unwrap();
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert!(detail.session.state.is_live());
    assert_eq!(detail.pending_approvals, vec![request]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_session_withdraws_its_plan_and_a_crashed_resumable_one_keeps_it() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    // Failed by fleet (an escalation): nobody can answer it any more.
    let session = rig.create(None, None).await;
    probe_block_plan(&rig, &probe, session.id).await;
    let mut sub = rig.subscribe();
    probe
        .sink(session.id)
        .send(HarnessEvent::PermissionMode(PermissionMode::FullAccess))
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "notice:plan_withdrawn").await;
    assert_eq!(resolved_decision(&events), Decision::Cancelled);
    rig.wait_state(session.id, "failed", |s| {
        matches!(s, SessionState::Failed { .. })
    })
    .await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.pending_plan, None);

    // A crash of a harness that can resume ends parked: the plan is kept,
    // as for a park.
    let session = rig.create(None, None).await;
    let request = probe_block_plan(&rig, &probe, session.id).await;
    probe
        .sink(session.id)
        .send(HarnessEvent::Exited {
            error: Some("boom".into()),
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
}

/// Reads `id` until it has ended (`done`) and its live entry is gone,
/// asserting every read lists `request` as pending.
async fn plan_listed_throughout(
    rig: &Rig,
    id: SessionId,
    request: &ApprovalRequest,
    done: SessionState,
) {
    let deadline = Instant::now() + WAIT;
    loop {
        let detail = rig.kernel.sessions.detail(id).await.unwrap();
        assert_eq!(
            detail.pending_approvals,
            vec![request.clone()],
            "a read in {:?} lost the plan",
            detail.session.state
        );
        if detail.session.state == done && rig.kernel.sessions.counters().live == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "never ended: {detail:?}");
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_plan_stays_listed_when_the_session_ends_mid_turn() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;

    // Crashed while a turn the agent started runs: the cut turn is closed,
    // and the plan of the earlier turn is kept throughout.
    let session = rig.create(None, None).await;
    let request = probe_block_plan(&rig, &probe, session.id).await;
    let sink = probe.sink(session.id);
    sink.emit(EventKind::TurnStarted {
        turn: TurnId::new(),
        provenance: Provenance::Human,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;
    let mut sub = rig.subscribe();
    let crash = async {
        sink.send(HarnessEvent::Exited {
            error: Some("boom".into()),
        })
        .await
        .unwrap();
        let events = collect_until(&mut sub, |l| l == "upsert:parked").await;
        // Right on the state change, while the actor is still closing.
        let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
        assert_eq!(detail.pending_approvals, vec![request.clone()]);
        events
    };
    let (events, ()) = tokio::join!(
        crash,
        plan_listed_throughout(&rig, session.id, &request, SessionState::Parked)
    );
    let names = labels(&events);
    assert!(
        names.iter().any(|l| l.starts_with("turn_ended")),
        "{names:?}"
    );
    assert!(
        !names
            .iter()
            .any(|l| l == "approval_resolved" || l == "notice:plan_withdrawn"),
        "{names:?}"
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
    assert!(detail.session.awaits_plan());

    // Stopped while such a turn runs: the same.
    let session = rig.create(None, None).await;
    let request = probe_block_plan(&rig, &probe, session.id).await;
    probe
        .sink(session.id)
        .emit(EventKind::TurnStarted {
            turn: TurnId::new(),
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;
    let stop = async { rig.kernel.sessions.stop(session.id).await.unwrap() };
    tokio::join!(
        stop,
        plan_listed_throughout(&rig, session.id, &request, SessionState::Stopped)
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_the_tab_withdraws_the_plan() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .update(session.id, None, Some(true), None)
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "notice:plan_withdrawn").await;
    let resolved = events.iter().find_map(|b| match b {
        EventBody::Session { event, .. } => match &event.kind {
            EventKind::ApprovalResolved { request, decision } => Some((*request, decision.clone())),
            _ => None,
        },
        _ => None,
    });
    assert_eq!(resolved, Some((request.id, Decision::Cancelled)));
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert!(detail.session.hidden);
    assert_eq!(detail.session.pending_plan, None);
    assert_eq!(detail.pending_approvals, vec![]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_plan_is_kept_planning_without_starting_the_agent() {
    use fleet_core::plan;
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    rig.wait_live(0).await;
    // No feedback: settled on the row; the agent is not started.
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(plan::KEEP_PLANNING, DecisionEffect::DenyOnce, None),
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_resolved").await;
    assert_eq!(
        resolved_decision(&events),
        pick(plan::KEEP_PLANNING, DecisionEffect::DenyOnce, None)
    );
    assert_eq!(rig.state(session.id).await, SessionState::Parked);
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.session.pending_plan, None);
    assert_eq!(detail.pending_approvals, vec![]);

    // With feedback: sent as the person's message, which brings the session
    // back (as any message does) and settles the plan as kept planning.
    let (request, _) = propose(&rig, session.id, "again\n!plan \"# Again\"").await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    rig.wait_live(0).await;
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            Decision::Answered {
                text: "smaller steps".into(),
            },
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l.starts_with("turn_ended")).await;
    // The message resumed the session and, as the person's message, settled
    // the plan as kept planning, never offering it again first.
    assert!(
        offered_requests(&events).is_empty(),
        "{:?}",
        labels(&events)
    );
    assert_eq!(
        resolved_decision(&events),
        pick(plan::KEEP_PLANNING, DecisionEffect::DenyOnce, None)
    );
    assert_eq!(last_user_text(&rig, session.id).await, "smaller steps");
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::Plan);
    assert_eq!(row.pending_plan, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dismissed_stopped_plan_stays_in_history_after_restart() {
    let mut rig = rig(limits(8, 4), FakeConfig::default()).await;
    let (session, request) = planned(&rig).await;
    let id = session.id;
    rig.kernel.sessions.stop(id).await.unwrap();
    rig.wait_live(0).await;
    let body = RequestBody::DismissPlan {
        session: id,
        request: request.id,
    };
    let ctx = RequestCtx::internal();
    rig.kernel.handle(&ctx, body.clone()).await.unwrap();
    let error = rig.kernel.handle(&ctx, body).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    rig.kernel.shutdown().await;
    rig.kernel = open_kernel(rig.home.path(), limits(8, 4), fake(FakeConfig::default())).await;
    let detail = rig.kernel.sessions.detail(id).await.unwrap();
    assert_eq!(detail.session.state, SessionState::Stopped);
    assert!(detail.session.pending_plan.is_none());
    assert_eq!(detail.pending_approvals, [] as [ApprovalRequest; 0]);
    assert!(rig.items(id).await.iter().any(|item| {
        Some(item.id) == request.item
            && matches!(&item.body, ItemBody::Plan { markdown, .. }
            if markdown.as_deref() == request.subject.plan())
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_of_a_session_that_cannot_reopen_can_still_be_dismissed() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let gone = tempfile::tempdir().unwrap();
    let mut req = create_req(gone.path(), Some(PLANNER), None);
    req.permission_mode = Some(PermissionMode::Plan);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| *s == SessionState::Parked)
        .await;
    rig.wait_live(0).await;
    drop(gone); // its working directory is gone: it cannot come back
    let refused = rig
        .kernel
        .sessions
        .resume(&RequestCtx::internal(), session.id, StopScope::Session)
        .await;
    assert!(refused.is_err(), "{refused:?}");
    rig.kernel
        .sessions
        .respond(session.id, request.id, Decision::Cancelled)
        .await
        .unwrap();
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.pending_plan, None);
    assert_eq!(row.state, SessionState::Parked);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_implementation_the_harness_refuses_puts_plan_mode_back_and_offers_the_plan_again() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(Some("fake:plan=1,refuse_implement=1"), None)
        .await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::AcceptEdits),
            None,
        )
        .await
        .unwrap();
    to_plan_mode(&rig, session.id).await;
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    let names = labels(&events);
    assert!(
        names.contains(&"turn_ended:failed(false)".to_owned()),
        "{names:?}"
    );
    assert!(
        names.contains(&"notice:plan_not_started".to_owned()),
        "{names:?}"
    );
    // The re-offer is announced before sync_pending_plan updates the row.
    // Wait for that update before taking the snapshot asserted below.
    wait_for("the reoffered plan's session row", async || {
        matches!(
            next_body(&mut sub).await,
            EventBody::SessionUpserted(row)
                if row.id == session.id
                    && row.pending_plan.is_some_and(|p| p.request == request.id)
        )
        .then_some(())
    })
    .await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(
        row.permission_mode,
        PermissionMode::Plan,
        "plan mode is back"
    );
    assert_eq!(row.mode_before_plan, Some(PermissionMode::AcceptEdits));
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
    assert!(detail.session.awaits_plan());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_refusal_keeps_a_mode_the_person_chose_meanwhile() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(Some("fake:plan=1,refuse_implement=1,interval_ms=400"), None)
        .await;
    to_plan_mode(&rig, session.id).await;
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap();
    // While the implementation turn waits, the person picks another mode.
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::AcceptEdits),
            None,
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(labels(&events).contains(&"notice:plan_not_started".to_owned()));
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(
        row.permission_mode,
        PermissionMode::AcceptEdits,
        "the person's mode stays"
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_implementation_that_may_have_started_is_not_offered_again() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(Some("fake:plan=1,refuse_implement=2"), None)
        .await;
    to_plan_mode(&rig, session.id).await;
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l.starts_with("turn_ended")).await;
    assert!(
        labels(&events).contains(&"turn_ended:failed(true)".to_owned()),
        "{:?}",
        labels(&events)
    );
    // A failure that may be retried (a timed-out start) may have started it:
    // no second offer, no plan mode back.
    assert_quiet(&mut sub, &["approval_requested", "notice:plan_not_started"]).await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::Ask);
    assert_eq!(row.pending_plan, None);
}

/// A start the harness took but whose reply was lost (a timeout) is
/// ambiguous: the plan stays answered, in the mode it left plan mode for,
/// and is not offered again, so a second answer cannot implement it twice
///.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_implementation_whose_start_reply_was_lost_is_not_offered_again() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig
        .create(Some("fake:plan=1,ambiguous_implement=2"), None)
        .await;
    to_plan_mode(&rig, session.id).await;
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    let mut sub = rig.subscribe();
    let answered = rig
        .kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap_err();
    assert_eq!(answered.code, ErrorCode::Timeout, "{answered}");
    assert!(answered.message.contains("pending"), "{answered}");
    let events = collect_until(&mut sub, |l| l == "notice:plan_start_unknown").await;
    assert!(
        labels(&events).contains(&"approval_resolved".to_owned()),
        "{:?}",
        labels(&events)
    );
    assert_quiet(&mut sub, &["approval_requested", "notice:plan_not_started"]).await;
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(
        row.permission_mode,
        PermissionMode::Ask,
        "no plan mode back"
    );
    assert_eq!(row.pending_plan, None);
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);
    let again = rig
        .kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap_err();
    assert_eq!(again.code, ErrorCode::NotFound, "{again}");
}

/// A start the harness refuses definitely (busy) sent nothing: the durable
/// claim is undone, and the plan stays offered, on the stored row too, in
/// plan mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_implementation_the_harness_refuses_to_start_stays_offered() {
    implementation_refused_to_start_stays_offered("fake:plan=1,busy_implement=1").await;
}

/// Review finding: `Unavailable` (the Codex pool, or a compaction Codex
/// may still run) is a definite refusal too, not a start that may have
/// happened: the plan stays offered and the session runs no turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_implementation_refused_as_unavailable_stays_offered() {
    implementation_refused_to_start_stays_offered("fake:plan=1,busy_implement=2").await;
}

async fn implementation_refused_to_start_stays_offered(agent: &str) {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some(agent), None).await;
    to_plan_mode(&rig, session.id).await;
    let (request, _) = propose(&rig, session.id, "plan\n!plan \"# P\"").await;
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            pick(fleet_core::plan::IMPLEMENT, DecisionEffect::AllowOnce, None),
        )
        .await
        .unwrap_err();
    // The stored row, not the live one: the undo is durable.
    let id = session.id;
    let row = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .expect("row");
    assert_eq!(row.permission_mode, PermissionMode::Plan, "plan mode back");
    assert_eq!(
        row.pending_plan,
        Some(fleet_core::plan::PendingPlan {
            implementing: None,
            claim: None,
            ..row.pending_plan.expect("the row keeps the plan")
        }),
        "no claim left"
    );
    assert_eq!(row.pending_plan.map(|p| p.request), Some(request.id));
    // Nothing started: the plan's turn is still the last one.
    let live = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(live.last_turn.map(|last| last.turn), Some(request.turn));
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_auto_approves_fallback_without_waiting_for_a_person() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut request = rig.req(None, None);
    request.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![
            offered("remember", DecisionEffect::AllowAlways),
            offered("once", DecisionEffect::AllowOnce),
        ],
    );
    let id = request.id;
    let sink = probe.sink(session.id);
    sink.emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    for (code, message) in [
        (
            "permission_auto_approved",
            "Tool permission auto-approved in full access",
        ),
        ("test_marker", "after the permission notices"),
    ] {
        sink.emit(EventKind::Notice {
            notice: fleet_core::event::Notice {
                severity: fleet_core::event::Severity::Info,
                code: code.into(),
                message: message.into(),
                limit: None,
                compaction: None,
            },
        })
        .await
        .unwrap();
    }
    let events = collect_until(&mut sub, |l| l == "notice:test_marker").await;
    let labels = labels(&events);
    assert!(
        !labels
            .iter()
            .any(|l| l == "approval_requested" || l == "upsert:awaitingapproval")
    );
    assert_eq!(
        rig.kernel
            .sessions
            .detail(session.id)
            .await
            .unwrap()
            .pending_approvals,
        vec![]
    );
    assert_eq!(
        probe.decisions(),
        vec![(
            id,
            Decision::Selected {
                option: "once".into(),
                effect: DecisionEffect::AllowOnce,
                message: None
            }
        )]
    );
    assert!(
        !labels
            .iter()
            .any(|l| l == "notice:permission_auto_approved"),
        "automatic permission success was published in session events: {labels:?}"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_reports_the_adapter_cancellation_instead_of_approval() {
    let probe = Arc::new(Probe::default());
    probe.cancel_response.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let id = request.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    let events = collect_until(&mut sub, |label| {
        label == "notice:permission_auto_cancelled"
    })
    .await;
    let labels = labels(&events);
    assert!(
        !labels
            .iter()
            .any(|label| label == "notice:permission_auto_approved"),
        "{labels:?}"
    );
    assert_eq!(probe.decisions(), vec![(id, Decision::Cancelled)]);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_waits_for_a_self_deadlined_approval_outcome() {
    let probe = Arc::new(Probe {
        response_delay: Some(fleet_harness::HANDLE_CALL_BUDGET + Duration::from_secs(4)),
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let id = request.id;
    let sink = probe.sink(session.id);
    sink.emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    probe.wait_for_decision(id).await;
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    let events = collect_until(&mut sub, |label| label.starts_with("turn_ended:")).await;
    let labels = labels(&events);
    assert_eq!(labels.last().unwrap(), "turn_ended:completed");
    assert!(
        !labels
            .iter()
            .any(|label| label == "notice:permission_auto_approve_failed"),
        "{labels:?}"
    );
    assert_eq!(
        probe.decisions(),
        vec![(
            id,
            Decision::Selected {
                option: "once".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            }
        )]
    );
    rig.kernel.shutdown().await;
}

/// Rule (c): full access set during a connection grants no automatic
/// allow there: the pending tool stays with the person, and the person is
/// told the switch waits for a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn switching_to_full_access_mid_turn_leaves_a_pending_tool_to_the_person() {
    let rig = rig(limits(8, 4), FakeConfig::default()).await;
    let session = rig.create(Some("fake:tools=1,approval=1"), None).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, "run it").await.unwrap();
    collect_until(&mut sub, |l| l == "upsert:awaitingapproval").await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::FullAccess),
            None,
        )
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "notice:permission_mode_deferred").await;
    assert!(
        !labels(&events)
            .iter()
            .any(|l| l == "notice:permission_auto_approved"),
        "{:?}",
        labels(&events)
    );
    assert_eq!(
        rig.kernel
            .sessions
            .detail(session.id)
            .await
            .unwrap()
            .pending_approvals
            .len(),
        1
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approval_overflow_cancels_the_excess_request_instead_of_hiding_its_id() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let mut ids = Vec::new();
    for _ in 0..257 {
        let request = approval(
            turn,
            tool_subject(),
            vec![offered("once", DecisionEffect::AllowOnce)],
        );
        ids.push(request.id);
        probe
            .sink(session.id)
            .emit(EventKind::ApprovalRequested { request })
            .await
            .unwrap();
    }
    collect_until(&mut sub, |l| l == "notice:approval_limit").await;
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(
        detail
            .pending_approvals
            .iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        ids[..256]
    );
    assert_eq!(probe.decisions(), vec![(ids[256], Decision::Cancelled)]);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_never_grants_a_persistent_allow_and_cancels_without_any_allow() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    // Only a persistent allow (an ACP agent may offer just `allow_always`):
    // a grant that could outlive full access inside the harness is never
    // picked automatically. The request waits for a person.
    let persistent = approval(
        turn,
        tool_subject(),
        vec![
            offered("always", DecisionEffect::AllowAlways),
            offered("reject", DecisionEffect::DenyOnce),
        ],
    );
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested {
            request: persistent.clone(),
        })
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(
        !labels(&events)
            .iter()
            .any(|l| l.starts_with("notice:permission_auto")),
        "{:?}",
        labels(&events)
    );
    assert_eq!(probe.decisions(), vec![]);
    assert_eq!(
        rig.kernel
            .sessions
            .detail(session.id)
            .await
            .unwrap()
            .pending_approvals,
        vec![persistent.clone()]
    );
    // No allow at all: nothing to approve, so it is cancelled.
    let deny = approval(
        turn,
        tool_subject(),
        vec![offered("only", DecisionEffect::DenyOnce)],
    );
    let id = deny.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request: deny })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "notice:permission_auto_cancelled").await;
    assert_eq!(probe.decisions(), vec![(id, Decision::Cancelled)]);
    assert_eq!(
        rig.kernel
            .sessions
            .detail(session.id)
            .await
            .unwrap()
            .pending_approvals,
        vec![persistent]
    );
    rig.kernel.shutdown().await;
}

/// A permission request of a turn that already ended (it arrived after the
/// turn's cancel) is cancelled; the full-access policy of the turn that runs
/// now never answers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_never_approves_a_request_of_an_ended_turn() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let old = rig.probe_turn(&probe, session.id).await;
    rig.kernel.sessions.interrupt(session.id).await.unwrap();
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn: old,
            outcome: TurnOutcome::Interrupted,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let late = approval(
        old,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let id = late.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request: late })
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l.starts_with("notice:permission_auto")).await;
    assert!(
        labels(&events)
            .iter()
            .any(|l| l == "notice:permission_auto_cancelled"),
        "{:?}",
        labels(&events)
    );
    assert_eq!(probe.decisions(), vec![(id, Decision::Cancelled)]);
    rig.kernel.shutdown().await;
}

/// The automatic allow is checked again where the harness commits it: a
/// lower mode the harness reports while the answer waits for queue room
/// withdraws the allow. The request is cancelled and never shown again, also
/// when the harness withdrew it meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mode_lowered_while_the_automatic_allow_waits_sends_no_allow() {
    let probe = Arc::new(Probe {
        respond_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let sink = probe.sink(session.id);
    sink.emit(EventKind::ApprovalRequested {
        request: request.clone(),
    })
    .await
    .unwrap();
    let gate = probe.respond_gate.as_ref().unwrap();
    // The allow is chosen and waits in the adapter.
    gate.entered.acquire().await.unwrap().forget();
    sink.send(HarnessEvent::PermissionMode(PermissionMode::Ask))
        .await
        .unwrap();
    sink.emit(EventKind::ApprovalResolved {
        request: request.id,
        decision: Decision::Cancelled,
    })
    .await
    .unwrap();
    wait_for("the lower mode is applied", || async {
        (rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .permission_mode
            == PermissionMode::Ask)
            .then_some(())
    })
    .await;
    gate.release.add_permits(1);
    let events = collect_until(&mut sub, |l| l == "notice:permission_auto_withdrawn").await;
    let labels = labels(&events);
    assert!(
        !labels
            .iter()
            .any(|l| l == "notice:permission_auto_approved" || l == "approval_requested"),
        "{labels:?}"
    );
    assert!(
        !probe
            .decisions()
            .iter()
            .any(|(_, d)| matches!(d, Decision::Selected { .. })),
        "no allow reached the harness"
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![]);
    assert!(
        !matches!(detail.session.state, SessionState::Failed { .. }),
        "{:?}",
        detail.session.state
    );
    rig.kernel.shutdown().await;
}

/// In full access, a request the harness will not take an automatic answer
/// for (an ACP tool call its turn did not announce) is shown to the person
/// with a notice saying why, and never allowed automatically.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_shows_a_request_the_harness_will_not_take_automatically() {
    let probe = Arc::new(Probe::default());
    probe.needs_person.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested {
            request: request.clone(),
        })
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    let labels = labels(&events);
    assert!(
        labels.iter().any(|l| l == "notice:permission_needs_person"),
        "{labels:?}"
    );
    assert!(
        !labels
            .iter()
            .any(|l| l == "notice:permission_auto_approved"),
        "{labels:?}"
    );
    assert_eq!(
        probe.decisions(),
        vec![],
        "nothing was allowed automatically"
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request]);
    assert!(
        !matches!(detail.session.state, SessionState::Failed { .. }),
        "{:?}",
        detail.session.state
    );
    rig.kernel.shutdown().await;
}

/// G1: a permission mode edit received for a session but not yet applied
/// stops automatic allows: a request that arrives meanwhile is shown to the
/// person with a notice, and nothing is allowed for it automatically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mode_edit_waiting_in_the_queue_stops_automatic_allows() {
    let probe = Arc::new(Probe {
        respond_gate: Some(Gate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }),
        ..Probe::default()
    });
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let sink = probe.sink(session.id);
    let first = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    sink.emit(EventKind::ApprovalRequested { request: first })
        .await
        .unwrap();
    // The actor waits on the first automatic answer; a downgrade queues.
    let gate = probe.respond_gate.as_ref().unwrap();
    gate.entered.acquire().await.unwrap().forget();
    let queued = rig.kernel.sessions.edit_queued().arm(session.id);
    let kernel = Arc::clone(&rig.kernel);
    let id = session.id;
    let edit = tokio::spawn(async move {
        kernel
            .sessions
            .update_settings(
                id,
                fleet_core::Change::Keep,
                fleet_core::Change::Keep,
                Some(PermissionMode::Ask),
                None,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), queued)
        .await
        .expect("the edit is queued")
        .unwrap();
    // Registered with the harness before it was queued.
    assert!(
        probe.mode_edits.load(Ordering::SeqCst) > 0,
        "the harness sees the queued edit"
    );
    let second = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let second_id = second.id;
    sink.emit(EventKind::ApprovalRequested { request: second })
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(
        labels(&events)
            .iter()
            .any(|l| l == "notice:permission_needs_person"),
        "{:?}",
        labels(&events)
    );
    assert!(
        !probe.decisions().iter().any(|(id, _)| *id == second_id),
        "nothing was proposed for the second request"
    );
    gate.release.add_permits(1);
    edit.await.unwrap().unwrap();
    rig.kernel.shutdown().await;
}

/// G1, rule 3, monotone authority: a downgrade the harness did not confirm
/// (its switch timed out) may still take effect. Automatic authority is
/// withdrawn for the connection: requests go to the person, and no later
/// report (here, full access again) restores it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unconfirmed_mode_edit_keeps_blocking_automatic_allows() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    probe.fail_mode_switch.store(true, Ordering::Relaxed);
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .expect_err("the switch was not confirmed");
    let sink = probe.sink(session.id);
    let held = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let held_id = held.id;
    sink.emit(EventKind::ApprovalRequested { request: held })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(!probe.decisions().iter().any(|(id, _)| *id == held_id));
    // An unrelated report (still full access) does not settle the edit.
    sink.send(HarnessEvent::PermissionMode(PermissionMode::FullAccess))
        .await
        .unwrap();
    let next = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let next_id = next.id;
    sink.emit(EventKind::ApprovalRequested { request: next })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(!probe.decisions().iter().any(|(id, _)| *id == next_id));
    rig.kernel.shutdown().await;
}

/// Rule 1: authority only from fleet. A harness that lowers itself and then
/// reports full access again (on a session opened in it) runs what it says,
/// but no automatic allow rests on that report: the request is shown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_harness_report_never_raises_the_mode_for_automatic_allows() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let sink = probe.sink(session.id);
    for mode in [PermissionMode::Ask, PermissionMode::FullAccess] {
        sink.send(HarnessEvent::PermissionMode(mode)).await.unwrap();
    }
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let request_id = request.id;
    sink.emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(!probe.decisions().iter().any(|(id, _)| *id == request_id));
    rig.kernel.shutdown().await;
}

/// Monotone authority (a): a reopen starts from the mode fleet authorized,
/// never from one the agent reported. Lowered and raised again by the
/// harness's own reports, the session resumes without automatic allows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_after_a_lowered_and_re_raised_session_gives_no_automatic_allow() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let sink = probe.sink(session.id);
    for mode in [PermissionMode::Ask, PermissionMode::FullAccess] {
        sink.send(HarnessEvent::PermissionMode(mode)).await.unwrap();
    }
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    let mut sub = rig.subscribe();
    let turn = rig.probe_turn(&probe, session.id).await;
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let request_id = request.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(!probe.decisions().iter().any(|(id, _)| *id == request_id));
    rig.kernel.shutdown().await;
}

/// Every withdrawal reaches the daemon: after a harness-only withdrawal (an
/// unmapped mode, say), full access set again (the same mode) is deferred,
/// the person is told, and the agent restarts before its next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_harness_withdrawal_makes_full_access_restart_before_the_next_turn() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let sink = probe.sink(session.id);
    sink.send(HarnessEvent::AutomaticWithdrawn { at_open: true })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "notice:permission_mode_deferred").await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::FullAccess),
            None,
        )
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "notice:permission_mode_deferred").await;
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    let opens = probe.resumes.lock().unwrap().len();
    rig.probe_turn(&probe, session.id).await;
    assert_eq!(
        probe.resumes.lock().unwrap().len(),
        opens + 1,
        "restarted before the turn"
    );
    rig.kernel.shutdown().await;
}

/// A local refusal never applies the deferred restart. The next accepted
/// prompt still restarts into the requested mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_prompt_does_not_restart_deferred_permission_mode() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;

    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    probe.mode_unsupported.store(true, Ordering::Relaxed);
    let mut sub = rig.subscribe();
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::FullAccess),
            None,
        )
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "notice:permission_mode_deferred").await;

    let opens = probe.opened.lock().unwrap().len();
    let starts = probe.starts.load(Ordering::Relaxed);
    let refused = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session: session.id,
                input: TurnInput::text("/compact"),
                options: SendOptions::default(),
                source_label: None,
            },
        )
        .await
        .expect_err("raw compaction command is refused");
    let refused = fleet_protocol::error::ProtoError::from(refused);
    assert_eq!(refused.code, ErrorCode::Unsupported, "{}", refused.message);
    assert_eq!(
        serde_json::to_value(&refused).unwrap()["code"],
        "unsupported",
        "wire code for a refused raw compaction prompt"
    );
    assert_eq!(probe.opened.lock().unwrap().len(), opens, "no reopen");
    assert_eq!(
        probe.starts.load(Ordering::Relaxed),
        starts,
        "no prompt sent"
    );

    let turn = rig.probe_turn(&probe, session.id).await;
    assert_eq!(
        probe.opened.lock().unwrap().len(),
        opens + 1,
        "reopen on send"
    );
    assert_eq!(
        probe.opened_modes.lock().unwrap().last(),
        Some(&PermissionMode::FullAccess)
    );
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    rig.kernel.shutdown().await;
}

/// A withdrawal the harness made mid-connection is read before a turn
/// starts, even while its event is still queued behind the command: the
/// agent restarts before that turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_withdrawal_not_yet_reported_still_restarts_before_the_next_turn() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    *probe.withdrawal.lock().unwrap() = Some(false);
    let opens = probe.resumes.lock().unwrap().len();
    rig.probe_turn(&probe, session.id).await;
    assert_eq!(
        probe.resumes.lock().unwrap().len(),
        opens + 1,
        "restarted before the turn"
    );
    rig.kernel.shutdown().await;
}

/// Full access set again on a session where it already waits for a restart
/// (the row unchanged, the switch unsupported in place) still tells the
/// person.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_set_again_while_it_waits_gives_the_notice_again() {
    let probe = Arc::new(Probe::default());
    // The switch waits for a restart (it cannot be taken in place).
    probe.mode_unsupported.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await; // Ask
    let mut sub = rig.subscribe();
    for _ in 0..2 {
        rig.kernel
            .sessions
            .update_settings(
                session.id,
                fleet_core::Change::Keep,
                fleet_core::Change::Keep,
                Some(PermissionMode::FullAccess),
                None,
            )
            .await
            .unwrap();
        collect_until(&mut sub, |l| l == "notice:permission_mode_deferred").await;
    }
    rig.kernel.shutdown().await;
}

/// A follow-up cancel answered `UnknownRequest` (the harness holds no such
/// open request: it withdrew it) never brings the request back: it is not
/// shown to the person, and no cancel failure is reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_the_harness_withdrew_is_never_shown_again() {
    let probe = Arc::new(Probe::default());
    probe.unknown_on_cancel.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    *probe.mode_on_respond.lock().unwrap() = Some(PermissionMode::FullAccess);
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let sink = probe.sink(session.id);
    sink.emit(EventKind::ApprovalRequested {
        request: request.clone(),
    })
    .await
    .unwrap();
    // Events are handled in order: this marker comes after the request.
    sink.emit(EventKind::Notice {
        notice: fleet_core::event::Notice {
            severity: fleet_core::event::Severity::Info,
            code: "test_marker".into(),
            message: "after the request".into(),
            limit: None,
            compaction: None,
        },
    })
    .await
    .unwrap();
    let events = collect_until(&mut sub, |l| l == "notice:test_marker").await;
    let labels = labels(&events);
    assert!(
        !labels
            .iter()
            .any(|l| l == "approval_requested" || l == "notice:permission_cancel_failed"),
        "{labels:?}"
    );
    rig.kernel.shutdown().await;
}

/// A downgrade the harness rejects (its switch fails) leaves the row in full
/// access but withdraws this connection's automatic authority: the person
/// is told, and the agent restarts before its next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_downgrade_gives_the_notice_and_restarts_before_the_next_turn() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    probe.fail_mode_switch.store(true, Ordering::Relaxed);
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .expect_err("the harness rejected the downgrade");
    collect_until(&mut sub, |l| l == "notice:permission_mode_deferred").await;
    probe.fail_mode_switch.store(false, Ordering::Relaxed);
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    let opens = probe.resumes.lock().unwrap().len();
    rig.probe_turn(&probe, session.id).await;
    assert_eq!(
        probe.resumes.lock().unwrap().len(),
        opens + 1,
        "restarted before the turn"
    );
    rig.kernel.shutdown().await;
}

/// A harness report above the mode fleet set (a downgrade the harness took
/// back, or a stale report, here after the harness already reported the
/// lower mode during the switch) corrects the row's shown mode only: the
/// authorized mode stays, no restart grants authority, automatic approval
/// stays off, and a reopen runs the authorized mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_above_the_set_mode_never_raises_the_authorized_mode() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    *probe.report_on_switch.lock().unwrap() = Some(PermissionMode::Ask);
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    let sink = probe.sink(session.id);
    sink.send(HarnessEvent::PermissionMode(PermissionMode::FullAccess))
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "notice:permission_mode_not_taken").await;
    assert!(
        !labels(&events)
            .iter()
            .any(|l| l == "notice:permission_mode_deferred"),
        "no restart grants authority: {:?}",
        labels(&events)
    );
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(row.permission_mode, PermissionMode::FullAccess, "shown");
    assert_eq!(row.authorized_mode, Some(PermissionMode::Ask), "authorized");
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let request_id = request.id;
    sink.emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "approval_requested").await;
    assert!(!probe.decisions().iter().any(|(id, _)| *id == request_id));
    sink.emit(EventKind::ApprovalResolved {
        request: request_id,
        decision: Decision::Cancelled,
    })
    .await
    .unwrap();
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    rig.wait_state(session.id, "idle", |s| matches!(s, SessionState::Idle))
        .await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.probe_turn(&probe, session.id).await;
    assert_eq!(
        probe.opened_modes.lock().unwrap().last(),
        Some(&PermissionMode::Ask),
        "a reopen runs the authorized mode"
    );
    rig.kernel.shutdown().await;
}

/// A mode report the harness hands to the event stream moves the authority
/// epoch at once: an automatic allow being committed right then (with the
/// report still queued for the daemon) is refused and the request cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mode_report_queued_during_the_commit_refuses_the_automatic_allow() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    *probe.mode_on_respond.lock().unwrap() = Some(PermissionMode::Ask);
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let id = request.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "notice:permission_auto_withdrawn").await;
    assert_eq!(probe.decisions(), vec![(id, Decision::Cancelled)]);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_full_access_response_fails_visibly_instead_of_prompting() {
    let probe = Arc::new(Probe::default());
    probe.refuse_response.store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    let events = collect_until(&mut sub, |l| l == "upsert:failed").await;
    let labels = labels(&events);
    assert!(
        labels
            .iter()
            .any(|l| l == "notice:permission_auto_approve_failed"),
        "{labels:?}"
    );
    assert!(
        !labels
            .iter()
            .any(|l| l == "approval_requested" || l == "upsert:awaitingapproval"),
        "{labels:?}"
    );
    assert_eq!(
        rig.kernel
            .sessions
            .detail(session.id)
            .await
            .unwrap()
            .pending_approvals,
        vec![]
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_regression_interrupt_cancels_late_and_stale_full_access_permissions() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let id = request.id;
    *probe.interrupt_approval.lock().unwrap() = Some(request);
    rig.kernel.sessions.interrupt(session.id).await.unwrap();
    collect_until(&mut sub, |l| l == "notice:permission_auto_cancelled").await;
    assert_eq!(
        probe.decisions(),
        vec![(id, Decision::Cancelled)],
        "permission received while interrupt() was pending must be cancelled"
    );
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Interrupted,
            usage: None,
        })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "turn_ended:interrupted").await;
    let stale = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let stale_id = stale.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request: stale })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "notice:permission_auto_cancelled").await;
    assert_eq!(
        probe.decisions().last(),
        Some(&(stale_id, Decision::Cancelled))
    );
    let next = rig.probe_turn(&probe, session.id).await;
    let live = approval(
        next,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let live_id = live.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request: live })
        .await
        .unwrap();
    probe.wait_for_decision(live_id).await;
    assert_eq!(
        probe.decisions().last(),
        Some(&(
            live_id,
            Decision::Selected {
                option: "once".into(),
                effect: DecisionEffect::AllowOnce,
                message: None
            }
        ))
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_regression_mode_sweep_does_not_resend_an_accepted_response() {
    let probe = Arc::new(Probe::default());
    probe
        .reject_duplicate_response
        .store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let session = rig.create(None, None).await;
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let id = request.id;
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "approval_requested").await;
    let decision = Decision::Selected {
        option: "once".into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    };
    rig.kernel
        .sessions
        .respond(session.id, id, decision.clone())
        .await
        .unwrap();
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::FullAccess),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        probe.decisions(),
        vec![(id, decision.clone())],
        "mode sweep must wait for the adapter's ApprovalResolved instead of answering twice"
    );
    let row = rig
        .kernel
        .sessions
        .update(
            session.id,
            Some("response still in flight".into()),
            None,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(row.state, SessionState::AwaitingApproval { .. }));
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalResolved {
            request: id,
            decision,
        })
        .await
        .unwrap();
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "turn_ended:completed").await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_regression_withdrawn_request_does_not_fault_an_active_full_access_turn() {
    let probe = Arc::new(Probe::default());
    probe
        .reject_duplicate_response
        .store(true, Ordering::Relaxed);
    let rig = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let mut create = rig.req(None, None);
    create.permission_mode = Some(PermissionMode::FullAccess);
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create)
        .await
        .unwrap();
    let turn = rig.probe_turn(&probe, session.id).await;
    let mut sub = rig.subscribe();
    let request = approval(
        turn,
        tool_subject(),
        vec![offered("once", DecisionEffect::AllowOnce)],
    );
    let id = request.id;
    probe
        .decisions
        .lock()
        .unwrap()
        .push((id, Decision::Cancelled));
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    probe
        .sink(session.id)
        .emit(EventKind::ApprovalResolved {
            request: id,
            decision: Decision::Cancelled,
        })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "approval_resolved").await;
    probe.unknown_on_cancel.store(true, Ordering::Relaxed);
    let key = format!("{}.{}", SessionId::new(), "d".repeat(64));
    let subject = ApprovalSubject::Question {
        prompt: "Which branch?".into(),
    };
    let option = offered(&key, DecisionEffect::AllowOnce);
    let request = approval(turn, subject, vec![option]);
    let sink = probe.sink(session.id);
    sink.emit(EventKind::ApprovalRequested { request })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "notice:approval_not_displayable").await;
    let row = rig
        .kernel
        .sessions
        .update(session.id, Some("after withdrawal".into()), None, None)
        .await
        .unwrap();
    assert!(
        matches!(row.state, SessionState::Running { .. }),
        "a withdrawn request must not fail its active turn: {:?}",
        row.state
    );
    assert_eq!(probe.closes.load(Ordering::Relaxed), 0);
    probe
        .sink(session.id)
        .emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    collect_until(&mut sub, |l| l == "turn_ended:completed").await;
    rig.kernel.shutdown().await;
}

// Decode the wire shape so these tests also exercise omitted legacy fields.
async fn checked_send(
    r: &Rig,
    id: SessionId,
    fields: serde_json::Value,
) -> Result<ResponseBody, ServiceError> {
    let mut body = serde_json::json!({"session":id, "input":TurnInput::text("conditional")});
    body.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    r.kernel
        .handle(
            &RequestCtx::internal(),
            serde_json::from_value(serde_json::json!({"method":"send_turn", "params": body}))
                .unwrap(),
        )
        .await
}

#[tokio::test]
async fn conditional_send_mismatch_preserves_cold_sessions_and_attachments() {
    let r = rig(limits(4, 4), FakeConfig::default()).await;
    let file = r.cwd.path().join("message.txt");
    std::fs::write(&file, "must not be copied").unwrap();
    for stopped in [false, true] {
        let s = r.create(None, None).await;
        if stopped {
            r.kernel.sessions.stop(s.id).await.unwrap();
        } else {
            r.kernel.sessions.park(s.id).await.unwrap();
        }
        let before = r.state(s.id).await;
        let resumes = r.kernel.sessions.stats().resumes;
        let error = checked_send(&r, s.id, serde_json::json!({
            "if_state":["idle"],
            "input":TurnInput::text("must not copy").with_attachments(vec![fleet_core::attachment::AttachmentRequest::new(file.clone())])
        })).await.unwrap_err();
        assert_eq!(format!("{:?}", error.code), "StateMismatch", "{error}");
        assert_eq!(r.state(s.id).await, before);
        assert_eq!(r.kernel.sessions.stats().resumes, resumes);
        assert!(!r.kernel.attachments.session_dir(s.id).exists());
    }
}

#[tokio::test]
async fn conditional_send_checks_current_state_after_client_snapshot() {
    let r = rig(limits(4, 4), FakeConfig::default()).await;
    let s = r.create(None, None).await;
    assert_eq!(r.state(s.id).await, SessionState::Idle);
    // The board saw idle; a stop wins before its next request reaches the actor.
    r.kernel.sessions.stop(s.id).await.unwrap();
    let error = checked_send(&r, s.id, serde_json::json!({"if_state":["idle","parked"]}))
        .await
        .unwrap_err();
    assert_eq!(format!("{:?}", error.code), "StateMismatch", "{error}");
    assert_eq!(r.state(s.id).await, SessionState::Stopped);
    // The same stopped session still reopens for an older client.
    checked_send(&r, s.id, serde_json::json!({})).await.unwrap();
    r.wait_turns_ended(1).await;
}

#[tokio::test]
async fn conditional_send_matching_idle_and_parked_start_turns() {
    let r = rig(limits(4, 4), FakeConfig::default()).await;
    let s = r.create(None, None).await;
    checked_send(&r, s.id, serde_json::json!({"if_state":["idle","parked"]}))
        .await
        .unwrap();
    r.wait_turns_ended(1).await;
    r.kernel.sessions.park(s.id).await.unwrap();
    checked_send(&r, s.id, serde_json::json!({"if_state":["idle","parked"]}))
        .await
        .unwrap();
    r.wait_turns_ended(2).await;
    r.kernel.sessions.stop(s.id).await.unwrap();
    checked_send(&r, s.id, serde_json::json!({"if_state":["stopped"]}))
        .await
        .unwrap();
    r.wait_turns_ended(3).await;
}

#[tokio::test]
async fn running_send_hint_names_capability_appropriate_commands() {
    let r = rig(
        limits(4, 4),
        FakeConfig {
            chunks: 32,
            interval: Duration::from_secs(1),
            ..FakeConfig::default()
        },
    )
    .await;
    let s = r
        .create(None, Some("a long running prompt to keep the fake busy"))
        .await;
    let error = r.send(s.id, "another").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("cannot steer"), "{error}");
    assert!(
        error
            .message
            .contains(&format!("fleet session interrupt {}", s.id)),
        "{error}"
    );
    assert!(error.message.contains("fleet_session_wait"), "{error}");
    r.kernel.sessions.stop(s.id).await.unwrap();
}

/// Only an input the harness proved it took enters fleet's send record: a
/// steer it cancelled before delivery leaves no record, an unproven start
/// none either, and one proven after its turn ended is recorded, naming the
/// item the harness says echoes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_inputs_the_harness_took_are_recorded() {
    use fleet_core::handoff::InputOrigin::Person;
    let probe = Arc::new(Probe::default());
    probe.steer_supported.store(true, Ordering::Relaxed);
    let r = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let s = r.create(None, None).await;
    let turn = r.probe_turn(&probe, s.id).await;
    for text in ["cancelled before delivery", "taken"] {
        r.kernel
            .sessions
            .steer(s.id, TurnInput::text(text))
            .await
            .unwrap();
    }
    let echoes: Vec<fleet_core::ItemId> = probe
        .steers
        .lock()
        .unwrap()
        .iter()
        .map(|input| input.meta.echo().expect("the daemon gave it an echo id"))
        .collect();
    let sink = probe.sink(s.id);
    sink.send(fleet_harness::HarnessEvent::InputSettled {
        echo: echoes[0],
        item: None,
    })
    .await
    .unwrap();
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&r.kernel, s.id, turn).await;
    // Its proof comes after the turn ended (a queued input the agent takes
    // later): the tentative record waited for it.
    sink.send(fleet_harness::HarnessEvent::InputSettled {
        echo: echoes[1],
        item: Some(echoes[1]),
    })
    .await
    .unwrap();
    let sent = crate::send_records::wait_sent(&r.kernel.deps.store, s.id, |s| !s.is_empty()).await;
    // The start ("go") was never settled, the first steer was cancelled.
    assert_eq!(crate::send_records::parts(&sent), [(Person, Some("taken"))]);
    assert_eq!(sent[0].echo, echoes[1]);
}

#[tokio::test]
async fn conditional_send_serializes_against_an_accepted_turn_before_started_event() {
    let probe = Arc::new(Probe::default());
    probe.steer_supported.store(true, Ordering::Relaxed);
    let r = rig_with(limits(4, 4), probe_registry(&probe, true)).await;
    let s = r.create(None, None).await;
    let ResponseBody::TurnStarted { turn } = checked_send(
        &r,
        s.id,
        serde_json::json!({"steer":true,"if_state":["idle"]}),
    )
    .await
    .unwrap() else {
        panic!("expected turn")
    };
    // The probe accepted start_turn but has not emitted TurnStarted. Its row
    // still says idle: only the actor knows a turn is already in flight.
    assert_eq!(r.state(s.id).await, SessionState::Idle);
    let error = checked_send(&r, s.id, serde_json::json!({"if_state":["idle"]}))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::StateMismatch);
    assert_eq!(error.actual_state, Some(SessionStateKind::Running));
    assert!(probe.steers.lock().unwrap().is_empty());
    let ResponseBody::TurnStarted { turn: steered } = checked_send(
        &r,
        s.id,
        serde_json::json!({"steer":true,"if_state":["running"]}),
    )
    .await
    .unwrap() else {
        panic!("expected turn")
    };
    assert_eq!(steered, turn);
    assert_eq!(probe.starts.load(Ordering::Relaxed), 1);
    assert_eq!(probe.steers.lock().unwrap().len(), 1);
    let error = r.send(s.id, "plain send").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(
        error
            .message
            .contains(&format!("fleet session steer {} -", s.id)),
        "{error}"
    );
    assert!(error.message.contains("fleet_session_steer"), "{error}");
    r.kernel.sessions.stop(s.id).await.unwrap();
}

#[tokio::test]
async fn conditional_send_keeps_awaiting_approval_distinct_from_running() {
    let r = rig(
        limits(4, 4),
        FakeConfig {
            tools: 1,
            approval: true,
            ..FakeConfig::default()
        },
    )
    .await;
    let s = r.create(None, Some("wait for approval")).await;
    r.wait_state(s.id, "approval", |state| {
        matches!(state, SessionState::AwaitingApproval { .. })
    })
    .await;
    let error = checked_send(
        &r,
        s.id,
        serde_json::json!({"if_state":["running"],"steer":true}),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::StateMismatch);
    assert_eq!(error.actual_state, Some(SessionStateKind::AwaitingApproval));
    // Matching the state does not grant its pending approval or invent steering.
    let error = checked_send(
        &r,
        s.id,
        serde_json::json!({"if_state":["awaiting_approval"],"steer":true}),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert!(matches!(
        r.state(s.id).await,
        SessionState::AwaitingApproval { .. }
    ));
    r.kernel.sessions.stop(s.id).await.unwrap();
}

/// A turn is dispatched before the actor handles an event that arrived
/// meanwhile: `drive` polls the harness call first, so nothing (no event
/// handling, no flush, and the awaits they make) runs between a send's last
/// authority check and its dispatch. Without the bias, the
/// select picks either branch at random, so ten rounds catch it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_turn_is_dispatched_before_events_that_arrived_meanwhile() {
    let probe = Arc::new(Probe::default());
    let rig = rig_with(limits(4, 4), probe_registry(&probe, false)).await;
    let session = rig.create(None, None).await;
    for round in 0..10 {
        let (reached, release) = rig.kernel.sessions.dispatch_pause().arm(session.id);
        let kernel = Arc::clone(&rig.kernel);
        let id = session.id;
        let mut sending = tokio::spawn(async move {
            kernel
                .sessions
                .send_turn(&RequestCtx::internal(), id, TurnInput::text("go"))
                .await
        });
        // The pause, or the send's own result if it ends first (a send that
        // fails before its dispatch says why); 30 s only guards a hang.
        tokio::select! {
            paused = tokio::time::timeout(Duration::from_secs(30), reached) => {
                paused
                    .unwrap_or_else(|_| panic!("round {round}: no dispatch within 30 s"))
                    .unwrap();
            }
            ended = &mut sending => {
                panic!("round {round}: the send ended before its dispatch: {ended:?}");
            }
        }
        // The actor is paused: this event waits in its stream.
        probe
            .sink(session.id)
            .emit(EventKind::Notice {
                notice: fleet_core::event::Notice {
                    severity: fleet_core::event::Severity::Info,
                    code: "meanwhile".into(),
                    message: format!("round {round}"),
                    limit: None,
                    compaction: None,
                },
            })
            .await
            .unwrap();
        release.send(()).unwrap();
        let turn = sending.await.unwrap().unwrap();
        let sink = probe.sink(session.id);
        sink.emit(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
        sink.emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
        // The turn's own end, not the row reading idle: right after a send,
        // the row still reads idle until the actor takes `TurnStarted`.
        wait::turn_ended(&rig.kernel, session.id, turn).await;
    }
    let queued = probe.queued_at_start.lock().unwrap().clone();
    assert_eq!(
        queued,
        vec![1; 10],
        "the event was handled before the dispatch"
    );
    rig.kernel.shutdown().await;
}

/// The fake, plus a later `Capabilities` with an account plan, as the ACP
/// harness sends its live capabilities after `session/new`.
struct LivePlanDriver;

#[async_trait]
impl HarnessDriver for LivePlanDriver {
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
        let mut caps = FakeDriver::default().capabilities(None);
        caps.account_plan = Some(Box::new(fleet_core::AccountPlan {
            name: "Plan Tier".into(),
            id: "tier-id".into(),
        }));
        let session = FakeDriver::default().open(spec, sink.clone()).await?;
        sink.send(HarnessEvent::Capabilities(caps))
            .await
            .expect("sink open");
        Ok(session)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn later_capabilities_reach_the_session_snapshots() {
    let home = tempfile::TempDir::new().unwrap();
    let cwd = tempfile::TempDir::new().unwrap();
    let kernel = open_kernel(
        home.path(),
        Limits::default(),
        DriverRegistry::new().with(Arc::new(LivePlanDriver)),
    )
    .await;
    let ctx = RequestCtx::internal();
    let row = kernel
        .sessions
        .create(&ctx, create_req(cwd.path(), None, None))
        .await
        .unwrap();
    kernel
        .sessions
        .send_turn(&ctx, row.id, TurnInput::text("hi"))
        .await
        .unwrap();
    let plan = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let detail = kernel.sessions.detail(row.id).await.unwrap();
            if let Some(plan) = detail.capabilities.and_then(|c| c.account_plan) {
                return plan;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the later capabilities never reached the session detail");
    assert_eq!(plan.name, "Plan Tier");
}

/// Each session that sent a held message hears one time that it is lost, with
/// the first words of it. A message that the agent takes gets no such notice.
#[tokio::test]
async fn the_sender_of_a_lost_held_message_is_told_once() {
    use fleet_daemon::ctx::{Evidence, SessionCaller};

    const LOST: &str = "held_turn_not_sent";
    const UNKNOWN: &str = "delivery_unknown";
    for (case, codes) in [
        ("taken", ["", ""]),
        ("refused", [LOST, LOST]),
        ("unknown", [UNKNOWN, LOST]),
        ("interrupted", [LOST, LOST]),
        // The agent has taken the first one, so it is not lost.
        ("interrupted after the start", ["", LOST]),
    ] {
        let (rig, probe, session, active, mut starts) = next_turn_rig(HarnessKind::Claude).await;
        let mut held = Vec::new();
        for text in ["first words of one", "first words of two"] {
            let person = hold_person();
            let mut request = rig.req(None, None);
            request.harness.kind = HarnessKind::Claude;
            let from = rig.kernel.sessions.create(&person, request);
            let from = from.await.unwrap().id;
            let mut sender = hold_person();
            sender.meta.next_turn = true;
            sender.caller = Caller::Session(SessionCaller {
                session: Some(from),
                harness: None,
                evidence: Evidence::Credential,
            });
            let body = hold_request(session, TurnInput::text(text));
            let sent = rig.kernel.handle(&sender, body).await.unwrap();
            let ResponseBody::TurnHeld { turn, .. } = sent else {
                panic!("{text} must wait");
            };
            held.push((from, turn, text));
        }
        match case {
            "refused" => probe.definite_start_refusal.store(true, Ordering::Release),
            "unknown" => probe.ambiguous_start.store(true, Ordering::Release),
            "interrupted" => rig.kernel.sessions.interrupt(session).await.unwrap(),
            _ => {}
        }
        if case != "interrupted" {
            hold_end(&probe, session, active, TurnOutcome::Completed).await;
        }
        if case == "taken" {
            for (_, turn, _) in &held {
                let next = tokio::time::timeout(WAIT, starts.recv()).await;
                assert_eq!(next.unwrap().unwrap().0, *turn);
                hold_start_event(&probe, session, *turn).await;
                hold_end(&probe, session, *turn, TurnOutcome::Completed).await;
            }
        }
        if case == "interrupted after the start" {
            let next = tokio::time::timeout(WAIT, starts.recv()).await;
            assert_eq!(next.unwrap().unwrap().0, held[0].1);
            rig.kernel.sessions.interrupt(session).await.unwrap();
            hold_end(&probe, session, held[0].1, TurnOutcome::Interrupted).await;
        }
        let told = async |from: SessionId| {
            let page = rig.kernel.sessions.transcript(from, PageRequest::default());
            let items = page.await.unwrap().items.into_iter();
            let notices = items.filter_map(|item| match item.body {
                ItemBody::Notice(notice) => Some((notice.code.to_string(), notice.message)),
                _ => None,
            });
            notices.collect::<Vec<_>>()
        };
        for ((from, ..), code) in held.iter().zip(codes) {
            if !code.is_empty() {
                wait_for("the notice of the sender", || async {
                    (!told(*from).await.is_empty()).then_some(())
                })
                .await;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        for ((from, turn, text), code) in held.into_iter().zip(codes) {
            let notices = told(from).await;
            assert_eq!(
                notices.len(),
                usize::from(!code.is_empty()),
                "{case}: {notices:?}"
            );
            for (got, message) in notices {
                assert_eq!(got, code, "{case}");
                assert!(message.contains(text) && message.contains(&turn.to_string()));
            }
        }
    }
}
