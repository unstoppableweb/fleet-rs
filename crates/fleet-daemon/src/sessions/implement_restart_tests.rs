//! Implementing a plan on an agent that cannot leave plan mode in place
//!. The answer records the plan on the row and the actor parks
//! itself; the next open implements it once. A test gate holds
//! `Env::open_to_implement` after the park and before that open, so a test
//! can put a second answer, a mode change or a crash there.

use crate::test_tempdir as tempfile;

use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::event::{ContentBlock, Decision, DecisionEffect, ItemBody, Role, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, Session};
use fleet_core::{Change, RequestId, SessionId};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::CreateSession;
use tempfile::TempDir;

use crate::ctx::RequestCtx;
use crate::{DaemonConfig, DriverRegistry, Kernel, Paths};

const WAIT: Duration = Duration::from_secs(20);

/// A fake agent with plan proposals that cannot leave plan mode in place.
const POOLED_PLANNER: &str = "fake:plan=1,sticky_mode=1";

struct Rig {
    kernel: Arc<Kernel>,
    dir: TempDir,
}

async fn open_kernel(dir: &TempDir) -> Arc<Kernel> {
    crate::test_support::open(
        Paths::new(dir.path().join("home")),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
        Supervisor::new(),
    )
    .await
    .expect("kernel")
}

impl Rig {
    async fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let kernel = open_kernel(&dir).await;
        Self { kernel, dir }
    }

    /// Stops session actors at the crash boundary without parking sessions.
    /// Closes the writer to release database ownership before the next open.
    async fn crash(&mut self) {
        self.kernel.sessions.halt_actors().await;
        self.kernel.broker.shutdown().await;
        self.kernel.deps.store.clone().close().await.unwrap();
        let dead = std::mem::replace(&mut self.kernel, open_kernel(&self.dir).await);
        std::mem::forget(dead);
    }

    /// How many times the implementation was asked for.
    async fn implementations(&self, id: SessionId) -> usize {
        let prompt = fleet_core::plan::IMPLEMENT_PROMPT;
        self.user_texts(id)
            .await
            .iter()
            .filter(|t| *t == prompt)
            .count()
    }

    async fn wait_implemented(&self, id: SessionId) {
        wait_for("the implementation", async || {
            (self.implementations(id).await > 0).then_some(())
        })
        .await;
    }

    async fn resume(&self, id: SessionId) {
        self.kernel
            .sessions
            .resume(
                &RequestCtx::internal(),
                id,
                fleet_protocol::StopScope::Session,
            )
            .await
            .expect("resume");
    }

    /// A session in `accept_edits` that went to plan mode and proposed a
    /// plan: the session and the plan's request.
    async fn planned(&self) -> (Session, RequestId) {
        self.planned_as(POOLED_PLANNER).await
    }

    /// [`Rig::planned`] for the fake agent `agent`.
    async fn planned_as(&self, agent: &str) -> (Session, RequestId) {
        let sessions = &self.kernel.sessions;
        let session = sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    harness: HarnessRef {
                        kind: HarnessKind::Fake,
                        agent: Some(agent.into()),
                    },
                    worktree: None,
                    cwd: Some(self.dir.path().to_owned()),
                    model: None,
                    reasoning_effort: None,
                    permission_mode: Some(PermissionMode::AcceptEdits),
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
            .expect("create");
        self.set_mode(session.id, PermissionMode::Plan)
            .await
            .expect("to plan mode");
        sessions
            .send_turn(
                &RequestCtx::internal(),
                session.id,
                TurnInput::text("plan\n!plan \"# P\""),
            )
            .await
            .expect("propose");
        let request = wait_for("the proposed plan", async || {
            let detail = sessions.detail(session.id).await.ok()?;
            detail
                .pending_approvals
                .iter()
                .find(|r| r.subject.plan().is_some())
                .map(|r| r.id)
        })
        .await;
        (session, request)
    }

    async fn set_mode(&self, id: SessionId, mode: PermissionMode) -> crate::ServiceResult<Session> {
        self.kernel
            .sessions
            .update_settings(id, Change::Keep, Change::Keep, Some(mode), None)
            .await
    }

    /// What the person said to the session, oldest first.
    async fn user_texts(&self, id: SessionId) -> Vec<String> {
        let page = self
            .kernel
            .sessions
            .transcript(
                id,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("transcript");
        page.items
            .into_iter()
            .filter_map(|item| match item.body {
                ItemBody::Message {
                    role: Role::User,
                    content,
                } => Some(
                    content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<String>(),
                ),
                _ => None,
            })
            .collect()
    }
}

fn implement() -> Decision {
    Decision::Selected {
        option: fleet_core::plan::IMPLEMENT.into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    }
}

async fn wait_for<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = check().await {
            return v;
        }
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Answers implement in the background; the handle yields the answer.
fn answer(rig: &Rig, session: SessionId, request: RequestId) -> Answer {
    answer_with(rig, session, request, implement())
}

type Answer = tokio::task::JoinHandle<crate::ServiceResult<()>>;

fn answer_with(rig: &Rig, session: SessionId, request: RequestId, decision: Decision) -> Answer {
    let kernel = Arc::clone(&rig.kernel);
    tokio::spawn(async move { kernel.sessions.respond(session, request, decision).await })
}

fn keep_planning() -> Decision {
    Decision::Selected {
        option: fleet_core::plan::KEEP_PLANNING.into(),
        effect: DecisionEffect::DenyOnce,
        message: None,
    }
}

async fn reached(gate: tokio::sync::oneshot::Receiver<()>) {
    tokio::time::timeout(WAIT, gate)
        .await
        .expect("the gate was not reached")
        .unwrap();
}

async fn finished(answer: Answer) -> crate::ServiceResult<()> {
    tokio::time::timeout(WAIT, answer)
        .await
        .expect("the answer did not finish")
        .unwrap()
}

/// The answer is `pending`: its attempt had not ended by the deadline (or
/// may or may not have started).
fn pending(result: crate::ServiceResult<()>) {
    let error = result.expect_err("pending");
    assert_eq!(error.code, ErrorCode::Timeout, "{error}");
    assert!(error.message.contains("pending"), "{error}");
}

/// The answer is `pending` because the wait stopped for `cause`; the
/// message, which it gives back, holds no control character.
fn pending_for(result: crate::ServiceResult<()>, cause: &str) -> String {
    let message = result.as_ref().map_err(|e| e.message.clone()).unwrap_err();
    pending(result);
    assert!(message.contains(&format!("cause: {cause}")), "{message}");
    assert!(!message.chars().any(char::is_control), "{message:?}");
    message
}

/// The plan still has its record, and nothing was implemented.
async fn kept(rig: &Rig, id: SessionId) {
    assert!(
        rig.row(id)
            .await
            .pending_plan
            .is_some_and(|p| p.implementing.is_some()),
        "the record stays"
    );
    assert_eq!(rig.implementations(id).await, 0);
}

/// Yields to the runtime a few times, so that a task that could finish
/// gets the chance to.
async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

fn conflict(result: crate::ServiceResult<()>, says: &str) {
    let error = result.expect_err(says);
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains(says), "{error}");
}

impl Rig {
    async fn refuse_dismissal(&self, session: SessionId, request: RequestId) {
        let body = fleet_protocol::RequestBody::DismissPlan { session, request };
        let ctx = RequestCtx::internal();
        let error = self.kernel.handle(&ctx, body).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Conflict);
    }

    async fn row(&self, id: SessionId) -> Session {
        self.kernel.sessions.get(id).await.unwrap()
    }

    /// The plan waits for an answer again: on the row, with no record, and
    /// offered once the session is live.
    async fn offered_again(&self, id: SessionId, request: RequestId) {
        let pending = self.row(id).await.pending_plan.expect("the plan is kept");
        assert_eq!((pending.request, pending.implementing), (request, None));
    }

    /// Implements the plan with a later answer, once.
    async fn implement_later(&self, id: SessionId, request: RequestId) {
        self.kernel
            .sessions
            .respond(id, request, implement())
            .await
            .expect("a later answer implements");
        self.wait_implemented(id).await;
        assert_eq!(self.implementations(id).await, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_holding_the_slot_wins_over_dismissal() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let id = session.id;
    rig.refuse_dismissal(id, request).await;
    rig.kernel.sessions.park(id).await.unwrap();
    wait_for("parked", async || {
        (!rig.kernel.sessions.is_live(id)).then_some(())
    })
    .await;
    rig.refuse_dismissal(id, RequestId::new()).await;
    let (opening, release) = rig.kernel.sessions.open_gate().arm(id);
    tokio::join!(rig.resume(id), async {
        reached(opening).await;
        rig.refuse_dismissal(id, request).await;
        release.send(()).unwrap();
    });
    rig.offered_plainly(id, request).await;
    rig.kernel.shutdown().await;
}

/// Two answers while the actor that recorded the plan is still live: the
/// second is refused, and the plan is implemented once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_answer_while_the_actor_records_is_refused() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, release) = rig.kernel.sessions.record_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    conflict(
        rig.kernel
            .sessions
            .respond(session.id, request, implement())
            .await,
        "already implementing",
    );
    release.send(()).unwrap();
    finished(first).await.expect("the first answer implements");
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    assert_eq!(rig.row(session.id).await.pending_plan, None);
    rig.kernel.shutdown().await;
}

/// A second Implement while the session is parked for the record joins the
/// open: both succeed, and the plan is implemented once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_implement_while_parked_joins_the_open() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect("the second answer opens it");
    release.send(()).unwrap();
    finished(first).await.expect("the first answer");
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    let row = rig.row(session.id).await;
    assert_eq!(row.permission_mode, PermissionMode::AcceptEdits);
    assert_eq!(row.pending_plan, None);
    rig.kernel.shutdown().await;
}

/// The person goes back to plan while the session is parked for the record:
/// that clears it, their choice stands, and a later answer implements once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_choice_before_the_open_stands() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    rig.set_mode(session.id, PermissionMode::Plan)
        .await
        .expect("back to plan before the open");
    // The change itself drops the record, in the same write.
    let pending = rig
        .row(session.id)
        .await
        .pending_plan
        .expect("the plan is kept");
    assert_eq!(
        pending.implementing, None,
        "the mode change keeps the record"
    );
    release.send(()).unwrap();
    conflict(finished(first).await, "answer the plan again");
    assert_eq!(
        rig.row(session.id).await.permission_mode,
        PermissionMode::Plan
    );
    rig.offered_again(session.id, request).await;
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.implement_later(session.id, request).await;
    rig.kernel.shutdown().await;
}

/// The person goes back to plan while the actor that recorded the plan is
/// still live (the change waits for it, then lands cold): their choice
/// stands, and the answer reports it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_choice_before_the_park_stands() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (recorded, release_record) = rig.kernel.sessions.record_gate().arm(session.id);
    let (parked, release_open) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(recorded).await;
    let kernel = Arc::clone(&rig.kernel);
    let id = session.id;
    let change = tokio::spawn(async move {
        kernel
            .sessions
            .update_settings(
                id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Plan),
                None,
            )
            .await
    });
    release_record.send(()).unwrap();
    // The change lands cold once the actor parked. The answering call sees
    // it either before the open (and returns) or at the gate.
    tokio::time::timeout(WAIT, change)
        .await
        .expect("the mode change did not land")
        .unwrap()
        .expect("back to plan");
    drop(parked);
    let _ = release_open.send(());
    conflict(finished(first).await, "answer the plan again");
    assert_eq!(
        rig.row(session.id).await.permission_mode,
        PermissionMode::Plan
    );
    rig.offered_again(session.id, request).await;
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// A park that fails leaves no record behind: the plan waits for an answer
/// again, in plan mode, and nothing refuses that answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_park_offers_the_plan_again() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    rig.kernel.sessions.fail_park().arm(session.id);
    conflict(
        rig.kernel
            .sessions
            .respond(session.id, request, implement())
            .await,
        "the park fails",
    );
    assert_eq!(
        rig.row(session.id).await.permission_mode,
        PermissionMode::Plan
    );
    rig.offered_again(session.id, request).await;
    rig.implement_later(session.id, request).await;
    rig.kernel.shutdown().await;
}

/// A claim whose store write fails leaves no record on the live actor: the
/// plan waits for an answer again, in plan mode, and the answer says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_claim_offers_the_plan_again() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    rig.kernel.sessions.fail_claim().arm(session.id);
    conflict(
        rig.kernel
            .sessions
            .respond(session.id, request, implement())
            .await,
        "answer the plan again",
    );
    assert_eq!(
        rig.row(session.id).await.permission_mode,
        PermissionMode::Plan
    );
    rig.offered_again(session.id, request).await;
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.implement_later(session.id, request).await;
    rig.kernel.shutdown().await;
}

/// An answer that read the row before an Implement was recorded, and goes
/// on after the park, must not erase that approval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_cold_answer_does_not_erase_an_approval() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (read, release_stale) = rig.kernel.sessions.respond_gate().arm(session.id);
    let stale = answer_with(&rig, session.id, request, keep_planning());
    reached(read).await;
    let (parked, release_open) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(parked).await;
    release_stale.send(()).unwrap();
    conflict(finished(stale).await, "already implementing");
    release_open.send(()).unwrap();
    finished(first).await.expect("the approval implements");
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// A record nobody opens (the answering call is gone): another Implement
/// opens the session, which implements the plan once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_orphaned_record_is_opened_by_another_implement() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, _release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    first.abort();
    rig.implement_later(session.id, request).await;
    assert_eq!(rig.row(session.id).await.pending_plan, None);
    rig.kernel.shutdown().await;
}

/// Keeping planning drops a record nobody opens: plan mode is back, and
/// nothing is implemented.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keeping_planning_drops_an_orphaned_record() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, _release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    first.abort();
    rig.refuse_dismissal(session.id, request).await;
    kept(&rig, session.id).await;
    rig.kernel
        .sessions
        .respond(session.id, request, keep_planning())
        .await
        .expect("keep planning");
    let row = rig.row(session.id).await;
    assert_eq!(row.permission_mode, PermissionMode::Plan);
    assert_eq!(row.pending_plan, None);
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// A crash after the record (the daemon dies, nothing shut down) keeps it:
/// the next open, in a new daemon, implements the plan once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_after_the_record_implements_on_the_next_open() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, _release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    first.abort();
    rig.crash().await;
    let row = rig.row(session.id).await;
    assert!(
        row.pending_plan.is_some_and(|p| p.implementing.is_some()),
        "{row:?}"
    );
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.resume(session.id).await;
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    let row = rig.row(session.id).await;
    assert_eq!(row.permission_mode, PermissionMode::AcceptEdits);
    assert_eq!(row.pending_plan, None);
    rig.kernel.shutdown().await;
}

/// The open clears the record and answers the plan durably before the
/// harness is asked: a crash from there on cannot implement it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_record_is_cleared_before_the_implementation_is_sent() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, release) = rig.kernel.sessions.implement_claim_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    let id = session.id;
    let stored = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .expect("read")
        .expect("row");
    assert_eq!(stored.pending_plan, None, "claimed durably before dispatch");
    assert_eq!(rig.implementations(session.id).await, 0);
    release.send(()).unwrap();
    finished(first).await.expect("implement");
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// A start the harness may have taken (a timeout) keeps the plan answered:
/// offering it again could implement it twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ambiguous_start_does_not_offer_the_plan_again() {
    let rig = Rig::new().await;
    let (session, request) = rig
        .planned_as("fake:plan=1,sticky_mode=1,ambiguous_implement=1")
        .await;
    pending(
        rig.kernel
            .sessions
            .respond(session.id, request, implement())
            .await,
    );
    let row = rig.row(session.id).await;
    assert_eq!(row.pending_plan, None, "the plan stays answered");
    assert_eq!(
        row.permission_mode,
        PermissionMode::AcceptEdits,
        "no plan mode back"
    );
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert!(detail.pending_approvals.iter().all(|r| r.id != request));
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect_err("nothing to answer again");
    rig.kernel.shutdown().await;
}

/// A session the person moved out of plan before answering still needs a
/// restart for its turn (its process served plan). That ordinary settings
/// restart implements the plan once, on the next open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_that_needs_a_settings_restart_implements_once() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    rig.set_mode(session.id, PermissionMode::AcceptEdits)
        .await
        .expect("out of plan");
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect("the answer implements after the restart");
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    let row = rig.row(session.id).await;
    assert_eq!(row.permission_mode, PermissionMode::AcceptEdits);
    assert_eq!(row.pending_plan, None);
    rig.kernel.shutdown().await;
}

/// An Implement that joins another open waits for that open to finish the
/// plan before it reports. Here the other open claims the
/// plan, then the harness refuses the start: the plan is offered again, and
/// both answers report that, not success.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_implement_waits_for_the_open_that_finishes_the_plan() {
    let rig = Rig::new().await;
    let (session, request) = rig
        .planned_as("fake:plan=1,sticky_mode=1,busy_implement=1")
        .await;
    // A records the plan and is held after the park.
    let (parked, release_first) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(parked).await;
    // B opens the session, which claims the plan and is held before the
    // start.
    let (claimed, release_claim) = rig.kernel.sessions.implement_claim_gate().arm(session.id);
    let second = answer(&rig, session.id, request);
    reached(claimed).await;
    // A goes on while B's open holds the claim, and reaches the barrier.
    let (barrier, release_barrier) = rig.kernel.sessions.barrier_gate().arm(session.id);
    release_first.send(()).unwrap();
    reached(barrier).await;
    release_barrier.send(()).unwrap();
    // Past the barrier, A cannot report before B's open finishes the plan.
    settle().await;
    assert!(
        !first.is_finished(),
        "A reported before the open finished the plan"
    );
    assert!(!second.is_finished());
    release_claim.send(()).unwrap();
    conflict(finished(first).await, "answer the plan again");
    conflict(finished(second).await, "answer the plan again");
    rig.offered_again(session.id, request).await;
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// A plan handed over, then refused after the start, is offered again under
/// the same request. A new answer whose record a mode change drops must not
/// report the earlier attempt's success.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_earlier_attempt_does_not_answer_for_a_later_one() {
    let rig = Rig::new().await;
    let (session, request) = rig
        .planned_as("fake:plan=1,sticky_mode=1,refuse_implement=1")
        .await;
    // Attempt 1: handed over, then refused after the start, and offered
    // again.
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect("the first attempt was handed over");
    wait_for("the plan offered again", async || {
        let pending = rig.row(session.id).await.pending_plan?;
        (pending.request == request && pending.implementing.is_none()).then_some(())
    })
    .await;
    // Attempt 2: the person changes the mode before the open.
    let (gate, release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let second = answer(&rig, session.id, request);
    reached(gate).await;
    rig.set_mode(session.id, PermissionMode::Ask)
        .await
        .expect("a mode change before the open");
    release.send(()).unwrap();
    conflict(finished(second).await, "answer the plan again");
    rig.kernel.shutdown().await;
}

/// A mode change that drops the record right after the actor answered (and
/// parked) is reported, not taken for an in-place implementation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_dropped_right_after_the_answer_is_reported() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, release) = rig.kernel.sessions.answered_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    wait_for("the park", async || {
        (rig.row(session.id).await.state == fleet_core::model::SessionState::Parked).then_some(())
    })
    .await;
    rig.set_mode(session.id, PermissionMode::Ask)
        .await
        .expect("a mode change after the answer");
    release.send(()).unwrap();
    conflict(finished(first).await, "answer the plan again");
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// An answer held right after the actor answered (before it reads the row)
/// still waits for the attempt it recorded, when another answer's open
/// finishes it: here that open's start is refused, and both report it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_reports_its_attempt_even_when_another_open_finishes_it() {
    let rig = Rig::new().await;
    let (session, request) = rig
        .planned_as("fake:plan=1,sticky_mode=1,busy_implement=1")
        .await;
    let (answered, release_first) = rig.kernel.sessions.answered_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(answered).await;
    // Parked, and its actor gone: an answer now joins rather than meeting
    // the open that is still ending.
    wait_for("the park", async || {
        (rig.row(session.id).await.state == fleet_core::model::SessionState::Parked
            && !rig.kernel.sessions.is_live(session.id))
        .then_some(())
    })
    .await;
    let (claimed, release_claim) = rig.kernel.sessions.implement_claim_gate().arm(session.id);
    let second = answer(&rig, session.id, request);
    reached(claimed).await;
    let (barrier, release_barrier) = rig.kernel.sessions.barrier_gate().arm(session.id);
    release_first.send(()).unwrap();
    reached(barrier).await;
    release_barrier.send(()).unwrap();
    settle().await;
    assert!(
        !first.is_finished(),
        "the first answer reported before its attempt finished"
    );
    release_claim.send(()).unwrap();
    conflict(finished(first).await, "answer the plan again");
    conflict(finished(second).await, "answer the plan again");
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// A later attempt on the same request (the plan was handed over, refused
/// after the start, and offered again) does not erase the result an earlier
/// waiting answer needs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_attempt_keeps_an_earlier_answers_result() {
    let rig = Rig::new().await;
    let (session, request) = rig
        .planned_as("fake:plan=1,sticky_mode=1,refuse_implement=1")
        .await;
    // A records attempt 1 and waits after the park.
    let (parked, release_first) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(parked).await;
    // B joins and finishes attempt 1: handed over, then refused after the
    // start, so the plan is offered again.
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect("attempt 1 was handed over");
    wait_for("the plan offered again", async || {
        let pending = rig.row(session.id).await.pending_plan?;
        (pending.request == request && pending.implementing.is_none()).then_some(())
    })
    .await;
    // C records attempt 2, and a mode change drops it before its open.
    let (parked_again, release_third) = rig.kernel.sessions.implement_gate().arm(session.id);
    let third = answer(&rig, session.id, request);
    reached(parked_again).await;
    rig.set_mode(session.id, PermissionMode::Ask)
        .await
        .expect("a mode change before attempt 2 opens");
    // A reports attempt 1, which was handed over.
    release_first.send(()).unwrap();
    finished(first).await.expect("attempt 1 was handed over");
    release_third.send(()).unwrap();
    conflict(finished(third).await, "answer the plan again");
    rig.kernel.shutdown().await;
}

/// The attempt of the approved plan the row keeps a record of.
async fn recorded_attempt(rig: &Rig, id: SessionId) -> u64 {
    rig.row(id)
        .await
        .pending_plan
        .and_then(|p| p.implementing)
        .expect("a record")
        .attempt
}

/// A dropped attempt is reported as such, even when another answer then
/// implements the plan: never from the plan's state now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_attempt_is_reported_although_another_implements_the_plan() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (parked, release_first) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(parked).await;
    // A mode change drops attempt 1; another answer then implements the
    // plan with attempt 2.
    rig.set_mode(session.id, PermissionMode::Ask)
        .await
        .expect("a mode change drops attempt 1");
    rig.implement_later(session.id, request).await;
    assert_eq!(rig.row(session.id).await.pending_plan, None);
    release_first.send(()).unwrap();
    conflict(finished(first).await, "answer the plan again");
    rig.kernel.shutdown().await;
}

/// An outcome the pruning dropped is not guessed: the answer is pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_evicted_outcome_reports_pending() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (parked, release_first) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(parked).await;
    // Another answer joins and implements attempt 1; then its outcome is
    // pruned before the first answer reads it.
    rig.implement_later(session.id, request).await;
    rig.kernel.sessions.forget_attempts();
    release_first.send(()).unwrap();
    pending(finished(first).await);
    rig.kernel.shutdown().await;
}

/// An attempt that has not ended by the deadline is reported pending, also
/// to the answer whose open is still going; that open then finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_past_the_deadline_reports_pending() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (parked, release_first) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(parked).await;
    // B opens the session, and the open is held at the claim past both
    // deadlines.
    let (claimed, release_claim) = rig.kernel.sessions.implement_claim_gate().arm(session.id);
    let second = answer(&rig, session.id, request);
    reached(claimed).await;
    release_first.send(()).unwrap();
    pending(finished(first).await);
    pending(finished(second).await);
    release_claim.send(()).unwrap();
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// After a crash, the open in the new daemon ends the attempt with a notice
/// that names it: a caller that got pending (or none at all) learns the
/// outcome there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_attempt_notice_comes_after_a_restart() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, _release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    first.abort();
    let attempt = recorded_attempt(&rig, session.id).await;
    rig.crash().await;
    let mut sub = subscribe(&rig);
    rig.resume(session.id).await;
    attempt_notice(&mut sub, session.id, "plan_implemented", attempt).await;
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// A subscription to everything the kernel publishes.
fn subscribe(rig: &Rig) -> crate::bus::Subscription {
    rig.kernel
        .bus()
        .subscribe(fleet_protocol::event::SubscriptionFilter::default(), None)
        .unwrap()
}

/// Waits for session `id`'s notice `code` that names attempt `attempt`.
async fn attempt_notice(
    sub: &mut crate::bus::Subscription,
    id: SessionId,
    code: &str,
    attempt: u64,
) {
    use fleet_protocol::event::EventBody;

    let named = format!("implement attempt {attempt}:");
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(crate::bus::Delivery::Event(event)) = sub.next().await
                && let EventBody::Session { event, .. } = event.body.as_ref()
                && event.session == id
                && let fleet_core::event::EventKind::Notice { notice } = &event.kind
                && notice.code == code
                && notice.message.contains(&named)
            {
                return;
            }
        }
    })
    .await
    .expect("the attempt's notice");
}

/// An open that is slow past the deadline does not hold the answer: it
/// reports pending at the deadline, and the open still implements the plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_open_reports_pending_at_the_deadline() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (opening, release_open) = rig.kernel.sessions.open_gate().arm(session.id);
    let started = Instant::now();
    let first = answer(&rig, session.id, request);
    reached(opening).await;
    pending_for(finished(first).await, "timeout");
    assert!(started.elapsed() < WAIT / 2, "{:?}", started.elapsed());
    release_open.send(()).unwrap();
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// An open that fails gives a defined answer: pending, with the cause. The
/// record stays, and the next open implements the plan once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_open_reports_pending_and_keeps_the_record() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    rig.kernel.sessions.fail_implement_open().arm(session.id);
    let result = rig
        .kernel
        .sessions
        .respond(session.id, request, implement())
        .await;
    // A fixed code, then a short summary without the control characters
    // and without the end of the long message.
    let message = pending_for(result, "open_failed: the session did not open:");
    assert!(!message.contains("TAIL"), "{message}");
    kept(&rig, session.id).await;
    rig.resume(session.id).await;
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// A recorded plan whose transcript item cannot be read back is withdrawn
/// when the session opens: its attempt ends with a notice that names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreadable_plan_ends_its_attempt_with_a_notice() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, _release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    first.abort();
    let attempt = recorded_attempt(&rig, session.id).await;
    rig.crash().await;
    // The record points at a transcript item that does not exist.
    let mut row = rig.row(session.id).await;
    if let Some(pending) = row.pending_plan.as_mut() {
        pending.item = fleet_core::ItemId::new();
    }
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .expect("write");
    let mut sub = subscribe(&rig);
    rig.resume(session.id).await;
    attempt_notice(&mut sub, session.id, "plan_offered_again", attempt).await;
    assert_eq!(rig.row(session.id).await.pending_plan, None);
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// The person's stop after the answer wins over the answer's open: the
/// session stays stopped, the answer is pending, and the record stays for
/// the next open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_after_the_answer_wins_over_its_open() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    // Held in the open's task, past the wait's own check of the row.
    let (opening, release_open) = rig.kernel.sessions.implement_open_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(opening).await;
    rig.kernel.sessions.stop(session.id).await.expect("stop");
    release_open.send(()).unwrap();
    pending_for(finished(first).await, "resume_refused");
    let row = rig.row(session.id).await;
    assert!(
        matches!(row.state, fleet_core::model::SessionState::Stopped),
        "{:?}",
        row.state
    );
    kept(&rig, session.id).await;
    rig.resume(session.id).await;
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// An open whose task panics gives pending with the code only, never the
/// panic's payload; the record stays for the next open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicked_open_reports_pending_without_its_payload() {
    let rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    rig.kernel.sessions.panic_implement_open().arm(session.id);
    let response = rig
        .kernel
        .sessions
        .respond(session.id, request, implement());
    let result = tokio::time::timeout(
        WAIT,
        super::ops::IGNORE_IMPLEMENT_DEADLINE.scope((), response),
    )
    .await
    .expect("the answer did not finish");
    let message = pending_for(result, "panic");
    assert!(!message.contains("secret"), "{message}");
    kept(&rig, session.id).await;
    rig.resume(session.id).await;
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// An ambiguous start on the in-place path keeps the plan answered across a
/// crash before the queued writes commit: the claim was durable, so no open
/// offers the plan again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ambiguous_in_place_start_is_not_offered_again_after_a_crash() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as("fake:plan=1,ambiguous_implement=1").await;
    rig.kernel.sessions.drop_queued_writes().arm(session.id);
    pending(
        rig.kernel
            .sessions
            .respond(session.id, request, implement())
            .await,
    );
    rig.crash().await;
    assert_eq!(
        rig.row(session.id).await.pending_plan,
        None,
        "the claim was durable"
    );
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            session.id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .expect("an unconfirmed dispatch does not block resume");
    let detail = rig.kernel.sessions.detail(session.id).await.unwrap();
    assert!(detail.dispatch_unconfirmed.is_some());
    assert_eq!(
        rig.kernel
            .sessions
            .fork(&RequestCtx::internal(), session.id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert!(
        detail.pending_approvals.iter().all(|r| r.id != request),
        "offered again"
    );
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect_err("nothing to answer again");
    rig.kernel.shutdown().await;
}

/// The fake agent that implements in place.
const IN_PLACE_PLANNER: &str = "fake:plan=1";

/// The attempt of the in-place claim the row keeps.
async fn claimed_attempt(rig: &Rig, id: SessionId) -> u64 {
    rig.row(id)
        .await
        .pending_plan
        .and_then(|p| p.claim)
        .expect("a claim")
        .attempt
}

impl Rig {
    /// The stored row of session `id`, as a new daemon reads it.
    async fn stored(&self, id: SessionId) -> Session {
        self.kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
            .expect("read")
            .expect("row")
    }

    /// The plan is offered on the live session, and the row keeps it with
    /// no record.
    async fn offered_plainly(&self, id: SessionId, request: RequestId) {
        let detail = self.kernel.sessions.detail(id).await.unwrap();
        assert!(
            detail.pending_approvals.iter().any(|r| r.id == request),
            "the plan is offered"
        );
        let row = self.row(id).await;
        assert!(
            row.pending_plan
                .is_some_and(|p| p.request == request && p.implementing.is_none()),
            "{:?}",
            row.pending_plan
        );
    }
}

/// An in-place answer that a crash stopped after its claim was stored and
/// before the turn was sent: the claim is the record, so the plan is not
/// lost. The next open does not implement it: it offers the plan again
/// with a notice that names the attempt, and the person retries on purpose
///.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_after_the_in_place_claim_leaves_the_plan_uncertain() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as(IN_PLACE_PLANNER).await;
    let (claimed, _release) = rig.kernel.sessions.in_place_claim_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(claimed).await;
    first.abort();
    let attempt = claimed_attempt(&rig, session.id).await;
    rig.crash().await;
    // The claim, with no record that a daemon without `claim` would
    // implement.
    let stored = rig.stored(session.id).await;
    rig.refuse_dismissal(session.id, request).await;
    let after = rig.stored(session.id).await;
    assert_eq!(after.pending_plan, stored.pending_plan);
    assert!(
        stored.pending_plan.is_some_and(
            |p| p.implementing.is_none() && p.claim.is_some_and(|c| c.attempt == attempt)
        ),
        "{:?}",
        stored.pending_plan
    );
    let mut sub = subscribe(&rig);
    rig.resume(session.id).await;
    attempt_notice(&mut sub, session.id, "plan_start_unknown", attempt).await;
    rig.offered_plainly(session.id, request).await;
    assert_eq!(
        rig.implementations(session.id).await,
        0,
        "not implemented by the open"
    );
    // The person retries on purpose.
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect("implemented");
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    rig.kernel.shutdown().await;
}

/// After that crash, the person's Implement answer to the stopped session's
/// kept plan is the retry on purpose: it implements the plan once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_to_an_uncertain_in_place_plan_implements_it_on_purpose() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as(IN_PLACE_PLANNER).await;
    let (claimed, _release) = rig.kernel.sessions.in_place_claim_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(claimed).await;
    first.abort();
    rig.crash().await;
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect("implemented");
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    assert_eq!(rig.row(session.id).await.pending_plan, None);
    rig.kernel.shutdown().await;
}

/// A definite refusal undoes the claim with an awaited write: a crash
/// before the queued writes commit still finds the plan offered, with no
/// claim and no uncertainty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_in_place_start_stays_offered_across_a_crash() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as("fake:plan=1,busy_implement=1").await;
    rig.kernel.sessions.drop_queued_writes().arm(session.id);
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect_err("refused");
    rig.crash().await;
    let stored = rig.stored(session.id).await;
    assert!(
        stored
            .pending_plan
            .is_some_and(|p| p.request == request && p.implementing.is_none()),
        "{:?}",
        stored.pending_plan
    );
    assert_eq!(
        stored.permission_mode,
        PermissionMode::Plan,
        "plan mode back"
    );
    rig.resume(session.id).await;
    rig.offered_plainly(session.id, request).await;
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// A refusal whose undo cannot be stored leaves the claim: after a crash
/// the plan shows as uncertain, never lost and never implemented by the
/// open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_undo_leaves_the_in_place_plan_uncertain() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as("fake:plan=1,busy_implement=1").await;
    rig.kernel.sessions.fail_settle_claim().arm(session.id);
    rig.kernel.sessions.drop_queued_writes().arm(session.id);
    rig.kernel
        .sessions
        .respond(session.id, request, implement())
        .await
        .expect_err("refused");
    rig.crash().await;
    let attempt = rig
        .stored(session.id)
        .await
        .pending_plan
        .and_then(|p| p.claim)
        .expect("the claim stays")
        .attempt;
    let mut sub = subscribe(&rig);
    rig.resume(session.id).await;
    attempt_notice(&mut sub, session.id, "plan_start_unknown", attempt).await;
    rig.offered_plainly(session.id, request).await;
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// A mode change that drops an uncertain in-place claim after a crash says
/// that the start is unknown, not that the plan was not implemented.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mode_change_that_drops_an_uncertain_claim_says_so() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as(IN_PLACE_PLANNER).await;
    let (claimed, _release) = rig.kernel.sessions.in_place_claim_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(claimed).await;
    first.abort();
    let attempt = claimed_attempt(&rig, session.id).await;
    rig.crash().await;
    let mut sub = subscribe(&rig);
    rig.set_mode(session.id, PermissionMode::Ask)
        .await
        .expect("a mode change drops the claim");
    attempt_notice(&mut sub, session.id, "plan_start_unknown", attempt).await;
    assert!(
        rig.row(session.id)
            .await
            .pending_plan
            .is_some_and(|p| p.request == request && p.implementing.is_none())
    );
    rig.kernel.shutdown().await;
}

/// The open that finds an in-place claim clears it with an awaited write: a
/// crash before the queued writes commit does not bring the claim back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_recovery_clear_of_a_claim_is_durable() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as(IN_PLACE_PLANNER).await;
    let (claimed, _release) = rig.kernel.sessions.in_place_claim_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(claimed).await;
    first.abort();
    let attempt = claimed_attempt(&rig, session.id).await;
    rig.crash().await;
    rig.kernel.sessions.drop_queued_writes().arm(session.id);
    let mut sub = subscribe(&rig);
    rig.resume(session.id).await;
    attempt_notice(&mut sub, session.id, "plan_start_unknown", attempt).await;
    let stored = rig.stored(session.id).await;
    assert!(
        stored
            .pending_plan
            .is_some_and(|p| p.request == request && p.claim.is_none()),
        "{:?}",
        stored.pending_plan
    );
    rig.kernel.shutdown().await;
}

/// If that clear cannot be stored, the claim stays, and the plan stays
/// uncertain for the next open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_recovery_clear_keeps_the_claim() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned_as(IN_PLACE_PLANNER).await;
    let (claimed, _release) = rig.kernel.sessions.in_place_claim_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(claimed).await;
    first.abort();
    let attempt = claimed_attempt(&rig, session.id).await;
    rig.crash().await;
    rig.kernel.sessions.fail_settle_claim().arm(session.id);
    let mut sub = subscribe(&rig);
    rig.resume(session.id).await;
    attempt_notice(&mut sub, session.id, "plan_start_unknown", attempt).await;
    // Every queued write committed: none of them dropped the claim.
    rig.kernel.deps.store.flush().await.unwrap();
    let stored = rig.stored(session.id).await;
    assert!(
        stored
            .pending_plan
            .and_then(|p| p.claim)
            .is_some_and(|c| c.attempt == attempt),
        "{:?}",
        stored.pending_plan
    );
    assert_eq!(rig.implementations(session.id).await, 0);
    rig.kernel.shutdown().await;
}

/// Only a person's Resume opens a failed session with a record, so a later Implement
/// does not wait for an open that never comes: it is refused at once, and
/// the record stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_implement_into_a_failed_session_is_refused_at_once() {
    let mut rig = Rig::new().await;
    let (session, request) = rig.planned().await;
    let (gate, _release) = rig.kernel.sessions.implement_gate().arm(session.id);
    let first = answer(&rig, session.id, request);
    reached(gate).await;
    first.abort();
    rig.crash().await;
    let mut row = rig.row(session.id).await;
    assert!(
        row.pending_plan.is_some_and(|p| p.implementing.is_some()),
        "{row:?}"
    );
    row.state = fleet_core::model::SessionState::Failed {
        reason: "test".to_owned(),
    };
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    let started = Instant::now();
    let later = answer(&rig, session.id, request);
    let message = pending_for(finished(later).await, "resume_refused");
    assert!(message.contains("failed"), "{message}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "refused before the attempt deadline: {:?}",
        started.elapsed()
    );
    let row = rig.row(session.id).await;
    assert!(
        row.pending_plan.is_some_and(|p| p.implementing.is_some()),
        "the record stays: {row:?}"
    );
    // The person's Resume names the plan and runs nothing, also one park later.
    let attempt = row.pending_plan.unwrap().implementing.unwrap().attempt;
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let (id, scope) = (session.id, fleet_protocol::StopScope::Session);
    let resume = fleet_protocol::RequestBody::ResumeSession { id, scope };
    let mut sub = subscribe(&rig);
    Box::pin(rig.kernel.handle(&ctx, resume)).await.unwrap();
    attempt_notice(&mut sub, id, "plan_start_unknown", attempt).await;
    rig.offered_again(id, request).await;
    rig.kernel.sessions.park(id).await.unwrap();
    rig.resume(id).await;
    rig.offered_again(id, request).await;
    assert_eq!(rig.implementations(id).await, 0);
    rig.implement_later(id, request).await;
    rig.kernel.shutdown().await;
}

/// A start that took the turn and then timed out (the reply was lost)
/// reports pending with its attempt, says so with a `plan_start_unknown`
/// notice for that attempt, and implements the plan once: the plan is not
/// offered again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_that_took_the_turn_and_timed_out_says_its_start_is_unknown() {
    let rig = Rig::new().await;
    let (session, request) = rig
        .planned_as("fake:plan=1,sticky_mode=1,ambiguous_implement=2")
        .await;
    let mut sub = subscribe(&rig);
    let answered = rig
        .kernel
        .sessions
        .respond(session.id, request, implement())
        .await;
    let message = answered
        .as_ref()
        .map_err(|e| e.message.clone())
        .unwrap_err();
    pending(answered);
    let attempt: u64 = message
        .split("attempt ")
        .nth(1)
        .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
        .and_then(|digits| digits.parse().ok())
        .unwrap_or_else(|| panic!("no attempt id in {message:?}"));
    attempt_notice(&mut sub, session.id, "plan_start_unknown", attempt).await;
    rig.wait_implemented(session.id).await;
    assert_eq!(rig.implementations(session.id).await, 1);
    assert_eq!(
        rig.row(session.id).await.pending_plan,
        None,
        "not offered again"
    );
    rig.kernel.shutdown().await;
}
