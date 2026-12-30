//! The authority generation where a guard's verdict is acted on
//!: an autonomy floor lowered while a guard runs makes the
//! guard run again, so a stale pass is never acted on. Each test uses a
//! guard whose final run (the one right before the action) lowers an
//! unrelated session and passes, and whose later runs refuse: only a rerun
//! sees the refusal.

use crate::test_tempdir as tempfile;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use fleet_core::event::{Provenance, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, Session};
use fleet_core::{Change, SessionId};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::CreateSession;
use tempfile::TempDir;

use crate::ctx::RequestCtx;
use crate::reach::SendGuard;
use crate::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};

const GATE: &str = r#"[{"id":"gate","prompt":"Continue?","input":{"kind":"text"}}]"#;

pub(super) struct Rig {
    pub(super) kernel: Arc<Kernel>,
    dir: TempDir,
}

impl Rig {
    pub(super) async fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let kernel = crate::test_support::open(
            Paths::new(dir.path().join("home")),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        Self { kernel, dir }
    }

    pub(super) async fn session(&self, agent: &str, mode: PermissionMode) -> Session {
        self.kernel
            .sessions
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
            .expect("create")
    }

    /// A guard whose run `narrow_on` (counting from 1) lowers `bystander` and
    /// passes; runs before it pass, runs after it refuse. `runs` counts its
    /// runs.
    fn narrowing_guard(
        &self,
        bystander: SessionId,
        narrow_on: usize,
        runs: &Arc<AtomicUsize>,
    ) -> SendGuard {
        let kernel = Arc::clone(&self.kernel);
        let runs = Arc::clone(runs);
        Arc::new(move || {
            let kernel = Arc::clone(&kernel);
            let runs = Arc::clone(&runs);
            Box::pin(async move {
                let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                if run < narrow_on {
                    return Ok(());
                }
                if run == narrow_on {
                    kernel
                        .sessions
                        .update_settings(
                            bystander,
                            Change::Keep,
                            Change::Keep,
                            Some(PermissionMode::Ask),
                            None,
                        )
                        .await?;
                    Ok(())
                } else {
                    Err(ServiceError::new(
                        ErrorCode::Unauthorized,
                        "narrowed while the guard ran",
                    ))
                }
            })
        })
    }

    pub(super) async fn stop(self) {
        self.kernel.shutdown().await;
    }
}

fn refused_by_the_rerun(
    result: crate::ServiceResult<impl std::fmt::Debug>,
    narrow_on: usize,
    runs: &AtomicUsize,
) {
    let error = result.expect_err("refused");
    assert_eq!(error.code, ErrorCode::Unauthorized, "{error}");
    assert!(
        error.message.contains("narrowed while the guard ran"),
        "{error}"
    );
    assert_eq!(
        runs.load(Ordering::SeqCst),
        narrow_on + 1,
        "the guard ran again"
    );
}

#[tokio::test]
async fn cutover_idle_control_stale_park_stays_on_the_old_actor() {
    use super::actor::{CallError, CloseCmd, ClosePolicy, Command};
    use fleet_core::model::SessionState;
    use fleet_harness::CloseMode;
    use fleet_protocol::StopScope;

    let rig = Rig::new().await;
    let session = rig.session("fake:chunks=1", PermissionMode::Ask).await.id;
    let sessions = &rig.kernel.sessions;
    let claim = sessions
        .env
        .index
        .idle_candidates(fleet_core::Timestamp::now().as_millis())
        .find(|claim| claim.live().id == session)
        .unwrap();
    sessions.park(session).await.unwrap();
    sessions
        .resume(&RequestCtx::internal(), session, StopScope::Session)
        .await
        .unwrap();
    let park = claim
        .live()
        .call(|reply| {
            Command::Close(Box::new(CloseCmd {
                mode: CloseMode::Park,
                policy: ClosePolicy::IdleTimeout,
                reply,
                ancestor: false,
                tree_stop: None,
                accepted: None,
                guard: None,
            }))
        })
        .await;
    assert!(matches!(park, Err(CallError::Gone)));
    assert_eq!(
        sessions.get(session).await.unwrap().state,
        SessionState::Idle
    );
    rig.kernel.shutdown().await;
}

/// A guarded steer: its guard runs again when a floor was lowered meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_steer_is_checked_again_when_a_floor_was_lowered() {
    let rig = Rig::new().await;
    let target = rig
        .session("fake:steer=1", PermissionMode::FullAccess)
        .await;
    let bystander = rig.session("fake", PermissionMode::FullAccess).await;
    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            target.id,
            TurnInput::text(format!("hold\n!ask {GATE}")),
        )
        .await
        .unwrap();
    while rig
        .kernel
        .sessions
        .detail(target.id)
        .await
        .unwrap()
        .pending_approvals
        .is_empty()
    {
        tokio::task::yield_now().await;
    }
    let runs = Arc::new(AtomicUsize::new(0));
    let steered = rig
        .kernel
        .sessions
        .steer_guarded(
            target.id,
            TurnInput::text("a note"),
            Provenance::Agent { from: bystander.id },
            Some(rig.narrowing_guard(bystander.id, 1, &runs)),
        )
        .await;
    refused_by_the_rerun(steered, 1, &runs);
    rig.stop().await;
}

/// A live retune (a guarded settings edit in the actor): its guard runs
/// again, and the refusal changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_retune_is_checked_again_when_a_floor_was_lowered() {
    let rig = Rig::new().await;
    let target = rig.session("fake", PermissionMode::FullAccess).await;
    let bystander = rig.session("fake", PermissionMode::FullAccess).await;
    assert!(rig.kernel.sessions.is_live(target.id));
    let before = rig.kernel.sessions.get(target.id).await.unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let retuned = rig
        .kernel
        .sessions
        .env
        .update_settings_guarded(
            target.id,
            Change::Set("fake-deep".into()),
            Change::Keep,
            None,
            None,
            // Run 1 is the check after validation; run 2 the one right
            // before the edit applies.
            Some(rig.narrowing_guard(bystander.id, 2, &runs)),
            false,
        )
        .await;
    refused_by_the_rerun(retuned, 2, &runs);
    let after = rig.kernel.sessions.get(target.id).await.unwrap();
    assert_eq!(after.model, before.model);
    rig.stop().await;
}

/// A cold retune (a parked session's row edit): the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_retune_is_checked_again_when_a_floor_was_lowered() {
    let rig = Rig::new().await;
    let target = rig.session("fake", PermissionMode::FullAccess).await;
    let bystander = rig.session("fake", PermissionMode::FullAccess).await;
    rig.kernel.sessions.park(target.id).await.unwrap();
    assert!(!rig.kernel.sessions.is_live(target.id));
    let before = rig.kernel.sessions.get(target.id).await.unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let retuned = rig
        .kernel
        .sessions
        .env
        .update_settings_guarded(
            target.id,
            Change::Set("fake-deep".into()),
            Change::Keep,
            None,
            None,
            // Run 1 is the check after validation; run 2 the one right
            // before the edit applies.
            Some(rig.narrowing_guard(bystander.id, 2, &runs)),
            false,
        )
        .await;
    refused_by_the_rerun(retuned, 2, &runs);
    let after = rig.kernel.sessions.get(target.id).await.unwrap();
    assert_eq!(after.model, before.model);
    rig.stop().await;
}

/// A parked session's mode lowered in a store write moves the generation,
/// and leaves no lowering in progress once the write is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_mode_lowering_moves_the_generation() {
    let rig = Rig::new().await;
    let target = rig.session("fake", PermissionMode::FullAccess).await;
    rig.kernel.sessions.park(target.id).await.unwrap();
    let credentials = Arc::clone(&rig.kernel.deps.credentials);
    let before = credentials.authority_generation();
    rig.kernel
        .sessions
        .update_settings(
            target.id,
            Change::Keep,
            Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    assert!(
        !credentials.authority_settled(before),
        "the lowering moved it"
    );
    let after = credentials.authority_generation();
    assert!(credentials.authority_settled(after), "nothing in progress");
    rig.stop().await;
}

/// A guarded steer's reruns share one budget: the guard's
/// reruns (a floor lowered while it ran) and the adapter's refusals (a floor
/// lowered after it settled, before the steer was sent) count together. The
/// guard lowers a floor on its odd runs, so each round settles on its second
/// run, and the fake refuses every steer as stale: one shared budget stops
/// at `AUTHORITY_RECHECKS + 1` guard runs (4), where a budget per round
/// would allow 8. The steer is refused, never sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_steer_runs_its_guard_within_one_budget() {
    let rig = Rig::new().await;
    let target = rig
        .session("fake:steer=1,stale_steers=255", PermissionMode::FullAccess)
        .await;
    let bystander = rig.session("fake", PermissionMode::FullAccess).await;
    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            target.id,
            TurnInput::text(format!("hold\n!ask {GATE}")),
        )
        .await
        .unwrap();
    while rig
        .kernel
        .sessions
        .detail(target.id)
        .await
        .unwrap()
        .pending_approvals
        .is_empty()
    {
        tokio::task::yield_now().await;
    }
    let runs = Arc::new(AtomicUsize::new(0));
    let guard: SendGuard = {
        let kernel = Arc::clone(&rig.kernel);
        let runs = Arc::clone(&runs);
        Arc::new(move || {
            let kernel = Arc::clone(&kernel);
            let runs = Arc::clone(&runs);
            Box::pin(async move {
                if runs.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
                    kernel.deps.credentials.floor_lowered();
                }
                Ok(())
            })
        })
    };
    let steered = rig
        .kernel
        .sessions
        .steer_guarded(
            target.id,
            TurnInput::text("never sent"),
            Provenance::Agent { from: bystander.id },
            Some(guard),
        )
        .await;
    let error = steered.expect_err("refused");
    assert_eq!(error.code, ErrorCode::Unauthorized, "{error}");
    assert_eq!(
        runs.load(Ordering::SeqCst),
        crate::credentials::AUTHORITY_RECHECKS as usize + 1
    );
    rig.stop().await;
}
