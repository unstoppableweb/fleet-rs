use super::*;
use crate::ctx::{Evidence, RemoteCaller, SessionCaller};
use crate::{DaemonConfig, DriverRegistry, Kernel, Paths};
use async_trait::async_trait;
use fleet_core::event::{ContentBlock, Item, Provenance, Role, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, PermissionMode, SessionState};
use fleet_core::{Capabilities, Change, ItemId, Timestamp, TurnId};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_protocol::handshake::ClientKind;
use fleet_protocol::request::{CreateSession, HandoffChange, RequestBody};
use fleet_store::forks::{CommitPause, CommitStage};
use fleet_store::{
    HistoryMarkerOwner, HistoryProcess, HistoryWriteFailure, NativeTurnEnd, TurnRecord, forks,
    sessions,
};
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn managed_reap_failure_blocks_auth_switch_and_close_retry() {
    use crate::ctx::OpenOrigin;
    use crate::mcp_servers::stdio::StdioAdmission;
    use crate::sessions::admission::Wait;
    use crate::sessions::open::{OnFailure, OpenParams, open_session};
    use fleet_harness::ResumeMode;
    use fleet_protocol::request::StopScope;
    use tokio_util::sync::CancellationToken;

    let rig = Rig::new().await;
    let env = &rig.kernel.sessions.env;
    let source = env.load(rig.live_session().await).await.unwrap();
    let expect_unconfirmed = |result: ServiceResult<()>| {
        let error = result.expect_err("Unconfirmed managed exit must fail the request.");
        assert_eq!(error.code, ErrorCode::Unavailable);
        assert_eq!(
            error.message,
            "The managed stdio MCP server did not confirm exit."
        );
    };
    for switch in [true, false] {
        let id = SessionId::new();
        let caller = CancellationToken::new();
        let wait = Wait::Until(Instant::now() + WAIT);
        let mut admitted = env
            .admit(&wait, env.hold(None).unwrap(), &caller)
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let revoked = cancel.clone();
        let (release, reap) = oneshot::channel();
        let (entered, reaping) = oneshot::channel();
        let worker = tokio::spawn(async move {
            revoked.cancelled().await;
            entered.send(()).unwrap();
            reap.await.unwrap()
        });
        admitted.managed_stdio = Some(StdioAdmission::with_test_reap(cancel, worker));
        let opened = open_session(
            OpenParams {
                env: Arc::clone(env),
                driver: rig.driver.clone(),
                origin: OpenOrigin::Person,
                session: Session {
                    id,
                    root: id,
                    native: NativeRef::default(),
                    ..source.clone()
                },
                is_new: true,
                creation: None,
                existing_acp: None,
                acp_launch: None,
                acp_deadline: None,
                reopen_history: None,
                resume: None,
                resume_mode: ResumeMode::Continue,
                fork_history: None,
                endpoint: None,
                route_choice: crate::sessions::DelegateRouteChoice::default(),
                explicit: crate::sessions::settings::Explicit::default(),
                caps: rig.driver.capabilities(None),
                notices: Vec::new(),
                first_turn: None,
                on_failure: OnFailure::Fail,
                admitted,
                wait,
                caller,
                claim: env.claim(id).unwrap(),
                handoff: None,
            },
            None,
        )
        .await
        .unwrap();
        let old_endpoint = switch.then(fleet_core::EndpointId::new);
        let mut row = env.load(id).await.unwrap();
        row.endpoint = old_endpoint;
        row.native_sign_in = Some(!switch);
        let write = WriteCmd::UpsertSession(row.clone());
        env.commit_endpoint_choice(&row, Some(&opened.live), write)
            .await
            .unwrap();
        let close = move |env: Arc<Env>| async move {
            if switch {
                env.update_endpoint(id, None, OpenOrigin::Person)
                    .await
                    .map(|_| ())
            } else {
                env.stop(id).await
            }
        };
        let request = tokio::spawn(close(Arc::clone(env)));
        timeout(WAIT, reaping).await.unwrap().unwrap();
        assert!(!request.is_finished());
        assert_eq!(env.load(id).await.unwrap().endpoint, old_endpoint);
        release.send(false).unwrap();
        expect_unconfirmed(timeout(WAIT, request).await.unwrap().unwrap());
        assert_eq!(env.load(id).await.unwrap().endpoint, old_endpoint);
        expect_unconfirmed(close(Arc::clone(env)).await);
        if !switch {
            let resumed = rig
                .kernel
                .sessions
                .resume(&RequestCtx::internal(), id, StopScope::Session)
                .await;
            expect_unconfirmed(resumed.map(|_| ()));
        }
    }
    rig.kernel.shutdown().await;
}

struct Driver {
    fake: FakeDriver,
    exit_on_open: AtomicBool,
    proof: Mutex<Option<(SessionId, Vec<ItemBody>)>>,
    pending: Mutex<Option<PendingProof>>,
}

struct PendingProof {
    entered: oneshot::Sender<()>,
    proof: oneshot::Receiver<Vec<ItemBody>>,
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
        let handle = self.fake.open(spec, sink.clone()).await?;
        if self.exit_on_open.swap(false, Ordering::AcqRel) {
            sink.send(fleet_harness::HarnessEvent::Exited {
                error: Some("synthetic startup exit".into()),
            })
            .await
            .unwrap();
        }
        Ok(handle)
    }

    async fn read_quiet_history(&self, source: &Session, _limit: u32) -> Option<Vec<ItemBody>> {
        let pending = self.pending.lock().take();
        if let Some(pending) = pending {
            let _ = pending.entered.send(());
            return pending.proof.await.ok();
        }
        self.proof
            .lock()
            .take()
            .filter(|(session, _)| *session == source.id)
            .map(|(_, history)| history)
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    driver: Arc<Driver>,
    home: TempDir,
}

impl Rig {
    async fn new() -> Self {
        Self::with_config(DaemonConfig::default()).await
    }

    async fn with_config(config: DaemonConfig) -> Self {
        let mut builder = tempfile::Builder::new();
        builder.prefix("fl.");
        #[cfg(windows)]
        let home = builder.tempdir().unwrap();
        #[cfg(not(windows))]
        let home = builder.tempdir_in("/tmp").unwrap();
        let driver = Arc::new(Driver {
            fake: FakeDriver::new(FakeConfig::default()).recording(),
            exit_on_open: AtomicBool::new(false),
            proof: Mutex::new(None),
            pending: Mutex::new(None),
        });
        let kernel = crate::test_support::open(
            Paths::new(home.path().join("fleet")),
            config,
            DriverRegistry::new().with(driver.clone()),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        Self {
            kernel,
            driver,
            home,
        }
    }

    fn env(&self) -> &Env {
        &self.kernel.sessions.env
    }

    async fn live_session(&self) -> SessionId {
        let request = CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            mcp_servers: None,
            harness: HarnessRef::new(HarnessKind::Fake),
            worktree: None,
            cwd: Some(self.home.path().to_owned()),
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
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), request)
            .await
            .unwrap()
            .id
    }

    async fn send_scheduled(&self, session: SessionId, turn: TurnId) -> ServiceResult<TurnId> {
        self.kernel
            .sessions
            .send_turn_scheduled(
                &RequestCtx::internal(),
                session,
                TurnInput::text("synthetic scheduled message"),
                &fleet_protocol::request::SendOptions::default(),
                Provenance::Human,
                turn,
                None,
            )
            .await
    }

    async fn checkpoint(
        &self,
        state: SessionState,
        ready: bool,
        prior_marker: bool,
        teardown_only: bool,
    ) -> (Session, TurnId) {
        let id = SessionId::new();
        let turn = TurnId::new();
        let row = Session {
            pinned: false,
            open_questions: 0,
            focus: false,
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: self.home.path().to_owned(),
            harness: HarnessRef::new(HarnessKind::Fake),
            model: None,
            reasoning_effort: None,
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: PermissionMode::Plan,
            endpoint: None,
            title: "source".into(),
            state,
            native: NativeRef {
                id: Some(format!("native-{id}")),
                extra: serde_json::Value::Null,
            },
            created_at: Timestamp::now(),
            last_active_at: Timestamp::now(),
            tab_order: 0,
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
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
        };
        let mut writes = vec![
            WriteCmd::UpsertSession(row.clone()),
            WriteCmd::BeginHistory(id, Some(turn)),
        ];
        if prior_marker {
            writes.push(WriteCmd::BeginHistory(id, None));
        }
        if ready {
            writes.push(WriteCmd::MarkDispatchBlocked(id, turn));
            if teardown_only {
                writes.push(WriteCmd::SetDispatchFailure(id, Some(turn)));
            }
        }
        self.env()
            .store()
            .write(WriteCmd::Batch(writes))
            .await
            .unwrap();
        (row, turn)
    }

    async fn preview(&self, ctx: &RequestCtx, session: SessionId) -> RequestId {
        let ResponseBody::DispatchRepairPreview { challenge, .. } = self
            .kernel
            .handle(ctx, RequestBody::PreviewDispatchRepair { session })
            .await
            .unwrap()
        else {
            panic!("expected preview");
        };
        challenge
    }

    async fn confirm(
        &self,
        ctx: &RequestCtx,
        challenge: RequestId,
        session: SessionId,
        turn: TurnId,
    ) -> ServiceResult<ResponseBody> {
        self.kernel
            .handle(
                ctx,
                RequestBody::RepairDispatch {
                    challenge,
                    session: session.to_string(),
                    turn: turn.to_string(),
                },
            )
            .await
    }

    async fn repair(
        &self,
        ctx: &RequestCtx,
        session: SessionId,
        turn: TurnId,
    ) -> DispatchRepairResult {
        let challenge = self.preview(ctx, session).await;
        let ResponseBody::DispatchRepaired(result) =
            self.confirm(ctx, challenge, session, turn).await.unwrap()
        else {
            panic!("expected receipt");
        };
        result
    }
}

fn person(uid: u32) -> RequestCtx {
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Person;
    ctx.client.kind = ClientKind::Cli;
    ctx.local_repair = Some(Arc::new(LocalRepair::new(uid)));
    ctx
}

#[test]
fn review2_outcome_checks_expiry_before_observing_confirmation() {
    let attempt = Attempt {
        id: RequestId::new(),
        challenge: RequestId::new(),
        revision: Revision {
            session: SessionId::new(),
            turn: TurnId::new(),
            generation: RequestId::new(),
        },
        uid: 71,
        expires: Instant::now(),
        serial: Arc::new(Mutex::new(())),
        submitted: AtomicBool::new(false),
    };
    assert!(attempt.pending(|| {
        attempt.submitted.store(true, Ordering::Release);
        attempt.expires
    }));
}

struct HeldReader {
    release: std::sync::mpsc::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

async fn hold_all_readers(store: &Store) -> Vec<HeldReader> {
    let mut readers = Vec::new();
    for _ in 0..fleet_store::StoreConfig::default().read_pool_size {
        let (entered, leased) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let store = store.clone();
        let task = tokio::spawn(async move {
            store
                .read(move |_| {
                    entered.send(()).unwrap();
                    let _ = held.recv_timeout(WAIT);
                    Ok(())
                })
                .await
                .unwrap();
        });
        readers.push(HeldReader { release, task });
        timeout(WAIT, leased).await.unwrap().unwrap();
    }
    readers
}

async fn release_readers(readers: Vec<HeldReader>) {
    for reader in readers {
        reader.release.send(()).unwrap();
        reader.task.await.unwrap();
    }
}

#[tokio::test]
async fn review2_turn_start_and_exit_revision_reads_fail_closed_at_the_deadline() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let id = row.id;
    let store = rig.env().store();
    let readers = hold_all_readers(store).await;
    let turns = std::collections::HashSet::from([turn]);
    let (start, exit) = tokio::join!(
        timeout(
            Duration::from_secs(6),
            rig.env().guard_dispatch_write(
                id,
                turn,
                false,
                WriteCmd::ConfirmHistoryStart(id, turn),
            )
        ),
        timeout(
            Duration::from_secs(6),
            rig.kernel
                .sessions
                .env
                .record_dispatch_exit(id, &turns, None, false, Instant::now())
        ),
    );
    let blocked = rig.env().source_uses.dispatch(id, true, true).is_err();
    let ineligible = rig.env().source_uses.repair_turn_pending(id, turn);
    release_readers(readers).await;
    assert_eq!(
        (
            matches!(start, Ok(Err(StoreError::Refused(_)))),
            matches!(exit, Ok(Err(_)))
        ),
        (true, true),
        "turn-start and teardown revision reads must both return by their own deadlines"
    );
    assert!(
        blocked && ineligible,
        "exit proof retry left a gap in the fence"
    );
    timeout(WAIT, async {
        loop {
            if store
                .read(move |conn| Ok(!forks::turn_checkpoint(conn, id, turn)?))
                .await
                .unwrap()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review2_restart_recheck_passes_a_failing_session_and_retries_it() {
    let rig = Rig::new().await;
    let (first, first_turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let (second, second_turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let ((healthy, healthy_turn), (failing, failing_turn)) =
        if first.id.as_bytes() < second.id.as_bytes() {
            ((first.id, first_turn), (second.id, second_turn))
        } else {
            ((second.id, second_turn), (first.id, first_turn))
        };
    rig.kernel.sessions.env.recover(Some(false)).await.unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch(&format!(
        "CREATE TRIGGER reject_settlement BEFORE DELETE ON session_history_pending
         WHEN hex(OLD.session_id) = upper('{}') BEGIN SELECT RAISE(ABORT, 'synthetic settlement failure'); END;",
        failing.as_uuid().simple(),
    )).unwrap();
    let report = fleet_proc::SweepReport::default();
    assert!(rig.kernel.reconcile_leftover_owners(&report).await.is_err());
    let store = rig.env().store();
    let snapshot = || {
        store.read(move |conn| {
            Ok((
                forks::turn_checkpoint(conn, healthy, healthy_turn)?,
                forks::turn_checkpoint(conn, failing, failing_turn)?,
            ))
        })
    };
    assert_eq!(snapshot().await.unwrap(), (false, true));
    sqlite
        .execute_batch("DROP TRIGGER reject_settlement")
        .unwrap();
    rig.kernel.reconcile_leftover_owners(&report).await.unwrap();
    assert_eq!(snapshot().await.unwrap(), (false, false));
}

#[tokio::test]
async fn review3_restart_recheck_passes_a_failing_checkpoint_in_the_same_session() {
    let rig = Rig::new().await;
    let (row, failing) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let id = row.id;
    let healthy = TurnId::new();
    let store = rig.env().store();
    store
        .write(WriteCmd::BeginHistory(id, Some(healthy)))
        .await
        .unwrap();
    rig.kernel.sessions.env.recover(Some(false)).await.unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch(&format!(
        "CREATE TRIGGER reject_settlement BEFORE DELETE ON session_history_pending
         WHEN hex(OLD.turn_id) = upper('{}') BEGIN SELECT RAISE(ABORT, 'synthetic settlement failure'); END;",
        failing.as_uuid().simple(),
    )).unwrap();
    let report = fleet_proc::SweepReport::default();
    assert!(rig.kernel.reconcile_leftover_owners(&report).await.is_err());
    let snapshot = || {
        store.read(move |conn| {
            Ok((
                forks::turn_checkpoint(conn, id, failing)?,
                forks::turn_checkpoint(conn, id, healthy)?,
            ))
        })
    };
    assert_eq!(snapshot().await.unwrap(), (true, false));
    sqlite
        .execute_batch("DROP TRIGGER reject_settlement")
        .unwrap();
    rig.kernel.reconcile_leftover_owners(&report).await.unwrap();
    assert_eq!(snapshot().await.unwrap(), (false, false));
}

#[tokio::test]
async fn review4_startup_read_retries_without_losing_exit_proof() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    rig.env().fail_restart_target_read.arm(row.id);
    rig.kernel.sessions.env.recover(Some(true)).await.unwrap();
    assert!(
        !rig.env()
            .store()
            .read(move |conn| forks::turn_checkpoint(conn, row.id, turn))
            .await
            .unwrap()
    );
}

async fn schedule_behind_closing_actor(rig: &Rig, park: bool) -> (TurnId, ServiceResult<TurnId>) {
    let session = rig.live_session().await;
    let turn = TurnId::new();
    let (at_close, release_close) = rig.env().before_actor_mailbox_close.arm(session);
    let (queued, _release_queued) = rig.env().scheduled_command_queued.arm(session);
    let closer = Box::pin(async {
        if park {
            rig.kernel.sessions.park(session).await
        } else {
            rig.kernel.sessions.stop(session).await
        }
    });
    let delivery = Box::pin(async {
        at_close.await.unwrap();
        let send = rig.send_scheduled(session, turn);
        tokio::pin!(send);
        tokio::select! {
            result = &mut send => panic!("send did not enqueue: {result:?}"),
            observed = queued => observed.unwrap(),
        }
        release_close.send(()).unwrap();
        send.await
    });
    let (closed, outcome) = timeout(WAIT, async { tokio::join!(closer, delivery) })
        .await
        .unwrap();
    closed.unwrap();
    (turn, outcome)
}

#[tokio::test]
async fn review4_queued_send_resumes_after_idle_park_with_the_same_turn() {
    let rig = Rig::new().await;
    let (turn, outcome) = schedule_behind_closing_actor(&rig, true).await;
    assert_eq!(outcome.unwrap(), turn);
}

#[tokio::test]
async fn guarded_park_rechecks_authority_under_the_row_lock() {
    use super::super::{actor::ClosePolicy, index::Phase};

    let rig = Rig::new().await;
    let session = rig.live_session().await;
    let env = &rig.kernel.sessions.env;
    let live = env.index.live(session).unwrap();
    let target = Arc::clone(&live);
    let credentials = Arc::clone(&env.deps.credentials);
    let guard: crate::reach::SendGuard = Arc::new(move || {
        let target = Arc::clone(&target);
        let credentials = Arc::clone(&credentials);
        let (locked, ready) = oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let _row = target.row.lock();
            locked.send(()).unwrap();
            let start = std::time::Instant::now();
            while !target.provisional.is_locked() {
                assert!(start.elapsed() < WAIT);
                std::thread::yield_now();
            }
            credentials.floor_lowered();
        });
        Box::pin(async move {
            ready.await.unwrap();
            Ok(())
        })
    });
    tokio::time::pause();
    let error = env
        .close_session(
            session,
            fleet_harness::CloseMode::Park,
            ClosePolicy::RequestPark(crate::ctx::OpenOrigin::Agent),
            false,
            None,
            None,
            Some((
                &live.generation,
                Some(&super::super::actor::ParkGuard {
                    reach: Some(guard),
                    dispatch_fence: None,
                }),
            )),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Unauthorized);
    assert_eq!(
        error.message,
        crate::credentials::authority_unsettled().message
    );
    assert_eq!(live.phase(), Phase::Idle);
}

#[tokio::test]
async fn gate230_send_after_mailbox_close_resolves_idle_park() {
    send_after_parked_mailbox_close(super::super::actor::ClosePolicy::IdleOnly).await;
}

#[tokio::test]
async fn gate230_send_after_mailbox_close_resolves_handoff_park() {
    send_after_parked_mailbox_close(super::super::actor::ClosePolicy::Handoff).await;
}

async fn send_after_parked_mailbox_close(policy: super::super::actor::ClosePolicy) {
    use super::super::actor::{ClosePolicy, Command, HandoffParkCmd, ParkGuard};

    let rig = Rig::new().await;
    let session = rig.live_session().await;
    let turn = TurnId::new();
    let pending = if policy == ClosePolicy::Handoff {
        let row = rig
            .kernel
            .sessions
            .queue_handoff(
                true,
                session,
                HandoffChange::Queue {
                    harness: HarnessRef {
                        kind: HarnessKind::Fake,
                        agent: Some("fake:chunks=1".into()),
                    },
                    force: false,
                    covers: None,
                },
                Change::Keep,
                Change::Keep,
            )
            .await
            .unwrap();
        Some(row.handoff.unwrap().pending.unwrap().id)
    } else {
        None
    };
    let (closed, release) = rig.env().after_actor_mailbox_close.arm(session);
    let (waiting, _release_waiting) = rig.env().scheduled_waiting_for_actor.arm(session);
    let park = Box::pin(async {
        if let Some(pending) = pending {
            let live = rig.env().index.live(session).unwrap();
            live.call(|reply| {
                Command::HandoffPark(Box::new(HandoffParkCmd {
                    pending,
                    attachments: false,
                    guard: ParkGuard {
                        reach: None,
                        dispatch_fence: None,
                    },
                    reply,
                }))
            })
            .await
            .map_err(|error| error.into_service(session))
        } else {
            rig.kernel
                .sessions
                .env
                .close_session(
                    session,
                    fleet_harness::CloseMode::Park,
                    policy,
                    false,
                    None,
                    None,
                    None,
                )
                .await
                .map(drop)
        }
    });
    let delivery = Box::pin(async {
        closed.await.unwrap();
        let send = Box::pin(rig.send_scheduled(session, turn));
        tokio::pin!(send);
        tokio::select! {
            verdict = &mut send => panic!("send failed instead of waiting for park: {verdict:?}"),
            arrived = waiting => arrived.unwrap(),
        }
        release.send(()).unwrap();
        send.await
    });
    let (parked, sent) = timeout(WAIT, async { tokio::join!(park, delivery) })
        .await
        .unwrap();
    parked.unwrap();
    assert_eq!(sent.unwrap(), turn);
}

#[test]
fn review5_handoff_refusal_keeps_the_shutdown_cause() {
    use crate::scheduled::outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};

    let error = super::super::handoff::handoff_refusal(
        &ServiceError::shutting_down(),
        fleet_core::handoff::HandoffFailure::Admission,
    );
    assert_eq!(
        classify_scheduled_send(DeliveryEvidence::Error(&error)),
        DeliveryOutcome::Shutdown
    );
}

#[tokio::test]
async fn review5_cold_send_does_not_resume_an_acceptance_only_turn() {
    let rig = Rig::new().await;
    let session = rig.live_session().await;
    rig.kernel.sessions.park(session).await.unwrap();
    let accepted = TurnId::new();
    rig.env()
        .store()
        .write(WriteCmd::RecordAcceptedTurn(session, accepted))
        .await
        .unwrap();
    assert!(
        rig.env()
            .store()
            .read(move |conn| fleet_store::turns::get(conn, session, accepted))
            .await
            .unwrap()
            .is_some()
    );
    timeout(WAIT, rig.send_scheduled(session, TurnId::new()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rig.driver.fake.resume_refs(session), vec![None, None]);
}

#[tokio::test]
async fn review5_disconnect_during_admission_keeps_pending_handoff() {
    ended_admission_keeps_pending_handoff(false).await;
}

#[tokio::test]
async fn stop_during_admission_keeps_pending_handoff() {
    ended_admission_keeps_pending_handoff(true).await;
}

async fn ended_admission_keeps_pending_handoff(stop: bool) {
    use crate::config::Limits;
    use crate::ctx::{AdmissionQueue, AdmissionWatch};
    use crate::sessions::pool::Lane;
    use fleet_core::Change;
    use fleet_protocol::HandoffChange;

    struct Queue;
    impl AdmissionWatch for Queue {
        fn queued(&self, _: u64) {}
        fn admitted(&self) {}
    }
    let rig = Rig::with_config(DaemonConfig {
        limits: Limits {
            max_live_sessions: 1,
            ..Limits::default()
        }
        .into(),
        ..DaemonConfig::default()
    })
    .await;
    let session = rig.live_session().await;
    rig.kernel.sessions.park(session).await.unwrap();
    let wanted = HarnessRef {
        kind: HarnessKind::Fake,
        agent: Some("fake:chunks=1".into()),
    };
    let queued = rig
        .kernel
        .sessions
        .queue_handoff(
            true,
            session,
            HandoffChange::Queue {
                harness: wanted,
                force: false,
                covers: None,
            },
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    let pending = queued.handoff.unwrap().pending.unwrap();
    let permit = rig
        .env()
        .admission
        .live
        .enter(Lane::Interactive)
        .ok()
        .unwrap();
    let mut ctx = RequestCtx::internal();
    ctx.queue = Some(AdmissionQueue(Arc::new(Queue)));
    let send = Box::pin(
        rig.kernel
            .sessions
            .send_turn(&ctx, session, TurnInput::text("not sent")),
    );
    let (verdict, ()) = timeout(WAIT, async {
        tokio::join!(send, async {
            while !rig.env().queued_opens.lock().contains_key(&session) {
                tokio::task::yield_now().await;
            }
            if stop {
                rig.kernel.sessions.stop(session).await.unwrap();
            } else {
                ctx.cancel.cancel();
            }
        })
    })
    .await
    .unwrap();
    drop(permit);
    let error = verdict.unwrap_err();
    assert!(error.not_sent);
    assert_eq!(error.message.contains("is being stopped"), stop);
    let row = rig.kernel.sessions.get(session).await.unwrap();
    assert_eq!(row.handoff.unwrap().pending, Some(pending));
}

/// A stop ends the reopen that waits for a live session and the one behind it.
/// A reopen that comes after the stop goes on.
#[tokio::test]
async fn a_stop_ends_every_reopen_before_it_and_no_later_one() {
    use crate::config::Limits;
    use crate::sessions::pool::Lane;
    use fleet_protocol::request::StopScope;

    let rig = Rig::with_config(DaemonConfig {
        limits: Limits {
            max_live_sessions: 1,
            ..Limits::default()
        }
        .into(),
        ..DaemonConfig::default()
    })
    .await;
    let session = rig.live_session().await;
    let sessions = &rig.kernel.sessions;
    sessions.park(session).await.unwrap();
    let permit = rig.env().admission.live.enter(Lane::Interactive);
    let permit = permit.ok().unwrap();
    let ctx = RequestCtx::internal();
    let reopen = || Box::pin(sessions.resume(&ctx, session, StopScope::Session));
    let send = || Box::pin(sessions.send_turn(&ctx, session, TurnInput::text("before")));
    // Waits until `count` reopens and stops came.
    let came = |count: u64| {
        let env = rig.env();
        async move {
            while env.reopen_lines.lock().get(&session).map(|line| line.next) != Some(count) {
                tokio::task::yield_now().await;
            }
        }
    };
    let (first, second, later) = timeout(WAIT, async {
        tokio::join!(send(), reopen(), async {
            came(2).await;
            while !rig.env().queued_opens.lock().contains_key(&session) {
                tokio::task::yield_now().await;
            }
            let observed = &sessions.close_pauses().observed;
            let (reached, go) = observed.arm(session);
            let stop = async {
                sessions.stop(session).await.unwrap();
                assert_eq!(sessions.stats().resumes, 0, "no harness started");
                drop(permit);
            };
            let later = async {
                reached.await.unwrap();
                let (cancelled, finish) = observed.arm(session);
                go.send(()).unwrap();
                cancelled.await.unwrap();
                let release = async {
                    came(4).await;
                    finish.send(()).unwrap();
                };
                tokio::join!(reopen(), release).0
            };
            tokio::join!(stop, later).1
        })
    })
    .await
    .unwrap();
    for error in [first.unwrap_err(), second.unwrap_err()] {
        assert!(error.not_sent && error.message.contains("is being stopped"));
    }
    later.unwrap();
    assert_eq!(sessions.stats().resumes, 1);
    assert_eq!(rig.env().reopen_lines.lock().len(), 0);
}

/// A reopen that comes while a stop runs opens the session after it.
#[tokio::test]
async fn a_resume_during_a_stop_waits_for_its_end() {
    use fleet_protocol::request::StopScope;

    let rig = Rig::new().await;
    let session = rig.live_session().await;
    let sessions = &rig.kernel.sessions;
    let running = rig.env().line_up(session, true);
    let ctx = RequestCtx::internal();
    let mut resume = Box::pin(sessions.resume(&ctx, session, StopScope::Session));
    let early = timeout(Duration::from_millis(100), &mut resume).await;
    assert!(early.is_err(), "no answer while the stop runs: {early:?}");
    let place = rig.env().line_up(session, false);
    sessions.park(session).await.unwrap();
    drop(running);
    timeout(WAIT, resume).await.unwrap().unwrap();
    assert_eq!(sessions.stats().resumes, 1);
    drop(place);
    assert_eq!(rig.env().reopen_lines.lock().len(), 0);
}

/// The caller of a stop is checked until the stop ends the waiting reopen, and
/// not again after it.
#[tokio::test]
async fn a_stop_that_ended_a_reopen_does_not_check_its_caller_again() {
    use crate::config::Limits;
    use crate::sessions::pool::Lane;

    let rig = Rig::with_config(DaemonConfig {
        limits: Limits {
            max_live_sessions: 1,
            ..Limits::default()
        }
        .into(),
        ..DaemonConfig::default()
    })
    .await;
    let session = rig.live_session().await;
    let sessions = &rig.kernel.sessions;
    sessions.park(session).await.unwrap();
    let set_mode = async |mode| {
        let mut row = sessions.get(session).await.unwrap();
        row.permission_mode = mode;
        let write = fleet_store::WriteCmd::UpsertSession(row);
        rig.kernel.deps.store.write(write).await.unwrap();
    };
    let _permit = rig.env().admission.live.enter(Lane::Interactive).ok();
    let ctx = RequestCtx::internal();
    let send = Box::pin(sessions.send_turn(&ctx, session, TurnInput::text("before")));
    let caller = Caller::Unverified {
        conflicting_session_evidence: true,
    };
    let admission = Some((&*rig.kernel.reach, &caller));
    let (sent, ()) = timeout(WAIT, async {
        tokio::join!(send, async {
            while !rig.env().queued_opens.lock().contains_key(&session) {
                tokio::task::yield_now().await;
            }
            let refused = sessions.env.stop_with_admission(session, admission).await;
            assert_eq!(refused.unwrap_err().code, ErrorCode::Unauthorized);
            assert!(rig.env().queued_opens.lock().contains_key(&session));
            set_mode(PermissionMode::Plan).await;
            let observed = &sessions.close_pauses().observed;
            let (reached, go) = observed.arm(session);
            let raise = async {
                reached.await.unwrap();
                let (cancelled, finish) = observed.arm(session);
                go.send(()).unwrap();
                cancelled.await.unwrap();
                set_mode(PermissionMode::FullAccess).await;
                finish.send(()).unwrap();
            };
            let stop = sessions.env.stop_with_admission(session, admission);
            tokio::join!(stop, raise).0.unwrap();
        })
    })
    .await
    .unwrap();
    assert!(sent.unwrap_err().message.contains("is being stopped"));
}

#[tokio::test]
async fn review4_unread_send_at_stop_is_definitely_refused() {
    let rig = Rig::new().await;
    let (_, outcome) = schedule_behind_closing_actor(&rig, false).await;
    let error = outcome.unwrap_err();
    assert!(error.not_sent, "{error:?}");
}

#[tokio::test]
async fn review4_exit_before_first_turn_is_definitely_refused() {
    let rig = Rig::new().await;
    let session = rig.live_session().await;
    rig.kernel.sessions.park(session).await.unwrap();
    rig.driver.exit_on_open.store(true, Ordering::Release);
    let error = rig
        .send_scheduled(session, TurnId::new())
        .await
        .unwrap_err();
    assert_eq!(error.message, "the harness exited during open");
    assert!(error.not_sent, "{error:?}");
}

#[tokio::test]
async fn review4_definite_refusal_survives_shutdown_between_verdict_and_receipt() {
    use fleet_core::scheduled::ScheduledState;

    let rig = Rig::new().await;
    let session = rig.live_session().await;
    let send = rig
        .kernel
        .scheduled
        .schedule(
            &RequestCtx::internal(),
            session,
            TurnInput::text("synthetic scheduled message"),
            fleet_protocol::request::SendOptions::default(),
            Timestamp(Timestamp::now().0 + 60_000),
            None,
        )
        .await
        .unwrap();
    let mut sending = send.clone();
    sending.state = ScheduledState::Sending;
    sending.turn = Some(TurnId::new());
    rig.kernel.deps.shutdown.cancel();
    rig.kernel
        .scheduled
        .finish_test_delivery(
            sending,
            ServiceError::unsupported("synthetic pre-dispatch refusal").not_sent(),
        )
        .await;
    let stored = rig.kernel.scheduled.get(send.id).await.unwrap();
    assert_eq!(stored.state, ScheduledState::Failed);
    assert_eq!(stored.error.unwrap().code, "unsupported");
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn review3_exit_proof_refreshes_after_the_owned_checkpoint_changes() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let id = row.id;
    let store = rig.env().store();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute_batch(
            "CREATE TRIGGER reject_exit BEFORE UPDATE OF process_exited ON session_history_pending
         BEGIN SELECT RAISE(ABORT, 'synthetic first proof write failure'); END;",
        )
        .unwrap();
    let (retrying, retry) = rig.env().checkpoint_retry_pause.arm(id);
    let owned = std::collections::HashSet::from([turn]);
    let (result, ()) = tokio::join!(
        timeout(
            WAIT,
            rig.kernel
                .sessions
                .env
                .record_dispatch_exit(id, &owned, None, false, Instant::now())
        ),
        async {
            timeout(WAIT, retrying).await.unwrap().unwrap();
            store
                .write(WriteCmd::ConfirmHistoryClosure(id, turn))
                .await
                .unwrap();
            sqlite.execute_batch("DROP TRIGGER reject_exit").unwrap();
            retry.send(()).unwrap();
        }
    );
    result
        .unwrap()
        .expect("a new revision of the same owned turn still takes exit proof");
    let checkpoint = store
        .read(move |conn| forks::pending_dispatch(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(checkpoint.native_closed && checkpoint.process_exited);
}

#[tokio::test]
async fn review3_parked_interruption_only_repair_publishes_the_committed_row() {
    let rig = Rig::new().await;
    let (mut row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let id = row.id;
    row.interrupted = Some(Box::new(fleet_core::model::Interruption {
        at: Timestamp::now(),
        cause: fleet_core::model::InterruptionCause::Crash,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }));
    rig.env()
        .store()
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(row),
            WriteCmd::SetRestartTurn {
                session: id,
                turn: Some(turn),
            },
            WriteCmd::BindDispatchInterruption(id, Some(turn)),
        ]))
        .await
        .unwrap();
    let mut events = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::event::SubscriptionFilter::default(), None)
        .unwrap();
    let result = rig.repair(&person(71), id, turn).await;
    assert!(!result.parked, "the source was already parked");
    let event = timeout(Duration::from_secs(2), events.next()).await;
    assert!(matches!(event, Ok(Some(crate::bus::Delivery::Event(event)))
        if matches!(event.body.as_ref(), EventBody::SessionUpserted(updated)
            if updated.id == id && updated.state == SessionState::Parked
                && updated.interrupted.as_ref().is_some_and(|marker| !marker.mid_turn))));
}

#[tokio::test]
async fn review2_parked_event_comes_from_the_commit_without_a_reader() {
    let rig = Arc::new(Rig::new().await);
    let (row, turn) = rig
        .checkpoint(
            SessionState::Failed {
                reason: "synthetic close".into(),
            },
            true,
            false,
            true,
        )
        .await;
    let session = row.id;
    let ctx = person(71);
    let challenge = rig.preview(&ctx, session).await;
    let mut events = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::event::SubscriptionFilter::default(), None)
        .unwrap();
    let (pause, (entered, resume)) = CommitPause::new(CommitStage::AfterClaim);
    *rig.env().repair_claim_pause.lock() = Some(pause);
    let confirmation = {
        let rig = Arc::clone(&rig);
        tokio::spawn(async move { rig.confirm(&ctx, challenge, session, turn).await })
    };
    timeout(WAIT, entered).await.unwrap().unwrap();
    let readers = hold_all_readers(rig.env().store()).await;
    resume.send(()).unwrap();
    let event = timeout(Duration::from_secs(2), events.next()).await;
    release_readers(readers).await;
    assert!(matches!(event, Ok(Some(crate::bus::Delivery::Event(event)))
        if matches!(event.body.as_ref(), EventBody::SessionUpserted(updated)
            if updated.id == session && updated.state == SessionState::Parked)));
    assert!(
        matches!(timeout(WAIT, confirmation).await.unwrap().unwrap().unwrap(), ResponseBody::DispatchRepaired(result) if result.parked)
    );
}

#[tokio::test]
async fn first_quiet_agreement_clears_only_repair_fence_and_fresh_fork_copies_nothing() {
    let rig = Rig::new().await;
    let ctx = person(71);
    for (agreement, prior_marker) in [(true, true), (false, false)] {
        let (row, turn) = rig
            .checkpoint(SessionState::Parked, true, prior_marker, false)
            .await;
        let session = row.id;
        let body = ItemBody::Message {
            role: Role::User,
            content: vec![ContentBlock::Text {
                text: "durable prompt".into(),
            }],
        };
        rig.env()
            .store()
            .write(WriteCmd::UpsertItem {
                session,
                item: Item {
                    created_at: None,
                    source: None,
                    id: ItemId::new(),
                    turn: None,
                    body: body.clone(),
                    order: None,
                    native_id: None,
                    parent: None,
                    hosted_message_id: None,
                },
            })
            .await
            .unwrap();
        if agreement {
            *rig.driver.proof.lock() = Some((session, vec![body]));
        }
        let outcome = rig.repair(&ctx, session, turn).await;
        assert_eq!(outcome.fenced, !agreement);
        assert_eq!(
            rig.env()
                .store()
                .read(move |conn| forks::history_pending(conn, session))
                .await
                .unwrap(),
            !agreement || prior_marker
        );
        assert_eq!(
            rig.kernel
                .sessions
                .fork(&ctx, session)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        if !agreement {
            let ResponseBody::Session(fork) = rig
                .kernel
                .handle(&ctx, RequestBody::ForkFreshHistory { id: session })
                .await
                .unwrap()
            else {
                panic!("expected fresh fork");
            };
            assert_ne!(fork.native, row.native);
            assert_eq!(fork.permission_mode, PermissionMode::Plan);
            let transcript = rig
                .env()
                .store()
                .read(move |conn| {
                    items::page(
                        conn,
                        fork.id,
                        &fleet_store::Page {
                            after: None,
                            limit: 16,
                        },
                    )
                })
                .await
                .unwrap();
            assert!(
                !transcript
                    .rows
                    .iter()
                    .any(|row| matches!(row.item.body, ItemBody::Message { .. }))
            );
            assert_eq!(rig.env().get_session(session).await.unwrap(), row);
        }
    }
}

#[tokio::test]
async fn quiet_agreement_during_repair_leaves_an_earlier_repair_fence_untouched() {
    let rig = Rig::new().await;
    let ctx = person(71);
    let (row, older) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let session = row.id;
    assert!(rig.repair(&ctx, session, older).await.fenced);
    let store = rig.env().store();
    let newer = TurnId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::BeginHistory(session, Some(newer)),
            WriteCmd::MarkDispatchBlocked(session, newer),
        ]))
        .await
        .unwrap();
    *rig.driver.proof.lock() = Some((session, Vec::new()));
    assert!(rig.repair(&ctx, session, newer).await.fenced);
    let fences = store
        .read(move |conn| dispatch_repair::fences(conn, session))
        .await
        .unwrap();
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].turn, older);
}

#[tokio::test]
async fn writer_rechecks_revision_and_only_recovers_permanent_unconfirmed_checkpoints() {
    let rig = Rig::new().await;
    let ctx = person(71);
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let request = RequestBody::PreviewDispatchRepair { session: row.id };
    assert_eq!(
        rig.kernel
            .handle(&ctx, request.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    rig.kernel.sessions.env.recover(Some(false)).await.unwrap();
    let preview = rig.kernel.handle(&ctx, request.clone()).await.unwrap_err();
    assert_eq!(preview.code, ErrorCode::Conflict);
    assert!(
        preview.message.contains(&turn.to_string()) && preview.message.contains("not yet eligible")
    );
    assert!(ctx.local_repair.as_ref().unwrap().preview.lock().is_none());
    rig.kernel.sessions.env.recover(None).await.unwrap();
    let challenge = rig.preview(&ctx, row.id).await;
    rig.env()
        .store()
        .write(WriteCmd::ConfirmHistoryClosure(row.id, turn))
        .await
        .unwrap();
    assert_eq!(
        rig.confirm(&ctx, challenge, row.id, turn)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.kernel.handle(&ctx, request).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    let (proved, proved_turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let challenge = rig.preview(&ctx, proved.id).await;
    let ended_at = Timestamp::now();
    rig.env()
        .store()
        .write(WriteCmd::UpsertTurn(TurnRecord {
            session: proved.id,
            turn: proved_turn,
            started_at: proved.created_at,
            ended_at: Some(ended_at),
            outcome: Some(fleet_core::event::TurnOutcome::Interrupted),
            token_usage: None,
            native_end: Some(NativeTurnEnd::Native {
                fork_point: None,
                conversation: None,
            }),
        }))
        .await
        .unwrap();
    assert_eq!(
        rig.confirm(&ctx, challenge, proved.id, proved_turn)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.kernel
            .handle(
                &ctx,
                RequestBody::PreviewDispatchRepair { session: proved.id }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let (new, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let first = person(72);
    let stale = rig.preview(&first, new.id).await;
    rig.env()
        .store()
        .write(WriteCmd::ConfirmHistoryStart(new.id, turn))
        .await
        .unwrap();
    assert_eq!(
        rig.confirm(&first, stale, new.id, turn)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let stale = rig.preview(&first, new.id).await;
    rig.repair(&ctx, new.id, turn).await;
    assert_eq!(
        rig.confirm(&first, stale, new.id, turn)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.env()
            .store()
            .write(WriteCmd::ConfirmHistoryExit(new.id, turn))
            .await
            .unwrap()
            .rows,
        0
    );
    assert!(
        rig.env()
            .repair_receipt(new.id)
            .await
            .unwrap()
            .unwrap()
            .fenced
    );
    let next_turn = TurnId::new();
    let store = rig.env().store();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::BeginHistory(new.id, Some(next_turn)),
            WriteCmd::MarkDispatchBlocked(new.id, next_turn),
        ]))
        .await
        .unwrap();
    for old_proof in [
        WriteCmd::ConfirmHistoryExit(new.id, turn),
        WriteCmd::ConfirmHistoryClosure(new.id, turn),
    ] {
        assert_eq!(store.write(old_proof).await.unwrap().rows, 0);
    }
    let id = new.id;
    assert_eq!(
        store
            .read(move |conn| dispatch_repair::candidate(conn, id, |_| false))
            .await
            .unwrap()
            .unwrap()
            .turn,
        next_turn
    );
    let (live, _) = rig.checkpoint(SessionState::Idle, true, false, false).await;
    assert_eq!(
        rig.kernel
            .handle(
                &ctx,
                RequestBody::PreviewDispatchRepair { session: live.id }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn orphan_recheck_settles_only_startup_revisions() {
    let rig = Rig::new().await;
    let (row, original) = rig
        .checkpoint(SessionState::Parked, false, true, false)
        .await;
    let id = row.id;
    let (other, advanced) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let other = other.id;
    rig.kernel.sessions.env.recover(Some(false)).await.unwrap();
    let store = rig.env().store();
    let new_turn = TurnId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::SettleHistory(id),
            WriteCmd::BeginHistory(id, None),
            WriteCmd::BeginHistory(id, Some(new_turn)),
            WriteCmd::ConfirmHistoryStart(other, advanced),
        ]))
        .await
        .unwrap();
    let snapshot = || {
        store.read(move |conn| {
            Ok((
                dispatch_repair::checkpoint_stamp(conn, id, None)?,
                dispatch_repair::checkpoint_stamp(conn, id, Some(new_turn))?,
                dispatch_repair::checkpoint_stamp(conn, other, Some(advanced))?,
            ))
        })
    };
    let unchanged = snapshot().await.unwrap();
    assert!(unchanged.0.is_some() && unchanged.1.is_some() && unchanged.2.is_some());
    rig.kernel
        .reconcile_leftover_owners(&fleet_proc::SweepReport::default())
        .await
        .unwrap();
    assert_eq!(snapshot().await.unwrap(), unchanged);
    assert!(
        store
            .read(move |conn| Ok(!forks::turn_checkpoint(conn, id, original)?))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn proved_closure_stays_ineligible_until_its_write_retries() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let id = row.id;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch(
        "CREATE TRIGGER reject_closure BEFORE UPDATE OF native_closed ON session_history_pending
         WHEN NEW.native_closed = 1 BEGIN SELECT RAISE(ABORT, 'synthetic proof write failure'); END;",
    ).unwrap();
    rig.kernel.sessions.env.note_history_closure(id, turn).await;
    let ctx = person(71);
    assert_eq!(
        rig.kernel
            .handle(&ctx, RequestBody::PreviewDispatchRepair { session: id })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    sqlite.execute_batch("DROP TRIGGER reject_closure").unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let checkpoint = rig
                .env()
                .store()
                .read(move |conn| forks::pending_dispatch(conn, id))
                .await
                .unwrap()
                .unwrap();
            if checkpoint.native_closed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        rig.kernel
            .handle(&ctx, RequestBody::PreviewDispatchRepair { session: id })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn settlement_deadline_includes_waiting_for_a_revision_reader() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let store = rig.env().store();
    let mut readers = Vec::new();
    for _ in 0..fleet_store::StoreConfig::default().read_pool_size {
        let (entered, leased) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let store = store.clone();
        readers.push((
            release,
            tokio::spawn(async move {
                store
                    .read(move |_| {
                        entered.send(()).unwrap();
                        held.recv_timeout(WAIT).unwrap();
                        Ok(())
                    })
                    .await
                    .unwrap();
            }),
        ));
        tokio::time::timeout(WAIT, leased).await.unwrap().unwrap();
    }
    let result = tokio::time::timeout(
        Duration::from_secs(6),
        crate::sessions::checkpoint::write_settlement(
            rig.env(),
            row.id,
            turn,
            false,
            WriteCmd::ConfirmHistoryClosure(row.id, turn),
        ),
    )
    .await;
    for (release, task) in readers {
        release.send(()).unwrap();
        task.await.unwrap();
    }
    assert!(
        matches!(result, Ok(Err(StoreError::Refused(_)))),
        "settlement exceeded its own deadline: {result:?}"
    );
}

#[tokio::test]
async fn only_teardown_failure_parks_and_no_matching_continuation_survives() {
    let rig = Rig::new().await;
    let ctx = person(71);
    let failed = SessionState::Failed {
        reason: "fixture failure".into(),
    };
    for (previous, teardown_only, prior_marker, expected) in [
        (failed.clone(), true, false, SessionState::Parked),
        (failed.clone(), true, true, failed.clone()),
        (failed.clone(), false, false, failed),
        (SessionState::Stopped, true, false, SessionState::Stopped),
    ] {
        let (row, turn) = rig
            .checkpoint(previous, true, prior_marker, teardown_only)
            .await;
        let session = row.id;
        rig.env()
            .store()
            .write(WriteCmd::SetRestartTurn {
                session,
                turn: Some(turn),
            })
            .await
            .unwrap();
        let receipt = rig.repair(&ctx, session, turn).await;
        assert_eq!(receipt.parked, expected == SessionState::Parked);
        let actual = rig.env().get_session(session).await.unwrap();
        assert_eq!(actual.state, expected);
        assert_eq!(actual.native, row.native);
        assert_eq!(actual.permission_mode, row.permission_mode);
        assert!(rig.env().index.live(session).is_none());
        assert!(
            rig.env()
                .store()
                .read(move |conn| sessions::restart_turn(conn, session))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            rig.kernel
                .sessions
                .detail(session)
                .await
                .unwrap()
                .dispatch_repair,
            Some(receipt)
        );
    }
    let (mut row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let session = row.id;
    let at = Timestamp::now();
    row.last_turn = Some(fleet_core::model::LastTurn::new(
        turn,
        at,
        &fleet_core::event::TurnOutcome::Interrupted,
    ));
    row.interrupted = Some(Box::new(fleet_core::model::Interruption {
        at,
        cause: fleet_core::model::InterruptionCause::Crash,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }));
    rig.env()
        .store()
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(row),
            WriteCmd::BindDispatchInterruption(session, Some(turn)),
        ]))
        .await
        .unwrap();
    rig.repair(&ctx, session, turn).await;
    assert!(
        !rig.env()
            .get_session(session)
            .await
            .unwrap()
            .interrupted
            .unwrap()
            .mid_turn
    );
}

#[tokio::test]
async fn gate230_repair_preserves_a_later_turns_interruption() {
    let rig = Rig::new().await;
    let (mut row, earlier) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let session = row.id;
    let later = TurnId::new();
    row.interrupted = Some(Box::new(fleet_core::model::Interruption {
        at: Timestamp::now(),
        cause: fleet_core::model::InterruptionCause::Shutdown,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }));
    let store = rig.env().store();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(row.clone()),
            WriteCmd::BeginHistory(session, Some(later)),
            WriteCmd::MarkDispatchBlocked(session, later),
            WriteCmd::BindDispatchInterruption(session, Some(later)),
            WriteCmd::SetRestartTurn {
                session,
                turn: Some(earlier),
            },
        ]))
        .await
        .unwrap();

    let person = person(71);
    rig.repair(&person, session, earlier).await;
    assert_eq!(
        rig.env().get_session(session).await.unwrap().interrupted,
        row.interrupted
    );
    assert!(
        store
            .read(move |conn| forks::turn_checkpoint(conn, session, later))
            .await
            .unwrap()
    );
    assert!(
        store
            .read(move |conn| sessions::restart_turn(conn, session))
            .await
            .unwrap()
            .is_none()
    );
    rig.repair(&person, session, later).await;
    assert!(
        !rig.env()
            .get_session(session)
            .await
            .unwrap()
            .interrupted
            .unwrap()
            .mid_turn
    );
}

#[tokio::test]
async fn gate230_two_crashes_rebind_interruption_to_the_later_turn() {
    let rig = Rig::new().await;
    let (mut running, earlier) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let session = running.id;
    let store = rig.env().store();
    running.state = SessionState::Running { turn: earlier };
    store.write(WriteCmd::UpsertSession(running)).await.unwrap();
    assert_eq!(rig.kernel.sessions.env.recover(None).await.unwrap(), 1);
    let first = rig.env().get_session(session).await.unwrap();
    let interruption = first.interrupted.clone().unwrap();
    assert_eq!(
        interruption.cause,
        fleet_core::model::InterruptionCause::Crash
    );
    assert!(interruption.mid_turn);
    assert!(
        store
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_dispatch_interruption
                     WHERE session_id = ?1 AND turn_id = ?2)",
                    [session.as_bytes(), earlier.as_bytes()],
                    |row| row.get::<_, bool>(0),
                )?)
            })
            .await
            .unwrap()
    );

    let later = TurnId::new();
    let mut running = first;
    running.state = SessionState::Running { turn: later };
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(running),
            WriteCmd::BeginHistory(session, Some(later)),
        ]))
        .await
        .unwrap();
    assert_eq!(rig.kernel.sessions.env.recover(None).await.unwrap(), 1);
    let recovered = rig.env().get_session(session).await.unwrap();
    assert_eq!(recovered.last_turn.unwrap().turn, later);
    assert_eq!(recovered.interrupted, Some(interruption.clone()));

    let person = person(71);
    rig.repair(&person, session, earlier).await;
    assert_eq!(
        rig.env().get_session(session).await.unwrap().interrupted,
        Some(interruption)
    );
    rig.repair(&person, session, later).await;
    assert!(
        !rig.env()
            .get_session(session)
            .await
            .unwrap()
            .interrupted
            .unwrap()
            .mid_turn
    );
}

#[tokio::test]
async fn repair_previews_the_oldest_eligible_turn_without_touching_other_evidence() {
    let rig = Rig::new().await;
    let ctx = person(71);
    let failed = SessionState::Failed {
        reason: "synthetic teardown".into(),
    };
    let (row, proved) = rig.checkpoint(failed.clone(), true, false, false).await;
    let session = row.id;
    let newer = TurnId::new();
    let oldest = TurnId::new();
    let store = rig.env().store();
    let process = HistoryProcess {
        pid: 42,
        start_time: 17,
    };
    let owner = HistoryMarkerOwner::Process(process);
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ConfirmHistoryExit(session, proved),
            WriteCmd::BeginHistory(session, Some(oldest)),
            WriteCmd::MarkDispatchBlocked(session, oldest),
            WriteCmd::SetDispatchFailure(session, Some(oldest)),
            WriteCmd::BeginHistory(session, Some(newer)),
            WriteCmd::MarkHistoryWriteFailed(session, Some(newer), HistoryWriteFailure::EndRecord),
            WriteCmd::MarkDispatchBlocked(session, newer),
            WriteCmd::BeginTurnlessHistory(session, owner),
            WriteCmd::MarkTurnlessHistoryWriteFailed(
                session,
                HistoryWriteFailure::Transcript,
                owner,
            ),
            WriteCmd::SetRestartTurn {
                session,
                turn: Some(newer),
            },
        ]))
        .await
        .unwrap();
    let other_evidence = move |conn: &rusqlite::Connection| {
        let mut stmt = conn.prepare(
            "SELECT hex(turn_id), hex(repair_generation), process_exited, write_failed, process_pid, hex(process_start_time)
            FROM session_history_pending WHERE session_id = ?1 AND (turn_id IS NULL OR turn_id <> ?2)
            ORDER BY rowid",
        )?;
        Ok(stmt
            .query_map([session.as_bytes(), oldest.as_bytes()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, u32>(3)?,
                    row.get::<_, Option<u32>>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    };
    let before = store.read(other_evidence).await.unwrap();
    assert_eq!(before.len(), 3);
    let receipt = rig.repair(&ctx, session, oldest).await;
    assert_eq!(receipt.turn, oldest);
    assert!(!receipt.parked);
    assert!(receipt.fenced);
    assert_eq!(rig.env().get_session(session).await.unwrap().state, failed);
    assert_eq!(
        store
            .read(move |conn| sessions::restart_turn(conn, session))
            .await
            .unwrap(),
        Some(newer)
    );
    let replay = store
        .write(WriteCmd::MarkHistoryWriteFailed(
            session,
            Some(oldest),
            HistoryWriteFailure::Transcript,
        ))
        .await
        .unwrap();
    assert_eq!(replay.rows, 0);
    assert_eq!(
        store
            .write(WriteCmd::SettleCleanHistory(session, oldest))
            .await
            .unwrap()
            .rows,
        0
    );
    assert_eq!(store.read(other_evidence).await.unwrap(), before);
    assert!(
        !store
            .read(move |conn| forks::turn_checkpoint(conn, session, oldest))
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .read(move |conn| dispatch_repair::candidate(conn, session, |_| false))
            .await
            .unwrap()
            .unwrap()
            .turn,
        newer
    );
    assert_eq!(
        rig.kernel
            .handle(&ctx, RequestBody::ForkFreshHistory { id: session })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn every_repair_surface_requires_verified_local_person() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    for (caller, kind, verified_socket) in [
        (Caller::Internal, ClientKind::Cli, true),
        (
            Caller::Unverified {
                conflicting_session_evidence: false,
            },
            ClientKind::Cli,
            true,
        ),
        (
            Caller::Remote(RemoteCaller { controller: None }),
            ClientKind::Cli,
            true,
        ),
        (
            Caller::Session(SessionCaller {
                session: Some(row.id),
                harness: None,
                evidence: Evidence::Credential,
            }),
            ClientKind::Cli,
            true,
        ),
        (Caller::Person, ClientKind::McpHttp, true),
        (Caller::Person, ClientKind::Cli, false),
    ] {
        let mut ctx = person(71);
        ctx.caller = caller;
        ctx.client.kind = kind;
        if !verified_socket {
            ctx.local_repair = None;
        }
        for body in [
            RequestBody::PreviewDispatchRepair { session: row.id },
            RequestBody::RepairDispatch {
                challenge: RequestId::new(),
                session: row.id.to_string(),
                turn: turn.to_string(),
            },
            RequestBody::GetDispatchRepairOutcome {
                session: SessionId::new(),
                turn,
                attempt: RequestId::new(),
            },
            RequestBody::ForkFreshHistory { id: row.id },
        ] {
            assert_eq!(
                rig.kernel.handle(&ctx, body).await.unwrap_err().code,
                ErrorCode::Unauthorized
            );
        }
    }
    assert!(rig.env().repair_receipt(row.id).await.unwrap().is_none());
}

#[tokio::test]
async fn typed_confirmation_is_exact_connection_bound_and_single_use() {
    let rig = Rig::new().await;
    let ctx = person(71);
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let challenge = rig.preview(&ctx, row.id).await;
    assert_eq!(
        rig.confirm(&person(71), challenge, row.id, turn)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let wrong = RequestBody::RepairDispatch {
        challenge,
        session: row.id.to_string(),
        turn: TurnId::new().to_string(),
    };
    assert_eq!(
        rig.kernel.handle(&ctx, wrong).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    let challenge = rig.preview(&ctx, row.id).await;
    let wrong = RequestBody::RepairDispatch {
        challenge,
        session: format!("{} ", row.id),
        turn: turn.to_string(),
    };
    assert_eq!(
        rig.kernel.handle(&ctx, wrong).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.confirm(&ctx, challenge, row.id, turn)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let challenge = rig.preview(&ctx, row.id).await;
    assert!(matches!(
        rig.confirm(&ctx, challenge, row.id, turn).await.unwrap(),
        ResponseBody::DispatchRepaired(_)
    ));
    assert_eq!(
        rig.confirm(&ctx, challenge, row.id, turn)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn audit_binds_writer_result_to_verified_principal_in_same_transaction() {
    let rig = Rig::new().await;
    let mut ctx = person(731);
    ctx.client.name = "untrusted label".into();
    let (row, turn) = rig
        .checkpoint(SessionState::Stopped, true, false, false)
        .await;
    let session = row.id;
    let result = rig.repair(&ctx, session, turn).await;
    let audit = rig
        .env()
        .store()
        .read(move |conn| {
            assert!(forks::pending_dispatch(conn, session)?.is_none());
            assert!(dispatch_repair::fenced(conn, session)?);
            Ok(conn.query_row(
                "SELECT local_uid, repaired_ms, prior_state, prior_native_started, parked
             FROM session_dispatch_repairs WHERE session_id = ?1 AND turn_id = ?2",
                [session.as_bytes(), turn.as_bytes()],
                |row| {
                    Ok((
                        row.get::<_, u32>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, bool>(3)?,
                        row.get::<_, bool>(4)?,
                    ))
                },
            )?)
        })
        .await
        .unwrap();
    assert_eq!(
        audit,
        (731, result.at.as_millis(), "stopped".into(), false, false)
    );
    let store = rig.env().store();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::BeginHistory(session, Some(turn)),
            WriteCmd::MarkDispatchBlocked(session, turn),
        ]))
        .await
        .unwrap();
    let before = store
        .read(move |conn| {
            Ok((
                dispatch_repair::candidate(conn, session, |_| false)?.unwrap(),
                dispatch_repair::fences(conn, session)?,
            ))
        })
        .await
        .unwrap();
    let challenge = rig.preview(&ctx, session).await;
    assert!(rig.confirm(&ctx, challenge, session, turn).await.is_err());
    let after = store
        .read(move |conn| {
            Ok((
                dispatch_repair::candidate(conn, session, |_| false)?.unwrap(),
                dispatch_repair::fences(conn, session)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(before, after);
}

#[tokio::test]
async fn history_read_timeout_releases_hold_and_ignores_late_results() {
    let rig = Arc::new(Rig::new().await);
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let session = row.id;
    let (entered, reading) = oneshot::channel();
    let (late, proof) = oneshot::channel();
    *rig.driver.pending.lock() = Some(PendingProof { entered, proof });
    let repair = {
        let rig = Arc::clone(&rig);
        tokio::spawn(async move { rig.repair(&person(71), session, turn).await })
    };
    timeout(WAIT, reading).await.unwrap().unwrap();
    assert!(rig.env().source_uses.repair(session).await.is_err());
    assert!(timeout(WAIT, repair).await.unwrap().unwrap().fenced);
    assert!(late.send(Vec::new()).is_err());
    drop(rig.env().source_uses.repair(session).await.unwrap());
}

#[tokio::test]
async fn writer_timeout_releases_hold_and_rejects_late_commit() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let session = row.id;
    assert!(rig.repair(&person(71), session, turn).await.fenced);
    let store = rig.env().store();
    let revision = store
        .read(move |conn| dispatch_repair::fences(conn, session))
        .await
        .unwrap()[0];
    let deadline = Instant::now() + Duration::from_millis(500);
    let fence = Arc::new(CommitFence::new(deadline));
    let (pause, (entered, resume)) = CommitPause::new(CommitStage::BeforeClaim);
    fence.set_pause(pause);
    let env = Arc::clone(&rig.kernel.sessions.env);
    let writer = tokio::spawn(async move {
        let hold = env.source_uses.repair(session).await.unwrap();
        assert!(hold.arm_repair_commit(&fence));
        bounded_write(
            env.store().write_fork(
                WriteCmd::ClearDispatchRepairFence(revision),
                Arc::clone(&fence),
                None,
            ),
            fence,
            deadline,
        )
        .await
    });
    timeout(WAIT, entered).await.unwrap().unwrap();
    assert!(timeout(WAIT, writer).await.unwrap().unwrap().is_err());
    drop(rig.env().source_uses.repair(session).await.unwrap());
    resume.send(()).unwrap();
    store.write(WriteCmd::Batch(Vec::new())).await.unwrap();
    assert_eq!(
        store
            .read(move |conn| dispatch_repair::fences(conn, session))
            .await
            .unwrap(),
        [revision]
    );
}

#[tokio::test]
async fn fallback_admits_only_the_original_live_promotion() {
    let rig = Rig::new().await;
    let (row, _) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let id = row.id;
    let turn = TurnId::new();
    let promotion = RequestId::new();
    let admitted = Arc::new(());
    let continuation = Arc::downgrade(&admitted);
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    sqlite.execute_batch(
        "CREATE TRIGGER reject_first_promotion BEFORE INSERT ON session_history_pending
         WHEN NEW.write_failed = 0 BEGIN SELECT RAISE(ABORT, 'synthetic initial write failure'); END;",
    ).unwrap();
    assert!(
        rig.env()
            .write_promotion(id, turn, promotion, continuation.clone(), false)
            .await
            .is_err()
    );
    sqlite
        .execute_batch("DROP TRIGGER reject_first_promotion")
        .unwrap();
    rig.env()
        .write_promotion(id, turn, promotion, continuation.clone(), true)
        .await
        .unwrap();
    assert!(matches!(
        rig.env()
            .write_promotion(id, turn, RequestId::new(), continuation.clone(), true)
            .await,
        Err(StoreError::GuardRefused)
    ));
    let failure = rig
        .env()
        .store()
        .read(move |conn| {
            Ok(conn.query_row(
        "SELECT write_failed FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2",
        rusqlite::params![id.as_uuid(), turn.as_uuid()], |row| row.get::<_, i64>(0))?)
        })
        .await
        .unwrap();
    assert_eq!(failure, HistoryWriteFailure::Checkpoint as i64);
    let stale = TurnId::new();
    drop(admitted);
    assert!(matches!(
        rig.env()
            .write_promotion(id, stale, promotion, continuation, true)
            .await,
        Err(StoreError::GuardRefused)
    ));
    assert!(
        !rig.env()
            .store()
            .read(move |conn| forks::turn_checkpoint(conn, id, stale))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn stale_dispatch_writes_cannot_change_a_live_revision_or_retired_row() {
    let rig = Rig::new().await;
    let ctx = person(71);
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, true, false)
        .await;
    let id = row.id;
    let store = rig.env().store();
    let command = rig
        .env()
        .guard_dispatch_write(
            id,
            turn,
            true,
            WriteCmd::Batch(vec![
                WriteCmd::MarkHistoryWriteFailed(id, Some(turn), HistoryWriteFailure::Transcript),
                WriteCmd::SettleHistory(id),
            ]),
        )
        .await
        .unwrap();
    store
        .write(WriteCmd::ConfirmHistoryStart(id, turn))
        .await
        .unwrap();
    assert!(matches!(
        store.write(command.clone()).await,
        Err(StoreError::GuardRefused)
    ));
    let settlement = rig
        .env()
        .guard_dispatch_write(id, turn, true, WriteCmd::SettleCleanHistory(id, turn))
        .await
        .unwrap();
    rig.repair(&ctx, id, turn).await;
    assert!(matches!(
        store.write(command).await,
        Err(StoreError::GuardRefused)
    ));
    assert!(matches!(
        store.write(settlement).await,
        Err(StoreError::GuardRefused)
    ));
    assert!(matches!(
        store.write(WriteCmd::RecordAcceptedTurn(id, turn)).await,
        Err(StoreError::GuardRefused)
    ));
    assert!(
        store
            .read(
                move |conn| Ok(dispatch_repair::checkpoint_stamp(conn, id, None)?.is_some()
                    && !forks::turn_checkpoint(conn, id, turn)?
                    && fleet_store::turns::get(conn, id, turn)?.is_none())
            )
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn last_repair_parks_in_either_order_but_not_after_a_new_failure() {
    let rig = Rig::new().await;
    let ctx = person(71);
    for (cause_first, superseded) in [(true, false), (false, false), (true, true)] {
        let failed = SessionState::Failed {
            reason: "teardown".into(),
        };
        let (mut row, older) = rig
            .checkpoint(failed.clone(), true, false, cause_first)
            .await;
        let id = row.id;
        let newer = TurnId::new();
        let store = rig.env().store();
        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::BeginHistory(id, Some(newer)),
                WriteCmd::MarkDispatchBlocked(id, newer),
            ]))
            .await
            .unwrap();
        if !cause_first {
            store
                .write(WriteCmd::SetDispatchFailure(id, Some(newer)))
                .await
                .unwrap();
        }
        assert!(!rig.repair(&ctx, id, older).await.parked);
        assert_eq!(rig.env().get_session(id).await.unwrap().state, failed);
        if superseded {
            row.state = SessionState::Failed {
                reason: "unrelated".into(),
            };
            store.write(WriteCmd::UpsertSession(row)).await.unwrap();
        }
        assert_eq!(rig.repair(&ctx, id, newer).await.parked, !superseded);
    }
}

#[tokio::test]
async fn repairing_an_unbound_checkpoint_reports_without_borrowing_the_current_binding() {
    let rig = Rig::new().await;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let id = row.id;
    let path = Paths::new(rig.home.path().join("fleet")).db;
    rusqlite::Connection::open(path).unwrap().execute(
        "UPDATE session_history_pending SET native_harness = NULL, native_id = NULL WHERE session_id = ?1 AND turn_id = ?2",
        rusqlite::params![id.as_uuid(), turn.as_uuid()],
    ).unwrap();
    let store = rig.env().store();
    store
        .write(WriteCmd::MarkDispatchBlocked(id, turn))
        .await
        .unwrap();
    rig.repair(&person(71), id, turn).await;
    let native = row.native.id.unwrap();
    let evidence = store
        .read(move |conn| {
            Ok((
                forks::unconfirmed_dispatch(conn, id)?,
                forks::unconfirmed_in_conversation(conn, id, &row.harness, &native)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(evidence, (Some(turn), false));
}

#[tokio::test]
async fn restart_exit_proof_applies_only_to_the_observed_unowned_marker() {
    let rig = Rig::new().await;
    let (row, _) = rig
        .checkpoint(SessionState::Parked, false, true, false)
        .await;
    let id = row.id;
    let store = rig.env().store();
    let marker = || async {
        store
            .read(move |conn| dispatch_repair::checkpoint_stamp(conn, id, None))
            .await
            .unwrap()
            .unwrap()
    };
    let original = marker().await;
    let targets = store
        .read(move |conn| dispatch_repair::restart_proof_targets(conn, id))
        .await
        .unwrap();
    assert!(targets.contains(&original));
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::SettleHistory(id),
            WriteCmd::BeginHistory(id, None),
        ]))
        .await
        .unwrap();
    let replacement = marker().await;
    assert_ne!(original, replacement);
    assert_eq!(
        store
            .write(WriteCmd::ConfirmRestartHistoryExit(
                original,
                RequestId::new()
            ))
            .await
            .unwrap()
            .rows,
        0
    );
    assert_eq!(
        store
            .write(WriteCmd::ConfirmRestartHistoryExit(
                replacement,
                RequestId::new()
            ))
            .await
            .unwrap()
            .rows,
        1
    );
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::SettleHistory(id),
            WriteCmd::BeginTurnlessHistory(
                id,
                HistoryMarkerOwner::Process(HistoryProcess {
                    pid: 42,
                    start_time: 17,
                }),
            ),
        ]))
        .await
        .unwrap();
    let owned = marker().await;
    let targets = store
        .read(move |conn| dispatch_repair::restart_proof_targets(conn, id))
        .await
        .unwrap();
    assert!(!targets.contains(&owned));
    assert_eq!(
        store
            .write(WriteCmd::ConfirmRestartHistoryExit(owned, RequestId::new()))
            .await
            .unwrap()
            .rows,
        0
    );
}

#[tokio::test]
async fn disconnect_arbitrates_the_claim_without_replaying_after_a_lost_reply() {
    let rig = Arc::new(Rig::new().await);
    for stage in [CommitStage::BeforeClaim, CommitStage::AfterClaim] {
        let ctx = person(71);
        let (row, turn) = rig
            .checkpoint(SessionState::Parked, true, false, false)
            .await;
        let session = row.id;
        let ResponseBody::DispatchRepairPreview {
            challenge, attempt, ..
        } = rig
            .kernel
            .handle(&ctx, RequestBody::PreviewDispatchRepair { session })
            .await
            .unwrap()
        else {
            panic!("missing preview")
        };
        let request = RequestBody::GetDispatchRepairOutcome {
            session,
            turn,
            attempt,
        };
        let reader = person(71);
        let (pause, (entered, resume)) = CommitPause::new(stage);
        *rig.env().repair_claim_pause.lock() = Some(pause);
        let repair = {
            let rig = Arc::clone(&rig);
            let ctx = ctx.clone();
            tokio::spawn(async move { rig.confirm(&ctx, challenge, session, turn).await })
        };
        timeout(WAIT, entered).await.unwrap().unwrap();
        assert!(matches!(
            rig.kernel.handle(&reader, request.clone()).await.unwrap(),
            ResponseBody::DispatchRepairOutcome(DispatchRepairOutcome::Pending)
        ));
        ctx.local_repair.as_ref().unwrap().disconnect(&ctx.cancel);
        resume.send(()).unwrap();
        let result = timeout(WAIT, repair).await.unwrap().unwrap();
        if matches!(stage, CommitStage::BeforeClaim) {
            assert!(result.is_err());
            assert!(matches!(
                rig.kernel.handle(&reader, request.clone()).await.unwrap(),
                ResponseBody::DispatchRepairOutcome(DispatchRepairOutcome::NotCommitted)
            ));
        } else {
            assert!(result.is_ok());
            assert!(matches!(rig.kernel.handle(&reader, request).await.unwrap(),
                ResponseBody::DispatchRepairOutcome(DispatchRepairOutcome::Committed(receipt)) if receipt.turn == turn));
        }
    }
}

#[tokio::test]
async fn deleted_source_retains_receipt_but_absence_without_receipt_is_unavailable() {
    let rig = Rig::new().await;
    let ctx = person(71);
    let reader = person(71);
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, true, false, false)
        .await;
    let session = row.id;
    let ResponseBody::DispatchRepairPreview {
        challenge, attempt, ..
    } = rig
        .kernel
        .handle(&ctx, RequestBody::PreviewDispatchRepair { session })
        .await
        .unwrap()
    else {
        panic!("missing preview")
    };
    rig.confirm(&ctx, challenge, session, turn).await.unwrap();
    rig.env()
        .store()
        .write(WriteCmd::DeleteSession(session))
        .await
        .unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    assert!(
        dispatch_repair::exact_receipt(&sqlite, session, turn, attempt, 71)
            .unwrap()
            .is_some()
    );
    assert!(
        matches!(rig.kernel.handle(&reader, RequestBody::GetDispatchRepairOutcome { session, turn, attempt }).await.unwrap(),
        ResponseBody::DispatchRepairOutcome(DispatchRepairOutcome::Committed(receipt)) if receipt.turn == turn)
    );
    assert_eq!(
        rig.kernel
            .handle(
                &reader,
                RequestBody::GetDispatchRepairOutcome {
                    session,
                    turn,
                    attempt: RequestId::new()
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unavailable
    );
}

// The exit proof leaves a turnless row of another owner as it is.
#[tokio::test]
async fn exit_proof_keeps_a_turnless_row_of_another_owner() {
    let rig = Rig::new().await;
    let env = &rig.kernel.sessions.env;
    let process = |pid| {
        HistoryMarkerOwner::Process(HistoryProcess {
            pid,
            start_time: 11,
        })
    };
    let mut rows = Vec::new();
    for (stored, proven, close) in [(Some(7), true, 8), (Some(9), false, 9), (None, false, 8)] {
        let (row, turn) = rig
            .checkpoint(SessionState::Parked, false, false, false)
            .await;
        let id = row.id;
        let mut writes = vec![match stored {
            Some(pid) => WriteCmd::MarkTurnlessHistoryWriteFailed(
                id,
                HistoryWriteFailure::Transcript,
                process(pid),
            ),
            None => WriteCmd::MarkHistoryWriteFailed(id, None, HistoryWriteFailure::Transcript),
        }];
        if proven {
            writes.push(WriteCmd::ConfirmTurnlessHistoryExit {
                session: id,
                owner: stored.map(process),
                required: true,
            });
        }
        env.store().write(WriteCmd::Batch(writes)).await.unwrap();
        env.source_uses
            .unresolved(id, None, HistoryWriteFailure::Transcript, Some(process(8)));
        let owned = std::collections::HashSet::from([turn]);
        let closed = timeout(
            WAIT,
            env.record_dispatch_exit(id, &owned, Some(process(close)), true, Instant::now()),
        )
        .await
        .unwrap();
        let read = env.store().read(move |conn| {
            Ok(conn.query_row(
                "SELECT process_exited, process_pid FROM session_history_pending \
                 WHERE session_id = ?1 AND turn_id IS NULL",
                [id.as_bytes()],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, Option<u32>>(1)?)),
            )?)
        });
        let sent = env.source_uses.dispatch(id, true, false).is_ok();
        rows.push((closed.is_ok(), sent, read.await.unwrap()));
    }
    assert_eq!(
        rows,
        [
            (false, true, (true, Some(7))),
            (true, true, (true, Some(9))),
            (false, true, (false, None)),
        ]
    );
}

/// A proven turnless row, then a marker failure of another owner.
async fn proven_marker_after_another_owner(refused_proof: bool) {
    let rig = Rig::new().await;
    let env = &rig.kernel.sessions.env;
    let process = |pid| {
        HistoryMarkerOwner::Process(HistoryProcess {
            pid,
            start_time: 11,
        })
    };
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let id = row.id;
    env.store()
        .write(WriteCmd::Batch(vec![
            WriteCmd::MarkTurnlessHistoryWriteFailed(
                id,
                HistoryWriteFailure::Transcript,
                process(7),
            ),
            WriteCmd::ConfirmTurnlessHistoryExit {
                session: id,
                owner: Some(process(7)),
                required: true,
            },
        ]))
        .await
        .unwrap();
    let read = || {
        env.store().read(move |conn| {
            let row = conn.query_row(
                "SELECT marker_open, process_pid, process_start_time, process_exited, \
                 write_failed, transcript_complete FROM session_history_pending \
                 WHERE session_id = ?1 AND turn_id IS NULL",
                [id.as_bytes()],
                |row| {
                    Ok((
                        row.get::<_, Option<[u8; 16]>>(0)?,
                        row.get::<_, Option<u32>>(1)?,
                        row.get::<_, Option<[u8; 8]>>(2)?,
                        row.get::<_, bool>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, bool>(5)?,
                    ))
                },
            )?;
            Ok((row, forks::handoff_transcript_gap(conn, id)?))
        })
    };
    let before = read().await.unwrap();
    assert_eq!(before.1, Some(None));
    if refused_proof {
        env.source_uses
            .unresolved(id, None, HistoryWriteFailure::Transcript, Some(process(8)));
        let owned = std::collections::HashSet::from([turn]);
        let closed = timeout(
            WAIT,
            env.record_dispatch_exit(id, &owned, Some(process(8)), true, Instant::now()),
        )
        .await
        .unwrap();
        assert!(closed.is_err());
    }
    timeout(
        WAIT,
        env.mark_history_write_failed_with_owner(
            id,
            None,
            HistoryWriteFailure::Transcript,
            Some(process(8)),
        ),
    )
    .await
    .unwrap();
    assert_eq!(read().await.unwrap(), before);
}

// The replay after a refused exit proof keeps a proven row of another owner.
#[tokio::test]
async fn marker_replay_keeps_a_proven_row_of_another_owner() {
    proven_marker_after_another_owner(true).await;
}

// A marker failure of another owner keeps a proven row and its transcript gap.
#[tokio::test]
async fn marker_failure_keeps_a_proven_row_of_another_owner() {
    proven_marker_after_another_owner(false).await;
}

// A close without a marker owner writes no marker row and keeps its record in memory.
#[tokio::test]
async fn exit_proof_without_an_owner_keeps_the_marker_in_memory() {
    let rig = Rig::new().await;
    let env = &rig.kernel.sessions.env;
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    env.source_uses
        .unresolved(row.id, None, HistoryWriteFailure::Transcript, None);
    let owned = std::collections::HashSet::from([turn]);
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(row.id, &owned, None, true, Instant::now()),
    )
    .await
    .unwrap();
    let sent = env.source_uses.dispatch(row.id, true, false).is_ok();
    let kept = env
        .source_uses
        .unresolved_writes(row.id)
        .iter()
        .any(|(turn, _)| turn.is_none());
    assert_eq!((closed.is_ok(), sent, kept), (false, true, true));
}

// The exit proof retries a failed marker proof after the store recovers.
#[tokio::test]
async fn exit_proof_retries_a_marker_after_the_store_recovers() {
    let rig = Rig::new().await;
    let env = &rig.kernel.sessions.env;
    let owner = HistoryMarkerOwner::Process(HistoryProcess {
        pid: 8,
        start_time: 11,
    });
    let (row, turn) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    let id = row.id;
    env.store()
        .write(WriteCmd::MarkTurnlessHistoryWriteFailed(
            id,
            HistoryWriteFailure::Transcript,
            owner,
        ))
        .await
        .unwrap();
    let _claim = env.claim(id).unwrap();
    let sqlite = reject_marker_proof(&rig, TRANSIENT);
    let owned = std::collections::HashSet::from([turn]);
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &owned, Some(owner), true, Instant::now()),
    )
    .await
    .unwrap();
    sqlite
        .execute_batch("DROP TRIGGER reject_marker_proof")
        .unwrap();
    let sent = env.source_uses.dispatch(id, true, false).is_ok();
    let proven = timeout(WAIT, async {
        loop {
            let read = env
                .store()
                .read(move |conn| {
                    Ok(conn.query_row(
                        "SELECT process_exited, process_pid FROM session_history_pending \
                         WHERE session_id = ?1 AND turn_id IS NULL",
                        [id.as_bytes()],
                        |row| Ok((row.get::<_, bool>(0)?, row.get::<_, Option<u32>>(1)?)),
                    )?)
                })
                .await
                .unwrap();
            if read.0 {
                return read;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let turn_proof = env
        .store()
        .read(move |conn| {
            Ok(forks::pending_dispatch(conn, id)?
                .map(|pending| (pending.turn, pending.process_exited)))
        })
        .await
        .unwrap();
    assert_eq!(
        (closed.is_ok(), sent, proven.ok(), turn_proof),
        (false, true, Some((true, Some(8))), Some((turn, true)))
    );
}

// A marker proof retry stops when the session has a new index slot.
#[tokio::test]
async fn marker_proof_retry_stops_at_a_new_session_slot() {
    let (rig, id, owner) = marker_proof_rig(8).await;
    let env = &rig.kernel.sessions.env;
    drop(env.claim(id).unwrap());
    let sqlite = reject_marker_proof(&rig, TRANSIENT);
    let no_turns = std::collections::HashSet::new();
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &no_turns, Some(owner), true, Instant::now()),
    )
    .await
    .unwrap();
    let claimed = env.index.try_claim(id, false).is_ok();
    sqlite
        .execute_batch("DROP TRIGGER reject_marker_proof")
        .unwrap();
    let proven = marker_proven_within(env, id, Duration::from_secs(2)).await;
    assert_eq!((closed.is_ok(), claimed, proven), (false, true, false));
}

// A marker proof retry keeps the session slot it started with.
#[tokio::test]
async fn marker_proof_retry_keeps_its_own_session_slot() {
    let (rig, id, owner) = marker_proof_rig(8).await;
    let env = &rig.kernel.sessions.env;
    let claimed = env.index.try_claim(id, false).is_ok();
    let sqlite = reject_marker_proof(&rig, TRANSIENT);
    let no_turns = std::collections::HashSet::new();
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &no_turns, Some(owner), true, Instant::now()),
    )
    .await
    .unwrap();
    sqlite
        .execute_batch("DROP TRIGGER reject_marker_proof")
        .unwrap();
    let proven = marker_proven_within(env, id, WAIT).await;
    assert_eq!((claimed, closed.is_ok(), proven), (true, false, true));
}

// A marker proof retry stops after a claim and release of the session slot.
#[tokio::test]
async fn marker_proof_retry_stops_after_a_released_claim() {
    let (rig, id, owner) = marker_proof_rig(8).await;
    let env = &rig.kernel.sessions.env;
    drop(env.claim(id).unwrap());
    let sqlite = reject_marker_proof(&rig, TRANSIENT);
    let no_turns = std::collections::HashSet::new();
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &no_turns, Some(owner), true, Instant::now()),
    )
    .await
    .unwrap();
    let generation = env.index.try_claim(id, false).unwrap();
    env.index.release_opening(id, &generation);
    sqlite
        .execute_batch("DROP TRIGGER reject_marker_proof")
        .unwrap();
    let released = env.index.get(id).is_none();
    let proven = marker_proven_within(env, id, Duration::from_secs(2)).await;
    assert_eq!((closed.is_ok(), released, proven), (false, true, false));
}

// A marker proof that fails with a lasting store error starts no retry.
#[tokio::test]
async fn marker_proof_with_a_lasting_store_error_starts_no_retry() {
    let (rig, id, owner) = marker_proof_rig(8).await;
    let env = &rig.kernel.sessions.env;
    let _claim = env.claim(id).unwrap();
    let sqlite = reject_marker_proof(&rig, "RAISE(ABORT, 'synthetic proof write failure')");
    let no_turns = std::collections::HashSet::new();
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &no_turns, Some(owner), true, Instant::now()),
    )
    .await
    .unwrap();
    sqlite
        .execute_batch("DROP TRIGGER reject_marker_proof")
        .unwrap();
    let proven = marker_proven_within(env, id, Duration::from_secs(2)).await;
    assert_eq!((closed.is_ok(), proven), (false, false));
}

// A close that began after the budget still makes one inline marker proof try.
#[tokio::test]
async fn marker_proof_after_the_budget_still_makes_one_try() {
    let (rig, id, owner) = marker_proof_rig(8).await;
    let env = &rig.kernel.sessions.env;
    let began = Instant::now() - Duration::from_secs(20);
    let no_turns = std::collections::HashSet::new();
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &no_turns, Some(owner), true, began),
    )
    .await
    .unwrap();
    let proven = marker_proven_within(env, id, Duration::from_secs(1)).await;
    assert_eq!((closed.is_ok(), proven), (true, true));
}

// A marker proof retry that starts without a session claim writes nothing.
#[tokio::test]
async fn marker_proof_retry_without_a_claim_writes_nothing() {
    let (rig, id, owner) = marker_proof_rig(8).await;
    let env = &rig.kernel.sessions.env;
    let sqlite = reject_marker_proof(&rig, TRANSIENT);
    let no_turns = std::collections::HashSet::new();
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &no_turns, Some(owner), true, Instant::now()),
    )
    .await
    .unwrap();
    sqlite
        .execute_batch("DROP TRIGGER reject_marker_proof")
        .unwrap();
    let unclaimed = env.index.claims(id).is_none();
    let proven = marker_proven_within(env, id, Duration::from_secs(2)).await;
    assert_eq!((closed.is_ok(), unclaimed, proven), (false, true, false));
}

// Only SQLite, full-disk and commit errors are transient for an exit proof write.
#[test]
fn exit_proof_transient_store_errors() {
    use fleet_store::StoreError;
    let text = || String::from("synthetic");
    let errors = [
        StoreError::Sqlite(rusqlite::Error::InvalidQuery),
        StoreError::DiskFull(text()),
        StoreError::CommitFailed(text()),
        StoreError::Full,
        StoreError::Io(std::io::Error::other("synthetic")),
        StoreError::Closed,
        StoreError::Refused(text()),
        StoreError::Constraint(text()),
        StoreError::NotFound(text()),
        StoreError::Serde(text()),
        StoreError::SchemaTooOld,
    ];
    let transient = errors
        .iter()
        .map(crate::sessions::checkpoint::transient_store_error)
        .collect::<Vec<_>>();
    assert_eq!(
        transient,
        [
            true, true, true, false, false, false, false, false, false, false, false
        ]
    );
}

// Checked once: up to two inline marker proof tries below the budget, one at or after it.
#[test]
fn marker_inline_tries_follow_the_close_budget() {
    let tries = [0, 19_999, 20_000, 20_001, 40_000]
        .map(|ms| crate::sessions::checkpoint::marker_inline_tries(Duration::from_millis(ms)));
    assert_eq!(tries, [2, 2, 1, 1, 1]);
}

// A trigger error that the store reports as a plain SQLite error.
const TRANSIENT: &str = "json('synthetic proof write failure')";

// Fails each turnless marker proof write with the SQL expression `raise`.
fn reject_marker_proof(rig: &Rig, raise: &str) -> rusqlite::Connection {
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite
        .execute_batch(&format!(
            "CREATE TRIGGER reject_marker_proof BEFORE UPDATE OF process_exited \
             ON session_history_pending WHEN OLD.turn_id IS NULL BEGIN SELECT {raise}; END;"
        ))
        .unwrap();
    sqlite
}

// A refused marker proof starts no retry.
#[tokio::test]
async fn refused_marker_proof_starts_no_retry() {
    let (rig, id, _) = marker_proof_rig(7).await;
    let env = &rig.kernel.sessions.env;
    let _claim = env.claim(id).unwrap();
    let owner = HistoryMarkerOwner::Process(HistoryProcess {
        pid: 8,
        start_time: 11,
    });
    let no_turns = std::collections::HashSet::new();
    let closed = timeout(
        WAIT,
        env.record_dispatch_exit(id, &no_turns, Some(owner), true, Instant::now()),
    )
    .await
    .unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path().join("fleet")).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    let matched = sqlite
        .execute(
            "UPDATE session_history_pending SET process_pid = 8 \
             WHERE session_id = ?1 AND turn_id IS NULL",
            [id.as_bytes()],
        )
        .unwrap();
    let proven = marker_proven_within(env, id, Duration::from_secs(2)).await;
    assert_eq!((closed.is_ok(), matched, proven), (false, 1, false));
}

#[tokio::test]
async fn refused_explicit_steer_drops_input_copies_before_reply() {
    use fleet_core::attachment::paths::PreparedAttachment as Copy;
    let (rig, mut input) = (Rig::new().await, TurnInput::text("steer"));
    let id = rig.live_session().await;
    let home = rig.home.path().canonicalize().unwrap();
    let dir = home.join("attachments").join(id.to_string());
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("note.txt");
    std::fs::write(&path, b"hi").unwrap();
    let file = Arc::new(std::fs::File::open(&path).unwrap());
    let (hold, weak) = (Arc::clone(&file), Arc::downgrade(&file));
    input
        .meta
        .add_copy(Copy::bind(&home, id, &path, file).unwrap());
    drop(hold);
    assert!(weak.upgrade().is_some());
    let sess = &rig.kernel.sessions;
    let res = sess.steer_explicit_guarded(id, input, Provenance::Human, None);
    let err = res.await.unwrap_err();
    assert!(err.code == ErrorCode::Conflict && err.not_sent && weak.upgrade().is_none());
}

// A parked session with an unproven turnless row of process `pid`.
async fn marker_proof_rig(pid: u32) -> (Rig, SessionId, HistoryMarkerOwner) {
    let rig = Rig::new().await;
    let owner = HistoryMarkerOwner::Process(HistoryProcess {
        pid,
        start_time: 11,
    });
    let (row, _) = rig
        .checkpoint(SessionState::Parked, false, false, false)
        .await;
    rig.env()
        .store()
        .write(WriteCmd::MarkTurnlessHistoryWriteFailed(
            row.id,
            HistoryWriteFailure::Transcript,
            owner,
        ))
        .await
        .unwrap();
    (rig, row.id, owner)
}

// Whether the turnless row of `id` becomes proven within `bound`.
async fn marker_proven_within(env: &Env, id: SessionId, bound: Duration) -> bool {
    timeout(bound, async {
        loop {
            let proven: bool = env
                .store()
                .read(move |conn| {
                    Ok(conn.query_row(
                        "SELECT process_exited FROM session_history_pending \
                         WHERE session_id = ?1 AND turn_id IS NULL",
                        [id.as_bytes()],
                        |row| row.get(0),
                    )?)
                })
                .await
                .unwrap();
            if proven {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .is_ok()
}
