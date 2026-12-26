//! A turn that did not complete, and an error notice, are kept where they
//! happened, so a reader who was not watching live (a later `transcript`, a
//! reopened session, a restarted daemon) still sees how the session ended up.
//!
//! Turns are scripted with the fake harness's `!fail`, `!interrupt` and
//! `!notice` lines. Every wait is for the event the test needs (the turn
//! ended), never for a state that is also true before it (`Idle`).

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::event::{
    EventKind, Item, ItemBody, Notice, Role, Severity, TurnInput, TurnOutcome,
};
use fleet_core::model::{
    HarnessKind, HarnessRef, InterruptionCause, LastTurn, NativeRef, PermissionMode, ProjectSource,
    Session, SessionState, UsageLimitKind, UsageLimitStop,
};
use fleet_core::scheduled::{ScheduledBy, ScheduledSend, ScheduledState};
use fleet_core::{SessionId, Timestamp, TurnId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, SendOptions, StopScope};
use fleet_protocol::{RequestBody, ResponseBody};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

struct Rig {
    kernel: Arc<Kernel>,
    home: TempDir,
    cwd: TempDir,
}

async fn open_kernel(home: &Path) -> Arc<Kernel> {
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::default()));
    open_kernel_with(home, drivers).await
}

async fn open_kernel_with(home: &Path, drivers: DriverRegistry) -> Arc<Kernel> {
    let limits = Limits {
        idle_park_after: Duration::from_hours(1),
        ..Limits::default()
    };
    let config = DaemonConfig {
        limits: limits.into(),
        ..DaemonConfig::default()
    };
    fleet_daemon::test_support::open(Paths::new(home), config, drivers, Supervisor::new())
        .await
        .expect("kernel opens")
}

impl Rig {
    async fn new() -> Self {
        let home = TempDir::new().unwrap();
        let kernel = open_kernel(home.path()).await;
        Self::around(home, kernel)
    }

    fn around(home: TempDir, kernel: Arc<Kernel>) -> Self {
        Self {
            kernel,
            home,
            cwd: TempDir::new().unwrap(),
        }
    }

    /// Shuts the daemon down and starts another one on the same data root.
    async fn restart(&mut self) {
        self.kernel.shutdown().await;
        self.kernel = open_kernel(self.home.path()).await;
    }

    async fn create(&self) -> Session {
        self.create_agent(None).await
    }

    async fn create_agent(&self, agent: Option<&str>) -> Session {
        self.try_create_agent(agent).await.expect("create")
    }

    async fn try_create_agent(&self, agent: Option<&str>) -> fleet_daemon::ServiceResult<Session> {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), self.create_request(agent))
            .await
    }

    fn create_request(&self, agent: Option<&str>) -> CreateSession {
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
        }
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    /// Sends `text` and waits for the turn to end, returning how it ended.
    async fn run_turn(&self, session: SessionId, text: &str) -> TurnOutcome {
        let mut sub = self.subscribe();
        let turn = self
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), session, TurnInput::text(text))
            .await
            .expect("send");
        let deadline = Instant::now() + WAIT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let delivery = tokio::time::timeout(left, sub.next())
                .await
                .expect("timed out waiting for the turn to end")
                .expect("bus closed");
            if let Delivery::Event(e) = delivery
                && let EventBody::Session { event, .. } = &*e.body
                && event.session == session
                && let EventKind::TurnEnded {
                    turn: ended,
                    outcome,
                    ..
                } = &event.kind
                && *ended == turn
            {
                return outcome.clone();
            }
        }
    }

    async fn transcript(&self, id: SessionId) -> Vec<Item> {
        self.kernel
            .sessions
            .transcript(
                id,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("transcript")
            .items
    }

    async fn row(&self, id: SessionId) -> Session {
        self.kernel.sessions.get(id).await.expect("get")
    }

    async fn detail(&self, id: SessionId) -> fleet_protocol::response::SessionDetail {
        match self
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::GetSessionDetail { id },
            )
            .await
            .unwrap()
        {
            ResponseBody::SessionDetail(detail) => *detail,
            other => panic!("unexpected {other:?}"),
        }
    }

    async fn pending_usage_retry(&self, id: SessionId) -> ScheduledSend {
        tokio::time::timeout(WAIT, async {
            loop {
                let page = self
                    .kernel
                    .scheduled
                    .list(
                        Some(id),
                        vec![ScheduledState::Pending],
                        PageRequest::default(),
                    )
                    .await
                    .unwrap();
                if let Some(retry) = page
                    .items
                    .into_iter()
                    .find(|send| matches!(send.created_by, ScheduledBy::UsageLimit { .. }))
                {
                    return retry;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("usage retry pending")
    }
}

/// The turn-end and notice rows of a transcript, in order.
fn outcome_rows(items: &[Item]) -> Vec<&ItemBody> {
    items
        .iter()
        .map(|i| &i.body)
        .filter(|b| matches!(b, ItemBody::TurnEnd(_) | ItemBody::Notice(_)))
        .collect()
}

fn failed(message: &str) -> TurnOutcome {
    TurnOutcome::Failed {
        message: message.to_owned(),
        retryable: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_turn_stays_in_the_transcript_and_on_the_row_across_a_restart() {
    let mut rig = Rig::new().await;
    let session = rig.create().await;
    assert_eq!(rig.row(session.id).await.last_turn, None);

    // The case from the field: an error notice, then the turn fails with the
    // same words.
    let reason = "workspace routing discovery unauthorized (401)";
    let outcome = rig
        .run_turn(
            session.id,
            &format!("do it\n!notice error error {reason}\n!fail {reason}"),
        )
        .await;
    assert_eq!(outcome, failed(reason));

    for round in ["live", "after a restart"] {
        let items = rig.transcript(session.id).await;
        // One row, not a notice and a turn end saying the same: the failure
        // took the notice's item over.
        assert_eq!(
            outcome_rows(&items),
            [&ItemBody::TurnEnd(failed(reason))],
            "{round}"
        );
        let last = items
            .iter()
            .rev()
            .find(|i| !matches!(i.body, ItemBody::SessionState { .. }))
            .unwrap();
        assert!(
            matches!(last.body, ItemBody::TurnEnd(_)),
            "{round}: the row sits where the turn ended: {last:?}"
        );
        assert!(last.turn.is_some() && last.order.is_some(), "{round}");
        assert!(
            matches!(
                &items
                    .iter()
                    .find(|i| matches!(
                        i.body,
                        ItemBody::Message {
                            role: Role::User,
                            ..
                        }
                    ))
                    .unwrap()
                    .body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            ),
            "{round}"
        );

        let row = rig.row(session.id).await;
        // A restart parks the session; its last turn is still the failure.
        let state = if round == "live" {
            SessionState::Idle
        } else {
            SessionState::Parked
        };
        assert_eq!(row.state, state, "{round}");
        let last = row.last_turn.expect("the row says how the turn ended");
        assert_eq!(last.outcome, failed(reason), "{round}");
        assert_eq!(Some(last.turn), last_item_turn(&items), "{round}");
        if round == "live" {
            rig.restart().await;
        }
    }

    // A later success clears the failure from the row; the old row stays.
    let outcome = rig.run_turn(session.id, "try again").await;
    assert_eq!(outcome, TurnOutcome::Completed);
    let row = rig.row(session.id).await;
    assert_eq!(
        row.last_turn.map(|l| l.outcome),
        Some(TurnOutcome::Completed)
    );
    assert_eq!(
        outcome_rows(&rig.transcript(session.id).await),
        [&ItemBody::TurnEnd(failed(reason))],
        "a completed turn writes no row"
    );
}

fn last_item_turn(items: &[Item]) -> Option<TurnId> {
    items.iter().rev().find_map(|i| i.turn)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_usage_stop_is_durable_even_when_automatic_retry_is_off() {
    let mut rig = Rig::new().await;
    rig.kernel.deps.usage_resume.set(Some(false)).await.unwrap();
    let session = rig.create().await.id;
    let resets_at = Timestamp::now().as_millis() / 1000 + 3600;
    assert_eq!(
        rig.run_turn(session, &format!("!limit 100 {resets_at}\n!fail limit"))
            .await,
        failed("limit")
    );
    let stored = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, session))
        .await
        .unwrap()
        .unwrap();
    let stop = stored
        .interrupted
        .expect("usage stop is committed at turn end");
    assert_eq!(stop.cause, InterruptionCause::UsageLimit);
    assert!(stop.mid_turn);
    assert_eq!(
        stop.limit,
        Some(UsageLimitStop {
            resets_at: Some(resets_at),
            kind: UsageLimitKind::Unknown,
            endpoint: None,
            short_retry: false,
        })
    );

    rig.restart().await;
    assert_eq!(rig.row(session).await.interrupted, Some(stop));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accepted_steer_cancels_the_pending_usage_retry() {
    let rig = Rig::new().await;
    let session = rig.create_agent(Some("fake:steer=1")).await.id;
    let ctx = RequestCtx::internal();
    assert_eq!(
        rig.run_turn(session, "!limit 100\n!fail limit").await,
        failed("limit")
    );
    let retry = rig.pending_usage_retry(session).await;
    let stop = rig.row(session).await.interrupted.expect("usage stop");
    let steer = || RequestBody::Steer {
        session,
        input: TurnInput::text("continue"),
        source_label: None,
    };
    assert!(rig.kernel.handle(&ctx, steer()).await.is_err());
    assert_eq!(rig.row(session).await.interrupted, Some(stop));
    assert_eq!(
        rig.kernel.scheduled.get(retry.id).await.unwrap().state,
        ScheduledState::Pending
    );

    let turn = rig
        .kernel
        .sessions
        .send_turn(&ctx, session, TurnInput::text("!wait"))
        .await
        .unwrap();
    assert!(matches!(
        rig.kernel.handle(&ctx, steer()).await.unwrap(),
        ResponseBody::Ok
    ));
    crate::wait::turn_ended(&rig.kernel, session, turn).await;
    assert!(rig.row(session).await.interrupted.is_none());
    let cancelled = rig.kernel.scheduled.get(retry.id).await.unwrap();
    assert_eq!(cancelled.state, ScheduledState::Cancelled);
    assert_eq!(cancelled.error.unwrap().code, "superseded");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_schedule_keeps_the_usage_stop_and_tree_stop_clears_it() {
    let rig = Rig::new().await;
    let root = rig.create().await.id;
    let ctx = RequestCtx::internal();
    let child = rig
        .kernel
        .sessions
        .create_child(&ctx, root, rig.create_request(None))
        .await
        .unwrap()
        .id;
    for id in [root, child] {
        assert_eq!(
            rig.run_turn(id, "!limit 100\n!fail limit").await,
            failed("limit")
        );
    }
    let root_retry = rig.pending_usage_retry(root).await;
    let child_retry = rig.pending_usage_retry(child).await;
    let stop = rig.row(root).await.interrupted.expect("usage stop");
    let response = rig
        .kernel
        .handle(
            &ctx,
            RequestBody::ScheduleSend {
                session: root,
                input: TurnInput::text("continue later"),
                options: SendOptions::default(),
                due_at: Timestamp(Timestamp::now().as_millis() + 60_000),
                every_s: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(response, ResponseBody::ScheduledSend(_)));
    assert_eq!(rig.row(root).await.interrupted, Some(stop));
    assert_eq!(
        rig.kernel.scheduled.get(root_retry.id).await.unwrap().state,
        ScheduledState::Cancelled
    );

    rig.kernel
        .handle(
            &ctx,
            RequestBody::StopSession {
                id: root,
                scope: StopScope::Tree,
            },
        )
        .await
        .unwrap();
    assert!(rig.row(root).await.interrupted.is_none());
    assert!(rig.row(child).await.interrupted.is_none());
    let cancelled = rig.kernel.scheduled.get(child_retry.id).await.unwrap();
    assert_eq!(cancelled.state, ScheduledState::Cancelled);
    assert_eq!(cancelled.error.unwrap().code, "superseded");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_a_worktree_clears_a_cold_sessions_usage_stop_and_retry() {
    let rig = Rig::new().await;
    let source = rig.cwd.path().canonicalize().unwrap();
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["commit", "-q", "--allow-empty", "-m", "initial"][..],
    ] {
        let output = Command::new("git")
            .current_dir(&source)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .args([
                "-c",
                "user.name=Fleet Test",
                "-c",
                "user.email=fleet@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let ctx = RequestCtx::internal();
    let project = rig
        .kernel
        .projects
        .add(&ctx, None, ProjectSource::Local { path: source }, None)
        .await
        .unwrap();
    let worktree = rig
        .kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await
        .unwrap()
        .worktree
        .id;
    let mut request = rig.create_request(None);
    request.cwd = None;
    request.worktree = Some(worktree);
    let session = rig.kernel.sessions.create(&ctx, request).await.unwrap().id;
    assert_eq!(
        rig.run_turn(session, "!limit 100\n!fail limit").await,
        failed("limit")
    );
    let retry = rig.pending_usage_retry(session).await;
    rig.kernel.sessions.park(session).await.unwrap();
    assert!(rig.row(session).await.interrupted.is_some());

    rig.kernel
        .handle(
            &ctx,
            RequestBody::RemoveWorktree {
                id: worktree,
                force: false,
            },
        )
        .await
        .unwrap();

    assert!(rig.row(session).await.interrupted.is_none());
    let cancelled = rig.kernel.scheduled.get(retry.id).await.unwrap();
    assert_eq!(cancelled.state, ScheduledState::Cancelled);
    assert_eq!(cancelled.error.unwrap().code, "superseded");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_turn_is_kept_too() {
    let mut rig = Rig::new().await;
    let session = rig.create().await;
    let outcome = rig.run_turn(session.id, "start\n!interrupt").await;
    assert_eq!(outcome, TurnOutcome::Interrupted);
    rig.restart().await;
    let items = rig.transcript(session.id).await;
    assert_eq!(
        outcome_rows(&items),
        [&ItemBody::TurnEnd(TurnOutcome::Interrupted)]
    );
    let last = rig.row(session.id).await.last_turn.unwrap();
    assert_eq!(last.outcome, TurnOutcome::Interrupted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_notice_in_a_turn_that_goes_on_is_kept_where_it_happened() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    let outcome = rig
        .run_turn(
            session.id,
            "go\n!notice error rate_limited slow down\n!notice error rate_limited slow down\n!notice warning heads_up careful\n!notice info fyi ok",
        )
        .await;
    assert_eq!(outcome, TurnOutcome::Completed);
    let items = rig.transcript(session.id).await;
    // Only errors are kept, a repeat of the one just kept is not kept again,
    // and a completed turn adds no turn-end row.
    assert_eq!(
        outcome_rows(&items),
        [&ItemBody::Notice(Notice {
            severity: Severity::Error,
            code: "rate_limited".into(),
            message: "slow down".into(),
            limit: None,
            compaction: None,
        })]
    );
    let kept = items
        .iter()
        .find(|i| matches!(i.body, ItemBody::Notice(_)))
        .unwrap();
    assert!(kept.turn.is_some(), "it belongs to the turn that raised it");
    let row = rig.row(session.id).await;
    assert_eq!(
        row.last_turn.map(|l| l.outcome),
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_with_other_words_than_the_notice_keeps_both_rows() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    let outcome = rig
        .run_turn(
            session.id,
            "go\n!notice error auth_status expired\n!fail-retry gave up",
        )
        .await;
    assert_eq!(
        outcome,
        TurnOutcome::Failed {
            message: "gave up".into(),
            retryable: true
        }
    );
    let items = rig.transcript(session.id).await;
    let rows = outcome_rows(&items);
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(matches!(rows[0], ItemBody::Notice(n) if n.message == "expired"));
    assert!(matches!(
        rows[1],
        ItemBody::TurnEnd(TurnOutcome::Failed {
            retryable: true,
            ..
        })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_failure_message_is_clipped_on_the_row_and_in_the_transcript() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    let message = "x".repeat(fleet_core::event::MAX_OUTCOME_CHARS * 3);
    rig.run_turn(session.id, &format!("go\n!fail {message}"))
        .await;
    let row = rig.row(session.id).await;
    let Some(LastTurn {
        outcome: TurnOutcome::Failed { message: kept, .. },
        ..
    }) = row.last_turn
    else {
        panic!("the row should say the turn failed");
    };
    assert!(
        kept.chars().count() <= fleet_core::event::MAX_OUTCOME_CHARS + 1,
        "{}",
        kept.len()
    );
    assert!(kept.ends_with('…'));
    let items = rig.transcript(session.id).await;
    assert!(matches!(
        &outcome_rows(&items)[0],
        ItemBody::TurnEnd(TurnOutcome::Failed { message, .. }) if *message == kept
    ));
}

/// The turn's user message lives in the store only: the prompt's own write
/// names the turn (`turns.user_item`), and the row carries no copy that a
/// turn end, an exit, a recovery or a fork would have to rebuild.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_turn_names_its_prompt_in_the_store_and_items_carry_their_time() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    rig.run_turn(session.id, "hello").await;
    let row = rig.row(session.id).await;
    let ended = row.last_turn.expect("the row says a turn ended");
    let items = rig.transcript(session.id).await;
    let user = items
        .iter()
        .find(|item| {
            item.turn == Some(ended.turn)
                && matches!(
                    &item.body,
                    ItemBody::Message {
                        role: Role::User,
                        ..
                    }
                )
        })
        .expect("the turn has a user message");
    let (id, turn) = (session.id, ended.turn);
    let named = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::user_item(conn, id, turn))
        .await
        .unwrap();
    // The host turn id a remote controller names the turn by, still there
    // after the turn ended.
    assert_eq!(named, Some(user.id));
    // A remote controller reads it with the session detail (the store is
    // the one source; the row carries no copy).
    assert_eq!(
        rig.detail(session.id).await.last_turn_user_item,
        Some(user.id)
    );
    // Items written by this build know when they first appeared.
    assert!(
        items.iter().all(|item| item.created_at.is_some()),
        "{items:?}"
    );
}

/// A remote controller names a running turn too: while the turn runs, the
/// session detail reports its prompt's stored item as the running turn's,
/// and once it ended, as the last turn's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_detail_names_the_running_turn_by_its_stored_prompt() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    // `!wait` keeps the turn running until a steer or an interrupt.
    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("hold the turn\n!wait"),
        )
        .await
        .expect("send");
    let start = Instant::now();
    let running = loop {
        let detail = rig.detail(session.id).await;
        if detail.running_turn_user_item.is_some() {
            break detail;
        }
        assert!(
            start.elapsed() < WAIT,
            "the running turn was never named: {:?}",
            detail.session.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(running.session.state, SessionState::Running { turn });
    let id = session.id;
    let named = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::user_item(conn, id, turn))
        .await
        .unwrap();
    assert!(named.is_some());
    assert_eq!(running.running_turn_user_item, named);
    // No turn ended yet.
    assert_eq!(running.last_turn_user_item, None);

    rig.kernel.sessions.interrupt(session.id).await.unwrap();
    // The actor names the ended turn in `last_turn` before its state leaves
    // `Running`, so wait for a detail whose own row has left it.
    let start = Instant::now();
    let ended = loop {
        let detail = rig.detail(session.id).await;
        if !matches!(
            detail.session.state,
            SessionState::Running { .. } | SessionState::AwaitingApproval { .. }
        ) {
            break detail;
        }
        assert!(start.elapsed() < WAIT, "the turn never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(ended.session.last_turn.map(|last| last.turn), Some(turn));
    assert_eq!(ended.running_turn_user_item, None);
    assert_eq!(ended.last_turn_user_item, named);
    rig.kernel.shutdown().await;
}

/// A malformed stored user item costs only that optional id: the session
/// detail still answers, with every other field, and without the id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_malformed_stored_user_item_omits_only_that_id() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    rig.run_turn(session.id, "hello").await;
    let before = rig.detail(session.id).await;
    assert!(before.last_turn_user_item.is_some());
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    for literal in ["x'010203'", "7", "'not an id'", "CAST(x'ff' AS TEXT)"] {
        let changed = db
            .execute(
                &format!("UPDATE turns SET user_item = {literal} WHERE session_id = ?1"),
                rusqlite::params![session.id.as_bytes()],
            )
            .unwrap();
        assert_eq!(changed, 1);
        let after = rig
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::GetSessionDetail { id: session.id },
            )
            .await
            .unwrap_or_else(|error| panic!("Session detail failed for {literal}: {error:?}"));
        let ResponseBody::SessionDetail(after) = after else {
            panic!("unexpected {after:?}");
        };
        assert_eq!(after.last_turn_user_item, None);
        assert_eq!(after.running_turn_user_item, None);
        assert_eq!(after.session.id, session.id);
        assert_eq!(after.session.last_turn, before.session.last_turn);
    }
    rig.kernel.shutdown().await;
}

/// A failed prompt write names nothing: the naming is part of the prompt's
/// own transaction, so it rolls back with it, and the item goes through the
/// normal history write path without a separate naming branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_turn_whose_prompt_was_not_stored_is_not_named() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_items BEFORE INSERT ON items \
         BEGIN SELECT RAISE(FAIL, 'reject item'); END;",
    )
    .unwrap();
    rig.run_turn(session.id, "this prompt is never stored")
        .await;
    db.execute_batch("DROP TRIGGER reject_items;").unwrap();
    let ended = rig
        .row(session.id)
        .await
        .last_turn
        .expect("the turn ended")
        .turn;
    let id = session.id;
    let named = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::user_item(conn, id, ended))
        .await
        .unwrap();
    assert_eq!(
        named, None,
        "the turn names an item the store does not hold"
    );
    assert_eq!(rig.detail(session.id).await.last_turn_user_item, None);
    rig.kernel.shutdown().await;
}

/// A session row as a daemon that died left it: `Running` a turn.
fn dead_in(cwd: &Path, turn: TurnId, last_turn: Option<LastTurn>) -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        speed: fleet_core::SessionSpeed::Normal,
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: None,
        worktree_id: None,
        cwd: cwd.to_owned(),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "left behind".into(),
        state: SessionState::Running { turn },
        native: NativeRef {
            id: Some("fake-old".into()),
            extra: serde_json::Value::Null,
        },
        created_at: Timestamp::now(),
        last_active_at: Timestamp::now(),
        tab_order: 0,
        background: Vec::new(),
        hidden: false,
        last_turn,
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

async fn seed_shutdown_row(home: &Path, row: Session) {
    fleet_store::Store::open(Paths::new(home).db, fleet_store::StoreConfig::default())
        .unwrap()
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
}

/// Writes `row` and its turn records into the store of a data root no daemon
/// holds, then starts a daemon on it (which recovers the row).
async fn recover(row: Session, records: Vec<fleet_store::TurnRecord>) -> Rig {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    std::fs::create_dir_all(home.path()).unwrap();
    let store = fleet_store::Store::open(
        Paths::new(home.path()).db,
        fleet_store::StoreConfig::default(),
    )
    .unwrap();
    store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    for record in records {
        store
            .write(fleet_store::WriteCmd::UpsertTurn(record))
            .await
            .unwrap();
    }
    store.close().await.unwrap();
    Rig {
        kernel: open_kernel(home.path()).await,
        home,
        cwd,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_of_a_turn_the_daemon_died_in_leaves_the_failure_visible() {
    let prior = LastTurn::new(TurnId::new(), Timestamp(2), &TurnOutcome::Completed);
    let turn = TurnId::new();
    let mut row = dead_in(Path::new("/tmp"), turn, Some(prior.clone()));
    // The dead actor had counted two open questions.
    row.open_questions = 2;
    let id = row.id;
    let record = fleet_store::TurnRecord {
        native_end: None,
        token_usage: None,
        session: id,
        turn,
        started_at: Timestamp::now(),
        ended_at: None,
        outcome: None,
    };
    let rig = recover(
        row,
        vec![
            fleet_store::TurnRecord {
                native_end: Some(fleet_store::NativeTurnEnd::Native {
                    conversation: None,
                    fork_point: Some("prior-native-turn".to_owned()),
                }),
                token_usage: None,
                session: id,
                turn: prior.turn,
                started_at: Timestamp(1),
                ended_at: Some(prior.ended_at),
                outcome: Some(prior.outcome.clone()),
            },
            record,
        ],
    )
    .await;
    let restarted = TurnOutcome::Failed {
        message: "daemon restarted".into(),
        retryable: true,
    };
    let items = rig.transcript(id).await;
    assert_eq!(
        outcome_rows(&items),
        [&ItemBody::TurnEnd(restarted.clone())]
    );
    assert_eq!(items[0].turn, Some(turn));
    assert!(
        matches!(items.last().map(|i| &i.body), Some(ItemBody::SessionState {
        previous: Some(SessionState::Running { turn: old }), state: SessionState::Parked, ..
    }) if *old == turn)
    );
    let row = rig.row(id).await;
    assert_eq!(row.state, SessionState::Parked);
    // The questions died with the actor that held them.
    assert_eq!(row.open_questions, 0);
    let visible = row.last_turn.unwrap();
    assert_eq!((visible.turn, visible.outcome), (turn, restarted.clone()));
    assert_eq!(
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::last_native_end(conn, id))
            .await
            .unwrap(),
        Some(prior.clone()),
    );

    // The usage page gives each turn its stored outcome: none for an open
    // turn, and none for a completion that only Fleet observed.
    let (open, local, legacy) = (TurnId::new(), TurnId::new(), TurnId::new());
    let open_record = fleet_store::TurnRecord {
        native_end: None,
        token_usage: None,
        session: id,
        turn: open,
        started_at: Timestamp(6),
        ended_at: None,
        outcome: None,
    };
    let local_record = fleet_store::TurnRecord {
        native_end: Some(fleet_store::NativeTurnEnd::Local),
        turn: local,
        ended_at: Some(Timestamp(7)),
        outcome: Some(TurnOutcome::Completed),
        ..open_record.clone()
    };
    let mut legacy_record = local_record.clone();
    legacy_record.turn = legacy;
    legacy_record.native_end = None;
    for record in [open_record, local_record, legacy_record] {
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertTurn(record))
            .await
            .unwrap();
    }
    let usage = rig
        .kernel
        .sessions
        .usage(id, PageRequest::default())
        .await
        .unwrap();
    assert_eq!(usage.turns.items.len(), 5);
    for (turn, expected) in [
        (prior.turn, Some(prior.outcome)),
        (visible.turn, Some(restarted)),
        (open, None),
        (local, None),
        (legacy, None),
    ] {
        let row = usage.turns.items.iter().find(|row| row.turn == turn);
        assert_eq!(row.unwrap().outcome, expected, "{turn}");
    }
}

/// The turn's end and the row's state change are separate writes: a crash
/// between them leaves the turn ended in the store and the row still `Running`
/// it, with an older outcome (or none). Recovery takes the turn's own record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_takes_the_outcome_of_a_turn_that_ended_before_the_row_was_written() {
    assert_recovers_ended_outcome(Some(fleet_store::NativeTurnEnd::Native {
        fork_point: None,
        conversation: None,
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_restores_a_legacy_ended_outcome_without_a_native_boundary() {
    assert_recovers_ended_outcome(None).await;
}

async fn assert_recovers_ended_outcome(native_end: Option<fleet_store::NativeTurnEnd>) {
    let earlier = LastTurn::new(TurnId::new(), Timestamp(1), &failed("an older failure"));
    for stale in [None, Some(earlier)] {
        let turn = TurnId::new();
        let row = dead_in(Path::new("/tmp"), turn, stale.clone());
        let id = row.id;
        let ended = Timestamp(5_000);
        let record = fleet_store::TurnRecord {
            native_end: native_end.clone(),
            token_usage: None,
            session: id,
            turn,
            started_at: Timestamp(4_000),
            ended_at: Some(ended),
            outcome: Some(TurnOutcome::Interrupted),
        };
        let rig = recover(row, vec![record]).await;
        let last = rig.row(id).await.last_turn.expect("last turn");
        assert_eq!(
            (last.turn, last.ended_at, last.outcome),
            (turn, ended, TurnOutcome::Interrupted),
            "stale: {stale:?}"
        );
        // The turn did end: recovery does not write a second ending for it.
        assert_eq!(
            outcome_rows(&rig.transcript(id).await).len(),
            0,
            "no second ending"
        );
        if native_end.is_none() {
            assert!(
                rig.kernel
                    .deps
                    .store
                    .read(move |conn| fleet_store::turns::last_native_end(conn, id))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }
}

/// A turn that has been accepted has no last turn: the row stays `Idle` until
/// the harness announces the turn, and the outcome of the turn before would be
/// taken for this one's by whoever just sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accepted_turn_clears_the_last_turn_until_it_ends() {
    let rig = Rig::new().await;
    // A turn that takes about 1.6 s once the prompt is long enough to fill its
    // chunks, so it is still running when the row is read.
    let session = rig
        .create_agent(Some("fake:chunks=8,interval_ms=200"))
        .await;
    assert_eq!(
        rig.run_turn(session.id, "go\n!fail first").await,
        failed("first")
    );
    assert!(rig.row(session.id).await.last_turn.is_some());

    let mut sub = rig.subscribe();
    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("again, with a prompt long enough to fill all the chunks"),
        )
        .await
        .expect("send");
    // Cleared by the time `send_turn` has answered, before the harness has
    // announced the turn (the row is still `Idle` or has just become `Running`).
    assert_eq!(rig.row(session.id).await.last_turn, None);
    // ...and it comes back with the turn's own end.
    let deadline = Instant::now() + WAIT;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let delivery = tokio::time::timeout(left, sub.next())
            .await
            .expect("timed out waiting for the turn to end")
            .expect("bus closed");
        if let Delivery::Event(e) = delivery
            && let EventBody::Session { event, .. } = &*e.body
            && matches!(&event.kind, EventKind::TurnEnded { turn: t, .. } if *t == turn)
        {
            break;
        }
    }
    let last = rig.row(session.id).await.last_turn.expect("the turn's end");
    assert_eq!((last.turn, last.outcome), (turn, TurnOutcome::Completed));
}

/// A harness that ends its first turn failed and refuses every later one.
struct RefusingDriver {
    /// When set, end without `TurnStarted` and wait for the test to observe it.
    no_start: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait::async_trait]
impl fleet_harness::HarnessDriver for RefusingDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, _agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_core::Capabilities {
            resume: self.no_start.is_some(),
            ..fleet_core::Capabilities::default()
        }
    }

    async fn open(
        &self,
        spec: fleet_harness::SessionSpec,
        sink: fleet_harness::EventSink,
    ) -> Result<Arc<dyn fleet_harness::HarnessSession>, fleet_harness::HarnessError> {
        Ok(Arc::new(RefusingSession {
            no_start: self.no_start.clone(),
            native: spec.resume.unwrap_or_default(),
            sink,
            turns: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }))
    }
}

#[derive(Debug)]
struct RefusingSession {
    no_start: Option<Arc<tokio::sync::Notify>>,
    native: NativeRef,
    sink: fleet_harness::EventSink,
    turns: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl fleet_harness::HarnessSession for RefusingSession {
    fn native_ref(&self) -> NativeRef {
        self.native.clone()
    }

    async fn start_turn(
        &self,
        turn: TurnId,
        _input: TurnInput,
    ) -> Result<(), fleet_harness::HarnessError> {
        if self.turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
            return Err(fleet_harness::HarnessError::Unavailable("refused".into()));
        }
        if let Some(gate) = &self.no_start {
            let _ = self
                .sink
                .emit(EventKind::TurnEnded {
                    turn,
                    outcome: failed("first"),
                    usage: None,
                })
                .await;
            gate.notified().await;
            return Ok(());
        }
        let sink = self.sink.clone();
        tokio::spawn(async move {
            let _ = sink
                .emit(EventKind::TurnStarted {
                    turn,
                    provenance: fleet_core::event::Provenance::Human,
                })
                .await;
            let _ = sink
                .emit(EventKind::TurnEnded {
                    turn,
                    outcome: failed("first"),
                    usage: None,
                })
                .await;
        });
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), fleet_harness::HarnessError> {
        Ok(())
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        _decision: fleet_core::event::Decision,
    ) -> Result<(), fleet_harness::HarnessError> {
        Err(fleet_harness::HarnessError::UnknownRequest(request))
    }

    async fn close(
        &self,
        _mode: fleet_harness::CloseMode,
    ) -> Result<NativeRef, fleet_harness::HarnessError> {
        let _ = self
            .sink
            .send(fleet_harness::HarnessEvent::Exited { error: None })
            .await;
        Ok(NativeRef::default())
    }
}

/// The last turn is cleared when a turn is accepted, so it has to come back
/// when the harness then refuses that turn: nothing started, and the failure
/// before it is still the last thing that happened.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_turn_leaves_the_last_turn_as_it_was() {
    let home = TempDir::new().unwrap();
    let drivers = DriverRegistry::new().with(Arc::new(RefusingDriver { no_start: None }));
    let kernel = open_kernel_with(home.path(), drivers).await;
    let rig = Rig::around(home, kernel);
    let session = rig.create().await;
    assert_eq!(rig.run_turn(session.id, "one").await, failed("first"));
    let before = rig.row(session.id).await.last_turn;
    assert!(before.is_some());

    let refused = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("two"))
        .await;
    assert!(refused.is_err(), "the harness refused the turn");
    assert_eq!(rig.row(session.id).await.last_turn, before);
    assert_eq!(rig.row(session.id).await.state, SessionState::Idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accepted_continuation_without_a_start_event_publishes_its_record_clear() {
    let mut rig = Rig::new().await;
    let row = rig.create().await;
    rig.run_turn(row.id, "seed").await;
    rig.kernel.shutdown().await;
    let mut row = rig.row(row.id).await;
    row.interrupted.as_mut().unwrap().mid_turn = true;
    seed_shutdown_row(rig.home.path(), row.clone()).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    rig.kernel = open_kernel_with(
        rig.home.path(),
        DriverRegistry::new().with(Arc::new(RefusingDriver {
            no_start: Some(Arc::clone(&gate)),
        })),
    )
    .await;
    let mut sub = rig.subscribe();
    let kernel = Arc::clone(&rig.kernel);
    let resumed = tokio::spawn(async move {
        kernel
            .sessions
            .resume_interrupted(
                &RequestCtx::internal(),
                &kernel.broker,
                vec![row.id],
                false,
                true,
                false,
            )
            .await
    });
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(Delivery::Event(event)) = sub.next().await
                && matches!(&*event.body, EventBody::SessionUpserted(session) if session.id == row.id && session.interrupted.is_none()) { break; }
        }
    }).await.expect("accepted turn without Running must publish its clear");
    gate.notify_one();
    let out = resumed.await.unwrap().unwrap();
    assert_eq!(out.continued, [row.id]);
    rig.kernel.deps.store.flush().await.unwrap();
    let stored = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.interrupted, None);
    assert_eq!(
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::restart_turn(conn, row.id))
            .await
            .unwrap(),
        None
    );
    rig.kernel.shutdown().await;
}

/// A long turn that streams output (a Codex command running a test suite)
/// keeps the row's `last_active_at` moving while it runs, not only at its
/// start and end: anything the harness reports during the turn is activity.
#[tokio::test(flavor = "multi_thread")]
async fn streaming_output_in_a_long_turn_advances_last_active_at() {
    let rig = Rig::new().await;
    // 80 deltas, 100 ms apart: an 8 s turn with no state change after it
    // starts (the prompt is padded so the reply fills every chunk).
    let session = rig
        .create_agent(Some("fake:chunks=80,interval_ms=100"))
        .await;
    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("x".repeat(200)),
        )
        .await
        .expect("send");
    let deadline = Instant::now() + WAIT;
    let started = loop {
        let row = rig.row(session.id).await;
        if matches!(row.state, SessionState::Running { .. }) {
            break row.last_active_at;
        }
        assert!(Instant::now() < deadline, "the turn never started");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let deadline = Instant::now() + WAIT;
    loop {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let row = rig.row(session.id).await;
        assert!(
            matches!(row.state, SessionState::Running { .. }),
            "the turn ended before its output moved last_active_at (still {:?})",
            row.last_active_at
        );
        if row.last_active_at.as_millis() >= started.as_millis() + 1_500 {
            break;
        }
        assert!(Instant::now() < deadline, "last_active_at never advanced");
    }
}

/// A harness that completes every turn it is sent, and lets the test start a
/// turn of the harness's own (as Claude does after background work), which
/// runs until the session closes.
#[derive(Default)]
struct SelfStartDriver {
    sink: Arc<parking_lot::Mutex<Option<fleet_harness::EventSink>>>,
    /// Refuse `close`; the driver's shutdown then ends the session, as a
    /// real driver stopping its pooled processes does.
    fail_close: bool,
    /// Hold `start_turn` until notified: the harness has the turn but has
    /// not accepted it yet.
    hold_start: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait::async_trait]
impl fleet_harness::HarnessDriver for SelfStartDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, _agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_core::Capabilities {
            resume: true,
            ..fleet_core::Capabilities::default()
        }
    }

    async fn open(
        &self,
        spec: fleet_harness::SessionSpec,
        sink: fleet_harness::EventSink,
    ) -> Result<Arc<dyn fleet_harness::HarnessSession>, fleet_harness::HarnessError> {
        *self.sink.lock() = Some(sink.clone());
        Ok(Arc::new(SelfStartSession {
            native: spec.resume.unwrap_or_default(),
            sink,
            fail_close: self.fail_close,
            hold_start: self.hold_start.clone(),
        }))
    }

    async fn shutdown(&self) {
        let sink = self.sink.lock().clone();
        if let Some(sink) = sink {
            let _ = sink
                .send(fleet_harness::HarnessEvent::Exited { error: None })
                .await;
        }
    }
}

#[derive(Debug)]
struct SelfStartSession {
    native: NativeRef,
    sink: fleet_harness::EventSink,
    fail_close: bool,
    hold_start: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait::async_trait]
impl fleet_harness::HarnessSession for SelfStartSession {
    fn native_ref(&self) -> NativeRef {
        self.native.clone()
    }

    async fn start_turn(
        &self,
        turn: TurnId,
        _input: TurnInput,
    ) -> Result<(), fleet_harness::HarnessError> {
        if let Some(gate) = &self.hold_start {
            gate.notified().await;
        }
        let sink = self.sink.clone();
        tokio::spawn(async move {
            let _ = sink
                .emit(EventKind::TurnStarted {
                    turn,
                    provenance: fleet_core::event::Provenance::System,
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
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), fleet_harness::HarnessError> {
        Ok(())
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        _decision: fleet_core::event::Decision,
    ) -> Result<(), fleet_harness::HarnessError> {
        Err(fleet_harness::HarnessError::UnknownRequest(request))
    }

    async fn close(
        &self,
        _mode: fleet_harness::CloseMode,
    ) -> Result<NativeRef, fleet_harness::HarnessError> {
        if self.fail_close {
            return Err(fleet_harness::HarnessError::Protocol(
                "close refused".into(),
            ));
        }
        let _ = self
            .sink
            .send(fleet_harness::HarnessEvent::Exited { error: None })
            .await;
        Ok(self.native.clone())
    }
}

/// A turn the harness starts on its own after a finished restart
/// continuation is a new turn: a shutdown during it records `mid_turn`, not
/// `continued`, so the next automatic resume continues it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_harness_turn_after_a_finished_continuation_is_not_marked_continued() {
    let mut rig = Rig::new().await;
    let row = rig.create().await;
    rig.run_turn(row.id, "seed").await;
    rig.kernel.shutdown().await;
    let mut stored = rig.row(row.id).await;
    stored
        .interrupted
        .as_mut()
        .expect("shutdown records it")
        .mid_turn = true;
    seed_shutdown_row(rig.home.path(), stored).await;

    let driver = Arc::new(SelfStartDriver::default());
    rig.kernel = open_kernel_with(
        rig.home.path(),
        DriverRegistry::new().with(Arc::clone(&driver) as Arc<dyn fleet_harness::HarnessDriver>),
    )
    .await;
    let mut sub = rig.subscribe();
    let out = rig
        .kernel
        .sessions
        .resume_interrupted(
            &RequestCtx::internal(),
            &rig.kernel.broker,
            vec![row.id],
            false,
            true,
            true,
        )
        .await
        .unwrap();
    assert_eq!(out.continued, [row.id], "the continuation was sent");
    // The continuation turn ends.
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(Delivery::Event(e)) = sub.next().await
                && let EventBody::Session { event, .. } = &*e.body
                && matches!(event.kind, EventKind::TurnEnded { .. })
            {
                break;
            }
        }
    })
    .await
    .expect("the continuation turn ends");

    // The harness starts a turn of its own and is still in it at shutdown.
    let own = TurnId::new();
    let sink = driver.sink.lock().clone().expect("the session is open");
    sink.emit(EventKind::TurnStarted {
        turn: own,
        provenance: fleet_core::event::Provenance::System,
    })
    .await
    .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(Delivery::Event(e)) = sub.next().await
                && let EventBody::Session { event, .. } = &*e.body
                && matches!(event.kind, EventKind::TurnStarted { turn, .. } if turn == own)
            {
                break;
            }
        }
    })
    .await
    .expect("the harness's own turn starts");
    rig.kernel.shutdown().await;

    let record = rig
        .row(row.id)
        .await
        .interrupted
        .expect("the shutdown records the interruption");
    assert!(record.mid_turn, "the harness's own turn was running");
    assert!(!record.continued, "it was not the continuation");
}

/// A harness whose close fails at shutdown still ends with the session
/// recorded as interrupted once the driver's shutdown ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_close_at_shutdown_keeps_the_interruption() {
    let mut rig = Rig::new().await;
    let row = rig.create().await;
    rig.run_turn(row.id, "seed").await;
    rig.kernel.shutdown().await;
    let mut stored = rig.row(row.id).await;
    stored.interrupted = None;
    seed_shutdown_row(rig.home.path(), stored).await;

    rig.kernel = open_kernel_with(
        rig.home.path(),
        DriverRegistry::new().with(Arc::new(SelfStartDriver {
            fail_close: true,
            ..SelfStartDriver::default()
        })),
    )
    .await;
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            row.id,
            fleet_protocol::request::StopScope::Session,
        )
        .await
        .expect("resume");
    assert_eq!(rig.row(row.id).await.state, SessionState::Idle);
    let mut sub = rig.subscribe();
    rig.kernel.shutdown().await;

    // The driver ends the session after the failed close. Check that its park
    // made it to the store before the writer closed.
    assert_eq!(rig.row(row.id).await.state, SessionState::Parked);
    let after = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(Delivery::Event(e)) = sub.next().await
                && let EventBody::SessionUpserted(s) = &*e.body
                && s.id == row.id
                && s.state == SessionState::Parked
            {
                return s.clone();
            }
        }
    })
    .await
    .expect("the session parks once the driver shuts down");
    let record = after
        .interrupted
        .expect("the failed close still records the interruption");
    assert_eq!(record.cause, fleet_core::model::InterruptionCause::Shutdown);
    assert!(!record.mid_turn);
}

/// The continuation's claim is durable before the harness can accept the
/// turn: a crash while the harness holds it is recovered as `continued`, not
/// sent a second continuation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuation_is_claimed_before_the_harness_accepts_it() {
    let mut rig = Rig::new().await;
    let row = rig.create().await;
    rig.run_turn(row.id, "seed").await;
    rig.kernel.shutdown().await;
    let mut stored = rig.row(row.id).await;
    stored
        .interrupted
        .as_mut()
        .expect("shutdown records it")
        .mid_turn = true;
    seed_shutdown_row(rig.home.path(), stored).await;

    let gate = Arc::new(tokio::sync::Notify::new());
    rig.kernel = open_kernel_with(
        rig.home.path(),
        DriverRegistry::new().with(Arc::new(SelfStartDriver {
            hold_start: Some(Arc::clone(&gate)),
            ..SelfStartDriver::default()
        })),
    )
    .await;
    let kernel = Arc::clone(&rig.kernel);
    let resumed = tokio::spawn(async move {
        kernel
            .sessions
            .resume_interrupted(
                &RequestCtx::internal(),
                &kernel.broker,
                vec![row.id],
                false,
                true,
                true,
            )
            .await
    });
    // No event says the harness holds the turn: watch the store for the claim.
    let deadline = Instant::now() + WAIT;
    loop {
        let claim = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::restart_turn(conn, row.id))
            .await
            .unwrap();
        if claim.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the continuation was never claimed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let held = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert!(
        held.interrupted.is_some(),
        "claimed while the harness holds the turn, before it accepted it"
    );
    gate.notify_one();
    let out = resumed.await.unwrap().unwrap();
    assert_eq!(out.continued, [row.id]);
    rig.kernel.shutdown().await;
}

/// Lifecycle history is ordered, timestamped and survives a daemon restart.
#[tokio::test]
async fn lifecycle_history_survives_restart() {
    let mut rig = Rig::new().await;
    let mut sub = rig.subscribe();
    let session = rig.create().await;
    rig.run_turn(session.id, "hello").await;
    assert!(
        matches!(
            rig.transcript(session.id).await.last().map(|i| &i.body),
            Some(ItemBody::SessionState {
                state: SessionState::Idle,
                ..
            })
        ),
        "TurnEnded is published only after the complete transcript commits"
    );
    rig.kernel.sessions.park(session.id).await.expect("park");
    let before = rig.transcript(session.id).await;
    let bodies: Vec<_> = before
        .iter()
        .map(|i| serde_json::to_value(&i.body).unwrap())
        .collect();
    assert_eq!(bodies[0]["type"], "session_created");
    assert_eq!(
        bodies[0]["at"],
        serde_json::to_value(session.created_at).unwrap()
    );
    let states: Vec<_> = bodies
        .iter()
        .filter(|b| b["type"] == "session_state")
        .collect();
    assert!(
        states.len() >= 5,
        "starting, idle, running, idle and parked: {bodies:?}"
    );
    for state in &states {
        assert!(state["at"].is_number(), "timestamp: {state}");
    }
    assert_eq!(states.last().unwrap()["state"]["state"], "parked");
    let mut observed = Vec::new();
    loop {
        let delivery = tokio::time::timeout(WAIT, sub.next())
            .await
            .unwrap()
            .unwrap();
        if let Delivery::Event(e) = delivery
            && let EventBody::Session { event, .. } = &*e.body
            && event.session == session.id
            && let EventKind::State { state } = &event.kind
        {
            observed.push((event.at, state.clone()));
            if *state == SessionState::Parked {
                break;
            }
        }
    }
    let persisted: Vec<_> = before
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::SessionState { at, state, .. } => Some((*at, state.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        persisted, observed,
        "the original state-event timestamps survive verbatim"
    );
    rig.restart().await;
    assert_eq!(before, rig.transcript(session.id).await);
    rig.kernel.shutdown().await;
}

/// A rejected lifecycle commit must not announce history that cannot replay.
#[tokio::test]
async fn lifecycle_history_only_announces_committed_changes() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    rig.kernel.sessions.park(session.id).await.unwrap();
    let before = rig.transcript(session.id).await;
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_lifecycle BEFORE INSERT ON items \
         BEGIN SELECT RAISE(FAIL, 'reject lifecycle commit'); END;",
    )
    .unwrap();
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(
            SubscriptionFilter {
                sessions: vec![session.id],
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    assert!(rig.kernel.sessions.stop(session.id).await.is_err());
    assert_eq!(rig.row(session.id).await.state, SessionState::Parked);
    assert_eq!(rig.transcript(session.id).await, before);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), sub.next())
            .await
            .is_err(),
        "a failed commit must publish neither a lifecycle item nor a state"
    );
    db.execute_batch("DROP TRIGGER reject_lifecycle;").unwrap();
    rig.kernel.sessions.stop(session.id).await.unwrap();
    assert!(matches!(
        rig.transcript(session.id)
            .await
            .last()
            .map(|item| &item.body),
        Some(ItemBody::SessionState {
            state: SessionState::Stopped,
            ..
        })
    ));
    rig.kernel.shutdown().await;
}

/// Harness completion remains observable when the state commit is rejected.
#[tokio::test]
async fn lifecycle_write_failure_does_not_strand_turn_waiters() {
    let rig = Rig::new().await;
    let session = rig.create().await;
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_lifecycle BEFORE INSERT ON items \
         BEGIN SELECT RAISE(FAIL, 'reject lifecycle commit'); END;",
    )
    .unwrap();
    let mut sub = rig.subscribe();
    rig.run_turn(session.id, "finish despite the rejected commit")
        .await;
    loop {
        let delivery = tokio::time::timeout(WAIT, sub.next())
            .await
            .unwrap()
            .unwrap();
        if let Delivery::Event(event) = delivery
            && let EventBody::Session { event, .. } = &*event.body
            && event.session == session.id
        {
            match &event.kind {
                EventKind::State { .. }
                | EventKind::ItemUpserted {
                    item:
                        Item {
                            body: ItemBody::SessionState { .. },
                            ..
                        },
                } => {
                    panic!("uncommitted lifecycle event: {:?}", event.kind);
                }
                EventKind::TurnEnded { .. } => break,
                _ => {}
            }
        }
    }
    db.execute_batch("DROP TRIGGER reject_lifecycle;").unwrap();
    rig.kernel.shutdown().await;
}

/// A transient failure before opening must not leave an unowned Starting row.
#[tokio::test]
async fn lifecycle_start_write_failure_records_a_failed_open() {
    let rig = Rig::new().await;
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_starting BEFORE UPDATE ON sessions \
         WHEN NEW.state = 'starting' \
         BEGIN SELECT RAISE(FAIL, 'reject starting commit'); END;",
    )
    .unwrap();
    assert!(rig.try_create_agent(None).await.is_err());
    let data: String = db
        .query_row("SELECT data FROM sessions", [], |row| row.get(0))
        .unwrap();
    let session: Session = serde_json::from_str(&data).unwrap();
    assert!(
        matches!(session.state, SessionState::Failed { .. }),
        "{:?}",
        session.state
    );
    let history = rig.transcript(session.id).await;
    assert_eq!(history.len(), 2, "creation and the committed failure");
    assert!(matches!(
        &history[1].body,
        ItemBody::SessionState {
            previous: None,
            state: SessionState::Failed { .. },
            ..
        }
    ));
    rig.kernel.shutdown().await;
}
