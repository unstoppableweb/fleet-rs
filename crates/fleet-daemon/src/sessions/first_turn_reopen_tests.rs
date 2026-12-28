//! A first turn that needs a restart of the harness: the
//! opener parks the session and opens it again with the same turn, once.
//! These tests force the `Reopen` with `Env::reopen_first_turn` and pause the
//! retry between its park and its new claim with `Env::reopen_gate`.

use crate::test_tempdir as tempfile;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::event::{ContentBlock, EventKind, ItemBody, Role, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, Session, SessionState};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::CreateSession;
use tempfile::TempDir;

use crate::bus::{Delivery, Subscription};
use crate::ctx::RequestCtx;
use crate::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceResult};

const WAIT: Duration = Duration::from_secs(20);

struct Rig {
    kernel: Arc<Kernel>,
    dir: TempDir,
}

impl Rig {
    async fn new() -> Self {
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

    /// A working directory of its own, so that a test can remove it.
    fn workdir(&self) -> PathBuf {
        let cwd = self.dir.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();
        cwd
    }

    async fn create(kernel: Arc<Kernel>, cwd: PathBuf, prompt: &str) -> ServiceResult<Session> {
        kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    harness: HarnessRef {
                        kind: HarnessKind::Fake,
                        agent: None,
                    },
                    worktree: None,
                    cwd: Some(cwd),
                    model: None,
                    reasoning_effort: None,
                    permission_mode: Some(PermissionMode::AcceptEdits),
                    endpoint: None,
                    title: None,
                    no_endpoint: true,
                    plugins: None,
                    disabled_skills: Vec::new(),
                    initial_prompt: Some(TurnInput::text(prompt)),
                    speed: None,
                    mcp_servers: None,
                },
            )
            .await
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap()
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

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.expect("row").state
    }
}

/// The first session the bus announces.
async fn created(sub: &mut Subscription) -> SessionId {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(Delivery::Event(event)) = sub.next().await
                && let EventBody::SessionUpserted(row) = event.body.as_ref()
            {
                return row.id;
            }
        }
    })
    .await
    .expect("the session was created")
}

/// Waits for session `id`'s `initial_prompt_failed` notice.
async fn refusal_announced(sub: &mut Subscription, id: SessionId) {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(Delivery::Event(event)) = sub.next().await
                && let EventBody::Session { event, .. } = event.body.as_ref()
                && event.session == id
                && let EventKind::Notice { notice } = &event.kind
                && notice.code == "initial_prompt_failed"
            {
                let whole = notice.message.ends_with("\n\nnever runs");
                assert!(whole, "{}", notice.message);
                return;
            }
        }
    })
    .await
    .expect("the refused initial prompt was announced");
}

async fn reached(gate: tokio::sync::oneshot::Receiver<()>) {
    tokio::time::timeout(WAIT, gate)
        .await
        .expect("the gate was not reached")
        .unwrap();
}

/// A create whose initial prompt needs a restart runs it once, after one
/// park and open again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_whose_first_turn_needs_a_restart_runs_it_after_one() {
    let rig = Rig::new().await;
    rig.kernel.sessions.reopen_first_turn().arm_any();
    let session = Rig::create(Arc::clone(&rig.kernel), rig.workdir(), "hello")
        .await
        .expect("create");
    tokio::time::timeout(WAIT, async {
        while rig.user_texts(session.id).await != ["hello"] {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the initial prompt ran once");
    rig.kernel.shutdown().await;
}

/// A stop that comes in between the retry's park and its new claim wins: the
/// session stays stopped and the prompt does not run. The create
/// still succeeds, and the refusal is announced on the session, which has
/// no actor any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_before_the_retry_claims_the_session_wins_and_is_announced() {
    let rig = Rig::new().await;
    rig.kernel.sessions.reopen_first_turn().arm_any();
    let (gate, release) = rig.kernel.sessions.reopen_gate().arm_any();
    let mut sub = rig.subscribe();
    let creating = tokio::spawn(Rig::create(
        Arc::clone(&rig.kernel),
        rig.workdir(),
        "never runs",
    ));
    let id = created(&mut sub).await;
    reached(gate).await;
    rig.kernel.sessions.stop(id).await.expect("stop");
    release.send(()).unwrap();
    let session = creating.await.unwrap().expect("the create succeeds");
    assert_eq!(session.id, id);
    refusal_announced(&mut sub, id).await;
    assert!(
        matches!(rig.state(id).await, SessionState::Stopped),
        "the stop wins"
    );
    assert!(rig.user_texts(id).await.is_empty(), "nothing ran");
    rig.kernel.shutdown().await;
}

/// A retry whose open fails (its working directory was removed meanwhile)
/// leaves the session parked. The create still succeeds, because the session
/// exists, and the refusal is announced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_that_fails_to_open_keeps_the_session_and_announces_it() {
    let rig = Rig::new().await;
    let cwd = rig.workdir();
    rig.kernel.sessions.reopen_first_turn().arm_any();
    let (gate, release) = rig.kernel.sessions.reopen_gate().arm_any();
    let mut sub = rig.subscribe();
    let creating = tokio::spawn(Rig::create(
        Arc::clone(&rig.kernel),
        cwd.clone(),
        "never runs",
    ));
    let id = created(&mut sub).await;
    reached(gate).await;
    std::fs::remove_dir_all(&cwd).unwrap();
    release.send(()).unwrap();
    let session = creating.await.unwrap().expect("the create succeeds");
    assert_eq!(session.id, id);
    refusal_announced(&mut sub, id).await;
    assert!(
        matches!(rig.state(id).await, SessionState::Parked),
        "{:?}",
        rig.state(id).await
    );
    rig.kernel.shutdown().await;
}

/// The retry parks only the open it checked; a later session of the same id
/// stays live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_parks_only_the_session_it_opened() {
    let rig = Rig::new().await;
    let id = Rig::create(Arc::clone(&rig.kernel), rig.workdir(), "first")
        .await
        .expect("create")
        .id;
    tokio::time::timeout(WAIT, async {
        while rig.user_texts(id).await != ["first"] || rig.state(id).await != SessionState::Idle {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the initial prompt ran");
    let sessions = &rig.kernel.sessions;
    sessions.park(id).await.expect("park");
    sessions.reopen_first_turn().arm(id);
    let (gate, release) = sessions.close_pauses().observed.arm(id);
    let ctx = RequestCtx::internal();
    let send = sessions.send_turn(&ctx, id, TurnInput::text("never runs"));
    let replace = async {
        reached(gate).await;
        sessions.stop(id).await.expect("stop");
        sessions
            .resume(&ctx, id, fleet_protocol::StopScope::Session)
            .await
            .expect("resume");
        let later = sessions
            .env
            .index
            .live(id)
            .expect("the later session is live");
        release.send(()).unwrap();
        later
    };
    let (sent, later) = Box::pin(tokio::time::timeout(WAIT, async {
        tokio::join!(send, replace)
    }))
    .await
    .expect("the send did not finish");
    assert!(
        sessions
            .env
            .index
            .live(id)
            .is_some_and(|live| Arc::ptr_eq(&live, &later)),
        "the later session stays live"
    );
    assert_eq!(rig.user_texts(id).await, ["first"], "nothing more ran");
    assert!(sent.is_err(), "the first turn's error stands: {sent:?}");
    rig.kernel.shutdown().await;
}
