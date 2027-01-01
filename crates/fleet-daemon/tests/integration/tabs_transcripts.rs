//! Slices 4.7 (tabs), the stop/interrupt `scope`, and 4.8 (transcript
//! pipeline), driven through a real kernel (and, for `open_session`, a real
//! server and `fleet-client`) with a git worktree and the fake harness.

#![allow(
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    reason = "the #[ignore]d benchmarks print their numbers"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::wait;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_client::{TranscriptChange, TranscriptModel};
use fleet_core::event::{
    ContentBlock, EventKind, Item, ItemBody, Provenance, Role, ToolCall, ToolKind, ToolStatus,
    TurnInput, TurnOutcome,
};
use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, ProjectSource, Session, SessionState};
use fleet_core::{Capabilities, ItemId, SessionId, TurnId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::server::{Server, ServerOptions};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessEvent, HarnessSession, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, RequestBody, SessionFilter, StopScope};
use fleet_protocol::response::ResponseBody;
use tempfile::TempDir;
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(20);
/// A turn of ~12 s (the fake splits "echo: go" into 8 chunks).
const BUSY: &str = "fake:chunks=8,interval_ms=1500";

// ---- a streaming harness --------------------------------------------------------

/// Emits item upserts the way a streaming adapter does: the same item many
/// times, growing. The agent string picks the script:
///
/// - `stream:updates=N` — user item, one assistant item upserted N times
///   (each a longer text), `TurnEnded`;
/// - `stream:items=N` — N assistant items, upserted 3 times each, paced so a
///   reader can open the session while it runs;
/// - `stream:revisit=N` — N assistant items (one version each), then waits for
///   `release`, upserts the *first* item again with new text, then waits for
///   `release` once more before `TurnEnded`;
/// - `stream:gated` — opens only once `release` is notified (a session that
///   stays `Starting`), then does nothing;
/// - `stream:tool` — a tool call `Running`, then waits for `release`, then
///   `Completed`, then waits again before `TurnEnded`.
struct StreamDriver {
    release: Arc<Notify>,
}

#[async_trait]
impl HarnessDriver for StreamDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, _agent: Option<&str>) -> Capabilities {
        Capabilities {
            interrupt: true,
            ..Capabilities::default()
        }
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let script = spec.harness.agent.as_deref().unwrap_or_default();
        let (name, arg) = script
            .strip_prefix("stream:")
            .and_then(|s| s.split_once('='))
            .map_or((script.trim_start_matches("stream:"), 0), |(k, v)| {
                (k, v.parse().unwrap_or(0))
            });
        if name == "gated" {
            // A slow start: the open completes when the test releases it.
            self.release.notified().await;
        }
        Ok(Arc::new(StreamSession {
            sink,
            script: (name.to_owned(), arg),
            release: Arc::clone(&self.release),
        }))
    }
}

#[derive(Debug)]
struct StreamSession {
    sink: EventSink,
    script: (String, usize),
    release: Arc<Notify>,
}

fn message(id: ItemId, turn: TurnId, role: Role, text: String) -> EventKind {
    EventKind::ItemUpserted {
        item: Item {
            id,
            turn: Some(turn),
            body: ItemBody::Message {
                role,
                content: vec![ContentBlock::Text { text }],
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
    }
}

fn tool(id: ItemId, turn: TurnId, status: ToolStatus) -> EventKind {
    EventKind::ItemUpserted {
        item: Item {
            id,
            turn: Some(turn),
            body: ItemBody::ToolCall(ToolCall {
                name: "Bash".into(),
                kind: ToolKind::Execute,
                title: "echo".into(),
                input: serde_json::json!({"command": "echo"}),
                status,
                output: Some("out".into()),
                output_blob: None,
            }),
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
    }
}

#[async_trait]
impl HarnessSession for StreamSession {
    fn native_ref(&self) -> NativeRef {
        NativeRef::default()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        let sink = self.sink.clone();
        let (name, n) = self.script.clone();
        let release = Arc::clone(&self.release);
        let prompt = match input.content.first() {
            Some(ContentBlock::Text { text }) => text.clone(),
            _ => String::new(),
        };
        tokio::spawn(async move {
            let emit = |kind| {
                let sink = sink.clone();
                async move {
                    let _ = sink.emit(kind).await;
                }
            };
            emit(EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            })
            .await;
            match name.as_str() {
                "updates" => {
                    emit(message(ItemId::new(), turn, Role::User, prompt)).await;
                    let reply = ItemId::new();
                    for v in 1..=n {
                        emit(message(reply, turn, Role::Assistant, "word ".repeat(v))).await;
                    }
                }
                "items" => {
                    for i in 0..n {
                        let id = ItemId::new();
                        for v in 1..=3 {
                            emit(message(id, turn, Role::Assistant, format!("item {i} v{v}")))
                                .await;
                            if (i + v) % 7 == 0 {
                                tokio::task::yield_now().await;
                            }
                        }
                        if i % 5 == 0 {
                            tokio::time::sleep(Duration::from_micros(300)).await;
                        }
                    }
                }
                "revisit" => {
                    let ids: Vec<ItemId> = (0..n).map(|_| ItemId::new()).collect();
                    for (i, id) in ids.iter().enumerate() {
                        emit(message(*id, turn, Role::Assistant, format!("item {i}"))).await;
                    }
                    release.notified().await;
                    emit(message(
                        ids[0],
                        turn,
                        Role::Assistant,
                        "item 0 revised".into(),
                    ))
                    .await;
                    release.notified().await;
                }
                "tool" => {
                    let id = ItemId::new();
                    emit(tool(id, turn, ToolStatus::Running)).await;
                    release.notified().await;
                    emit(tool(id, turn, ToolStatus::Completed)).await;
                    release.notified().await;
                }
                _ => {}
            }
            emit(EventKind::TurnEnded {
                turn,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await;
        });
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        Ok(())
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        _decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::UnknownRequest(request))
    }

    async fn close(&self, _mode: CloseMode) -> Result<NativeRef, HarnessError> {
        let _ = self.sink.send(HarnessEvent::Exited { error: None }).await;
        Ok(NativeRef::default())
    }
}

// ---- rig --------------------------------------------------------------------------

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

struct Rig {
    kernel: Arc<Kernel>,
    home: PathBuf,
    worktree: WorktreeId,
    release: Arc<Notify>,
    _tmp: TempDir,
}

fn drivers(release: &Arc<Notify>) -> DriverRegistry {
    // The fake driver serves `fake:...` agents; the stream driver serves
    // everything else, selected per session by the agent string.
    struct Both {
        fake: FakeDriver,
        stream: StreamDriver,
    }
    #[async_trait]
    impl HarnessDriver for Both {
        fn kind(&self) -> HarnessKind {
            HarnessKind::Fake
        }
        fn capabilities(&self, agent: Option<&str>) -> Capabilities {
            if agent.is_some_and(|a| a.starts_with("stream:")) {
                self.stream.capabilities(agent)
            } else {
                self.fake.capabilities(agent)
            }
        }
        async fn open(
            &self,
            spec: SessionSpec,
            sink: EventSink,
        ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
            if spec
                .harness
                .agent
                .as_deref()
                .is_some_and(|a| a.starts_with("stream:"))
            {
                self.stream.open(spec, sink).await
            } else {
                self.fake.open(spec, sink).await
            }
        }
    }
    DriverRegistry::new().with(Arc::new(Both {
        fake: FakeDriver::default(),
        stream: StreamDriver {
            release: Arc::clone(release),
        },
    }))
}

async fn rig() -> Rig {
    rig_with(Limits {
        idle_park_after: Duration::from_hours(1),
        ..Limits::default()
    })
    .await
}

async fn rig_with(limits: Limits) -> Rig {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let source = root.join("src");
    std::fs::create_dir_all(&source).unwrap();
    git(&source, &["init", "-q", "-b", "main"]);
    std::fs::write(source.join("README"), "hello\n").unwrap();
    git(&source, &["add", "."]);
    git(&source, &["commit", "-q", "-m", "initial"]);

    let release = Arc::new(Notify::new());
    let home = root.join("fleet");
    let config = DaemonConfig {
        limits: limits.into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&home),
        config,
        drivers(&release),
        Supervisor::new(),
    )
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
    Rig {
        kernel,
        home,
        worktree: entry.worktree.id,
        release,
        _tmp: tmp,
    }
}

fn request(agent: &str, worktree: Option<WorktreeId>, cwd: Option<&Path>) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some(agent.into()),
        },
        worktree,
        cwd: cwd.map(Path::to_owned),
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        reasoning_effort: None,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    }
}

impl Rig {
    async fn tab(&self, agent: &str) -> Session {
        // Distinct creation milliseconds keep the default order unambiguous.
        tokio::time::sleep(Duration::from_millis(3)).await;
        self.kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                request(agent, Some(self.worktree), None),
            )
            .await
            .expect("create tab")
    }

    async fn child(&self, parent: SessionId, agent: &str) -> Session {
        self.kernel
            .sessions
            .create_child(
                &RequestCtx::internal(),
                parent,
                request(agent, Some(self.worktree), None),
            )
            .await
            .expect("create child")
    }

    async fn list(&self, filter: SessionFilter) -> Vec<Session> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let body = self
                .kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::ListSessions {
                        filter: filter.clone(),
                        page: PageRequest { limit: 2, after },
                    },
                )
                .await
                .expect("list");
            let ResponseBody::Sessions(page) = body else {
                panic!("unexpected {body:?}")
            };
            out.extend(page.items);
            match page.next {
                Some(next) => after = Some(next),
                None => return out,
            }
        }
    }

    async fn tabs(&self) -> Vec<Session> {
        self.list(SessionFilter {
            worktree: Some(self.worktree),
            top_level: true,
            ..SessionFilter::default()
        })
        .await
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.unwrap().state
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
                "timed out waiting for {what}: {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn transcript(&self, id: SessionId) -> Vec<Item> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let page = self
                .kernel
                .sessions
                .transcript(id, PageRequest { limit: 500, after })
                .await
                .unwrap();
            out.extend(page.items);
            match page.next {
                Some(next) => after = Some(next),
                None => return out,
            }
        }
    }

    /// Harness output, for tests of streaming/coalescing rather than history paging.
    async fn conversation(&self, id: SessionId) -> Vec<Item> {
        self.transcript(id)
            .await
            .into_iter()
            .filter(|i| {
                !matches!(
                    i.body,
                    ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }
                )
            })
            .collect()
    }

    async fn send(&self, id: SessionId, text: &str) -> Result<TurnId, ServiceError> {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await
    }

    async fn wait_idle(&self, id: SessionId) {
        self.wait_state(id, "idle", |s| matches!(s, SessionState::Idle))
            .await;
    }
}

fn ids(sessions: &[Session]) -> Vec<SessionId> {
    sessions.iter().map(|s| s.id).collect()
}

fn titles(sessions: &[Session]) -> Vec<&str> {
    sessions.iter().map(|s| s.title.as_str()).collect()
}

fn text_of(item: &Item) -> String {
    match &item.body {
        ItemBody::Message { content, .. } => content
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect(),
        other => format!("{other:?}"),
    }
}

fn subscribe(kernel: &Kernel) -> Subscription {
    kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap()
}

/// Drains whatever the bus delivered so far (waiting `settle` for stragglers).
async fn drain(sub: &mut Subscription, settle: Duration) -> Vec<EventBody> {
    let mut out = Vec::new();
    while let Ok(Some(delivery)) = tokio::time::timeout(settle, sub.next()).await {
        if let Delivery::Event(event) = delivery {
            out.push((*event.body).clone());
        }
    }
    out
}

// ---- 4.7 tabs -----------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tabs_open_reorder_rename_close_and_reopen() {
    let rig = rig().await;
    let a = rig.tab("fake:chunks=2").await;
    let b = rig.tab("fake:chunks=3").await;
    let c = rig.tab("fake:chunks=4").await;
    // A subagent of `b` is not a tab.
    let child = rig.child(b.id, "fake:chunks=2").await;
    assert_eq!(
        (child.parent, child.root, child.depth),
        (Some(b.id), b.id, 1)
    );

    // Three agents of different configurations share the worktree, in
    // creation order.
    let tabs = rig.tabs().await;
    assert_eq!(ids(&tabs), [a.id, b.id, c.id]);
    let agents: Vec<_> = tabs
        .iter()
        .map(|t| t.harness.agent.clone().unwrap())
        .collect();
    assert_eq!(agents, ["fake:chunks=2", "fake:chunks=3", "fake:chunks=4"]);
    assert!(tabs.windows(2).all(|w| w[0].tab_order <= w[1].tab_order));
    assert!(tabs.iter().all(|t| t.worktree_id == Some(rig.worktree)));

    let mut sub = subscribe(&rig.kernel);

    // Reorder: positions 0..n, announced as upserts.
    rig.kernel
        .sessions
        .reorder_tabs(rig.worktree, vec![c.id, a.id, b.id])
        .await
        .unwrap();
    let tabs = rig.tabs().await;
    assert_eq!(ids(&tabs), [c.id, a.id, b.id]);
    assert_eq!(
        tabs.iter().map(|t| t.tab_order).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    let events = drain(&mut sub, Duration::from_millis(100)).await;
    let upserted: HashSet<SessionId> = events
        .iter()
        .filter_map(|e| match e {
            EventBody::SessionUpserted(s) => Some(s.id),
            _ => None,
        })
        .collect();
    assert_eq!(upserted, HashSet::from([a.id, b.id, c.id]));
    // Live rows carry the new order too (a state change must not undo it).
    assert_eq!(rig.kernel.sessions.get(c.id).await.unwrap().tab_order, 0);

    // A title that an agent sets shows no session credential.
    let title = format!("t {}.{}", a.id, "ab".repeat(32));
    let sessions = &rig.kernel.sessions;
    let row = sessions.update(a.id, Some(title.into()), None, None).await;
    assert_eq!(row.unwrap().title, format!("t {}.[redacted]", a.id));

    // Rename, as the tab's live actor sees it.
    let renamed = rig
        .kernel
        .sessions
        .update(a.id, Some("  my agent ".into()), None, None)
        .await
        .unwrap();
    assert_eq!(renamed.title, "my agent");
    assert_eq!(
        titles(&rig.tabs().await),
        [c.title.as_str(), "my agent", b.title.as_str()]
    );
    let events = drain(&mut sub, Duration::from_millis(100)).await;
    assert!(events.iter().any(
        |e| matches!(e, EventBody::SessionUpserted(s) if s.id == a.id && s.title == "my agent")
    ));

    // A turn after the rename keeps it (the actor writes its own row).
    rig.send(a.id, "hi").await.unwrap();
    rig.wait_idle(a.id).await;
    assert_eq!(
        rig.kernel.sessions.get(a.id).await.unwrap().title,
        "my agent"
    );
    assert_eq!(rig.tabs().await[1].title, "my agent");

    // Close `b`: hidden and stopped; its child is untouched.
    let closed = rig
        .kernel
        .sessions
        .update(b.id, None, Some(true), None)
        .await
        .unwrap();
    assert!(closed.hidden);
    assert_eq!(closed.state, SessionState::Stopped);
    assert_eq!(rig.state(b.id).await, SessionState::Stopped);
    assert_eq!(
        rig.state(child.id).await,
        SessionState::Idle,
        "children keep running"
    );
    assert_eq!(ids(&rig.tabs().await), [c.id, a.id]);
    let with_hidden = rig
        .list(SessionFilter {
            worktree: Some(rig.worktree),
            top_level: true,
            include_hidden: true,
            ..SessionFilter::default()
        })
        .await;
    assert_eq!(ids(&with_hidden), [c.id, a.id, b.id]);
    // Hidden sessions are out of every default listing; children are not.
    let everything = ids(&rig.list(SessionFilter::default()).await);
    assert!(!everything.contains(&b.id) && everything.contains(&child.id));
    let wt_all = ids(&rig
        .list(SessionFilter {
            worktree: Some(rig.worktree),
            ..SessionFilter::default()
        })
        .await);
    assert_eq!(wt_all.len(), 3, "a, c and the child: {wt_all:?}");
    // The history of a closed tab is still readable.
    assert!(rig.kernel.sessions.get(b.id).await.unwrap().hidden);

    // Reopen: visible again in its place; the agent is not restarted.
    let reopened = rig
        .kernel
        .sessions
        .update(b.id, None, Some(false), None)
        .await
        .unwrap();
    assert!(!reopened.hidden);
    assert_eq!(reopened.state, SessionState::Stopped);
    assert_eq!(ids(&rig.tabs().await), [c.id, a.id, b.id]);
    // Reopening the tab restarts nothing; only a person's message does (an
    // agent's is refused).
    let err = rig
        .kernel
        .sessions
        .send_turn_as(
            &RequestCtx::internal(),
            b.id,
            TurnInput::text("hello?"),
            fleet_core::event::Provenance::Agent { from: a.id },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert_eq!(rig.state(b.id).await, SessionState::Stopped);

    // Moving one tab with `tab_order`.
    rig.kernel
        .sessions
        .update(b.id, None, None, Some(-5))
        .await
        .unwrap();
    assert_eq!(ids(&rig.tabs().await), [b.id, c.id, a.id]);

    // Closing a tab twice is a no-op; closing a cold (stopped) tab works.
    rig.kernel
        .sessions
        .update(b.id, None, Some(true), None)
        .await
        .unwrap();
    let again = rig
        .kernel
        .sessions
        .update(b.id, None, Some(true), None)
        .await
        .unwrap();
    assert!(again.hidden);
}

// ---- tab edits while an agent is starting, closing, reordering ---------------------

/// Creates a tab whose harness open is held back; returns its id (seen on the
/// bus while it is `Starting`) and the task that finishes the create.
async fn start_gated_tab(
    rig: &Rig,
) -> (
    SessionId,
    tokio::task::JoinHandle<Result<Session, ServiceError>>,
) {
    let mut sub = subscribe(&rig.kernel);
    let kernel = Arc::clone(&rig.kernel);
    let worktree = rig.worktree;
    let task = tokio::spawn(async move {
        kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                request("stream:gated", Some(worktree), None),
            )
            .await
    });
    let start = Instant::now();
    loop {
        for event in drain(&mut sub, Duration::from_millis(20)).await {
            if let EventBody::SessionUpserted(s) = event
                && s.state == SessionState::Starting
            {
                return (s.id, task);
            }
        }
        assert!(start.elapsed() < WAIT, "the tab never started");
    }
}

/// Renaming, reordering and closing a tab whose agent is still starting used
/// to poll for about a second and then fail with `Conflict`. They now wait
/// for the start to finish and then apply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn editing_a_starting_tab_waits_for_the_start_instead_of_failing() {
    let rig = rig().await;
    let other = rig.tab("fake:chunks=2").await;
    let (id, create) = start_gated_tab(&rig).await;
    assert_eq!(rig.state(id).await, SessionState::Starting);

    let rename = {
        let kernel = Arc::clone(&rig.kernel);
        tokio::spawn(async move {
            kernel
                .sessions
                .update(id, Some("renamed while starting".into()), None, None)
                .await
        })
    };
    let reorder = {
        let kernel = Arc::clone(&rig.kernel);
        let worktree = rig.worktree;
        let other = other.id;
        tokio::spawn(async move {
            kernel
                .sessions
                .reorder_tabs(worktree, vec![id, other])
                .await
        })
    };
    let close = {
        let kernel = Arc::clone(&rig.kernel);
        tokio::spawn(async move { kernel.sessions.update(id, None, Some(true), None).await })
    };
    // Longer than the old ~1 s of polling: nothing has failed, nothing has
    // been applied.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!rename.is_finished() && !reorder.is_finished() && !close.is_finished());
    assert_eq!(rig.state(id).await, SessionState::Starting);

    rig.release.notify_one();
    let created = create.await.unwrap().unwrap();
    assert_eq!(created.id, id);
    rename.await.unwrap().unwrap();
    reorder.await.unwrap().unwrap();
    let closed = close.await.unwrap().unwrap();
    // Whatever the order the three were applied in: the tab ended up
    // renamed, closed (stopped first), and the reorder did not fail.
    assert!(closed.hidden);
    let row = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(row.state, SessionState::Stopped);
    assert!(row.hidden);
    assert_eq!(row.title, "renamed while starting");
    assert_eq!(rig.kernel.sessions.counters().live, 1, "only `other` lives");
}

/// Closing stops first and hides afterwards: a subscriber never sees a hidden
/// tab whose agent is still running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_a_tab_stops_the_agent_before_hiding_it() {
    let rig = rig().await;
    let tab = rig.tab(BUSY).await;
    rig.send(tab.id, "work").await.unwrap();
    rig.wait_state(tab.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;
    let mut sub = subscribe(&rig.kernel);
    let closed = rig
        .kernel
        .sessions
        .update(tab.id, None, Some(true), None)
        .await
        .unwrap();
    assert!(closed.hidden && closed.state == SessionState::Stopped);
    let upserts: Vec<Session> = drain(&mut sub, Duration::from_millis(100))
        .await
        .into_iter()
        .filter_map(|e| match e {
            EventBody::SessionUpserted(s) if s.id == tab.id => Some(s),
            _ => None,
        })
        .collect();
    assert!(upserts.len() >= 2, "{upserts:?}");
    assert!(
        upserts.iter().all(|s| !(s.hidden && s.state.is_live())),
        "hidden while still live: {upserts:?}"
    );
    let stopped_at = upserts
        .iter()
        .position(|s| s.state == SessionState::Stopped)
        .unwrap();
    let hidden_at = upserts.iter().position(|s| s.hidden).unwrap();
    assert!(stopped_at <= hidden_at, "{upserts:?}");
}

/// A closed tab does not come back to life because somebody sent it a turn:
/// reopening it is explicit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hidden_session_refuses_turns_until_it_is_reopened() {
    let rig = rig().await;
    let tab = rig.tab("fake:chunks=2").await;
    let turn = rig.send(tab.id, "hi").await.unwrap();
    rig.wait_turn_done(tab.id, turn).await;
    // Parked and hidden (a closed tab whose agent was already released).
    rig.kernel.sessions.park(tab.id).await.unwrap();
    rig.kernel
        .sessions
        .update(tab.id, None, Some(true), None)
        .await
        .unwrap();
    assert_eq!(rig.state(tab.id).await, SessionState::Parked);
    let err = rig.send(tab.id, "are you there").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("reopen"), "{}", err.message);
    assert_eq!(
        rig.state(tab.id).await,
        SessionState::Parked,
        "not resumed by the refused turn"
    );
    let err = rig
        .kernel
        .sessions
        .steer(tab.id, TurnInput::text("psst"))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);

    rig.kernel
        .sessions
        .update(tab.id, None, Some(false), None)
        .await
        .unwrap();
    let before = rig.kernel.sessions.stats().turns_ended;
    rig.send(tab.id, "back").await.unwrap();
    let start = Instant::now();
    while rig.kernel.sessions.stats().turns_ended == before {
        assert!(start.elapsed() < WAIT, "the resumed turn never ended");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let texts: Vec<String> = rig.conversation(tab.id).await.iter().map(text_of).collect();
    assert_eq!(texts.last().map(String::as_str), Some("echo: back"));
}

/// Concurrent reorders of one worktree never interleave: the outcome is
/// exactly one of the requested orders, not a mix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reorders_of_a_worktree_do_not_interleave() {
    let rig = rig().await;
    let mut tabs = Vec::new();
    for _ in 0..6 {
        tabs.push(rig.tab("fake:chunks=2").await.id);
    }
    // Every rotation of the six tabs, several times over, all at once.
    let orders: Vec<Vec<SessionId>> = (0..24)
        .map(|k| {
            let mut order = tabs.clone();
            order.rotate_left(k % tabs.len());
            if k % 2 == 1 {
                order.reverse();
            }
            order
        })
        .collect();
    let handles: Vec<_> = orders
        .iter()
        .cloned()
        .map(|order| {
            let kernel = Arc::clone(&rig.kernel);
            let worktree = rig.worktree;
            tokio::spawn(async move { kernel.sessions.reorder_tabs(worktree, order).await })
        })
        .collect();
    for handle in handles {
        handle.await.unwrap().unwrap();
    }
    let result = ids(&rig.tabs().await);
    assert!(orders.contains(&result), "a mix of orders: {result:?}");

    // A reorder naming an unknown session writes nothing at all.
    let mut bad = result.clone();
    bad.reverse();
    bad.push(SessionId::new());
    let err = rig
        .kernel
        .sessions
        .reorder_tabs(rig.worktree, bad)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    assert_eq!(ids(&rig.tabs().await), result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_a_tab_keeps_its_history_and_survives_a_restart() {
    let rig = rig().await;
    let a = rig.tab("fake:chunks=2").await;
    let turn = rig.send(a.id, "remember me").await.unwrap();
    // Not `wait_idle`: `Running` is announced after `send` returns, so the
    // session can still read `Idle` before the turn has started.
    rig.wait_turn_done(a.id, turn).await;
    rig.kernel
        .sessions
        .update(a.id, None, Some(true), Some(7))
        .await
        .unwrap();
    assert_eq!(rig.tabs().await, Vec::new());
    assert_ne!(rig.conversation(a.id).await, Vec::new());

    let home = rig.home.clone();
    let worktree = rig.worktree;
    rig.kernel.shutdown().await;
    drop(rig.kernel);
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&home),
        DaemonConfig::default(),
        drivers(&rig.release),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let hidden = kernel.sessions.get(a.id).await.unwrap();
    assert!(hidden.hidden && hidden.tab_order == 7);
    let listed = kernel
        .sessions
        .list(
            SessionFilter {
                worktree: Some(worktree),
                top_level: true,
                ..SessionFilter::default()
            },
            PageRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(listed.items, Vec::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reorder_and_update_validate_their_input() {
    let rig = rig().await;
    let a = rig.tab("fake:chunks=2").await;
    let b = rig.tab("fake:chunks=2").await;
    let child = rig.child(a.id, "fake:chunks=2").await;
    #[cfg(unix)]
    let outside = Path::new("/tmp");
    #[cfg(not(unix))]
    #[expect(
        clippy::used_underscore_binding,
        reason = "temp root outside the worktree on non-Unix"
    )]
    let outside = rig._tmp.path();
    let elsewhere = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            request("fake:chunks=2", None, Some(outside)),
        )
        .await
        .unwrap();

    let reorder = |sessions: Vec<SessionId>| {
        let kernel = Arc::clone(&rig.kernel);
        let worktree = rig.worktree;
        async move { kernel.sessions.reorder_tabs(worktree, sessions).await }
    };
    for bad in [
        vec![a.id, a.id],
        vec![a.id, child.id],
        vec![a.id, elsewhere.id],
    ] {
        assert_eq!(
            reorder(bad).await.unwrap_err().code,
            ErrorCode::InvalidRequest
        );
    }
    assert_eq!(
        reorder(vec![a.id, SessionId::new()])
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let too_many: Vec<SessionId> = (0..1025).map(|_| SessionId::new()).collect();
    assert_eq!(
        reorder(too_many).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    // Nothing was applied by the failed calls.
    assert_eq!(ids(&rig.tabs().await), [a.id, b.id]);
    // A partial list orders the listed tabs first.
    reorder(vec![b.id]).await.unwrap();
    assert_eq!(ids(&rig.tabs().await), [b.id, a.id]);
    reorder(vec![]).await.unwrap();

    let update = |title: Option<&str>, hidden, tab_order| {
        let kernel = Arc::clone(&rig.kernel);
        let title = title.map(CompactString::from);
        async move { kernel.sessions.update(a.id, title, hidden, tab_order).await }
    };
    assert_eq!(
        update(None, None, None).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        update(Some("   "), None, None).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    let long = "x".repeat(201);
    assert_eq!(
        update(Some(&long), None, None).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    let missing = rig
        .kernel
        .sessions
        .update(SessionId::new(), Some("t".into()), None, None)
        .await
        .unwrap_err();
    assert_eq!(missing.code, ErrorCode::NotFound);
}

// ---- stop / interrupt scope --------------------------------------------------------

fn notices(events: &[EventBody], code: &str) -> Vec<SessionId> {
    events
        .iter()
        .filter_map(|e| match e {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::Notice { notice } if notice.code == code => Some(event.session),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Position of the first event of `session` matching `pred`.
fn position(events: &[EventBody], session: SessionId, pred: impl Fn(&EventKind) -> bool) -> usize {
    events
        .iter()
        .position(|e| matches!(e, EventBody::Session { event, .. } if event.session == session && pred(&event.kind)))
        .expect("event present")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_scope_never_touches_children_and_tree_scope_stops_all() {
    let rig = rig().await;
    let build = |()| async {
        let root = rig.tab("fake:chunks=2").await;
        let child = rig.child(root.id, "fake:chunks=2").await;
        let grand = rig.child(child.id, "fake:chunks=2").await;
        (root, child, grand)
    };

    // Session scope (the default): only the named session.
    let (root, child, grand) = build(()).await;
    assert_eq!(grand.depth, 2);
    rig.kernel.sessions.stop(root.id).await.unwrap();
    assert_eq!(rig.state(root.id).await, SessionState::Stopped);
    assert_eq!(rig.state(child.id).await, SessionState::Idle);
    assert_eq!(rig.state(grand.id).await, SessionState::Idle);
    // Stopping the middle of a chain leaves its child.
    rig.kernel
        .sessions
        .stop_scoped(child.id, StopScope::Session)
        .await
        .unwrap();
    assert_eq!(rig.state(grand.id).await, SessionState::Idle);

    // Parking a parent leaves its children running as well.
    let (root, child, grand) = build(()).await;
    rig.kernel.sessions.park(root.id).await.unwrap();
    assert_eq!(rig.state(root.id).await, SessionState::Parked);
    assert_eq!(rig.state(child.id).await, SessionState::Idle);
    assert_eq!(rig.state(grand.id).await, SessionState::Idle);

    // Tree scope: everything below, with a notice each, before the stop.
    let (root, child, grand) = build(()).await;
    let bystander = rig.tab("fake:chunks=2").await;
    // A parked descendant (cold) is stopped too.
    let cold = rig.child(root.id, "fake:chunks=2").await;
    rig.kernel.sessions.park(cold.id).await.unwrap();
    let mut sub = subscribe(&rig.kernel);
    rig.kernel
        .sessions
        .stop_scoped(root.id, StopScope::Tree)
        .await
        .unwrap();
    for id in [root.id, child.id, grand.id, cold.id] {
        assert_eq!(rig.state(id).await, SessionState::Stopped, "{id}");
    }
    assert_eq!(rig.state(bystander.id).await, SessionState::Idle);
    let events = drain(&mut sub, Duration::from_millis(150)).await;
    let told: HashSet<SessionId> = notices(&events, "ancestor_stopped").into_iter().collect();
    assert_eq!(told, HashSet::from([child.id, grand.id, cold.id]));
    for id in [child.id, grand.id] {
        let notice = position(&events, id, |k| matches!(k, EventKind::Notice { .. }));
        let stopped = position(&events, id, |k| {
            matches!(
                k,
                EventKind::State {
                    state: SessionState::Stopped
                }
            )
        });
        assert!(notice < stopped, "{id}: the notice comes before the stop");
    }
    assert!(!notices(&events, "ancestor_stopped").contains(&root.id));

    // A tree stop of a leaf, of an unknown session, and a repeat are fine/clean.
    rig.kernel
        .sessions
        .stop_scoped(grand.id, StopScope::Tree)
        .await
        .unwrap();
    rig.kernel
        .sessions
        .stop_scoped(root.id, StopScope::Tree)
        .await
        .unwrap();
    let err = rig
        .kernel
        .sessions
        .stop_scoped(SessionId::new(), StopScope::Tree)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupt_scope_reaches_busy_descendants_only_when_asked() {
    let rig = rig().await;
    let root = rig.tab(BUSY).await;
    let child = rig.child(root.id, BUSY).await;
    let idle_child = rig.child(root.id, "fake:chunks=2").await;
    rig.send(root.id, "go").await.unwrap();
    rig.send(child.id, "go").await.unwrap();
    let running = |s: &SessionState| matches!(s, SessionState::Running { .. });
    rig.wait_state(root.id, "root running", running).await;
    rig.wait_state(child.id, "child running", running).await;

    // Session scope: the parent's turn ends, the child's goes on.
    rig.kernel.sessions.interrupt(root.id).await.unwrap();
    rig.wait_idle(root.id).await;
    assert!(running(&rig.state(child.id).await));

    // Tree scope from the (now idle) parent still reaches the busy child.
    let mut sub = subscribe(&rig.kernel);
    rig.kernel
        .sessions
        .interrupt_scoped(root.id, StopScope::Tree)
        .await
        .unwrap();
    rig.wait_idle(child.id).await;
    let events = drain(&mut sub, Duration::from_millis(150)).await;
    assert_eq!(notices(&events, "ancestor_interrupted"), [child.id]);
    assert_eq!(rig.state(idle_child.id).await, SessionState::Idle);

    // With nothing running anywhere in the tree it is a conflict, like a
    // plain interrupt of an idle session.
    let err = rig
        .kernel
        .sessions
        .interrupt_scoped(root.id, StopScope::Tree)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    let err = rig.kernel.sessions.interrupt(root.id).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn children_respect_the_delegation_depth_limit() {
    let rig = rig_with(Limits {
        max_delegation_depth: 1,
        ..Limits::default()
    })
    .await;
    let root = rig.tab("fake:chunks=2").await;
    let child = rig.child(root.id, "fake:chunks=2").await;
    let err = rig
        .kernel
        .sessions
        .create_child(
            &RequestCtx::internal(),
            child.id,
            request("fake:chunks=2", Some(rig.worktree), None),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted);
}

// ---- 4.8 transcript pipeline ----------------------------------------------------------

async fn stream_session(rig: &Rig, agent: &str, prompt: &str) -> (Session, TurnId) {
    let session = rig.tab(agent).await;
    let turn = rig.send(session.id, prompt).await.unwrap();
    (session, turn)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalescing_writes_each_item_about_once_and_persists_the_final_content() {
    const UPDATES: usize = 200;
    let rig = rig().await;
    let before = rig.kernel.sessions.stats();
    let (session, turn) = stream_session(&rig, &format!("stream:updates={UPDATES}"), "hi").await;
    rig.wait_turn_done(session.id, turn).await;

    let stats = rig.kernel.sessions.stats();
    let upserts = stats.item_upserts - before.item_upserts;
    let writes = stats.item_writes - before.item_writes;
    assert_eq!(upserts, UPDATES as u64 + 1);
    // Two distinct items; the burst finished well inside one flush window,
    // so each is written once (plus at most a timer flush).
    assert!(
        writes <= 4,
        "{writes} item rows written for {upserts} upserts"
    );
    // The final content is what is stored, at turn end.
    let items = rig.conversation(session.id).await;
    assert_eq!(items.len(), 2);
    assert_eq!(text_of(&items[0]), "hi");
    assert_eq!(text_of(&items[1]), "word ".repeat(UPDATES));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_through_when_coalescing_is_off() {
    let rig = rig_with(Limits {
        item_flush_interval: Duration::ZERO,
        ..Limits::default()
    })
    .await;
    let (session, turn) = stream_session(&rig, "stream:updates=50", "hi").await;
    rig.wait_turn_done(session.id, turn).await;
    let stats = rig.kernel.sessions.stats();
    assert_eq!(stats.item_writes, stats.item_upserts, "{stats:?}");
    let items = rig.conversation(session.id).await;
    assert_eq!(text_of(&items[1]), "word ".repeat(50));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_final_tool_status_flushes_at_once_and_other_updates_wait_for_the_timer() {
    // A long timer, so only the status trigger can explain a write.
    let rig = rig_with(Limits {
        item_flush_interval: Duration::from_secs(30),
        ..Limits::default()
    })
    .await;
    let mut sub = subscribe(&rig.kernel);
    let (session, _turn) = stream_session(&rig, "stream:tool", "go").await;
    // Published at once...
    let mut running = false;
    while !running {
        let Some(Delivery::Event(e)) = tokio::time::timeout(WAIT, sub.next()).await.unwrap() else {
            continue;
        };
        running = matches!(&*e.body, EventBody::Session { event, .. }
            if matches!(&event.kind, EventKind::ItemUpserted { item }
                if matches!(&item.body, ItemBody::ToolCall(c) if c.status == ToolStatus::Running)));
    }
    // ...but not written while the item is still in progress.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.conversation(session.id).await, Vec::new());
    // Completed: written without waiting for the timer or the turn end.
    rig.release.notify_one();
    let start = Instant::now();
    loop {
        let items = rig.conversation(session.id).await;
        if let Some(Item {
            body: ItemBody::ToolCall(call),
            ..
        }) = items.first()
        {
            assert_eq!(call.status, ToolStatus::Completed);
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(5), "never flushed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        rig.state(session.id).await != SessionState::Idle,
        "turn still open"
    );
    rig.release.notify_one();
    rig.wait_idle(session.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_timer_flushes_items_while_the_turn_is_still_running() {
    let rig = rig_with(Limits {
        item_flush_interval: Duration::from_millis(50),
        ..Limits::default()
    })
    .await;
    let (session, _turn) = stream_session(&rig, "stream:tool", "go").await;
    let start = Instant::now();
    loop {
        if !rig.conversation(session.id).await.is_empty() {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "timer never flushed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rig.release.notify_one();
    rig.release.notify_one();
    rig.wait_idle(session.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backward_paging_is_continuous_and_matches_forward_order() {
    let rig = rig().await;
    let (session, turn) = stream_session(&rig, "stream:items=57", "go").await;
    rig.wait_turn_done(session.id, turn).await;
    let forward = rig.transcript(session.id).await;
    assert_eq!(forward.len(), 62);

    let mut pages = Vec::new();
    let mut before = Some(String::new());
    while let Some(cursor) = before.take() {
        let page = rig
            .kernel
            .sessions
            .transcript_paged(session.id, PageRequest::first(10), Some(cursor))
            .await
            .unwrap();
        pages.push(page.items);
        before = page.next;
    }
    assert_eq!(
        pages.iter().map(Vec::len).collect::<Vec<_>>(),
        [10, 10, 10, 10, 10, 10, 2]
    );
    let backward: Vec<Item> = pages.into_iter().rev().flatten().collect();
    assert_eq!(backward, forward);
}

/// A tool call that re-offloads a growing output leaves its superseded blobs
/// behind (and a deleted session leaves its own); they are collected on a
/// timer, while the blob a stored item points at stays readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn superseded_and_unreferenced_blobs_are_collected_on_a_timer() {
    let rig = rig_with(Limits {
        idle_park_after: Duration::from_hours(1),
        blob_gc_interval: Duration::from_millis(250),
        blob_gc_min_age: Duration::from_millis(700),
        ..Limits::default()
    })
    .await;
    let dir = rig.kernel.deps.paths.blobs.clone();
    let store = rig.kernel.deps.store.clone();
    let session = rig.tab("fake:chunks=1").await;

    let first = fleet_daemon::blobs::put(&dir, &vec![b'A'; 70_000]).unwrap();
    let second = fleet_daemon::blobs::put(&dir, &vec![b'B'; 70_000]).unwrap();
    let orphan = fleet_daemon::blobs::put(&dir, b"nothing points here").unwrap();
    let mut item = Item {
        id: ItemId::new(),
        turn: None,
        body: ItemBody::ToolCall(ToolCall {
            name: "Bash".into(),
            kind: ToolKind::Execute,
            title: "cat".into(),
            input: serde_json::json!({}),
            status: ToolStatus::Running,
            output: Some("preview".into()),
            output_blob: Some(first.clone().into()),
        }),
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    };
    store
        .write(fleet_store::WriteCmd::UpsertItem {
            session: session.id,
            item: item.clone(),
        })
        .await
        .unwrap();
    // The output grew: the next version points at a different blob.
    let ItemBody::ToolCall(call) = &mut item.body else {
        unreachable!()
    };
    call.output_blob = Some(second.clone().into());
    store
        .write(fleet_store::WriteCmd::UpsertItem {
            session: session.id,
            item,
        })
        .await
        .unwrap();

    let name = |reference: &String| reference.strip_prefix("sha256:").unwrap().to_owned();
    let live = name(&second);
    let listing = |dir: &Path| -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        v.sort();
        v
    };
    let start = Instant::now();
    while listing(&dir) != [live.clone()] {
        assert!(
            start.elapsed() < WAIT,
            "blobs never collected: {:?}",
            listing(&dir)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!dir.join(name(&first)).exists(), "superseded blob went");
    assert!(!dir.join(name(&orphan)).exists(), "unreferenced blob went");
    // The referenced one still serves its text.
    let chunk = fleet_daemon::blobs::read_chunk(&dir, &second, 0, 16).unwrap();
    assert_eq!(chunk.total, 70_000);
    assert!(chunk.text.starts_with('B'));

    // Deleting the session releases the last one too.
    store
        .write(fleet_store::WriteCmd::DeleteSession(session.id))
        .await
        .unwrap();
    let start = Instant::now();
    while !listing(&dir).is_empty() {
        assert!(start.elapsed() < WAIT, "blob of a deleted session stayed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_tool_output_blobs_are_served_in_bounded_chunks() {
    let rig = rig().await;
    let text = "wide output line\n".repeat(20_000);
    let reference =
        fleet_daemon::blobs::put(&rig.kernel.deps.paths.blobs, text.as_bytes()).unwrap();
    let mut rebuilt = String::new();
    let mut offset = 0;
    loop {
        let body = rig
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::GetBlob {
                    blob: reference.clone(),
                    offset,
                    limit: 0,
                },
            )
            .await
            .unwrap();
        let ResponseBody::Blob(chunk) = body else {
            panic!("{body:?}")
        };
        assert!(chunk.text.len() <= fleet_protocol::MAX_BLOB_CHUNK as usize + 3);
        assert_eq!(chunk.total, text.len() as u64);
        rebuilt.push_str(&chunk.text);
        match chunk.next {
            Some(next) => offset = next,
            None => break,
        }
    }
    assert_eq!(rebuilt, text);
    for (blob, code) in [
        ("sha256:../x".to_owned(), ErrorCode::InvalidRequest),
        (format!("sha256:{}", "0".repeat(64)), ErrorCode::NotFound),
    ] {
        let err = rig
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::GetBlob {
                    blob,
                    offset: 0,
                    limit: 0,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, code);
    }
}

impl Rig {
    /// Waits for this turn's idle session row and final history to commit.
    /// The ended turn row and in-memory Idle can both precede that commit.
    async fn wait_turn_done(&self, id: SessionId, turn: TurnId) {
        wait::wait_for("completed turn's idle history commit", || async {
            self.kernel
                .deps
                .store
                .read(move |conn| fleet_store::sessions::get(conn, id))
                .await
                .expect("read committed session")
                .filter(|row| {
                    row.state == SessionState::Idle
                        && row.last_turn.as_ref().is_some_and(|last| last.turn == turn)
                })
                .map(|_| ())
        })
        .await;
    }
}

// ---- fork_session ----------------------------------------------------------------------

impl Rig {
    async fn fork(&self, id: SessionId) -> Result<Session, ServiceError> {
        match self
            .kernel
            .handle(&RequestCtx::internal(), RequestBody::ForkSession { id })
            .await?
        {
            ResponseBody::Session(session) => Ok(session),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// The answer to a fork of a source whose last turn is done. The daemon
    /// settles the history just after the committed row reads idle; until then
    /// a fork is refused for that reason.
    async fn fork_when_settled(&self, id: SessionId) -> Result<Session, ServiceError> {
        wait::wait_for("fork of a settled history", || async {
            match self.fork(id).await {
                Err(error) if error.message.contains("unsettled history") => None,
                answer => Some(answer),
            }
        })
        .await
    }

    async fn fork_settled(&self, id: SessionId) -> Session {
        self.fork_when_settled(id).await.expect("fork refused")
    }

    /// A tab that has finished one turn.
    async fn tab_with_history(&self, agent: &str, prompt: &str) -> Session {
        let session = self.tab(agent).await;
        let turn = self.send(session.id, prompt).await.unwrap();
        self.wait_turn_done(session.id, turn).await;
        self.kernel.sessions.get(session.id).await.unwrap()
    }

    async fn record_label_change(&self, id: SessionId, phase: &str) -> Item {
        // Creation is the only label API. Seed the row and its history together
        // while the session is parked so there is no live row to overwrite it.
        self.kernel.sessions.park(id).await.unwrap();
        let mut row = self.kernel.sessions.get(id).await.unwrap();
        row.labels = serde_json::from_value(serde_json::json!({"phase": phase})).unwrap();
        let item = Item {
            id: ItemId::new(),
            turn: None,
            native_id: None,
            body: ItemBody::SessionLabels {
                at: fleet_core::Timestamp::now(),
                labels: row.labels.clone(),
            },
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        self.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::Batch(vec![
                fleet_store::WriteCmd::UpsertSession(row),
                fleet_store::WriteCmd::UpsertItem {
                    session: id,
                    item: item.clone(),
                },
            ]))
            .await
            .unwrap();
        item
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_reports_a_legacy_itemless_turn_as_conflict() {
    let rig = rig().await;
    let source = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            request("fake:chunks=2,interval_ms=0", Some(rig.worktree), None),
        )
        .await
        .unwrap();
    let mut sub = subscribe(&rig.kernel);
    let turn = rig
        .send(source.id, "record a native fork point")
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let Some(Delivery::Event(entry)) = sub.next().await else {
                panic!("expected the committed idle row");
            };
            if matches!(entry.body.as_ref(), EventBody::SessionUpserted(row)
                if row.id == source.id && row.state == SessionState::Idle
                    && row.last_turn.as_ref().is_some_and(|last| last.turn == turn))
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    rig.kernel.sessions.park(source.id).await.unwrap();
    let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
    db.execute(
        "INSERT INTO turns (session_id, turn_id, started_at, ended_at) VALUES (?1, ?2, 1, 2)",
        rusqlite::params![source.id.as_bytes(), TurnId::new().as_bytes()],
    )
    .unwrap();

    let error = rig.fork(source.id).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict, "{error:?}");
    assert!(error.message.contains("legacy turn"), "{error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_inherits_labels_without_their_transcript_items() {
    let rig = rig().await;
    let mut req = request("fake:chunks=2,interval_ms=0", Some(rig.worktree), None);
    req.labels = serde_json::from_value(serde_json::json!({"phase": "plan"})).unwrap();
    let source = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    let mut sub = subscribe(&rig.kernel);
    let turn = rig
        .send(source.id, "remember session_labels")
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let Some(Delivery::Event(entry)) = sub.next().await else {
                panic!("expected the committed idle row");
            };
            if matches!(entry.body.as_ref(), EventBody::SessionUpserted(row)
                if row.id == source.id && row.state == SessionState::Idle
                    && row.last_turn.as_ref().is_some_and(|last| last.turn == turn))
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    let source_change = rig.record_label_change(source.id, "build").await;
    let history = rig.transcript(source.id).await;
    assert_eq!(
        history
            .iter()
            .filter(|item| matches!(item.body, ItemBody::SessionLabels { .. }))
            .count(),
        2
    );
    assert!(history.iter().any(|item| item.id == source_change.id));

    let fork = rig.fork_settled(source.id).await;
    let fork_id = fork.id;
    let fork_row = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, fork_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fork_row.labels.get("phase"), Some("build"));
    assert_eq!(fork.labels, fork_row.labels);
    assert_eq!(fork.last_turn.as_ref().map(|last| last.turn), Some(turn));
    let messages = |items: &[Item]| {
        items
            .iter()
            .filter(|item| matches!(item.body, ItemBody::Message { .. }))
            .map(|item| (item.id, item.turn, item.body.clone()))
            .collect::<Vec<_>>()
    };
    let inherited = rig.transcript(fork_id).await;
    assert_ne!(messages(&history).len(), 0);
    assert_eq!(messages(&inherited), messages(&history));
    assert!(
        inherited
            .iter()
            .all(|item| !matches!(item.body, ItemBody::SessionLabels { .. }))
    );

    let change = rig.record_label_change(fork_id, "review").await;
    let fork_history = rig.transcript(fork_id).await;
    let label_items: Vec<_> = fork_history
        .iter()
        .filter(|item| matches!(item.body, ItemBody::SessionLabels { .. }))
        .map(|item| (item.id, &item.body))
        .collect();
    assert_eq!(label_items, [(change.id, &change.body)]);
    let fork_row = rig.kernel.sessions.get(fork_id).await.unwrap();
    assert_eq!(fork_row.labels.get("phase"), Some("review"));
    assert_eq!(rig.transcript(source.id).await, history);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_carries_the_history_into_a_new_tab_beside_its_source() {
    let rig = rig().await;
    let source = rig
        .tab_with_history("fake:chunks=2", "remember the plan")
        .await;
    let after = rig.tab("fake:chunks=2").await;
    let history = rig.transcript(source.id).await;
    assert_ne!(history.len(), 0);
    let mut sub = subscribe(&rig.kernel);

    let fork = rig.fork_settled(source.id).await;

    assert_ne!(fork.id, source.id);
    assert_eq!(fork.title, format!("{} (fork)", source.title));
    assert_eq!(fork.state, SessionState::Idle, "a fork starts no turn");
    assert_eq!(
        fork.last_turn, source.last_turn,
        "its history ends where the source's does"
    );
    assert_eq!(
        (fork.worktree_id, &fork.harness, fork.permission_mode),
        (source.worktree_id, &source.harness, source.permission_mode)
    );
    // The harness forked the source's conversation into one of its own.
    assert_ne!(fork.native.id, source.native.id);
    assert_eq!(
        fork.native.extra["forked_from"].as_str(),
        source.native.id.as_deref()
    );
    // Placed right after the source, in the store and in the listing.
    assert_eq!(ids(&rig.tabs().await), [source.id, fork.id, after.id]);
    // It holds the source's history, and the source is untouched.
    let fork_items = rig.transcript(fork.id).await;
    assert!(matches!(fork_items[0].body, ItemBody::SessionCreated { at } if at == fork.created_at));
    assert_eq!(
        fork_items
            .iter()
            .filter(|i| matches!(i.body, ItemBody::SessionCreated { .. }))
            .count(),
        1
    );
    let texts = |items: &[Item]| {
        items
            .iter()
            .filter(|i| {
                !matches!(
                    i.body,
                    ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }
                )
            })
            .map(text_of)
            .collect::<Vec<_>>()
    };
    assert_eq!(texts(&rig.transcript(fork.id).await), texts(&history));
    let unchanged = rig.kernel.sessions.get(source.id).await.unwrap();
    assert_eq!(
        (unchanged.state, unchanged.native),
        (SessionState::Idle, source.native.clone())
    );
    // Announced: the new row, and the move that put it beside the source.
    let upserts: Vec<_> = drain(&mut sub, Duration::from_millis(100))
        .await
        .into_iter()
        .filter_map(|body| match body {
            EventBody::SessionUpserted(row) if row.id == fork.id => Some(row),
            _ => None,
        })
        .collect();
    assert!(upserts.len() >= 2, "{upserts:?}");
    assert_eq!(
        upserts.last().map(|row| row.tab_order),
        Some(fork.tab_order)
    );

    // The fork goes on by itself: its turn is not the source's.
    let turn = rig.send(fork.id, "now diverge").await.unwrap();
    rig.wait_turn_done(fork.id, turn).await;
    let forked = rig.transcript(fork.id).await;
    assert!(forked.len() > history.len());
    assert_eq!(texts(&forked[..history.len()]), texts(&history));
    assert!(forked.windows(2).all(|w| w[0].order < w[1].order));
    assert_eq!(texts(&rig.transcript(source.id).await), texts(&history));
    // A fork of a fork is not suffixed twice.
    assert_eq!(rig.fork_settled(fork.id).await.title, fork.title);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_is_refused_with_the_reason_when_it_is_not_possible() {
    let rig = rig().await;
    let refused = |result: Result<Session, ServiceError>| {
        let err = result.unwrap_err();
        (err.code, err.message)
    };

    let fresh = rig.tab("fake:chunks=2").await;
    let (code, message) = refused(rig.fork(fresh.id).await);
    assert_eq!(code, ErrorCode::Unsupported);
    assert!(message.contains("no history"), "{message}");

    let cannot = rig.tab_with_history("fake:fork=0", "hi").await;
    let (code, message) = refused(rig.fork_when_settled(cannot.id).await);
    assert_eq!(code, ErrorCode::Unsupported);
    assert!(message.contains("cannot fork"), "{message}");

    let parent = rig.tab_with_history("fake:chunks=2", "hi").await;
    let child = rig.child(parent.id, "fake:chunks=2").await;
    let (code, message) = refused(rig.fork(child.id).await);
    assert_eq!(code, ErrorCode::Conflict);
    assert!(message.contains("delegates"), "{message}");

    // Mid-turn: the native history is still being written.
    let busy = rig
        .tab_with_history("fake:chunks=40,interval_ms=50", "hi")
        .await;
    rig.send(busy.id, &"long ".repeat(40)).await.unwrap();
    rig.wait_state(busy.id, "running", |s| {
        matches!(s, SessionState::Running { .. })
    })
    .await;
    let (code, message) = refused(rig.fork(busy.id).await);
    assert_eq!(code, ErrorCode::Conflict);
    assert!(message.contains("turn is running"), "{message}");
    rig.kernel.sessions.interrupt(busy.id).await.unwrap();

    let unknown = refused(rig.fork(SessionId::new()).await);
    assert_eq!(unknown.0, ErrorCode::NotFound);
    // Nothing was created by any of them.
    assert_eq!(
        ids(&rig.tabs().await),
        [fresh.id, cannot.id, parent.id, busy.id]
    );
}

// ---- open_session over a real connection -----------------------------------------------

struct Daemon {
    rig: Rig,
    stop: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<Result<(), fleet_daemon::server::ServerError>>,
}

async fn serve(rig: Rig) -> Daemon {
    let server = Server::bind(Arc::clone(&rig.kernel), ServerOptions::default())
        .await
        .expect("server binds");
    let stop = server.stop_token();
    let task = tokio::spawn(server.run());
    Daemon { rig, stop, task }
}

impl Daemon {
    async fn client(&self) -> fleet_client::Client {
        // Roomy subscription queues: a test consumer applies events slower
        // than the writer produces them, and being cut off as a slow
        // subscriber is not what these tests are about.
        let options = fleet_client::ConnectOptions::default().subscription_queue(16_384);
        fleet_client::Client::connect_with(&fleet_client::Paths::new(&self.rig.home), &options)
            .await
            .expect("connect")
    }

    async fn finish(self) {
        self.stop.cancel();
        let _ = tokio::time::timeout(WAIT, self.task).await;
    }
}

/// A page stops at its bytes and its cursor goes on, in both directions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_with_large_texts_opens_and_pages_both_ways() {
    let rig = rig().await;
    let store = rig.kernel.deps.store.clone();
    let mut chats = Vec::new();
    // Two texts that fit no frame together, 200 that do not, and a large one between small ones.
    for sizes in [
        vec![4_718_592; 2],
        vec![43_008; 200],
        vec![10, 7_340_032, 10],
    ] {
        let session = rig.tab("fake:chunks=2").await.id;
        rig.kernel.sessions.stop(session).await.unwrap();
        let (mut sent, mut writes) = (Vec::new(), Vec::new());
        for size in sizes {
            let id = ItemId::new();
            let text = "x".repeat(size);
            let EventKind::ItemUpserted { item } = message(id, TurnId::new(), Role::User, text)
            else {
                unreachable!()
            };
            sent.push((id, size));
            writes.push(fleet_store::WriteCmd::UpsertItem { session, item });
        }
        let write = fleet_store::WriteCmd::Batch(writes);
        store.write(write).await.unwrap();
        chats.push((session, sent));
    }
    let daemon = serve(rig).await;
    let client = daemon.client().await;
    for (session, sent) in chats {
        let mut opened = client.open_session(session, 200, false).await.unwrap();
        while opened.model().has_older() {
            assert!(opened.load_older(200).await.unwrap() > 0, "an empty page");
        }
        let back = opened.model().iter().cloned().collect();
        let forward = client.all_transcript(session).await.unwrap();
        for items in [back, forward] {
            let texts = items
                .iter()
                .filter(|item| matches!(item.body, ItemBody::Message { .. }));
            let seen: Vec<_> = texts.map(|item| (item.id, text_of(item).len())).collect();
            assert_eq!(seen, sent);
        }
    }
    daemon.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_session_returns_the_tail_and_pages_back_to_the_start() {
    let rig = rig().await;
    let (session, turn) = stream_session(&rig, "stream:items=40", "go").await;
    rig.wait_turn_done(session.id, turn).await;
    let all = rig.transcript(session.id).await;
    let daemon = serve(rig).await;
    let client = daemon.client().await;

    let mut opened = client.open_session(session.id, 15, true).await.unwrap();
    assert_eq!(opened.model().len(), 15);
    assert!(opened.model().has_older());
    assert_eq!(
        opened.model().iter().cloned().collect::<Vec<_>>(),
        all[all.len() - 15..],
        "snapshot tail must match committed history"
    );
    assert_eq!(opened.model().session().id, session.id);
    assert!(opened.model().snapshot_seq() > 0, "the actor is live");

    // Scroll up: pages splice in front, in order, until the start.
    assert_eq!(opened.load_older(15).await.unwrap(), 15);
    assert_eq!(opened.model().len(), 30);
    assert_eq!(opened.load_older(15).await.unwrap(), all.len() - 30);
    assert!(!opened.model().has_older());
    assert_eq!(opened.load_older(15).await.unwrap(), 0);
    assert_eq!(opened.model().iter().cloned().collect::<Vec<_>>(), all);
    for (i, item) in all.iter().enumerate() {
        assert_eq!(opened.model().index_of(item.id), Some(i));
    }

    // Live: a new turn shows up as new entries through the subscription.
    let again = client
        .send_turn(session.id, TurnInput::text("again"))
        .await
        .unwrap();
    let mut changes = Vec::new();
    let mut ended = false;
    while !ended {
        let item = tokio::time::timeout(WAIT, opened.next_item(&mut changes))
            .await
            .unwrap()
            .expect("subscription alive");
        ended = matches!(item, fleet_client::SubscriptionItem::Event(e)
            if matches!(&e.body, EventBody::Session { event, .. } if matches!(event.kind, EventKind::TurnEnded { turn, .. } if turn == again)));
    }
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, TranscriptChange::NewEntry(_)))
    );

    // Errors: unknown session, bad tail; neither leaks a subscription.
    let err = client
        .open_session(SessionId::new(), 10, false)
        .await
        .unwrap_err();
    assert!(err.is_not_found(), "{err}");
    for tail in [0, 501] {
        let err = client
            .open_session(session.id, tail, false)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, fleet_client::ClientError::Daemon(e) if e.code == ErrorCode::InvalidRequest),
            "{err}"
        );
    }
    drop(opened);
    let start = Instant::now();
    loop {
        let status = client.daemon_status().await.unwrap();
        if status.counters.subscriptions == 0 {
            break;
        }
        assert!(
            start.elapsed() < WAIT,
            "subscriptions leaked: {}",
            status.counters.subscriptions
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    daemon.finish().await;
}

/// An upsert of an item older than the client's loaded window must not be
/// appended after the newer items (the item belongs to an unloaded page), and
/// scrolling up must then show its latest version in the right place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upsert_of_an_item_older_than_the_clients_window_is_placed_by_its_order() {
    let rig = rig().await;
    let (session, turn) = stream_session(&rig, "stream:revisit=20", "go").await;
    // 20 items are published; wait until they are stored (the turn is still
    // running, held by the driver).
    let start = Instant::now();
    while rig.conversation(session.id).await.len() < 20 {
        assert!(start.elapsed() < WAIT, "items never stored");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stored = rig.conversation(session.id).await;
    let orders: Vec<u64> = stored.iter().map(|i| i.order.unwrap()).collect();
    assert!(orders.windows(2).all(|w| w[0] < w[1]), "{orders:?}");
    let daemon = serve(rig).await;
    let client = daemon.client().await;

    let mut opened = client.open_session(session.id, 5, true).await.unwrap();
    assert_eq!(opened.model().len(), 5);
    assert!(opened.model().has_older());
    let first = stored[0].id;
    assert_eq!(opened.model().index_of(first), None);

    // The harness revises the very first item while the client shows the tail.
    daemon.rig.release.notify_one();
    let mut changes = Vec::new();
    let mut saw_revision = false;
    while !saw_revision {
        let item = tokio::time::timeout(WAIT, opened.next_item(&mut changes))
            .await
            .unwrap()
            .expect("subscription alive");
        saw_revision = matches!(item, fleet_client::SubscriptionItem::Event(e)
            if matches!(&e.body, EventBody::Session { event, .. }
                if matches!(&event.kind, EventKind::ItemUpserted { item }
                    if item.id == first && item.order == Some(orders[0]))));
    }
    assert_eq!(opened.model().len(), 5, "not appended: {changes:?}");
    assert!(
        !changes
            .iter()
            .any(|c| matches!(c, TranscriptChange::NewEntry(_))),
        "{changes:?}"
    );
    assert_eq!(opened.model().index_of(first), None);

    // Let the turn end (flushing the revision), then scroll all the way up.
    daemon.rig.release.notify_one();
    daemon.rig.wait_turn_done(session.id, turn).await;
    while opened.load_older(8).await.unwrap() > 0 {}
    assert!(!opened.model().has_older());
    assert_eq!(
        opened
            .model()
            .iter()
            .filter(|i| !matches!(
                i.body,
                ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }
            ))
            .count(),
        20
    );
    assert_eq!(opened.model().index_of(first), Some(4));
    assert_eq!(
        text_of(opened.model().item(first).unwrap()),
        "item 0 revised",
        "the page read the latest version"
    );
    let got: Vec<u64> = opened
        .model()
        .iter()
        .filter(|i| {
            !matches!(
                i.body,
                ItemBody::SessionCreated { .. } | ItemBody::SessionState { .. }
            )
        })
        .map(|i| i.order.unwrap())
        .collect();
    assert_eq!(got, orders, "same positions as the transcript");
    daemon.finish().await;
}

/// The consistency guarantee: opening while a writer streams neither loses
/// nor duplicates anything, however the open lands relative to the writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_session_under_a_concurrent_writer_has_no_gaps_and_no_duplicates() {
    const ITEMS: usize = 400;
    const OPENS: usize = 24;
    let rig = rig().await;
    let (session, _turn) = stream_session(&rig, &format!("stream:items={ITEMS}"), "go").await;
    let daemon = serve(rig).await;
    let client = daemon.client().await;

    // Open at staggered moments while the writer runs, with tails that cut
    // the transcript at different places (including mid-stream items that
    // are still being updated).
    let mut opens = Vec::new();
    for i in 0..OPENS {
        let tail = [1, 5, 40, 500][i % 4];
        let opened = client.open_session(session.id, tail, true).await.unwrap();
        opens.push((tail, opened));
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    // Everyone follows to the end of the turn, each on its own task (a
    // client that stops reading is cut off, which is not what is tested).
    let tasks: Vec<_> = opens
        .into_iter()
        .map(|(tail, mut opened)| {
            tokio::spawn(async move {
                let snapshot_len = opened.model().len();
                let snapshot_seq = opened.model().snapshot_seq();
                let mut new_entries = 0usize;
                let mut changes = Vec::new();
                // Opened after the turn had ended: no `TurnEnded` will come;
                // follow until the stream goes quiet instead.
                let quiet_ends = matches!(opened.model().session().state, SessionState::Idle);
                loop {
                    changes.clear();
                    let wait = if quiet_ends {
                        Duration::from_millis(300)
                    } else {
                        WAIT
                    };
                    let Ok(item) = tokio::time::timeout(wait, opened.next_item(&mut changes)).await
                    else {
                        assert!(quiet_ends, "timed out following");
                        break;
                    };
                    let item = item.expect("subscription alive");
                    new_entries += changes
                        .iter()
                        .filter(|c| matches!(c, TranscriptChange::NewEntry(_)))
                        .count();
                    assert!(
                        !changes.contains(&TranscriptChange::Reset),
                        "the subscription lagged"
                    );
                    if matches!(&item, fleet_client::SubscriptionItem::Event(e)
                        if matches!(&e.body, EventBody::Session { event, .. }
                            if matches!(event.kind, EventKind::State { state: SessionState::Idle })))
                    {
                        break;
                    }
                }
                (tail, snapshot_len, snapshot_seq, new_entries, opened)
            })
        })
        .collect();
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }

    let store = daemon.rig.transcript(session.id).await;
    assert_eq!(store.len(), ITEMS + 5);
    let stored_ids: Vec<ItemId> = store.iter().map(|i| i.id).collect();
    let mut some_snapshot_was_partial = false;
    for (tail, snapshot_len, _seq, new_entries, mut opened) in results {
        let model: &TranscriptModel = opened.model();
        // No duplicates: every id once, in transcript order.
        let ids: Vec<ItemId> = model.iter().map(|i| i.id).collect();
        let unique: HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "tail {tail}: duplicate entries");
        // No gaps: the snapshot's newest items plus every item that arrived
        // as a new entry are exactly the newest items of the transcript, and
        // nothing that was in the snapshot arrived a second time.
        assert_eq!(snapshot_len + new_entries, ids.len(), "tail {tail}");
        assert_eq!(
            ids,
            stored_ids[stored_ids.len() - ids.len()..],
            "tail {tail}"
        );
        // Final content equals the store's (latest version of every item).
        for item in model.iter() {
            let stored = store.iter().find(|s| s.id == item.id).unwrap();
            // Content only: a live event carries no creation time, a stored
            // page does.
            let content = |item: &Item| Item {
                created_at: None,
                ..item.clone()
            };
            assert_eq!(
                content(item),
                content(stored),
                "tail {tail}: stale content for {}",
                item.id
            );
        }
        // The window really covers the requested tail at the end.
        if tail != 500 {
            assert!(ids.len() >= tail as usize);
        }
        some_snapshot_was_partial |= snapshot_len < ITEMS;
        // Older history is still reachable and consistent.
        let loaded = opened.load_older(500).await.unwrap();
        let _ = loaded;
        let full: Vec<ItemId> = opened.model().iter().map(|i| i.id).collect();
        assert_eq!(full, stored_ids[stored_ids.len() - full.len()..]);
    }
    assert!(
        some_snapshot_was_partial,
        "the writer finished before any open"
    );
    daemon.finish().await;
}

// ---- benchmarks (run with --ignored --nocapture) --------------------------------------

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let at = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[at]
}

/// Opening a 10,000-item transcript with `tail = 200`, and paging backward
/// through all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark: cargo test -p fleet-daemon --test integration -- --ignored --nocapture tabs_transcripts::bench_"]
async fn bench_open_10k_item_transcript() {
    use fleet_store::WriteCmd;
    let rig = rig().await;
    let session = rig.tab("fake:chunks=2").await;
    rig.kernel.sessions.stop(session.id).await.unwrap();
    let store = rig.kernel.deps.store.clone();
    // 10k items of realistic size: a third are ~2 KiB (compressed at rest).
    for chunk in 0..100 {
        let cmds: Vec<WriteCmd> = (0..100)
            .map(|i| {
                let n = chunk * 100 + i;
                let text = if n % 3 == 0 {
                    format!("message {n}: {}", "lorem ipsum dolor sit amet ".repeat(80))
                } else {
                    format!("message {n}: short reply")
                };
                WriteCmd::UpsertItem {
                    session: session.id,
                    item: Item {
                        id: ItemId::new(),
                        turn: None,
                        body: ItemBody::Message {
                            role: Role::Assistant,
                            content: vec![ContentBlock::Text { text }],
                        },
                        native_id: None,
                        parent: None,
                        order: None,
                        created_at: None,
                        source: None,
                        hosted_message_id: None,
                    },
                }
            })
            .collect();
        store.write(WriteCmd::Batch(cmds)).await.unwrap();
    }
    // Warm the read pool, then measure.
    for _ in 0..5 {
        rig.kernel
            .sessions
            .open_snapshot(session.id, 200, false)
            .await
            .unwrap();
    }
    let mut samples = Vec::new();
    for _ in 0..200 {
        let start = Instant::now();
        let snapshot = rig
            .kernel
            .sessions
            .open_snapshot(session.id, 200, false)
            .await
            .unwrap();
        samples.push(start.elapsed());
        assert_eq!(snapshot.items.len(), 200);
    }
    samples.sort();
    println!(
        "open_snapshot(tail=200) over 10,000 items: p50 {:?}  p99 {:?}  max {:?}",
        percentile(&samples, 0.5),
        percentile(&samples, 0.99),
        samples[samples.len() - 1]
    );

    let start = Instant::now();
    let mut before = Some(String::new());
    let (mut pages, mut total) = (0, 0);
    while let Some(cursor) = before.take() {
        let page = rig
            .kernel
            .sessions
            .transcript_paged(session.id, PageRequest::first(200), Some(cursor))
            .await
            .unwrap();
        pages += 1;
        total += page.items.len();
        before = page.next;
    }
    let elapsed = start.elapsed();
    assert_eq!(total, 10_000);
    println!(
        "backward paging, 10,000 items in {pages} pages of 200: {elapsed:?} total, {:?} per page",
        elapsed / pages
    );
}

/// 1,000 sessions, one streaming turn each (50 upserts of the reply item):
/// store rows written per distinct item, with and without coalescing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark: cargo test -p fleet-daemon --test integration -- --ignored --nocapture tabs_transcripts::bench_"]
async fn bench_write_amplification_1000_streaming_sessions() {
    for (label, interval) in [
        ("before (write-through)", Duration::ZERO),
        ("after  (coalesced 100 ms)", Duration::from_millis(100)),
    ] {
        let rig = rig_with(Limits {
            max_live_sessions: 1000,
            max_starting: 64,
            idle_park_after: Duration::from_hours(1),
            item_flush_interval: interval,
            ..Limits::default()
        })
        .await;
        let cwd = TempDir::new().unwrap();
        let started = Instant::now();
        let mut ids = Vec::new();
        for _ in 0..1000 {
            let session = rig
                .kernel
                .sessions
                .create(
                    &RequestCtx::internal(),
                    request("stream:updates=50", None, Some(cwd.path())),
                )
                .await
                .unwrap();
            ids.push(session.id);
        }
        let store_before = rig.kernel.deps.store.stats();
        let stats_before = rig.kernel.sessions.stats();
        let turns = Instant::now();
        for id in &ids {
            rig.send(*id, "go").await.unwrap();
        }
        loop {
            let stats = rig.kernel.sessions.stats();
            if stats.turns_ended - stats_before.turns_ended >= 1000 && stats.counters.running == 0 {
                break;
            }
            assert!(
                turns.elapsed() < Duration::from_secs(120),
                "turns did not finish"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        rig.kernel.deps.store.flush().await.unwrap();
        let wall = turns.elapsed();
        let stats = rig.kernel.sessions.stats();
        let store = rig.kernel.deps.store.stats();
        let upserts = stats.item_upserts - stats_before.item_upserts;
        let writes = stats.item_writes - stats_before.item_writes;
        let distinct = 2 * 1000; // the user message and the reply, per session
        println!(
            "{label}: {upserts} item upserts -> {writes} item rows written for {distinct} items \
             = {:.2} writes/item (amplification); {} flush commands; store ops {} in {} batches; \
             turns took {wall:?} (setup {:?})",
            writes as f64 / f64::from(distinct),
            stats.item_flushes - stats_before.item_flushes,
            store.ops - store_before.ops,
            store.batches - store_before.batches,
            started.elapsed().saturating_sub(wall),
        );
    }
}
