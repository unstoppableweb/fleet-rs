//! Real Codex adapter + session actor against a fake app-server. Each server
//! keeps loaded threads in memory and writes history to a fake rollout, so a
//! resume on a fresh process must recover the conversation from disk.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use fleet_core::event::{ContentBlock, ItemBody, Role};
use fleet_harness_codex::connection::{Connection, ConnectionConfig, ExitProbe};
use fleet_harness_codex::process::{Connector, Process, ProcessControl, SpawnProfile};
use fleet_harness_codex::{CodexConfig, CodexDriver, CodexError};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::*;

#[derive(Clone, Copy)]
enum Archive {
    Hang,
    Error,
    // The archive completed server-side, but its reply never reached fleet.
    LostReply,
    // The archive replies after `SLOW_ARCHIVE`: later than the teardown
    // step (2 s), well within the request timeout.
    Slow,
}

const SLOW_ARCHIVE: Duration = Duration::from_millis(2_500);

/// A turn whose completion waits for a permit of `ServerFactory::turn_gate`.
const GATED_TURN: &str = "gated turn";
/// A turn that asks for a command approval and completes once answered.
const APPROVAL_TURN: &str = "approval turn";
/// A turn that never ends: `turn/interrupt` is answered, but no
/// `turn/completed` follows.
const STUBBORN_TURN: &str = "stubborn turn";
/// A turn whose `turn/start` is never answered, so it never gets an id.
const SILENT_START: &str = "silent start";
const CLOSED_START: &str = "close before reply";
const WATCHDOG: &str = "interrupt before reply";
/// A turn that ends `SLOW_ARCHIVE` after its interrupt: later than the
/// teardown's interrupt step, during its archive wait.
const LATE_END_TURN: &str = "late end turn";
/// A turn whose `turn/start` Codex refuses, `REFUSAL_DELAY` after the
/// request.
const REFUSED_START: &str = "refused start";
const REFUSAL_DELAY: Duration = Duration::from_millis(300);
/// Turns that put their thread in goal mode: on `thread/archive`, Codex
/// starts a follow-up turn on its own, at once or after `LATE_GOAL`.
const GOAL_NOW: &str = "goal now";
const GOAL_LATER: &str = "goal later";
/// Later than the session's whole teardown (2 s step plus the archive's 2 s).
const LATE_GOAL: Duration = Duration::from_secs(6);
const OLD_PROGRAM: &str = "The old Codex program may still run. Try again later. ";

struct ServerFactory {
    rollouts: TempDir,
    archive: Archive,
    archive_seen: Arc<tokio::sync::Notify>,
    stop_error: bool,
    close_connection_on_close: bool,
    stop_gate: Arc<StopGate>,
    turn_gate: Arc<tokio::sync::Semaphore>,
    start_pending: Arc<tokio::sync::Notify>,
    connections: std::sync::Mutex<Vec<Connection>>,
    /// The permission mode of each started process, in start order.
    modes: std::sync::Mutex<Vec<PermissionMode>>,
    starts: AtomicUsize,
    threads: AtomicUsize,
    stops: Arc<AtomicUsize>,
    /// The process that the first connection names as its app-server.
    program: Option<u32>,
}

struct Program(u32);

#[async_trait]
impl ExitProbe for Program {
    fn pid(&self) -> Option<u32> {
        Some(self.0)
    }

    async fn describe(&self) -> String {
        "test program".to_owned()
    }
}

#[derive(Debug)]
struct StopGate {
    hold: AtomicBool,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl StopGate {
    fn new() -> Self {
        Self {
            hold: AtomicBool::new(false),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }

    async fn wait_started(&self, count: u32) {
        tokio::time::timeout(CODEX_EXIT_GRACE, self.entered.acquire_many(count))
            .await
            .expect("process stop did not start")
            .unwrap()
            .forget();
    }

    fn finish(&self, count: usize) {
        self.release.add_permits(count);
    }
}

#[derive(Debug)]
struct ServerControl {
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    stop_error: bool,
    stop_gate: Arc<StopGate>,
    stops: Arc<AtomicUsize>,
}

#[async_trait]
impl ProcessControl for ServerControl {
    async fn shutdown(&self) -> Result<(), CodexError> {
        if let Some(task) = self.task.lock().await.take() {
            self.stop_gate.entered.add_permits(1);
            if self.stop_gate.hold.load(Ordering::SeqCst) {
                self.stop_gate.release.acquire().await.unwrap().forget();
            }
            task.abort();
            let _ = task.await;
            self.stops.fetch_add(1, Ordering::SeqCst);
        }
        if self.stop_error {
            Err(CodexError::Shutdown("fake stop was not confirmed".into()))
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl Connector for ServerFactory {
    async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
        let process = self.starts.fetch_add(1, Ordering::SeqCst);
        self.modes.lock().unwrap().push(profile.mode());
        let first_thread = self.threads.fetch_add(100, Ordering::SeqCst);
        let fake = FakeServer {
            home: self.rollouts.path().to_owned(),
            archive: self.archive,
            archive_seen: Arc::clone(&self.archive_seen),
            turn_gate: Arc::clone(&self.turn_gate),
            start_pending: Arc::clone(&self.start_pending),
            process,
        };
        let (client, server) = tokio::io::duplex(256 * 1024);
        let task = tokio::spawn(serve(server, fake, first_thread));
        let (read, write) = tokio::io::split(client);
        let probe = self.program.filter(|_| process == 0);
        let probe = probe.map(|pid| Arc::new(Program(pid)) as Arc<dyn ExitProbe>);
        let connection =
            Connection::connect(read, write, ConnectionConfig::default(), probe).await?;
        self.connections.lock().unwrap().push(connection.clone());
        Ok(Process {
            connection,
            control: Box::new(ServerControl {
                task: tokio::sync::Mutex::new(Some(task)),
                stop_error: self.stop_error,
                stop_gate: Arc::clone(&self.stop_gate),
                stops: Arc::clone(&self.stops),
            }),
        })
    }
}

struct FakeServer {
    home: PathBuf,
    archive: Archive,
    archive_seen: Arc<tokio::sync::Notify>,
    turn_gate: Arc<tokio::sync::Semaphore>,
    start_pending: Arc<tokio::sync::Notify>,
    process: usize,
}

/// The frames that end a turn with the conversation so far as its answer.
fn completion(process: usize, id: &str, turn: &str, history: &[String]) -> [Value; 2] {
    [
        json!({"method": "item/completed", "params": {"threadId": id, "turnId": turn, "item": {"id": format!("answer-{process}-{turn}"), "type": "agentMessage", "text": history.join(" | ")}}}),
        json!({"method": "turn/completed", "params": {"threadId": id, "turn": {"id": turn, "status": "completed"}}}),
    ]
}

async fn serve(io: tokio::io::DuplexStream, fake: FakeServer, mut next_thread: usize) {
    let FakeServer {
        home,
        archive,
        archive_seen,
        turn_gate,
        start_pending,
        process,
    } = fake;
    let (read, mut write) = tokio::io::split(io);
    let mut lines = BufReader::new(read).lines();
    // Frames that tasks of this server send later. They are written here, so
    // stopping this task closes the connection.
    let (later_tx, mut later_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let mut loaded: HashMap<String, Vec<String>> = HashMap::new();
    // Approval request id -> (thread, turn) of a turn that waits for it.
    let mut approvals: HashMap<String, (String, String)> = HashMap::new();
    // Turns whose interrupt is answered but that never end.
    let mut stubborn: std::collections::HashSet<String> = std::collections::HashSet::new();
    // Turns that end `SLOW_ARCHIVE` after their interrupt.
    let mut late_end: std::collections::HashSet<String> = std::collections::HashSet::new();
    // Threads in goal mode -> the delay of the follow-up turn on archive.
    let mut goals: HashMap<String, Duration> = HashMap::new();
    let mut turns = 0;
    loop {
        let line = tokio::select! {
            line = lines.next_line() => match line.unwrap() {
                Some(line) => line,
                None => break,
            },
            Some(frame) = later_rx.recv() => {
                if write.write_all(format!("{frame}\n").as_bytes()).await.is_err() {
                    return;
                }
                continue;
            }
        };
        let req: Value = serde_json::from_str(&line).unwrap();
        let Some(method) = req["method"].as_str() else {
            // The answer to an approval: its turn completes.
            let answered = req["id"].as_str().and_then(|id| approvals.remove(id));
            if let Some((id, turn)) = answered {
                let history = loaded.get(&id).cloned().unwrap_or_default();
                for frame in completion(process, &id, &turn, &history) {
                    later_tx.send(frame).unwrap();
                }
            }
            continue;
        };
        let p = &req["params"];
        let id = p["threadId"].as_str().unwrap_or_default();
        let rollout = home.join(format!("{id}.json"));
        let mut notices = Vec::new();
        let result = match method {
            "initialize" => json!({"userAgent": "fake-codex", "codexHome": home}),
            "initialized" => continue,
            "config/read" => json!({"config": {"model_provider": "openai"}}),
            "model/list" | "skills/list" => json!({"data": []}),
            "thread/start" | "thread/fork" => {
                let history = if method == "thread/fork" {
                    assert!(p.get("lastTurnId").is_none(), "Codex forks stay unpinned");
                    serde_json::from_slice(&std::fs::read(&rollout).unwrap()).unwrap()
                } else {
                    Vec::new()
                };
                let thread = format!("thread-{next_thread}");
                next_thread += 1;
                std::fs::write(
                    home.join(format!("{thread}.json")),
                    serde_json::to_vec(&history).unwrap(),
                )
                .unwrap();
                loaded.insert(thread.clone(), history);
                json!({"thread": {"id": thread}})
            }
            "thread/resume" => {
                // A timed-out archive may have actually archived the rollout.
                if home.join(format!("{id}.archived")).exists() {
                    let reply = json!({"id": req["id"], "error": {"code": -32600, "message": "thread is archived"}});
                    write
                        .write_all(format!("{reply}\n").as_bytes())
                        .await
                        .unwrap();
                    continue;
                }
                assert!(!loaded.contains_key(id), "fallback reused a loaded thread");
                let history = serde_json::from_slice(&std::fs::read(&rollout).unwrap()).unwrap();
                loaded.insert(id.to_owned(), history);
                json!({"thread": {"id": id}})
            }
            "thread/unarchive" => {
                std::fs::remove_file(home.join(format!("{id}.archived"))).unwrap();
                json!({"thread": {"id": id}})
            }
            "thread/archive" if goals.contains_key(id) => {
                // Codex starts the goal's follow-up turn on its own; the
                // archive does not answer.
                let delay = goals[id];
                let started = json!({"method": "turn/started", "params": {"threadId": id, "turn": {"id": format!("goal-{id}"), "status": "inProgress"}}});
                let later = later_tx.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = later.send(started);
                });
                continue;
            }
            "thread/archive" => match archive {
                Archive::Hang => {
                    archive_seen.notify_one();
                    continue;
                }
                Archive::LostReply => {
                    std::fs::write(home.join(format!("{id}.archived")), "").unwrap();
                    continue;
                }
                Archive::Error => {
                    let reply = json!({"id": req["id"], "error": {"code": -32603, "message": "archive failed"}});
                    write
                        .write_all(format!("{reply}\n").as_bytes())
                        .await
                        .unwrap();
                    continue;
                }
                Archive::Slow => {
                    loaded.remove(id);
                    std::fs::write(home.join(format!("{id}.archived")), "").unwrap();
                    let reply = json!({"id": req["id"], "result": {}});
                    let later = later_tx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(SLOW_ARCHIVE).await;
                        let _ = later.send(reply);
                    });
                    continue;
                }
            },
            "thread/unsubscribe" => json!({}),
            "turn/start" => {
                turns += 1;
                let turn = format!("turn-{turns}");
                let text = p["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|v| v["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                if text == CLOSED_START {
                    let closed = json!({"method": "thread/closed", "params": {"threadId": id}});
                    later_tx.send(closed).unwrap();
                    start_pending.notify_one();
                    continue;
                }
                if text == SILENT_START || text == WATCHDOG {
                    start_pending.notify_one();
                    continue;
                }
                if text == REFUSED_START {
                    let refusal = json!({"id": req["id"], "error": {"code": -32600, "message": "turn refused"}});
                    let later = later_tx.clone();
                    let delay = tokio::time::sleep(REFUSAL_DELAY);
                    start_pending.notify_one();
                    tokio::spawn(async move {
                        delay.await;
                        let _ = later.send(refusal);
                    });
                    continue;
                }
                let history = loaded.get_mut(id).expect("turn uses a loaded conversation");
                history.push(text.clone());
                std::fs::write(&rollout, serde_json::to_vec(history).unwrap()).unwrap();
                notices.push(json!({"method": "turn/started", "params": {"threadId": id, "turn": {"id": turn, "status": "inProgress"}}}));
                match text.as_str() {
                    "hang turn" => {}
                    STUBBORN_TURN => {
                        stubborn.insert(turn.clone());
                    }
                    LATE_END_TURN => {
                        late_end.insert(turn.clone());
                    }
                    GOAL_NOW | GOAL_LATER => {
                        let delay = if text == GOAL_NOW {
                            Duration::ZERO
                        } else {
                            LATE_GOAL
                        };
                        goals.insert(id.to_owned(), delay);
                        notices.extend(completion(process, id, &turn, history));
                    }
                    GATED_TURN => {
                        let frames = completion(process, id, &turn, history);
                        let gate = Arc::clone(&turn_gate);
                        let later = later_tx.clone();
                        tokio::spawn(async move {
                            gate.acquire().await.unwrap().forget();
                            for frame in frames {
                                let _ = later.send(frame);
                            }
                        });
                    }
                    APPROVAL_TURN => {
                        let request = format!("approval-{process}-{turns}");
                        approvals.insert(request.clone(), (id.to_owned(), turn.clone()));
                        notices.push(json!({"id": request, "method": "item/commandExecution/requestApproval",
                            "params": {"threadId": id, "turnId": turn, "itemId": format!("exec-{turns}"), "startedAtMs": 1,
                                       "command": "touch x", "cwd": "/work/tree", "reason": "May I?"}}));
                    }
                    _ => notices.extend(completion(process, id, &turn, history)),
                }
                json!({"turn": {"id": turn, "status": "inProgress"}})
            }
            "turn/interrupt" if p["turnId"].as_str().is_some_and(|t| stubborn.contains(t)) => {
                json!({})
            }
            "turn/interrupt" if p["turnId"].as_str().is_some_and(|t| late_end.contains(t)) => {
                let end = json!({"method": "turn/completed", "params": {"threadId": id, "turn": {"id": p["turnId"], "status": "interrupted"}}});
                let later = later_tx.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(SLOW_ARCHIVE).await;
                    let _ = later.send(end);
                });
                json!({})
            }
            "turn/interrupt" => {
                notices.push(json!({"method": "turn/completed", "params": {"threadId": id, "turn": {"id": p["turnId"], "status": "interrupted"}}}));
                json!({})
            }
            other => panic!("unexpected fake Codex method {other}"),
        };
        let reply = json!({"id": req["id"], "result": result});
        if write
            .write_all(format!("{reply}\n").as_bytes())
            .await
            .is_err()
        {
            return;
        }
        for notice in notices {
            if write
                .write_all(format!("{notice}\n").as_bytes())
                .await
                .is_err()
            {
                return;
            }
        }
    }
    std::future::pending::<()>().await;
}

fn factory(archive: Archive) -> Arc<ServerFactory> {
    Arc::new(ServerFactory {
        rollouts: TempDir::new().unwrap(),
        archive,
        archive_seen: Arc::default(),
        stop_error: false,
        close_connection_on_close: false,
        stop_gate: Arc::new(StopGate::new()),
        turn_gate: Arc::new(tokio::sync::Semaphore::new(0)),
        start_pending: Arc::default(),
        connections: std::sync::Mutex::new(Vec::new()),
        modes: std::sync::Mutex::new(Vec::new()),
        starts: AtomicUsize::new(0),
        threads: AtomicUsize::new(0),
        stops: Arc::new(AtomicUsize::new(0)),
        program: None,
    })
}

struct CloseConnectionDriver {
    inner: Arc<CodexDriver>,
    factory: Arc<ServerFactory>,
}

#[async_trait]
impl HarnessDriver for CloseConnectionDriver {
    fn kind(&self) -> HarnessKind {
        self.inner.kind()
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.inner.capabilities(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let inner = self.inner.open(spec, sink).await?;
        let connection = self
            .factory
            .connections
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .clone();
        Ok(Arc::new(CloseConnectionSession { inner, connection }))
    }

    async fn shutdown(&self) {
        self.inner.shutdown().await;
    }
}

#[derive(Debug)]
struct CloseConnectionSession {
    inner: Arc<dyn HarnessSession>,
    connection: Connection,
}

#[async_trait]
impl HarnessSession for CloseConnectionSession {
    fn native_ref(&self) -> NativeRef {
        self.inner.native_ref()
    }

    fn parkable(&self) -> bool {
        self.inner.parkable()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.inner.interrupt().await
    }

    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError> {
        // Queue Close before closing the connection. The current-thread test
        // cannot poll the adapter actor between these two operations.
        let native = self.inner.close(mode).await?;
        self.connection
            .close(fleet_harness_codex::connection::SHUTDOWN_REASON);
        Ok(native)
    }
}

fn drivers(factory: &Arc<ServerFactory>, per_process: usize) -> DriverRegistry {
    drivers_with(factory, per_process, Duration::from_secs(10)).0
}

/// The registry, and the Codex driver in it (for its pool counters).
/// `release_wait` bounds how long an open waits for a quarantined thread.
fn drivers_with(
    factory: &Arc<ServerFactory>,
    per_process: usize,
    release_wait: Duration,
) -> (DriverRegistry, Arc<CodexDriver>) {
    let inner = Arc::new(CodexDriver::with_connector(
        CodexConfig {
            request_timeout: Duration::from_secs(5),
            release_wait,
            interrupt_grace: Duration::from_millis(100),
            max_threads_per_process: per_process,
            disable_ambient_mcp: false,
            ..CodexConfig::default()
        },
        Arc::clone(factory) as Arc<dyn Connector>,
    ));
    let registry = if factory.close_connection_on_close {
        DriverRegistry::new().with(Arc::new(CloseConnectionDriver {
            inner: Arc::clone(&inner),
            factory: Arc::clone(factory),
        }))
    } else {
        DriverRegistry::new().with(Arc::clone(&inner) as Arc<dyn HarnessDriver>)
    };
    (registry, inner)
}

/// The daemon's exit grace for a closing Codex session
/// (`sessions/actor.rs`, `CODEX_EXIT_GRACE`).
const CODEX_EXIT_GRACE: Duration = Duration::from_secs(40);

async fn create(rig: &Rig) -> Session {
    create_in(rig, None).await
}

async fn create_in(rig: &Rig, permission_mode: Option<PermissionMode>) -> Session {
    let req = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        harness: HarnessRef {
            kind: HarnessKind::Codex,
            agent: None,
        },
        worktree: None,
        cwd: Some(rig.cwd.path().to_owned()),
        model: None,
        reasoning_effort: None,
        permission_mode,
        endpoint: None,
        title: None,
        no_endpoint: true,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
        speed: None,
        mcp_servers: None,
    };
    rig.kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap()
}

async fn say(rig: &Rig, session: SessionId, text: &str) {
    let turn = rig.send(session, text).await;
    crate::wait::turn_ended(&rig.kernel, session, turn).await;
    rig.wait_state(session, "idle", |s| *s == SessionState::Idle)
        .await;
}

#[tokio::test]
async fn held_codex_start_reports_refusal_and_timeout() {
    for (text, expected, advance) in [
        (REFUSED_START, "held_turn_not_sent", Duration::from_secs(1)),
        (SILENT_START, "delivery_unknown", Duration::from_secs(6)),
        (CLOSED_START, "delivery_unknown", Duration::ZERO),
        (WATCHDOG, "delivery_unknown", Duration::from_secs(1)),
    ] {
        tokio::time::timeout(WAIT, check_held_start(text, expected, advance))
            .await
            .unwrap();
    }
}

async fn check_held_start(text: &str, expected: &str, advance: Duration) {
    use fleet_daemon::ctx::Caller;
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy};
    use fleet_protocol::{RequestBody, ResponseBody};

    let factory = factory(Archive::Hang);
    let rig = Rig::new(drivers(&factory, 64)).await;
    let session = create(&rig).await.id;
    let mut events = rig.subscribe();
    let active = rig.send(session, GATED_TURN).await;
    loop {
        if let Delivery::Event(entry) = events.next().await.unwrap()
            && let EventBody::Session { event, .. } = &*entry.body
            && matches!(event.kind, EventKind::TurnStarted { turn, .. } if turn == active)
        {
            break;
        }
    }
    let mut sender = RequestCtx::internal();
    sender.caller = Caller::Person;
    sender.held_turn_replies = true;
    sender.meta.next_turn = true;
    let hold = async |message: &str| {
        let request = RequestBody::SendTurn {
            session,
            input: TurnInput::text(message),
            options: SendOptions::default(),
            if_busy: SendTurnIfBusy::Queue,
            source_label: None,
        };
        let ResponseBody::TurnHeld { turn, .. } =
            rig.kernel.handle(&sender, request).await.unwrap()
        else {
            panic!("expected a held turn");
        };
        turn
    };
    let short = hold("short turn").await;
    let head = hold(text).await;
    let tail = hold("must not start").await;
    factory.turn_gate.add_permits(1);
    factory.start_pending.notified().await;
    if text == WATCHDOG {
        rig.kernel.sessions.interrupt(session).await.unwrap();
    }
    tokio::time::pause();
    tokio::time::advance(advance).await;
    tokio::time::resume();
    let mut verdicts = Vec::new();
    let mut ended = false;
    loop {
        let Delivery::Event(entry) = events.next().await.unwrap() else {
            continue;
        };
        let EventBody::Session { event, .. } = &*entry.body else {
            continue;
        };
        assert!(!matches!(event.kind, EventKind::TurnStarted { turn, .. } if turn == tail));
        if let EventKind::TurnEnded { turn, outcome, .. } = &event.kind {
            if *turn == short {
                assert_eq!(*outcome, TurnOutcome::Completed);
            } else if *turn == head {
                assert_eq!(*outcome == TurnOutcome::Interrupted, text == WATCHDOG);
                ended = true;
            }
        }
        if let EventKind::ItemUpserted { item } = &event.kind
            && let ItemBody::Notice(notice) = &item.body
            && matches!(
                notice.code.as_str(),
                "delivery_unknown" | "held_turn_not_sent"
            )
        {
            verdicts.push((item.turn, notice.code.to_string()));
        }
        if ended && verdicts.iter().any(|(turn, _)| *turn == Some(tail)) {
            break;
        }
    }
    verdicts.sort_by_key(|(turn, _)| *turn != Some(head));
    assert_eq!(
        verdicts,
        [
            (Some(head), expected.to_owned()),
            (Some(tail), "held_turn_not_sent".to_owned())
        ]
    );
}

#[tokio::test]
async fn codex_latest_visible_outcome_reports_a_refused_start() {
    let rig = Rig::new(drivers(&factory(Archive::Hang), 64)).await;
    let source = create(&rig).await.id;
    let sessions = &rig.kernel.sessions;
    let (ended, release) = sessions.turn_idle_pause().arm(source);
    let original = rig.send(source, "earlier answer").await;
    tokio::time::timeout(WAIT, ended).await.unwrap().unwrap();
    release.send(()).unwrap();

    let (ended, release) = sessions.turn_idle_pause().arm(source);
    let refused = rig.send(source, REFUSED_START).await;
    tokio::time::timeout(WAIT, ended).await.unwrap().unwrap();
    release.send(()).unwrap();
    let row = sessions.get(source).await.unwrap();
    let outcome = row.last_turn.unwrap();
    assert_eq!(
        outcome.turn, refused,
        "wait must not select the prior reply"
    );
    assert!(
        matches!(outcome.outcome, fleet_core::event::TurnOutcome::Failed { message, .. } if message.contains("turn refused"))
    );
    // The first turn ran, so only the refused one has a notice, with the whole text.
    let page = fleet_protocol::page::PageRequest::first(500);
    let items = sessions.transcript(source, page).await.unwrap().items;
    let told = items.iter().filter_map(|item| match &item.body {
        ItemBody::Notice(notice) => {
            Some((item.turn, notice.message.ends_with("\n\nrefused start")))
        }
        _ => None,
    });
    assert_eq!(told.collect::<Vec<_>>(), [(Some(refused), true)]);
    let point = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::last_native_end(conn, source))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(point.turn, original);
    assert!(
        !rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_pending(conn, source))
            .await
            .unwrap()
    );
    let fork = sessions
        .fork(&RequestCtx::internal(), source)
        .await
        .unwrap();
    assert_eq!(fork.last_turn.unwrap().turn, original);
}

async fn assert_remembers(rig: &Rig, session: SessionId, expected: &str) {
    let transcript = rig
        .kernel
        .sessions
        .transcript(
            session,
            fleet_protocol::page::PageRequest {
                limit: 500,
                after: None,
            },
        )
        .await
        .unwrap();
    assert!(
        transcript.items.iter().any(|item| match &item.body {
            ItemBody::Message {
                role: Role::Assistant,
                content,
            } => content
                .iter()
                .any(|b| matches!(b, ContentBlock::Text { text } if text == expected)),
            _ => false,
        }),
        "agent did not remember {expected:?}"
    );
}

/// Parks `id` and checks that the close stayed inside the exit grace and left
/// a clean parked row: an archive problem is a cleanup problem, never a
/// failed session.
async fn park_within_grace(rig: &Rig, id: SessionId) {
    let started = Instant::now();
    tokio::time::timeout(CODEX_EXIT_GRACE, rig.kernel.sessions.park(id))
        .await
        .expect("park exceeded the Codex exit grace")
        .unwrap();
    assert!(started.elapsed() < CODEX_EXIT_GRACE);
    let row = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(row.state, SessionState::Parked);
    if let Some(turn) = row.last_turn {
        assert_eq!(turn.outcome, TurnOutcome::Completed);
    }
}

/// Sends a turn and waits until the session runs it.
async fn start_running(rig: &Rig, id: SessionId, text: &str) {
    rig.send(id, text).await;
    rig.wait_state(id, "running", |s| matches!(s, SessionState::Running { .. }))
        .await;
}

/// Releases one gated turn of `id` and waits for it to complete.
async fn finish_gated(rig: &Rig, factory: &ServerFactory, id: SessionId) {
    factory.turn_gate.add_permits(1);
    rig.wait_state(id, "idle after the gated turn", |s| {
        *s == SessionState::Idle
    })
    .await;
    let row = rig.kernel.sessions.get(id).await.unwrap();
    assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Completed);
}

/// Counts the `codex_process_retired` notices delivered so far.
async fn retired_notices(events: &mut Subscription) -> usize {
    let mut count = 0;
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_millis(50), events.next()).await
    {
        if let Delivery::Event(event) = delivery
            && let EventBody::Session { event, .. } = &*event.body
            && let EventKind::Notice { notice } = &event.kind
            && notice.code == "codex_process_retired"
        {
            count += 1;
        }
    }
    count
}

async fn stopped(factory: &ServerFactory, count: usize) {
    crate::wait::wait_for("retired app-server stopped", || async {
        (factory.stops.load(Ordering::SeqCst) == count).then_some(())
    })
    .await;
}

#[tokio::test]
async fn hanging_archive_parks_then_resumes_from_rollout() {
    for archive in [Archive::Hang, Archive::LostReply] {
        let factory = factory(archive);
        let rig = Rig::new(drivers(&factory, 64)).await;
        let session = create(&rig).await;
        say(&rig, session.id, "remember this").await;
        let native = rig.kernel.sessions.get(session.id).await.unwrap().native;
        tokio::time::timeout(Duration::from_secs(5), rig.kernel.sessions.park(session.id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rig.state(session.id).await, SessionState::Parked);
        assert_eq!(
            rig.kernel.sessions.get(session.id).await.unwrap().native.id,
            native.id
        );
        // The quarantined process drains: with no lease left, it stops.
        stopped(&factory, 1).await;
        rig.resume(session.id, StopScope::Session).await.unwrap();
        assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
        say(&rig, session.id, "continue").await;
        assert_remembers(&rig, session.id, "remember this | continue").await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn archive_error_stops_resumably_and_forks_the_conversation() {
    let factory = factory(Archive::Error);
    let rig = Rig::new(drivers(&factory, 64)).await;
    let session = create(&rig).await;
    say(&rig, session.id, "remember source").await;
    let native = rig.kernel.sessions.get(session.id).await.unwrap().native;
    rig.kernel.sessions.stop(session.id).await.unwrap();
    assert_eq!(rig.state(session.id).await, SessionState::Stopped);
    stopped(&factory, 1).await;
    let fork = rig
        .kernel
        .sessions
        .fork(&RequestCtx::internal(), session.id)
        .await
        .unwrap();
    assert_ne!(fork.native.id, native.id);
    say(&rig, fork.id, "fork continuation").await;
    assert_remembers(&rig, fork.id, "remember source | fork continuation").await;
    rig.resume(session.id, StopScope::Session).await.unwrap();
    say(&rig, session.id, "source continuation").await;
    assert_remembers(&rig, session.id, "remember source | source continuation").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn archive_timeout_quarantines_thread_without_interrupting_busy_sibling() {
    let factory = factory(Archive::Hang);
    let rig = Rig::new(drivers(&factory, 64)).await;
    let idle = create(&rig).await;
    let busy = create(&rig).await;
    say(&rig, idle.id, "idle history").await;
    start_running(&rig, busy.id, GATED_TURN).await;
    assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
    let mut events = rig.subscribe();
    // The idle sweep's park: the archive never answers.
    park_within_grace(&rig, idle.id).await;
    // Nothing stopped: the busy sibling keeps its turn on the same process.
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    assert!(matches!(
        rig.state(busy.id).await,
        SessionState::Running { .. }
    ));
    finish_gated(&rig, &factory, busy.id).await;
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    // The drained process stops only once the sibling's lease leaves.
    park_within_grace(&rig, busy.id).await;
    stopped(&factory, 1).await;
    assert_eq!(retired_notices(&mut events).await, 0);
    rig.resume(busy.id, StopScope::Session).await.unwrap();
    say(&rig, busy.id, "continue busy").await;
    assert_remembers(&rig, busy.id, &format!("{GATED_TURN} | continue busy")).await;
    rig.resume(idle.id, StopScope::Session).await.unwrap();
    say(&rig, idle.id, "continue idle").await;
    assert_remembers(&rig, idle.id, "idle history | continue idle").await;
    assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn quarantined_thread_cannot_resume_or_fork_while_old_process_lives() {
    let factory = factory(Archive::Hang);
    let (registry, _) = drivers_with(&factory, 64, Duration::from_millis(300));
    let rig = Rig::new(registry).await;
    let idle = create(&rig).await;
    let busy = create(&rig).await;
    say(&rig, idle.id, "idle history").await;
    start_running(&rig, busy.id, GATED_TURN).await;
    park_within_grace(&rig, idle.id).await;
    // The old process may still hold the thread: the open waits, then fails
    // as retryable without starting a process or changing the row.
    let resumed = rig.resume(idle.id, StopScope::Session).await.unwrap_err();
    assert_eq!(resumed.code, ErrorCode::Unavailable, "{resumed:?}");
    let forked = rig
        .kernel
        .sessions
        .fork(&RequestCtx::internal(), idle.id)
        .await
        .unwrap_err();
    assert_eq!(forked.code, ErrorCode::Unavailable, "{forked:?}");
    assert_eq!(rig.state(idle.id).await, SessionState::Parked);
    assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
    // Once the old process has stopped, both go ahead with the history.
    finish_gated(&rig, &factory, busy.id).await;
    park_within_grace(&rig, busy.id).await;
    stopped(&factory, 1).await;
    let fork = rig
        .kernel
        .sessions
        .fork(&RequestCtx::internal(), idle.id)
        .await
        .unwrap();
    say(&rig, fork.id, "fork continuation").await;
    assert_remembers(&rig, fork.id, "idle history | fork continuation").await;
    rig.resume(idle.id, StopScope::Session).await.unwrap();
    say(&rig, idle.id, "continue idle").await;
    assert_remembers(&rig, idle.id, "idle history | continue idle").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn background_archive_retry_clears_quarantine() {
    let factory = factory(Archive::Slow);
    let (registry, driver) = drivers_with(&factory, 64, Duration::from_secs(10));
    let rig = Rig::new(registry).await;
    let idle = create(&rig).await;
    let busy = create(&rig).await;
    say(&rig, idle.id, "idle history").await;
    start_running(&rig, busy.id, GATED_TURN).await;
    // The archive answers after the teardown step: quarantined, then the
    // late reply clears it while the process still serves the sibling.
    park_within_grace(&rig, idle.id).await;
    crate::wait::wait_for("late archive clears the quarantine", || async {
        (driver.pool().stats().quarantined == 0).then_some(())
    })
    .await;
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    let started = Instant::now();
    rig.resume(idle.id, StopScope::Session).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(2), "resume waited");
    // The drained process takes no resume: it went to a new one.
    assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
    assert!(matches!(
        rig.state(busy.id).await,
        SessionState::Running { .. }
    ));
    say(&rig, idle.id, "continue idle").await;
    assert_remembers(&rig, idle.id, "idle history | continue idle").await;
    finish_gated(&rig, &factory, busy.id).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn sibling_starts_new_turn_on_draining_process() {
    let factory = factory(Archive::Hang);
    let (registry, driver) = drivers_with(&factory, 64, Duration::from_secs(10));
    let rig = Rig::new(registry).await;
    let idle = create(&rig).await;
    let sibling = create(&rig).await;
    say(&rig, idle.id, "idle history").await;
    say(&rig, sibling.id, "sibling history").await;
    park_within_grace(&rig, idle.id).await;
    assert_eq!(driver.pool().stats().draining, 1);
    // A session already on the draining process keeps working there.
    say(&rig, sibling.id, "after the drain").await;
    assert_remembers(&rig, sibling.id, "sibling history | after the drain").await;
    assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
    // A new session is not placed on it.
    let fresh = create(&rig).await;
    say(&rig, fresh.id, "fresh").await;
    assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn pending_approval_on_sibling_survives_quarantine() {
    let factory = factory(Archive::Hang);
    let rig = Rig::new(drivers(&factory, 64)).await;
    let idle = create(&rig).await;
    let asking = create(&rig).await;
    say(&rig, idle.id, "idle history").await;
    rig.send(asking.id, APPROVAL_TURN).await;
    let request = crate::wait::wait_for("approval offered", || async {
        let detail = rig.kernel.sessions.detail(asking.id).await.unwrap();
        detail.pending_approvals.first().cloned()
    })
    .await;
    park_within_grace(&rig, idle.id).await;
    let detail = rig.kernel.sessions.detail(asking.id).await.unwrap();
    assert_eq!(detail.pending_approvals, vec![request.clone()]);
    let allow = request
        .options
        .iter()
        .find(|o| o.effect.allows())
        .expect("an allowing option");
    rig.kernel
        .sessions
        .respond(
            asking.id,
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
        )
        .await
        .unwrap();
    rig.wait_state(asking.id, "idle after the approval", |s| {
        *s == SessionState::Idle
    })
    .await;
    let row = rig.kernel.sessions.get(asking.id).await.unwrap();
    assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Completed);
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn plan_mode_retire_does_not_touch_full_access_sessions() {
    let factory = factory(Archive::Hang);
    let (registry, driver) = drivers_with(&factory, 64, Duration::from_secs(10));
    let rig = Rig::new(registry).await;
    let plan = create_in(&rig, Some(PermissionMode::Plan)).await;
    let full = create_in(&rig, Some(PermissionMode::FullAccess)).await;
    assert_eq!(
        *factory.modes.lock().unwrap(),
        [PermissionMode::Plan, PermissionMode::FullAccess]
    );
    start_running(&rig, full.id, GATED_TURN).await;
    let mut events = rig.subscribe();
    // The plan process's only lease leaves: it drains and stops. The
    // full-access process is not touched.
    park_within_grace(&rig, plan.id).await;
    stopped(&factory, 1).await;
    assert!(matches!(
        rig.state(full.id).await,
        SessionState::Running { .. }
    ));
    assert_eq!(driver.pool().stats().draining, 0);
    finish_gated(&rig, &factory, full.id).await;
    // The full-access process still takes new sessions.
    let another = create_in(&rig, Some(PermissionMode::FullAccess)).await;
    say(&rig, another.id, "same process").await;
    assert_eq!(factory.starts.load(Ordering::SeqCst), 2);
    assert_eq!(retired_notices(&mut events).await, 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn stop_with_unconfirmed_interrupt_and_unload_retires_the_process() {
    // 1. A stop mid-turn: Codex answers the interrupt but never ends the
    //    turn.
    // 2. A stop after fleet's interrupt watchdog ended that turn on its side.
    // 3. A stop of a turn whose `turn/start` never answered, so it has no id
    //    to interrupt. (The daemon refuses an interrupt before the turn
    //    starts; the engine unit tests cover a watchdog end with no id.)
    // No turn is proved over, and the unload is not confirmed either.
    for (text, watchdog) in [
        (STUBBORN_TURN, false),
        (STUBBORN_TURN, true),
        (SILENT_START, false),
    ] {
        let factory = factory(Archive::Hang);
        factory.stop_gate.hold.store(true, Ordering::SeqCst);
        let rig = Rig::new(drivers(&factory, 64)).await;
        let stubborn = create(&rig).await;
        let busy = create(&rig).await;
        start_running(&rig, busy.id, GATED_TURN).await;
        if text == SILENT_START {
            // No `TurnStarted` comes before `turn/start` answers, so there
            // is no running state to wait for: stop while it is pending.
            rig.send(stubborn.id, text).await;
        } else {
            start_running(&rig, stubborn.id, text).await;
        }
        if watchdog {
            rig.kernel.sessions.interrupt(stubborn.id).await.unwrap();
            rig.wait_state(stubborn.id, "idle after the watchdog", |s| {
                *s == SessionState::Idle
            })
            .await;
        }
        let mut events = rig.subscribe();
        let kernel = Arc::clone(&rig.kernel);
        let was = rig.state(stubborn.id).await;
        let stop = tokio::spawn(async move { kernel.sessions.stop(stubborn.id).await });
        // Nothing else can end that turn: the process is stopped, and the
        // stop does not finish before the old process is gone.
        let seen = factory.archive_seen.notified();
        tokio::time::timeout(CODEX_EXIT_GRACE, seen).await.unwrap();
        tokio::time::pause();
        factory.stop_gate.wait_started(1).await;
        tokio::time::resume();
        assert!(!stop.is_finished());
        let now = rig.state(stubborn.id).await;
        assert!(now == was || text == SILENT_START && matches!(now, SessionState::Running { .. }));
        factory.stop_gate.finish(1);
        tokio::time::timeout(CODEX_EXIT_GRACE, stop)
            .await
            .expect("stop exceeded the Codex exit grace")
            .unwrap()
            .unwrap();
        assert_eq!(factory.stops.load(Ordering::SeqCst), 1);
        assert_eq!(rig.state(stubborn.id).await, SessionState::Stopped);
        // The sibling is interrupted, not failed, and stays resumable.
        rig.wait_state(busy.id, "parked sibling", |s| *s == SessionState::Parked)
            .await;
        let row = rig.kernel.sessions.get(busy.id).await.unwrap();
        assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Interrupted);
        assert!(retired_notices(&mut events).await >= 1);
        factory.stop_gate.hold.store(false, Ordering::SeqCst);
        rig.resume(busy.id, StopScope::Session).await.unwrap();
        say(&rig, busy.id, "continue busy").await;
        assert_remembers(&rig, busy.id, &format!("{GATED_TURN} | continue busy")).await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn turn_end_during_the_archive_wait_quarantines_instead_of_retiring() {
    let factory = factory(Archive::Hang);
    let rig = Rig::new(drivers(&factory, 64)).await;
    let late = create(&rig).await;
    let busy = create(&rig).await;
    start_running(&rig, late.id, LATE_END_TURN).await;
    start_running(&rig, busy.id, GATED_TURN).await;
    let mut events = rig.subscribe();
    // Codex ends the turn only after the interrupt step, while teardown
    // waits for the archive. That end proves the turn over, so the hung
    // archive quarantines the thread and stops nothing.
    tokio::time::timeout(CODEX_EXIT_GRACE, rig.kernel.sessions.stop(late.id))
        .await
        .expect("stop exceeded the Codex exit grace")
        .unwrap();
    assert_eq!(rig.state(late.id).await, SessionState::Stopped);
    // That late end is proof only: the turn is recorded one time.
    let id = late.id;
    let turn = rig.kernel.sessions.get(id).await.unwrap().last_turn;
    let turn = turn.unwrap().turn;
    let record = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::turns::get(conn, id, turn))
        .await
        .unwrap()
        .unwrap();
    assert!(record.started_at < record.ended_at.unwrap());
    let page = fleet_protocol::page::PageRequest::default();
    let page = rig.kernel.sessions.transcript(id, page).await.unwrap();
    let is_end = |item: &&fleet_core::event::Item| matches!(item.body, ItemBody::TurnEnd(_));
    assert_eq!(page.items.iter().filter(is_end).count(), 1);
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    assert!(matches!(
        rig.state(busy.id).await,
        SessionState::Running { .. }
    ));
    finish_gated(&rig, &factory, busy.id).await;
    assert_eq!(retired_notices(&mut events).await, 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn stop_during_a_refused_turn_start_quarantines_instead_of_retiring() {
    let factory = factory(Archive::Hang);
    let rig = Rig::new(drivers(&factory, 64)).await;
    let target = create(&rig).await;
    let busy = create(&rig).await;
    start_running(&rig, busy.id, GATED_TURN).await;
    let mut events = rig.subscribe();
    // The stop comes while `turn/start` is in flight, and Codex then refuses
    // the turn: no turn runs, so the hung archive quarantines the thread.
    rig.send(target.id, REFUSED_START).await;
    tokio::time::timeout(CODEX_EXIT_GRACE, rig.kernel.sessions.stop(target.id))
        .await
        .expect("stop exceeded the Codex exit grace")
        .unwrap();
    assert_eq!(rig.state(target.id).await, SessionState::Stopped);
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    assert!(matches!(
        rig.state(busy.id).await,
        SessionState::Running { .. }
    ));
    finish_gated(&rig, &factory, busy.id).await;
    assert_eq!(retired_notices(&mut events).await, 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_turn_codex_starts_during_or_after_teardown_retires_the_process() {
    // Codex starts a goal follow-up turn on its own when the stopped thread
    // is archived: during the archive wait, then after the session left.
    // Only the first one ends in time, so its sibling goes on.
    for during in [true, false] {
        let factory = factory(Archive::Hang);
        let rig = Rig::new(drivers(&factory, 64)).await;
        let goal = create(&rig).await;
        let busy = create(&rig).await;
        say(&rig, goal.id, if during { GOAL_NOW } else { GOAL_LATER }).await;
        start_running(&rig, busy.id, GATED_TURN).await;
        let mut events = rig.subscribe();
        tokio::time::timeout(CODEX_EXIT_GRACE, rig.kernel.sessions.stop(goal.id))
            .await
            .expect("stop exceeded the Codex exit grace")
            .unwrap();
        assert_eq!(rig.state(goal.id).await, SessionState::Stopped);
        // Quarantined at first. A turn after the stop retires it.
        assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
        if during {
            finish_gated(&rig, &factory, busy.id).await;
            rig.kernel.shutdown().await;
            continue;
        }
        stopped(&factory, 1).await;
        rig.wait_state(busy.id, "parked sibling", |s| *s == SessionState::Parked)
            .await;
        let row = rig.kernel.sessions.get(busy.id).await.unwrap();
        assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Interrupted);
        assert!(retired_notices(&mut events).await >= 1);
        rig.resume(busy.id, StopScope::Session).await.unwrap();
        say(&rig, busy.id, "continue busy").await;
        assert_remembers(&rig, busy.id, &format!("{GATED_TURN} | continue busy")).await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn route_loss_before_a_confirmed_unload_retires_the_process() {
    let factory = factory(Archive::Hang);
    let rig = Rig::new(drivers(&factory, 64)).await;
    let idle = create(&rig).await;
    let busy = create(&rig).await;
    say(&rig, idle.id, "idle history").await;
    start_running(&rig, busy.id, GATED_TURN).await;
    let thread = rig
        .kernel
        .sessions
        .get(idle.id)
        .await
        .unwrap()
        .native
        .id
        .unwrap();
    let mut events = rig.subscribe();
    // The idle session parks with its thread quarantined, and nothing stops.
    park_within_grace(&rig, idle.id).await;
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    // Its route is then lost (a stalled consumer) while the connection
    // stays open and the archive is still unconfirmed: a turn the thread
    // started would go unseen, so the process is retired.
    let connection = factory.connections.lock().unwrap()[0].clone();
    connection.drop_route(&thread);
    stopped(&factory, 1).await;
    rig.wait_state(busy.id, "parked sibling", |s| *s == SessionState::Parked)
        .await;
    let row = rig.kernel.sessions.get(busy.id).await.unwrap();
    assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Interrupted);
    assert!(retired_notices(&mut events).await >= 1);
    rig.resume(idle.id, StopScope::Session).await.unwrap();
    say(&rig, idle.id, "continue idle").await;
    assert_remembers(&rig, idle.id, "idle history | continue idle").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn hanging_archives_shutdown_in_parallel_and_restart_resumably() {
    let factory = factory(Archive::Hang);
    factory.stop_gate.hold.store(true, Ordering::SeqCst);
    let mut rig = Rig::new(drivers(&factory, 1)).await;
    let mut ids = Vec::new();
    for _ in 0..8 {
        let session = create(&rig).await;
        say(&rig, session.id, "before restart").await;
        rig.send(session.id, "hang turn").await;
        rig.wait_state(session.id, "running", |s| {
            matches!(s, SessionState::Running { .. })
        })
        .await;
        ids.push((
            session.id,
            rig.kernel.sessions.get(session.id).await.unwrap().native.id,
        ));
    }
    // Eight serial archive waits alone take 16 seconds; shutdown must overlap
    // them, including interrupt and persistence work, under this deadline.
    let kernel = Arc::clone(&rig.kernel);
    let shutdown = tokio::spawn(async move { kernel.shutdown().await });
    factory.stop_gate.wait_started(8).await;
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
    assert!(!shutdown.is_finished());
    factory.stop_gate.finish(8);
    tokio::time::timeout(Duration::from_secs(10), shutdown)
        .await
        .expect("archives serialized shutdown")
        .unwrap();
    stopped(&factory, 8).await;
    factory.stop_gate.hold.store(false, Ordering::SeqCst);
    for (id, native) in &ids {
        let row = rig.kernel.sessions.get(*id).await.unwrap();
        assert_eq!(row.state, SessionState::Parked);
        assert_eq!(row.native.id, *native);
        assert!(row.interrupted.as_ref().unwrap().mid_turn);
    }
    rig.kernel = open_kernel(rig.home.path(), drivers(&factory, 1)).await;
    for (id, native) in ids {
        rig.resume(id, StopScope::Session).await.unwrap();
        assert_eq!(rig.kernel.sessions.get(id).await.unwrap().native.id, native);
        say(&rig, id, "after restart").await;
        assert_remembers(&rig, id, "before restart | hang turn | after restart").await;
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_retirement_keeps_siblings_beyond_the_close_batch_interrupted() {
    let factory = factory(Archive::Error);
    let home = TempDir::new().unwrap();
    let config = DaemonConfig {
        limits: Limits {
            max_live_sessions: 600,
            ..limits()
        }
        .into(),
        ..DaemonConfig::default()
    };
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        config,
        drivers(&factory, 1024),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let mut rig = Rig {
        kernel,
        home,
        cwd: TempDir::new().unwrap(),
    };
    let mut ids = Vec::new();
    let mut natives = HashMap::new();
    // More than the shutdown close concurrency, all on one shared process:
    // the archive failures of the first batch must not end the siblings that
    // still wait for their Close.
    for _ in 0..513 {
        let session = create(&rig).await;
        rig.send(session.id, "hang turn").await;
        rig.wait_state(session.id, "running", |s| {
            matches!(s, SessionState::Running { .. })
        })
        .await;
        let native = rig.kernel.sessions.get(session.id).await.unwrap().native.id;
        assert!(native.is_some());
        natives.insert(session.id, native);
        ids.push(session.id);
    }
    assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
    tokio::time::timeout(Duration::from_secs(15), rig.kernel.shutdown())
        .await
        .expect("shared shutdown exceeded its bounded budget");
    assert_eq!(factory.stops.load(Ordering::SeqCst), 1);
    for id in &ids {
        let row = rig.kernel.sessions.get(*id).await.unwrap();
        assert_eq!(row.state, SessionState::Parked);
        assert_eq!(row.native.id, natives[id]);
        assert!(
            row.interrupted
                .as_ref()
                .is_some_and(|record| record.mid_turn),
            "busy sibling {id} lost its shutdown interruption"
        );
    }
    rig.kernel = open_kernel(rig.home.path(), drivers(&factory, 1024)).await;
    // The restart's interrupted-session listing is the input to automatic
    // continuation. Every sibling must remain eligible, including those that
    // exited outside the original close batch.
    for id in &ids {
        let row = rig.kernel.sessions.get(*id).await.unwrap();
        assert_eq!(row.native.id, natives[id]);
        assert!(
            row.interrupted
                .as_ref()
                .is_some_and(|record| record.mid_turn)
        );
    }
    let id = *ids.last().unwrap();
    let before = rig
        .kernel
        .sessions
        .get(id)
        .await
        .unwrap()
        .last_turn
        .unwrap()
        .turn;
    let recovered = rig
        .kernel
        .sessions
        .resume_interrupted(
            &RequestCtx::internal(),
            &rig.kernel.broker,
            vec![id],
            false,
            true,
            true,
        )
        .await
        .unwrap();
    assert_eq!(recovered.continued, [id]);
    assert_eq!(recovered.failed, []);
    crate::wait::wait_for("automatic restart continuation", || async {
        let row = rig.kernel.sessions.get(id).await.unwrap();
        (row.state == SessionState::Idle
            && row
                .last_turn
                .as_ref()
                .is_some_and(|turn| turn.turn != before))
        .then_some(())
    })
    .await;
    say(&rig, id, "after restart").await;
    assert_remembers(
        &rig,
        id,
        "hang turn | The fleet daemon restarted and interrupted your last turn. \
         Continue where you left off. If all of that work was already complete, do not do it again: \
         give its result once more. If you are not sure, check the state first \
         (files, branch, tasks) and then go on. A message that you sent and that still waited at the \
         restart can be gone: look into the chat of its receiver before you send it again. | after restart",
    )
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn unconfirmed_process_stop_keeps_quarantined_threads_refused() {
    let mut factory = factory(Archive::Error);
    Arc::get_mut(&mut factory).unwrap().stop_error = true;
    let (registry, _) = drivers_with(&factory, 64, Duration::from_secs(2));
    let rig = Rig::new(registry).await;
    let source = create(&rig).await;
    let sibling = create(&rig).await;
    say(&rig, source.id, "source history").await;
    say(&rig, sibling.id, "sibling history").await;
    let mut natives = Vec::new();
    for id in [source.id, sibling.id] {
        let native = rig.kernel.sessions.get(id).await.unwrap().native.id;
        assert!(native.is_some());
        natives.push((id, native));
    }
    // The failed archive stops nothing: the sibling keeps working.
    park_within_grace(&rig, source.id).await;
    say(&rig, sibling.id, "still served").await;
    // The sibling holds the last lease: its park stops the drained process
    // and waits for the result. The stop is not confirmed, so the sibling
    // fails (persisted, as for any unconfirmed stop).
    assert!(rig.kernel.sessions.park(sibling.id).await.is_err());
    assert_eq!(factory.stops.load(Ordering::SeqCst), 1);
    assert!(matches!(
        rig.state(sibling.id).await,
        SessionState::Failed { .. }
    ));
    assert_eq!(rig.state(source.id).await, SessionState::Parked);
    // The old writer may live, so neither thread may load anywhere else.
    for (id, native) in natives {
        let row = rig.kernel.sessions.get(id).await.unwrap();
        assert_eq!(row.native.id, native);
        assert!(person_resumes(&rig.kernel, id).await.is_err());
        assert!(
            rig.kernel
                .sessions
                .fork(&RequestCtx::internal(), id)
                .await
                .is_err()
        );
    }
    assert_eq!(rig.state(source.id).await, SessionState::Parked);
    assert_eq!(factory.starts.load(Ordering::SeqCst), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn closed_connection_park_waits_for_process_stop_result() {
    for stop_error in [false, true] {
        let mut factory = factory(Archive::Hang);
        // It reads its input until it is killed, or until this test ends.
        let (name, arg) = if cfg!(windows) {
            ("findstr", "^")
        } else {
            ("cat", "-")
        };
        let mut program = std::process::Command::new(name);
        let input = std::process::Stdio::piped();
        let mut program = program.arg(arg).stdin(input).spawn().unwrap();
        let config = Arc::get_mut(&mut factory).unwrap();
        config.program = Some(program.id());
        config.stop_error = stop_error;
        config.close_connection_on_close = true;
        factory.stop_gate.hold.store(true, Ordering::SeqCst);
        let rig = Rig::new(drivers(&factory, 64)).await;
        let session = create(&rig).await;
        say(&rig, session.id, "history before the closed connection").await;
        let native = rig.kernel.sessions.get(session.id).await.unwrap().native.id;
        let kernel = Arc::clone(&rig.kernel);
        let mut park = tokio::spawn(async move { kernel.sessions.park(session.id).await });
        factory.stop_gate.wait_started(1).await;
        assert_eq!(factory.stops.load(Ordering::SeqCst), 0);
        // The process remains held. A close must not finish in this state.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut park)
                .await
                .is_err(),
            "park completed before process termination"
        );
        factory.stop_gate.finish(1);
        let result = park.await.unwrap();
        let row = rig.kernel.sessions.get(session.id).await.unwrap();
        assert_eq!(row.native.id, native);
        assert_eq!(factory.stops.load(Ordering::SeqCst), 1);
        if stop_error {
            assert!(result.is_err());
            assert!(matches!(row.state, SessionState::Failed { .. }));
            let text = person_resumes(&rig.kernel, session.id).await.unwrap_err();
            assert!(text.message.starts_with(OLD_PROGRAM), "{text:?}");
        } else {
            result.unwrap();
            assert_eq!(row.state, SessionState::Parked);
        }
        // An unconfirmed stop holds the thread only while that process exists.
        program.kill().unwrap();
        program.wait().unwrap();
        factory.stop_gate.hold.store(false, Ordering::SeqCst);
        person_resumes(&rig.kernel, session.id).await.unwrap();
        say(&rig, session.id, "resume after the stop").await;
        assert_remembers(
            &rig,
            session.id,
            "history before the closed connection | resume after the stop",
        )
        .await;
        rig.kernel.shutdown().await;
    }
}

async fn wait_failed(rig: &Rig, id: SessionId) {
    crate::wait::wait_for("the actor has left", || async {
        (!rig.kernel.sessions.is_live(id)).then_some(())
    })
    .await;
    assert!(matches!(rig.state(id).await, SessionState::Failed { .. }));
}

#[tokio::test]
async fn a_lost_route_keeps_the_thread_refused_while_its_process_serves_a_sibling() {
    let factory = factory(Archive::Hang);
    let (registry, _) = drivers_with(&factory, 64, Duration::from_secs(2));
    let rig = Rig::new(registry).await;
    let (lost, busy) = (create(&rig).await.id, create(&rig).await.id);
    say(&rig, lost, "lost history").await;
    start_running(&rig, busy, GATED_TURN).await;
    let thread = rig.kernel.sessions.get(lost).await.unwrap().native.id;
    factory.connections.lock().unwrap()[0].drop_route(&thread.unwrap());
    wait_failed(&rig, lost).await;
    let text = person_resumes(&rig.kernel, lost).await.unwrap_err();
    assert!(text.message.starts_with(OLD_PROGRAM), "{text:?}");
    rig.kernel.shutdown().await;
}

/// The connection broke, but Fleet saw the program end: nothing holds the thread.
#[tokio::test]
async fn a_failed_session_whose_program_ended_opens_at_once() {
    let factory = factory(Archive::Hang);
    let (registry, driver) = drivers_with(&factory, 64, Duration::from_secs(2));
    let rig = Rig::new(registry).await;
    let id = create(&rig).await.id;
    say(&rig, id, "history").await;
    factory.connections.lock().unwrap()[0].close("synthetic crash");
    wait_failed(&rig, id).await;
    assert_eq!(driver.pool().stats().quarantined, 0);
    person_resumes(&rig.kernel, id).await.unwrap();
    say(&rig, id, "go on").await;
    assert_remembers(&rig, id, "history | go on").await;
}
