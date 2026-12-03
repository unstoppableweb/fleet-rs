//! Canopy aa555b11's shell and hosted scope contracts, with fleet row facts.

use super::*;
use fleet_client::{ConnectOptions, Connector, Discovery, Paths};
use fleet_core::{
    ProjectId, SessionId, Slug, TurnId, WorktreeId,
    event::TurnOutcome,
    model::{
        HarnessKind, HarnessRef, LastTurn, NativeRef, PermissionMode, Project, ProjectSource,
        ProjectState, Session, SessionState, Worktree, WorktreeOrigin, WorktreeReuse,
        WorktreeState,
    },
};
use fleet_protocol::{
    ClientKind, ClientMessage, Codec, Cursor, DaemonInfo, Epoch, EventBody, EventEnvelope,
    Manifest, Page, PageRequest, ProtocolRange, RequestBody, Response, ResponseBody, ServerCodec,
    ServerMessage, SnapshotReason, SubscriptionId, Welcome, WorktreeEntry, handshake::RemoteSecret,
};
use futures::{SinkExt as _, StreamExt as _};
use serde_json::json;
use tokio::{
    net::{UnixListener, UnixStream},
    task::{JoinHandle, JoinSet},
};
use tokio_util::codec::Framed;

const TOKEN: &[u8] = b"tier-zero-fake-daemon-token";

#[derive(Default)]
pub(super) struct Data {
    projects: Vec<Project>,
    trees: Vec<WorktreeEntry>,
    sessions: Vec<Session>,
    during_load: Option<EventBody>,
}

/// What a test changes in the fake daemon while it runs.
#[derive(Default)]
pub(super) struct Control {
    /// While true, the first page of a load waits.
    hold: AtomicBool,
    /// Ends the current daemon connection.
    cut: tokio::sync::Notify,
    /// The connection ends right after it sends the next event.
    cut_after_event: AtomicBool,
}

pub(super) struct Daemon {
    _dir: tempfile::TempDir,
    data: Arc<Mutex<Data>>,
    events: mpsc::Sender<EventBody>,
    active: Arc<AtomicUsize>,
    connects: Arc<AtomicUsize>,
    loads: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    control: Arc<Control>,
    task: JoinHandle<()>,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Daemon {
    pub(super) fn start(env: &Env, data: Data) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("fr-")
            .tempdir_in("/tmp")
            .unwrap();
        let paths = Paths::new(dir.path());
        std::fs::create_dir_all(&paths.run_dir).unwrap();
        std::fs::write(&paths.token, TOKEN).unwrap();
        let listener = UnixListener::bind(&paths.socket).unwrap();
        std::fs::write(
            &paths.discovery,
            serde_json::to_vec(&Discovery {
                pid: 1,
                started_at: Timestamp(0),
                version: "tier0-fake".into(),
                protocol: ProtocolRange::CURRENT,
                socket: paths.socket.clone(),
                mcp_http: None,
            })
            .unwrap(),
        )
        .unwrap();
        let secret = Arc::new(RemoteSecret::generate());
        *env.daemon_connector.lock().unwrap() = Some(Connector::new(
            paths,
            ConnectOptions::new(ClientKind::Remote, "tier0-test").remote(Arc::clone(&secret), None),
        ));
        let data = Arc::new(Mutex::new(data));
        let (events, mut event_rx) = mpsc::channel::<EventBody>(32);
        let active = Arc::new(AtomicUsize::new(0));
        let connects = Arc::new(AtomicUsize::new(0));
        let loads = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let control = Arc::new(Control::default());
        let task = tokio::spawn({
            let data = Arc::clone(&data);
            let active = Arc::clone(&active);
            let connects = Arc::clone(&connects);
            let loads = Arc::clone(&loads);
            let calls = Arc::clone(&calls);
            let control = Arc::clone(&control);
            async move {
                // Only one connection is expected. A bounded event lane crosses
                // reconnects; the test waits for active before emitting changes.
                let mut jobs = JoinSet::new();
                let (forward, _) = tokio::sync::broadcast::channel(2048);
                loop {
                    tokio::select! {
                        result = listener.accept() => {
                            let (stream, _) = result.unwrap();
                            connects.fetch_add(1, Ordering::SeqCst);
                            let data = Arc::clone(&data);
                            let active = Arc::clone(&active);
                            let loads = Arc::clone(&loads);
                            let calls = Arc::clone(&calls);
                            let control = Arc::clone(&control);
                            let secret = Arc::clone(&secret);
                            let events = forward.subscribe();
                            jobs.spawn(async move { serve_daemon(stream, &secret, data, active, loads, calls, &control, events).await; });
                        },
                        Some(event) = event_rx.recv() => { let _ = forward.send(event); },
                        Some(result) = jobs.join_next(), if !jobs.is_empty() => { result.unwrap(); },
                    }
                }
            }
        });
        Self {
            _dir: dir,
            data,
            events,
            active,
            connects,
            loads,
            calls,
            control,
            task,
        }
    }

    async fn emit(&self, event: EventBody) {
        self.events.send(event).await.unwrap();
    }

    /// Stores the row (what a detail read answers) and publishes it.
    async fn upsert(&self, row: &Session) {
        {
            let mut data = self.data.lock().unwrap();
            data.sessions.retain(|old| old.id != row.id);
            data.sessions.push(row.clone());
        }
        self.emit(EventBody::SessionUpserted(row.clone())).await;
    }
}

struct Active(Arc<AtomicUsize>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the fake daemon shares each counter a test reads"
)]
async fn serve_daemon(
    stream: UnixStream,
    secret: &RemoteSecret,
    data: Arc<Mutex<Data>>,
    active: Arc<AtomicUsize>,
    loads: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    control: &Control,
    mut events: tokio::sync::broadcast::Receiver<EventBody>,
) {
    assert_eq!(
        active.fetch_add(1, Ordering::SeqCst),
        0,
        "more than one daemon connection"
    );
    let _active = Active(active);
    let mut io = Framed::new(stream, ServerCodec::pre_auth(Codec::MessagePack));
    let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
        panic!("expected hello");
    };
    assert_eq!(hello.client.kind, ClientKind::Remote);
    assert_eq!(
        hello
            .features
            .iter()
            .map(AsRef::<str>::as_ref)
            .collect::<Vec<_>>(),
        [
            "approval.questions",
            "approval.plan",
            "turn.outcomes",
            "worktree.pull_request"
        ]
    );
    io.codec_mut().set_codec(hello.codec);
    let nonce = fleet_protocol::Nonce::random();
    io.send(ServerMessage::Challenge(fleet_protocol::Challenge {
        nonce,
        server_protocol: ProtocolRange::CURRENT,
    }))
    .await
    .unwrap();
    let Some(Ok(Ok(ClientMessage::Auth(auth)))) = io.next().await else {
        panic!("expected auth");
    };
    let remote = auth.remote.unwrap();
    assert!(secret.verify(&nonce, &remote.proof));
    assert!(
        remote.controller.is_none(),
        "mirror must be a read-only caller"
    );
    io.send(ServerMessage::Welcome(Welcome {
        protocol: 1,
        epoch: Epoch(1),
        daemon: DaemonInfo {
            pid: 1,
            version: "fake".into(),
            started_at: Timestamp(0),
            build: None,
        },
        manifest: Manifest::current(),
    }))
    .await
    .unwrap();
    io.codec_mut()
        .frames_mut()
        .set_max_frame_len(fleet_protocol::MAX_FRAME_LEN);
    let mut subscribed = false;
    let mut seq = 0;
    loop {
        tokio::select! {
            () = control.cut.notified() => break,
            message = io.next() => {
                let Some(Ok(Ok(message))) = message else { break; };
                let ClientMessage::Request(request) = message else {
                    if matches!(message, ClientMessage::Goodbye) { break; }
                    continue;
                };
                calls.fetch_add(1, Ordering::SeqCst);
                let mut during_load = None;
                let body = match request.body {
                    RequestBody::Subscribe { filter, .. } => {
                        assert!(!filter.topics.sessions && !filter.include_deltas && !filter.include_commands && !filter.include_catalogs);
                        assert!(filter.topics.projects && filter.topics.worktrees && filter.topics.session_rows);
                        subscribed = true;
                        ResponseBody::Subscribed { sub: SubscriptionId(1), cursor: Cursor { epoch: Epoch(1), seq } }
                    },
                    RequestBody::ListProjects { page } => {
                        assert!(subscribed, "list raced ahead of subscribe");
                        assert_eq!(page.limit, 500);
                        if page.after.is_none() {
                            while control.hold.load(Ordering::SeqCst) { tokio::time::sleep(Duration::from_millis(10)).await; }
                            loads.fetch_add(1, Ordering::SeqCst);
                            during_load = data.lock().unwrap().during_load.take();
                        }
                        ResponseBody::Projects(page_of(&data.lock().unwrap().projects, &page))
                    },
                    RequestBody::ListWorktrees { project, page, .. } => { assert!(subscribed && project.is_none()); assert_eq!(page.limit, 500); ResponseBody::Worktrees(page_of(&data.lock().unwrap().trees, &page)) },
                    RequestBody::ListSessions { filter, page } => { assert!(subscribed && filter.top_level && !filter.include_hidden); assert_eq!(page.limit, 500); ResponseBody::Sessions(page_of(&data.lock().unwrap().sessions, &page)) },
                    RequestBody::Unsubscribe { .. } => continue,
                    _ => panic!("mirror used a method outside its read set"),
                };
                if io.send(ServerMessage::Response(Response::ok(request.id, body))).await.is_err() { break; }
                if let Some(event) = during_load { seq += 1; if io.send(envelope(event, seq)).await.is_err() { break; } }
            },
            event = events.recv(), if subscribed => {
                let Ok(event) = event else { break; };
                seq += 1;
                if io.send(envelope(event, seq)).await.is_err() { break; }
                if control.cut_after_event.swap(false, Ordering::SeqCst) { break; }
            },
        }
    }
}

fn envelope(body: EventBody, seq: u64) -> ServerMessage {
    ServerMessage::Event(EventEnvelope {
        sub: SubscriptionId(1),
        cursor: Cursor {
            epoch: Epoch(1),
            seq,
        },
        body,
    })
}

fn page_of<T: Clone>(rows: &[T], page: &PageRequest) -> Page<T> {
    let offset = page
        .after
        .as_ref()
        .map_or(0, |cursor| cursor.parse::<usize>().unwrap());
    let end = (offset + 500).min(rows.len());
    Page {
        items: rows[offset..end].to_vec(),
        next: (end < rows.len()).then(|| end.to_string()),
    }
}

pub(super) fn fixture() -> Data {
    let project = Project {
        id: "prj_00000000000000000000000000".parse().unwrap(),
        slug: Slug::parse("repo-test").unwrap(),
        name: "Repo".into(),
        source: ProjectSource::Local {
            path: "/repo".into(),
        },
        mirror_path: "/mirror".into(),
        local_repo: Some("/repo".into()),
        default_branch: "main".into(),
        state: ProjectState::Ready,
        created_at: Timestamp(0),
        rank: None,
        reuse: WorktreeReuse::default(),
    };
    let worktree = Worktree {
        pinned: false,
        id: "wt_00000000000000000000000000".parse().unwrap(),
        project_id: project.id,
        slug: Slug::parse("task-test").unwrap(),
        branch: "main".into(),
        base_ref: "main".into(),
        base_branch: None,
        path: "/repo/task".into(),
        state: WorktreeState::Ready,
        created_at: Timestamp(0),
        origin: WorktreeOrigin::Owned,
        label: None,
        rank: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    };
    Data {
        projects: vec![project],
        trees: vec![WorktreeEntry {
            worktree,
            status: None,
            diff_provenance: None,
            pull_request: None,
        }],
        ..Data::default()
    }
}

/// The fixture with 5,000 worktrees in one project.
fn big() -> Data {
    let mut data = fixture();
    for _ in 0..4999 {
        let mut tree = data.trees[0].clone();
        tree.worktree.id = WorktreeId::new();
        data.trees.push(tree);
    }
    data
}

fn session(tree: &Worktree) -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        background: Vec::new(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        native_sign_in: None,
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: Some(tree.project_id),
        worktree_id: Some(tree.id),
        cwd: tree.path.clone(),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "chat".into(),
        state: SessionState::Idle,
        native: NativeRef::default(),
        created_at: Timestamp(0),
        last_active_at: Timestamp(0),
        tab_order: 0,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

fn id<T: std::str::FromStr<Err: std::fmt::Debug>>(prefix: &str, n: u32) -> T {
    format!("{prefix}_{n:025}0").parse().unwrap()
}

const AT: Timestamp = Timestamp(1_700_000_000_000);
const ENDED: Timestamp = Timestamp(1_700_000_060_000);

/// The summaries golden's rows (`fixtures/tier0-summaries.json`): two
/// projects with a worktree each; a running turn, a turn waiting for an
/// approval with an open question, background work, a named model, an
/// ended turn; a hidden row and a delegate child, which have no summary.
/// The ended turn and the open question send nothing yet.
fn chats() -> Data {
    let mut data = fixture();
    let mut project = data.projects[0].clone();
    project.id = id("prj", 1);
    project.name = "Other".into();
    let mut tree = data.trees[0].clone();
    tree.worktree.id = id("wt", 1);
    tree.worktree.project_id = project.id;
    data.projects.push(project);
    data.trees.push(tree);
    let trees = [
        data.trees[0].worktree.clone(),
        data.trees[1].worktree.clone(),
    ];
    for n in 1..=9 {
        let mut row = session(&trees[usize::from(n > 3 && n < 8)]);
        row.id = id("ses", n);
        row.root = row.id;
        row.title = format!("chat {n}").into();
        row.last_active_at = AT;
        match n {
            1 => {
                row.last_turn = Some(LastTurn::new(TurnId::new(), ENDED, &TurnOutcome::Completed));
            }
            2 => {
                row.model = Some("sonnet".into());
                row.state = SessionState::Running {
                    turn: TurnId::new(),
                };
            }
            3 => {
                row.state = SessionState::AwaitingApproval {
                    turn: TurnId::new(),
                };
                row.open_questions = 1;
            }
            5 => {
                row.background = vec![
                    serde_json::from_value(
                        json!({"id": "job", "description": "build", "started_at": 0}),
                    )
                    .unwrap(),
                ];
            }
            4 | 6 | 7 => {}
            8 => row.hidden = true,
            _ => row.parent = Some(id("ses", 1)),
        }
        data.sessions.push(row);
    }
    data
}

/// Canopy's chat summary contract for every scope a hosted MCP read sends
/// (`includeChatSummaries` with no scope, a workspace, a worktree), from
/// the mirror only: repeat reads call the daemon no more.
#[tokio::test]
async fn chat_summary_goldens_cover_every_scope() {
    let (env, host, controller) = setup().await;
    let daemon = Daemon::start(&env, chats());
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, 1022).await;
    let golden: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("fixtures/tier0-summaries.json")).unwrap();
    let all = json!({"includeChatSummaries": true});
    let only = |key: &str, value: &str| -> serde_json::Value {
        golden
            .iter()
            .filter(|summary| summary[key] == value)
            .cloned()
            .collect()
    };
    let (p0, w0, p1, w1) = (
        "prj_00000000000000000000000000",
        "wt_00000000000000000000000000",
        "prj_00000000000000000000000010",
        "wt_00000000000000000000000010",
    );
    // The first read waits for the view, so the load's calls are done.
    snapshot(&rpc, all.clone()).await;
    let calls = daemon.calls.load(Ordering::SeqCst);
    for _ in 0..3 {
        for (args, summaries) in [
            (all.clone(), json!(golden)),
            (
                json!({"includeChatSummaries": true, "workspaceLocalId": p1}),
                only("workspaceLocalId", p1),
            ),
            (
                json!({"includeChatSummaries": true, "workspaceLocalId": p0, "worktreeLocalId": w0}),
                only("worktreeLocalId", w0),
            ),
            (
                json!({"includeChatSummaries": true, "worktreeLocalId": w1}),
                only("worktreeLocalId", w1),
            ),
            (
                json!({"includeChatSummaries": true, "workspaceLocalId": p1, "worktreeLocalId": w0}),
                json!([]),
            ),
            (json!({"includeChatSummaries": false}), json!([])),
            // Fleet has no standalone chats: such a selector gets no summary.
            (
                json!({"includeChatSummaries": true, "standaloneChatLocalId": "chat"}),
                json!([]),
            ),
            (
                json!({"workspaceLocalId": p0, "worktreeLocalId": w0}),
                json!([]),
            ),
            (json!({}), json!([])),
        ] {
            assert_eq!(
                snapshot(&rpc, args.clone()).await["chatSummaries"],
                summaries,
                "args: {args}"
            );
        }
    }
    assert_eq!(
        daemon.calls.load(Ordering::SeqCst),
        calls,
        "a snapshot called the daemon"
    );
    finish(host, controller).await;
}

/// A read woken by a stale push sees the change it announces: at turn start
/// and at turn end.
#[tokio::test]
async fn a_read_woken_by_a_stale_push_sees_the_change() {
    let (env, host, controller) = setup().await;
    let (data, mut row) = one_chat();
    let tree = data.trees[0].worktree.clone();
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, mut events) = browser(&env, &controller).await;
    let args = json!({"includeChatSummaries": true, "worktreeLocalId": tree.id.to_string()});
    snapshot(&rpc, args.clone()).await;
    stale(&mut events).await;
    let mut woken = async || {
        stale(&mut events).await;
        snapshot(&rpc, args.clone()).await["chatSummaries"][0].clone()
    };
    let turn = TurnId::new();
    row.state = SessionState::Running { turn };
    daemon.upsert(&row).await;
    let summary = woken().await;
    assert_eq!(summary["turnActive"], true);
    assert_eq!(summary["turnPhase"], "foreground");
    row.state = SessionState::Idle;
    row.last_turn = Some(LastTurn::new(turn, ENDED, &TurnOutcome::Completed));
    daemon.upsert(&row).await;
    let summary = woken().await;
    assert_eq!(summary["turnActive"], false);
    assert_eq!(summary["turnPhase"], "idle");
    finish(host, controller).await;
}

/// One worktree with one idle session, as stored by the fake daemon.
fn one_chat() -> (Data, Session) {
    let mut data = fixture();
    let row = session(&data.trees[0].worktree);
    data.sessions.push(row.clone());
    (data, row)
}

/// A stale push that is due when the mirror loses its view does not go out:
/// the change it announces waits for the next view, whose push carries it.
#[tokio::test]
async fn a_due_stale_push_waits_for_the_next_view() {
    let (env, host, controller) = setup().await;
    let daemon = Daemon::start(&env, fixture());
    pair(&env, &controller).await;
    let (rpc, mut events) = browser(&env, &controller).await;
    snapshot(&rpc, json!({})).await;
    stale(&mut events).await;
    // A change that marks the push due, then the connection ends with it;
    // the reload that follows waits.
    daemon.control.hold.store(true, Ordering::SeqCst);
    daemon.control.cut_after_event.store(true, Ordering::SeqCst);
    let mut project = daemon.data.lock().unwrap().projects[0].clone();
    project.name = "Before the cut".into();
    daemon.data.lock().unwrap().projects[0] = project.clone();
    daemon.emit(EventBody::ProjectUpserted(project)).await;
    wait(|| daemon.connects.load(Ordering::SeqCst) == 2).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), events.recv())
            .await
            .is_err(),
        "a stale push went out while the mirror had no view"
    );
    daemon.control.hold.store(false, Ordering::SeqCst);
    stale(&mut events).await;
    assert_eq!(
        snapshot(&rpc, json!({})).await["workspaces"][0]["name"],
        "Before the cut"
    );
    finish(host, controller).await;
}

/// A summary title holds at most 60 characters of the session's title,
/// whole characters, as the daemon derives a title from a prompt: a long
/// explicit title cannot push the summaries answer over the relay limit.
#[tokio::test]
async fn a_long_title_is_cut_to_60_whole_characters() {
    let (env, host, controller) = setup().await;
    let (mut data, mut row) = one_chat();
    row.title = "🦀".repeat(100_000).into();
    data.sessions[0] = row;
    let _daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _events) = browser(&env, &controller).await;
    let shell = snapshot(&rpc, json!({"includeChatSummaries": true})).await;
    assert_eq!(shell["chatSummaries"][0]["title"], "🦀".repeat(60));
    finish(host, controller).await;
}

pub(super) async fn snapshot(rpc: &RpcHandle, args: serde_json::Value) -> serde_json::Value {
    ask(
        rpc,
        "ipc.invoke",
        Value::object([
            ("channel", Value::from("desktop:session-snapshot")),
            ("args", Value::Array(vec![args.into()])),
        ]),
    )
    .await
    .unwrap()
    .to_json()
}

struct Pushes(mpsc::Sender<(String, Value)>);
impl Handler for Pushes {
    fn request(
        &self,
        method: String,
        _: Value,
    ) -> impl Future<Output = Result<Value, RemoteError>> + Send {
        std::future::ready(Err(RemoteError::unknown_method(&method)))
    }
    fn event(&self, name: String, payload: Value) {
        self.0.try_send((name, payload)).unwrap();
    }
}

fn capture(incoming: IncomingSession) -> (RpcHandle, mpsc::Receiver<(String, Value)>) {
    let (events, rx) = mpsc::channel(32);
    (
        rpc::spawn(
            incoming.secure_session,
            incoming.inbound,
            Pushes(events),
            RpcOptions::default(),
        ),
        rx,
    )
}

async fn browser(
    env: &Env,
    controller: &Controller,
) -> (RpcHandle, mpsc::Receiver<(String, Value)>) {
    let incoming = controller
        .connect_raw(
            env.identity.device_id(),
            Purpose::Control,
            Some(*env.identity.public_key()),
        )
        .await
        .unwrap();
    let (rpc, events) = capture(incoming);
    ask(&rpc, "session.hello", hello_kind(1022, controller.kind()))
        .await
        .unwrap();
    (rpc, events)
}

async fn stale(events: &mut mpsc::Receiver<(String, Value)>) {
    let (name, payload) = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(name, "ipc.push");
    assert_eq!(
        payload.to_json(),
        json!({"channel": "desktop:session-snapshot-stale", "args": []})
    );
}

#[tokio::test]
async fn snapshot_goldens_cover_browser_and_every_hosted_parameter() {
    for kind in [DeviceKind::Browser, DeviceKind::Hosted] {
        golden_for_kind(kind).await;
    }
}

async fn golden_for_kind(kind: DeviceKind) {
    let (env, host, controller) = setup_kind(kind).await;
    let daemon = Daemon::start(&env, fixture());
    pair(&env, &controller).await;
    let child = if kind == DeviceKind::Hosted {
        Some(Controller::new(&env.stub, kind).await.unwrap())
    } else {
        None
    };
    let (rpc, _) = if let Some(child) = &child {
        delegated_control(&env, &controller, child, now_ms() + 60_000).await
    } else {
        control(&env, &controller, 1022).await
    };
    let golden: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/tier0-shell.json")).unwrap();
    for args in [
        json!({}),
        json!({"includeChatSummaries": true}),
        json!({"workspaceLocalId": "prj_00000000000000000000000000"}),
        json!({"worktreeLocalId": "wt_00000000000000000000000000"}),
        json!({"standaloneChatLocalId": "unused-chat"}),
        json!({"includeChatSummaries": true, "workspaceLocalId": "prj_00000000000000000000000000", "worktreeLocalId": "wt_00000000000000000000000000"}),
    ] {
        assert_eq!(snapshot(&rpc, args.clone()).await, golden, "args: {args}");
    }
    assert_eq!(daemon.connects.load(Ordering::SeqCst), 1);
    let calls = daemon.calls.load(Ordering::SeqCst);
    for _ in 0..10 {
        assert_eq!(snapshot(&rpc, json!({})).await, golden);
    }
    assert_eq!(
        daemon.calls.load(Ordering::SeqCst),
        calls,
        "read called the daemon"
    );
    assert_eq!(
        snapshot(&rpc, json!({"workspaceLocalId": "missing"})).await["workspaces"],
        json!([])
    );
    for channel_name in [
        "projects:load",
        "chat:command",
        "worktree:create",
        "file:read-content",
        "desktop:session-snapshot-stale",
    ] {
        error_code(
            ask(&rpc, "ipc.invoke", channel(channel_name)).await,
            rpc::codes::CHANNEL_UNAVAILABLE,
        );
    }
    let before = daemon.loads.load(Ordering::SeqCst);
    ask(
        &rpc,
        "ipc.invoke",
        channel("desktop:session-snapshot-invalidate"),
    )
    .await
    .unwrap();
    wait(|| daemon.loads.load(Ordering::SeqCst) > before).await;
    finish(host, controller).await;
    wait(|| daemon.active.load(Ordering::SeqCst) == 0).await;
}

#[tokio::test]
async fn pages_every_row_reconciles_removal_during_loading_and_reloads() {
    let (env, host, controller) = setup().await;
    let mut data = fixture();
    let removed = data.projects[0].id;
    for _ in 0..501 {
        let mut project = data.projects[0].clone();
        project.id = ProjectId::new();
        let mut tree = data.trees[0].clone();
        tree.worktree.id = WorktreeId::new();
        tree.worktree.project_id = project.id;
        data.projects.push(project);
        data.trees.push(tree);
    }
    data.during_load = Some(EventBody::ProjectRemoved { id: removed });
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, 1022).await;
    let shell = snapshot(&rpc, json!({})).await;
    assert_eq!(shell["workspaces"].as_array().unwrap().len(), 501);
    assert_eq!(shell["worktrees"].as_array().unwrap().len(), 501);
    assert!(
        shell["workspaces"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["localId"] != removed.to_string())
    );
    assert_eq!(daemon.connects.load(Ordering::SeqCst), 1);
    {
        let mut data = daemon.data.lock().unwrap();
        data.projects.retain(|project| project.id != removed);
        data.trees
            .retain(|entry| entry.worktree.project_id != removed);
        data.projects[0].name = "Reloaded".into();
    }
    let before = daemon.loads.load(Ordering::SeqCst);
    daemon
        .emit(EventBody::SnapshotRequired {
            reason: SnapshotReason::Lagged,
        })
        .await;
    wait(|| daemon.loads.load(Ordering::SeqCst) > before).await;
    // The old view is served until the reload is ready.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let shell = snapshot(&rpc, json!({})).await;
            if shell["workspaces"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["name"] == "Reloaded")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reloaded view was not served within ten seconds");
    assert_eq!(
        daemon.connects.load(Ordering::SeqCst),
        1,
        "reload opened a second socket"
    );
    finish(host, controller).await;
    wait(|| daemon.active.load(Ordering::SeqCst) == 0).await;
}

#[tokio::test]
async fn stale_pushes_follow_projects_worktrees_and_top_level_turns_and_coalesce() {
    let (env, host, controller) = setup().await;
    let daemon = Daemon::start(&env, fixture());
    pair(&env, &controller).await;
    let (rpc, mut events) = browser(&env, &controller).await;
    snapshot(&rpc, json!({})).await;
    stale(&mut events).await;
    let mut project = daemon.data.lock().unwrap().projects[0].clone();
    project.name = "Changed project".into();
    daemon.emit(EventBody::ProjectUpserted(project)).await;
    stale(&mut events).await;
    assert_eq!(
        snapshot(&rpc, json!({})).await["workspaces"][0]["name"],
        "Changed project"
    );
    let mut tree = daemon.data.lock().unwrap().trees[0].worktree.clone();
    tree.label = fleet_core::WorktreeLabel::parse("Changed task").unwrap();
    daemon.emit(EventBody::WorktreeUpserted(tree.clone())).await;
    stale(&mut events).await;
    assert_eq!(
        snapshot(&rpc, json!({})).await["worktrees"][0]["label"],
        "Changed task"
    );
    let mut row = session(&tree);
    row.state = SessionState::Running {
        turn: TurnId::new(),
    };
    daemon.upsert(&row).await;
    stale(&mut events).await;
    assert_eq!(
        snapshot(&rpc, json!({})).await["worktrees"][0]["isStreaming"],
        true
    );
    row.state = SessionState::AwaitingApproval {
        turn: TurnId::new(),
    };
    daemon.upsert(&row).await;
    stale(&mut events).await;
    assert_eq!(
        snapshot(&rpc, json!({})).await["worktrees"][0]["awaitingApproval"],
        true
    );
    row.state = SessionState::Idle;
    daemon.upsert(&row).await;
    stale(&mut events).await;
    let shell = snapshot(&rpc, json!({})).await;
    assert_eq!(shell["worktrees"][0]["isStreaming"], false);
    assert_eq!(shell["worktrees"][0]["awaitingApproval"], false);
    row.parent = Some(SessionId::new());
    row.id = SessionId::new();
    row.state = SessionState::Running {
        turn: TurnId::new(),
    };
    daemon.upsert(&row).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(550), events.recv())
            .await
            .is_err(),
        "a delegated child staled the shell"
    );
    for _ in 0..20 {
        daemon.emit(EventBody::WorktreeUpserted(tree.clone())).await;
    }
    stale(&mut events).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(550), events.recv())
            .await
            .is_err(),
        "burst did not coalesce"
    );
    daemon
        .emit(EventBody::WorktreeRemoved {
            id: tree.id,
            project: tree.project_id,
        })
        .await;
    stale(&mut events).await;
    assert_eq!(snapshot(&rpc, json!({})).await["worktrees"], json!([]));
    finish(host, controller).await;
}

/// A stale push goes out only after the mirror holds the new state. A lost
/// daemon connection clears the view; no push goes out until a reload has
/// made a new one, and the read that the push wakes sees the change.
#[tokio::test]
async fn no_stale_push_goes_out_before_a_new_view_exists() {
    let (env, host, controller) = setup().await;
    let daemon = Daemon::start(&env, fixture());
    pair(&env, &controller).await;
    let (rpc, mut events) = browser(&env, &controller).await;
    snapshot(&rpc, json!({})).await;
    stale(&mut events).await;
    daemon.control.hold.store(true, Ordering::SeqCst);
    daemon.data.lock().unwrap().projects[0].name = "After reconnect".into();
    daemon.control.cut.notify_one();
    // The mirror connected again; its load waits.
    wait(|| daemon.connects.load(Ordering::SeqCst) == 2).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), events.recv())
            .await
            .is_err(),
        "a stale push went out while the mirror had no view"
    );
    daemon.control.hold.store(false, Ordering::SeqCst);
    stale(&mut events).await;
    assert_eq!(
        snapshot(&rpc, json!({})).await["workspaces"][0]["name"],
        "After reconnect"
    );
    finish(host, controller).await;
}

#[tokio::test]
async fn only_eligible_sessions_open_the_mirror_and_receive_pushes() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let daemon = Daemon::start(&env, fixture());
    assert_eq!(env.daemon_calls.load(Ordering::SeqCst), 0);
    let pairing = root
        .connect_raw(env.identity.device_id(), Purpose::Pair, None)
        .await
        .unwrap();
    let (pair_rpc, mut pair_events) = capture(pairing);
    ask(
        &pair_rpc,
        "session.hello",
        hello_kind(1022, DeviceKind::Hosted),
    )
    .await
    .unwrap();
    pair(&env, &root).await;
    let raw = root
        .connect_raw(env.identity.device_id(), Purpose::Control, None)
        .await
        .unwrap();
    let (root_rpc, mut root_events) = capture(raw);
    ask(
        &root_rpc,
        "session.hello",
        hello_kind(1022, DeviceKind::Hosted),
    )
    .await
    .unwrap();
    error_code(
        ask(&root_rpc, "ipc.invoke", channel("desktop:session-snapshot")).await,
        rpc::codes::CHANNEL_UNAVAILABLE,
    );
    assert_eq!(env.daemon_calls.load(Ordering::SeqCst), 0);
    let browser_controller = Controller::new(&env.stub, DeviceKind::Browser)
        .await
        .unwrap();
    pair(&env, &browser_controller).await;
    let raw = browser_controller
        .connect_raw(env.identity.device_id(), Purpose::Control, None)
        .await
        .unwrap();
    let (browser_rpc, mut browser_events) = capture(raw);
    error_code(
        ask(
            &browser_rpc,
            "ipc.invoke",
            channel("desktop:session-snapshot"),
        )
        .await,
        rpc::codes::PROTOCOL_MISMATCH,
    );
    assert_eq!(env.daemon_calls.load(Ordering::SeqCst), 0);
    assert_eq!(daemon.connects.load(Ordering::SeqCst), 0);
    ask(
        &browser_rpc,
        "session.hello",
        hello_kind(1022, DeviceKind::Browser),
    )
    .await
    .unwrap();
    snapshot(&browser_rpc, json!({})).await;
    stale(&mut browser_events).await;
    let raw = browser_controller
        .connect_raw(env.identity.device_id(), Purpose::Control, None)
        .await
        .unwrap();
    let (before_hello, mut before_hello_events) = capture(raw);
    error_code(
        ask(
            &before_hello,
            "ipc.invoke",
            channel("desktop:session-snapshot"),
        )
        .await,
        rpc::codes::PROTOCOL_MISMATCH,
    );
    let project = daemon.data.lock().unwrap().projects[0].clone();
    daemon.emit(EventBody::ProjectUpserted(project)).await;
    stale(&mut browser_events).await;
    assert!(before_hello_events.try_recv().is_err());
    assert!(pair_events.try_recv().is_err());
    assert!(root_events.try_recv().is_err());
    assert_eq!(daemon.connects.load(Ordering::SeqCst), 1);
    env.revoke_failed.store(true, Ordering::SeqCst);
    error_code(
        ask(&browser_rpc, "pair.revoke", Value::Object(Vec::new())).await,
        "remote_revoke_failed",
    );
    // The pin is already refused. Its failed save must not keep the mirror
    // alive while this controller leaves the connection otherwise idle.
    wait(|| daemon.active.load(Ordering::SeqCst) == 0).await;
    browser_rpc.close(CloseReason::Shutdown);
    browser_rpc.closed().await;
    wait(|| daemon.active.load(Ordering::SeqCst) == 0).await;
    assert_eq!(daemon.connects.load(Ordering::SeqCst), 1);
    // The remaining pairing and root sessions do not restart it.
    ask(
        &root_rpc,
        "ipc.invoke",
        channel("remote-control:install-id"),
    )
    .await
    .unwrap();
    assert_eq!(env.daemon_calls.load(Ordering::SeqCst), 1);
    finish(host, root).await;
    drop(browser_controller);
}

#[cfg(feature = "perf")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "scale measurement; run once with the shared cargo slot"]
#[expect(
    clippy::print_stdout,
    clippy::cast_precision_loss,
    reason = "opt-in benchmark reports its measured costs as rates"
)]
async fn scale_snapshot_and_outbound_budget() {
    use fleet_remote::perf;
    // A small byte budget, so this burst is paced by it in any build.
    const BYTES: f64 = 512.0 * 1024.0;
    const FRAMES: f64 = 2000.0;
    const SESSIONS: usize = 1000;
    perf::set_budget(BYTES, FRAMES);
    let (env, host, controller) = setup().await;
    // One idle session in each of the first 1,000 worktrees.
    let mut data = big();
    let mut rows: Vec<Session> = data.trees[..SESSIONS]
        .iter()
        .map(|tree| session(&tree.worktree))
        .collect();
    data.sessions.clone_from(&rows);
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    // Keep the event receivers: the host ends each session at stop.
    let (rpc, events) = control(&env, &controller, 1022).await;
    let mut receivers = vec![events];
    let all = json!({"includeChatSummaries": true});
    let started = std::time::Instant::now();
    let initial = snapshot(&rpc, all.clone()).await;
    let load = started.elapsed();
    assert_eq!(initial["worktrees"].as_array().unwrap().len(), 5000);
    assert_eq!(initial["chatSummaries"].as_array().unwrap().len(), SESSIONS);
    let bytes = serde_json::to_vec(&initial).unwrap().len();
    let started = std::time::Instant::now();
    let cached = snapshot(&rpc, all.clone()).await;
    let refresh = started.elapsed();
    assert_eq!(cached, initial);
    let mut controllers = Vec::new();
    let mut sessions = vec![rpc.clone()];
    for _ in 0..2 {
        let other = Controller::new(&env.stub, DeviceKind::Browser)
            .await
            .unwrap();
        pair(&env, &other).await;
        let (session, events) = control(&env, &other, 1022).await;
        sessions.push(session);
        receivers.push(events);
        controllers.push(other);
    }
    let calls = daemon.calls.load(Ordering::SeqCst);
    // Let the bucket refill to its one second of credit, then measure.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    perf::take();
    let started = std::time::Instant::now();
    let mut burst = JoinSet::new();
    for session in &sessions {
        for _ in 0..8 {
            let (session, all) = (session.clone(), all.clone());
            burst.spawn(async move { snapshot(&session, all).await });
        }
    }
    while let Some(shell) = burst.join_next().await {
        assert_eq!(shell.unwrap(), initial);
    }
    let elapsed = started.elapsed();
    let stats = perf::take();
    assert_eq!(daemon.calls.load(Ordering::SeqCst), calls);
    assert_eq!(daemon.connects.load(Ordering::SeqCst), 1);
    let answers = stats.sends.iter().filter(|sent| sent.bytes > 1024).count();
    let framed = stats.sends.iter().map(|sent| sent.bytes).max().unwrap();
    assert_eq!(answers, 24, "every burst answer was sent once");
    let first = stats.sends.first().unwrap().at;
    let last = stats.sends.last().unwrap().at;
    let span = last.duration_since(first).as_secs_f64();
    let sent: usize = stats.sends.iter().map(|sent| sent.bytes).sum();
    let frames: usize = stats.sends.iter().map(|sent| sent.frames).sum();
    // Independent bound: one second of credit, then the configured rate,
    // counted from the burst's start: the bucket holds at most a second of
    // credit then. (From the first send it would miss that send's own
    // latency after its reservation, which the later sends do not wait.)
    let mut total = 0;
    for record in &stats.sends {
        total += record.bytes;
        let at = record.at.duration_since(started).as_secs_f64();
        assert!(
            total as f64 <= BYTES * (at + 1.0) + 1.0,
            "byte budget exceeded"
        );
    }
    assert!(
        sent as f64 > 1.5 * BYTES,
        "the burst must exceed the bucket's credit to measure its rate"
    );
    assert!(
        span >= (sent as f64 - BYTES) / BYTES * 0.95,
        "the burst finished faster than the budget allows"
    );
    assert!(stats.queue_peak <= 128, "queue peak {}", stats.queue_peak);
    assert_eq!(
        stats.answer_peak, 4,
        "the burst must fill the served answers"
    );
    println!(
        "5000 worktrees: JSON snapshot={bytes} bytes, framed snapshot={} bytes; initial load={load:?}; cached refresh={refresh:?}; burst of 24 from 3 controllers={elapsed:?} at a budget of {BYTES} B/s and {FRAMES} frames/s: sent {sent} bytes and {frames} frames in {span:.3}s, rate after the credit={:.0} B/s, frame rate={:.0}/s; host queue peak={} of 128; served answers peak={} of 4",
        framed,
        (sent as f64 - BYTES) / span,
        frames as f64 / span,
        stats.queue_peak,
        stats.answer_peak,
    );
    // Every session starts a turn at once. The summaries follow the rows
    // alone: no daemon call per row change, none per snapshot.
    let calls = daemon.calls.load(Ordering::SeqCst);
    let started = std::time::Instant::now();
    for row in &mut rows {
        row.state = SessionState::Running {
            turn: TurnId::new(),
        };
        daemon.upsert(row).await;
    }
    let active = |shell: &serde_json::Value| {
        shell["chatSummaries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|summary| summary["turnActive"] == true)
            .count()
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        while active(&snapshot(&rpc, all.clone()).await) < SESSIONS {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("every turn start was served within 30 s");
    let served_in = started.elapsed();
    assert_eq!(
        daemon.calls.load(Ordering::SeqCst),
        calls,
        "a row change or a snapshot called the daemon"
    );
    println!("{SESSIONS} turn starts: every one served in {served_in:?}, no daemon call");
    finish(host, controller).await;
    drop((controllers, receivers));
}

#[tokio::test]
async fn diff_pr_and_visible_session_activity_survive_incremental_updates() {
    use fleet_core::{
        model::{DiffStats, LineDelta, WorktreeStatus},
        pull_request::{
            ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState,
        },
    };
    let (env, host, controller) = setup().await;
    let mut data = fixture();
    data.trees[0].status = Some(WorktreeStatus {
        diff: Some(DiffStats {
            base: "main".into(),
            committed: LineDelta {
                added: 7,
                removed: 3,
                files: 2,
            },
            uncommitted: LineDelta {
                added: 5,
                removed: 2,
                files: 1,
            },
            untracked_capped: false,
        }),
        ..WorktreeStatus::default()
    });
    data.trees[0].pull_request = Some(Box::new(PullRequest {
        number: 7,
        url: "https://example.test/pull/7".into(),
        title: "Fix".into(),
        state: PullRequestState::Draft,
        merge_queue: Some(MergeQueueEntry {
            position: Some(2),
            phase: MergeQueuePhase::AwaitingChecks,
            eta_secs: None,
            enqueued_at: None,
        }),
        checks: Some(ChecksState::Pending),
        body_preview: String::new(),
        author: None,
        updated_at: Timestamp(0),
        base_ref: "main".into(),
    }));
    let mut a = session(&data.trees[0].worktree);
    a.state = SessionState::Running {
        turn: TurnId::new(),
    };
    let mut b = session(&data.trees[0].worktree);
    b.state = SessionState::AwaitingApproval {
        turn: TurnId::new(),
    };
    data.sessions = vec![a.clone(), b.clone()];
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, mut events) = browser(&env, &controller).await;
    let shell = snapshot(&rpc, json!({})).await;
    let row = &shell["worktrees"][0];
    assert_eq!(row["diffStats"], json!({"insertions": 12, "deletions": 5}));
    assert_eq!(row["isStreaming"], true);
    assert_eq!(row["awaitingApproval"], true);
    let pr = &row["lastKnownPrStatus"]["repos"][0];
    assert_eq!(pr["repoId"], "prj_00000000000000000000000000");
    assert_eq!(pr["repoName"], "Repo");
    assert_eq!(
        pr["status"],
        json!({"prNumber": 7, "prUrl": "https://example.test/pull/7", "title": "Fix", "state": "draft", "checkStatus": "pending", "reviewStatus": "none", "hasConflicts": false, "commentCount": 0, "updatedAt": "1970-01-01T00:00:00.000Z", "mergeQueue": {"inQueue": true, "phase": "awaiting_checks", "position": 2}})
    );
    assert!(
        row["lastKnownPrStatus"]["lastCheckedAt"]
            .as_str()
            .unwrap()
            .parse::<jiff::Timestamp>()
            .is_ok()
    );
    stale(&mut events).await;
    a.hidden = true;
    daemon.emit(EventBody::SessionUpserted(a)).await;
    stale(&mut events).await;
    assert_eq!(
        snapshot(&rpc, json!({})).await["worktrees"][0]["isStreaming"],
        true,
        "other visible turn was lost"
    );
    b.hidden = true;
    daemon.emit(EventBody::SessionUpserted(b)).await;
    stale(&mut events).await;
    let shell = snapshot(&rpc, json!({})).await;
    assert_eq!(shell["worktrees"][0]["isStreaming"], false);
    assert_eq!(shell["worktrees"][0]["awaitingApproval"], false);
    let tree = daemon.data.lock().unwrap().trees[0].worktree.clone();
    daemon
        .emit(EventBody::WorktreePullRequest {
            id: tree.id,
            project: tree.project_id,
            pull_request: None,
        })
        .await;
    stale(&mut events).await;
    assert!(
        snapshot(&rpc, json!({})).await["worktrees"][0]
            .get("lastKnownPrStatus")
            .is_none()
    );
    finish(host, controller).await;
}

#[tokio::test]
async fn an_unready_mirror_answers_unavailable_within_five_seconds() {
    let (env, host, controller) = setup().await;
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, 1022).await;
    let result = rpc
        .request(
            "ipc.invoke",
            channel("desktop:session-snapshot"),
            RequestTimeout::After(Duration::from_secs(7)),
        )
        .await;
    error_code(result, "remote_snapshot_unavailable");
    // The session still serves the Tier 0 channels that need no ready view.
    assert!(
        ask(
            &rpc,
            "ipc.invoke",
            channel("desktop:session-snapshot-invalidate")
        )
        .await
        .is_ok()
    );
    finish(host, controller).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalidate_flood_neither_starves_readers_nor_floods_the_daemon() {
    let (env, host, flooder) = setup().await;
    let daemon = Daemon::start(&env, big());
    pair(&env, &flooder).await;
    let (flood_rpc, _) = control(&env, &flooder, 1022).await;
    snapshot(&flood_rpc, json!({})).await;
    let reader = Controller::new(&env.stub, DeviceKind::Browser)
        .await
        .unwrap();
    pair(&env, &reader).await;
    let (rpc, _) = control(&env, &reader, 1022).await;
    snapshot(&rpc, json!({})).await;
    let before = daemon.loads.load(Ordering::SeqCst);
    let flood_for = Duration::from_secs(3);
    let flood = tokio::spawn(async move {
        let started = std::time::Instant::now();
        let mut sent = 0;
        while started.elapsed() < flood_for {
            ask(
                &flood_rpc,
                "ipc.invoke",
                channel("desktop:session-snapshot-invalidate"),
            )
            .await
            .unwrap();
            sent += 1;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sent
    });
    let started = std::time::Instant::now();
    let mut reads = 0;
    while started.elapsed() < flood_for {
        let asked = std::time::Instant::now();
        let shell = snapshot(&rpc, json!({})).await;
        assert_eq!(shell["worktrees"].as_array().unwrap().len(), 5000);
        // A ready view answers from the last view; an unready one would wait
        // the full 5 s and then fail. CI builds this crate at opt-level 0, so
        // a 5,000-row answer is slow there: the bound guards the 5 s wait,
        // not raw speed.
        assert!(
            asked.elapsed() < Duration::from_millis(4500),
            "a read waited {:?} during the flood",
            asked.elapsed()
        );
        // Counted only when the answer came while the flood still ran: a read
        // that started inside the flood but ended after it proves nothing
        // about reads during the flood.
        if started.elapsed() < flood_for {
            reads += 1;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let sent = flood.await.unwrap();
    let reloads = daemon.loads.load(Ordering::SeqCst) - before;
    // Not starved: every read above answered under 4.5 s. How many reads fit
    // in the 3 s flood depends on the runner's speed (CI's opt-level 0 runner
    // managed 2 once), so the test only needs one read answered during the
    // flood; the count is not a product limit.
    assert!(sent > 50 && reads >= 1, "sent {sent}, read {reads}");
    // At most one reload starts per second: about 4 in 3 s, and 1 more after.
    assert!(
        reloads <= 5,
        "{reloads} daemon reloads for {sent} invalidations in {flood_for:?}"
    );
    finish(host, flooder).await;
    drop(reader);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_flood_gets_answers_or_queue_full_and_keeps_its_session() {
    let (env, host, controller) = setup().await;
    let _daemon = Daemon::start(&env, big());
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, 1022).await;
    let golden = snapshot(&rpc, json!({})).await;
    // One cached answer alone on this machine: the median of three reads.
    let mut alone = Vec::new();
    for _ in 0..3 {
        let asked = std::time::Instant::now();
        assert_eq!(snapshot(&rpc, json!({})).await, golden);
        alone.push(asked.elapsed());
    }
    alone.sort();
    let one_answer = alone[1];
    let watcher = Controller::new(&env.stub, DeviceKind::Browser)
        .await
        .unwrap();
    pair(&env, &watcher).await;
    let (watcher_rpc, _) = control(&env, &watcher, 1022).await;
    // More concurrent requests than the RPC peer serves at once (64).
    let mut flood = JoinSet::new();
    for _ in 0..96 {
        let rpc = rpc.clone();
        flood.spawn(async move {
            rpc.request(
                "ipc.invoke",
                channel("desktop:session-snapshot"),
                RequestTimeout::After(Duration::from_secs(60)),
            )
            .await
        });
    }
    let watch = tokio::spawn(async move {
        let mut worst = Duration::ZERO;
        for _ in 0..20 {
            let asked = std::time::Instant::now();
            watcher_rpc
                .request(
                    "ipc.invoke",
                    channel("desktop:session-snapshot-invalidate"),
                    // Only stops a hang: the bound below is the check.
                    RequestTimeout::After(Duration::from_secs(300)),
                )
                .await
                .unwrap();
            worst = worst.max(asked.elapsed());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        worst
    });
    let (mut answered, mut queue_full) = (0, 0);
    while let Some(result) = flood.join_next().await {
        match result.unwrap() {
            Ok(value) => {
                assert_eq!(value.to_json(), golden);
                answered += 1;
            }
            Err(RpcError::Remote(error))
                if error.code.as_deref() == Some(rpc::codes::QUEUE_FULL) =>
            {
                queue_full += 1;
            }
            Err(error) => panic!("a flooded request failed: {error:?}"),
        }
    }
    assert_eq!(answered + queue_full, 96);
    assert!(answered > 0);
    let worst = watch.await.unwrap();
    // Not starved: the other controller still gets its answer. Its answer
    // waits in FIFO order for one of the host's 4 answer slots
    // (`outbound::ANSWERS`), behind at most the 64 flood requests the RPC
    // peer serves at once (`rpc::MAX_SERVED`). So the wait is at most 68
    // answers, priced at this machine's own time for one answer, twice for
    // margin. A fixed time cannot hold: CI measured 10.29 s, then 20.59 s.
    // The head-of-line wait itself is a known limit (see the PR).
    let bound = one_answer * (64 + 4) * 2;
    assert!(
        worst < bound,
        "another controller waited {worst:?}, bound {bound:?} (one answer {one_answer:?})"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), rpc.closed())
            .await
            .is_err(),
        "the flood closed its session"
    );
    assert_eq!(snapshot(&rpc, json!({})).await, golden);
    finish(host, controller).await;
    drop(watcher);
}
