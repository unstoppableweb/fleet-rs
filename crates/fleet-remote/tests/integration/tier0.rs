//! Canopy's shell and hosted scope contracts, with fleet row facts.

use super::*;
use fleet_client::{ConnectOptions, Connector, Discovery, Paths};
use fleet_core::{
    ItemId, ProjectId, RequestId, SessionId, Slug, TurnId, WorktreeId,
    event::{ApprovalRequest, ApprovalSubject, ContentBlock, Item, ItemBody, Role, TurnOutcome},
    model::{
        HarnessKind, HarnessRef, LastTurn, NativeRef, PermissionMode, Project, ProjectSource,
        ProjectState, Session, SessionState, Worktree, WorktreeOrigin, WorktreeReuse,
        WorktreeState,
    },
    question::{Question, QuestionInput, QuestionOption},
};
use fleet_protocol::{
    ClientKind, ClientMessage, Codec, Cursor, DaemonInfo, Epoch, EventBody, EventEnvelope,
    Manifest, Page, PageRequest, ProtocolRange, RequestBody, Response, ResponseBody, ServerCodec,
    ServerMessage, SnapshotReason, SubscriptionId, Welcome, WorktreeEntry, handshake::RemoteSecret,
    response::SessionDetail,
};
use futures::{SinkExt as _, StreamExt as _, stream::FuturesUnordered};
use serde_json::json;
use tokio::{
    net::{UnixListener, UnixStream},
    task::{JoinHandle, JoinSet},
};
use tokio_util::codec::Framed;

const TOKEN: &[u8] = b"tier-zero-fake-daemon-token";
const FIRST_UUID: &str = "0192d3e4-5f67-7000-8000-000000000001";
const SECOND_UUID: &str = "0192d3e4-5f67-7000-8000-000000000002";
const FIRST_WT_FORM: &str = "wt_069d7p2vcto010000000000004";

#[derive(Default)]
pub(super) struct Data {
    projects: Vec<Project>,
    trees: Vec<WorktreeEntry>,
    sessions: Vec<Session>,
    transcripts: HashMap<SessionId, Vec<Item>>,
    page_calls: Vec<&'static str>,
    missing_transcript: bool,
    oversized_transcript: bool,
    /// Each page has room for one item only.
    short_pages: bool,
    hide_on_oversize: Option<SessionId>,
    stall_transcript: bool,
    hide_on_stall: bool,
    fail_session: Option<tokio::sync::oneshot::Receiver<()>>,
    fail_session_after_transcript: bool,
    drop_tree_on_session: bool,
    detail_states: Vec<Session>,
    during_load: Vec<EventBody>,
    /// The user item that started a turn, once the turn is named.
    items: HashMap<TurnId, ItemId>,
    /// Hosted client message IDs for hosted turns.
    hosted_items: HashMap<TurnId, String>,
    approvals: HashMap<SessionId, Vec<ApprovalRequest>>,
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
    /// While true, detail answers wait. Each answer holds the data of its
    /// request's time.
    hold_details: AtomicBool,
    /// While true, every detail read fails.
    fail_details: AtomicBool,
    /// Detail reads per session: (all, in flight now).
    reads: Mutex<HashMap<SessionId, (usize, usize)>>,
    /// The most detail reads in flight at once, for one session and in all.
    session_peak: AtomicUsize,
    all_peak: AtomicUsize,
}

impl Control {
    fn read_started(&self, id: SessionId) -> usize {
        let mut reads = self.reads.lock().unwrap();
        let entry = reads.entry(id).or_default();
        let index = entry.0;
        entry.0 += 1;
        entry.1 += 1;
        self.session_peak.fetch_max(entry.1, Ordering::SeqCst);
        let all = reads.values().map(|read| read.1).sum();
        self.all_peak.fetch_max(all, Ordering::SeqCst);
        index
    }

    fn read_ended(&self, id: SessionId) {
        if let Some(entry) = self.reads.lock().unwrap().get_mut(&id) {
            entry.1 -= 1;
        }
    }

    fn reads_of(&self, id: SessionId) -> usize {
        self.reads.lock().unwrap().get(&id).map_or(0, |read| read.0)
    }

    fn all_reads(&self) -> usize {
        self.reads.lock().unwrap().values().map(|read| read.0).sum()
    }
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

fn detail_of(data: &Data, id: SessionId, index: usize) -> SessionDetail {
    let session = data
        .detail_states
        .get(index.min(data.detail_states.len().saturating_sub(1)))
        .or_else(|| data.sessions.iter().find(|session| session.id == id))
        .cloned()
        .expect("a detail read names a stored session");
    let item = |turn: Option<TurnId>| turn.and_then(|turn| data.items.get(&turn).copied());
    let running = match session.state {
        SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => Some(turn),
        _ => None,
    };
    let last_turn = session.last_turn.as_ref().map(|last| last.turn);
    let last_turn_user_item = item(last_turn);
    let running_turn_user_item = item(running);
    let hosted = |turn: Option<TurnId>, has_item: bool| {
        has_item
            .then_some(turn)
            .flatten()
            .and_then(|turn| data.hosted_items.get(&turn).cloned())
    };
    SessionDetail {
        last_turn_hosted_message_id: hosted(last_turn, last_turn_user_item.is_some()),
        running_turn_hosted_message_id: hosted(running, running_turn_user_item.is_some()),
        last_turn_user_item,
        running_turn_user_item,
        pending_approvals: data.approvals.get(&id).cloned().unwrap_or_default(),
        session,
        capabilities: None,
        plugins: None,
        stale_legacy_owner: false,
        fork_commit_unconfirmed: false,
        dispatch_blocked: None,
        dispatch_unconfirmed: None,
        dispatch_repair: None,
        background_command: false,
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
            "worktree.pull_request",
            "item.focused_response"
        ]
    );
    io.codec_mut().set_codec(hello.codec);
    let nonce = fleet_protocol::Nonce::random();
    io.send(ServerMessage::Challenge(fleet_protocol::Challenge {
        nonce,
        server_protocol: ProtocolRange::CURRENT,
        daemon_pid: None,
        instance_id: None,
        server_proof: None,
        session_server_proof: None,
        remote_server_proof: None,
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
    // Detail answers wait apart, so reads overlap as on a real daemon.
    let mut details = FuturesUnordered::new();
    loop {
        tokio::select! {
            () = control.cut.notified() => break,
            Some((id, answer)) = details.next() => {
                control.read_ended(id);
                if io.send(answer).await.is_err() { break; }
            },
            message = io.next() => {
                let Some(Ok(Ok(message))) = message else { break; };
                let ClientMessage::Request(request) = message else {
                    if matches!(message, ClientMessage::Goodbye) { break; }
                    continue;
                };
                // Row reads; `control.reads` counts the detail reads.
                if !matches!(request.body, RequestBody::GetSessionDetail { .. }) { calls.fetch_add(1, Ordering::SeqCst); }
                let mut during_load = Vec::new();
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
                            during_load = std::mem::take(&mut data.lock().unwrap().during_load);
                        }
                        ResponseBody::Projects(page_of(&data.lock().unwrap().projects, &page))
                    },
                    RequestBody::ListWorktrees { project, page, .. } => { assert!(subscribed && project.is_none()); assert_eq!(page.limit, 500); ResponseBody::Worktrees(page_of(&data.lock().unwrap().trees, &page)) },
                    RequestBody::ListSessions { filter, page } => { assert!(subscribed && filter.top_level && !filter.include_hidden); assert_eq!(page.limit, 500); ResponseBody::Sessions(page_of(&data.lock().unwrap().sessions, &page)) },
                    RequestBody::GetSession { id } => {
                        let row = {
                            let mut data = data.lock().expect("daemon data");
                            data.page_calls.push("GetSession");
                            data.sessions.iter().find(|row| row.id == id).cloned()
                        };
                        let Some(row) = row else {
                            let error = fleet_protocol::ProtoError::not_found("session");
                            if io.send(ServerMessage::Response(Response::err(request.id, error))).await.is_err() { break; }
                            continue;
                        };
                        let mut data = data.lock().expect("daemon data");
                        if std::mem::take(&mut data.drop_tree_on_session) {
                            data.trees.retain(|entry| Some(entry.worktree.id) != row.worktree_id);
                        }
                        ResponseBody::Session(row)
                    },
                    RequestBody::GetWorktreeBase { id } => {
                        if !data.lock().unwrap().trees.iter().any(|entry| entry.worktree.id == id) {
                            let error = fleet_protocol::ProtoError::not_found("worktree");
                            if io.send(ServerMessage::Response(Response::err(request.id, error))).await.is_err() { break; }
                            continue;
                        }
                        let base = fleet_protocol::WorktreeBase { worktree: id, base_branch: None, effective_base: None };
                        ResponseBody::WorktreeBase(base)
                    },
                    RequestBody::GetTranscript { session, page, before: Some(cursor) } => {
                        data.lock().expect("daemon data").page_calls.push("GetTranscript");
                        if std::mem::take(&mut data.lock().unwrap().stall_transcript) {
                            if std::mem::take(&mut data.lock().unwrap().hide_on_stall) {
                                let mut data = data.lock().unwrap();
                                data.sessions.iter_mut().find(|row| row.id == session).unwrap().hidden = true;
                            }
                            tokio::time::pause();
                            tokio::time::advance(Duration::from_secs(6)).await;
                            tokio::time::resume();
                            continue;
                        }
                        if std::mem::take(&mut data.lock().unwrap().missing_transcript) {
                            let error = fleet_protocol::ProtoError::not_found("session");
                            if io.send(ServerMessage::Response(Response::err(request.id, error))).await.is_err() { break; }
                            continue;
                        }
                        let mut data = data.lock().unwrap();
                        if std::mem::take(&mut data.fail_session_after_transcript) {
                            data.fail_session = Some(tokio::sync::oneshot::channel().1);
                        }
                        let items = data.transcripts.get(&session).map_or(&[][..], Vec::as_slice);
                        let upper = if cursor.is_empty() { u64::MAX } else { cursor.parse().unwrap() };
                        let end = items.partition_point(|item| item.order.unwrap() < upper);
                        let limit = if data.short_pages { 1 } else { page.limit as usize };
                        let start = end.saturating_sub(limit);
                        ResponseBody::Transcript(Page {
                            items: items[start..end].iter().map(|item| {
                                if hello.understands("item.focused_response") { item.clone() }
                                else { item.downgraded_focused().unwrap_or_else(|| item.clone()) }
                            }).collect(),
                            next: (start > 0).then(|| items[start].order.unwrap().to_string()),
                        })
                    },
                    RequestBody::GetSessionDetail { id } => {
                        let index = control.read_started(id);
                        let answer = if control.fail_details.load(Ordering::SeqCst) {
                            Response::err(request.id, fleet_protocol::error::ProtoError::new(fleet_protocol::error::ErrorCode::Unavailable, "the test fails this read"))
                        } else {
                            Response::ok(request.id, ResponseBody::SessionDetail(Box::new(detail_of(&data.lock().unwrap(), id, index))))
                        };
                        details.push(async move {
                            while control.hold_details.load(Ordering::SeqCst) { tokio::time::sleep(Duration::from_millis(10)).await; }
                            (id, ServerMessage::Response(answer))
                        });
                        continue;
                    },
                    RequestBody::Unsubscribe { .. } => continue,
                    _ => panic!("mirror used a method outside its read set"),
                };
                let mut response = Response::ok(request.id, body);
                if let Ok(ResponseBody::Session(row)) = &response.result {
                    let hold = data.lock().unwrap().fail_session.take();
                    if let Some(hold) = hold {
                        if row.hidden { seq += 1; io.send(envelope(EventBody::SessionUpserted(row.clone()), seq)).await.unwrap(); }
                        let _ = hold.await;
                        let error = fleet_protocol::ProtoError::internal("session unavailable");
                        response = Response::err(request.id, error);
                    }
                }
                if matches!(&response.result, Ok(ResponseBody::Transcript(_)))
                    && (data.lock().unwrap().oversized_transcript
                        || serde_json::to_vec(&response).is_ok_and(|bytes| bytes.len() > fleet_protocol::MAX_FRAME_LEN)) {
                    let mut data = data.lock().expect("daemon data");
                    if let Some(id) = data.hide_on_oversize.take() {
                        data.sessions.iter_mut().find(|row| row.id == id).expect("session").hidden = true;
                        data.oversized_transcript = false;
                    }
                    let error = fleet_protocol::ProtoError::internal("response could not be encoded (too large)");
                    response = Response::err(request.id, error);
                }
                if io.send(ServerMessage::Response(response)).await.is_err() { break; }
                for event in during_load { seq += 1; if io.send(envelope(event, seq)).await.is_err() { return; } }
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
        id: FIRST_WT_FORM.parse().unwrap(),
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
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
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
/// approval with a question and a plan, background work, a named model, and
/// ended turns with all four outcomes; one ended turn the daemon cannot name
/// (no group, no `lastTurnEnd`); a hidden row and a delegate child, which
/// have no summary.
fn chats() -> Data {
    let mut data = fixture();
    let mut project = data.projects[0].clone();
    project.id = id("prj", 1);
    project.name = "Other".into();
    let mut tree = data.trees[0].clone();
    tree.worktree.id = WorktreeId::from_uuid(SECOND_UUID.parse().unwrap());
    tree.worktree.project_id = project.id;
    data.projects.push(project);
    data.trees.push(tree);
    let trees = [
        data.trees[0].worktree.clone(),
        data.trees[1].worktree.clone(),
    ];
    let ended = |n: u32, outcome: TurnOutcome| Some(LastTurn::new(id("turn", n), ENDED, &outcome));
    for n in 1..=9 {
        let mut row = session(&trees[usize::from(n > 3 && n < 8)]);
        row.id = id("ses", n);
        row.root = row.id;
        row.title = format!("chat {n}").into();
        row.last_active_at = AT;
        match n {
            1 => row.last_turn = ended(1, TurnOutcome::Completed),
            2 => {
                row.model = Some("sonnet".into());
                row.state = SessionState::Running {
                    turn: id("turn", 2),
                };
            }
            3 => {
                row.state = SessionState::AwaitingApproval {
                    turn: id("turn", 3),
                };
                row.open_questions = 1;
            }
            4 => row.last_turn = ended(4, TurnOutcome::Interrupted),
            5 => {
                row.background = vec![
                    serde_json::from_value(
                        json!({"id": "job", "description": "build", "started_at": 0}),
                    )
                    .unwrap(),
                ];
                row.last_turn = ended(
                    5,
                    TurnOutcome::Failed {
                        message: "boom".into(),
                        retryable: false,
                    },
                );
            }
            6 => {
                row.last_turn = ended(
                    6,
                    TurnOutcome::LimitReached {
                        limit: "turns".into(),
                    },
                );
            }
            7 => row.last_turn = ended(7, TurnOutcome::Completed),
            8 => row.hidden = true,
            _ => row.parent = Some(id("ses", 1)),
        }
        if n != 7 {
            data.items.insert(id("turn", n), id("item", n));
        }
        data.sessions.push(row);
    }
    let question = |key: &str, prompt: &str, input| Question {
        id: key.into(),
        header: (if key == "q1" { "Auth" } else { "" }).into(),
        prompt: prompt.into(),
        input,
        required: key == "q2",
        secret: false,
        placeholder: None,
    };
    data.approvals.insert(
        id("ses", 3),
        vec![
            request(
                1,
                ApprovalSubject::Questions {
                    delivery: fleet_core::question::QuestionDelivery::default(),
                    questions: vec![
                        question(
                            "q1",
                            "Which auth?",
                            QuestionInput::Choice {
                                options: vec![
                                    QuestionOption::new("OAuth"),
                                    QuestionOption::new("Token"),
                                ],
                                multi_select: true,
                                other: true,
                            },
                        ),
                        question("q2", "Why?", QuestionInput::Text { multiline: true }),
                    ],
                },
            ),
            request(
                2,
                ApprovalSubject::Plan {
                    plan: "Do it".into(),
                },
            ),
        ],
    );
    data
}

/// An approval request of turn 3 (see [`chats`]).
fn request(n: u32, subject: ApprovalSubject) -> ApprovalRequest {
    ApprovalRequest {
        id: id::<RequestId>("req", n),
        turn: id("turn", 3),
        item: None,
        subject,
        options: Vec::new(),
    }
}

/// One free-form question, as an approval request.
fn ask_question(n: u32, prompt: &str) -> ApprovalRequest {
    request(
        n,
        ApprovalSubject::Question {
            prompt: prompt.into(),
        },
    )
}

fn question_entry(n: u32) -> serde_json::Value {
    json!([{
        "requestId": id::<RequestId>("req", n),
        "questions": [{"question": "A question is waiting. Open Fleet to answer it.", "options": []}],
        "answered": false,
    }])
}

/// Canopy's chat summary contract for every scope a hosted MCP read sends
/// (`includeChatSummaries` with no scope, a workspace, a worktree), from
/// the mirror only: repeat reads call the daemon no more, and read no
/// session's detail.
#[tokio::test]
async fn chat_summary_goldens_cover_every_scope() {
    let (env, host, controller) = setup().await;
    let daemon = Daemon::start(&env, chats());
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, web_version()).await;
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
        FIRST_UUID,
        "prj_00000000000000000000000010",
        SECOND_UUID,
    );
    // The first read waits for the view; the detail reads land after it.
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        while snapshot(&rpc, all.clone()).await["chatSummaries"] != json!(golden) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if settled.is_err() {
        assert_eq!(
            snapshot(&rpc, all.clone()).await["chatSummaries"],
            json!(golden)
        );
    }
    // The unnamed turn's retries go on in the background; no other read may.
    let unnamed = id("ses", 7);
    let reads = || daemon.control.all_reads() - daemon.control.reads_of(unnamed);
    let (calls, before) = (daemon.calls.load(Ordering::SeqCst), reads());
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
    assert_eq!(reads(), before, "a snapshot read a session's detail");
    assert!(daemon.control.reads_of(unnamed) <= 4);
    finish(host, controller).await;
}

/// A read woken by a stale push sees the change it announces, detail
/// included: at turn start, at turn end, and when a question opens.
#[tokio::test]
async fn a_read_woken_by_a_stale_push_sees_the_change() {
    let (env, host, controller) = setup().await;
    let (data, mut row) = one_chat();
    let tree = data.trees[0].worktree.clone();
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, mut events) = browser(&env, &controller).await;
    let args = json!({"includeChatSummaries": true, "worktreeLocalId": tree.id.as_uuid()});
    snapshot(&rpc, args.clone()).await;
    stale(&mut events).await;
    let mut woken = async || {
        stale(&mut events).await;
        snapshot(&rpc, args.clone()).await["chatSummaries"][0].clone()
    };
    let (turn, item) = (TurnId::new(), ItemId::new());
    daemon.data.lock().unwrap().items.insert(turn, item);
    row.state = SessionState::Running { turn };
    // While the read is held, the change's push waits for it.
    daemon.control.hold_details.store(true, Ordering::SeqCst);
    daemon.upsert(&row).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(1000), woken())
            .await
            .is_err(),
        "a stale push went out before its read"
    );
    daemon.control.hold_details.store(false, Ordering::SeqCst);
    let summary = woken().await;
    assert_eq!(summary["turnActive"], true);
    assert_eq!(summary["turnPhase"], "foreground");
    assert_eq!(
        summary["chatTurnGroups"][0]["userMessageId"],
        item.to_string()
    );
    row.state = SessionState::Idle;
    row.last_turn = Some(LastTurn::new(turn, ENDED, &TurnOutcome::Completed));
    daemon.upsert(&row).await;
    let summary = woken().await;
    assert_eq!(summary["turnActive"], false);
    assert_eq!(summary["turnPhase"], "idle");
    assert_eq!(summary["lastTurnEnd"]["userMessageId"], item.to_string());
    assert_eq!(summary["lastTurnEnd"]["outcome"], "completed");
    daemon
        .data
        .lock()
        .unwrap()
        .approvals
        .insert(row.id, vec![ask_question(1, "Ship it?")]);
    row.open_questions = 1;
    daemon.upsert(&row).await;
    let summary = woken().await;
    assert_eq!(summary["pendingQuestions"], question_entry(1));
    finish(host, controller).await;
}

#[tokio::test]
async fn delegated_hosted_wait_reads_turn_start_and_end_on_stale_pushes() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let (data, mut row) = one_chat();
    let args = json!({
        "workspaceLocalId": row.project_id,
        "worktreeLocalId": data.trees[0].worktree.id.as_uuid(),
        "includeChatSummaries": true,
    });
    let daemon = Daemon::start(&env, data);
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let incoming = delegated_incoming(&env, &root, &child, now_ms() + 60_000).await;
    let (rpc, mut events) = capture(incoming);
    let answer = ask(&rpc, "session.hello", web_hello(child.kind()))
        .await
        .unwrap();
    check_answer(&answer);
    let baseline = snapshot(&rpc, args.clone()).await;
    assert_eq!(baseline["chatSummaries"][0]["turnActive"], false);
    stale(&mut events).await;

    let (turn, item) = (TurnId::new(), ItemId::new());
    daemon.data.lock().unwrap().items.insert(turn, item);
    row.state = SessionState::Running { turn };
    daemon.upsert(&row).await;
    stale(&mut events).await;
    let running = snapshot(&rpc, args.clone()).await;
    assert_eq!(running["chatSummaries"][0]["turnActive"], true);

    row.state = SessionState::Idle;
    row.last_turn = Some(LastTurn::new(turn, ENDED, &TurnOutcome::Completed));
    daemon.upsert(&row).await;
    stale(&mut events).await;
    let idle = snapshot(&rpc, args).await;
    let summary = &idle["chatSummaries"][0];
    assert_eq!(summary["turnActive"], false);
    assert_eq!(summary["lastTurnEnd"]["userMessageId"], item.to_string());
    assert_eq!(summary["lastTurnEnd"]["outcome"], "completed");
    finish(host, root).await;
}

/// Polls the summary of a one-chat worktree until `done` holds, and checks
/// that no summary on the way serves `closed`.
async fn poll(
    rpc: &RpcHandle,
    args: &serde_json::Value,
    closed: Option<RequestId>,
    done: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let summary = snapshot(rpc, args.clone()).await["chatSummaries"][0].clone();
            if let Some(closed) = closed {
                let closed = closed.to_string();
                let questions = summary["pendingQuestions"].as_array().unwrap();
                assert!(
                    questions.iter().all(|entry| entry["requestId"] != closed),
                    "a closed request must not be listed"
                );
            }
            if done(&summary) {
                break summary;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the summary did not settle within ten seconds")
}

#[tokio::test]
async fn a_question_key_is_listed_only_while_its_question_is_open() {
    let (env, host, controller) = setup().await;
    let (mut data, mut row) = one_chat();
    let tree = data.trees[0].worktree.clone();
    row.open_questions = 1;
    data.sessions[0] = row.clone();
    data.approvals
        .insert(row.id, vec![ask_question(1, "Old prompt?")]);
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _events) = control(&env, &controller, web_version()).await;
    let args = json!({"includeChatSummaries": true, "worktreeLocalId": tree.id.as_uuid()});
    let first = Some(id("req", 1));
    let second = id("req", 2);
    let summary = poll(&rpc, &args, Some(second), |summary| {
        summary["pendingQuestions"] != json!([])
    })
    .await;
    assert_eq!(
        summary["pendingQuestions"],
        question_entry(1),
        "an open request must show the fixed placeholder"
    );
    daemon.control.hold_details.store(true, Ordering::SeqCst);
    let held = daemon.control.reads_of(row.id) + 1;
    row.title = "asked again".into();
    daemon.upsert(&row).await;
    wait(|| daemon.control.reads_of(row.id) == held).await;
    {
        let mut data = daemon.data.lock().unwrap();
        data.approvals
            .insert(row.id, vec![ask_question(2, "New prompt?")]);
        // Stored only: the reloaded view shows it.
        row.title = "reloaded".into();
        data.sessions[0] = row.clone();
    }
    daemon
        .emit(EventBody::SnapshotRequired {
            reason: SnapshotReason::Lagged,
        })
        .await;
    poll(&rpc, &args, first, |summary| {
        summary["title"] == "reloaded" && summary["pendingQuestions"] == json!([])
    })
    .await;
    daemon.control.hold_details.store(false, Ordering::SeqCst);
    poll(&rpc, &args, first, |summary| {
        summary["pendingQuestions"] == question_entry(2)
    })
    .await;
    daemon.control.fail_details.store(true, Ordering::SeqCst);
    daemon
        .data
        .lock()
        .unwrap()
        .approvals
        .insert(row.id, vec![ask_question(3, "Third prompt?")]);
    row.title = "asked a third time".into();
    daemon.upsert(&row).await;
    let closed = second.to_string();
    poll(&rpc, &args, None, |summary| {
        if summary["title"] != row.title.as_str() {
            return false;
        }
        let questions = summary["pendingQuestions"].as_array().unwrap();
        assert!(
            questions.iter().all(|entry| entry["requestId"] != closed),
            "a closed request must not be listed"
        );
        true
    })
    .await;
    poll(&rpc, &args, Some(second), |summary| {
        summary["title"] == "asked a third time" && summary["pendingQuestions"] == json!([])
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    poll(&rpc, &args, Some(second), |summary| {
        summary["pendingQuestions"] == json!([])
    })
    .await;
    daemon.control.fail_details.store(false, Ordering::SeqCst);
    daemon.upsert(&row).await;
    poll(&rpc, &args, Some(second), |summary| {
        summary["pendingQuestions"] == question_entry(3)
    })
    .await;
    finish(host, controller).await;
}

/// No detail read per snapshot, and the read limits hold under a burst of
/// 1,000 turn starts whose prompts the daemon names late: at most 32 reads
/// in flight, 1 per session, and 4 per session in the turn's running phase.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_turn_starts_keep_the_read_limits() {
    const SESSIONS: usize = 1000;
    let (env, host, controller) = setup().await;
    let mut data = fixture();
    let mut rows: Vec<Session> = (0..SESSIONS)
        .map(|_| session(&data.trees[0].worktree))
        .collect();
    data.sessions.clone_from(&rows);
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _events) = control(&env, &controller, web_version()).await;
    let all = json!({"includeChatSummaries": true});
    snapshot(&rpc, all.clone()).await;
    // Held reads fill every place before the first one answers.
    daemon.control.hold_details.store(true, Ordering::SeqCst);
    let mut turns = Vec::new();
    for row in &mut rows {
        let turn = TurnId::new();
        row.state = SessionState::Running { turn };
        turns.push(turn);
        daemon.upsert(row).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    daemon
        .data
        .lock()
        .unwrap()
        .items
        .extend(turns.iter().map(|turn| (*turn, ItemId::new())));
    daemon.control.hold_details.store(false, Ordering::SeqCst);
    let named = |shell: &serde_json::Value| {
        shell["chatSummaries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|summary| summary.get("chatTurnGroups").is_some())
            .count()
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        while named(&snapshot(&rpc, all.clone()).await) < SESSIONS {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("every late-named turn was served within 30 s");
    let reads = daemon.control.all_reads();
    for _ in 0..10 {
        snapshot(&rpc, all.clone()).await;
    }
    assert_eq!(
        daemon.control.all_reads(),
        reads,
        "a snapshot read a detail"
    );
    assert!(daemon.control.session_peak.load(Ordering::SeqCst) <= 1);
    let peak = daemon.control.all_peak.load(Ordering::SeqCst);
    assert_eq!(
        peak, 32,
        "reads in flight at most, and the burst fills them"
    );
    for row in &rows {
        let reads = daemon.control.reads_of(row.id);
        assert!(reads <= 4, "{reads} reads of one turn's running phase");
    }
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

fn page_args(number: u32) -> serde_json::Value {
    json!({
        "projectId": id::<ProjectId>("prj", 0), "worktreeId": FIRST_UUID,
        "chatId": id::<SessionId>("ses", number),
    })
}

fn transcript_request(args: serde_json::Value) -> Value {
    Value::object([
        ("channel", Value::from("chat:get-transcript-page")),
        ("args", Value::Array(vec![args.into()])),
    ])
}

pub(super) fn page_request(number: u32) -> Value {
    transcript_request(page_args(number))
}

fn message(number: u32, role: Role, text: &str) -> Item {
    Item {
        id: id("item", number),
        turn: None,
        parent: None,
        native_id: None,
        source: None,
        order: Some(u64::from(number) * 2),
        created_at: Some(AT),
        body: ItemBody::Message {
            role,
            content: vec![ContentBlock::Text { text: text.into() }],
        },
        hosted_message_id: None,
    }
}

#[tokio::test]
async fn hosted_transcript_scope_and_wire() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let mut data = chats();
    let mut prompt = message(1, Role::User, "prompt");
    if let ItemBody::Message { content, .. } = &mut prompt.body {
        content.push(ContentBlock::resource("file:example"));
    }
    let mut nested = message(2, Role::Assistant, "child");
    nested.parent = Some(prompt.id);
    data.transcripts.insert(
        id("ses", 1),
        vec![
            prompt,
            nested,
            message(3, Role::System, "notice"),
            message(4, Role::Assistant, "reply"),
        ],
    );
    let daemon = Daemon::start(&env, data);
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let (rpc, _) = delegated_control(&env, &root, &child, now_ms() + 60_000).await;
    let page = ask(&rpc, "ipc.invoke", page_request(1)).await.unwrap();
    assert_eq!(
        page.to_json(),
        json!({"transcriptRevision": 1, "messages": [
            {"id": id::<ItemId>("item", 1), "role":"user", "timestamp": AT,
             "blocks":[{"type":"text", "text":"prompt"}]},
            {"id": id::<ItemId>("item", 4), "role":"assistant", "timestamp": AT,
             "blocks":[{"type":"text", "text":"reply"}]}
        ]})
    );
    // The cursor item comes alone: one more read brings the older rows.
    daemon.data.lock().unwrap().short_pages = true;
    let mut older = page_args(1);
    older["before"] = json!(8);
    let page = ask(&rpc, "ipc.invoke", transcript_request(older))
        .await
        .unwrap();
    assert_eq!(page.to_json()["before"], json!(6));
    daemon.data.lock().unwrap().short_pages = false;
    let calls = daemon.calls.load(Ordering::SeqCst);
    let mut foreign = page_args(1);
    foreign["projectId"] = json!(id::<ProjectId>("prj", 1));
    let mut other_tree = page_args(1);
    other_tree["worktreeId"] = json!(SECOND_UUID);
    let mut empty = None;
    for args in [
        page_args(8),
        page_args(9),
        page_args(10),
        page_args(4),
        foreign,
        other_tree,
    ] {
        let result = ask(&rpc, "ipc.invoke", transcript_request(args))
            .await
            .unwrap();
        assert_eq!(
            result.to_json(),
            json!({"messages":[], "transcriptRevision":1})
        );
        let bytes = fleet_relay::codec::write(&result).unwrap();
        assert_eq!(&bytes, empty.get_or_insert_with(|| bytes.clone()));
    }
    assert_eq!(daemon.calls.load(Ordering::SeqCst), calls);
    assert_eq!(daemon.connects.load(Ordering::SeqCst), 1);
    {
        let mut data = daemon.data.lock().expect("daemon data");
        data.sessions[0].hidden = true;
        data.page_calls.clear();
    }
    let page = ask(&rpc, "ipc.invoke", page_request(1)).await.unwrap();
    let empty = empty.unwrap();
    assert_eq!(fleet_relay::codec::write(&page).unwrap(), empty);
    let session = {
        let mut data = daemon.data.lock().expect("daemon data");
        assert_eq!(data.page_calls, ["GetSession"]);
        data.page_calls.clear();
        data.sessions.remove(0)
    };
    let page = ask(&rpc, "ipc.invoke", page_request(1)).await.unwrap();
    assert_eq!(fleet_relay::codec::write(&page).unwrap(), empty);
    {
        let mut data = daemon.data.lock().expect("daemon data");
        assert_eq!(data.page_calls, ["GetSession"]);
        data.sessions.insert(0, session);
    }
    daemon.data.lock().unwrap().oversized_transcript = true;
    let page = ask(&rpc, "ipc.invoke", page_request(1)).await.unwrap();
    assert_eq!(fleet_relay::codec::write(&page).unwrap(), empty);
    {
        let mut data = daemon.data.lock().expect("daemon data");
        data.sessions[0].hidden = false;
        data.hide_on_oversize = Some(data.sessions[0].id);
        data.page_calls.clear();
    }
    let page = ask(&rpc, "ipc.invoke", page_request(1)).await.unwrap();
    assert_eq!(fleet_relay::codec::write(&page).unwrap(), empty);
    {
        let mut data = daemon.data.lock().expect("daemon data");
        assert_eq!(
            data.page_calls,
            ["GetSession", "GetTranscript", "GetSession"]
        );
        data.sessions[0].hidden = false;
        data.oversized_transcript = true;
    }
    let result = ask(&rpc, "ipc.invoke", page_request(1)).await;
    error_code(result, "remote_snapshot_unavailable");
    daemon.data.lock().unwrap().oversized_transcript = false;
    daemon.data.lock().unwrap().missing_transcript = true;
    let page = ask(&rpc, "ipc.invoke", page_request(1)).await.unwrap();
    assert_eq!(fleet_relay::codec::write(&page).unwrap(), empty);
    {
        let mut data = daemon.data.lock().expect("daemon data");
        data.page_calls.clear();
        data.fail_session_after_transcript = true;
    }
    let result = ask(&rpc, "ipc.invoke", page_request(1)).await;
    assert_eq!(
        daemon.data.lock().unwrap().page_calls,
        ["GetSession", "GetTranscript", "GetSession"]
    );
    error_code(result, "remote_snapshot_unavailable");
    daemon.data.lock().unwrap().fail_session = Some(tokio::sync::oneshot::channel().1);
    let result = ask(&rpc, "ipc.invoke", page_request(2)).await;
    error_code(result, "remote_snapshot_unavailable");
    let (release, hold) = tokio::sync::oneshot::channel();
    daemon.data.lock().unwrap().sessions[1].hidden = true;
    daemon.data.lock().unwrap().fail_session = Some(hold);
    let (page, ()) = tokio::join!(ask(&rpc, "ipc.invoke", page_request(2)), async {
        let chat = id::<SessionId>("ses", 2).to_string();
        for _ in 0..100 {
            let view = snapshot(&rpc, json!({"includeChatSummaries": true})).await;
            let rows = view["chatSummaries"].as_array().unwrap();
            if !rows.iter().any(|row| row["chatId"] == chat) {
                return release.send(()).unwrap();
            }
        }
        panic!("chat is still visible");
    });
    assert_eq!(fleet_relay::codec::write(&page.unwrap()).unwrap(), empty);
    daemon.data.lock().unwrap().drop_tree_on_session = true;
    let page = ask(&rpc, "ipc.invoke", page_request(1)).await.unwrap();
    assert_eq!(fleet_relay::codec::write(&page).unwrap(), empty);
    finish(host, root).await;
}

#[tokio::test]
async fn hosted_transcript_cursor_checks_precede_scope() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let mut data = chats();
    data.transcripts.insert(id("ses", 1), Vec::new());
    let daemon = Daemon::start(&env, data);
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let (rpc, _) = delegated_control(&env, &root, &child, now_ms() + 60_000).await;
    snapshot(&rpc, json!({})).await;
    let calls = daemon.calls.load(Ordering::SeqCst);
    for number in [1, 4, 8, 10] {
        for (before, revision) in [(2.0, 2), (-1.0, 1), (0.5, 1), (9_007_199_254_740_992.0, 1)] {
            let mut args = page_args(number);
            args["before"] = json!(before);
            args["transcriptRevision"] = json!(revision);
            let Err(RpcError::Remote(error)) =
                ask(&rpc, "ipc.invoke", transcript_request(args)).await
            else {
                panic!("expected a cursor refusal");
            };
            assert_eq!(error.code, None);
            assert_eq!(error.message, "Reload the chat.");
        }
    }
    let mut args = page_args(1);
    args["limit"] = json!(1000);
    error_code(
        ask(&rpc, "ipc.invoke", transcript_request(args)).await,
        rpc::codes::CHANNEL_UNAVAILABLE,
    );
    assert_eq!(daemon.calls.load(Ordering::SeqCst), calls);
    finish(host, root).await;
}

#[tokio::test]
async fn hosted_transcript_shows_focused_response_as_assistant_text() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let (mut data, row) = one_chat();
    let mut tool = message(1, Role::Assistant, "");
    tool.body = serde_json::from_value(json!({
        "type":"tool_call", "name":"lookup", "kind":"other", "title":"lookup",
        "input":{"text":"query"}, "status":"completed"
    }))
    .unwrap();
    let mut reply = message(2, Role::Assistant, "");
    reply.body = ItemBody::FocusedResponse { text: "ok".into() };
    data.transcripts.insert(row.id, vec![tool, reply]);
    let _daemon = Daemon::start(&env, data);
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let (rpc, _) = delegated_control(&env, &root, &child, now_ms() + 60_000).await;
    let mut args = page_args(1);
    args["chatId"] = json!(row.id);
    let request = transcript_request(args);
    let page = ask(&rpc, "ipc.invoke", request).await.unwrap();
    let expected = json!([{
        "id": id::<ItemId>("item", 2), "role":"assistant", "timestamp": AT,
        "blocks":[{"type":"text", "text":"ok"}]
    }]);
    assert_eq!(page.to_json()["messages"], expected);
    finish(host, root).await;
}

#[tokio::test]
async fn hosted_transcript_bounds_and_exclusive_order() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let mut data = chats();
    let text = format!("{}{}", "a".repeat(16_351), "界".repeat(30));
    data.transcripts.insert(
        id("ses", 1),
        (1..=70)
            .map(|number| message(number, Role::Assistant, "short"))
            .collect(),
    );
    data.transcripts.insert(
        id("ses", 2),
        (1..=24)
            .map(|number| message(number, Role::User, &text))
            .collect(),
    );
    let frame_text = "x".repeat(3 * 1024 * 1024);
    let large = (1..=3)
        .map(|number| message(number, Role::Assistant, &frame_text))
        .chain([message(4, Role::Assistant, "short")]);
    data.transcripts.insert(id("ses", 3), large.collect());
    let daemon = Daemon::start(&env, data);
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let (rpc, _) = delegated_control(&env, &root, &child, now_ms() + 60_000).await;
    for (chat, count) in [(1, 70), (2, 24), (3, 4)] {
        // The daemon gives each of the large texts a page of its own.
        daemon.data.lock().unwrap().short_pages = chat == 3;
        let mut args = page_args(chat);
        let mut remaining = count;
        loop {
            let page = ask(&rpc, "ipc.invoke", transcript_request(args.clone()))
                .await
                .unwrap();
            assert!(fleet_relay::codec::write(&page).unwrap().len() <= 256 * 1024);
            let page = page.to_json();
            assert_eq!(page["transcriptRevision"], 1);
            let messages = page["messages"].as_array().unwrap();
            assert!((1..=8).contains(&messages.len()));
            for row in messages.iter().rev() {
                assert_eq!(row["id"], json!(id::<ItemId>("item", remaining)));
                if chat == 2 {
                    let shown = row["blocks"][0]["text"].as_str().unwrap();
                    let prefix = shown.strip_suffix("[text cut at 16384 bytes]").unwrap();
                    assert!(text.starts_with(prefix) && (16_382..=16_384).contains(&shown.len()));
                    assert_eq!(row["textTruncated"], true);
                } else if chat == 1 {
                    assert!(row.get("textTruncated").is_none());
                }
                remaining -= 1;
            }
            if remaining == 0 {
                assert!(page.get("before").is_none());
                break;
            }
            if remaining == 6 && chat == 1 {
                daemon
                    .data
                    .lock()
                    .unwrap()
                    .transcripts
                    .get_mut(&id("ses", 1))
                    .unwrap()
                    .push(message(71, Role::Assistant, "next"));
            }
            assert_eq!(page["before"], (remaining + 1) * 2);
            args["before"] = page["before"].clone();
            args["transcriptRevision"] = page["transcriptRevision"].clone();
        }
    }
    daemon.data.lock().unwrap().short_pages = false;
    let mut args = page_args(1);
    args["before"] = json!(1000);
    let page = ask(&rpc, "ipc.invoke", transcript_request(args))
        .await
        .unwrap();
    assert_eq!(
        page.to_json(),
        json!({"messages":[], "transcriptRevision":1})
    );
    daemon.data.lock().unwrap().stall_transcript = true;
    let result = rpc
        .request(
            "ipc.invoke",
            page_request(1),
            RequestTimeout::After(Duration::from_secs(7)),
        )
        .await;
    error_code(result, "remote_snapshot_unavailable");
    let unknown = ask(&rpc, "ipc.invoke", page_request(10)).await.unwrap();
    daemon.data.lock().unwrap().hide_on_stall = true;
    daemon.data.lock().unwrap().stall_transcript = true;
    let timeout = RequestTimeout::After(Duration::from_secs(8));
    let call = rpc.request("ipc.invoke", page_request(1), timeout);
    let hidden = call.await.unwrap();
    let bytes = |page: &Value| fleet_relay::codec::write(page).unwrap();
    assert_eq!(bytes(&hidden), bytes(&unknown));
    finish(host, root).await;
}

async fn request_snapshot(rpc: &RpcHandle, args: serde_json::Value) -> Result<Value, RpcError> {
    ask(
        rpc,
        "ipc.invoke",
        Value::object([
            ("channel", Value::from("desktop:session-snapshot")),
            ("args", Value::Array(vec![args.into()])),
        ]),
    )
    .await
}

pub(super) async fn snapshot(rpc: &RpcHandle, args: serde_json::Value) -> serde_json::Value {
    request_snapshot(rpc, args).await.unwrap().to_json()
}

async fn scoped(data: Data, worktree: &str) -> Result<Value, RpcError> {
    let (env, host, controller) = setup().await;
    let workspace = data.projects[0].id;
    let _daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _events) = browser(&env, &controller).await;
    let result = request_snapshot(
        &rpc,
        json!({"includeChatSummaries": true, "workspaceLocalId": workspace, "worktreeLocalId": worktree}),
    )
    .await;
    finish(host, controller).await;
    result
}

#[tokio::test]
async fn uuid_scope_returns_the_stored_identity_and_separate_name_and_label() {
    let (mut data, _) = one_chat();
    data.trees[0].worktree.label = fleet_core::WorktreeLabel::parse("My title").unwrap();
    let shell = scoped(data, FIRST_UUID)
        .await
        .expect("UUID input")
        .to_json();
    let row = &shell["worktrees"][0];
    assert_eq!(row["localId"], FIRST_UUID, "shell UUID");
    assert_eq!(row["displayName"], "task-test", "slug as displayName");
    assert_eq!(row["label"], "My title");
    assert_eq!(
        shell["chatSummaries"][0]["worktreeLocalId"], FIRST_UUID,
        "summary UUID"
    );
}

#[tokio::test]
async fn wt_form_input_selects_the_same_uuid() {
    let mut data = chats();
    let mut sibling = data.trees[0].clone();
    sibling.worktree.id = WorktreeId::new();
    sibling.worktree.slug = Slug::parse("sibling").unwrap();
    sibling.worktree.branch = "sibling".into();
    sibling.worktree.path = "/repo/sibling".into();
    data.trees.push(sibling);
    let wt_form = scoped(data, FIRST_WT_FORM)
        .await
        .expect("wt_ input")
        .to_json();
    let worktrees = wt_form["worktrees"].as_array().unwrap();
    assert_eq!(worktrees.len(), 1, "wt_ must select one worktree");
    assert_eq!(worktrees[0]["localId"], FIRST_UUID);
    assert_eq!(wt_form["chatSummaries"].as_array().unwrap().len(), 3);
    for summary in wt_form["chatSummaries"].as_array().unwrap() {
        assert_eq!(summary["worktreeLocalId"], FIRST_UUID);
    }
}

#[tokio::test]
async fn wt_input_accepts_only_lowercase() {
    let body = FIRST_WT_FORM.strip_prefix("wt_").unwrap();
    for invalid in [
        format!("wt_{}", body.to_ascii_uppercase()),
        FIRST_WT_FORM.replacen('d', "D", 1),
    ] {
        error_code(
            scoped(fixture(), &invalid).await,
            rpc::codes::CHANNEL_UNAVAILABLE,
        );
    }
}

#[tokio::test]
async fn unknown_and_other_project_replies_are_identical() {
    let mut data = chats();
    data.trees.pop();
    let missing = scoped(data, SECOND_UUID).await.unwrap();
    let elsewhere = scoped(chats(), SECOND_UUID).await.unwrap();
    assert_eq!(missing.to_json()["worktrees"], json!([]));
    assert_eq!(missing.to_json()["chatSummaries"], json!([]));
    assert_eq!(
        fleet_relay::codec::write(&missing).unwrap(),
        fleet_relay::codec::write(&elsewhere).unwrap(),
        "worktree existence must not change the reply"
    );
}

#[tokio::test]
async fn malformed_worktree_ids_and_names_are_refused() {
    for invalid in [
        "",
        "wt_bad",
        "task-test",
        "main",
        "0192d3e45f6770008000000000000001",
        "0192d3e4-5f67-0000-8000-000000000001",
        "0192d3e4-5f67-7000-0000-000000000001",
    ] {
        error_code(
            scoped(fixture(), invalid).await,
            rpc::codes::CHANNEL_UNAVAILABLE,
        );
    }
}

#[tokio::test]
async fn uppercase_worktree_uuid_is_refused() {
    error_code(
        scoped(fixture(), &FIRST_UUID.to_uppercase()).await,
        rpc::codes::CHANNEL_UNAVAILABLE,
    );
}

#[tokio::test]
async fn worktree_prefix_never_leaves_the_host() {
    let shell = scoped(one_chat().0, FIRST_WT_FORM).await.unwrap().to_json();
    assert_eq!(shell["worktrees"].as_array().unwrap().len(), 1);
    assert_eq!(shell["chatSummaries"].as_array().unwrap().len(), 1);
    for output in [
        include_str!("fixtures/tier0-shell.json"),
        include_str!("fixtures/tier0-summaries.json"),
        &shell.to_string(),
    ] {
        assert!(!output.contains("wt_"), "wt_ worktree ID in output");
    }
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
    ask(&rpc, "session.hello", web_hello(controller.kind()))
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
    assert_eq!(
        HOST_PROTOCOL_VERSION,
        web_floor(),
        "host must answer at the pinned web floor"
    );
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
        control(&env, &controller, web_version()).await
    };
    let golden: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/tier0-shell.json")).unwrap();
    for args in [
        json!({}),
        json!({"includeChatSummaries": true}),
        json!({"workspaceLocalId": "prj_00000000000000000000000000"}),
        json!({"worktreeLocalId": FIRST_UUID}),
        json!({"standaloneChatLocalId": "unused-chat"}),
        json!({"includeChatSummaries": true, "workspaceLocalId": "prj_00000000000000000000000000", "worktreeLocalId": FIRST_UUID}),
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
    data.during_load = vec![EventBody::ProjectRemoved { id: removed }];
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _) = control(&env, &controller, web_version()).await;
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
async fn turns_buffered_during_a_load_are_replayed_in_order() {
    let (env, host, controller) = setup().await;
    let (mut data, mut ended) = one_chat();
    let (last, running) = (TurnId::new(), TurnId::new());
    let (last_item, running_item) = (ItemId::new(), ItemId::new());
    let mut started = ended.clone();
    started.state = SessionState::Running { turn: running };
    data.sessions[0].state = SessionState::Running { turn: last };
    data.detail_states = vec![data.sessions[0].clone(), started.clone()];
    ended.last_turn = Some(LastTurn::new(last, ENDED, &TurnOutcome::Completed));
    data.during_load = vec![
        EventBody::SessionUpserted(ended),
        EventBody::SessionUpserted(started),
    ];
    data.items
        .extend([(last, last_item), (running, running_item)]);
    let _daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _events) = browser(&env, &controller).await;
    let args = json!({"includeChatSummaries": true});
    let summary = poll(&rpc, &args, None, |summary| {
        summary["chatTurnGroups"]
            .as_array()
            .is_some_and(|groups| groups.len() >= 2)
    })
    .await;
    assert_eq!(summary["turnActive"], true);
    let groups = summary["chatTurnGroups"].as_array().unwrap();
    assert_eq!(
        groups.len(),
        2,
        "the summary must show the buffered end and start: {groups:?}"
    );
    assert_eq!(groups[0]["userMessageId"], last_item.to_string());
    assert_eq!(groups[0]["complete"], true);
    assert_eq!(groups[1]["userMessageId"], running_item.to_string());
    assert_eq!(groups[1]["complete"], false);
    let end = &summary["lastTurnEnd"];
    assert_eq!(
        end["userMessageId"],
        last_item.to_string(),
        "the summary must show the buffered turn end"
    );
    assert_eq!(end["outcome"], "completed");
    let ended_at = end["endedAt"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .unwrap();
    assert_eq!(ended_at.as_millisecond(), ENDED.as_millis());
    finish(host, controller).await;
}

#[tokio::test]
async fn a_reload_keeps_the_item_of_a_turn_that_ended_during_the_load() {
    let (env, host, controller) = setup().await;
    let (mut data, mut running) = one_chat();
    let (first, next) = (TurnId::new(), TurnId::new());
    let (first_item, next_item) = (ItemId::new(), ItemId::new());
    let mut ended = running.clone();
    ended.last_turn = Some(LastTurn::new(first, ENDED, &TurnOutcome::Completed));
    running.state = SessionState::Running { turn: first };
    let mut started = running.clone();
    started.state = SessionState::Running { turn: next };
    data.sessions[0] = running.clone();
    data.detail_states = vec![running.clone(), started.clone()];
    data.items.extend([(first, first_item), (next, next_item)]);
    let (first_item, next_item) = (first_item.to_string(), next_item.to_string());
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _events) = browser(&env, &controller).await;
    let args = json!({"includeChatSummaries": true});
    poll(&rpc, &args, None, |summary| {
        summary["chatTurnGroups"][0]["userMessageId"] == first_item
            && summary["chatTurnGroups"][0]["complete"] == false
    })
    .await;

    {
        let mut data = daemon.data.lock().unwrap();
        data.sessions[0] = started.clone();
        data.during_load = vec![
            EventBody::SessionUpserted(running),
            EventBody::SessionUpserted(ended),
            EventBody::SessionUpserted(started),
        ];
    }
    let before = daemon.loads.load(Ordering::SeqCst);
    daemon
        .emit(EventBody::SnapshotRequired {
            reason: SnapshotReason::Lagged,
        })
        .await;
    wait(|| daemon.loads.load(Ordering::SeqCst) > before).await;
    let summary = poll(&rpc, &args, None, |summary| {
        summary["chatTurnGroups"].as_array().is_some_and(|groups| {
            groups
                .iter()
                .any(|group| group["userMessageId"] == next_item && group["complete"] == false)
        })
    })
    .await;
    let groups = summary["chatTurnGroups"].as_array().unwrap();
    assert_eq!(
        groups.len(),
        2,
        "the summary must show both turns: {groups:?}"
    );
    assert_eq!(groups[0]["userMessageId"], first_item);
    assert_eq!(groups[0]["complete"], true);
    assert_eq!(groups[1]["userMessageId"], next_item);
    assert_eq!(groups[1]["complete"], false);
    let end = &summary["lastTurnEnd"];
    assert_eq!(end["userMessageId"], first_item);
    assert_eq!(end["outcome"], "completed");
    let ended_at = end["endedAt"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .unwrap();
    assert_eq!(ended_at.as_millisecond(), ENDED.as_millis());
    finish(host, controller).await;
}

#[tokio::test]
async fn a_reload_never_shows_one_turn_as_ended_and_running() {
    let (env, host, controller) = setup().await;
    let (mut data, mut running) = one_chat();
    let (turn, item) = (TurnId::new(), ItemId::new());
    let mut ended = running.clone();
    ended.last_turn = Some(LastTurn::new(turn, ENDED, &TurnOutcome::Completed));
    running.state = SessionState::Running { turn };
    data.sessions[0] = running.clone();
    data.items.insert(turn, item);
    let item = item.to_string();
    let daemon = Daemon::start(&env, data);
    pair(&env, &controller).await;
    let (rpc, _events) = browser(&env, &controller).await;
    let args = json!({"includeChatSummaries": true});
    poll(&rpc, &args, None, |summary| {
        summary["chatTurnGroups"][0]["userMessageId"] == item
            && summary["chatTurnGroups"][0]["complete"] == false
    })
    .await;

    running.title = "reloaded".into();
    {
        let mut data = daemon.data.lock().unwrap();
        data.sessions[0] = ended.clone();
        data.during_load = vec![EventBody::SessionUpserted(running)];
    }
    let before = daemon.loads.load(Ordering::SeqCst);
    daemon
        .emit(EventBody::SnapshotRequired {
            reason: SnapshotReason::Lagged,
        })
        .await;
    wait(|| daemon.loads.load(Ordering::SeqCst) > before).await;
    let summary = poll(&rpc, &args, None, |summary| summary["title"] == "reloaded").await;
    let groups = summary["chatTurnGroups"].as_array().unwrap();
    assert_eq!(
        groups.len(),
        1,
        "the summary must show one turn: {groups:?}"
    );
    assert_eq!(groups[0]["userMessageId"], item);
    assert_eq!(groups[0]["complete"], false);
    assert!(summary.get("lastTurnEnd").is_none());

    daemon.upsert(&ended).await;
    let summary = poll(&rpc, &args, None, |summary| summary["turnActive"] == false).await;
    let groups = summary["chatTurnGroups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0]["userMessageId"], item);
    assert_eq!(groups[0]["complete"], true);
    let end = &summary["lastTurnEnd"];
    assert_eq!(end["userMessageId"], item);
    assert_eq!(end["outcome"], "completed");
    let ended_at = end["endedAt"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .unwrap();
    assert_eq!(ended_at.as_millisecond(), ENDED.as_millis());
    finish(host, controller).await;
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
    ask(&pair_rpc, "session.hello", web_hello(DeviceKind::Hosted))
        .await
        .unwrap();
    pair(&env, &root).await;
    let raw = root
        .connect_raw(env.identity.device_id(), Purpose::Control, None)
        .await
        .unwrap();
    let (root_rpc, mut root_events) = capture(raw);
    ask(&root_rpc, "session.hello", web_hello(DeviceKind::Hosted))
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
        web_hello(DeviceKind::Browser),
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
    let (rpc, events) = control(&env, &controller, web_version()).await;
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
        let (session, events) = control(&env, &other, web_version()).await;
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
    let (rpc, _) = control(&env, &controller, web_version()).await;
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
    let (flood_rpc, _) = control(&env, &flooder, web_version()).await;
    snapshot(&flood_rpc, json!({})).await;
    let reader = Controller::new(&env.stub, DeviceKind::Browser)
        .await
        .unwrap();
    pair(&env, &reader).await;
    let (rpc, _) = control(&env, &reader, web_version()).await;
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
    // The runner speed limits the number of invalidations during the flood.
    // Check that at least one read completes during the flood.
    assert!(sent > 20 && reads >= 1, "sent {sent}, read {reads}");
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
    let (rpc, _) = control(&env, &controller, web_version()).await;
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
    let (watcher_rpc, _) = control(&env, &watcher, web_version()).await;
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

#[tokio::test]
async fn hosted_message_id_is_projected_in_transcript_turn_groups_and_end_record() {
    let (env, host, root) = setup_kind(DeviceKind::Hosted).await;
    let mut data = chats();
    data.hosted_items
        .insert(id("turn", 1), "hosted-ended-1".into());
    data.hosted_items
        .insert(id("turn", 2), "hosted-running-2".into());

    let mut opening = message(1, Role::User, "first prompt");
    opening.hosted_message_id = Some("hosted-ended-1".into());
    let steered = message(2, Role::User, "steered followup");
    let mut assistant = message(3, Role::Assistant, "assistant reply");
    // Even if an assistant item somehow carried a hosted_message_id, projection
    // must apply it only to the opening user message.
    assistant.hosted_message_id = Some("must-not-apply-to-assistant".into());
    data.transcripts
        .insert(id("ses", 1), vec![opening, steered, assistant]);

    let _daemon = Daemon::start(&env, data);
    pair(&env, &root).await;
    let child = Controller::new(&env.stub, DeviceKind::Hosted)
        .await
        .unwrap();
    let (rpc, _) = delegated_control(&env, &root, &child, now_ms() + 60_000).await;

    let page = ask(&rpc, "ipc.invoke", page_request(1))
        .await
        .unwrap()
        .to_json();
    assert_eq!(
        page,
        json!({"transcriptRevision": 1, "messages": [
            {"id": "hosted-ended-1", "role": "user", "timestamp": AT,
             "blocks": [{"type": "text", "text": "first prompt"}]},
            {"id": id::<ItemId>("item", 2), "role": "user", "timestamp": AT,
             "blocks": [{"type": "text", "text": "steered followup"}]},
            {"id": id::<ItemId>("item", 3), "role": "assistant", "timestamp": AT,
             "blocks": [{"type": "text", "text": "assistant reply"}]}
        ]})
    );

    let args = json!({"includeChatSummaries": true});
    let shell = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = snapshot(&rpc, args.clone()).await;
            let ready = current["chatSummaries"].as_array().is_some_and(|rows| {
                rows.iter().any(|row| {
                    row["chatId"] == id::<SessionId>("ses", 1).to_string()
                        && row["lastTurnEnd"]["userMessageId"] == "hosted-ended-1"
                }) && rows.iter().any(|row| {
                    row["chatId"] == id::<SessionId>("ses", 2).to_string()
                        && row["chatTurnGroups"][0]["userMessageId"] == "hosted-running-2"
                }) && rows.iter().any(|row| {
                    row["chatId"] == id::<SessionId>("ses", 4).to_string()
                        && row["lastTurnEnd"]["userMessageId"]
                            == id::<ItemId>("item", 4).to_string()
                })
            });
            if ready {
                return current;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("chat summaries did not project hosted message IDs in time");
    let by_chat = |number: u32| {
        let target = id::<SessionId>("ses", number).to_string();
        shell["chatSummaries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["chatId"] == target)
            .unwrap()
            .clone()
    };
    let ended = by_chat(1);
    assert_eq!(ended["lastTurnEnd"]["userMessageId"], "hosted-ended-1");
    assert_eq!(
        ended["chatTurnGroups"][0]["userMessageId"],
        "hosted-ended-1"
    );
    assert_eq!(ended["chatTurnGroups"][0]["complete"], true);

    let running = by_chat(2);
    assert_eq!(
        running["chatTurnGroups"][0]["userMessageId"],
        "hosted-running-2"
    );
    assert_eq!(running["chatTurnGroups"][0]["complete"], false);

    let non_hosted = by_chat(4);
    assert_eq!(
        non_hosted["lastTurnEnd"]["userMessageId"],
        id::<ItemId>("item", 4).to_string()
    );
    assert_eq!(
        non_hosted["chatTurnGroups"][0]["userMessageId"],
        id::<ItemId>("item", 4).to_string()
    );
    finish(host, root).await;
}
