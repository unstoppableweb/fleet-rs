#![expect(clippy::unwrap_used, reason = "test assertions")]

use super::{HarnessGate, Rig, caller};
use fleet_core::acp_lifecycle::NativeKey;
use fleet_core::event::TurnInput;
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode, ProjectSource, Session};
use fleet_core::model::{SessionState, Worktree};
use fleet_core::{Change, OperationId, ProjectId, SessionId, Timestamp, TurnId, WorktreeId};
use fleet_daemon::ctx::{Caller, ProcessIdentity, RequestCtx};
use fleet_daemon::server::{Server, ServerOptions};
use fleet_daemon::{DaemonConfig, DriverRegistry, Paths};
use fleet_harness::acp::AcpFailure;
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessEvent, HarnessSession, SessionSpec,
};
use fleet_proc::Supervisor;
#[cfg(windows)]
use fleet_proc::{Child, SpawnSpec, StdioMode};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::{
    Auth, CallerKind, ClientCodec, ClientInfo, ClientKind, ClientMessage, Codec, GoodbyeReason,
    Hello, Nonce, Proof, ProtoError, ProtocolRange, Request, RequestBody, ResponseBody,
    ServerMessage, SessionProof, StopScope,
};
use futures::{SinkExt as _, StreamExt as _};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;
#[cfg(unix)]
use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
#[cfg(unix)]
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
#[cfg(windows)]
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
#[cfg(unix)]
use tokio::process::{Child, Command};
use tokio_util::codec::Framed;

const WAIT: Duration = Duration::from_secs(10);
trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> Io for T {}
type Socket = Framed<Box<dyn Io>, ClientCodec>;

#[derive(Debug, Default)]
struct Probe {
    sinks: std::sync::Mutex<HashMap<SessionId, EventSink>>,
    interrupts: AtomicUsize,
    closes: AtomicUsize,
    completed_closes: AtomicUsize,
    retries: AtomicUsize,
    journal: AtomicBool,
    gate_acp: AtomicBool,
    close_gate: HarnessGate,
    close_left: tokio::sync::Notify,
    reject_close: AtomicBool,
}

impl Probe {
    fn sink(&self, id: SessionId) -> EventSink {
        self.sinks.lock().unwrap()[&id].clone()
    }
}

#[derive(Debug)]
struct Driver {
    fake: FakeDriver,
    kind: HarnessKind,
    probe: Arc<Probe>,
}

#[async_trait::async_trait]
impl HarnessDriver for Driver {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        self.fake.capabilities(agent)
    }

    fn uses_acp_journal(&self) -> bool {
        self.kind == HarnessKind::Acp && self.probe.journal.load(SeqCst)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let id = spec.session;
        let inner = self.fake.open(spec, sink.clone()).await?;
        self.probe.sinks.lock().unwrap().insert(id, sink);
        Ok(Arc::new(Handle {
            inner,
            kind: self.kind,
            probe: Arc::clone(&self.probe),
        }))
    }

    async fn retry_acp_close(
        &self,
        spec: SessionSpec,
        key: NativeKey,
        previous: OperationId,
    ) -> Result<(), HarnessError> {
        let journal = spec.acp_journal.unwrap();
        let attempt = OperationId::new();
        let _pin = journal.pin_attempt(attempt);
        journal
            .begin_retry(&key, previous, attempt, Timestamp(i64::MAX))
            .await?;
        self.probe.retries.fetch_add(1, SeqCst);
        if self.probe.gate_acp.load(SeqCst) {
            self.probe.close_gate.entered.notify_one();
            self.probe.close_gate.release.notified().await;
        }
        let refused = self.probe.reject_close.load(SeqCst);
        let (reason, settled) = ("refused again".into(), true);
        let failure = refused.then_some(AcpFailure { reason, settled });
        let result = failure.map_or(Ok(()), Err);
        journal
            .finish_retry(&key, attempt, result, std::time::Instant::now() + WAIT)
            .await?;
        let error = refused.then_some(HarnessError::Closed);
        error.map_or(Ok(()), Err)
    }
}

#[derive(Debug)]
struct Handle {
    inner: Arc<dyn HarnessSession>,
    kind: HarnessKind,
    probe: Arc<Probe>,
}

#[async_trait::async_trait]
impl HarnessSession for Handle {
    fn native_ref(&self) -> NativeRef {
        self.inner.native_ref()
    }

    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        self.inner.history_fork_point(turn)
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.probe.interrupts.fetch_add(1, SeqCst);
        self.inner.interrupt().await
    }

    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        self.inner.set_permission_mode(mode).await
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    fn parkable(&self) -> bool {
        self.inner.parkable()
    }

    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError> {
        self.probe.closes.fetch_add(1, SeqCst);
        if self.kind == HarnessKind::Acp && self.probe.gate_acp.load(SeqCst) {
            let _left = NotifyOnDrop(&self.probe.close_left);
            self.probe.close_gate.entered.notify_one();
            self.probe.close_gate.release.notified().await;
            if self.probe.reject_close.load(SeqCst) {
                return Err(HarnessError::Unavailable("close not accepted".into()));
            }
        }
        let native = self.inner.close(mode).await?;
        self.probe.completed_closes.fetch_add(1, SeqCst);
        Ok(native)
    }
}

struct NotifyOnDrop<'a>(&'a tokio::sync::Notify);

impl Drop for NotifyOnDrop<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

struct Fixture {
    rig: Rig,
    probe: Arc<Probe>,
    stop: tokio_util::sync::CancellationToken,
    server: tokio::task::JoinHandle<fleet_daemon::server::Result<()>>,
    // Used only by the Unix domain socket relay in `spawn_agent`.
    #[cfg(unix)]
    next_relay: AtomicUsize,
}

struct Agent {
    io: Socket,
    identity: ProcessIdentity,
    _binding: fleet_daemon::credentials::ProcessGuard,
    _child: Child,
}

impl Fixture {
    async fn new() -> Self {
        let probe = Arc::new(Probe::default());
        let driver = |kind| {
            Arc::new(Driver {
                fake: FakeDriver::new(FakeConfig {
                    plan: true,
                    ..FakeConfig::default()
                }),
                kind,
                probe: Arc::clone(&probe),
            })
        };
        let home = crate::test_tempdir::tempdir().unwrap();
        #[cfg(windows)]
        let supervisor = Supervisor::with_outer_job(
            fleet_proc::SupervisorConfig::default(),
            fleet_proc::create_anonymous_job().unwrap(),
        );
        #[cfg(not(windows))]
        let supervisor = Supervisor::new();
        let kernel = fleet_daemon::test_support::open(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new()
                .with(driver(HarnessKind::Fake))
                .with(driver(HarnessKind::Acp)),
            supervisor,
        )
        .await
        .unwrap();
        let rig = Rig {
            reach: Arc::clone(&kernel.reach),
            kernel,
            home,
        };
        let server = Server::bind(Arc::clone(&rig.kernel), ServerOptions::default())
            .await
            .unwrap();
        let stop = server.stop_token();
        Self {
            rig,
            probe,
            stop,
            server: tokio::spawn(server.run()),
            #[cfg(unix)]
            next_relay: AtomicUsize::new(0),
        }
    }

    async fn finish(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    async fn agent(&self, row: &Session) -> Agent {
        self.agent_with_kind(row, ClientKind::Cli).await
    }

    async fn agent_with_kind(&self, row: &Session, kind: ClientKind) -> Agent {
        self.agent_with_claim(row, kind, row.id).await
    }

    #[cfg(unix)]
    async fn agent_with_claim(&self, row: &Session, kind: ClientKind, claim: SessionId) -> Agent {
        let command = Command::new(std::env::current_exe().unwrap());
        self.spawn_agent(command, row, kind, claim).await
    }

    #[cfg(windows)]
    async fn agent_with_claim(&self, row: &Session, kind: ClientKind, claim: SessionId) -> Agent {
        let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = relay.local_addr().unwrap().to_string();
        let sock = crate::ipc::endpoint(&self.rig.kernel.deps.paths).unwrap();
        let spec = SpawnSpec::new(std::env::current_exe().unwrap())
            .args(["--exact", "reach::caller_child_helper", "--test-threads=1"])
            .set_env("FLEET_TEST_REACH_RELAY", addr)
            .set_env("FLEET_TEST_REACH_SOCKET", sock)
            .stdin(StdioMode::Null)
            .stdout(StdioMode::Null);
        let child = self.rig.kernel.deps.supervisor.spawn(spec).unwrap();
        let pid = child.pid();
        let start_time = fleet_proc::process_start_time(pid).unwrap();
        let creds = &self.rig.kernel.deps.credentials;
        let binding = creds.bind_process(pid, start_time, row.id, row.permission_mode);
        let (stream, _) = tokio::time::timeout(WAIT, relay.accept())
            .await
            .unwrap()
            .unwrap();
        Agent {
            io: self.authenticate(stream, claim, kind).await,
            identity: ProcessIdentity { pid, start_time },
            _binding: binding,
            _child: child,
        }
    }

    // Uses Unix domain socket relay and tokio Child spawning.
    #[cfg(unix)]
    async fn spawn_agent(
        &self,
        mut command: Command,
        row: &Session,
        kind: ClientKind,
        claim: SessionId,
    ) -> Agent {
        let index = self.next_relay.fetch_add(1, SeqCst);
        let relay_path = self.rig.home.path().join(format!("relay-{index}"));
        let relay = UnixListener::bind(&relay_path).unwrap();
        let child = command
            .args(["--exact", "reach::caller_child_helper", "--test-threads=1"])
            .env("FLEET_TEST_REACH_RELAY", relay_path)
            .env(
                "FLEET_TEST_REACH_SOCKET",
                &self.rig.kernel.deps.paths.socket,
            )
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let start_time = fleet_proc::process_start_time(pid).unwrap();
        let binding = self.rig.kernel.deps.credentials.bind_process(
            pid,
            start_time,
            row.id,
            row.permission_mode,
        );
        let (stream, _) = tokio::time::timeout(WAIT, relay.accept())
            .await
            .unwrap()
            .unwrap();
        Agent {
            io: self.authenticate(stream, claim, kind).await,
            identity: ProcessIdentity { pid, start_time },
            _binding: binding,
            _child: child,
        }
    }

    async fn authenticate(
        &self,
        stream: impl Io + 'static,
        session: SessionId,
        kind: ClientKind,
    ) -> Socket {
        let (mut io, nonce) = challenge(stream, kind).await;
        let (credential, _guard) = self.rig.kernel.deps.credentials.issue(session);
        let remote = (kind == ClientKind::Remote).then(|| fleet_protocol::handshake::RemoteProof {
            controller: None,
            proof: self.rig.kernel.remote_secret().proof(&nonce),
        });
        io.send(ClientMessage::Auth(Auth {
            proof: Proof::ZERO,
            session: Some(SessionProof {
                session,
                proof: Proof::compute(credential.secret(), &nonce),
            }),
            remote,
        }))
        .await
        .unwrap();
        assert!(matches!(receive(&mut io).await, ServerMessage::Welcome(_)));
        io
    }

    async fn local(&self, session: SessionId, kind: ClientKind) -> Socket {
        let stream = crate::ipc::connect_paths(&self.rig.kernel.deps.paths)
            .await
            .unwrap();
        self.authenticate(stream, session, kind).await
    }

    /// A program with the socket token and no session proof: the app or a terminal.
    // Called only by the Unix-only `credential_only_session_is_checked` test.
    #[cfg(unix)]
    async fn token_only(&self, stream: UnixStream, kind: ClientKind) -> Socket {
        let (mut io, nonce) = challenge(stream, kind).await;
        let token = std::fs::read(&self.rig.kernel.deps.paths.token).unwrap();
        let auth = Auth {
            proof: Proof::compute(token.trim_ascii(), &nonce),
            session: None,
            remote: None,
        };
        io.send(ClientMessage::Auth(auth)).await.unwrap();
        assert!(matches!(receive(&mut io).await, ServerMessage::Welcome(_)));
        io
    }

    async fn acp(&self, mode: PermissionMode) -> Session {
        let mut req = self.rig.request(mode);
        req.harness.kind = HarnessKind::Acp;
        req.harness.agent = Some("synthetic".into());
        self.rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap()
    }

    async fn run_turn(&self, target: SessionId) {
        self.rig.kernel.sessions.send_turn(&RequestCtx::internal(), target, TurnInput::text("test\n!ask [{\"id\":\"check\",\"prompt\":\"Continue?\",\"input\":{\"kind\":\"text\"}}]")).await.unwrap();
        tokio::time::timeout(WAIT, async {
            while !matches!(
                self.rig.kernel.sessions.get(target).await.unwrap().state,
                SessionState::AwaitingApproval { .. }
            ) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    async fn mode(&self, target: SessionId, want: PermissionMode) {
        tokio::time::timeout(WAIT, async {
            while self
                .rig
                .kernel
                .sessions
                .get(target)
                .await
                .unwrap()
                .permission_mode
                != want
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    async fn stage(&self, target: SessionId) -> std::path::PathBuf {
        self.rig
            .kernel
            .attachments
            .stage(target, "test.txt".to_owned(), vec![1])
            .await
            .unwrap()
            .path
    }
}

async fn challenge(stream: impl Io + 'static, kind: ClientKind) -> (Socket, Nonce) {
    let mut io = Framed::new(
        Box::new(stream) as Box<dyn Io>,
        ClientCodec::new(Codec::MessagePack),
    );
    io.send(ClientMessage::Hello(Hello {
        protocol: ProtocolRange::CURRENT,
        codec: Codec::MessagePack,
        client: ClientInfo {
            kind,
            name: "test".into(),
            version: "0".into(),
        },
        features: Vec::new(),
        client_nonce: None,
        session: None,
    }))
    .await
    .unwrap();
    let ServerMessage::Challenge(challenge) = receive(&mut io).await else {
        panic!()
    };
    (io, challenge.nonce)
}

async fn receive(io: &mut Socket) -> ServerMessage {
    tokio::time::timeout(WAIT, io.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn send(io: &mut Socket, body: RequestBody) {
    io.send(ClientMessage::Request(Request::new(1, body)))
        .await
        .unwrap();
}

async fn result(io: &mut Socket) -> Result<ResponseBody, ProtoError> {
    let ServerMessage::Response(response) = receive(io).await else {
        panic!()
    };
    assert_eq!(response.id, 1);
    response.result
}

async fn call(io: &mut Socket, body: RequestBody) -> Result<ResponseBody, ProtoError> {
    send(io, body).await;
    result(io).await
}

fn stop(id: SessionId) -> RequestBody {
    RequestBody::StopSession {
        id,
        scope: StopScope::Session,
    }
}

fn interrupt(session: SessionId) -> RequestBody {
    RequestBody::Interrupt {
        session,
        scope: StopScope::Session,
    }
}

/// An `ask` agent is refused because of `session`, which has full access.
async fn assert_tree_refusal(fixture: &Fixture, mut error: ProtoError, session: SessionId) {
    let row = fixture.rig.kernel.sessions.get(session).await.unwrap();
    let start = format!("Nothing changed, see \"{}\". ", row.title);
    error.message = error.message.strip_prefix(&start).unwrap().to_owned();
    assert_refusal(error, session, "ask", "full_access");
}

fn stop_tree(id: SessionId) -> RequestBody {
    RequestBody::StopSession {
        id,
        scope: StopScope::Tree,
    }
}

fn interrupt_tree(session: SessionId) -> RequestBody {
    RequestBody::Interrupt {
        session,
        scope: StopScope::Tree,
    }
}

fn assert_refusal(error: ProtoError, session: SessionId, floor: &str, ceiling: &str) {
    let ProtoError { code, message, .. } = error;
    assert_eq!(code, ErrorCode::Unauthorized);
    assert_eq!(
        message.split(" Reason: ").next().unwrap(),
        format!(
            "Refused to act on session {session} (target mode {ceiling}, caller floor {floor}): this would act with more autonomy than this caller has. Ask the person to do it themselves (in their own terminal or in the fleet app); do not try to work around this."
        )
    );
}

#[tokio::test]
async fn direct_live_request_obeys_reach() {
    let fixture = Fixture::new().await;
    let lower = fixture.rig.session(PermissionMode::Ask).await;
    let higher = fixture.rig.session(PermissionMode::FullAccess).await;
    let mut lower = fixture.agent(&lower).await;
    let mut higher = fixture.agent(&higher).await;
    let actions: [fn(SessionId) -> RequestBody; 3] =
        [interrupt, stop, |id| RequestBody::ParkSession { id }];
    for action in actions {
        let session = fixture.rig.session(PermissionMode::FullAccess).await.id;
        if matches!(action(session), RequestBody::Interrupt { .. }) {
            fixture.run_turn(session).await;
        }
        let staged = fixture.stage(session).await;
        let before = fixture.rig.kernel.sessions.get(session).await.unwrap();
        let interrupts = fixture.probe.interrupts.load(SeqCst);
        let closes = fixture.probe.closes.load(SeqCst);
        assert_refusal(
            call(&mut lower.io, action(session)).await.unwrap_err(),
            session,
            "ask",
            "full_access",
        );
        assert_eq!(
            fixture
                .rig
                .kernel
                .sessions
                .get(session)
                .await
                .unwrap()
                .state,
            before.state
        );
        assert!(staged.exists());
        assert_eq!(fixture.probe.interrupts.load(SeqCst), interrupts);
        assert_eq!(fixture.probe.closes.load(SeqCst), closes);
        assert_eq!(
            call(&mut higher.io, action(session)).await.unwrap(),
            ResponseBody::Ok
        );
        if matches!(action(session), RequestBody::Interrupt { .. }) {
            assert_eq!(fixture.probe.interrupts.load(SeqCst), interrupts + 1);
        } else {
            assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
            assert!(staged.exists());
        }
    }
    let sessions = &fixture.rig.kernel.sessions;
    let source = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let (settled, resume) = sessions.turn_idle_pause().arm(source);
    let last = sessions
        .send_turn(&RequestCtx::internal(), source, TurnInput::text("test"))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    resume.send(()).unwrap();
    let (held, release) = sessions.fork_copy_pause().arm(source);
    let kernel = Arc::clone(&fixture.rig.kernel);
    let mut fork =
        tokio::spawn(async move { kernel.sessions.fork(&RequestCtx::internal(), source).await });
    tokio::select! {
        reached = tokio::time::timeout(WAIT, held) => reached.unwrap().unwrap(),
        outcome = &mut fork => panic!("{outcome:?}"),
    }
    let closes = fixture.probe.closes.load(SeqCst);
    assert_refusal(
        call(&mut lower.io, stop(source)).await.unwrap_err(),
        source,
        "ask",
        "full_access",
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), closes);
    release.send(()).unwrap();
    let fork = tokio::time::timeout(WAIT, fork)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(fork.last_turn.unwrap().turn, last);
    assert_eq!(
        call(&mut higher.io, stop(source)).await.unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    fixture.finish().await;
}

#[tokio::test]
async fn direct_entry_uses_applied_bounds() {
    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let caller_row = fixture.rig.session(PermissionMode::FullAccess).await;
    let mut agent = fixture.agent(&caller_row).await;
    let (paused, release) = sessions.turn_end_pause().arm(caller_row.id);
    sessions
        .send_turn(
            &RequestCtx::internal(),
            caller_row.id,
            TurnInput::text("test"),
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, paused).await.unwrap().unwrap();
    fixture
        .probe
        .sink(caller_row.id)
        .send(HarnessEvent::PermissionMode(PermissionMode::Ask))
        .await
        .unwrap();
    let first = fixture.rig.session(PermissionMode::FullAccess).await.id;
    assert_eq!(
        sessions.get(caller_row.id).await.unwrap().permission_mode,
        PermissionMode::FullAccess
    );
    assert_eq!(
        call(&mut agent.io, stop(first)).await.unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), 1);
    release.send(()).unwrap();
    fixture.mode(caller_row.id, PermissionMode::Ask).await;

    let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
    fixture.run_turn(target).await;
    fixture
        .probe
        .sink(target)
        .send(HarnessEvent::PermissionMode(PermissionMode::Ask))
        .await
        .unwrap();
    fixture.mode(target, PermissionMode::Ask).await;
    assert_eq!(
        sessions.autonomy(target, PermissionMode::Ask).ceiling,
        PermissionMode::FullAccess
    );
    assert_refusal(
        call(&mut agent.io, interrupt(target)).await.unwrap_err(),
        target,
        "ask",
        "full_access",
    );
    assert_eq!(fixture.probe.interrupts.load(SeqCst), 0);
    let control = fixture.rig.session(PermissionMode::FullAccess).await;
    assert_eq!(
        call(&mut fixture.agent(&control).await.io, interrupt(target))
            .await
            .unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(fixture.probe.interrupts.load(SeqCst), 1);

    let deferred = fixture.rig.session(PermissionMode::Ask).await.id;
    let row = sessions
        .update_settings(
            deferred,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::FullAccess),
            None,
        )
        .await
        .unwrap();
    assert_eq!(row.permission_mode, PermissionMode::FullAccess);
    assert_eq!(
        sessions.autonomy(deferred, row.permission_mode).floor,
        PermissionMode::Ask
    );
    let lower = fixture.rig.session(PermissionMode::Plan).await;
    let closes = fixture.probe.closes.load(SeqCst);
    assert_eq!(
        call(&mut fixture.agent(&lower).await.io, stop(deferred))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), closes);
    assert_eq!(
        call(&mut agent.io, stop(deferred)).await.unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    fixture.finish().await;
}

#[tokio::test]
async fn direct_entry_keeps_original_process() {
    let fixture = Fixture::new().await;
    let owner = fixture.rig.session(PermissionMode::FullAccess).await;
    let mut original = fixture.agent(&owner).await;
    let mut replacement = fixture.agent(&owner).await;
    let credentials = &fixture.rig.kernel.deps.credentials;
    let other = fixture.rig.session(PermissionMode::Ask).await;
    let binding = credentials.bind_process(
        original.identity.pid,
        original.identity.start_time,
        other.id,
        other.permission_mode,
    );
    drop(binding);
    let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let (result, _) = tokio::join!(
        call(&mut original.io, stop(target)),
        fixture.rig.session(PermissionMode::Ask)
    );
    assert_refusal(result.unwrap_err(), target, "ask", "full_access");
    assert_eq!(fixture.probe.closes.load(SeqCst), 0);
    assert_eq!(
        call(&mut replacement.io, stop(target)).await.unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), 1);
    fixture.finish().await;
}

#[tokio::test]
async fn restart_park_does_not_adopt_an_independent_park() {
    use fleet_core::event::Provenance;
    use fleet_protocol::{SessionStateKind, request::SendOptions};

    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let mut outcomes = Vec::new();
    for passive in [false, true] {
        let target = fixture.acp(PermissionMode::Ask).await.id;
        pending_restart(&fixture, target).await;
        let (observed, proceed) = sessions.close_pauses().observed.arm(target);
        let sending = async {
            let input = TurnInput::text("do not resume this session");
            if passive {
                sessions
                    .send_turn_as_guarded(
                        &ctx,
                        target,
                        input,
                        Provenance::Agent {
                            from: SessionId::new(),
                        },
                        None,
                    )
                    .await
            } else {
                sessions
                    .send_turn_with_options(
                        &ctx,
                        target,
                        input,
                        SendOptions {
                            if_state: Some(vec![SessionStateKind::Idle]),
                            steer: false,
                        },
                        None,
                    )
                    .await
            }
        };
        tokio::pin!(sending);
        tokio::select! {
            result = &mut sending => panic!("send finished before the park: {result:?}"),
            result = tokio::time::timeout(WAIT, observed) => result.unwrap().unwrap(),
        }
        fixture.probe.gate_acp.store(true, SeqCst);
        let parking = tokio::spawn({
            let kernel = Arc::clone(&fixture.rig.kernel);
            async move { kernel.sessions.park(target).await }
        });
        tokio::time::timeout(WAIT, fixture.probe.close_gate.entered.notified())
            .await
            .unwrap();
        proceed.send(()).unwrap();
        assert!(futures::poll!(sending.as_mut()).is_pending());
        fixture.probe.gate_acp.store(false, SeqCst);
        fixture.probe.close_gate.release.notify_one();
        tokio::time::timeout(WAIT, parking)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let sent = tokio::time::timeout(WAIT, sending).await.unwrap();
        let state = sessions.get(target).await.unwrap().state;
        outcomes.push((sent, state));
    }
    let [(conditional, conditional_state), (passive, passive_state)] = outcomes.as_slice() else {
        panic!("two sends must finish");
    };
    assert!(
        matches!(conditional, Err(error) if error.code == ErrorCode::StateMismatch),
        "{outcomes:?}"
    );
    assert!(
        matches!(passive, Err(error) if error.message.contains("waits for its person's next turn")),
        "{outcomes:?}"
    );
    assert_eq!(*conditional_state, SessionState::Parked);
    assert_eq!(*passive_state, SessionState::Parked);

    let target = fixture.acp(PermissionMode::Ask).await.id;
    pending_restart(&fixture, target).await;
    let (released, finish) = sessions.slot_released_pause().arm(target);
    let edit = async {
        released.await.unwrap();
        sessions
            .update_settings(target, Change::Keep, Change::Set("high".into()), None, None)
            .await
            .unwrap();
        finish.send(()).unwrap();
    };
    let send = sessions.send_turn_with_options(
        &ctx,
        target,
        TurnInput::text("resume despite the cold edit"),
        SendOptions {
            if_state: Some(vec![SessionStateKind::Idle]),
            steer: false,
        },
        None,
    );
    let (sent, ()) = Box::pin(tokio::time::timeout(WAIT, async {
        tokio::join!(send, edit)
    }))
    .await
    .unwrap();
    assert!(sent.is_ok(), "{sent:?}");
    fixture.finish().await;
}

#[tokio::test]
async fn restart_park_checks_reach_at_the_receiver() {
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy};

    let fixture = Fixture::new().await;
    let sender = fixture.rig.session(PermissionMode::FullAccess).await;
    let mut agent = fixture.agent(&sender).await;
    let target = fixture.acp(PermissionMode::FullAccess).await.id;
    pending_restart(&fixture, target).await;
    let sessions = &fixture.rig.kernel.sessions;
    let (observed, proceed) = sessions.close_pauses().observed.arm(target);
    send(
        &mut agent.io,
        RequestBody::SendTurn {
            session: target,
            input: TurnInput::text("do not park or dispatch"),
            options: SendOptions::default(),
            if_busy: SendTurnIfBusy::Queue,
            source_label: None,
        },
    )
    .await;
    tokio::time::timeout(WAIT, observed).await.unwrap().unwrap();
    fixture
        .rig
        .kernel
        .deps
        .credentials
        .lower_floor(agent.identity, PermissionMode::Ask);
    proceed.send(()).unwrap();

    assert_refusal(
        result(&mut agent.io).await.unwrap_err(),
        target,
        "ask",
        "full_access",
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), 0);
    assert_eq!(
        sessions.get(target).await.unwrap().state,
        SessionState::Idle
    );
    fixture.finish().await;
}

async fn pending_restart(fixture: &Fixture, target: SessionId) {
    let sessions = &fixture.rig.kernel.sessions;
    sessions
        .update_settings(
            target,
            Change::Set("fake-deep".into()),
            Change::Keep,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        sessions.get(target).await.unwrap().state,
        SessionState::Idle
    );
}

#[tokio::test]
async fn direct_close_keeps_main_order() {
    let fixture = Fixture::new().await;
    let higher = fixture.rig.session(PermissionMode::FullAccess).await;
    let lower = fixture.rig.session(PermissionMode::Ask).await;
    let mut higher = fixture.agent(&higher).await;
    let mut lower = fixture.agent(&lower).await;
    let target = fixture.acp(PermissionMode::FullAccess).await.id;
    let staged = fixture.stage(target).await;
    fixture.probe.gate_acp.store(true, SeqCst);
    send(&mut higher.io, stop(target)).await;
    tokio::time::timeout(WAIT, fixture.probe.close_gate.entered.notified())
        .await
        .unwrap();
    assert_refusal(
        call(&mut lower.io, stop(target)).await.unwrap_err(),
        target,
        "ask",
        "full_access",
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), 1);
    assert!(staged.exists());
    fixture
        .rig
        .kernel
        .deps
        .credentials
        .lower_floor(higher.identity, PermissionMode::Ask);
    fixture.probe.close_gate.release.notify_one();
    assert_eq!(result(&mut higher.io).await.unwrap(), ResponseBody::Ok);
    assert_eq!(fixture.probe.completed_closes.load(SeqCst), 1);
    assert_eq!(
        fixture.rig.kernel.sessions.get(target).await.unwrap().state,
        SessionState::Stopped
    );
    fixture.finish().await;
}

#[tokio::test]
async fn replacement_actor_is_checked() {
    live_selection_is_checked(true).await;
}

#[tokio::test]
async fn first_live_selection_is_checked() {
    live_selection_is_checked(false).await;
}

async fn live_selection_is_checked(replacement: bool) {
    let fixture = Fixture::new().await;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    let sessions = &fixture.rig.kernel.sessions;

    for mode in [PermissionMode::FullAccess, PermissionMode::Ask] {
        let target = fixture.rig.session(PermissionMode::Ask).await.id;
        if !replacement {
            sessions.park(target).await.unwrap();
        }
        let (observed, resume_observed) = sessions.close_pauses().observed.arm(target);
        send(&mut agent.io, stop(target)).await;
        tokio::time::timeout(WAIT, observed).await.unwrap().unwrap();
        let resume = if replacement {
            sessions.park(target).await.unwrap();
            let (retrying, resume_retry) = sessions.close_pauses().retrying.arm(target);
            resume_observed.send(()).unwrap();
            tokio::time::timeout(WAIT, retrying).await.unwrap().unwrap();
            resume_retry
        } else {
            resume_observed
        };
        sessions
            .update_settings(target, Change::Keep, Change::Keep, Some(mode), None)
            .await
            .unwrap();
        sessions
            .resume(&RequestCtx::internal(), target, StopScope::Session)
            .await
            .unwrap();
        let closes = fixture.probe.closes.load(SeqCst);
        resume.send(()).unwrap();
        let response = result(&mut agent.io).await;
        if mode == PermissionMode::FullAccess {
            assert_refusal(response.unwrap_err(), target, "ask", "full_access");
            assert_eq!(fixture.probe.closes.load(SeqCst), closes);
        } else {
            assert_eq!(response.unwrap(), ResponseBody::Ok);
            assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
        }
    }
    fixture.finish().await;
}

async fn cold_retry(fixture: &Fixture, io: &mut Socket, refused: bool) {
    use fleet_core::acp_lifecycle::{Namespace, NativeStore};
    use fleet_store::{
        WriteCmd,
        acp_lifecycle::{OperationChange, OperationFailure, OperationKind},
    };

    let mut row = fixture.acp(PermissionMode::FullAccess).await;
    fixture.rig.kernel.sessions.park(row.id).await.unwrap();
    row.state = SessionState::Parked;
    row.project_id = Some(fleet_core::ProjectId::new());
    let key = NativeKey {
        namespace: Namespace {
            agent: "synthetic".into(),
            store: NativeStore::Primary,
        },
        native_id: row.native.id.clone().unwrap(),
    };
    let attempt = OperationId::new();
    let store = &fixture.rig.kernel.deps.store;
    store
        .write(WriteCmd::ChangeAcpOperation {
            key: key.clone(),
            change: OperationChange::Begin {
                session: row.id,
                generation: None,
                attempt,
                kind: OperationKind::Close,
                reply_deadline: Some(Timestamp(i64::MAX)),
            },
        })
        .await
        .unwrap();
    let id = row.id;
    store
        .write(WriteCmd::FinishAcpClose {
            key,
            attempt,
            row,
            outcome: Err(OperationFailure {
                reason: "close not accepted".into(),
                settled: true,
            }),
        })
        .await
        .unwrap();
    // A child is in the project of its parent, so it may write to it.
    let sender = fixture.rig.child(id, PermissionMode::FullAccess).await.id;
    let host = fixture.rig.kernel.broker.tool_host(sender);
    let args = serde_json::json!({"to": id, "message": "waits", "wake": false});
    let ctx = fleet_harness::tools::ToolCallCtx::default();
    let sent = host.call(ctx, "fleet_send_message", args).await;
    assert!(sent.text.contains("held_until_next_turn"), "{}", sent.text);
    fixture.probe.journal.store(true, SeqCst);
    fixture.probe.reject_close.store(refused, SeqCst);
    let stopped = call(io, stop(id)).await;
    assert_eq!(stopped.is_err(), refused, "{stopped:?}");
    assert_eq!(fixture.probe.retries.swap(0, SeqCst), 1);
    let sessions = &fixture.rig.kernel.sessions;
    let reason = "refused again".into();
    let ends = [SessionState::Stopped, SessionState::Failed { reason }];
    let ended = sessions.get(id).await.unwrap().state;
    assert_eq!(ended, ends[usize::from(refused)]);
    let told = async {
        loop {
            let page = fleet_protocol::PageRequest::first(50);
            let items = sessions.transcript(sender, page).await.unwrap().items;
            if format!("{items:?}").contains("(waits): The agent did not get it.") {
                break;
            }
            tokio::task::yield_now().await;
        }
    };
    let told = tokio::time::timeout(WAIT, told).await;
    told.expect("the sender reads that the message did not go");
    if refused {
        // With the tree, the delegate stops while the agent is asked again, which then refuses.
        fixture.probe.gate_acp.store(true, SeqCst);
        send(io, stop_tree(id)).await;
        let gate = &fixture.probe.close_gate;
        let below = async {
            gate.entered.notified().await;
            while sessions.get(sender).await.unwrap().state != SessionState::Stopped {
                tokio::task::yield_now().await;
            }
        };
        let below = tokio::time::timeout(WAIT, below).await;
        below.expect("the delegate does not wait for the agent");
        fixture.probe.gate_acp.store(false, SeqCst);
        gate.release.notify_one();
        let error = result(io).await.unwrap_err();
        let left = format!("{id}), the others had ended when this was read: ");
        assert!(error.message.contains(&left), "{}", error.message);
        assert_eq!(fixture.probe.retries.swap(0, SeqCst), 1);
        assert_eq!(sessions.get(id).await.unwrap().state, ended);
    }
    fixture.probe.reject_close.store(false, SeqCst);
    fixture.probe.journal.store(false, SeqCst);
}

async fn delegate_stop(fixture: &Fixture, owner: SessionId, direct: &mut Socket) {
    let host = fixture.rig.kernel.broker.tool_host(owner);
    let spawn = host
        .call(
            fleet_harness::tools::ToolCallCtx::default(),
            "fleet_delegate",
            serde_json::json!({"prompt":"test", "description":"test"}),
        )
        .await;
    assert!(!spawn.is_error, "{}", spawn.text);
    let reply: serde_json::Value = serde_json::from_str(&spawn.text).unwrap();
    let delegate: SessionId = serde_json::from_value(reply["delegate"].clone()).unwrap();
    let sessions = &fixture.rig.kernel.sessions;
    let child = tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(row) = sessions.get(delegate).await
                && row.state == SessionState::Idle
            {
                break row;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let full = PermissionMode::FullAccess;
    let below = fixture.rig.child(delegate, full).await.id;
    sessions
        .update_settings(
            owner,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    let floor = fixture
        .rig
        .reach
        .session_authority(owner)
        .await
        .floor
        .unwrap();
    let ceiling = sessions.autonomy(delegate, child.permission_mode).ceiling;
    assert_eq!(floor, PermissionMode::Ask);
    assert_eq!(ceiling, PermissionMode::FullAccess);
    let closes = fixture.probe.closes.load(SeqCst);
    assert_refusal(
        call(direct, stop(delegate)).await.unwrap_err(),
        delegate,
        "ask",
        "full_access",
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), closes);
    let out = host
        .call(
            fleet_harness::tools::ToolCallCtx::default(),
            "fleet_delegate_stop",
            serde_json::json!({"delegate": delegate}),
        )
        .await;
    assert!(!out.is_error, "{}", out.text);
    assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    assert_eq!(
        fixture
            .rig
            .kernel
            .sessions
            .get(delegate)
            .await
            .unwrap()
            .state,
        SessionState::Stopped
    );
    let ctx = fleet_harness::tools::ToolCallCtx::default();
    let args = serde_json::json!({"delegate": delegate, "scope": "tree"});
    let out = host.call(ctx, "fleet_delegate_stop", args).await;
    assert!(!out.is_error, "{}", out.text);
    let below = sessions.get(below).await.unwrap().state;
    assert_eq!(below, SessionState::Stopped);
}

async fn usage_retry(fixture: &Fixture, lower: &mut Socket, higher: &mut Socket) {
    use fleet_core::{model::UsageLimitKind, scheduled::ScheduledState};
    use fleet_daemon::sessions::UsageLimitHit;

    let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let scheduled = &fixture.rig.kernel.scheduled;
    let now = Timestamp::now();
    let hit = UsageLimitHit {
        session: target,
        turn: TurnId::new(),
        resets_at: Some(now.0 / 1000 + 600),
        limit_kind: UsageLimitKind::Account,
        endpoint: None,
        stop_at: now,
        short_retry_after: false,
    };
    scheduled.mark_usage_limit(hit);
    scheduled.usage_limited(hit);
    let retry = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(item) = scheduled
                .list(
                    Some(target),
                    Vec::new(),
                    fleet_protocol::PageRequest::default(),
                )
                .await
                .unwrap()
                .items
                .first()
            {
                break item.id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_refusal(
        call(lower, stop(target)).await.unwrap_err(),
        target,
        "ask",
        "full_access",
    );
    assert_eq!(
        scheduled.get(retry).await.unwrap().state,
        ScheduledState::Pending
    );
    assert_eq!(call(higher, stop(target)).await.unwrap(), ResponseBody::Ok);
    assert_eq!(
        scheduled.get(retry).await.unwrap().state,
        ScheduledState::Cancelled
    );
}

async fn acp_close_controls(fixture: &Fixture, owner: &Session) {
    let target = fixture.acp(PermissionMode::FullAccess).await.id;
    let staged = fixture.stage(target).await;
    let mut control = fixture.agent(owner).await;
    let mut second = fixture.local(owner.id, ClientKind::Cli).await;
    let closes = fixture.probe.closes.load(SeqCst);
    let completed = fixture.probe.completed_closes.load(SeqCst);
    fixture.probe.gate_acp.store(true, SeqCst);
    let mut leaving = fixture.agent(owner).await;
    send(&mut leaving.io, stop(target)).await;
    tokio::time::timeout(WAIT, fixture.probe.close_gate.entered.notified())
        .await
        .unwrap();
    drop(leaving.io);
    tokio::time::timeout(WAIT, fixture.probe.close_left.notified())
        .await
        .unwrap();
    assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    assert_eq!(fixture.probe.completed_closes.load(SeqCst), completed);
    assert!(staged.exists());

    fixture.probe.reject_close.store(true, SeqCst);
    send(&mut control.io, stop(target)).await;
    tokio::time::timeout(WAIT, fixture.probe.close_gate.entered.notified())
        .await
        .unwrap();
    let sessions = &fixture.rig.kernel.sessions;
    let waiters = sessions.acp_close_waiters(target).unwrap();
    send(&mut second, stop(target)).await;
    tokio::time::timeout(WAIT, async {
        while sessions
            .acp_close_waiters(target)
            .is_none_or(|count| count <= waiters)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    fixture.probe.close_gate.release.notify_one();
    let first_error = result(&mut control.io).await.unwrap_err();
    assert_eq!(first_error.code, ErrorCode::Unavailable);
    assert!(first_error.message.contains("close not accepted"));
    assert_eq!(result(&mut second).await.unwrap_err(), first_error);
    assert_eq!(fixture.probe.closes.load(SeqCst), closes + 2);
    assert!(staged.exists());
    fixture.probe.gate_acp.store(false, SeqCst);
    assert_eq!(
        call(&mut control.io, stop(target)).await.unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(fixture.probe.completed_closes.load(SeqCst), completed + 1);
}

#[tokio::test]
async fn excluded_lifecycle_paths_match_main() {
    let fixture = Fixture::new().await;
    let lower = fixture.rig.session(PermissionMode::Ask).await;
    let higher = fixture.rig.session(PermissionMode::FullAccess).await;
    let mut lower = fixture.agent(&lower).await;
    let mut higher_agent = fixture.agent(&higher).await;
    let sessions = &fixture.rig.kernel.sessions;
    let root = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let child = fixture.rig.child(root, PermissionMode::FullAccess).await.id;
    for target in [root, child] {
        fixture.run_turn(target).await;
    }
    for (action, calls) in [
        (interrupt_tree(root), &fixture.probe.interrupts),
        (stop_tree(root), &fixture.probe.closes),
    ] {
        let refused = call(&mut lower.io, action.clone()).await.unwrap_err();
        assert_tree_refusal(&fixture, refused, root).await;
        assert_eq!(calls.load(SeqCst), 0);
        let done = call(&mut higher_agent.io, action).await.unwrap();
        assert_eq!(done, ResponseBody::Ok);
        assert_eq!(calls.load(SeqCst), 2);
    }
    for target in [root, child] {
        assert_eq!(
            sessions.get(target).await.unwrap().state,
            SessionState::Stopped
        );
    }

    let cold = fixture.rig.session(PermissionMode::FullAccess).await.id;
    sessions.park(cold).await.unwrap();
    let closes = fixture.probe.closes.load(SeqCst);
    assert_eq!(
        call(&mut lower.io, RequestBody::ParkSession { id: cold })
            .await
            .unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(
        sessions.get(cold).await.unwrap().state,
        SessionState::Parked
    );
    let refused = call(&mut lower.io, stop(cold)).await.unwrap_err();
    assert_refusal(refused, cold, "ask", "full_access");
    assert_eq!(
        sessions.get(cold).await.unwrap().state,
        SessionState::Parked
    );
    assert_eq!(
        call(&mut higher_agent.io, stop(cold)).await.unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(
        sessions.get(cold).await.unwrap().state,
        SessionState::Stopped
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), closes);
    for refused in [false, true] {
        Box::pin(cold_retry(&fixture, &mut higher_agent.io, refused)).await;
    }
    usage_retry(&fixture, &mut lower.io, &mut higher_agent.io).await;

    for kind in [ClientKind::Cli, ClientKind::McpStdio, ClientKind::Remote] {
        let mut socket = fixture.local(higher.id, kind).await;
        let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
        let closes = fixture.probe.closes.load(SeqCst);
        if kind == ClientKind::Remote {
            let mut ctx = RequestCtx::internal();
            ctx.caller = Caller::Remote(fleet_daemon::ctx::RemoteCaller { controller: None });
            let expected = fixture
                .rig
                .kernel
                .handle(&ctx, stop(target))
                .await
                .unwrap_err();
            let actual = call(&mut socket, stop(target)).await.unwrap_err();
            assert_eq!(actual.code, expected.code);
            assert_eq!(actual.message, expected.message);
            assert_eq!(fixture.probe.closes.load(SeqCst), closes);
            assert_eq!(
                call(&mut higher_agent.io, stop(target)).await.unwrap(),
                ResponseBody::Ok
            );
        } else {
            assert_eq!(
                call(&mut socket, stop(target)).await.unwrap(),
                ResponseBody::Ok
            );
        }
        assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    }

    for caller in [Caller::Internal, caller(lower.identity, None)] {
        let mut ctx = RequestCtx::internal();
        ctx.caller = caller;
        let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
        let closes = fixture.probe.closes.load(SeqCst);
        assert_eq!(
            fixture.rig.kernel.handle(&ctx, stop(target)).await.unwrap(),
            ResponseBody::Ok
        );
        assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    }

    acp_close_controls(&fixture, &higher).await;
    delegate_stop(&fixture, higher.id, &mut higher_agent.io).await;
    fixture.finish().await;
}

/// Lowering a parent does not lower its delegate, so the delegate can have the higher mode.
#[tokio::test]
async fn a_tree_with_one_higher_delegate_is_refused_whole() {
    let fixture = Fixture::new().await;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    let sessions = &fixture.rig.kernel.sessions;
    let root = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let higher = fixture.rig.child(root, PermissionMode::FullAccess).await.id;
    let other = fixture.rig.child(root, PermissionMode::Ask).await.id;
    set_mode(&fixture, root, PermissionMode::Ask).await;
    fixture.run_turn(root).await;
    fixture.run_turn(other).await;
    for step in ["parked", "live", "stopped"] {
        match step {
            "parked" => sessions.park(higher).await.unwrap(),
            "live" => fixture.run_turn(higher).await,
            _ => sessions.stop(higher).await.unwrap(),
        }
        let before = sessions.get(higher).await.unwrap().state;
        let interrupts = fixture.probe.interrupts.load(SeqCst);
        let refused = call(&mut agent.io, stop_tree(root)).await.unwrap_err();
        assert_tree_refusal(&fixture, refused, higher).await;
        // An interrupt does nothing to a session that is not live.
        if step == "live" {
            let refused = call(&mut agent.io, interrupt_tree(root)).await;
            assert_tree_refusal(&fixture, refused.unwrap_err(), higher).await;
        }
        assert_eq!(fixture.probe.interrupts.load(SeqCst), interrupts);
        assert_eq!(sessions.get(higher).await.unwrap().state, before);
        for id in [root, other] {
            let state = sessions.get(id).await.unwrap().state;
            assert!(matches!(state, SessionState::AwaitingApproval { .. }));
        }
    }
    fixture.finish().await;
}

#[tokio::test]
async fn the_person_stops_every_session() {
    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let root = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let higher = fixture.rig.child(root, PermissionMode::FullAccess).await.id;
    set_mode(&fixture, root, PermissionMode::Ask).await;
    let live = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let parked = fixture.rig.session(PermissionMode::FullAccess).await.id;
    sessions.park(parked).await.unwrap();
    let mut person = fixture.local(live, ClientKind::Cli).await;
    for action in [stop_tree(root), stop(live), stop(parked)] {
        call(&mut person, action).await.unwrap();
    }
    for id in [root, higher, live, parked] {
        assert_eq!(sessions.get(id).await.unwrap().state, SessionState::Stopped);
    }
    fixture.finish().await;
}

/// The caller is the root itself: its process ends with it, and the stop goes on.
#[tokio::test]
async fn a_tree_stop_ends_a_first_delegate_that_starts_before_the_root_closes() {
    let fixture = Fixture::new().await;
    let pauses = fixture.rig.kernel.sessions.close_pauses();
    let root = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&root).await;
    let (closed, go) = pauses.tree_stop.arm(root.id);
    let (reached, close) = pauses.observed.arm(root.id);
    send(&mut agent.io, stop_tree(root.id)).await;
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    let first = fixture.rig.child(root.id, PermissionMode::Ask).await.id;
    close.send(()).unwrap();
    tokio::time::timeout(WAIT, closed).await.unwrap().unwrap();
    let credentials = &fixture.rig.kernel.deps.credentials;
    credentials.lower_floor(agent.identity, PermissionMode::Plan);
    go.send(()).unwrap();
    assert_eq!(result(&mut agent.io).await.unwrap(), ResponseBody::Ok);
    let first = fixture.rig.kernel.sessions.get(first).await.unwrap();
    assert_eq!(first.state, SessionState::Stopped);
    fixture.finish().await;
}

/// `late` starts before the root closes, and its row cannot be read in a list.
#[tokio::test]
async fn a_tree_stop_goes_on_when_it_cannot_read_the_tree_again() {
    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let root = fixture.rig.session(PermissionMode::Ask).await.id;
    let first = fixture.rig.child(root, PermissionMode::Ask).await.id;
    let (reached, go) = sessions.close_pauses().observed.arm(root);
    let late = async {
        tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
        let late = fixture.rig.child(root, PermissionMode::Ask).await.id;
        // This write waits for each earlier one of the new session.
        let row = fleet_store::WriteCmd::UpsertSession(sessions.get(late).await.unwrap());
        fixture.rig.kernel.deps.store.write(row).await.unwrap();
        let db = Paths::new(fixture.rig.home.path()).db;
        let db = rusqlite::Connection::open(db).unwrap();
        let broken = "UPDATE sessions SET state = 'unreadable' WHERE id = ?1";
        assert_eq!(db.execute(broken, [late.as_uuid()]).unwrap(), 1);
        go.send(()).unwrap();
        late
    };
    let (stopped, late) = tokio::join!(sessions.stop_scoped(root, StopScope::Tree), late);
    let error = stopped.unwrap_err().message;
    let start = "The root is stopped, more can still run below, so stop the tree again: ";
    assert!(error.starts_with(start), "{error}");
    let state = async |id| sessions.get(id).await.unwrap().state;
    assert_eq!(state(first).await, SessionState::Stopped);
    assert_eq!(state(late).await, SessionState::Idle);
    fixture.finish().await;
}

/// Each round finds one session more, and that one starts the next while it closes.
#[tokio::test]
async fn a_tree_stop_says_when_it_did_not_see_the_end() {
    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let root = fixture.rig.session(PermissionMode::Ask).await.id;
    let observed = &sessions.close_pauses().observed;
    let mut pause = observed.arm(root);
    let grow = async {
        let mut last = root;
        for _ in 0..5 {
            let (reached, go) = pause;
            tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
            last = fixture.rig.child(last, PermissionMode::Ask).await.id;
            pause = observed.arm(last);
            go.send(()).unwrap();
        }
        drop(pause);
        last
    };
    let (stopped, last) = tokio::join!(sessions.stop_scoped(root, StopScope::Tree), grow);
    let error = stopped.unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable);
    assert!(error.message.contains("more can still run below"));
    assert_eq!(sessions.get(last).await.unwrap().state, SessionState::Idle);
    sessions.stop_scoped(root, StopScope::Tree).await.unwrap();
    let state = sessions.get(last).await.unwrap().state;
    assert_eq!(state, SessionState::Stopped);
    fixture.finish().await;
}

/// `raised` runs the lower mode until its next start. It parks while the root closes, so then
/// the higher mode of its row counts.
#[tokio::test]
async fn a_tree_stop_leaves_a_delegate_that_became_higher() {
    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    let root = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let raised = fixture.rig.child(root, PermissionMode::Ask).await.id;
    let other = fixture.rig.child(root, PermissionMode::Ask).await.id;
    let named = sessions.update(raised, Some("Raised one".into()), None, None);
    named.await.unwrap();
    set_mode(&fixture, raised, PermissionMode::FullAccess).await;
    set_mode(&fixture, root, PermissionMode::Ask).await;
    let (closed, go) = sessions.close_pauses().tree_stop.arm(root);
    send(&mut agent.io, stop_tree(root)).await;
    tokio::time::timeout(WAIT, closed).await.unwrap().unwrap();
    sessions.park(raised).await.unwrap();
    go.send(()).unwrap();
    let refused = result(&mut agent.io).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Unauthorized);
    let left = format!("1 of the tree did not stop (see \"Raised one\" {raised}), the");
    assert!(refused.message.starts_with(&left), "{}", refused.message);
    let state = async |id| sessions.get(id).await.unwrap().state;
    assert_eq!(state(raised).await, SessionState::Parked);
    assert_eq!(state(other).await, SessionState::Stopped);
    fixture.finish().await;
}

/// A row cannot be read. For the named session, the second compare ends the stop. For a delegate,
/// the answer has only its ID.
#[tokio::test]
async fn a_tree_stop_says_which_session_it_cannot_read() {
    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    for named in [true, false] {
        let root = fixture.rig.session(PermissionMode::Ask).await.id;
        let child = fixture.rig.child(root, PermissionMode::Ask).await.id;
        let broken = [child, root][usize::from(named)];
        sessions.park(broken).await.unwrap();
        let (reached, go) = sessions.close_pauses().observed.arm(root);
        send(&mut agent.io, stop_tree(root)).await;
        tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
        fixture.rig.kernel.deps.store.flush().await.unwrap();
        let db = rusqlite::Connection::open(Paths::new(fixture.rig.home.path()).db).unwrap();
        let sql = "UPDATE sessions SET data = '{}' WHERE id = ?1";
        assert_eq!(db.execute(sql, [broken.as_uuid()]).unwrap(), 1);
        go.send(()).unwrap();
        let error = result(&mut agent.io).await.unwrap_err().message;
        let left = format!("1 of the tree did not stop ({child}), the others had ended");
        let start = [left.as_str(), "Fleet could not compare"][usize::from(named)];
        assert!(error.starts_with(start), "{error}");
        assert_eq!(sessions.is_live(child), named);
    }
    fixture.finish().await;
}

/// The agent reported a higher mode than Fleet set. A reopen uses the lower one, a stop compares
/// the one that the row shows.
#[tokio::test]
async fn a_parked_session_counts_with_the_mode_that_its_row_shows() {
    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let target = fixture.rig.session(PermissionMode::Ask).await.id;
    let report = HarnessEvent::PermissionMode(PermissionMode::AcceptEdits);
    fixture.probe.sink(target).send(report).await.unwrap();
    fixture.mode(target, PermissionMode::AcceptEdits).await;
    sessions.park(target).await.unwrap();
    let before = sessions.get(target).await.unwrap();
    assert_eq!(before.reopen_mode(), PermissionMode::Ask);
    let refused = call(&mut fixture.agent(&owner).await.io, stop(target)).await;
    assert_refusal(refused.unwrap_err(), target, "ask", "accept_edits");
    assert_eq!(sessions.get(target).await.unwrap().state, before.state);
    fixture.finish().await;
}

/// Its mode rises after the stop found it, for a tree also after the tree was compared. For the
/// live one, the mode of the caller falls.
#[tokio::test]
async fn a_session_that_became_higher_is_not_stopped() {
    type Ask = fn(SessionId) -> RequestBody;

    let fixture = Fixture::new().await;
    let sessions = &fixture.rig.kernel.sessions;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    let cases: [(Ask, bool); 3] = [(stop, false), (stop_tree, false), (stop_tree, true)];
    for (action, live) in cases {
        let root = fixture.rig.session(PermissionMode::Ask).await.id;
        let child = fixture.rig.child(root, PermissionMode::Ask).await.id;
        if !live {
            sessions.park(root).await.unwrap();
        }
        let before = sessions.get(root).await.unwrap().state;
        let (reached, go) = sessions.close_pauses().observed.arm(root);
        send(&mut agent.io, action(root)).await;
        tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
        let (floor, ceiling) = if live {
            let credentials = &fixture.rig.kernel.deps.credentials;
            credentials.lower_floor(agent.identity, PermissionMode::Plan);
            ("plan", "ask")
        } else {
            set_mode(&fixture, root, PermissionMode::FullAccess).await;
            ("ask", "full_access")
        };
        go.send(()).unwrap();
        let refused = result(&mut agent.io).await.unwrap_err();
        assert_refusal(refused, root, floor, ceiling);
        let state = async |id| sessions.get(id).await.unwrap().state;
        assert_eq!(state(root).await, before);
        assert_eq!(state(child).await, SessionState::Idle);
    }
    fixture.finish().await;
}

async fn set_mode(fixture: &Fixture, id: SessionId, mode: PermissionMode) {
    let sessions = &fixture.rig.kernel.sessions;
    let set = sessions.update_settings(id, Change::Keep, Change::Keep, Some(mode), None);
    set.await.unwrap();
}

/// A project of its own repository, which can be attached, too.
struct Trees<'a> {
    fixture: &'a Fixture,
    project: ProjectId,
    repo: crate::test_tempdir::TempDir,
}

impl<'a> Trees<'a> {
    async fn new(fixture: &'a Fixture) -> Self {
        let repo = crate::test_tempdir::tempdir().unwrap();
        let path = repo.path().to_owned();
        crate::worktree_labels::make_repo(&path).unwrap();
        let (ctx, source) = (RequestCtx::internal(), ProjectSource::Local { path });
        let project = fixture.rig.kernel.projects.add(&ctx, None, source, None);
        let project = project.await.unwrap().id;
        Self {
            fixture,
            project,
            repo,
        }
    }

    /// A worktree of Fleet, or the attached repository, with a file that Git does not know.
    async fn tree(&self, attached: bool) -> Worktree {
        let (ctx, trees) = (RequestCtx::internal(), &self.fixture.rig.kernel.worktrees);
        let entry = if attached {
            let path = self.repo.path().to_owned();
            trees.attach(&ctx, self.project, path, None).await
        } else {
            trees.create(&ctx, self.project, None, None, None).await
        };
        let tree = entry.unwrap().worktree;
        std::fs::write(tree.path.join("note"), "work").unwrap();
        tree
    }

    async fn member(&self, id: WorktreeId, mode: PermissionMode) -> Session {
        let mut req = self.fixture.rig.request(mode);
        (req.cwd, req.worktree) = (None, Some(id));
        let sessions = &self.fixture.rig.kernel.sessions;
        let made = sessions.create(&RequestCtx::internal(), req).await;
        made.unwrap()
    }

    /// `session` is as before, the file is there, and a new session can start.
    async fn assert_unchanged(&self, tree: &Worktree, session: &Session, state: &SessionState) {
        let kernel = &self.fixture.rig.kernel;
        assert_eq!(kernel.sessions.get(session.id).await.unwrap().state, *state);
        let note = std::fs::read_to_string(tree.path.join("note"));
        assert_eq!(note.unwrap(), "work");
        drop(kernel.worktrees.lease(tree.id).unwrap());
    }

    fn forced(&self, way: &str, id: WorktreeId) -> RequestBody {
        let params = serde_json::json!({"id": id, "worktree": id, "project": self.project,
            "recyclable": true, "force": true});
        let body = serde_json::json!({"method": way, "params": params});
        serde_json::from_value(body).unwrap()
    }

    /// Asks for a forced removal and holds it after its first compare, or after its second.
    async fn hold(
        &self,
        (agent, me): (&mut Agent, SessionId),
        second: bool,
        id: WorktreeId,
    ) -> tokio::sync::oneshot::Sender<()> {
        let compared = &self.fixture.rig.kernel.sessions.close_pauses().tree_stop;
        let (reached, go) = compared.arm(me);
        send(&mut agent.io, self.forced("remove_worktree", id)).await;
        tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
        if !second {
            return go;
        }
        let (reached, next) = compared.arm(me);
        go.send(()).unwrap();
        tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
        next
    }
}

#[tokio::test]
async fn a_refused_forced_removal_changes_nothing() {
    let fixture = Fixture::new().await;
    let trees = Trees::new(&fixture).await;
    let sessions = &fixture.rig.kernel.sessions;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    let owned = ["remove_worktree", "recycle_worktree", "reuse_worktree"];
    let attached = ["detach_worktree"];
    for (case, ways) in [
        ("owned", &owned[..]),
        ("by directory", &owned[..]),
        ("by directory, early", &owned[..1]),
        ("attached", &attached[..]),
    ] {
        let tree = trees.tree(case == "attached").await;
        let lower = trees.member(tree.id, PermissionMode::Ask).await;
        let higher = if case.starts_with("by directory") {
            let mut req = fixture.rig.request(PermissionMode::FullAccess);
            req.cwd = Some(tree.path.clone());
            let ctx = RequestCtx::internal();
            let mut row = sessions.create(&ctx, req).await.unwrap();
            if case.ends_with("early") {
                // As Fleet stored it before it recorded the checkout. A reopen does not add it.
                sessions.park(row.id).await.unwrap();
                (row.state, row.checkout) = (SessionState::Parked, None);
                let write = fleet_store::WriteCmd::UpsertSession(row.clone());
                fixture.rig.kernel.deps.store.write(write).await.unwrap();
                let opened = sessions.resume(&ctx, row.id, StopScope::Session);
                opened.await.unwrap();
            }
            row
        } else {
            trees.member(tree.id, PermissionMode::FullAccess).await
        };
        for state in [
            SessionState::Idle,
            SessionState::Parked,
            SessionState::Stopped,
        ] {
            match state {
                SessionState::Parked => sessions.park(higher.id).await.unwrap(),
                SessionState::Stopped => sessions.stop(higher.id).await.unwrap(),
                _ => {}
            }
            for way in ways {
                // Worktree reuse returns Unsupported on Windows before reach checks.
                if cfg!(windows) && *way == "reuse_worktree" {
                    continue;
                }
                let refused = call(&mut agent.io, trees.forced(way, tree.id)).await;
                assert_tree_refusal(&fixture, refused.unwrap_err(), higher.id).await;
                trees.assert_unchanged(&tree, &higher, &state).await;
                let idle = &SessionState::Idle;
                trees.assert_unchanged(&tree, &lower, idle).await;
            }
        }
        // The first compare comes before the drain, which another removal has here.
        let worktrees = &fixture.rig.kernel.worktrees;
        worktrees.set_draining(tree.id, true).unwrap();
        let refused = call(&mut agent.io, trees.forced(ways[0], tree.id)).await;
        assert_tree_refusal(&fixture, refused.unwrap_err(), higher.id).await;
    }
    fixture.finish().await;
}

/// A session with more rights appears, or a live one gets them after the last compare.
#[tokio::test]
async fn a_forced_removal_compares_again_before_it_stops_a_session() {
    let fixture = Fixture::new().await;
    let trees = Trees::new(&fixture).await;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    let tree = trees.tree(false).await;
    let raised = trees.member(tree.id, PermissionMode::Ask).await;
    let go = trees.hold((&mut agent, owner.id), true, tree.id).await;
    let report = HarnessEvent::PermissionMode(PermissionMode::AcceptEdits);
    fixture.probe.sink(raised.id).send(report).await.unwrap();
    fixture.mode(raised.id, PermissionMode::AcceptEdits).await;
    go.send(()).unwrap();
    let mut refused = result(&mut agent.io).await.unwrap_err();
    let start = "The worktree stays, 0 sessions stopped. ";
    refused.message = refused.message.strip_prefix(start).unwrap().to_owned();
    assert_refusal(refused, raised.id, "ask", "accept_edits");
    let idle = &SessionState::Idle;
    trees.assert_unchanged(&tree, &raised, idle).await;

    let tree = trees.tree(false).await;
    let go = trees.hold((&mut agent, owner.id), false, tree.id).await;
    let higher = trees.member(tree.id, PermissionMode::FullAccess).await;
    let sessions = &fixture.rig.kernel.sessions;
    sessions.park(higher.id).await.unwrap();
    go.send(()).unwrap();
    let refused = result(&mut agent.io).await.unwrap_err();
    assert_tree_refusal(&fixture, refused, higher.id).await;
    let parked = &SessionState::Parked;
    trees.assert_unchanged(&tree, &higher, parked).await;

    // In the close itself: one session closes, one does not, and a message waits.
    let (kernel, probe) = (&fixture.rig.kernel, &fixture.probe);
    let id = trees.tree(false).await.id;
    let raised = trees.member(id, PermissionMode::Ask).await.id;
    let parked = trees.member(id, PermissionMode::Ask).await.id;
    trees.member(id, PermissionMode::Ask).await;
    sessions.park(parked).await.unwrap();
    let mail = serde_json::json!({"to": parked, "message": "note", "wake": false});
    let ctx = fleet_harness::tools::ToolCallCtx::default();
    // A sender needs a project, and `owner` has none.
    let sender = trees.member(tree.id, PermissionMode::Ask).await.id;
    let host = kernel.broker.tool_host(sender);
    let sent = host.call(ctx, "fleet_send_message", mail).await;
    assert!(!sent.is_error, "{}", sent.text);
    let mut req = fixture.rig.request(PermissionMode::Ask);
    (req.harness.kind, req.harness.agent) = (HarnessKind::Acp, Some("synthetic".into()));
    (req.cwd, req.worktree) = (None, Some(id));
    let stays = sessions.create(&RequestCtx::internal(), req).await;
    probe.reject_close.store(true, SeqCst);
    probe.gate_acp.store(true, SeqCst);
    probe.close_gate.release.notify_one();
    let (reached, go) = sessions.close_pauses().forced_close.arm(raised);
    send(&mut agent.io, trees.forced("remove_worktree", id)).await;
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    let report = HarnessEvent::PermissionMode(PermissionMode::AcceptEdits);
    probe.sink(raised).send(report).await.unwrap();
    fixture.mode(raised, PermissionMode::AcceptEdits).await;
    go.send(()).unwrap();
    let mut refused = result(&mut agent.io).await.unwrap_err();
    let start = "The worktree stays, 1 sessions stopped. ";
    refused.message = refused.message.strip_prefix(start).unwrap().to_owned();
    assert_refusal(refused, raised, "ask", "accept_edits");
    probe.gate_acp.store(false, SeqCst);
    for id in [raised, stays.unwrap().id] {
        sessions.stop(id).await.unwrap();
    }
    let plain = RequestBody::RemoveWorktree { id, force: false };
    let waits = kernel.handle(&RequestCtx::internal(), plain).await;
    let waits = waits.unwrap_err().message;
    assert!(waits.contains("has a message waiting"), "{waits}");
    fixture.finish().await;
}

/// The lease of a session that has no row yet. Then the caller's own process ends on the way.
#[tokio::test]
async fn a_forced_removal_refuses_during_a_start_and_outlives_its_caller() {
    let fixture = Fixture::new().await;
    let trees = Trees::new(&fixture).await;
    let tree = trees.tree(false).await;
    let owner = trees.member(tree.id, PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    let start = fixture.rig.kernel.worktrees.lease(tree.id).unwrap();
    let removal = trees.forced("remove_worktree", tree.id);
    let refused = call(&mut agent.io, removal).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict);
    let text = "a session is starting in this worktree; try again";
    assert_eq!(refused.message, text);
    drop(start);
    let idle = &SessionState::Idle;
    trees.assert_unchanged(&tree, &owner, idle).await;

    let go = trees.hold((&mut agent, owner.id), true, tree.id).await;
    let credentials = &fixture.rig.kernel.deps.credentials;
    credentials.lower_floor(agent.identity, PermissionMode::Plan);
    go.send(()).unwrap();
    assert_eq!(result(&mut agent.io).await.unwrap(), ResponseBody::Ok);
    assert!(!tree.path.exists());
    fixture.finish().await;
}

/// The delegate has more rights than its parent now.
#[tokio::test]
async fn a_parent_removes_the_worktree_of_its_delegate() {
    let fixture = Fixture::new().await;
    let trees = Trees::new(&fixture).await;
    let sessions = &fixture.rig.kernel.sessions;
    let parent = fixture.rig.session(PermissionMode::FullAccess).await;
    let mut agent = fixture.agent(&parent).await;
    for parked in [false, true] {
        let tree = trees.tree(false).await;
        set_mode(&fixture, parent.id, PermissionMode::FullAccess).await;
        let mut req = fixture.rig.request(PermissionMode::FullAccess);
        (req.cwd, req.worktree) = (None, Some(tree.id));
        let ctx = RequestCtx::internal();
        let child = sessions.create_child(&ctx, parent.id, req);
        let child = child.await.unwrap().id;
        if parked {
            sessions.park(child).await.unwrap();
        }
        set_mode(&fixture, parent.id, PermissionMode::Ask).await;
        let removal = trees.forced("remove_worktree", tree.id);
        let done = call(&mut agent.io, removal).await.unwrap();
        assert_eq!(done, ResponseBody::Ok);
        assert!(!tree.path.exists());
    }
    fixture.finish().await;
}

#[tokio::test]
async fn the_person_is_never_compared_for_a_forced_removal() {
    let fixture = Fixture::new().await;
    let trees = Trees::new(&fixture).await;
    let sessions = &fixture.rig.kernel.sessions;
    let other = fixture.rig.session(PermissionMode::Plan).await.id;
    for kind in [ClientKind::Gui, ClientKind::Cli] {
        let mut person = fixture.local(other, kind).await;
        for way in ["remove", "recycle", "reuse", "detach"] {
            // Worktree reuse returns Unsupported on Windows.
            if cfg!(windows) && way == "reuse" {
                continue;
            }
            let tree = trees.tree(way == "detach").await;
            let parked = trees.member(tree.id, PermissionMode::FullAccess).await;
            sessions.park(parked.id).await.unwrap();
            let live = trees.member(tree.id, PermissionMode::FullAccess).await;
            let body = trees.forced(&format!("{way}_worktree"), tree.id);
            call(&mut person, body).await.unwrap();
            let live = sessions.get(live.id).await.unwrap();
            assert_eq!(live.state, SessionState::Stopped, "{way}");
        }
    }
    fixture.finish().await;
}

#[tokio::test]
async fn conflicting_session_evidence_is_checked() {
    let fixture = Fixture::new().await;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let other = fixture.rig.session(PermissionMode::Ask).await;
    let stream = crate::ipc::connect_paths(&fixture.rig.kernel.deps.paths)
        .await
        .unwrap();
    let (mut invalid, _) = challenge(stream, ClientKind::Cli).await;
    invalid
        .send(ClientMessage::Auth(Auth {
            proof: Proof::ZERO,
            session: Some(SessionProof {
                session: other.id,
                proof: Proof::ZERO,
            }),
            remote: None,
        }))
        .await
        .unwrap();
    assert!(matches!(
        receive(&mut invalid).await,
        ServerMessage::Goodbye {
            reason: GoodbyeReason::Unauthorized
        }
    ));
    let mut callers = Vec::new();
    for kind in [ClientKind::Cli, ClientKind::McpStdio, ClientKind::McpHttp] {
        callers.push(fixture.agent_with_claim(&owner, kind, other.id).await);
    }
    let mut control = fixture.agent(&owner).await;
    let actions: [fn(SessionId) -> RequestBody; 3] =
        [interrupt, stop, |id| RequestBody::ParkSession { id }];
    for action in actions {
        let target = fixture.rig.session(PermissionMode::Ask).await.id;
        let counter = if matches!(action(target), RequestBody::Interrupt { .. }) {
            fixture.run_turn(target).await;
            &fixture.probe.interrupts
        } else {
            &fixture.probe.closes
        };
        let sessions = &fixture.rig.kernel.sessions;
        let before = sessions.get(target).await.unwrap();
        let staged = fixture.stage(target).await;
        let calls = counter.load(SeqCst);
        for caller in &mut callers {
            assert_refusal(
                call(&mut caller.io, action(target)).await.unwrap_err(),
                target,
                "plan",
                "ask",
            );
            assert_eq!(sessions.get(target).await.unwrap().state, before.state);
            assert!(staged.exists());
            assert_eq!(counter.load(SeqCst), calls);
        }
        assert_eq!(
            call(&mut control.io, action(target)).await.unwrap(),
            ResponseBody::Ok
        );
        assert_eq!(counter.load(SeqCst), calls + 1);
    }
    fixture.finish().await;
}

async fn assert_socket_bounds(
    fixture: &Fixture,
    io: &mut Socket,
    mode: PermissionMode,
    floor: &str,
) {
    let actions: [fn(SessionId) -> RequestBody; 3] =
        [interrupt, stop, |id| RequestBody::ParkSession { id }];
    for action in actions {
        let higher = fixture.rig.session(PermissionMode::FullAccess).await.id;
        let equal = fixture.rig.session(mode).await.id;
        let counter = if matches!(action(higher), RequestBody::Interrupt { .. }) {
            fixture.run_turn(higher).await;
            fixture.run_turn(equal).await;
            &fixture.probe.interrupts
        } else {
            &fixture.probe.closes
        };
        let sessions = &fixture.rig.kernel.sessions;
        let state = sessions.get(higher).await.unwrap().state;
        let calls = counter.load(SeqCst);
        assert_refusal(
            call(io, action(higher)).await.unwrap_err(),
            higher,
            floor,
            "full_access",
        );
        assert_eq!(sessions.get(higher).await.unwrap().state, state);
        assert_eq!(counter.load(SeqCst), calls);
        assert_eq!(call(io, action(equal)).await.unwrap(), ResponseBody::Ok);
        assert_eq!(counter.load(SeqCst), calls + 1);
    }
}

/// Only sessions in plan are in reach, and the refusal names the way out for the person.
async fn assert_plan_caller(fixture: &Fixture, io: &mut Socket) {
    assert_socket_bounds(fixture, io, PermissionMode::Plan, "plan").await;
    let trees = Trees::new(fixture).await;
    let tree = trees.tree(false).await;
    let higher = trees.member(tree.id, PermissionMode::FullAccess).await;
    let forced = call(io, trees.forced("remove_worktree", tree.id)).await;
    let mut refused = forced.unwrap_err();
    let way_out = "If you are the person, use the fleet app or a new terminal window.";
    assert!(refused.message.contains(way_out), "{}", refused.message);
    let start = format!("Nothing changed, see \"{}\". ", higher.title);
    refused.message = refused.message.strip_prefix(&start).unwrap().to_owned();
    assert_refusal(refused, higher.id, "plan", "full_access");
    trees.assert_unchanged(&tree, &higher, &higher.state).await;
}

/// The bridge in fleetd connects from fleetd's own process.
#[tokio::test]
async fn an_http_client_outside_an_agent_counts_as_plan() {
    let fixture = Fixture::new().await;
    let mut http = fixture.local(SessionId::new(), ClientKind::McpHttp).await;
    Box::pin(assert_plan_caller(&fixture, &mut http)).await;
    fixture.finish().await;
}

#[tokio::test]
async fn admission_follows_authenticated_evidence() {
    let fixture = Fixture::new().await;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let check = async |mut agent: Agent, kind: ClientKind| {
        let ResponseBody::DaemonStatus(status) = call(&mut agent.io, RequestBody::DaemonStatus)
            .await
            .unwrap()
        else {
            panic!()
        };
        let expected = if kind == ClientKind::McpHttp {
            CallerKind::Unverified
        } else {
            CallerKind::Session
        };
        assert_eq!(status.caller.unwrap().kind, expected);
        assert_socket_bounds(&fixture, &mut agent.io, PermissionMode::Ask, "ask").await;
    };
    for kind in [ClientKind::Cli, ClientKind::McpStdio, ClientKind::McpHttp] {
        check(fixture.agent_with_kind(&owner, kind).await, kind).await;
    }
    // Uses a POSIX `/bin/sh` grandchild wrapper.
    #[cfg(unix)]
    {
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", r#""$@" & wait $!"#, "sh"])
            .arg(std::env::current_exe().unwrap());
        let agent = fixture
            .spawn_agent(command, &owner, ClientKind::McpHttp, owner.id)
            .await;
        check(agent, ClientKind::McpHttp).await;
    }
    fixture.finish().await;
}

/// During the limit after a crash of fleetd, too. The person's app and terminal stay free there.
// Uses POSIX `setsid` and raw-byte Unix domain socket path relay.
#[cfg(unix)]
#[tokio::test]
async fn credential_only_session_is_checked() {
    const RELAY: &str = "FLEET_TEST_ADMISSION_RELAY";
    if let Some(relay) = std::env::var_os(RELAY) {
        rustix::process::setsid().unwrap();
        let fixture = Fixture::new().await;
        let owner = fixture.rig.session(PermissionMode::Ask).await;
        let connect = async || {
            let mut stream = UnixStream::connect(&relay).await.unwrap();
            let path = fixture.rig.kernel.deps.paths.socket.as_os_str().as_bytes();
            let len = path.len().try_into().unwrap();
            stream.write_u16(len).await.unwrap();
            stream.write_all(path).await.unwrap();
            stream
        };
        let caller_of = async |io: &mut Socket| {
            let status = call(io, RequestBody::DaemonStatus).await.unwrap();
            let ResponseBody::DaemonStatus(status) = status else {
                panic!()
            };
            status.caller.map(|caller| (caller.kind, caller.session))
        };
        let kind = ClientKind::McpStdio;
        let mut io = fixture.authenticate(connect().await, owner.id, kind).await;
        let placed = Some((CallerKind::Session, Some(owner.id)));
        assert_eq!(caller_of(&mut io).await, placed);
        assert_socket_bounds(&fixture, &mut io, PermissionMode::Plan, "plan").await;
        drop(io);

        let damaged = fleet_proc::SweepReport {
            registry_problem: Some("damaged".into()),
            ..fleet_proc::SweepReport::default()
        };
        fixture.rig.kernel.set_leftovers(&damaged);
        let unplaced = Some((CallerKind::Unverified, None));
        let mut io = fixture.authenticate(connect().await, owner.id, kind).await;
        assert_eq!(caller_of(&mut io).await, unplaced);
        Box::pin(assert_plan_caller(&fixture, &mut io)).await;
        drop(io);
        for kind in [ClientKind::Gui, ClientKind::Cli] {
            let mut io = fixture.token_only(connect().await, kind).await;
            assert_eq!(caller_of(&mut io).await, unplaced);
            let session = async || fixture.rig.session(PermissionMode::FullAccess).await.id;
            let (running, live, id) = (session().await, session().await, session().await);
            fixture.run_turn(running).await;
            let park = RequestBody::ParkSession { id };
            for action in [interrupt(running), stop(live), park] {
                call(&mut io, action).await.unwrap();
            }
            let fork = call(&mut io, RequestBody::ForkSession { id }).await;
            let refused = fork.unwrap_err().message;
            assert!(refused.contains("has unknown evidence"), "{refused}");
        }
        fixture.finish().await;
        return;
    }

    let home = crate::test_tempdir::tempdir().unwrap();
    let relay_path = home.path().join("relay");
    let relay = UnixListener::bind(&relay_path).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            concat!(module_path!(), "::credential_only_session_is_checked")
                .split_once("::")
                .unwrap()
                .1,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(RELAY, &relay_path)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(WAIT * 3, async {
        for _ in 0..4 {
            use std::io::ErrorKind::{BrokenPipe, ConnectionReset};
            let (mut stream, _) = relay.accept().await.unwrap();
            let mut path = vec![0; usize::from(stream.read_u16().await.unwrap())];
            stream.read_exact(&mut path).await.unwrap();
            let mut socket = UnixStream::connect(OsStr::from_bytes(&path)).await.unwrap();
            let transfer = tokio::io::copy_bidirectional(&mut stream, &mut socket).await;
            let error = transfer.err().map(|error| error.kind());
            assert!(matches!(error, None | Some(BrokenPipe | ConnectionReset)));
        }
        assert!(child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stdio_mcp_lifecycle_obeys_reach() {
    let fixture = Fixture::new().await;
    let kind = ClientKind::McpStdio;
    let ask = fixture.rig.session(PermissionMode::Ask).await;
    let full = fixture.rig.session(PermissionMode::FullAccess).await;
    let mut equal = fixture.agent_with_kind(&full, kind).await;
    let actions: [fn(SessionId) -> RequestBody; 3] =
        [interrupt, stop, |id| RequestBody::ParkSession { id }];
    for action in actions {
        let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
        let counter = if matches!(action(target), RequestBody::Interrupt { .. }) {
            fixture.run_turn(target).await;
            &fixture.probe.interrupts
        } else {
            &fixture.probe.closes
        };
        let before = counter.load(SeqCst);
        assert_eq!(
            call(&mut equal.io, action(target)).await.unwrap(),
            ResponseBody::Ok
        );
        assert_eq!(counter.load(SeqCst), before + 1);
    }
    let mut person = fixture.local(ask.id, kind).await;
    let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
    let closes = fixture.probe.closes.load(SeqCst);
    assert_eq!(
        call(&mut person, stop(target)).await.unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    fixture.finish().await;
}

#[tokio::test]
async fn report_delivery_matches_main() {
    let fixture = Fixture::new().await;
    let owner = fixture.rig.session(PermissionMode::Ask).await;
    let mut agent = fixture.agent(&owner).await;
    for durable in [false, true] {
        let target = fixture.rig.session(PermissionMode::FullAccess).await.id;
        let sink = fixture.probe.sink(target);
        let (paused, release) = fixture.rig.kernel.sessions.turn_end_pause().arm(target);
        fixture
            .rig
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), target, TurnInput::text("test"))
            .await
            .unwrap();
        tokio::time::timeout(WAIT, paused).await.unwrap().unwrap();
        let report = || HarnessEvent::PermissionMode(PermissionMode::Ask);
        if durable {
            sink.send_durable_with(|| Some(report())).await.unwrap();
        } else {
            sink.send(report()).await.unwrap();
        }
        let closes = fixture.probe.closes.load(SeqCst);
        assert_refusal(
            call(&mut agent.io, stop(target)).await.unwrap_err(),
            target,
            "ask",
            "full_access",
        );
        assert_eq!(fixture.probe.closes.load(SeqCst), closes);
        release.send(()).unwrap();
        fixture.mode(target, PermissionMode::Ask).await;
        assert_eq!(
            call(&mut agent.io, stop(target)).await.unwrap(),
            ResponseBody::Ok
        );
        assert_eq!(fixture.probe.closes.load(SeqCst), closes + 1);
    }
    fixture.finish().await;
}
