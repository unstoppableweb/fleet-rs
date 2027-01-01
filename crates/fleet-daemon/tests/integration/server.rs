//! End-to-end tests of the client-facing server over a real Unix socket,
//! driven by a minimal protocol client built on `fleet-protocol`.
//!
//! Project/worktree/session services are stubs while this slice lands, so
//! these tests only rely on them returning errors.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::many_single_char_names,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::{BTreeMap, VecDeque};
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::path::PathBuf;
#[cfg(unix)]
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use fleet_core::event::{Delta, EventKind};
use fleet_core::{ItemId, ProjectId, SessionEvent, SessionId, Timestamp};
use fleet_daemon::bus::BusConfig;
#[cfg(unix)]
use fleet_daemon::server::Discovery;
use fleet_daemon::server::{InstanceLock, Server, ServerError, ServerOptions};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_proc::Supervisor;
use fleet_protocol::{
    Auth, ClientCodec, ClientInfo, ClientKind, ClientMessage, Codec, Cursor, Epoch, ErrorCode,
    EventBody, GoodbyeReason, Hello, Proof, ProtoError, ProtocolRange, Request, RequestBody,
    ResponseBody, ServerMessage, SnapshotReason, SubscriptionFilter, SubscriptionId, Topics,
    Welcome, auth_proof,
};
#[cfg(unix)]
use fleet_protocol::{CallerKind, CallerView};
use futures::{SinkExt as _, StreamExt as _};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
#[cfg(unix)]
use tokio::process::Command;
use tokio::task::JoinHandle;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

use crate::ipc::{self, IpcStream};

const WAIT: Duration = Duration::from_secs(10);

// -- harness -----------------------------------------------------------------

struct TestDaemon {
    paths: Paths,
    kernel: Arc<Kernel>,
    stop: CancellationToken,
    task: JoinHandle<Result<(), ServerError>>,
    _home: TempDir,
}

async fn open_kernel(config: DaemonConfig) -> (TempDir, Paths, Arc<Kernel>) {
    let home = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(home.path());
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::default()));
    #[cfg(windows)]
    let supervisor = Supervisor::with_outer_job(
        fleet_proc::SupervisorConfig::default(),
        fleet_proc::create_anonymous_job().expect("agents job"),
    );
    #[cfg(not(windows))]
    let supervisor = Supervisor::new();
    let kernel = fleet_daemon::test_support::open(paths.clone(), config, drivers, supervisor)
        .await
        .expect("kernel opens");
    (home, paths, kernel)
}

async fn start() -> TestDaemon {
    start_with(ServerOptions::default()).await
}

async fn start_with(opts: ServerOptions) -> TestDaemon {
    start_configured(opts, DaemonConfig::default()).await
}

async fn start_configured(opts: ServerOptions, config: DaemonConfig) -> TestDaemon {
    let (home, paths, kernel) = open_kernel(config).await;
    let server = Server::bind(Arc::clone(&kernel), opts)
        .await
        .expect("server binds");
    let stop = server.stop_token();
    let task = tokio::spawn(server.run());
    TestDaemon {
        _home: home,
        paths,
        kernel,
        stop,
        task,
    }
}

impl TestDaemon {
    async fn client(&self) -> Client {
        Client::connect(&self.paths, Codec::MessagePack).await
    }

    /// Stops the server and waits for `run` to finish.
    async fn finish(self) {
        self.stop.cancel();
        let result = tokio::time::timeout(WAIT, self.task)
            .await
            .expect("server stops")
            .expect("run task did not panic");
        result.expect("run returned Ok");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn endpoint_api_extensions_are_opt_in_on_the_socket() {
    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
    };

    let daemon = start().await;
    for (name, api) in [
        ("legacy", EndpointApi::Anthropic),
        ("gemini", EndpointApi::Gemini),
    ] {
        daemon
            .kernel
            .deps
            .endpoints
            .put(EndpointProfile {
                id: fleet_core::EndpointId::new(),
                name: name.into(),
                api,
                base_url: "https://proxy.example.test".into(),
                auth: EndpointAuth::None,
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Gateway,
            })
            .await
            .unwrap();
    }
    for understands in [false, true] {
        let features = if understands {
            vec![fleet_protocol::handshake::feature::ENDPOINT_API_EXTENSIONS.into()]
        } else {
            Vec::new()
        };
        let mut client = Client::connect_with(&daemon.paths, Codec::MessagePack, features).await;
        let ResponseBody::Endpoints(list) = client.call(RequestBody::ListEndpoints).await.unwrap()
        else {
            panic!("expected endpoint list");
        };
        assert!(
            list.iter()
                .any(|info| info.profile.api == EndpointApi::Anthropic)
        );
        assert_eq!(
            list.iter()
                .any(|info| info.profile.api == EndpointApi::Gemini),
            understands
        );
    }
    daemon.finish().await;
}

pub(super) struct Client {
    io: Framed<IpcStream, ClientCodec>,
    next_id: u64,
    /// Pushed messages seen while waiting for a response.
    pending: VecDeque<ServerMessage>,
    welcome: Welcome,
}

fn client_info() -> ClientInfo {
    ClientInfo {
        kind: ClientKind::Cli,
        name: "server-test".into(),
        version: "0".into(),
    }
}

fn hello(codec: Codec) -> ClientMessage {
    hello_with(codec, Vec::new())
}

fn hello_with(codec: Codec, features: Vec<compact_str::CompactString>) -> ClientMessage {
    hello_as(codec, features, ClientKind::Cli)
}

fn hello_as(
    codec: Codec,
    features: Vec<compact_str::CompactString>,
    kind: ClientKind,
) -> ClientMessage {
    ClientMessage::Hello(Hello {
        protocol: ProtocolRange::CURRENT,
        codec,
        client: ClientInfo {
            kind,
            ..client_info()
        },
        features,
        client_nonce: None,
        session: None,
    })
}

fn read_token_file(path: &Path) -> Vec<u8> {
    std::fs::read_to_string(path)
        .expect("token file")
        .trim()
        .as_bytes()
        .to_vec()
}

async fn recv_raw(io: &mut Framed<IpcStream, ClientCodec>) -> Option<ServerMessage> {
    let next = tokio::time::timeout(WAIT, io.next())
        .await
        .expect("timed out waiting for the server");
    match next {
        Some(Ok(Ok(msg))) => Some(msg),
        Some(Ok(Err(failure))) => panic!("undecodable server message: {failure}"),
        // End of stream; a reset after Goodbye counts as the end too.
        None | Some(Err(_)) => None,
    }
}

impl Client {
    pub(super) async fn connect(paths: &Paths, codec: Codec) -> Self {
        Self::connect_with(paths, codec, Vec::new()).await
    }

    async fn connect_with(
        paths: &Paths,
        codec: Codec,
        features: Vec<compact_str::CompactString>,
    ) -> Self {
        let endpoint = ipc::endpoint(paths).expect("endpoint");
        Self::connect_at(&endpoint, &paths.token, codec, features).await
    }

    async fn connect_at(
        socket: &Path,
        token: &Path,
        codec: Codec,
        features: Vec<compact_str::CompactString>,
    ) -> Self {
        Self::connect_at_as(socket, token, codec, features, ClientKind::Cli).await
    }

    /// Connects claiming to be a client of `kind`: an in-process `McpHttp`
    /// client is the HTTP MCP bridge, a caller fleetd cannot verify.
    async fn connect_at_as(
        socket: &Path,
        token: &Path,
        codec: Codec,
        features: Vec<compact_str::CompactString>,
        kind: ClientKind,
    ) -> Self {
        let stream = ipc::connect(socket).await.expect("connect");
        let mut io = Framed::new(stream, ClientCodec::new(codec));
        io.send(hello_as(codec, features, kind))
            .await
            .expect("send hello");
        let Some(ServerMessage::Challenge(challenge)) = recv_raw(&mut io).await else {
            panic!("expected Challenge");
        };
        let proof = Proof(auth_proof(
            &read_token_file(token),
            challenge.nonce.as_bytes(),
        ));
        io.send(ClientMessage::Auth(Auth {
            proof,
            session: None,
            remote: None,
        }))
        .await
        .expect("send auth");
        let Some(ServerMessage::Welcome(welcome)) = recv_raw(&mut io).await else {
            panic!("expected Welcome");
        };
        Self {
            io,
            next_id: 1,
            pending: VecDeque::new(),
            welcome,
        }
    }

    async fn send(&mut self, msg: ClientMessage) {
        self.io.send(msg).await.expect("send");
    }

    /// Sends a request and returns its id without waiting.
    pub(super) async fn send_request(&mut self, body: RequestBody) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.send(ClientMessage::Request(Request::new(id, body)))
            .await;
        id
    }

    /// Next message from the server (pending first); `None` at end of stream.
    pub(super) async fn recv(&mut self) -> Option<ServerMessage> {
        if let Some(msg) = self.pending.pop_front() {
            return Some(msg);
        }
        recv_raw(&mut self.io).await
    }

    /// Waits for the response to `id`, parking pushed messages meanwhile.
    async fn response(&mut self, id: u64) -> Result<ResponseBody, ProtoError> {
        let mut parked = Vec::new();
        let result = loop {
            match recv_raw(&mut self.io).await {
                Some(ServerMessage::Response(r)) if r.id == id => break r.result,
                Some(other) => parked.push(other),
                None => panic!("connection closed while waiting for response {id}"),
            }
        };
        self.pending.extend(parked);
        result
    }

    async fn call(&mut self, body: RequestBody) -> Result<ResponseBody, ProtoError> {
        let id = self.send_request(body).await;
        self.response(id).await
    }

    async fn subscribe(
        &mut self,
        filter: SubscriptionFilter,
        after: Option<Cursor>,
    ) -> (SubscriptionId, Cursor) {
        match self
            .call(RequestBody::Subscribe { filter, after })
            .await
            .expect("subscribe")
        {
            ResponseBody::Subscribed { sub, cursor } => (sub, cursor),
            other => panic!("unexpected {other:?}"),
        }
    }

    async fn expect_event(&mut self) -> fleet_protocol::EventEnvelope {
        match self.recv().await {
            Some(ServerMessage::Event(e)) => e,
            other => panic!("expected Event, got {other:?}"),
        }
    }

    /// Reads until the stream ends, returning the final `Goodbye` if any.
    async fn drain_to_eof(&mut self) -> Option<GoodbyeReason> {
        let mut goodbye = None;
        while let Some(msg) = self.recv().await {
            if let ServerMessage::Goodbye { reason } = msg {
                goodbye = Some(reason);
            }
        }
        goodbye
    }

    /// Writes raw bytes after the framed writer is flushed.
    async fn write_raw(&mut self, bytes: &[u8]) {
        self.io.get_mut().write_all(bytes).await.expect("raw write");
    }
}

fn frame(codec: Codec, payload: &[u8]) -> Vec<u8> {
    let mut buf = BytesMut::new();
    buf.put_u32(u32::try_from(payload.len() + 1).unwrap());
    buf.put_u8(codec.tag());
    buf.put_slice(payload);
    buf.to_vec()
}

fn project_removed() -> EventBody {
    EventBody::ProjectRemoved {
        id: ProjectId::new(),
    }
}

fn delta_event(session: SessionId, item: ItemId, text: &str) -> EventBody {
    EventBody::Session {
        project: None,
        event: SessionEvent {
            session,
            seq: 0,
            at: Timestamp(0),
            kind: EventKind::ItemDelta {
                item,
                delta: Delta::Text { text: text.into() },
            },
        },
    }
}

// -- files -------------------------------------------------------------------

// Uses POSIX file-mode bits and Unix socket discovery assertions.
#[cfg(unix)]
#[tokio::test]
async fn bind_publishes_token_and_discovery_with_private_modes() {
    let d = start().await;
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&d.paths.run_dir), 0o700);
    assert_eq!(mode(&d.paths.token), 0o600);
    assert_eq!(mode(&d.paths.discovery), 0o600);

    let token = std::fs::read_to_string(&d.paths.token).unwrap();
    assert_eq!(token.trim().len(), 64);
    assert!(token.trim().bytes().all(|b| b.is_ascii_hexdigit()));

    let disc: Discovery =
        serde_json::from_slice(&std::fs::read(&d.paths.discovery).unwrap()).unwrap();
    assert_eq!(disc.pid, std::process::id());
    assert_eq!(disc.socket, d.paths.socket);
    assert_eq!(disc.protocol, ProtocolRange::CURRENT);
    assert_eq!(&disc.started_at, &d.kernel.info().started_at);
    d.finish().await;
}

// Uses Unix domain socket files via std::os::unix::net::UnixListener.
#[cfg(unix)]
#[tokio::test]
async fn stale_socket_file_is_replaced() {
    let (_home, paths, kernel) = open_kernel(DaemonConfig::default()).await;
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    // A socket file nobody listens on, as a crashed daemon leaves behind.
    drop(std::os::unix::net::UnixListener::bind(&paths.socket).unwrap());
    assert!(paths.socket.exists());

    let server = Server::bind(kernel, ServerOptions::default())
        .await
        .expect("stale socket replaced");
    let stop = server.stop_token();
    let task = tokio::spawn(server.run());
    let mut client = Client::connect(&paths, Codec::MessagePack).await;
    assert!(matches!(
        client.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn second_server_on_same_paths_is_refused() {
    let d = start().await;
    let err = Server::bind(Arc::clone(&d.kernel), ServerOptions::default())
        .await
        .expect_err("second bind must fail");
    assert!(matches!(err, ServerError::AlreadyRunning { .. }), "{err}");
    // The refusal must not have disturbed the running daemon's token.
    let mut client = d.client().await;
    assert!(matches!(
        client.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    d.finish().await;
}

// Uses Unix domain socket files via std::os::unix::net::UnixListener.
#[cfg(unix)]
#[tokio::test]
async fn live_foreign_socket_without_lock_is_refused() {
    let (_home, paths, kernel) = open_kernel(DaemonConfig::default()).await;
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    // Something (e.g. an older daemon without the lock file) holds the socket.
    let _live = std::os::unix::net::UnixListener::bind(&paths.socket).unwrap();
    let err = Server::bind(kernel, ServerOptions::default())
        .await
        .expect_err("live socket");
    assert!(matches!(err, ServerError::AlreadyRunning { .. }), "{err}");
    assert!(paths.socket.exists(), "a live socket must not be removed");
}

// -- handshake ---------------------------------------------------------------

#[tokio::test]
async fn raw_run_extension_without_a_live_target_cannot_start_a_worker() {
    use fleet_protocol::response::ExtensionOutcome;
    use serde_json::json;

    let daemon = start().await;
    let before = daemon.kernel.deps.supervisor.spawned_total();
    for codec in [Codec::MessagePack, Codec::Json] {
        let mut client = Client::connect(&daemon.paths, codec).await;
        let enabled = cfg!(all(
            feature = "ext-host",
            any(target_os = "linux", target_os = "macos")
        ));
        assert_eq!(
            client.welcome.manifest.serves_method("run_extension"),
            enabled
        );
        assert_eq!(
            client.welcome.manifest.has_feature("extensions.panel"),
            enabled
        );
        assert_eq!(
            client.welcome.manifest.has_feature("extensions.press"),
            enabled
        );
        for action in [
            json!({"kind":"press","extension":"checklist","tab":"main","handle":7,"version":"new"}),
            json!({"kind":"panel","extension":"checklist"}),
            json!({"kind":"list"}),
            json!({"kind":"tools","extension":"notes"}),
            json!({"kind":"call","extension":"notes","tool":"add","arguments":{}}),
        ] {
            let body = serde_json::from_value(json!({"method":"run_extension","params":{
                "session":SessionId::new(),"action":action
            }}))
            .unwrap();
            let result = client.call(body).await;
            if enabled {
                assert_eq!(
                    result.unwrap(),
                    ResponseBody::ExtensionOutcome(ExtensionOutcome::Refused {
                        outside_input: false,
                    })
                );
            } else {
                assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
            }
        }
        assert_eq!(
            client.call(RequestBody::Ping).await.unwrap(),
            ResponseBody::Pong
        );
    }
    assert_eq!(daemon.kernel.deps.supervisor.spawned_total(), before);
    daemon.finish().await;
}

#[tokio::test]
async fn handshake_succeeds_with_either_codec() {
    let d = start().await;
    for codec in [Codec::MessagePack, Codec::Json] {
        let mut client = Client::connect(&d.paths, codec).await;
        let w = &client.welcome;
        assert_eq!(w.protocol, fleet_protocol::PROTOCOL_VERSION);
        assert_eq!(w.epoch, d.kernel.bus().epoch());
        assert_eq!(w.daemon.pid, std::process::id());
        assert!(w.manifest.serves_method("ping"));
        assert!(w.manifest.serves_method("subscribe"));
        assert!(matches!(
            client.call(RequestBody::Ping).await,
            Ok(ResponseBody::Pong)
        ));
    }
    d.finish().await;
}

#[tokio::test]
async fn wrong_proof_is_rejected_with_goodbye() {
    let d = start().await;
    let stream = ipc::connect_paths(&d.paths).await.unwrap();
    let mut io = Framed::new(stream, ClientCodec::new(Codec::MessagePack));
    io.send(hello(Codec::MessagePack)).await.unwrap();
    let Some(ServerMessage::Challenge(challenge)) = recv_raw(&mut io).await else {
        panic!("expected Challenge");
    };
    let proof = Proof(auth_proof(b"not the token", challenge.nonce.as_bytes()));
    io.send(ClientMessage::Auth(Auth {
        proof,
        session: None,
        remote: None,
    }))
    .await
    .unwrap();
    assert!(matches!(
        recv_raw(&mut io).await,
        Some(ServerMessage::Goodbye {
            reason: GoodbyeReason::Unauthorized
        })
    ));
    assert!(recv_raw(&mut io).await.is_none(), "connection must close");
    d.finish().await;
}

/// Runs a handshake that proves only `credential` (the zero person proof a
/// client without the token sends) and returns the daemon's answer.
async fn session_only_handshake(
    paths: &Paths,
    credential: &fleet_core::session_credential::SessionCredential,
) -> Option<ServerMessage> {
    let stream = ipc::connect_paths(paths).await.unwrap();
    let mut io = Framed::new(stream, ClientCodec::new(Codec::MessagePack));
    io.send(hello(Codec::MessagePack)).await.unwrap();
    let Some(ServerMessage::Challenge(challenge)) = recv_raw(&mut io).await else {
        panic!("expected Challenge");
    };
    io.send(ClientMessage::Auth(Auth {
        proof: Proof::ZERO,
        session: Some(fleet_protocol::SessionProof {
            session: *credential.session(),
            proof: Proof::compute(credential.secret(), &challenge.nonce),
        }),
        remote: None,
    }))
    .await
    .unwrap();
    recv_raw(&mut io).await
}

// Session credentials are a security boundary (ARCHITECTURE §4, "Callers"):
// a live one lets a client in without the person's token, and one revoked
// with its harness never does.
#[tokio::test]
async fn a_live_session_credential_authenticates_and_a_revoked_one_does_not() {
    let d = start().await;
    let (credential, guard) = d.kernel.deps.credentials.issue(SessionId::new());
    assert!(matches!(
        session_only_handshake(&d.paths, &credential).await,
        Some(ServerMessage::Welcome(_))
    ));
    drop(guard);
    assert!(matches!(
        session_only_handshake(&d.paths, &credential).await,
        Some(ServerMessage::Goodbye {
            reason: GoodbyeReason::Unauthorized
        })
    ));
    // A credential this daemon never issued is refused the same way.
    let foreign = fleet_core::session_credential::SessionCredential::generate(SessionId::new());
    assert!(matches!(
        session_only_handshake(&d.paths, &foreign).await,
        Some(ServerMessage::Goodbye {
            reason: GoodbyeReason::Unauthorized
        })
    ));
    d.finish().await;
}

// An old client sends `Auth` without `session` and must keep connecting; the
// daemon advertises the new feature to it.
#[tokio::test]
async fn an_old_client_without_a_session_proof_still_connects() {
    let d = start().await;
    let client = d.client().await;
    assert!(
        client
            .welcome
            .manifest
            .features
            .iter()
            .any(|f| f == fleet_protocol::handshake::feature::SESSION_CREDENTIALS)
    );
    d.finish().await;
}

#[tokio::test]
async fn version_mismatch_is_rejected() {
    let d = start().await;
    let stream = ipc::connect_paths(&d.paths).await.unwrap();
    let mut io = Framed::new(stream, ClientCodec::new(Codec::Json));
    io.send(ClientMessage::Hello(Hello {
        protocol: ProtocolRange { min: 900, max: 901 },
        codec: Codec::Json,
        client: client_info(),
        features: Vec::new(),
        client_nonce: None,
        session: None,
    }))
    .await
    .unwrap();
    assert!(matches!(
        recv_raw(&mut io).await,
        Some(ServerMessage::Goodbye {
            reason: GoodbyeReason::VersionMismatch
        })
    ));
    d.finish().await;
}

#[tokio::test]
async fn request_before_auth_is_a_protocol_violation() {
    let d = start().await;
    let stream = ipc::connect_paths(&d.paths).await.unwrap();
    let mut io = Framed::new(stream, ClientCodec::new(Codec::MessagePack));
    io.send(ClientMessage::Request(Request::new(1, RequestBody::Ping)))
        .await
        .unwrap();
    assert!(matches!(
        recv_raw(&mut io).await,
        Some(ServerMessage::Goodbye {
            reason: GoodbyeReason::ProtocolViolation
        })
    ));
    d.finish().await;
}

#[tokio::test]
async fn oversized_pre_auth_frame_closes_the_connection() {
    let d = start().await;
    let mut stream = ipc::connect_paths(&d.paths).await.unwrap();
    // Declares 1 MiB: far over the 64 KiB pre-auth cap, rejected on the header.
    let mut header = BytesMut::new();
    header.put_u32(1 << 20);
    header.put_u8(Codec::Json.tag());
    stream.write_all(&header).await.unwrap();
    let mut sink = Vec::new();
    tokio::time::timeout(WAIT, stream.read_to_end(&mut sink))
        .await
        .expect("server closes")
        .ok();
    d.finish().await;
}

#[tokio::test]
async fn silent_peer_hits_the_handshake_timeout() {
    let d = start_with(ServerOptions {
        handshake_timeout: Duration::from_millis(150),
        ..ServerOptions::default()
    })
    .await;
    let mut stream = ipc::connect_paths(&d.paths).await.unwrap();
    let mut sink = Vec::new();
    tokio::time::timeout(WAIT, stream.read_to_end(&mut sink))
        .await
        .expect("server gives up on a silent peer")
        .ok();
    d.finish().await;
}

// -- requests ----------------------------------------------------------------

// Uses Unix parent-PID process-tree attribution without a Job Object.
#[cfg(unix)]
#[tokio::test]
async fn daemon_status_reports_process_tree_attribution() {
    let d = start().await;
    let mut in_process = d.client().await;
    let ResponseBody::DaemonStatus(status) = in_process
        .call(RequestBody::DaemonStatus)
        .await
        .expect("daemon status")
    else {
        panic!("expected DaemonStatus");
    };
    assert_eq!(status.caller.expect("caller view").kind, CallerKind::Person);

    let executable = std::env::current_exe().expect("integration test executable");
    let mut child = Command::new(executable)
        .args([
            "--exact",
            "server::caller_status_child_helper",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("FLEET_TEST_CALLER_MODE", "report_twice")
        .env("FLEET_TEST_CALLER_SOCKET", &d.paths.socket)
        .env("FLEET_TEST_CALLER_TOKEN", &d.paths.token)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn child integration test");
    let child_pid = child.id().expect("child pid");
    let mut stdout = BufReader::new(child.stdout.take().expect("child stdout is piped")).lines();
    let mut stdin = child.stdin.take().expect("child stdin is piped");

    let first = next_caller_report(&mut stdout, "first").await;
    assert_eq!(first.kind, CallerKind::Session);
    assert_eq!(first.session, None);

    let session = SessionId::new();
    let child_start_time = fleet_proc::process_start_time(child_pid).expect("child start time");
    let _process_binding = d.kernel.deps.credentials.bind_process(
        child_pid,
        child_start_time,
        session,
        fleet_core::model::PermissionMode::Ask,
    );
    stdin.write_all(b"continue\n").await.expect("release child");
    stdin.flush().await.expect("flush child input");

    let second = next_caller_report(&mut stdout, "second").await;
    assert_eq!(second.kind, CallerKind::Session);
    assert_eq!(second.session, Some(session));

    let status = tokio::time::timeout(WAIT, child.wait())
        .await
        .expect("child test exits")
        .expect("wait for child test");
    assert!(status.success(), "child test failed: {status}");
    d.finish().await;
}

/// Child-only helper: the parent sets these variables and holds the child
/// between two connections so it can bind the child's pid to a session.
#[tokio::test]
async fn caller_status_child_helper() {
    let (Some(mode), Some(socket), Some(token)) = (
        std::env::var_os("FLEET_TEST_CALLER_MODE"),
        std::env::var_os("FLEET_TEST_CALLER_SOCKET"),
        std::env::var_os("FLEET_TEST_CALLER_TOKEN"),
    ) else {
        return;
    };
    let socket = PathBuf::from(socket);
    let token = PathBuf::from(token);
    if mode == "person_only" {
        let kind = match std::env::var("FLEET_TEST_CALLER_KIND").as_deref() {
            Ok("gui") => ClientKind::Gui,
            _ => ClientKind::Cli,
        };
        let mut client =
            Client::connect_at_as(&socket, &token, Codec::MessagePack, Vec::new(), kind).await;
        for body in [
            RequestBody::SetOnRestart { on_restart: None },
            RequestBody::Shutdown,
        ] {
            let method = body.method();
            let refused = client
                .call(body)
                .await
                .expect_err("an agent process ran a person-only method");
            assert_eq!(refused.code, ErrorCode::Unauthorized, "{method}");
            assert!(
                refused.message.contains("an agent session"),
                "{method}: {}",
                refused.message
            );
        }
        assert!(matches!(
            client.call(RequestBody::Ping).await,
            Ok(ResponseBody::Pong)
        ));
        return;
    }
    assert_eq!(mode, "report_twice");
    let mut client = Client::connect_at(&socket, &token, Codec::MessagePack, Vec::new()).await;
    write_caller_report(&mut client).await;

    let mut input = String::new();
    let mut stdin = BufReader::new(tokio::io::stdin());
    tokio::time::timeout(WAIT, stdin.read_line(&mut input))
        .await
        .expect("parent releases the child")
        .expect("read parent signal");
    assert_eq!(input.trim(), "continue");

    let mut client = Client::connect_at(&socket, &token, Codec::MessagePack, Vec::new()).await;
    write_caller_report(&mut client).await;
}

async fn write_caller_report(client: &mut Client) {
    let ResponseBody::DaemonStatus(status) = client
        .call(RequestBody::DaemonStatus)
        .await
        .expect("daemon status")
    else {
        panic!("expected DaemonStatus");
    };
    let caller = status.caller.expect("caller view");
    let json = serde_json::to_string(&caller).expect("caller JSON");
    let mut stdout = std::io::stdout().lock();
    // libtest writes the child's test name as a prefix before helper output.
    stdout.write_all(b"\n").expect("start caller JSON line");
    stdout
        .write_all(json.as_bytes())
        .expect("write caller JSON");
    stdout.write_all(b"\n").expect("terminate caller JSON");
    stdout.flush().expect("flush caller JSON");
}

#[cfg(unix)]
async fn next_caller_report<R>(stdout: &mut tokio::io::Lines<R>, attempt: &str) -> CallerView
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let line = tokio::time::timeout_at(deadline, stdout.next_line())
            .await
            .unwrap_or_else(|_| panic!("{attempt} caller report arrives before timeout"))
            .expect("read child output")
            .expect("child output contains a caller report");
        if let Ok(caller) = serde_json::from_str::<CallerView>(&line) {
            return caller;
        }
    }
}

#[tokio::test]
async fn ping_and_daemon_status() {
    let d = start().await;
    let mut a = d.client().await;
    let _b = d.client().await;
    assert!(matches!(
        a.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    let Ok(ResponseBody::DaemonStatus(status)) = a.call(RequestBody::DaemonStatus).await else {
        panic!("expected DaemonStatus");
    };
    assert_eq!(status.counters.connections, 2);
    assert_eq!(status.counters.subscriptions, 0);
    assert_eq!(status.epoch, d.kernel.bus().epoch());

    a.subscribe(SubscriptionFilter::default(), None).await;
    let Ok(ResponseBody::DaemonStatus(status)) = a.call(RequestBody::DaemonStatus).await else {
        panic!("expected DaemonStatus");
    };
    assert_eq!(status.counters.subscriptions, 1);
    d.finish().await;
}

#[tokio::test]
async fn unknown_method_gets_unsupported_and_connection_survives() {
    let d = start().await;
    let mut c = d.client().await;
    let raw = br#"{"type":"request","data":{"id":77,"body":{"method":"frobnicate","params":{}}}}"#;
    c.write_raw(&frame(Codec::Json, raw)).await;
    match c.response(77).await {
        Err(e) => assert_eq!(e.code, ErrorCode::Unsupported, "{e}"),
        Ok(body) => panic!("unexpected success {body:?}"),
    }

    // A known method with bad params is InvalidRequest, not Unsupported.
    let raw = br#"{"type":"request","data":{"id":78,"body":{"method":"get_session"}}}"#;
    c.write_raw(&frame(Codec::Json, raw)).await;
    match c.response(78).await {
        Err(e) => assert_eq!(e.code, ErrorCode::InvalidRequest, "{e}"),
        Ok(body) => panic!("unexpected success {body:?}"),
    }

    assert!(matches!(
        c.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    d.finish().await;
}

#[tokio::test]
async fn service_requests_reach_the_kernel() {
    let d = start().await;
    let mut c = d.client().await;
    // The services are stubs: all we need is a typed error, not a hang.
    let err = c
        .call(RequestBody::GetSession {
            id: SessionId::new(),
        })
        .await
        .expect_err("stub returns an error");
    assert_ne!(err.code, ErrorCode::Internal, "{err}");
    d.finish().await;
}

#[tokio::test]
async fn exhausted_request_slots_do_not_block_ping() {
    // Zero slots: every service request is refused immediately, while the
    // inline connection-level methods keep working.
    let d = start_with(ServerOptions {
        max_in_flight: 0,
        ..ServerOptions::default()
    })
    .await;
    let mut c = d.client().await;
    let err = c
        .call(RequestBody::ListProjects {
            page: fleet_protocol::PageRequest::default(),
        })
        .await
        .expect_err("no slots");
    assert_eq!(err.code, ErrorCode::ResourceExhausted);
    assert!(err.retry_after_ms.is_some());
    assert!(matches!(
        c.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    d.finish().await;
}

#[tokio::test]
async fn concurrent_requests_are_all_answered() {
    let d = start().await;
    let mut c = d.client().await;
    let mut ids = Vec::new();
    for _ in 0..50 {
        ids.push(c.send_request(RequestBody::Ping).await);
    }
    for _ in 0..50 {
        ids.push(
            c.send_request(RequestBody::GetSession {
                id: SessionId::new(),
            })
            .await,
        );
    }
    let mut seen = std::collections::HashSet::new();
    while seen.len() < ids.len() {
        match c.recv().await {
            Some(ServerMessage::Response(r)) => {
                assert!(seen.insert(r.id), "duplicate response {}", r.id);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(ids.iter().all(|id| seen.contains(id)));
    d.finish().await;
}

#[tokio::test]
async fn idle_connections_lose_their_lease() {
    let d = start_with(ServerOptions {
        idle_timeout: Duration::from_millis(250),
        ..ServerOptions::default()
    })
    .await;
    let mut c = d.client().await;
    // LeaseRenew keeps it alive past the timeout...
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        c.send(ClientMessage::LeaseRenew).await;
    }
    assert!(matches!(
        c.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    // ...and silence does not.
    assert_eq!(c.drain_to_eof().await, Some(GoodbyeReason::LeaseExpired));
    d.finish().await;
}

/// Every read connection of the store is taken. A status still answers, so the
/// connection goes on and its lease can be renewed.
#[tokio::test]
async fn status_answers_while_the_store_is_busy() {
    let d = start().await;
    let mut c = d.client().await;
    assert!(c.call(RequestBody::DaemonStatus).await.is_ok());
    let (taken, mut all) = tokio::sync::mpsc::unbounded_channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = Arc::new(std::sync::Mutex::new(held));
    for _ in 0..fleet_store::StoreConfig::default().read_pool_size {
        let (store, taken, held) = (d.kernel.deps.store.clone(), taken.clone(), held.clone());
        tokio::spawn(async move {
            store
                .read(move |_| {
                    let _ = taken.send(());
                    // Ends when the test drops `release`.
                    let _ = held.lock().map(|held| held.recv());
                    Ok(())
                })
                .await
        });
        all.recv().await.unwrap();
    }
    let status = tokio::time::timeout(Duration::from_secs(5), c.call(RequestBody::DaemonStatus));
    let Ok(Ok(ResponseBody::DaemonStatus(status))) = status.await else {
        panic!("the status waits for the store");
    };
    assert_eq!(status.counters.projects, 0);
    drop(release);
    d.finish().await;
}

// -- subscriptions -----------------------------------------------------------

#[tokio::test]
async fn subscribe_receives_published_events() {
    let d = start().await;
    let mut c = d.client().await;
    let (sub, head) = c.subscribe(SubscriptionFilter::default(), None).await;
    assert_eq!(head, d.kernel.bus().head());

    d.kernel.bus().publish(project_removed());
    let event = c.expect_event().await;
    assert_eq!(event.sub, sub);
    assert_eq!(event.cursor.seq, head.seq + 1);
    assert_eq!(event.cursor.epoch, d.kernel.bus().epoch());
    assert!(matches!(event.body, EventBody::ProjectRemoved { .. }));

    // The filter is applied server-side.
    let (_only_sessions, _) = c
        .subscribe(
            SubscriptionFilter {
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: false,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await;
    d.kernel.bus().publish(project_removed());
    let first = c.expect_event().await;
    assert_eq!(
        first.sub, sub,
        "only the unfiltered sub sees project events"
    );
    d.finish().await;
}

#[tokio::test]
async fn deltas_arrive_as_batches_and_are_coalesced() {
    let d = start().await;
    let mut c = d.client().await;
    let (sub, _) = c
        .subscribe(
            SubscriptionFilter {
                include_deltas: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await;
    let (session, item) = (SessionId::new(), ItemId::new());
    for part in ["he", "llo"] {
        d.kernel.bus().publish(delta_event(session, item, part));
    }
    let Some(ServerMessage::Deltas(batch)) = c.recv().await else {
        panic!("expected a delta batch");
    };
    assert_eq!(batch.sub, sub);
    assert_eq!(batch.after, d.kernel.bus().head());
    let text: String = batch
        .items
        .iter()
        .filter(|i| i.item == item)
        .map(|i| match &i.delta {
            Delta::Text { text } | Delta::ToolOutput { text } => text.as_str(),
        })
        .collect();
    assert_eq!(text, "hello");
    d.finish().await;
}

#[tokio::test]
async fn deltas_are_rate_limited_per_subscription() {
    let d = start_with(ServerOptions {
        delta_interval: Duration::from_millis(100),
        ..ServerOptions::default()
    })
    .await;
    let mut c = d.client().await;
    c.subscribe(
        SubscriptionFilter {
            include_deltas: true,
            ..SubscriptionFilter::default()
        },
        None,
    )
    .await;
    let (session, item) = (SessionId::new(), ItemId::new());
    d.kernel.bus().publish(delta_event(session, item, "a"));
    let started = tokio::time::Instant::now();
    let Some(ServerMessage::Deltas(_)) = c.recv().await else {
        panic!("expected a batch");
    };
    // More deltas arrive during the pause and are delivered as one batch,
    // not before the interval has elapsed.
    for _ in 0..20 {
        d.kernel.bus().publish(delta_event(session, item, "b"));
    }
    let Some(ServerMessage::Deltas(second)) = c.recv().await else {
        panic!("expected a second batch");
    };
    assert!(started.elapsed() >= Duration::from_millis(90));
    assert_eq!(second.items.len(), 1, "coalesced into one entry");
    d.finish().await;
}

#[tokio::test]
async fn resume_replays_events_after_the_cursor() {
    let d = start().await;
    for _ in 0..3 {
        d.kernel.bus().publish(project_removed());
    }
    let epoch = d.kernel.bus().epoch();
    let mut c = d.client().await;
    let (sub, head) = c
        .subscribe(
            SubscriptionFilter::default(),
            Some(Cursor { epoch, seq: 1 }),
        )
        .await;
    assert_eq!(head.seq, 3);
    let first = c.expect_event().await;
    let second = c.expect_event().await;
    assert_eq!((first.sub, first.cursor.seq), (sub, 2));
    assert_eq!((second.sub, second.cursor.seq), (sub, 3));

    // Live events follow the replay without a gap or duplicate.
    d.kernel.bus().publish(project_removed());
    assert_eq!(c.expect_event().await.cursor.seq, 4);
    d.finish().await;
}

#[tokio::test]
async fn unusable_cursor_yields_snapshot_required_and_a_live_subscription() {
    let d = start().await;
    let mut c = d.client().await;
    let stale = Cursor {
        epoch: Epoch(d.kernel.bus().epoch().0.wrapping_add(1)),
        seq: 0,
    };
    let (sub, head) = c
        .subscribe(SubscriptionFilter::default(), Some(stale))
        .await;
    let notice = c.expect_event().await;
    assert_eq!(notice.sub, sub);
    assert_eq!(notice.cursor, head);
    assert!(matches!(
        notice.body,
        EventBody::SnapshotRequired {
            reason: SnapshotReason::EpochChanged
        }
    ));

    // The subscription is live, so a client that re-lists loses nothing.
    d.kernel.bus().publish(project_removed());
    let live = c.expect_event().await;
    assert_eq!(live.sub, sub);
    assert!(matches!(live.body, EventBody::ProjectRemoved { .. }));
    d.finish().await;
}

#[tokio::test]
async fn unsubscribe_stops_events_and_is_idempotent() {
    let d = start().await;
    let mut c = d.client().await;
    let (sub, _) = c.subscribe(SubscriptionFilter::default(), None).await;
    assert!(matches!(
        c.call(RequestBody::Unsubscribe { sub }).await,
        Ok(ResponseBody::Ok)
    ));
    d.kernel.bus().publish(project_removed());
    // Responses are ordered after anything already queued, so if an event
    // had leaked it would show up before this Pong.
    assert!(matches!(
        c.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    assert!(c.pending.is_empty(), "no event after Unsubscribe");

    assert!(matches!(
        c.call(RequestBody::Unsubscribe { sub }).await,
        Ok(ResponseBody::Ok)
    ));
    let err = c
        .call(RequestBody::Unsubscribe {
            sub: SubscriptionId(9999),
        })
        .await
        .expect_err("never existed");
    assert_eq!(err.code, ErrorCode::NotFound);

    let Ok(ResponseBody::DaemonStatus(status)) = c.call(RequestBody::DaemonStatus).await else {
        panic!("status");
    };
    assert_eq!(status.counters.subscriptions, 0);
    d.finish().await;
}

#[tokio::test]
async fn disconnect_releases_subscriptions_and_connection_count() {
    let d = start().await;
    let mut a = d.client().await;
    {
        let mut b = d.client().await;
        b.subscribe(SubscriptionFilter::default(), None).await;
        b.subscribe(SubscriptionFilter::default(), None).await;
        let Ok(ResponseBody::DaemonStatus(s)) = a.call(RequestBody::DaemonStatus).await else {
            panic!("status");
        };
        assert_eq!((s.counters.connections, s.counters.subscriptions), (2, 2));
    }
    // `b` is dropped: the server notices EOF and cleans up.
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let Ok(ResponseBody::DaemonStatus(s)) = a.call(RequestBody::DaemonStatus).await else {
            panic!("status");
        };
        if (s.counters.connections, s.counters.subscriptions) == (1, 0) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "leaked: {s:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    d.finish().await;
}

#[tokio::test]
async fn event_flood_is_delivered_in_order() {
    let d = start().await;
    let mut c = d.client().await;
    let (sub, _) = c.subscribe(SubscriptionFilter::default(), None).await;
    for _ in 0..2000 {
        d.kernel.bus().publish(project_removed());
    }
    let mut last = 0;
    for _ in 0..2000 {
        let e = c.expect_event().await;
        assert_eq!(e.sub, sub);
        assert!(e.cursor.seq > last);
        last = e.cursor.seq;
    }
    d.finish().await;
}

#[tokio::test]
async fn overflowing_the_lifecycle_lane_ends_the_subscription_with_a_snapshot_notice() {
    let d = start().await;
    let mut c = d.client().await;
    let (sub, _) = c.subscribe(SubscriptionFilter::default(), None).await;
    // The test runtime is single-threaded, so the forwarder cannot run during
    // this loop: the bus lane overflows deterministically.
    for _ in 0..(BusConfig::default().lane_capacity + 5_000) {
        d.kernel.bus().publish(project_removed());
    }
    let mut events = 0;
    loop {
        let e = c.expect_event().await;
        assert_eq!(e.sub, sub);
        if let EventBody::SnapshotRequired { reason } = e.body {
            assert_eq!(reason, SnapshotReason::Lagged);
            break;
        }
        events += 1;
        assert!(
            events < BusConfig::default().lane_capacity + 5_000,
            "the whole flood was buffered"
        );
    }
    // The subscription is over: it no longer counts, and a fresh one works.
    let Ok(ResponseBody::DaemonStatus(s)) = c.call(RequestBody::DaemonStatus).await else {
        panic!("status");
    };
    assert_eq!(s.counters.subscriptions, 0);
    let (fresh, _) = c.subscribe(SubscriptionFilter::default(), None).await;
    assert_ne!(fresh, sub);
    d.finish().await;
}

// -- shutdown ----------------------------------------------------------------

// The person-only methods are a security boundary (ARCHITECTURE §4,
// "Callers"). The oracle is the session-credentials plan (README, D4), not
// the `authority` match: every method the plan names must be person-only, and
// no other method may be. Each entry is the wire name and its category.
const PERSON_ONLY: &[(&str, fleet_daemon::policy::PersonOnly)] = {
    use fleet_daemon::policy::PersonOnly::{
        AccountBinding, Code, DeliveryInspection, DispatchRepair, Lifecycle, NativeBinding, Routing,
    };
    &[
        // 1. Account binding, and what fleet sends to the account.
        ("start_canopy_sign_in", AccountBinding),
        ("wait_canopy_sign_in", AccountBinding),
        ("finish_canopy_sign_in", AccountBinding),
        ("cancel_canopy_sign_in", AccountBinding),
        ("canopy_sign_out", AccountBinding),
        ("start_mcp_sign_in", AccountBinding),
        ("wait_mcp_sign_in", AccountBinding),
        ("finish_mcp_sign_in", AccountBinding),
        ("cancel_mcp_sign_in", AccountBinding),
        ("mcp_sign_out", AccountBinding),
        ("set_canopy_telemetry", AccountBinding),
        ("set_canopy_ingest", AccountBinding),
        ("set_remote_control", AccountBinding),
        ("get_remote_messaging", AccountBinding),
        ("set_remote_messaging", AccountBinding),
        ("decide_remote_pairing", AccountBinding),
        ("remove_remote_device", AccountBinding),
        ("disconnect_remote_session", AccountBinding),
        ("open_remote_pairing", AccountBinding),
        ("close_remote_pairing", AccountBinding),
        // 2. Credentials and traffic routing.
        ("put_endpoint", Routing),
        ("remove_endpoint", Routing),
        ("set_account_proxy", Routing),
        ("remove_account_proxy", Routing),
        ("put_mcp_server", Routing),
        ("remove_mcp_server", Routing),
        ("set_mcp_server_secret", Routing),
        ("clear_mcp_server_secret", Routing),
        // 3. Code that loads into the person's sessions.
        ("add_plugin", Code),
        ("list_extension_approvals", Code),
        ("edit_extension_approval", Code),
        ("remove_plugin", Code),
        ("update_plugin", Code),
        ("add_marketplace", Code),
        ("set_project_plugins", Code),
        ("update_project_plugins", Code),
        ("set_claude_setting_sources", Code),
        ("apply_import", Code),
        // 4. Daemon lifecycle.
        ("shutdown", Lifecycle),
        ("set_on_restart", Lifecycle),
        ("set_usage_resume", Lifecycle),
        ("reaffirm_model_choice", Lifecycle),
        ("dismiss_plan", Lifecycle),
        ("discard_staged_uploads", Lifecycle),
        ("copy_store", Lifecycle),
        ("repair_compaction_marker", Lifecycle),
        ("repair_acp_binding", NativeBinding),
        ("acp_fences", NativeBinding),
        ("list_delegation_delivery", DeliveryInspection),
        ("preview_dispatch_repair", DispatchRepair),
        ("repair_dispatch", DispatchRepair),
        ("get_dispatch_repair_outcome", DispatchRepair),
        ("fork_fresh_history", DispatchRepair),
    ]
};

// Methods other plans add later, which must be person-only as soon as they
// exist: the row a new method picks is forced by the exhaustive match, but
// only this list says it must be the person's.
const PERSON_ONLY_WHEN_ADDED: &[(&str, fleet_daemon::policy::PersonOnly)] = &[
    // Canopy phase 10a, `fleet canopy open`: a signed-in link to the account.
    (
        "open_canopy_web",
        fleet_daemon::policy::PersonOnly::AccountAccess,
    ),
];

fn expected_person_only(method: &str) -> Option<fleet_daemon::policy::PersonOnly> {
    PERSON_ONLY
        .iter()
        .chain(PERSON_ONLY_WHEN_ADDED)
        .find_map(|&(name, why)| (name == method).then_some(why))
}

/// One of every request, from the protocol's own catalog (which its tests
/// hold to `RequestBody::METHODS`), with the person-only ones last and
/// `shutdown` the very last, so a broken gate stops nothing early.
fn every_person_only_request() -> Vec<RequestBody> {
    let mut bodies: Vec<_> = crate::protocol_samples::all_requests()
        .into_iter()
        .filter(|body| expected_person_only(body.method()).is_some())
        .collect();
    bodies.sort_by_key(|body| matches!(body, RequestBody::Shutdown));
    bodies
}

#[tokio::test]
async fn consent_person() {
    use fleet_daemon::ctx::{Caller, Evidence, RequestCtx, SessionCaller};
    use fleet_daemon::policy::{Authority, PersonOnly, authority};
    use serde_json::json;

    let daemon = start().await;
    let endpoint = ipc::endpoint(&daemon.paths).unwrap();
    let mut bridge = Client::connect_at_as(
        &endpoint,
        &daemon.paths.token,
        Codec::MessagePack,
        Vec::new(),
        ClientKind::McpHttp,
    )
    .await;
    let session = SessionId::new();
    let ordinary = RequestBody::UpdateSessionPlugins {
        session,
        patch: serde_json::from_value(json!({"enable":["notes"]})).unwrap(),
    };
    assert_eq!(authority(&ordinary), Authority::Change);
    for op in ["enable", "set_mode", "disable"] {
        let change = if op == "disable" {
            json!({"op":op,"id":"notes"})
        } else {
            json!({"op":op,"id":"notes","mode":"declared","digest":"a".repeat(64),"grants":[]})
        };
        let patch: fleet_core::plugins::PluginPatch = serde_json::from_value(json!({
            "enable":["notes"], "extensions":[change]
        }))
        .unwrap();
        for body in [
            RequestBody::UpdateSessionPlugins {
                session,
                patch: patch.clone(),
            },
            RequestBody::UpdateProjectPlugins {
                project: fleet_core::ProjectId::new(),
                patch,
            },
        ] {
            assert_eq!(authority(&body), Authority::Person(PersonOnly::Code));
            let mut ctx = RequestCtx::internal();
            ctx.caller = Caller::Session(SessionCaller {
                session: Some(session),
                harness: None,
                evidence: Evidence::Tree,
            });
            for context in [ctx, RequestCtx::internal()] {
                let err = daemon
                    .kernel
                    .handle(&context, body.clone())
                    .await
                    .unwrap_err();
                assert_eq!(err.code, ErrorCode::Unauthorized);
            }
            assert_eq!(
                bridge.call(body).await.unwrap_err().code,
                ErrorCode::Unauthorized
            );
        }
    }
    daemon.finish().await;
}

#[test]
fn authority_table_matches_the_plan_for_every_method() {
    use fleet_daemon::policy::{Authority, authority};

    let every = crate::protocol_samples::all_requests();
    assert_eq!(
        every.len(),
        RequestBody::METHODS.len(),
        "the catalog has one request per method"
    );
    for (name, _) in PERSON_ONLY {
        assert!(
            RequestBody::METHODS.contains(name),
            "`{name}` is in the plan's person-only list but no longer a method: \
             update PERSON_ONLY (and the plan) with what replaced it"
        );
    }
    for body in &every {
        let method = body.method();
        if matches!(body, RequestBody::GetRemoteControl) {
            assert_eq!(
                authority(body),
                Authority::Read,
                "get_remote_control stays readable"
            );
        }
        match (expected_person_only(method), authority(body)) {
            (Some(want), Authority::Person(got)) => {
                assert_eq!(got, want, "`{method}` is person-only in the wrong category");
            }
            (Some(_), other) => panic!("`{method}` must be person-only, is {}", other.label()),
            (None, Authority::Person(_)) => panic!(
                "`{method}` is person-only but not in the plan's list: add it to \
                 PERSON_ONLY and the plan (README D4), or give it another row"
            ),
            (None, _) => {}
        }
    }
}

// Through the kernel, with the caller set by hand: an agent session and a
// caller fleetd cannot verify are refused every person-only method, with words
// that tell the agent to ask the person; the person passes the gate.
#[tokio::test]
async fn person_only_methods_refuse_agents_and_unverified_callers_but_not_the_person() {
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    use fleet_daemon::policy::{authority, enforce};

    let d = start().await;
    let agent = Caller::Session(SessionCaller {
        session: Some(SessionId::new()),
        harness: Some(fleet_daemon::ctx::ProcessIdentity {
            pid: 4242,
            start_time: 0,
        }),
        evidence: Evidence::Tree,
    });
    let client = ClientInfo {
        kind: ClientKind::Cli,
        name: "contract".into(),
        version: "0".into(),
    };
    for body in every_person_only_request() {
        let method = body.method();
        for caller in [
            agent.clone(),
            Caller::Unverified {
                conflicting_session_evidence: false,
            },
        ] {
            let mut ctx = fleet_daemon::ctx::RequestCtx::internal();
            ctx.caller = caller.clone();
            let refused = d
                .kernel
                .handle(&ctx, body.clone())
                .await
                .expect_err("a person-only method went through for a non-person");
            let refused = ProtoError::from(refused);
            assert_eq!(
                refused.code,
                ErrorCode::Unauthorized,
                "{method} for {caller:?}"
            );
            assert!(
                refused.message.contains("only the person")
                    && refused.message.contains("Ask the person"),
                "{method}: {}",
                refused.message
            );
            if method == "discard_staged_uploads" {
                assert!(
                    refused.message.contains("removes unsent staged uploads"),
                    "{method}: {}",
                    refused.message
                );
            }
        }
        assert!(
            enforce(
                &Caller::Person,
                0,
                &client,
                method,
                authority(&body),
                &fleet_daemon::policy::AgentGrants::default(),
            )
            .is_ok(),
            "{method} refused the person"
        );
    }
    // And the person's call goes through to the method itself.
    let mut ctx = fleet_daemon::ctx::RequestCtx::internal();
    ctx.caller = Caller::Person;
    if let Err(error) = d
        .kernel
        .handle(&ctx, RequestBody::SetOnRestart { on_restart: None })
        .await
    {
        assert_ne!(ProtoError::from(error).code, ErrorCode::Unauthorized);
    }
    d.finish().await;
}

// `[mcp_servers] agent_sign_in = true` lets a local agent session through the
// four MCP sign-in methods and nothing else: sign-out, Canopy sign-in and every
// other person-only method stay refused to it, and a Remote Control or
// unverified caller is refused the sign-in methods too. (With the setting off,
// the test above refuses the agent all of them.)
#[tokio::test]
async fn agent_mcp_sign_in_grant_admits_only_local_agents_to_the_sign_in_methods() {
    use fleet_daemon::ctx::{Caller, Evidence, RemoteCaller, SessionCaller};
    use fleet_daemon::policy::{AGENT_MCP_SIGN_IN, AgentGrants};

    let d = start_configured(
        ServerOptions::default(),
        DaemonConfig {
            agent_grants: AgentGrants {
                mcp_sign_in: true,
                ..AgentGrants::default()
            },
            ..DaemonConfig::default()
        },
    )
    .await;
    let agent = Caller::Session(SessionCaller {
        session: Some(SessionId::new()),
        harness: Some(fleet_daemon::ctx::ProcessIdentity {
            pid: 4242,
            start_time: 0,
        }),
        evidence: Evidence::Tree,
    });
    let call = |caller: Caller, body: RequestBody| {
        let kernel = Arc::clone(&d.kernel);
        async move {
            let mut ctx = fleet_daemon::ctx::RequestCtx::internal();
            ctx.caller = caller;
            kernel.handle(&ctx, body).await.map_err(ProtoError::from)
        }
    };
    let mut granted = 0;
    for body in every_person_only_request() {
        let method = body.method();
        let result = call(agent.clone(), body.clone()).await;
        if AGENT_MCP_SIGN_IN.contains(&method) {
            granted += 1;
            // Past the gate: the method itself answers (no such server or
            // attempt here), never with `Unauthorized`.
            if let Err(error) = result {
                assert_ne!(error.code, ErrorCode::Unauthorized, "{method}: {error:?}");
            }
            for caller in [
                Caller::Remote(RemoteCaller { controller: None }),
                Caller::Unverified {
                    conflicting_session_evidence: false,
                },
            ] {
                let refused = call(caller.clone(), body.clone())
                    .await
                    .expect_err("the grant admitted a caller that is not a local agent");
                assert_eq!(
                    refused.code,
                    ErrorCode::Unauthorized,
                    "{method} for {caller:?}"
                );
            }
        } else {
            let refused = result.expect_err("the grant admitted another person-only method");
            assert_eq!(refused.code, ErrorCode::Unauthorized, "{method}");
            assert!(
                refused.message.contains("only the person"),
                "{method}: {}",
                refused.message
            );
        }
    }
    assert_eq!(
        granted,
        AGENT_MCP_SIGN_IN.len(),
        "every granted method is a person-only method"
    );
    assert!(!d.kernel.is_shutting_down());
    d.finish().await;
}

// Over the socket, from a caller fleetd cannot verify (the HTTP MCP bridge's
// kind): every person-only method is refused on the connection, whether the
// connection answers it itself (`shutdown`) or hands it to the kernel, and a
// refusal leaves the connection and the daemon serving.
#[tokio::test]
async fn every_person_only_method_is_refused_on_the_socket_to_an_unverified_caller() {
    let d = start().await;
    let endpoint = ipc::endpoint(&d.paths).unwrap();
    let mut bridge = Client::connect_at_as(
        &endpoint,
        &d.paths.token,
        Codec::MessagePack,
        Vec::new(),
        ClientKind::McpHttp,
    )
    .await;
    for body in every_person_only_request() {
        let method = body.method();
        let refused = bridge
            .call(body)
            .await
            .expect_err("an unverified caller ran a person-only method");
        assert_eq!(refused.code, ErrorCode::Unauthorized, "{method}");
        assert!(
            refused.message.contains("only the person"),
            "{method}: {}",
            refused.message
        );
    }
    assert!(matches!(
        bridge.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    assert!(!d.kernel.is_shutting_down());
    d.finish().await;
}

// A real agent process: a child of the daemon's process (so inside its tree)
// with no session credential, claiming to be the CLI and then the app, is
// refused `shutdown` (answered on the connection) and a kernel person-only
// method, and the daemon keeps serving.
#[tokio::test]
async fn a_real_child_process_is_refused_person_only_methods_whatever_it_claims() {
    let d = start().await;
    for kind in ["cli", "gui"] {
        let executable = std::env::current_exe().expect("integration test executable");
        #[cfg(unix)]
        let status = Command::new(executable)
            .args([
                "--exact",
                "server::caller_status_child_helper",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("FLEET_TEST_CALLER_MODE", "person_only")
            .env("FLEET_TEST_CALLER_KIND", kind)
            .env("FLEET_TEST_CALLER_SOCKET", &d.paths.socket)
            .env("FLEET_TEST_CALLER_TOKEN", &d.paths.token)
            .env_remove(fleet_core::session_credential::SESSION_CREDENTIAL_ENV)
            .env_remove(fleet_core::session_credential::SESSION_HOME_ENV)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .status();
        #[cfg(unix)]
        let status = tokio::time::timeout(WAIT, status)
            .await
            .expect("child test exits")
            .expect("run child test");
        #[cfg(windows)]
        let status = {
            let endpoint = ipc::endpoint(&d.paths).expect("endpoint");
            let spec = fleet_proc::SpawnSpec::new(executable)
                .args(["--exact", "server::caller_status_child_helper"])
                .set_env("FLEET_TEST_CALLER_MODE", "person_only")
                .set_env("FLEET_TEST_CALLER_KIND", kind)
                .set_env("FLEET_TEST_CALLER_SOCKET", endpoint)
                .set_env("FLEET_TEST_CALLER_TOKEN", &d.paths.token)
                .remove_env(fleet_core::session_credential::SESSION_CREDENTIAL_ENV)
                .remove_env(fleet_core::session_credential::SESSION_HOME_ENV)
                .stdin(fleet_proc::StdioMode::Null)
                .stdout(fleet_proc::StdioMode::Null);
            let child = d.kernel.deps.supervisor.spawn(spec).expect("spawn child");
            tokio::time::timeout(WAIT, child.wait())
                .await
                .unwrap()
                .unwrap()
        };
        assert!(status.success(), "child claiming {kind}: {status}");
        assert!(!d.kernel.is_shutting_down(), "a child stopped the daemon");
    }
    assert!(matches!(
        d.client().await.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    d.finish().await;
}

#[cfg_attr(
    unix,
    allow(clippy::unused_async, reason = "async on Windows for named-pipe probe")
)]
async fn assert_endpoint_closed(paths: &Paths, endpoint: &Path) {
    #[cfg(unix)]
    {
        let _ = endpoint;
        assert!(!paths.socket.exists(), "socket removed");
    }
    #[cfg(windows)]
    {
        let _ = paths;
        let err = ipc::connect_once(endpoint)
            .await
            .expect_err("endpoint closed");
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::NotFound,
            "endpoint closed: {err}"
        );
    }
}

#[tokio::test]
async fn shutdown_request_replies_then_says_goodbye_and_cleans_up() {
    let d = start().await;
    let endpoint = ipc::endpoint(&d.paths).unwrap();
    let mut a = d.client().await;
    let mut b = d.client().await;
    assert!(matches!(
        a.call(RequestBody::Shutdown).await,
        Ok(ResponseBody::Ok)
    ));
    // The Ok is delivered before Goodbye, on every connection.
    assert_eq!(a.drain_to_eof().await, Some(GoodbyeReason::Shutdown));
    assert_eq!(b.drain_to_eof().await, Some(GoodbyeReason::Shutdown));

    tokio::time::timeout(WAIT, d.task)
        .await
        .expect("run finishes")
        .unwrap()
        .expect("clean exit");
    assert_endpoint_closed(&d.paths, &endpoint).await;
    assert!(!d.paths.discovery.exists(), "discovery removed");
    assert!(d.kernel.is_shutting_down());
    #[cfg(unix)]
    assert!(ipc::connect_once(&endpoint).await.is_err());
    #[cfg(windows)]
    assert_eq!(
        ipc::connect_once(&endpoint).await.unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
}

#[tokio::test]
async fn external_stop_token_shuts_down_gracefully() {
    let d = start().await;
    let endpoint = ipc::endpoint(&d.paths).unwrap();
    let mut c = d.client().await;
    d.stop.cancel();
    assert_eq!(c.drain_to_eof().await, Some(GoodbyeReason::Shutdown));
    let paths = d.paths.clone();
    d.finish().await;
    assert_endpoint_closed(&paths, &endpoint).await;
}

#[tokio::test]
async fn a_new_daemon_can_start_after_a_clean_shutdown() {
    let (home, paths, kernel) = open_kernel(DaemonConfig::default()).await;
    let server = Server::bind(Arc::clone(&kernel), ServerOptions::default())
        .await
        .unwrap();
    server.stop_token().cancel();
    let hold = server.run_with_pre_shutdown(std::future::ready(())).await;
    let hold = hold.unwrap();
    drop(kernel);
    // The caller ends the last work of the daemon before the lock goes.
    let refused = InstanceLock::acquire(&paths).await;
    assert!(matches!(refused, Err(ServerError::AlreadyRunning { .. })));
    drop(hold);

    let (_home2, _paths2, kernel2) = {
        let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::default()));
        let kernel = fleet_daemon::test_support::open(
            paths.clone(),
            DaemonConfig::default(),
            drivers,
            Supervisor::new(),
        )
        .await
        .unwrap();
        (home, paths.clone(), kernel)
    };
    let server = Server::bind(kernel2, ServerOptions::default())
        .await
        .expect("lock and socket were released");
    let endpoint = ipc::endpoint(&paths).unwrap();
    drop(server);
    assert_endpoint_closed(&paths, &endpoint).await;
}

// -- Gate 2a hardening ---------------------------------------------------------

#[tokio::test]
async fn subscription_filters_are_capped_and_order_independent() {
    let d = start().await;
    let mut c = d.client().await;

    // One past the cap is refused, for either list.
    let too_many = |filter: SubscriptionFilter| async {
        let mut c = d.client().await;
        c.call(RequestBody::Subscribe {
            filter,
            after: None,
        })
        .await
    };
    let err = too_many(SubscriptionFilter {
        projects: (0..=SubscriptionFilter::MAX_IDS)
            .map(|_| ProjectId::new())
            .collect(),
        ..SubscriptionFilter::default()
    })
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    let err = too_many(SubscriptionFilter {
        sessions: (0..=SubscriptionFilter::MAX_IDS)
            .map(|_| SessionId::new())
            .collect(),
        ..SubscriptionFilter::default()
    })
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");

    // At the cap, in any order and with duplicates, matching still works.
    let wanted = ProjectId::new();
    let mut projects: Vec<ProjectId> = (0..SubscriptionFilter::MAX_IDS - 2)
        .map(|_| ProjectId::new())
        .collect();
    projects.insert(projects.len() / 2, wanted);
    projects.push(wanted);
    projects.reverse();
    c.subscribe(
        SubscriptionFilter {
            projects,
            ..SubscriptionFilter::default()
        },
        None,
    )
    .await;
    d.kernel.bus().publish(project_removed());
    d.kernel
        .bus()
        .publish(EventBody::ProjectRemoved { id: wanted });
    let event = c.expect_event().await;
    assert!(
        matches!(event.body, EventBody::ProjectRemoved { id } if id == wanted),
        "{:?}",
        event.body
    );
    d.finish().await;
}

// Titles, scheduled records and their events show no session credential, and
// the shown text cannot replace the stored one.
#[tokio::test]
async fn a_scheduled_text_and_a_title_show_no_session_credential() {
    use fleet_core::event::{ContentBlock, TurnInput};
    let d = start().await;
    let features = vec![fleet_protocol::handshake::feature::SCHEDULED_SENDS.into()];
    let mut client = Client::connect_with(&d.paths, Codec::MessagePack, features).await;
    client.subscribe(SubscriptionFilter::default(), None).await;
    // The value goes over two blocks.
    let foreign = SessionId::new();
    let secret = "ab".repeat(32);
    let (left, right) = secret.split_at(40);
    let whole = [format!("t {foreign}.{left}"), format!("{right} end")];
    let shown = [format!("t {foreign}.[redacted]"), " end".to_owned()];
    let title = shown[0].clone();
    let [whole, shown] = [whole, shown].map(|texts| texts.map(|text| ContentBlock::Text { text }));
    let mut input = TurnInput::text("");
    input.content = whole.to_vec();
    let mut create = create_request(&d.paths.home, "fake", None);
    if let RequestBody::CreateSession(create) = &mut create {
        create.initial_prompt = Some(input.clone());
    }
    let Ok(ResponseBody::Session(session)) = client.call(create).await else {
        panic!("expected the session");
    };
    assert_eq!(session.title, title);

    let record = |reply: Result<ResponseBody, ProtoError>| match reply {
        Ok(ResponseBody::ScheduledSend(send)) => *send,
        Ok(ResponseBody::ScheduledSends(page)) => page.items[0].clone(),
        other => panic!("expected a record, got {other:?}"),
    };
    let due_at = Timestamp(Timestamp::now().0 + 3_600_000);
    let schedule = RequestBody::ScheduleSend {
        session: session.id,
        input,
        options: fleet_protocol::request::SendOptions::default(),
        due_at,
        every_s: None,
    };
    let made = record(client.call(schedule).await);
    let id = made.id;
    let list = RequestBody::ListScheduledSends {
        session: None,
        states: Vec::new(),
        page: fleet_protocol::PageRequest::default(),
    };
    let listed = record(client.call(list).await);
    let update = |text: Option<&str>| RequestBody::UpdateScheduledSend {
        id,
        due_at: Some(due_at),
        text: text.map(Into::into),
        expected_revision: None,
    };
    let moved = record(client.call(update(None)).await);
    let event = loop {
        if let EventBody::ScheduledSendUpserted(send) = client.expect_event().await.body {
            break *send;
        }
    };
    for send in [made, listed, moved, event] {
        assert_eq!(send.input.content, shown);
    }
    let refused = client.call(update(Some("x [redacted]"))).await;
    assert!(refused.unwrap_err().message.contains("Replace [redacted]"));
    let kept = d.kernel.scheduled.get(id).await.unwrap();
    assert_eq!((kept.revision, &kept.input.content[..]), (2, &whole[..]));
    // Without a hidden value in the record, the mark is a normal text.
    for text in ["plain", "a [redacted] word"] {
        assert_eq!(record(client.call(update(Some(text))).await).text(), text);
    }
    d.finish().await;
}

fn create_request(cwd: &Path, agent: &str, prompt: Option<&str>) -> RequestBody {
    RequestBody::CreateSession(fleet_protocol::request::CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: fleet_core::model::HarnessRef {
            kind: fleet_core::model::HarnessKind::Fake,
            agent: Some(agent.into()),
        },
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        reasoning_effort: None,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: prompt.map(fleet_core::event::TurnInput::text),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_slots_are_daemon_wide_and_a_gone_client_abandons_its_queued_create() {
    let config = DaemonConfig {
        limits: fleet_daemon::config::Limits {
            max_live_sessions: 1,
            ..Default::default()
        }
        .into(),
        ..DaemonConfig::default()
    };
    let d = start_configured(
        ServerOptions {
            max_requests: 2,
            ..ServerOptions::default()
        },
        config,
    )
    .await;
    let cwd = tempfile::tempdir().unwrap();
    // The only live slot is busy for ~12 s ("echo: go" is 8 chars: 8 chunks).
    let busy = d
        .kernel
        .sessions
        .create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            match create_request(cwd.path(), "fake:chunks=8,interval_ms=1500", Some("go")) {
                RequestBody::CreateSession(req) => req,
                _ => unreachable!(),
            },
        )
        .await
        .unwrap();

    // Two connections queue a create each: both daemon-wide slots are taken.
    let mut a = d.client().await;
    let mut b = d.client().await;
    let mut c = d.client().await;
    let _queued_a = a
        .send_request(create_request(cwd.path(), "fake", None))
        .await;
    let queued_b = b
        .send_request(create_request(cwd.path(), "fake", None))
        .await;
    let probe = |id: SessionId| RequestBody::GetSession { id };
    // Both creates are queued in admission (the only live slot is busy) and
    // hold a request slot each. Give them time to get there before probing:
    // a probe holds a slot itself while it runs.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let err = c.call(probe(SessionId::new())).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted, "{err}");
    assert!(err.retry_after_ms.is_some());
    // A request that needs no slot is unaffected.
    assert!(matches!(
        c.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));

    // Client A goes away: its queued create is abandoned, freeing the slot.
    drop(a);
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match c.call(probe(SessionId::new())).await {
            Err(e) if e.code == ErrorCode::NotFound => break,
            Err(e) => assert_eq!(e.code, ErrorCode::ResourceExhausted, "{e}"),
            Ok(other) => panic!("unexpected {other:?}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slot never freed by the disconnect"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(d.kernel.sessions.counters().total, 1, "no ghost row from A");

    // B (still connected) is served once the busy session lets go; A never
    // produced a session.
    d.kernel.sessions.stop(busy.id).await.unwrap();
    let created = b.response(queued_b).await.expect("B's create completes");
    assert!(matches!(created, ResponseBody::Session(_)), "{created:?}");
    assert_eq!(d.kernel.sessions.counters().total, 2);
    d.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_exit_waits_for_clients_and_sessions_then_stops_the_server() {
    let config = DaemonConfig {
        idle_exit_after: Some(Duration::from_millis(400)),
        ..DaemonConfig::default()
    };
    let d = start_configured(ServerOptions::default(), config).await;
    let cwd = tempfile::tempdir().unwrap();

    // A connected client keeps the daemon up.
    let mut c = d.client().await;
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert!(!d.task.is_finished(), "exited with a client connected");
    assert!(matches!(
        c.call(RequestBody::Ping).await,
        Ok(ResponseBody::Pong)
    ));
    drop(c);

    // So does a live session, with nobody connected.
    let session = d
        .kernel
        .sessions
        .create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            match create_request(cwd.path(), "fake", None) {
                RequestBody::CreateSession(req) => req,
                _ => unreachable!(),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert!(!d.task.is_finished(), "exited with a live session");

    // So does a send scheduled for later, once the session has stopped.
    d.kernel.sessions.stop(session.id).await.unwrap();
    let later = d
        .kernel
        .scheduled
        .schedule(
            &fleet_daemon::ctx::RequestCtx::internal(),
            session.id,
            fleet_core::event::TurnInput::text("tomorrow"),
            fleet_core::model::SendOptions::default(),
            Timestamp(Timestamp::now().as_millis() + 86_400_000),
            None,
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert!(!d.task.is_finished(), "exited with a send pending");

    // None of them: it leaves on its own, gracefully.
    let endpoint = ipc::endpoint(&d.paths).unwrap();
    d.kernel.scheduled.cancel(later.id).await.unwrap();
    let result = tokio::time::timeout(WAIT, d.task)
        .await
        .expect("idle daemon exits")
        .expect("run task did not panic");
    result.expect("run returned Ok");
    assert_endpoint_closed(&d.paths, &endpoint).await;
}

#[tokio::test]
async fn status_reports_projects_and_session_counters() {
    use fleet_core::model::{Project, ProjectSource};
    let d = start().await;
    let now = Timestamp::now();
    for name in ["one", "two"] {
        let id = ProjectId::new();
        d.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertProject(Project {
                rank: None,
                id,
                slug: fleet_core::Slug::parse(name).unwrap(),
                name: name.into(),
                source: ProjectSource::Local {
                    path: d.paths.home.join(name),
                },
                mirror_path: d.paths.mirror(id),
                default_branch: "main".into(),
                local_repo: None,
                state: fleet_core::model::ProjectState::Ready,
                created_at: now,
                reuse: fleet_core::model::WorktreeReuse::default(),
            }))
            .await
            .unwrap();
    }
    let cwd = tempfile::tempdir().unwrap();
    d.kernel
        .sessions
        .create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            match create_request(cwd.path(), "fake", None) {
                RequestBody::CreateSession(req) => req,
                _ => unreachable!(),
            },
        )
        .await
        .unwrap();
    let mut c = d.client().await;
    let Ok(ResponseBody::DaemonStatus(status)) = c.call(RequestBody::DaemonStatus).await else {
        panic!("expected DaemonStatus");
    };
    assert_eq!(status.counters.projects, 2);
    assert_eq!(status.counters.sessions, 1);
    assert_eq!(status.counters.sessions_live, 1);
    assert_eq!(status.counters.connections, 1);
    d.finish().await;
}

// Uses POSIX directory mode bits via DirBuilderExt and PermissionsExt.
#[cfg(unix)]
#[tokio::test]
async fn kernel_open_makes_the_data_root_and_its_directories_private() {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
    let parent = tempfile::tempdir().unwrap();
    let home = parent.path().join("fleet-home");
    // A previous (older) daemon left a world-readable directory behind.
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o755)
        .create(home.join("repos"))
        .unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();

    let paths = Paths::new(&home);
    let kernel = fleet_daemon::test_support::open(
        paths.clone(),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
    )
    .await
    .expect("kernel opens");
    for dir in paths.private_dirs() {
        let mode = std::fs::metadata(dir)
            .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700, "{} is {mode:o}", dir.display());
    }
    // The database lives inside the private root.
    assert!(paths.db.exists());
    kernel.shutdown().await;
}

// -- turn outcomes ---------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_labels_are_negotiated_on_pages_snapshots_and_event_replay() {
    use fleet_core::event::{ItemBody, Role};
    use fleet_protocol::PageRequest;

    let daemon = start().await;
    let before = daemon.kernel.bus().head();
    let labels = serde_json::json!({"role": "builder"});
    let mut creator =
        Client::connect_with(&daemon.paths, Codec::Json, vec!["session.labels".into()]).await;
    let params = serde_json::from_value(serde_json::json!({
        "harness": {"kind": "fake"}, "cwd": daemon.paths.home, "labels": labels,
    }))
    .unwrap();
    let ResponseBody::Session(session) = creator
        .call(RequestBody::CreateSession(params))
        .await
        .unwrap()
    else {
        panic!("expected the created session");
    };
    for codec in [Codec::Json, Codec::MessagePack] {
        for supports_labels in [false, true] {
            let features = if supports_labels {
                vec!["session.labels".into()]
            } else {
                Vec::new()
            };
            let mut reader = Client::connect_with(&daemon.paths, codec, features).await;
            assert!(reader.welcome.manifest.has_feature("session.labels"));
            reader
                .subscribe(SubscriptionFilter::default(), Some(before))
                .await;
            let ResponseBody::Transcript(page) = reader
                .call(RequestBody::GetTranscript {
                    session: session.id,
                    page: PageRequest::default(),
                    before: None,
                })
                .await
                .unwrap()
            else {
                panic!("expected a transcript");
            };
            let item = page
                .items
                .iter()
                .find(|item| item.order == Some(2))
                .unwrap();
            let body = serde_json::to_value(&item.body).unwrap();
            if supports_labels {
                assert_eq!(body["type"], "session_labels");
                assert_eq!(body["labels"], labels);
            } else {
                assert!(matches!(
                    item.body,
                    ItemBody::Message {
                        role: Role::System,
                        ..
                    }
                ));
            }
            assert!(item.created_at.is_some());

            let ResponseBody::SessionOpened(snapshot) = reader
                .call(RequestBody::OpenSession {
                    session: session.id,
                    tail: 10,
                    include_deltas: false,
                    include_commands: false,
                })
                .await
                .unwrap()
            else {
                panic!("expected a session snapshot");
            };
            assert_eq!(
                serde_json::to_value(&snapshot.session).unwrap()["labels"],
                labels
            );
            assert_eq!(
                snapshot.items.iter().find(|entry| entry.id == item.id),
                Some(item)
            );
            loop {
                let message = reader.expect_event().await;
                if let EventBody::Session { event, .. } = message.body
                    && let EventKind::ItemUpserted { item: sent } = event.kind
                    && sent.order == Some(2)
                {
                    assert_eq!(sent.id, item.id);
                    assert_eq!(sent.body, item.body);
                    break;
                }
            }
        }
    }
    daemon.finish().await;
}

/// A stored focused response reaches a client that listed
/// `item.focused_response` as it is, and an older one as an assistant
/// message with its label and text, the same id and order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn focused_responses_are_negotiated_per_client() {
    use fleet_core::event::{ContentBlock, Item, ItemBody, Role};
    use fleet_core::model::{HarnessKind, HarnessRef};
    use fleet_protocol::handshake::feature::ITEM_FOCUSED_RESPONSE;

    let d = start().await;
    let session = d
        .kernel
        .sessions
        .create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            fleet_protocol::request::CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                speed: None,
                mcp_servers: None,
                harness: HarnessRef::new(HarnessKind::Fake),
                worktree: None,
                cwd: Some(d.paths.home.clone()),
                model: None,
                reasoning_effort: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                no_endpoint: false,
                plugins: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .expect("create")
        .id;
    let item = Item {
        created_at: None,
        source: None,
        id: ItemId::new(),
        turn: None,
        parent: None,
        native_id: None,
        order: None,
        body: ItemBody::FocusedResponse {
            text: "The build is green.".into(),
        },
        hosted_message_id: None,
    };
    d.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertItem {
            session,
            item: item.clone(),
        })
        .await
        .expect("store the item");
    for listed in [false, true] {
        let features = if listed {
            vec![ITEM_FOCUSED_RESPONSE.into()]
        } else {
            Vec::new()
        };
        let mut client = Client::connect_with(&d.paths, Codec::MessagePack, features).await;
        assert!(client.welcome.manifest.has_feature(ITEM_FOCUSED_RESPONSE));
        let page = match client
            .call(RequestBody::GetTranscript {
                session,
                page: fleet_protocol::PageRequest::default(),
                before: Some(String::new()),
            })
            .await
            .expect("transcript")
        {
            ResponseBody::Transcript(page) => page,
            other => panic!("unexpected {other:?}"),
        };
        let got = page
            .items
            .iter()
            .find(|i| i.id == item.id)
            .expect("the focused response");
        let want = if listed {
            item.body.clone()
        } else {
            ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "**Focused Response**\n\nThe build is green.".into(),
                }],
            }
        };
        assert_eq!(got.body, want, "listed: {listed}");
        assert!(got.order.is_some());
    }
    d.finish().await;
}

/// A stored harness transition reaches a client that listed
/// `session.handoff` as it is, and one that did not as a system message with
/// the same id, order and words. The daemon advertises
/// the feature since the apply path landed (phase 03).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn harness_transitions_are_negotiated_per_client() {
    use fleet_core::event::{Item, ItemBody};
    use fleet_core::handoff::{HarnessTransition, TransitionOutcome};
    use fleet_core::model::{HarnessKind, HarnessRef};
    use fleet_protocol::handshake::feature::SESSION_HANDOFF;

    let d = start().await;
    let session = d
        .kernel
        .sessions
        .create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            fleet_protocol::request::CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                speed: None,
                mcp_servers: None,
                harness: HarnessRef::new(HarnessKind::Fake),
                worktree: None,
                cwd: Some(d.paths.home.clone()),
                model: None,
                reasoning_effort: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                no_endpoint: false,
                plugins: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .expect("create")
        .id;
    let item = Item {
        created_at: None,
        source: None,
        id: ItemId::new(),
        turn: None,
        parent: None,
        native_id: None,
        order: None,
        body: ItemBody::HarnessTransition(Box::new(HarnessTransition {
            at: Timestamp(1_794_330_065_123),
            from: HarnessRef::new(HarnessKind::Claude),
            from_model: Some("opus".into()),
            to: HarnessRef::new(HarnessKind::Codex),
            to_model: None,
            context_bytes: 1,
            items_sent: 1,
            items_omitted: None,
            from_native: None,
            resumed: false,
            impacted: Vec::new(),
            rebuilt: false,
            outcome: TransitionOutcome::Failed {
                code: fleet_core::handoff::HandoffFailure::SignIn,
            },
        })),
        hosted_message_id: None,
    };
    d.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertItem {
            session,
            item: item.clone(),
        })
        .await
        .expect("store the item");
    for listed in [false, true] {
        let features = if listed {
            vec![SESSION_HANDOFF.into()]
        } else {
            Vec::new()
        };
        let mut client = Client::connect_with(&d.paths, Codec::MessagePack, features).await;
        assert!(client.welcome.manifest.has_feature(SESSION_HANDOFF));
        let page = match client
            .call(RequestBody::GetTranscript {
                session,
                page: fleet_protocol::PageRequest::default(),
                before: Some(String::new()),
            })
            .await
            .expect("transcript")
        {
            ResponseBody::Transcript(page) => page,
            other => panic!("unexpected {other:?}"),
        };
        let got = page
            .items
            .iter()
            .find(|i| i.id == item.id)
            .expect("the transition");
        let mut want = if listed {
            item.clone()
        } else {
            item.downgraded_handoff().expect("a transition")
        };
        // A page fills the position and the creation time, as the store
        // records them; the live item carries neither.
        want.order = got.order;
        want.created_at = got.created_at;
        assert_eq!(got, &want, "listed: {listed}");
        assert!(got.order.is_some());
        assert!(got.created_at.is_some());

        // A queue to a harness this daemon cannot run is refused before it
        // changes anything, not even the model it carries.
        let before = d.kernel.sessions.get(session).await.expect("row");
        let refused = client
            .call(RequestBody::UpdateSessionSettings {
                handoff: Some(fleet_protocol::HandoffChange::Queue {
                    harness: HarnessRef::new(HarnessKind::Codex),
                    force: true,
                    covers: None,
                }),
                id: session,
                model: fleet_core::Change::Set("gpt-6.2-sol".into()),
                reasoning_effort: fleet_core::Change::Keep,
                permission_mode: None,
                speed: None,
            })
            .await
            .expect_err("refused");
        assert_eq!(refused.code, fleet_protocol::ErrorCode::Unsupported);
        assert_eq!(d.kernel.sessions.get(session).await.expect("row"), before);
    }
    d.finish().await;
}

/// The turn-end and notice rows reach a client that listed
/// `feature::TURN_OUTCOMES` as they are, and one that did not as a system
/// message with the same words (it would fail to decode an unknown item type).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turn_end_rows_are_downgraded_for_a_client_without_the_feature() {
    use fleet_core::event::{ContentBlock, ItemBody, Role, TurnInput, TurnOutcome};
    use fleet_core::model::{HarnessKind, HarnessRef};
    use fleet_protocol::request::CreateSession;

    let d = start().await;
    let session = d
        .kernel
        .sessions
        .create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                speed: None,
                mcp_servers: None,
                harness: HarnessRef::new(HarnessKind::Fake),
                worktree: None,
                cwd: Some(d.paths.home.clone()),
                model: None,
                reasoning_effort: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                no_endpoint: false,
                plugins: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .expect("create");
    // Wait for the event that says the turn ended: the row's `last_turn` is set
    // a moment before the turn-end item is readable from the store.
    let mut sub = d
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe");
    let turn = d
        .kernel
        .sessions
        .send_turn(
            &fleet_daemon::ctx::RequestCtx::internal(),
            session.id,
            TurnInput::text("go\n!fail provider said no"),
        )
        .await
        .expect("send");
    loop {
        let delivery = tokio::time::timeout(WAIT, sub.next())
            .await
            .expect("the turn never ended")
            .expect("bus closed");
        if let fleet_daemon::bus::Delivery::Event(e) = delivery
            && let EventBody::Session { event, .. } = &*e.body
            && matches!(&event.kind, EventKind::TurnEnded { turn: t, .. } if *t == turn)
        {
            break;
        }
    }

    for (has_rows, lifecycle) in [(false, false), (true, false), (false, true), (true, true)] {
        let features = [
            (has_rows, fleet_protocol::handshake::feature::TURN_OUTCOMES),
            (
                lifecycle,
                fleet_protocol::handshake::feature::SESSION_LIFECYCLE,
            ),
        ]
        .into_iter()
        .filter(|(enabled, _)| *enabled)
        .map(|(_, name)| name.into())
        .collect();
        let mut client = Client::connect_with(&d.paths, Codec::MessagePack, features).await;
        let manifest = &client.welcome.manifest;
        assert!(manifest.has_feature(fleet_protocol::handshake::feature::TURN_OUTCOMES));

        let page = match client
            .call(RequestBody::GetTranscript {
                session: session.id,
                page: fleet_protocol::PageRequest::default(),
                before: Some(String::new()),
            })
            .await
            .expect("transcript")
        {
            ResponseBody::Transcript(page) => page,
            other => panic!("unexpected {other:?}"),
        };
        let opened = match client
            .call(RequestBody::OpenSession {
                session: session.id,
                tail: 10,
                include_deltas: false,
                include_commands: false,
            })
            .await
            .expect("open")
        {
            ResponseBody::SessionOpened(opened) => opened,
            other => panic!("unexpected {other:?}"),
        };
        // The row says how the last turn ended, whatever the client lists.
        assert!(matches!(
            opened.session.last_turn.as_ref().map(|l| &l.outcome),
            Some(TurnOutcome::Failed { message, .. }) if message == "provider said no"
        ));
        for (what, items) in [("page", &page.items), ("open", &opened.items)] {
            assert_eq!(
                items.iter().any(|i| matches!(i.body,
                ItemBody::SessionCreated { at } if at == session.created_at)),
                lifecycle,
                "{what}"
            );
            assert_eq!(
                items
                    .iter()
                    .any(|i| matches!(i.body, ItemBody::SessionState { .. })),
                lifecycle,
                "{what}"
            );
            if !lifecycle {
                assert!(items.iter().any(|i| matches!(&i.body, ItemBody::Message { role: Role::System, content }
                    if content.iter().any(|b| matches!(b, ContentBlock::Text { text } if text.starts_with("Session created"))))), "{what}");
            }
            let last = items
                .iter()
                .rev()
                .find(|i| {
                    match &i.body {
                ItemBody::TurnEnd(_) => true,
                ItemBody::Message { role: Role::System, content } => content.iter().any(|b|
                    matches!(b, ContentBlock::Text { text } if text.starts_with("turn failed:"))),
                _ => false,
            }
                })
                .expect("turn-end row");
            if has_rows {
                assert!(
                    matches!(&last.body, ItemBody::TurnEnd(TurnOutcome::Failed { .. })),
                    "{what}: {last:?}"
                );
            } else {
                let ItemBody::Message {
                    role: Role::System,
                    content,
                } = &last.body
                else {
                    panic!("{what}: expected a system message, got {last:?}");
                };
                assert_eq!(
                    content,
                    &[ContentBlock::Text {
                        text: "turn failed: provider said no".into()
                    }],
                    "{what}"
                );
            }
        }
    }
    d.finish().await;
}

#[tokio::test]
async fn startup_marker_publication_failure_does_not_abort_or_release_instance_lock() {
    let mut builder = tempfile::Builder::new();
    builder.prefix("fl.");
    #[cfg(unix)]
    let home = builder.tempdir_in("/tmp").unwrap();
    #[cfg(not(unix))]
    let home = builder.tempdir().unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(paths.run_dir.join("starting.json")).unwrap();
    let lock = fleet_daemon::server::InstanceLock::acquire(&paths)
        .await
        .expect("advisory progress cannot abort startup");
    assert!(matches!(
        fleet_daemon::server::InstanceLock::acquire(&paths).await,
        Err(ServerError::AlreadyRunning { .. })
    ));
    drop(lock);
    assert!(
        paths.run_dir.join("starting.json").is_dir(),
        "foreign marker directory survives"
    );
}

// Uses Unix flock via rustix::fs::flock.
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn transient_client_probe_does_not_reject_the_real_starter() {
    use rustix::fs::{FlockOperation, flock};
    let home = tempfile::Builder::new()
        .prefix("fl.")
        .tempdir_in("/tmp")
        .unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let probe = std::fs::File::create(paths.run_dir.join("fleetd.lock")).unwrap();
    flock(&probe, FlockOperation::LockExclusive).unwrap();
    let (entered, attempting) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        entered.send(()).unwrap();
        fleet_daemon::server::InstanceLock::acquire(&paths).await
    });
    attempting.await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(probe);
    let lock = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .expect("a short-lived client probe must not reject fleetd");
    drop(lock);
}
