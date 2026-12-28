use std::time::Duration;

use fleet_protocol::handshake::RemoteProof;
use fleet_protocol::{
    Auth, ClientCodec, ClientInfo, ClientMessage, Codec, Hello, Proof, ProtocolRange, Request,
    RequestBody, ResponseBody, ServerMessage, SessionProof,
};
use futures::{SinkExt as _, StreamExt as _};
use tokio::net::UnixStream;
use tokio_util::codec::Framed;

use super::*;
use crate::server::{Server, ServerOptions};

const CODECS: [Codec; 2] = [Codec::Json, Codec::MessagePack];
pub(crate) static FIRST_BYTE: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(crate) static PARTIAL: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(crate) static RECORDED: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(crate) static REFUSAL: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(crate) static PANIC: LazyLock<crate::test_gate::FailOnce> = LazyLock::new(Default::default);
pub(crate) static ERROR: LazyLock<Switch> = LazyLock::new(Switch::default);
static INVOKES: LazyLock<Mutex<std::collections::HashMap<SessionId, usize>>> =
    LazyLock::new(Mutex::default);

pub(crate) fn count_invoke(id: SessionId) {
    *INVOKES.lock().entry(id).or_default() += 1;
}

struct Lab {
    rig: Fixture,
    server: Server,
    child: tokio::process::Child,
}

impl Lab {
    fn process() -> tokio::process::Child {
        tokio::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    async fn new(kind: HarnessKind, mode: PermissionMode, grant: bool) -> Self {
        let config = DaemonConfig {
            delegation: grant,
            ..DaemonConfig::default()
        };
        let rig = Fixture::with_config(kind, config).await;
        let child = Self::process();
        *rig.driver.pid.lock() = child.id();
        rig.create(kind, mode, None).await;
        let server = Server::bind(
            rig.kernel.clone(),
            ServerOptions {
                max_in_flight: 1,
                max_requests: 1,
                ..ServerOptions::default()
            },
        )
        .await
        .unwrap();
        Self { rig, server, child }
    }

    async fn ready() -> Self {
        let lab = Self::new(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        install_probe(&lab.rig).await;
        lab
    }

    async fn connect(
        &self,
        codec: Codec,
        kind: ClientKind,
        pid: Option<u32>,
        session: bool,
        remote: bool,
    ) -> Wire {
        let stream = self.server.extension_test_stream(pid).unwrap();
        let mut wire = Wire {
            frames: Framed::new(stream, ClientCodec::new(codec)),
            advertised: false,
            markers: Vec::new(),
            deadline_ms: None,
        };
        wire.send(ClientMessage::Hello(Hello {
            protocol: ProtocolRange::CURRENT,
            codec,
            client: ClientInfo {
                kind,
                name: "extension-test".into(),
                version: "0".into(),
            },
            features: vec![],
            client_nonce: None,
            session: None,
        }))
        .await;
        let ServerMessage::Challenge(challenge) = wire.recv().await else {
            panic!("challenge")
        };
        let nonce = &challenge.nonce;
        let deps = &self.rig.kernel.deps;
        let token = fs::read_to_string(&deps.paths.token).unwrap();
        let session = session.then(|| {
            let current = self.rig.driver.credential.lock();
            let credential = current.as_ref().unwrap();
            SessionProof {
                session: *credential.session(),
                proof: Proof::compute(credential.secret(), nonce),
            }
        });
        let auth = Auth {
            proof: Proof::compute(token.trim().as_bytes(), nonce),
            session,
            remote: remote.then(|| RemoteProof {
                proof: deps.remote_secret.proof(nonce),
                controller: None,
            }),
        };
        wire.markers.push(token.trim().to_string());
        wire.markers.push(
            serde_json::to_value(auth.proof)
                .unwrap()
                .as_str()
                .unwrap()
                .into(),
        );
        if let Some(session) = &auth.session {
            wire.markers.push(
                serde_json::to_value(session.proof)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .into(),
            );
            let credential = self
                .rig
                .driver
                .credential
                .lock()
                .as_ref()
                .unwrap()
                .to_env_value();
            wire.markers
                .push(credential.split_once('.').unwrap().1.to_string());
        }
        wire.send(ClientMessage::Auth(auth)).await;
        let ServerMessage::Welcome(welcome) = wire.recv().await else {
            panic!("welcome")
        };
        wire.advertised = welcome.manifest.serves_method("run_extension");
        assert!(!wire.advertised);
        wire
    }

    async fn agent(&self, codec: Codec) -> Wire {
        self.connect(codec, ClientKind::Cli, self.child.id(), true, false)
            .await
    }

    async fn person(&self, codec: Codec, kind: ClientKind) -> Wire {
        self.connect(codec, kind, Some(std::process::id()), false, false)
            .await
    }

    async fn finish(mut self) {
        self.rig.kernel.shutdown().await;
        drop(self.child.stdin.take());
        self.child.wait().await.unwrap();
    }
}

static SESSION_READ: LazyLock<Gate<CancellationToken>> = LazyLock::new(Gate::default);
static PANIC_READ: LazyLock<crate::test_gate::FailOnce> = LazyLock::new(Default::default);

pub(crate) async fn before_session_read(id: SessionId, ctx: &RequestCtx) {
    SESSION_READ.pause_with(id, ctx.cancel.clone()).await;
    assert!(!PANIC_READ.take(id), "session read panic");
}

async fn bounded<T>(event: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), event)
        .await
        .unwrap()
}

impl Wire {
    async fn send_read(&mut self, id: SessionId, deadline_ms: Option<u64>) {
        let mut request = Request::new(1, RequestBody::GetSession { id });
        request.meta.deadline_ms = deadline_ms;
        self.send(ClientMessage::Request(request)).await;
    }

    async fn hold_read(
        &mut self,
        id: SessionId,
        deadline_ms: Option<u64>,
    ) -> (CancellationToken, tokio::sync::oneshot::Sender<()>) {
        let (entered, release) = SESSION_READ.arm(id);
        self.send_read(id, deadline_ms).await;
        (bounded(entered).await.unwrap(), release)
    }

    async fn response(&mut self, id: u64) -> Result<ResponseBody, fleet_protocol::ProtoError> {
        let ServerMessage::Response(reply) = self.recv().await else {
            panic!("expected a response")
        };
        assert_eq!(reply.id, id);
        reply.result
    }

    async fn check_read(&mut self, id: SessionId) {
        self.send_read(id, None).await;
        assert!(matches!(self.response(1).await, Ok(ResponseBody::Session(row)) if row.id == id));
    }
}

#[tokio::test]
async fn session_read_keeps_its_slot_after_disconnect_until_the_handler_returns() {
    let lab = Lab::ready().await;
    let id = lab.rig.id;
    let mut first = lab.person(Codec::Json, ClientKind::Cli).await;
    let mut next = lab.person(Codec::Json, ClientKind::Cli).await;
    let (cancel, release) = first.hold_read(id, None).await;
    drop(first);
    bounded(cancel.cancelled()).await;
    next.send_read(id, None).await;
    assert_eq!(
        next.response(1).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    release.send(()).unwrap();
    bounded(lab.server.wait_for_request_slot()).await;
    next.check_read(id).await;
    lab.finish().await;
}

#[tokio::test]
async fn session_read_deadline_returns_timeout_and_discards_the_late_reply() {
    let lab = Lab::ready().await;
    let id = lab.rig.id;
    let mut wire = lab.person(Codec::Json, ClientKind::Cli).await;
    let (cancel, release) = wire.hold_read(id, Some(0)).await;
    assert_eq!(wire.response(1).await.unwrap_err().code, ErrorCode::Timeout);
    assert!(!cancel.is_cancelled());
    release.send(()).unwrap();
    bounded(lab.server.wait_for_request_slot()).await;
    wire.send(ClientMessage::Request(Request::new(2, RequestBody::Ping)))
        .await;
    assert_eq!(wire.response(2).await.unwrap(), ResponseBody::Pong);
    lab.finish().await;
}

#[tokio::test]
async fn shutdown_acknowledges_then_says_goodbye_while_a_session_read_is_pending() {
    let lab = Lab::ready().await;
    let id = lab.rig.id;
    let mut wire = lab.person(Codec::Json, ClientKind::Cli).await;
    let (cancel, release) = wire.hold_read(id, None).await;
    wire.send(ClientMessage::Request(Request::new(
        2,
        RequestBody::Shutdown,
    )))
    .await;
    assert_eq!(wire.response(2).await.unwrap(), ResponseBody::Ok);
    assert!(matches!(
        wire.recv().await,
        ServerMessage::Goodbye {
            reason: fleet_protocol::GoodbyeReason::Shutdown
        }
    ));
    assert!(cancel.is_cancelled());
    release.send(()).unwrap();
    bounded(lab.server.wait_for_request_slot()).await;
    lab.finish().await;
}

#[tokio::test]
async fn session_read_panic_returns_internal_and_the_next_read_succeeds() {
    let lab = Lab::ready().await;
    let id = lab.rig.id;
    let mut wire = lab.person(Codec::Json, ClientKind::Cli).await;
    PANIC_READ.arm(id);
    wire.send_read(id, None).await;
    let error = wire.response(1).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Internal);
    assert_eq!(error.message, "internal error");
    wire.check_read(id).await;
    lab.finish().await;
}

#[tokio::test]
async fn extension_request_span_identifies_the_request_without_its_arguments() {
    let lab = Lab::ready().await;
    let path = lab.rig.dir.path().join("request.jsonl");
    let subscriber = tracing_subscriber::fmt()
        .with_writer(fs::File::create(&path).unwrap())
        .with_max_level(tracing::Level::DEBUG)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::ENTER)
        .json()
        .finish();
    test_tempdir::keep_log_lines();
    let capture = tracing::subscriber::set_default(subscriber);
    let mut wire = lab.person(Codec::Json, ClientKind::Cli).await;
    assert_eq!(
        wire.request(Some(SessionId::new()), probe_call()).await,
        ExtensionOutcome::Refused
    );
    drop(capture);
    let log = fs::read_to_string(path).unwrap();
    assert!(!log.contains("argument-marker"));
    assert!(log.lines().any(|line| {
        let event: Value = serde_json::from_str(line).unwrap();
        let span = &event["span"];
        span["name"] == "request"
            && span["method"] == "run_extension"
            && span["id"] == 7
            && span["conn"].is_u64()
    }));
    lab.finish().await;
}

struct Wire {
    frames: Framed<UnixStream, ClientCodec>,
    advertised: bool,
    markers: Vec<String>,
    deadline_ms: Option<u64>,
}

impl Wire {
    async fn send(&mut self, frame: ClientMessage) {
        self.frames.send(frame).await.unwrap();
    }

    async fn recv(&mut self) -> ServerMessage {
        tokio::time::timeout(Duration::from_secs(30), self.frames.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .unwrap()
    }

    async fn request(
        &mut self,
        session: Option<SessionId>,
        action: ExtensionAction,
    ) -> ExtensionOutcome {
        let body = RequestBody::RunExtension(RunExtension { session, action });
        let mut request = Request::new(7, body);
        request.meta.deadline_ms = self.deadline_ms;
        self.send(ClientMessage::Request(request)).await;
        let ServerMessage::Response(reply) = self.recv().await else {
            panic!("response")
        };
        assert_eq!(reply.id, 7);
        match reply.result {
            Ok(ResponseBody::ExtensionOutcome(outcome)) => outcome,
            Err(error) if !self.advertised && error.code == ErrorCode::Unauthorized => {
                ExtensionOutcome::Refused
            }
            _ => panic!("expected an extension outcome"),
        }
    }

    async fn refused(&mut self, session: Option<SessionId>) {
        self.reject(session, ExtensionOutcome::Refused).await;
    }

    async fn reject(&mut self, session: Option<SessionId>, expected: ExtensionOutcome) {
        for action in [ExtensionAction::List, tools(), probe_call()] {
            assert_eq!(self.request(session, action).await, expected);
        }
    }
}

fn tools() -> ExtensionAction {
    ExtensionAction::Tools {
        extension: "probe".into(),
    }
}

#[tokio::test]
async fn direct_person_needs_a_target_and_neither_bridge_qualifies() {
    let lab = Lab::ready().await;
    for codec in CODECS {
        for kind in [ClientKind::McpStdio, ClientKind::McpHttp] {
            lab.person(codec, kind)
                .await
                .refused(Some(lab.rig.id))
                .await;
        }
        let mut person = lab.person(codec, ClientKind::Cli).await;
        person.refused(None).await;
        person.refused(Some(lab.rig.id)).await;
        lab.agent(codec).await.refused(None).await;
        lab.connect(
            codec,
            ClientKind::Cli,
            Some(std::process::id()),
            true,
            false,
        )
        .await
        .refused(Some(lab.rig.id))
        .await;
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn agent_needs_ancestry_credential_and_grant() {
    for grant in [true, false] {
        let lab = Lab::new(HarnessKind::Claude, PermissionMode::FullAccess, grant).await;
        install_probe(&lab.rig).await;
        for codec in CODECS {
            if grant {
                lab.connect(codec, ClientKind::Cli, lab.child.id(), false, false)
                    .await
                    .refused(None)
                    .await;
                lab.connect(codec, ClientKind::Cli, None, true, false)
                    .await
                    .refused(None)
                    .await;
                lab.connect(codec, ClientKind::McpStdio, lab.child.id(), true, false)
                    .await
                    .refused(None)
                    .await;
            } else {
                lab.agent(codec).await.refused(None).await;
                lab.person(codec, ClientKind::Cli)
                    .await
                    .refused(Some(lab.rig.id))
                    .await;
            }
        }
        assert!(lab.rig.kernel.queue().workers.get().is_none());
        lab.finish().await;
    }
}

async fn closed(kind: HarnessKind, mode: PermissionMode) {
    let lab = Lab::new(kind, mode, true).await;
    install_probe(&lab.rig).await;
    for codec in CODECS {
        lab.agent(codec).await.refused(None).await;
        lab.person(codec, ClientKind::Cli)
            .await
            .refused(Some(lab.rig.id))
            .await;
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn ask_and_accept_edits_cannot_use_consent_alone() {
    for mode in [PermissionMode::Ask, PermissionMode::AcceptEdits] {
        closed(HarnessKind::Claude, mode).await;
    }
}

#[tokio::test]
async fn plan_is_refused_even_with_consent() {
    closed(HarnessKind::Claude, PermissionMode::Plan).await;
}

#[tokio::test]
async fn remote_and_unverified_cli_claims_cannot_select_a_target() {
    let lab = Lab::ready().await;
    for codec in CODECS {
        for remote in [false, true] {
            let mut wire = lab
                .connect(codec, ClientKind::Cli, None, false, remote)
                .await;
            assert!(!wire.advertised);
            wire.refused(Some(lab.rig.id)).await;
        }
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn slack_and_web_marks_block_root_and_inherited_input() {
    let lab = Lab::ready().await;
    let rig = &lab.rig;
    let remote = rig.kernel.remote_control();
    for root in [rig.id, SessionId::new()] {
        rig.kernel.sessions.set_extension_test_root(rig.id, root);
        remote.mark_external_root(root).await.unwrap();
        for codec in CODECS {
            lab.agent(codec).await.refused(None).await;
            lab.person(codec, ClientKind::Cli)
                .await
                .refused(Some(rig.id))
                .await;
        }
    }
    assert!(rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn potentially_shared_harness_cannot_call_with_one_binding() {
    for kind in [HarnessKind::Codex, HarnessKind::Acp] {
        closed(kind, PermissionMode::FullAccess).await;
    }
}
