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

#[path = "panel_tests.rs"]
mod panels;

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

#[tokio::test]
async fn native_withdrawal_orders_the_invoke_and_the_handoff() {
    for (gate, count, expected) in [
        (&*BEFORE_WRITE, 0, REFUSED),
        (&*AFTER_WRITE, 1, ExtensionOutcome::Unknown),
        (&*FIRST_BYTE, 1, ExtensionOutcome::NotReleased),
    ] {
        let rig = approved().await;
        let path = rig.dir.path().join("native.jsonl");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(fs::File::create(&path).unwrap())
            .json()
            .finish();
        test_tempdir::keep_log_lines();
        let capture = tracing::subscriber::set_default(subscriber);
        let host = rig.native().await;
        let (reached, release) = gate.arm(rig.id);
        let mut call = Box::pin(native_read(&host));
        tokio::select! {
            ready = reached => ready.unwrap(),
            result = &mut call => panic!("early answer: {result:?}"),
        }
        rig.remove_probe().await;
        let _ = release.send(());
        let answer = call.await;
        assert!(answer.is_error);
        assert_eq!(answer.text, expected.error_note().unwrap().1);
        assert_eq!(INVOKES.lock().remove(&rig.id), Some(count + 1));
        drop(capture);
        let log = fs::read_to_string(path).unwrap();
        let results: Vec<_> = log
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
            .filter(|fields| fields["caller"] == "native")
            .map(|mut fields| fields["result"].take())
            .collect();
        let last = match expected {
            ExtensionOutcome::NotReleased => "abandoned",
            ExtensionOutcome::Unknown => "unknown",
            _ => "refused",
        };
        assert_eq!(results, ["success", last]);
        rig.kernel.shutdown().await;
    }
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

    fn worker(&self) {
        self.rig
            .kernel
            .queue()
            .workers
            .set(crate::ext_worker::tests::built())
            .unwrap();
    }

    async fn connect(
        &self,
        codec: Codec,
        kind: ClientKind,
        pid: Option<u32>,
        session: bool,
        remote: bool,
    ) -> Wire {
        self.connect_with(codec, kind, pid, session, remote, &[])
            .await
    }

    async fn connect_with(
        &self,
        codec: Codec,
        kind: ClientKind,
        pid: Option<u32>,
        session: bool,
        remote: bool,
        features: &[&str],
    ) -> Wire {
        let stream = self.server.extension_test_stream(pid).unwrap();
        let mut wire = Wire {
            frames: Framed::new(stream, ClientCodec::new(codec)),
            advertised: false,
            panel_changes: false,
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
            features: features.iter().map(|name| (*name).into()).collect(),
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
        let key = if kind == ClientKind::Gui && session.is_some() {
            &[][..]
        } else {
            token.trim().as_bytes()
        };
        let auth = Auth {
            proof: Proof::compute(key, nonce),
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
        wire.panel_changes = welcome.manifest.has_feature("extensions.panel_changed");
        let event = welcome.manifest.serves_event("session_panel_changed");
        assert_eq!(wire.panel_changes, event);
        assert!(!wire.advertised || matches!(kind, ClientKind::Cli | ClientKind::Gui));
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
        REFUSED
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
    panel_changes: bool,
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
        match self.response(7).await {
            Ok(ResponseBody::ExtensionOutcome(outcome)) => outcome,
            Err(error) if !self.advertised && error.code == ErrorCode::Unauthorized => REFUSED,
            _ => panic!("expected an extension outcome"),
        }
    }

    async fn refused(&mut self, session: Option<SessionId>) {
        self.reject(session, REFUSED).await;
    }

    async fn reject(&mut self, session: Option<SessionId>, expected: ExtensionOutcome) {
        for action in [ExtensionAction::List, tools(), probe_call()] {
            assert_eq!(self.request(session, action).await, expected);
        }
    }

    async fn private_refusal(&mut self, target: SessionId, kind: &str) {
        assert!(self.advertised);
        for action in [
            ExtensionAction::List,
            tools(),
            probe_call(),
            ExtensionAction::Tools {
                extension: "absent".into(),
            },
            ExtensionAction::Call {
                extension: "absent".into(),
                tool: "read".into(),
                arguments: from_value(json!({"input":"argument-marker"})).unwrap(),
            },
        ] {
            let reply = self.request(Some(target), action).await;
            assert_eq!(serde_json::to_value(reply).unwrap(), json!({"kind":kind}));
        }
    }

    async fn allowed(&mut self, session: Option<SessionId>) {
        let list = self.request(session, ExtensionAction::List).await;
        assert_eq!(
            list,
            ExtensionOutcome::Extensions {
                extensions: vec!["probe".into()],
                temporary: true
            }
        );
        assert!(self.advertised);
        assert!(
            matches!(self.request(session, tools()).await, ExtensionOutcome::Tools { tools, temporary: true } if tools.len() == 1 && tools[0].name == "read")
        );
        assert_eq!(
            self.request(session, probe_call()).await,
            ExtensionOutcome::Result {
                text: "0".into(),
                is_error: false,
                temporary: true
            }
        );
    }
}

pub(super) fn tools() -> ExtensionAction {
    ExtensionAction::Tools {
        extension: "probe".into(),
    }
}

#[tokio::test]
async fn cli_requires_a_target_and_mcp_bridges_are_refused() {
    let lab = Lab::ready().await;
    for codec in CODECS {
        for kind in [ClientKind::McpStdio, ClientKind::McpHttp] {
            lab.person(codec, kind)
                .await
                .refused(Some(lab.rig.id))
                .await;
        }
        let mut person = lab.person(codec, ClientKind::Cli).await;
        person.reject(None, ExtensionOutcome::MissingSession).await;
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
async fn outside_parent_can_call_but_an_inherited_proof_is_refused() {
    use fleet_core::session_credential::{
        SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV, SessionCredential,
    };

    const CHILD: &str = "FLEET_TEST_EXTENSION_NESTED";
    if std::env::var_os(CHILD).is_none() {
        let home = test_tempdir::tempdir().unwrap();
        let credential = SessionCredential::generate(SessionId::new());
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(std::thread::current().name().unwrap())
            .env(CHILD, "1")
            .env(SESSION_CREDENTIAL_ENV, credential.to_env_value())
            .env(SESSION_HOME_ENV, home.path())
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }
    rustix::process::setsid().unwrap();
    let parent = fleet_proc::parent_pid(std::process::id()).unwrap();
    let lab = Lab::ready().await;
    *lab.rig.driver.credential.lock() = Some(SessionCredential::from_env().unwrap());
    for codec in CODECS {
        let mut nested = lab
            .connect(codec, ClientKind::Cli, Some(parent), true, false)
            .await;
        nested.private_refusal(lab.rig.id, "refused").await;
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.worker();
    for codec in CODECS {
        lab.connect(codec, ClientKind::Cli, Some(parent), false, false)
            .await
            .allowed(Some(lab.rig.id))
            .await;
    }
    let rig = &lab.rig;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    panels::check_changes(&lab, parent, true).await;
    for claim in [false, true] {
        let mut wire = lab
            .connect(Codec::Json, ClientKind::Cli, Some(parent), claim, false)
            .await;
        assert!(wire.advertised);
        let result = wire.request(Some(rig.id), panel()).await;
        if claim {
            assert_eq!(result, REFUSED);
        } else {
            assert!(matches!(result, ExtensionOutcome::Panel { .. }));
        }
    }
    lab.finish().await;
}

#[tokio::test]
async fn app_with_only_a_session_proof_is_refused() {
    let lab = Lab::ready().await;
    for codec in CODECS {
        lab.connect(
            codec,
            ClientKind::Gui,
            Some(std::process::id()),
            true,
            false,
        )
        .await
        .private_refusal(lab.rig.id, "refused")
        .await;
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn direct_app_and_cli_can_select_a_live_target() {
    let lab = Lab::ready().await;
    lab.worker();
    for codec in CODECS {
        for kind in [ClientKind::Gui, ClientKind::Cli] {
            lab.person(codec, kind)
                .await
                .allowed(Some(lab.rig.id))
                .await;
        }
    }
    lab.finish().await;
}

#[tokio::test]
async fn claude_cli_can_use_its_own_session() {
    let lab = Lab::ready().await;
    lab.worker();
    for codec in CODECS {
        let mut agent = lab.agent(codec).await;
        agent
            .reject(Some(lab.rig.id), ExtensionOutcome::SessionOverride)
            .await;
        agent.allowed(None).await;
    }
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
async fn delegate_can_use_its_own_session_but_cannot_name_its_parent() {
    let mut lab = Lab::ready().await;
    lab.worker();
    let parent = lab.rig.id;
    let mut parent_process = std::mem::replace(&mut lab.child, Lab::process());
    *lab.rig.driver.pid.lock() = lab.child.id();
    let sessions = &lab.rig.kernel.sessions;
    let request = from_value(json!({"harness":{"kind":"claude"},"cwd":lab.rig.dir.path(),
        "permission_mode":PermissionMode::FullAccess,"no_endpoint":true}))
    .unwrap();
    let child = sessions
        .create_child(&RequestCtx::internal(), parent, request)
        .await
        .unwrap();
    assert_eq!(child.parent, Some(parent));
    lab.rig.lower().await;
    lab.rig.id = child.id;
    let entry = lab.rig.kernel.deps.plugins.get("probe").await.unwrap();
    enable_probe(&lab.rig, &entry).await;
    let host = lab.rig.turn("approved delegate").await;
    let native = native_read(&host).await;
    for codec in CODECS {
        let mut agent = lab.agent(codec).await;
        agent.private_refusal(parent, "session_override").await;
        agent.allowed(None).await;
    }
    lab.finish().await;
    drop(parent_process.stdin.take());
    parent_process.wait().await.unwrap();
    assert_eq!(native, ToolOutput::ok("0"));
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
async fn an_external_mark_on_the_session_or_its_root_blocks_requests() {
    let lab = Lab::ready().await;
    let rig = &lab.rig;
    let remote = rig.kernel.remote_control();
    for root in [rig.id, SessionId::new()] {
        rig.kernel.sessions.set_extension_test_root(rig.id, root);
        remote.mark_external_root(root).await.unwrap();
        for codec in CODECS {
            for (mut wire, session) in [
                (lab.agent(codec).await, None),
                (lab.person(codec, ClientKind::Cli).await, Some(rig.id)),
            ] {
                for action in [ExtensionAction::List, tools()] {
                    assert_eq!(wire.request(session, action).await, REFUSED);
                }
                let reply = wire.request(session, probe_call()).await;
                assert_eq!(
                    serde_json::to_value(reply).unwrap(),
                    json!({"kind":"refused","outside_input":true})
                );
            }
        }
    }
    assert!(rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn outside_input_requires_a_grant() {
    let lab = Lab::new(HarnessKind::Claude, PermissionMode::FullAccess, false).await;
    install_probe(&lab.rig).await;
    let id = lab.rig.id;
    lab.rig
        .kernel
        .remote_control()
        .mark_external_root(id)
        .await
        .unwrap();
    assert_eq!(lab.rig.run(&person(), probe_call()).await, REFUSED);
    for codec in CODECS {
        lab.person(codec, ClientKind::Cli)
            .await
            .refused(Some(id))
            .await;
        lab.agent(codec).await.refused(None).await;
    }
    lab.finish().await;
}

#[tokio::test]
async fn outside_input_is_not_reported_for_unknown_origin() {
    let lab = Lab::ready().await;
    let kernel = &lab.rig.kernel;
    let remote = kernel.remote_control();
    remote.mark_external_root(lab.rig.id).await.unwrap();
    kernel
        .deps
        .store
        .write(WriteCmd::PutKv {
            key: "remote.slack/fixture".into(),
            value: b"[".to_vec(),
        })
        .await
        .unwrap();
    remote.reset_test_root_import().await;
    assert_eq!(remote.root_mark(lab.rig.id).await.unwrap(), None);
    for codec in CODECS {
        lab.agent(codec).await.refused(None).await;
    }
    lab.finish().await;
}

#[tokio::test]
async fn outside_input_is_checked_until_the_first_byte() {
    for (gate, outside_input) in [(&*FIRST_BYTE, false), (&*PARTIAL, true)] {
        let lab = Lab::ready().await;
        let mut wire = lab.agent(Codec::Json).await;
        let remote = lab.rig.kernel.remote_control();
        remote.mark_external_root(lab.rig.id).await.unwrap();
        let reply = pending(&lab, &mut wire, gate, own_call(), async |rig| {
            let _lock = remote.root_lock(rig.id).await;
            let key = fleet_store::kv::external_root_key(rig.id);
            rig.kernel
                .deps
                .store
                .write(WriteCmd::DeleteKv(key))
                .await
                .unwrap();
        })
        .await;
        assert_eq!(reply, ExtensionOutcome::Refused { outside_input });
        lab.finish().await;
    }
}

#[tokio::test]
async fn outside_input_is_withheld_from_a_replaced_caller_at_first_byte() {
    for codec in CODECS {
        let lab = Lab::ready().await;
        let mut wire = lab.agent(codec).await;
        lab.rig
            .kernel
            .remote_control()
            .mark_external_root(lab.rig.id)
            .await
            .unwrap();
        let reply = pending(&lab, &mut wire, &FIRST_BYTE, own_call(), async |rig| {
            rig.kernel.sessions.park(rig.id).await.unwrap();
            rig.kernel
                .sessions
                .resume(&person(), rig.id, fleet_protocol::StopScope::Session)
                .await
                .unwrap();
        })
        .await;
        assert_eq!(reply, REFUSED);
        lab.finish().await;
    }
}

#[tokio::test]
async fn codex_and_acp_cannot_call_with_one_binding() {
    for kind in [HarnessKind::Codex, HarnessKind::Acp] {
        closed(kind, PermissionMode::FullAccess).await;
    }
}

async fn pending(
    lab: &Lab,
    wire: &mut Wire,
    gate: &Gate,
    request: RunExtension,
    change: impl AsyncFnOnce(&Fixture),
) -> ExtensionOutcome {
    let (reached, release) = gate.arm(lab.rig.id);
    let mut reply = Box::pin(wire.request(request.session, request.action));
    tokio::select! {
        event = reached => event.unwrap(),
        outcome = &mut reply => panic!("early reply: {outcome:?}"),
    }
    change(&lab.rig).await;
    let _ = release.send(());
    reply.await
}

#[tokio::test]
async fn discovery_rechecks_even_an_empty_selection_before_release() {
    for codec in CODECS {
        for (empty, action) in [
            (true, ExtensionAction::List),
            (false, ExtensionAction::List),
            (false, tools()),
        ] {
            let lab = Lab::new(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
            if !empty {
                install_probe(&lab.rig).await;
            }
            let mut wire = lab.person(codec, ClientKind::Cli).await;
            let request = RunExtension {
                session: Some(lab.rig.id),
                action,
            };
            let outcome = pending(&lab, &mut wire, &FIRST_BYTE, request, async |rig| {
                if empty {
                    install_probe(rig).await;
                } else {
                    rig.change(json!({"extensions":[{"op":"disable","id":"probe"}]}))
                        .await;
                }
            })
            .await;
            assert_eq!(
                outcome,
                if empty {
                    ExtensionOutcome::Busy
                } else {
                    REFUSED
                }
            );
            assert!(lab.rig.kernel.queue().workers.get().is_none());
            lab.finish().await;
        }
    }
}

#[tokio::test]
async fn unrelated_selection_change_makes_discovery_busy() {
    let lab = Lab::ready().await;
    for (codec, change) in CODECS.into_iter().zip(["enable", "disable"]) {
        let mut wire = lab.agent(codec).await;
        let request = RunExtension {
            session: None,
            action: tools(),
        };
        let result = pending(&lab, &mut wire, &FIRST_BYTE, request, async |rig| {
            rig.change(json!({change:["notes"]})).await;
        })
        .await;
        assert_eq!(result, ExtensionOutcome::Busy);
        assert!(matches!(
            wire.request(None, tools()).await,
            ExtensionOutcome::Tools { .. }
        ));
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn outside_input_takes_precedence_over_a_busy_selection() {
    for gate in [&*BEFORE_RECHECK, &*FIRST_BYTE] {
        let lab = Lab::ready().await;
        let mut wire = lab.agent(Codec::Json).await;
        let request = RunExtension {
            session: None,
            action: tools(),
        };
        let result = pending(&lab, &mut wire, gate, request, async |rig| {
            let remote = rig.kernel.remote_control();
            remote.mark_external_root(rig.id).await.unwrap();
            rig.change(json!({"enable":["notes"]})).await;
        })
        .await;
        assert_eq!(result, REFUSED);
        lab.finish().await;
    }
}

async fn stop_at_first_byte(action: ExtensionAction, expected: ExtensionOutcome) {
    for codec in CODECS {
        let lab = Lab::ready().await;
        lab.worker();
        let id = lab.rig.id;
        if expected == REFUSED {
            let remote = lab.rig.kernel.remote_control();
            remote.mark_external_root(id).await.unwrap();
        }
        let mut wire = lab.person(codec, ClientKind::Cli).await;
        let (reached, _release) = FIRST_BYTE.arm(id);
        let request = RunExtension {
            session: Some(id),
            action: action.clone(),
        };
        wire.send(ClientMessage::Request(Request::new(
            1,
            RequestBody::RunExtension(request),
        )))
        .await;
        tokio::time::timeout(Duration::from_secs(30), reached)
            .await
            .unwrap()
            .unwrap();
        wire.send(ClientMessage::Request(Request::new(2, RequestBody::Ping)))
            .await;
        wire.send(ClientMessage::Request(Request::new(
            3,
            RequestBody::Shutdown,
        )))
        .await;
        for (number, body) in [
            (1, ResponseBody::ExtensionOutcome(expected.clone())),
            (2, ResponseBody::Pong),
            (3, ResponseBody::Ok),
        ] {
            let ServerMessage::Response(reply) = wire.recv().await else {
                panic!("missing response")
            };
            assert_eq!(reply.id, number);
            assert_eq!(reply.result.unwrap(), body);
        }
        assert!(matches!(
            wire.recv().await,
            ServerMessage::Goodbye {
                reason: fleet_protocol::GoodbyeReason::Shutdown
            }
        ));
        lab.finish().await;
    }
}

#[tokio::test]
async fn shutdown_withholds_the_result_before_queued_replies_and_goodbye() {
    stop_at_first_byte(probe_call(), ExtensionOutcome::NotReleased).await;
}

#[tokio::test]
async fn shutdown_replaces_the_pending_list_before_goodbye() {
    stop_at_first_byte(ExtensionAction::List, ExtensionOutcome::Busy).await;
}

#[tokio::test]
async fn shutdown_preserves_a_refused_call_before_goodbye() {
    stop_at_first_byte(probe_call(), REFUSED).await;
    for codec in CODECS {
        let lab = Lab::ready().await;
        let mut wire = lab.agent(codec).await;
        let (reached, release) = REFUSAL.arm(lab.rig.id);
        let mut request = own_call();
        let ExtensionAction::Call { extension, .. } = &mut request.action else {
            unreachable!()
        };
        *extension = "other".into();
        wire.send(ClientMessage::Request(Request::new(
            1,
            RequestBody::RunExtension(request),
        )))
        .await;
        tokio::time::timeout(Duration::from_secs(30), reached)
            .await
            .unwrap()
            .unwrap();
        lab.server.stop_token().cancel();
        release.send(()).unwrap();
        let ServerMessage::Response(reply) = wire.recv().await else {
            panic!("missing refusal")
        };
        assert_eq!(reply.id, 1);
        assert_eq!(
            reply.result.unwrap(),
            ResponseBody::ExtensionOutcome(REFUSED)
        );
        assert!(matches!(
            wire.recv().await,
            ServerMessage::Goodbye {
                reason: fleet_protocol::GoodbyeReason::Shutdown
            }
        ));
        assert!(lab.rig.kernel.queue().workers.get().is_none());
        lab.finish().await;
    }
}

#[tokio::test]
async fn handler_panic_returns_a_status_and_the_next_request_succeeds() {
    let lab = Lab::ready().await;
    for codec in CODECS {
        let mut wire = lab.agent(codec).await;
        for (action, expected) in [
            (probe_call(), ExtensionOutcome::Unknown),
            (tools(), ExtensionOutcome::Unavailable),
            (ExtensionAction::List, ExtensionOutcome::Unavailable),
        ] {
            PANIC.arm(lab.rig.id);
            assert_eq!(wire.request(None, action).await, expected);
            assert!(matches!(
                wire.request(None, tools()).await,
                ExtensionOutcome::Tools { .. }
            ));
        }
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

async fn plan(rig: &Fixture) {
    use fleet_core::Change;
    rig.kernel
        .sessions
        .update_settings(
            rig.id,
            Change::Keep,
            Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn plan_before_invoke_refuses_but_before_release_withholds_the_answer() {
    for codec in CODECS {
        for (gate, count) in [(&BEFORE_WRITE, 0), (&FIRST_BYTE, 1)] {
            let lab = Lab::ready().await;
            lab.worker();
            let mut wire = lab.agent(codec).await;
            let request = RunExtension {
                session: None,
                action: probe_call(),
            };
            let outcome = pending(&lab, &mut wire, gate, request, plan).await;
            assert_eq!(
                outcome,
                if count == 0 {
                    REFUSED
                } else {
                    ExtensionOutcome::NotReleased
                }
            );
            assert_eq!(
                INVOKES.lock().remove(&lab.rig.id).unwrap_or_default(),
                count
            );
            lab.finish().await;
        }
    }
}

#[tokio::test]
async fn a_person_cannot_follow_a_reopen_on_the_socket() {
    for codec in CODECS {
        let lab = Lab::ready().await;
        let mut wire = lab.person(codec, ClientKind::Gui).await;
        let request = RunExtension {
            session: Some(lab.rig.id),
            action: probe_call(),
        };
        let outcome = pending(&lab, &mut wire, &DURING_READ, request, async |rig| {
            rig.kernel.sessions.park(rig.id).await.unwrap();
            rig.kernel
                .sessions
                .resume(&person(), rig.id, fleet_protocol::StopScope::Session)
                .await
                .unwrap();
        })
        .await;
        assert_eq!(outcome, REFUSED);
        assert!(lab.rig.kernel.queue().workers.get().is_none());
        lab.finish().await;
    }
}

fn own_call() -> RunExtension {
    RunExtension {
        session: None,
        action: probe_call(),
    }
}

#[tokio::test]
async fn a_second_binding_before_invoke_prevents_execution() {
    for codec in CODECS {
        let lab = Lab::ready().await;
        lab.worker();
        let mut wire = lab.agent(codec).await;
        let (reached, release) = BEFORE_WRITE.arm(lab.rig.id);
        let mut call = Box::pin(wire.request(None, probe_call()));
        tokio::select! {
            event = reached => event.unwrap(),
            outcome = &mut call => panic!("no invoke check: {outcome:?}"),
        }
        let pid = lab.child.id().unwrap();
        let process = ProcessIdentity {
            pid,
            start_time: fleet_proc::process_start_time(pid).unwrap(),
        };
        let _guard = lab.rig.kernel.deps.credentials.register_process(
            process,
            SessionId::new(),
            PermissionMode::FullAccess,
        );
        release.send(()).unwrap();
        assert_eq!(call.await, REFUSED);
        assert!(!INVOKES.lock().contains_key(&lab.rig.id));
        lab.finish().await;
    }
}

#[tokio::test]
async fn hosted_input_at_invoke_or_pending_socket_write_uses_the_bound_root() {
    for codec in CODECS {
        for (gate, count, expected) in [
            (
                &*BEFORE_WRITE,
                0,
                json!({"kind":"refused","outside_input":true}),
            ),
            (&*AFTER_WRITE, 1, json!({"kind":"unknown"})),
            (&*FIRST_BYTE, 1, json!({"kind":"not_released"})),
        ] {
            let lab = Lab::ready().await;
            lab.worker();
            let mut wire = lab.agent(codec).await;
            let root = SessionId::new();
            lab.rig
                .kernel
                .sessions
                .set_extension_test_root(lab.rig.id, root);
            lab.rig
                .kernel
                .remote_control()
                .mark_external_root(SessionId::new())
                .await
                .unwrap();
            let outcome = pending(&lab, &mut wire, gate, own_call(), async |rig| {
                let remote = rig.kernel.remote_control();
                let _guard = remote.root_lock(root).await;
                remote.mark_external_root(root).await.unwrap();
            })
            .await;
            assert_eq!(serde_json::to_value(outcome).unwrap(), expected);
            assert_eq!(
                INVOKES.lock().remove(&lab.rig.id).unwrap_or_default(),
                count
            );
            lab.finish().await;
        }
    }
}

#[tokio::test]
async fn json_keeps_the_client_deadline_at_the_first_byte() {
    check_first_byte_deadline(Codec::Json).await;
}

#[tokio::test]
async fn message_pack_keeps_the_client_deadline_at_the_first_byte() {
    check_first_byte_deadline(Codec::MessagePack).await;
}

async fn check_first_byte_deadline(codec: Codec) {
    let lab = Lab::ready().await;
    lab.worker();
    let mut wire = lab.agent(codec).await;
    wire.deadline_ms = Some(5_000);
    for (action, expected) in [
        (probe_call(), ExtensionOutcome::NotReleased),
        (ExtensionAction::List, ExtensionOutcome::Busy),
    ] {
        let outcome = pending(
            &lab,
            &mut wire,
            &FIRST_BYTE,
            RunExtension {
                session: None,
                action,
            },
            async |_| {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(5)).await;
                tokio::time::resume();
            },
        )
        .await;
        assert_eq!(outcome, expected);
    }
    assert_eq!(INVOKES.lock().remove(&lab.rig.id), Some(1));
    lab.finish().await;
}

#[tokio::test]
async fn a_partial_frame_finishes_without_a_second_response() {
    for codec in CODECS {
        let lab = Lab::ready().await;
        lab.worker();
        let mut wire = lab.agent(codec).await;
        let result = pending(&lab, &mut wire, &PARTIAL, own_call(), plan).await;
        assert_eq!(
            result,
            ExtensionOutcome::Result {
                text: "0".into(),
                is_error: false,
                temporary: true
            }
        );
        // A new ID: a second response to the first request must not pass as this one.
        let next = Request::new(8, RequestBody::RunExtension(own_call()));
        wire.send(ClientMessage::Request(next)).await;
        assert_eq!(
            wire.response(8).await.unwrap(),
            ResponseBody::ExtensionOutcome(REFUSED)
        );
        assert_eq!(INVOKES.lock().remove(&lab.rig.id), Some(1));
        lab.finish().await;
    }
}

#[tokio::test]
async fn a_pending_read_makes_both_connections_busy() {
    for codec in CODECS {
        let lab = Lab::ready().await;
        let mut wire = lab.agent(codec).await;
        let mut other = lab.agent(codec).await;
        let (reading, release) = DURING_READ.arm(lab.rig.id);
        let request = RunExtension {
            session: None,
            action: tools(),
        };
        wire.send(ClientMessage::Request(Request::new(
            1,
            RequestBody::RunExtension(request),
        )))
        .await;
        tokio::time::timeout(Duration::from_secs(30), reading)
            .await
            .unwrap()
            .unwrap();
        for client in [&mut wire, &mut other] {
            assert_eq!(
                client.request(None, probe_call()).await,
                ExtensionOutcome::Busy
            );
        }
        release.send(()).unwrap();
        let ServerMessage::Response(reply) = wire.recv().await else {
            panic!("missing reply")
        };
        assert_eq!(reply.id, 1);
        assert!(matches!(
            reply.result,
            Ok(ResponseBody::ExtensionOutcome(
                ExtensionOutcome::Tools { .. }
            ))
        ));
        assert!(lab.rig.kernel.queue().workers.get().is_none());
        lab.finish().await;
    }
}

#[tokio::test]
async fn audit_and_daemon_log_exclude_guest_output_and_each_credential() {
    for codec in CODECS {
        let lab = Lab::ready().await;
        lab.worker();
        let id = lab.rig.id;
        let path = lab.rig.dir.path().join("socket.jsonl");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(fs::File::create(&path).unwrap())
            .json()
            .finish();
        test_tempdir::keep_log_lines();
        let capture = tracing::subscriber::set_default(subscriber);
        let mut wire = lab.agent(codec).await;
        let markers = std::mem::take(&mut wire.markers);
        assert_eq!(markers.len(), 4);
        assert_eq!(
            wire.request(Some(id), probe_call()).await,
            ExtensionOutcome::SessionOverride
        );
        ERROR.arm(id);
        assert_eq!(
            wire.request(None, probe_call()).await,
            ExtensionOutcome::Result {
                text: "guest-output-marker".into(),
                is_error: true,
                temporary: true
            }
        );
        let (reached, _release) = FIRST_BYTE.arm(id);
        let (recorded, _done) = RECORDED.arm(id);
        wire.send(ClientMessage::Request(Request::new(
            7,
            RequestBody::RunExtension(own_call()),
        )))
        .await;
        tokio::time::timeout(Duration::from_secs(30), reached)
            .await
            .unwrap()
            .unwrap();
        drop(wire);
        tokio::time::timeout(Duration::from_secs(30), recorded)
            .await
            .unwrap()
            .unwrap();
        let mut wire = lab.agent(codec).await;
        let answer = pending(&lab, &mut wire, &FIRST_BYTE, own_call(), async |rig| {
            drop(rig.kernel.deps.credentials.issue(rig.id));
        })
        .await;
        assert_eq!(answer, ExtensionOutcome::NotReleased);
        assert_eq!(INVOKES.lock().remove(&id), Some(3));
        drop(capture);
        let log = fs::read_to_string(path).unwrap();
        let records: Vec<Value> = log
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|row| {
                row["target"] == "fleet::audit" && row["fields"]["message"] == "run_extension"
            })
            .map(|mut row| row["fields"].take())
            .collect();
        let audit = serde_json::to_string(&records).unwrap();
        for marker in markers
            .iter()
            .chain(&wire.markers)
            .map(String::as_str)
            .chain(["guest-output-marker", "argument-marker"])
        {
            assert!(!audit.contains(marker));
            assert!(!log.contains(marker));
        }
        let record = |result| json!({"caller":"session","message":"run_extension","phase":"call","result":result,"session":id});
        assert_eq!(
            records,
            [
                json!({"caller":"session","message":"run_extension","phase":"call","result":"refused"}),
                record("tool_error"),
                record("abandoned"),
                record("abandoned")
            ]
        );
        lab.finish().await;
    }
}

#[tokio::test]
async fn an_invalid_request_leaves_one_audit_record_without_its_input() {
    use tokio::io::AsyncWriteExt as _;
    let lab = Lab::ready().await;
    let request = Request::new(7, RequestBody::RunExtension(own_call()));
    let mut metadata = json!(ClientMessage::Request(request));
    let mut payload = metadata.clone();
    metadata["data"]["meta"] = json!({"trace_id": "marker".repeat(32)});
    payload["data"]["body"]["params"] = json!("marker");
    let path = lab.rig.dir.path().join("invalid.jsonl");
    let subscriber = tracing_subscriber::fmt()
        .with_writer(fs::File::create(&path).unwrap())
        .json()
        .finish();
    test_tempdir::keep_log_lines();
    let _capture = tracing::subscriber::set_default(subscriber);
    for codec in CODECS {
        let mut wire = lab.person(codec, ClientKind::Cli).await;
        for frame in [&metadata, &payload] {
            let mut bytes = bytes::BytesMut::new();
            fleet_protocol::encode_message_into(&mut bytes, codec, frame, 4096).unwrap();
            wire.frames.get_mut().write_all(&bytes).await.unwrap();
            let code = wire.response(7).await.unwrap_err().code;
            assert_eq!(code, ErrorCode::InvalidRequest);
        }
    }
    let log = fs::read_to_string(path).unwrap();
    assert!(!log.contains("marker"));
    let rows = log.lines().filter(|line| line.contains("fleet::audit"));
    let fields = rows.map(|line| line.parse::<Value>().unwrap()["fields"].take());
    let record =
        json!({"message":"run_extension","caller":"person","phase":"request","result":"invalid"});
    assert_eq!(fields.collect::<Vec<_>>(), vec![record; 4]);
    lab.finish().await;
}
