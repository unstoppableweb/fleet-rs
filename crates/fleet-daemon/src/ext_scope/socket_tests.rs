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
        let server = Server::bind(rig.kernel.clone(), ServerOptions::default())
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
        let stream = self.server.extension_test_stream(pid);
        let mut wire = Wire {
            frames: Framed::new(stream, ClientCodec::new(codec)),
            advertised: false,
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
        wire.send(ClientMessage::Auth(Auth {
            proof: Proof::compute(token.trim().as_bytes(), nonce),
            session,
            remote: remote.then(|| RemoteProof {
                proof: deps.remote_secret.proof(nonce),
                controller: None,
            }),
        }))
        .await;
        let ServerMessage::Welcome(welcome) = wire.recv().await else {
            panic!("welcome")
        };
        wire.advertised = welcome.manifest.serves_method("run_extension");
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

struct Wire {
    frames: Framed<UnixStream, ClientCodec>,
    advertised: bool,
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
        self.send(ClientMessage::Request(Request::new(7, body)))
            .await;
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
        for action in [ExtensionAction::List, tools(), probe_call()] {
            assert!(matches!(
                self.request(session, action).await,
                ExtensionOutcome::Refused
                    | ExtensionOutcome::MissingSession
                    | ExtensionOutcome::SessionOverride
            ));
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
        lab.person(codec, ClientKind::Cli).await.refused(None).await;
    }
    assert!(lab.rig.kernel.queue().workers.get().is_none());
    lab.finish().await;
}

#[tokio::test]
async fn direct_app_and_terminal_can_select_a_live_target() {
    let lab = Lab::ready().await;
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
    for codec in CODECS {
        let mut agent = lab.agent(codec).await;
        agent.refused(Some(lab.rig.id)).await;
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
async fn delegate_uses_its_own_proofs_and_not_its_parent_target() {
    let mut lab = Lab::ready().await;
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
    for codec in CODECS {
        let mut agent = lab.agent(codec).await;
        agent.refused(Some(parent)).await;
        agent.allowed(None).await;
    }
    lab.finish().await;
    drop(parent_process.stdin.take());
    parent_process.wait().await.unwrap();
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
