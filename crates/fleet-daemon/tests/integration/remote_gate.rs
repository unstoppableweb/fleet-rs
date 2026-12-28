//! Remote Control session gate (Phase 04).

#![expect(
    clippy::expect_used,
    reason = "security contract tests panic on setup failures"
)]

use crate::test_tempdir as tempfile;

use std::sync::Arc;
use std::time::Duration;

use fleet_core::{SessionId, remote::RemoteKind};
use fleet_daemon::policy::{Authority, PersonOnly, REMOTE_CHANGES, REMOTE_READS, authority};
use fleet_daemon::server::{Server, ServerOptions};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_proc::Supervisor;
use fleet_protocol::handshake::{RemoteController, RemoteProof, RemoteSecret};
use fleet_protocol::{
    Auth, CallerKind, CallerView, ClientCodec, ClientInfo, ClientKind, ClientMessage, Codec,
    ErrorCode, GoodbyeReason, Hello, Nonce, PageRequest, Proof, ProtoError, ProtocolRange, Request,
    RequestBody, ResponseBody, ServerMessage, SessionProof, SubscriptionFilter,
};
use futures::{SinkExt as _, StreamExt as _};
use tokio_util::codec::Framed;

use crate::ipc::{self, IpcStream};

const WAIT: Duration = Duration::from_secs(10);

struct Daemon {
    paths: Paths,
    kernel: Arc<Kernel>,
    stop: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<Result<(), fleet_daemon::server::ServerError>>,
    _home: tempfile::TempDir,
}

impl Daemon {
    async fn start() -> Self {
        let home = tempfile::tempdir().expect("home");
        let paths = Paths::new(home.path());
        let kernel = fleet_daemon::test_support::open(
            paths.clone(),
            DaemonConfig::default(),
            DriverRegistry::new(),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        let server = Server::bind(Arc::clone(&kernel), ServerOptions::default())
            .await
            .expect("server");
        let stop = server.stop_token();
        let task = tokio::spawn(server.run());
        Self {
            _home: home,
            paths,
            kernel,
            stop,
            task,
        }
    }

    async fn challenge(&self, kind: ClientKind) -> (Wire, Nonce) {
        let io = ipc::connect_paths(&self.paths).await.expect("connect");
        let mut wire = Wire(Framed::new(io, ClientCodec::new(Codec::MessagePack)));
        wire.0
            .send(ClientMessage::Hello(Hello {
                protocol: ProtocolRange::CURRENT,
                codec: Codec::MessagePack,
                client: ClientInfo {
                    kind,
                    name: "remote-gate-test".into(),
                    version: "0".into(),
                },
                features: Vec::new(),
                client_nonce: None,
                session: None,
            }))
            .await
            .expect("hello");
        let ServerMessage::Challenge(challenge) = wire.recv().await else {
            panic!("challenge")
        };
        (wire, challenge.nonce)
    }

    async fn connect(
        &self,
        kind: ClientKind,
        remote: impl FnOnce(&Nonce) -> Option<RemoteProof>,
        session: Option<SessionProof>,
    ) -> Wire {
        let (mut wire, nonce) = self.challenge(kind).await;
        wire.authenticate(Auth {
            proof: self.token_proof(&nonce),
            session,
            remote: remote(&nonce),
        })
        .await;
        wire
    }

    /// The person's socket token proof over `nonce`.
    fn token_proof(&self, nonce: &Nonce) -> Proof {
        let token = std::fs::read_to_string(&self.paths.token).expect("token");
        Proof::compute(token.trim().as_bytes(), nonce)
    }

    async fn finish(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("stop")
            .expect("join")
            .expect("server result");
        self.kernel.shutdown().await;
    }
}

struct Wire(Framed<IpcStream, ClientCodec>);

impl Wire {
    async fn recv(&mut self) -> ServerMessage {
        tokio::time::timeout(WAIT, self.0.next())
            .await
            .expect("receive timeout")
            .expect("connected")
            .expect("frame")
            .expect("message")
    }

    async fn authenticate(&mut self, auth: Auth) {
        self.0.send(ClientMessage::Auth(auth)).await.expect("auth");
        assert!(
            matches!(self.recv().await, ServerMessage::Welcome(_)),
            "welcome"
        );
    }

    /// Sends `auth` and expects the daemon to refuse it and close.
    async fn refused(mut self, auth: Auth, why: &str) {
        self.0.send(ClientMessage::Auth(auth)).await.expect("auth");
        assert!(
            matches!(
                self.recv().await,
                ServerMessage::Goodbye {
                    reason: GoodbyeReason::Unauthorized
                }
            ),
            "{why}: expected Goodbye(Unauthorized)"
        );
        let end = tokio::time::timeout(WAIT, self.0.next())
            .await
            .expect("close timeout");
        assert!(
            !matches!(end, Some(Ok(Ok(_)))),
            "{why}: the connection must close"
        );
    }

    async fn call(&mut self, body: RequestBody) -> Result<ResponseBody, ProtoError> {
        self.0
            .send(ClientMessage::Request(Request::new(1, body)))
            .await
            .expect("request");
        loop {
            if let ServerMessage::Response(response) = self.recv().await {
                return response.result;
            }
        }
    }

    async fn kind(&mut self) -> CallerKind {
        self.caller().await.kind
    }

    async fn caller(&mut self) -> CallerView {
        let ResponseBody::DaemonStatus(status) =
            self.call(RequestBody::DaemonStatus).await.expect("status")
        else {
            panic!("status response")
        };
        status.caller.expect("caller")
    }
}

fn controller() -> RemoteController {
    RemoteController {
        device: "test-device".into(),
        kind: RemoteKind::Hosted,
        session: "test-control-session".into(),
        delegated: false,
    }
}

fn remote(secret: &RemoteSecret, nonce: &Nonce) -> RemoteProof {
    RemoteProof {
        proof: secret.proof(nonce),
        controller: Some(controller()),
    }
}

#[tokio::test]
async fn messaging_requires_the_person() {
    use fleet_core::remote::MessagingChange;
    use fleet_daemon::ctx::{Caller, Evidence, RemoteCaller, RequestCtx, SessionCaller};

    let daemon = Daemon::start().await;
    let remote = |kind, delegated| {
        Caller::Remote(RemoteCaller {
            controller: Some(RemoteController {
                kind,
                delegated,
                ..controller()
            }),
        })
    };
    for caller in [
        remote(RemoteKind::Browser, false),
        Caller::Session(SessionCaller {
            session: Some(SessionId::new()),
            harness: None,
            evidence: Evidence::Credential,
        }),
        remote(RemoteKind::Hosted, true),
    ] {
        let mut ctx = RequestCtx::internal();
        ctx.caller = caller;
        for body in [
            RequestBody::GetRemoteMessaging,
            RequestBody::SetRemoteMessaging(MessagingChange::Master { enabled: false }),
        ] {
            let method = body.method();
            let error = daemon.kernel.handle(&ctx, body).await.expect_err(method);
            assert_eq!(error.code, ErrorCode::Unauthorized, "{method}");
            assert!(error.message.contains("only the person"), "{method}");
        }
    }
    daemon.finish().await;
}

#[tokio::test]
async fn remote_proof_overrides_in_process_identity_and_every_mutation_is_refused() {
    let daemon = Daemon::start().await;
    let secret = daemon.kernel.remote_secret();
    let mut wire = daemon
        .connect(ClientKind::Cli, |nonce| Some(remote(&secret, nonce)), None)
        .await;
    let caller = wire.caller().await;
    assert_eq!(caller.kind, CallerKind::Remote);
    assert!(caller.session.is_none(), "a remote caller has no session");
    // Read the person-owned state before the refusals, to compare after them.
    let internal = fleet_daemon::ctx::RequestCtx::internal();
    let person_state = [RequestBody::GetRemoteControl, RequestBody::GetCanopyAccount];
    let mut before = Vec::new();
    for body in person_state.clone() {
        before.push(
            daemon
                .kernel
                .handle(&internal, body)
                .await
                .expect("read state"),
        );
    }
    assert!(
        REMOTE_CHANGES.is_empty(),
        "Remote Control may make no change yet"
    );
    let samples = crate::protocol_samples::all_requests();
    assert_eq!(samples.len(), RequestBody::METHODS.len());
    let mut ctx = fleet_daemon::ctx::RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Remote(fleet_daemon::ctx::RemoteCaller {
        controller: Some(controller()),
    });
    let mut person = 0;
    let mut changes = 0;
    let mut reads = Vec::new();
    let mut refused_reads = 0;
    for body in samples {
        let method = body.method();
        let category = authority(&body);
        if category == Authority::Read && REMOTE_READS.contains(&method) {
            // On the list: answered, or refused for another reason (an
            // unknown id, or a connection-level method sent to the kernel).
            if let Err(error) = daemon.kernel.handle(&ctx, body.clone()).await {
                assert_ne!(error.code, ErrorCode::Unauthorized, "kernel: {method}");
            }
            if let Err(error) = wire.call(body).await {
                assert_ne!(error.code, ErrorCode::Unauthorized, "{method}");
            }
            reads.push(method);
            continue;
        }
        let kernel_error = daemon
            .kernel
            .handle(&ctx, body.clone())
            .await
            .expect_err(method);
        assert_eq!(
            kernel_error.code,
            ErrorCode::Unauthorized,
            "kernel: {method}"
        );
        let error = wire.call(body).await.expect_err(method);
        assert_eq!(error.code, ErrorCode::Unauthorized, "{method}");
        if method == "run_extension" {
            assert_eq!(
                error.message,
                "Remote Control may not call `run_extension`."
            );
            assert_eq!(error.message, kernel_error.message);
            continue;
        }
        match category {
            Authority::Person(reason) => {
                let guidance = if reason == PersonOnly::DispatchRepair {
                    "terminal with the Fleet CLI."
                } else {
                    "terminal or in the fleet app."
                };
                assert!(
                    error.message.starts_with(&format!("`{method}` "))
                        && error.message.ends_with(&format!(
                            ", so only the person can do it, and this request comes from a \
                             Remote Control controller. The person can do it in their own \
                             {guidance}"
                        )),
                    "{method}: {}",
                    error.message
                );
                assert_eq!(error.message, kernel_error.message, "kernel: {method}");
                person += 1;
            }
            Authority::Change => {
                let text = format!(
                    "Remote Control may not make this change: `{method}`. The person can do \
                     it in their own terminal or in the fleet app."
                );
                assert_eq!(error.message, text, "{method}");
                assert_eq!(kernel_error.message, text, "kernel: {method}");
                changes += 1;
            }
            Authority::Read => {
                let text = format!(
                    "Remote Control may not call `{method}`. The person can call it in their \
                     own terminal or in the fleet app."
                );
                assert_eq!(error.message, text, "{method}");
                assert_eq!(kernel_error.message, text, "kernel: {method}");
                refused_reads += 1;
            }
        }
    }
    assert!(person > 0 && changes > 0 && refused_reads > 0);
    // Every listed read is a real read method (a typo would never match),
    // and the list is the plan's (phase 04, "The session gate"): the host's
    // mirror needs `subscribe` and the three row lists.
    reads.sort_unstable();
    let mut listed = REMOTE_READS.to_vec();
    listed.sort_unstable();
    let mut plan = vec![
        "ping",
        "daemon_status",
        "subscribe",
        "unsubscribe",
        "list_projects",
        "list_worktrees",
        "list_sessions",
        "get_session",
        "get_session_detail",
        "get_transcript",
        "list_harnesses",
        "get_session_commands",
        "get_worktree_base",
        "list_worktree_groups",
    ];
    plan.sort_unstable();
    assert_eq!(listed, plan, "REMOTE_READS is the plan's remote read list");
    assert_eq!(
        reads, listed,
        "REMOTE_READS names exactly these read methods"
    );
    for (body, before) in person_state.into_iter().zip(before) {
        let after = daemon
            .kernel
            .handle(&internal, body)
            .await
            .expect("read state");
        assert_eq!(
            after, before,
            "a refused request changed person-owned state"
        );
    }
    assert!(
        wire.call(RequestBody::ListProjects {
            page: PageRequest::default()
        })
        .await
        .is_ok()
    );
    assert!(
        wire.call(RequestBody::ListWorktrees {
            pinned: false,
            project: None,
            page: PageRequest::default()
        })
        .await
        .is_ok()
    );
    daemon.finish().await;
}

#[tokio::test]
async fn failed_or_missing_remote_proofs_are_refused_at_the_handshake_and_never_raised() {
    let daemon = Daemon::start().await;
    let secret = daemon.kernel.remote_secret();
    let wrong = RemoteSecret::generate();
    // Even with the person's token, a failed remote proof is not admitted:
    // an `Unverified` caller could still change state.
    let (wire, nonce) = daemon.challenge(ClientKind::Cli).await;
    wire.refused(
        Auth {
            proof: daemon.token_proof(&nonce),
            session: None,
            remote: Some(remote(&wrong, &nonce)),
        },
        "wrong remote secret",
    )
    .await;
    let (wire, nonce) = daemon.challenge(ClientKind::Remote).await;
    wire.refused(
        Auth {
            proof: daemon.token_proof(&nonce),
            session: None,
            remote: None,
        },
        "remote client without a remote proof",
    )
    .await;
    let session = Some(SessionProof {
        session: SessionId::new(),
        proof: Proof::ZERO,
    });
    let mut wire = daemon
        .connect(
            ClientKind::McpHttp,
            |nonce| Some(remote(&secret, nonce)),
            session,
        )
        .await;
    assert_eq!(wire.kind().await, CallerKind::Remote);
    let (credential, _guard) = daemon.kernel.deps.credentials.issue(SessionId::new());
    let (mut valid_session, nonce) = daemon.challenge(ClientKind::Cli).await;
    valid_session
        .authenticate(Auth {
            proof: Proof::ZERO,
            session: Some(SessionProof {
                session: *credential.session(),
                proof: Proof::compute(credential.secret(), &nonce),
            }),
            remote: Some(remote(&secret, &nonce)),
        })
        .await;
    assert_eq!(valid_session.kind().await, CallerKind::Remote);
    let (mut first, nonce) = daemon.challenge(ClientKind::Remote).await;
    // A valid remote proof also authenticates without the socket token.
    let proof = remote(&secret, &nonce);
    first
        .authenticate(Auth {
            proof: Proof::ZERO,
            session: None,
            remote: Some(proof.clone()),
        })
        .await;
    assert_eq!(first.kind().await, CallerKind::Remote);
    // A proof replayed on another connection is over the wrong nonce.
    let (second, nonce) = daemon.challenge(ClientKind::Cli).await;
    second
        .refused(
            Auth {
                proof: daemon.token_proof(&nonce),
                session: None,
                remote: Some(proof),
            },
            "replayed remote proof",
        )
        .await;
    let mut local = daemon.connect(ClientKind::Cli, |_| None, None).await;
    assert_eq!(local.kind().await, CallerKind::Person);
    let mut mirror = daemon
        .connect(
            ClientKind::Remote,
            |nonce| {
                Some(RemoteProof {
                    proof: secret.proof(nonce),
                    controller: None,
                })
            },
            None,
        )
        .await;
    assert_eq!(mirror.kind().await, CallerKind::Remote);
    assert_eq!(
        mirror
            .call(RequestBody::Shutdown)
            .await
            .expect_err("mirror cannot shut down")
            .code,
        ErrorCode::Unauthorized
    );
    daemon.finish().await;
}

#[tokio::test]
async fn client_remote_option_proves_the_secret_and_preserves_read_subscriptions() {
    let daemon = Daemon::start().await;
    for controller in [Some(controller()), None] {
        let mut options = fleet_client::ConnectOptions::new(ClientKind::Gui, "remote-client-test")
            .remote(daemon.kernel.remote_secret(), controller);
        options.session_credential = None;
        let client = fleet_client::Client::connect_with(
            &fleet_client::Paths::new(daemon.paths.home.clone()),
            &options,
        )
        .await
        .expect("client");
        let caller = client
            .daemon_status()
            .await
            .expect("status")
            .caller
            .expect("caller");
        assert_eq!(caller.kind, CallerKind::Remote);
        assert!(caller.session.is_none(), "a remote caller has no session");
        assert!(client.list_projects(PageRequest::default()).await.is_ok());
        assert!(
            client
                .list_worktrees(None, PageRequest::default())
                .await
                .is_ok()
        );
        let ResponseBody::Subscribed { sub, .. } = client
            .request(RequestBody::Subscribe {
                filter: SubscriptionFilter::default(),
                after: None,
            })
            .await
            .expect("subscribe")
        else {
            panic!("subscribed response")
        };
        client
            .request(RequestBody::Unsubscribe { sub })
            .await
            .expect("unsubscribe");
        let error = client
            .request(RequestBody::Shutdown)
            .await
            .expect_err("remote shutdown");
        assert!(
            matches!(error, fleet_client::ClientError::Daemon(ref error) if error.code == ErrorCode::Unauthorized)
        );
        let command = fleet_protocol::request::BackgroundCommand::Get("job".into());
        let job = client.request(RequestBody::BackgroundCommand(command));
        let refusal = job.await.unwrap_err().to_string();
        assert!(refusal.contains("Remote Control may not"), "{refusal}");
    }
    daemon.finish().await;
}
