//! Unit tests against in-memory fake daemons.
//!
//! [`Fake`] speaks the daemon's side of the protocol over any byte stream: a
//! `tokio::io::duplex` pair for connection-level tests, a real Unix socket in
//! a temp dir (with discovery and token files) for tests that need the
//! client to reconnect by itself.

mod client;
mod commands;
mod import;
#[cfg(any(unix, windows))]
mod paths;
#[cfg(any(unix, windows))]
mod resumable;

use std::time::Duration;

use fleet_core::{ProjectId, SessionId, Timestamp};
use fleet_protocol::{
    Auth, ClientMessage, Codec, Cursor, DaemonInfo, Epoch, EventBody, EventEnvelope, GoodbyeReason,
    MAX_FRAME_LEN, Manifest, ProtocolRange, Request, RequestBody, Response, ResponseBody,
    ServerCodec, ServerMessage, SubscriptionId, Welcome,
};
use futures::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::Framed;

pub(crate) const TOKEN: &[u8] = b"0123456789abcdef-test-token";
const STEP: Duration = Duration::from_secs(5);

/// The daemon's end of a connection.
pub(crate) struct Fake<T> {
    pub(crate) io: Framed<T, ServerCodec>,
    pub(crate) hello: fleet_protocol::handshake::Hello,
    pub(crate) auth: Auth,
    pub(crate) nonce: fleet_protocol::Nonce,
}

/// What the fake advertises in `Welcome`.
#[derive(Clone)]
pub(crate) struct Script {
    pub(crate) manifest: Manifest,
    pub(crate) epoch: Epoch,
    pub(crate) build: Option<compact_str::CompactString>,
    pub(crate) token: Vec<u8>,
    pub(crate) session: Option<(SessionId, [u8; fleet_protocol::auth::AUTH_LEN])>,
    pub(crate) reject_auth: bool,
    #[cfg(windows)]
    pub(crate) daemon_pid: Option<u32>,
    #[cfg(windows)]
    pub(crate) challenge_pid: Option<u32>,
    #[cfg(windows)]
    pub(crate) instance_id: Option<fleet_protocol::Nonce>,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            manifest: Manifest::current(),
            epoch: Epoch(1),
            build: None,
            token: TOKEN.to_vec(),
            session: None,
            reject_auth: false,
            #[cfg(windows)]
            daemon_pid: None,
            #[cfg(windows)]
            challenge_pid: None,
            #[cfg(windows)]
            instance_id: None,
        }
    }
}

impl Script {
    pub(crate) fn without_method(mut self, method: &str) -> Self {
        self.manifest.methods.retain(|m| m != method);
        self
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> Fake<T> {
    /// Runs the daemon side of the handshake. `Err(())` after rejecting a bad
    /// proof (a `Goodbye{Unauthorized}` has been sent).
    pub(crate) async fn accept(io: T, script: &Script) -> Result<Self, ()> {
        let mut io = Framed::new(io, ServerCodec::pre_auth(Codec::MessagePack));
        let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
            panic!("expected Hello");
        };
        io.codec_mut().set_codec(hello.codec);
        let nonce = fleet_protocol::Nonce::random();
        #[cfg(windows)]
        let challenge_pid = script.challenge_pid.or(script.daemon_pid).unwrap_or(4242);
        #[cfg(not(windows))]
        let challenge_pid = 4242_u32;
        #[cfg(windows)]
        let instance_id = script
            .instance_id
            .unwrap_or_else(fleet_protocol::Nonce::random);
        #[cfg(not(windows))]
        let instance_id = fleet_protocol::Nonce::random();
        let (daemon_pid, inst, server_proof, session_server_proof) =
            if let Some(cn) = hello.client_nonce {
                let sp = fleet_protocol::server_token_proof(
                    &script.token,
                    &cn,
                    &nonce,
                    challenge_pid,
                    &instance_id,
                );
                let ssp = script.session.as_ref().and_then(|(sid, secret)| {
                    (hello.session == Some(*sid)).then(|| {
                        fleet_protocol::server_session_proof(secret, &cn, &nonce, challenge_pid)
                    })
                });
                (Some(challenge_pid), Some(instance_id), Some(sp), ssp)
            } else {
                (None, None, None, None)
            };
        io.send(ServerMessage::Challenge(fleet_protocol::Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid,
            instance_id: inst,
            server_proof,
            session_server_proof,
            remote_server_proof: None,
        }))
        .await
        .unwrap();
        let Some(Ok(Ok(ClientMessage::Auth(auth)))) = io.next().await else {
            return Err(());
        };
        let person_verified = !script.reject_auth && auth.proof.verify(&script.token, &nonce);
        let session_verified = !script.reject_auth
            && script.session.as_ref().is_some_and(|(session, secret)| {
                auth.session.as_ref().is_some_and(|proof| {
                    proof.session == *session && proof.proof.verify(secret, &nonce)
                })
            });
        if !person_verified && !session_verified {
            io.send(ServerMessage::Goodbye {
                reason: GoodbyeReason::Unauthorized,
            })
            .await
            .unwrap();
            return Err(());
        }
        io.send(ServerMessage::Welcome(Welcome {
            protocol: 1,
            epoch: script.epoch,
            daemon: DaemonInfo {
                #[cfg(windows)]
                pid: script.daemon_pid.unwrap_or(4242),
                #[cfg(not(windows))]
                pid: 4242,
                version: "fake".into(),
                started_at: Timestamp(0),
                build: script.build.clone(),
            },
            manifest: script.manifest.clone(),
        }))
        .await
        .unwrap();
        io.codec_mut().frames_mut().set_max_frame_len(MAX_FRAME_LEN);
        Ok(Self {
            io,
            hello,
            auth,
            nonce,
        })
    }

    /// The next client message (whatever it is).
    pub(crate) async fn recv(&mut self) -> ClientMessage {
        tokio::time::timeout(STEP, self.io.next())
            .await
            .expect("timed out waiting for the client")
            .expect("client closed the connection")
            .expect("framing error")
            .expect("undecodable client message")
    }

    /// The next `Request`, skipping lease renewals.
    pub(crate) async fn request(&mut self) -> Request {
        loop {
            match self.recv().await {
                ClientMessage::Request(r) => return r,
                ClientMessage::LeaseRenew => {}
                other => panic!("expected a request, got {other:?}"),
            }
        }
    }

    /// Waits for the client to hang up (`Goodbye` or EOF).
    pub(crate) async fn closed(&mut self) {
        loop {
            match tokio::time::timeout(STEP, self.io.next())
                .await
                .expect("timed out waiting for the client to hang up")
            {
                None | Some(Err(_) | Ok(Ok(ClientMessage::Goodbye))) => return,
                Some(_) => {}
            }
        }
    }

    pub(crate) async fn send(&mut self, message: ServerMessage) {
        self.io.send(message).await.expect("send to client");
    }

    pub(crate) async fn respond(&mut self, id: u64, body: ResponseBody) {
        self.send(ServerMessage::Response(Response::ok(id, body)))
            .await;
    }

    pub(crate) async fn fail(&mut self, id: u64, error: fleet_protocol::ProtoError) {
        self.send(ServerMessage::Response(Response::err(id, error)))
            .await;
    }

    /// Answers the next request, which must be a `Subscribe`, with `sub`.
    /// Returns the request body for inspection.
    pub(crate) async fn accept_subscribe(&mut self, sub: u64, head: u64) -> RequestBody {
        let request = self.request().await;
        assert!(
            matches!(request.body, RequestBody::Subscribe { .. }),
            "expected subscribe, got {:?}",
            request.body
        );
        self.respond(
            request.id,
            ResponseBody::Subscribed {
                sub: SubscriptionId(sub),
                cursor: cursor(head),
            },
        )
        .await;
        request.body
    }
}

pub(crate) const fn cursor(seq: u64) -> Cursor {
    Cursor {
        epoch: Epoch(1),
        seq,
    }
}

pub(crate) fn event(sub: u64, seq: u64) -> ServerMessage {
    ServerMessage::Event(EventEnvelope {
        sub: SubscriptionId(sub),
        cursor: cursor(seq),
        body: EventBody::ProjectRemoved {
            id: ProjectId::new(),
        },
    })
}

pub(crate) fn snapshot(
    sub: u64,
    seq: u64,
    reason: fleet_protocol::SnapshotReason,
) -> ServerMessage {
    ServerMessage::Event(EventEnvelope {
        sub: SubscriptionId(sub),
        cursor: cursor(seq),
        body: EventBody::SnapshotRequired { reason },
    })
}

#[cfg(windows)]
pub(crate) fn write_private_test_file(path: &std::path::Path, bytes: &[u8]) {
    use std::io::Write as _;
    if let Some(parent) = path.parent() {
        fleet_core::win_ipc_acl::ensure_private_dir(parent).unwrap();
    }
    let _ = std::fs::remove_file(path);
    fleet_core::win_ipc_acl::create_private_file_new(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}
