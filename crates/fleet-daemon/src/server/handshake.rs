//! The pre-`Welcome` exchange: `Hello` -> `Challenge` -> `Auth` -> `Welcome`.
//!
//! The whole exchange runs under one deadline with the 64 KiB pre-auth frame
//! cap. Any decode failure, wrong message, version mismatch or bad proof ends
//! the connection with a `Goodbye` (decode failures are never recoverable
//! before `Welcome`).

use std::io;
#[cfg(windows)]
use std::pin::Pin;
#[cfg(windows)]
use std::task::{Context, Poll};
use std::time::Duration;

use fleet_protocol::handshake::feature::EXTENSION_PANEL_CHANGED;
use fleet_protocol::{
    Auth, Challenge, ClientMessage, Codec, CodecError, GoodbyeReason, Hello, Manifest, Nonce,
    ProtocolRange, RemoteSecret, ServerCodec, ServerMessage, Welcome, server_token_proof,
};
use futures::StreamExt as _;
#[cfg(windows)]
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, ReadBuf};
#[cfg(windows)]
use tokio::time::Instant;
use tokio_util::codec::FramedRead;

use super::peer::PeerClass;
use super::writer::write_message;
use super::{Shared, StreamReadHalf, StreamWriteHalf};
use crate::credentials::{Credentials, ProofCheck, Served};
use crate::ctx::{Caller, Evidence, ProcessIdentity, RemoteCaller, SessionCaller};

/// How long a rejection `Goodbye` may take to write.
const GOODBYE_WRITE: Duration = Duration::from_secs(1);

/// A successfully authenticated peer.
#[derive(Debug)]
pub(super) struct Accepted {
    pub(super) hello: Hello,
    /// Negotiated protocol version.
    pub(super) protocol: u32,
    /// Codec for every frame the daemon sends on this connection.
    pub(super) codec: Codec,
    /// Who the peer is (its process tree and any session proof).
    pub(super) caller: Caller,
    pub(super) lifecycle_caller: Caller,
    pub(super) direct_proof: bool,
    pub(super) panel_changes: bool,
    pub(super) tool_credential_generation: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum HandshakeError {
    #[error("peer closed the connection during the handshake")]
    Closed,
    #[error("handshake timed out")]
    Timeout,
    #[error("transport error: {0}")]
    Io(#[from] io::Error),
    #[error("rejected ({reason:?}): {detail}")]
    Rejected {
        reason: GoodbyeReason,
        detail: &'static str,
        /// Codec to say goodbye in.
        codec: Codec,
    },
}

impl HandshakeError {
    fn rejected(reason: GoodbyeReason, detail: &'static str, codec: Codec) -> Self {
        Self::Rejected {
            reason,
            detail,
            codec,
        }
    }

    /// The goodbye to send before closing, if any.
    pub(super) fn goodbye(&self) -> Option<(GoodbyeReason, Codec)> {
        match self {
            Self::Rejected { reason, codec, .. } => Some((*reason, *codec)),
            _ => None,
        }
    }
}

type HsRes<T = ()> = Result<T, HandshakeError>;
#[cfg(unix)]
use self::{Duration as HsLimit, StreamReadHalf as HsRead, StreamWriteHalf as HsWrite};
#[cfg(windows)]
use self::{GoodbyeReason as Gr, Instant as HsLimit, ServerMessage as Sm};
use HandshakeError::Timeout;
#[cfg(windows)]
type HsRead = DeadlineIo<StreamReadHalf>;
#[cfg(windows)]
type HsWrite = DeadlineIo<StreamWriteHalf>;
#[cfg(windows)]
type IoPoll<T> = Poll<io::Result<T>>;
#[cfg(windows)]
pub(super) struct DeadlineIo<T>(pub(super) T, pub(super) Option<Instant>);
#[cfg(windows)]
impl<T: Unpin> DeadlineIo<T> {
    fn poll_op<R>(&mut self, f: impl FnOnce(Pin<&mut T>) -> IoPoll<R>) -> IoPoll<R> {
        if self.1.is_some_and(|d| Instant::now() >= d) {
            let err = io::Error::new(io::ErrorKind::TimedOut, "handshake timed out");
            return Poll::Ready(Err(err));
        }
        f(Pin::new(&mut self.0))
    }
}
#[cfg(windows)]
impl<T: AsyncRead + Unpin> AsyncRead for DeadlineIo<T> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &mut ReadBuf<'_>) -> IoPoll<()> {
        self.get_mut().poll_op(|i| i.poll_read(cx, b))
    }
}
#[cfg(windows)]
impl<T: AsyncWrite + Unpin> AsyncWrite for DeadlineIo<T> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> IoPoll<usize> {
        self.get_mut().poll_op(|i| i.poll_write(cx, b))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> IoPoll<()> {
        self.get_mut().poll_op(|i| i.poll_flush(cx))
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> IoPoll<()> {
        self.get_mut().poll_op(|i| i.poll_shutdown(cx))
    }
}
#[cfg(windows)]
impl<W: AsyncWrite + Unpin> DeadlineIo<W> {
    pub(super) async fn write_message_until(&mut self, c: Codec, m: &Sm, d: Instant) -> HsRes {
        if Instant::now() >= d {
            return Err(Timeout);
        }
        let mut buf = bytes::BytesMut::with_capacity(256);
        fleet_protocol::encode_message_into(&mut buf, c, m, fleet_protocol::MAX_FRAME_LEN)
            .map_err(|err| HandshakeError::Io(io::Error::other(err)))?;
        match with_deadline(d, self.write_all(&buf)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) if e.kind() != io::ErrorKind::TimedOut => Err(HandshakeError::Io(e)),
            _ => Err(Timeout),
        }
    }
    pub(super) async fn say_goodbye_until(&mut self, c: Codec, r: Gr, d: Instant) -> bool {
        let cap = d.min(Instant::now() + GOODBYE_WRITE);
        let mut buf = bytes::BytesMut::with_capacity(256);
        let m = Sm::Goodbye { reason: r };
        let enc = fleet_protocol::encode_message_into;
        if Instant::now() >= cap
            || enc(&mut buf, c, &m, fleet_protocol::MAX_FRAME_LEN).is_err()
            || Instant::now() >= cap
        {
            return false;
        }
        self.1 = Some(cap);
        let slp = tokio::time::sleep_until(cap);
        tokio::select! { biased; () = slp => false, res = self.write_all(&buf) => res.is_ok() }
    }
}
#[cfg(windows)]
pub(super) async fn with_deadline<F: std::future::Future>(d: Instant, f: F) -> HsRes<F::Output> {
    if Instant::now() >= d {
        return Err(Timeout);
    }
    let t = tokio::time::sleep_until(d);
    let v = tokio::select! { biased; () = t => return Err(Timeout), v = f => v };
    (Instant::now() < d).then_some(v).ok_or(Timeout)
}
#[cfg(unix)]
async fn send_msg(w: &mut HsWrite, c: Codec, m: &ServerMessage, d: Duration) -> HsRes {
    write_message(w, c, m, d).await.map_err(HandshakeError::Io)
}
#[cfg(windows)]
async fn send_msg(w: &mut HsWrite, c: Codec, m: &ServerMessage, d: Instant) -> HsRes {
    w.write_message_until(c, m, d).await
}

/// Reads the next client message, mapping every failure to a rejection.
pub(super) async fn next_message<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut FramedRead<R, ServerCodec>,
    codec: Codec,
    deadline: HsLimit,
) -> Result<ClientMessage, HandshakeError> {
    #[cfg(unix)]
    let (item, _) = (reader.next().await, deadline);
    #[cfg(windows)]
    let item = with_deadline(deadline, reader.next()).await?;
    match item {
        None => Err(HandshakeError::Closed),
        Some(Ok(Ok(msg))) => Ok(msg),
        Some(Ok(Err(failure))) => Err(HandshakeError::rejected(
            GoodbyeReason::ProtocolViolation,
            "undecodable message before Welcome",
            failure.codec,
        )),
        #[cfg(windows)]
        Some(Err(CodecError::Io(e))) if e.kind() == io::ErrorKind::TimedOut => Err(Timeout),
        Some(Err(CodecError::Io(e))) => Err(HandshakeError::Io(e)),
        Some(Err(_)) => Err(HandshakeError::rejected(
            GoodbyeReason::ProtocolViolation,
            "invalid frame before Welcome",
            codec,
        )),
    }
}

/// Runs the handshake under `timeout`. On success the caller must raise the
/// reader's frame limit to the full maximum.
#[cfg(windows)]
pub(super) async fn run_until(
    shared: &Shared,
    peer: PeerClass,
    reader: &mut FramedRead<HsRead, ServerCodec>,
    writer: &mut HsWrite,
    deadline: Instant,
) -> Result<Accepted, HandshakeError> {
    with_deadline(deadline, exchange(shared, peer, reader, writer, deadline)).await?
}
#[cfg(unix)]
pub(super) async fn run(
    sh: &Shared,
    pr: PeerClass,
    rd: &mut FramedRead<HsRead, ServerCodec>,
    wr: &mut HsWrite,
    to: Duration,
) -> HsRes<Accepted> {
    let fut = exchange(sh, pr, rd, wr, to);
    tokio::time::timeout(to, fut).await.map_err(|_| Timeout)?
}

pub(super) async fn read_hello(
    reader: &mut FramedRead<HsRead, ServerCodec>,
    deadline: HsLimit,
) -> HsRes<(Hello, u32)> {
    // Until the Hello names a codec, answer in the default.
    let mut codec = Codec::MessagePack;

    let ClientMessage::Hello(hello) = next_message(reader, codec, deadline).await? else {
        return Err(HandshakeError::rejected(
            GoodbyeReason::ProtocolViolation,
            "expected Hello",
            codec,
        ));
    };
    codec = hello.codec;

    let Some(protocol) = ProtocolRange::CURRENT.negotiate(&hello.protocol) else {
        return Err(HandshakeError::rejected(
            GoodbyeReason::VersionMismatch,
            "no common protocol version",
            codec,
        ));
    };
    Ok((hello, protocol))
}

async fn exchange(
    shared: &Shared,
    peer: PeerClass,
    reader: &mut FramedRead<HsRead, ServerCodec>,
    writer: &mut HsWrite,
    deadline: HsLimit,
) -> Result<Accepted, HandshakeError> {
    let (hello, protocol) = read_hello(reader, deadline).await?;
    let codec = hello.codec;

    let nonce = Nonce::random();
    let challenge = ServerMessage::Challenge(build_challenge(
        &hello,
        nonce,
        shared.kernel.info().pid,
        shared.instance_id,
        &shared.token,
        &shared.kernel.deps.credentials,
        &shared.kernel.deps.remote_secret,
    ));
    send_msg(writer, codec, &challenge, deadline).await?;

    let ClientMessage::Auth(Auth {
        proof,
        session,
        remote,
    }) = next_message(reader, codec, deadline).await?
    else {
        return Err(HandshakeError::rejected(
            GoodbyeReason::ProtocolViolation,
            "expected Auth",
            codec,
        ));
    };
    let person_proof = proof.verify(&shared.token, &nonce);
    let session_check = session
        .as_ref()
        .map(|proof| shared.kernel.deps.credentials.check(proof, &nonce));
    let session_proof = matches!(
        session_check,
        Some(ProofCheck::Valid(..) | ProofCheck::Inherited)
    );
    let remote_proof = remote.as_ref().is_some_and(|remote| {
        shared
            .kernel
            .deps
            .remote_secret
            .verify(&nonce, &remote.proof)
    });
    if !person_proof && !session_proof && !remote_proof {
        return Err(HandshakeError::rejected(
            GoodbyeReason::Unauthorized,
            "bad proof",
            codec,
        ));
    }
    // A remote claim takes precedence over every local identity, including
    // this process and any session credential. A failed claim, or a remote
    // client with no claim, is refused here: even `Unverified` could change
    // state.
    let lifecycle_caller = match remote {
        Some(remote) if remote_proof => Caller::Remote(RemoteCaller {
            controller: remote.controller,
        }),
        Some(_) => {
            return Err(HandshakeError::rejected(
                GoodbyeReason::Unauthorized,
                "bad remote proof",
                codec,
            ));
        }
        None if hello.client.kind == fleet_protocol::ClientKind::Remote => {
            return Err(HandshakeError::rejected(
                GoodbyeReason::Unauthorized,
                "remote client without a remote proof",
                codec,
            ));
        }
        None => caller_of(peer, session_check, |identity| {
            shared.kernel.deps.credentials.process_authority(identity)
        }),
    };

    let mut manifest = Manifest::current();
    let caller = policy_caller(&lifecycle_caller, hello.client.kind);
    if !super::EXTENSION_SOCKET
        || !cfg!(all(
            feature = "ext-host",
            any(target_os = "linux", target_os = "macos")
        ))
        || !matches!(caller, Caller::Person | Caller::Session(_))
        || !matches!(
            hello.client.kind,
            fleet_protocol::ClientKind::Cli | fleet_protocol::ClientKind::Gui
        )
    {
        manifest.methods.retain(|method| method != "run_extension");
    } else {
        manifest
            .features
            .push(fleet_protocol::handshake::feature::EXTENSION_PANEL.into());
        manifest
            .features
            .push(fleet_protocol::handshake::feature::EXTENSION_PRESS.into());
    }
    let direct_proof = direct_proof(person_proof, session_check);
    let panel_changes = direct_proof
        && matches!(caller, Caller::Person)
        && hello.client.kind == fleet_protocol::ClientKind::Gui
        && hello.understands(EXTENSION_PANEL_CHANGED);
    if !panel_changes || !manifest.serves_method("run_extension") {
        manifest
            .features
            .retain(|name| name != EXTENSION_PANEL_CHANGED);
        manifest
            .events
            .retain(|name| name != "session_panel_changed");
    }
    let welcome = ServerMessage::Welcome(Welcome {
        protocol,
        epoch: shared.kernel.bus().epoch(),
        daemon: shared.kernel.info().clone(),
        manifest,
    });
    send_msg(writer, codec, &welcome, deadline).await?;
    Ok(Accepted {
        caller,
        lifecycle_caller: compared_caller(lifecycle_caller, hello.client.kind),
        hello,
        protocol,
        codec,
        direct_proof,
        panel_changes,
        tool_credential_generation: match session_check {
            Some(ProofCheck::Valid(_, generation)) => Some(generation),
            _ => None,
        },
    })
}

fn direct_proof(person_proof: bool, session: Option<ProofCheck>) -> bool {
    person_proof && session.is_none()
}

const UNVERIFIED_OTHER: Caller = Caller::Unverified {
    conflicting_session_evidence: false,
};
const UNVERIFIED_CONFLICT: Caller = Caller::Unverified {
    conflicting_session_evidence: true,
};

pub(super) fn policy_caller(caller: &Caller, kind: fleet_protocol::ClientKind) -> Caller {
    if !matches!(caller, Caller::Remote(_)) && kind == fleet_protocol::ClientKind::McpHttp {
        UNVERIFIED_OTHER
    } else {
        caller.clone()
    }
}

/// The caller for the lifecycle check. An HTTP bridge serves whoever holds its bearer, so only
/// one in an agent's tree keeps a floor of its own.
fn compared_caller(caller: Caller, kind: fleet_protocol::ClientKind) -> Caller {
    match caller {
        Caller::Person | Caller::Unverified { .. }
            if kind == fleet_protocol::ClientKind::McpHttp =>
        {
            UNVERIFIED_CONFLICT
        }
        caller => caller,
    }
}

/// Combines where the peer runs with what its session proof turned out to be
/// (ARCHITECTURE §4, "Callers"). Authority comes from the tree: a credential
/// that disagrees with it, or that this daemon does not know, makes the caller
/// [`Caller::Unverified`], never the person.
///
/// `process_authority` answers the active sessions for this process identity
/// and its sticky floor in one snapshot.
pub(super) fn caller_of(
    peer: PeerClass,
    proof: Option<ProofCheck>,
    process_authority: impl FnOnce(
        ProcessIdentity,
    ) -> Option<(Served, fleet_core::model::PermissionMode)>,
) -> Caller {
    match peer {
        PeerClass::InProcess => Caller::Person,
        // Without a proof it can be the person's app or terminal. An ended session's is unknown.
        PeerClass::Uncertain | PeerClass::SharedSession
            if matches!(proof, Some(ProofCheck::Valid(..) | ProofCheck::Unknown)) =>
        {
            UNVERIFIED_CONFLICT
        }
        PeerClass::Uncertain => UNVERIFIED_OTHER,
        #[cfg(unix)]
        PeerClass::FailedDescendant => UNVERIFIED_CONFLICT,
        // In the session a daemon only shares (one an agent started, or a
        // shell job): its creator, proving the credential it inherited, is
        // its person; anyone else there is unverifiable.
        PeerClass::SharedSession => match proof {
            Some(ProofCheck::Inherited) => Caller::Person,
            _ => UNVERIFIED_OTHER,
        },
        PeerClass::Agent { root } => {
            let served = root
                .and_then(process_authority)
                .map(|(served, _floor)| served)
                .unwrap_or_default();
            let session = match proof {
                None => match served.as_slice() {
                    [only] => Some(*only),
                    _ => None,
                },
                Some(ProofCheck::Valid(claimed, _)) if served.contains(&claimed) => Some(claimed),
                // A credential this tree does not serve, an unknown one, or
                // the inherited one leaking into an agent of this daemon.
                Some(_) => return UNVERIFIED_CONFLICT,
            };
            Caller::Session(SessionCaller {
                evidence: if proof.is_some() {
                    Evidence::Both
                } else {
                    Evidence::Tree
                },
                session,
                harness: root,
            })
        }
        PeerClass::Outside => match proof {
            None | Some(ProofCheck::Inherited) => Caller::Person,
            Some(ProofCheck::Valid(claimed, _)) => Caller::Session(SessionCaller {
                session: Some(claimed),
                harness: None,
                evidence: Evidence::Credential,
            }),
            Some(ProofCheck::Unknown) => UNVERIFIED_CONFLICT,
        },
    }
}

/// Builds the `Challenge` frame, binding server proofs when `Hello.client_nonce` is present.
fn build_challenge(
    hello: &Hello,
    nonce: Nonce,
    daemon_pid: u32,
    instance_id: Nonce,
    token: &[u8],
    credentials: &Credentials,
    remote_secret: &RemoteSecret,
) -> Challenge {
    let Some(client_nonce) = hello.client_nonce else {
        return Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: None,
            instance_id: None,
            server_proof: None,
            session_server_proof: None,
            remote_server_proof: None,
        };
    };
    Challenge {
        nonce,
        server_protocol: ProtocolRange::CURRENT,
        daemon_pid: Some(daemon_pid),
        instance_id: Some(instance_id),
        server_proof: Some(server_token_proof(
            token,
            &client_nonce,
            &nonce,
            daemon_pid,
            &instance_id,
        )),
        session_server_proof: hello
            .session
            .and_then(|s| credentials.prove_session(s, &client_nonce, &nonce, daemon_pid)),
        remote_server_proof: Some(remote_secret.server_proof(&client_nonce, &nonce, daemon_pid)),
    }
}

/// Best-effort rejection notice.
#[cfg_attr(windows, allow(dead_code, reason = "called on unix"))]
pub(super) async fn say_goodbye(writer: &mut StreamWriteHalf, codec: Codec, reason: GoodbyeReason) {
    let msg = ServerMessage::Goodbye { reason };
    if let Err(error) = write_message(writer, codec, &msg, GOODBYE_WRITE).await {
        tracing::debug!(%error, "could not deliver goodbye");
    }
}

#[cfg(test)]
mod tests {
    //! The caller table (ARCHITECTURE §4, "Callers"): a security boundary,
    //! so every row is pinned here.

    use fleet_core::SessionId;
    use fleet_core::model::PermissionMode;
    use fleet_protocol::ClientKind;

    use super::{PeerClass, ProofCheck, UNVERIFIED_CONFLICT, UNVERIFIED_OTHER, policy_caller};
    use crate::credentials::Served;
    use crate::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};

    fn caller_of(
        peer: PeerClass,
        proof: Option<ProofCheck>,
        kind: ClientKind,
        process_authority: impl FnOnce(ProcessIdentity) -> Option<(Served, PermissionMode)>,
    ) -> Caller {
        policy_caller(&super::caller_of(peer, proof, process_authority), kind)
    }

    fn s(n: u8) -> SessionId {
        format!("ses_{n:0<26}")
            .parse()
            .expect("a well-formed session id")
    }

    fn served(
        sessions: &[SessionId],
    ) -> impl FnOnce(ProcessIdentity) -> Option<(Served, PermissionMode)> {
        let sessions = sessions.to_vec();
        move |identity| (identity == ROOT_IDENTITY).then_some((sessions, PermissionMode::Ask))
    }

    const ROOT_IDENTITY: ProcessIdentity = ProcessIdentity {
        pid: 42,
        start_time: 11,
    };
    const ROOT: PeerClass = PeerClass::Agent {
        root: Some(ROOT_IDENTITY),
    };
    const CLI: ClientKind = ClientKind::Cli;

    #[test]
    fn in_process_is_the_person_except_the_http_bridge() {
        assert_eq!(
            caller_of(PeerClass::InProcess, None, CLI, served(&[])),
            Caller::Person
        );
        let any_proof = Some(ProofCheck::Unknown);
        assert_eq!(
            caller_of(PeerClass::InProcess, any_proof, CLI, served(&[])),
            Caller::Person
        );
        assert_eq!(
            caller_of(PeerClass::InProcess, None, ClientKind::McpHttp, served(&[])),
            UNVERIFIED_OTHER
        );
        // A `fleet serve mcp --http` bridge the person started serves anyone with
        // its bearer file.
        assert_eq!(
            caller_of(PeerClass::Outside, None, ClientKind::McpHttp, served(&[])),
            UNVERIFIED_OTHER
        );
    }

    #[test]
    fn a_nested_daemon_takes_its_creator_for_its_person_and_no_one_else() {
        // A daemon an agent started shares the agent's session: the agent
        // (a non-descendant there) proving the inherited credential is its
        // person; with no proof, or another, it is unverified.
        let shared = PeerClass::SharedSession;
        assert!(super::direct_proof(true, None));
        assert!(!super::direct_proof(false, None));
        for local in [true, false] {
            assert!(!super::direct_proof(local, Some(ProofCheck::Inherited)));
        }
        assert_eq!(
            caller_of(shared, Some(ProofCheck::Inherited), CLI, served(&[])),
            Caller::Person
        );
        assert_eq!(caller_of(shared, None, CLI, served(&[])), UNVERIFIED_OTHER);
        assert_eq!(
            caller_of(shared, Some(ProofCheck::Valid(s(1), 1)), CLI, served(&[])),
            UNVERIFIED_CONFLICT
        );
        assert_eq!(
            caller_of(shared, Some(ProofCheck::Unknown), CLI, served(&[])),
            UNVERIFIED_CONFLICT
        );
    }

    #[test]
    fn uncertain_is_never_the_person() {
        for (proof, want) in [
            (None, UNVERIFIED_OTHER),
            (Some(ProofCheck::Inherited), UNVERIFIED_OTHER),
            (Some(ProofCheck::Valid(s(1), 1)), UNVERIFIED_CONFLICT),
            (Some(ProofCheck::Unknown), UNVERIFIED_CONFLICT),
        ] {
            assert_eq!(
                caller_of(PeerClass::Uncertain, proof, CLI, served(&[])),
                want
            );
        }
    }

    #[test]
    fn an_http_bridge_is_compared_unless_an_agent_runs_it() {
        let agent = super::caller_of(ROOT, None, served(&[s(1)]));
        let remote = Caller::Remote(crate::ctx::RemoteCaller { controller: None });
        for (caller, want) in [
            (Caller::Person, UNVERIFIED_CONFLICT),
            (UNVERIFIED_OTHER, UNVERIFIED_CONFLICT),
            (agent.clone(), agent),
            (remote.clone(), remote),
        ] {
            let compared = |kind| super::compared_caller(caller.clone(), kind);
            assert_eq!(compared(ClientKind::McpHttp), want);
            assert_eq!(compared(CLI), caller);
        }
    }

    #[test]
    fn an_agent_is_its_trees_session() {
        let one = caller_of(ROOT, None, CLI, served(&[s(1)]));
        assert_eq!(
            one,
            Caller::Session(SessionCaller {
                session: Some(s(1)),
                harness: Some(ROOT_IDENTITY),
                evidence: Evidence::Tree,
            })
        );
        let pooled = caller_of(ROOT, None, CLI, served(&[s(1), s(2)]));
        assert_eq!(pooled.session(), None);
        assert!(matches!(pooled, Caller::Session(_)));
        let pooled_claim = caller_of(
            ROOT,
            Some(ProofCheck::Valid(s(2), 1)),
            CLI,
            served(&[s(1), s(2)]),
        );
        assert_eq!(pooled_claim.session(), Some(&s(2)));
        // A fleetd child that serves no session (not a harness) is an agent too.
        let unknown_root = caller_of(ROOT, None, CLI, |_| None);
        assert!(matches!(
            unknown_root,
            Caller::Session(SessionCaller { session: None, .. })
        ));
        // An orphan in fleetd's session: an agent, session unknown; a
        // credential cannot be checked against a tree it cannot see.
        let orphan = PeerClass::Agent { root: None };
        assert!(matches!(
            caller_of(orphan, None, CLI, |_| None),
            Caller::Session(SessionCaller {
                session: None,
                harness: None,
                ..
            })
        ));
        assert_eq!(
            caller_of(orphan, Some(ProofCheck::Valid(s(1), 1)), CLI, |_| None),
            UNVERIFIED_CONFLICT
        );
    }

    #[test]
    fn a_credential_the_tree_disagrees_with_is_unverified() {
        // Borrowed from another session's environment.
        assert_eq!(
            caller_of(ROOT, Some(ProofCheck::Valid(s(9), 1)), CLI, served(&[s(1)])),
            UNVERIFIED_CONFLICT
        );
        assert_eq!(
            caller_of(ROOT, Some(ProofCheck::Unknown), CLI, served(&[s(1)])),
            UNVERIFIED_CONFLICT
        );
        assert_eq!(
            caller_of(ROOT, Some(ProofCheck::Inherited), CLI, served(&[s(1)])),
            UNVERIFIED_CONFLICT
        );
        assert_eq!(
            caller_of(ROOT, Some(ProofCheck::Valid(s(1), 1)), CLI, |_| None),
            UNVERIFIED_CONFLICT
        );
        assert_eq!(
            UNVERIFIED_CONFLICT.view().kind,
            fleet_protocol::response::CallerKind::Unverified
        );
    }

    #[test]
    fn outside_the_tree() {
        assert_eq!(
            caller_of(PeerClass::Outside, None, CLI, served(&[])),
            Caller::Person
        );
        assert_eq!(
            caller_of(
                PeerClass::Outside,
                Some(ProofCheck::Inherited),
                CLI,
                served(&[])
            ),
            Caller::Person
        );
        assert_eq!(
            caller_of(
                PeerClass::Outside,
                Some(ProofCheck::Unknown),
                CLI,
                served(&[])
            ),
            UNVERIFIED_CONFLICT
        );
        assert_eq!(
            caller_of(
                PeerClass::Outside,
                Some(ProofCheck::Valid(s(1), 1)),
                CLI,
                served(&[])
            ),
            Caller::Session(SessionCaller {
                session: Some(s(1)),
                harness: None,
                evidence: Evidence::Credential,
            })
        );
    }

    #[test]
    fn build_challenge_populates_server_proofs_when_client_nonce_present() {
        use super::build_challenge;
        use crate::credentials::Credentials;
        use fleet_core::session_credential::SessionCredential;
        use fleet_protocol::{
            ClientInfo, ClientKind, Codec, Hello, Nonce, ProtocolRange, RemoteSecret,
            verify_server_session_proof, verify_server_token_proof,
        };

        let (tok, remote) = (b"daemon-test-token", RemoteSecret::generate());
        let inherited = SessionCredential::new(
            s(9),
            [0x66; fleet_core::session_credential::SESSION_SECRET_LEN],
        );
        let creds = Credentials::with_inherited(
            Some(inherited.clone()),
            &[std::path::PathBuf::from("other-home")],
            std::path::Path::new("this-home"),
        );
        let (issued, _guard) = creds.issue(s(1));
        let (cn, sn, inst, pid) = (Nonce([0x12; 32]), Nonce([0x34; 32]), Nonce([0x56; 32]), 777);
        let base = Hello {
            protocol: ProtocolRange::CURRENT,
            codec: Codec::MessagePack,
            client: ClientInfo {
                kind: ClientKind::Cli,
                name: "test".into(),
                version: "0".into(),
            },
            features: Vec::new(),
            client_nonce: None,
            session: None,
        };
        let without = build_challenge(&base, sn, pid, inst, tok, &creds, &remote);
        assert_eq!((without.daemon_pid, without.server_proof), (None, None));

        let ch = |session| {
            let h = Hello {
                client_nonce: Some(cn),
                session,
                ..base.clone()
            };
            build_challenge(&h, sn, pid, inst, tok, &creds, &remote)
        };
        let c1 = ch(Some(s(1)));
        assert_eq!((c1.daemon_pid, c1.instance_id), (Some(pid), Some(inst)));
        assert!(verify_server_token_proof(
            tok,
            &cn,
            &sn,
            pid,
            &inst,
            &c1.server_proof.unwrap()
        ));
        assert!(verify_server_session_proof(
            issued.secret(),
            &cn,
            &sn,
            pid,
            &c1.session_server_proof.unwrap()
        ));
        assert!(remote.verify_server_proof(&cn, &sn, pid, &c1.remote_server_proof.unwrap()));

        let c9 = ch(Some(s(9)));
        assert!(verify_server_session_proof(
            inherited.secret(),
            &cn,
            &sn,
            pid,
            &c9.session_server_proof.unwrap()
        ));
        assert_eq!(ch(Some(s(2))).session_server_proof, None);
    }
}
