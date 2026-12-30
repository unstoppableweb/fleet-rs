//! One client connection: peer check, handshake, then the request loop.
//!
//! Tasks per connection:
//!
//! - the **connection task** (this module's [`serve`]) reads frames, answers
//!   cheap connection-level methods inline and spawns everything else;
//! - the **writer task** ([`super::writer`]) drains the bounded outbound
//!   queue;
//! - one **request task** per in-flight service request (bounded by a
//!   semaphore), tracked by the server so shutdown can wait for them;
//! - one **forwarder task** per subscription ([`super::sub`]).
//!
//! Ping, status, subscribe, unsubscribe and shutdown are answered inline and
//! need no permit, so a connection whose in-flight slots are all occupied by
//! slow requests still answers `Ping`. Service requests beyond the limit —
//! the connection's own, or the daemon-wide one (requests outlive their
//! connection, so only a global cap bounds them) — get an immediate
//! `ResourceExhausted` (with a retry hint) rather than stalling the read
//! loop.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_protocol::handshake::feature;
use fleet_protocol::{
    ClientInfo, ClientKind, ClientMessage, CreateSubscriptionReady, Cursor, GoodbyeReason,
    MAX_FRAME_LEN, MAX_OPEN_TAIL, ProtoError, Request, RequestBody, RequestMeta, Response,
    ResponseBody, ServerCodec, ServerMessage, SessionOpened, SharedSessionsView, SnapshotReason,
    SubscriptionFilter, SubscriptionId, Topics, downgrade_approvals, downgrade_items,
};
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::time::Instant;
use tokio_util::codec::FramedRead;
use tokio_util::sync::{CancellationToken, DropGuard};
use tokio_util::task::TaskTracker;
use tracing::Instrument as _;

use super::handshake::{self, HandshakeError};
use super::peer::DaemonSession;
use super::sub::{Forwarder, SubSlot, SubTable, Understands, snapshot_required};
use super::writer::{CloseMode, Outbound, RunToolReply, run_writer};
use super::{ConnGuard, Shared, Stream};
use crate::bus::SnapshotRequired;
use crate::ctx::RequestCtx;
use crate::error::ServiceResult;
use crate::kernel::Kernel;

/// Consecutive undecodable messages tolerated before the connection is
/// closed with `ProtocolViolation`.
const MAX_CONSECUTIVE_DECODE_FAILURES: u32 = 32;

/// Retry hint when a connection is out of in-flight request slots.
const BUSY_RETRY_MS: u64 = 25;

/// What the read loop does next.
enum Flow {
    Continue,
    Close(CloseMode),
}

/// Serves one accepted socket until it closes.
pub(super) fn serve(
    shared: Arc<Shared>,
    stream: Stream,
    id: u64,
    guard: ConnGuard,
    #[cfg(windows)] accepted_at: u64,
) -> impl std::future::Future<Output = ()> + Send {
    #[cfg(windows)]
    let handshake_deadline = Instant::now() + shared.opts.handshake_timeout;
    #[cfg(windows)]
    let captured = super::win_pipe::capture_peer_process(&stream, accepted_at);
    let span = tracing::info_span!(
        "conn",
        id,
        client = tracing::field::Empty,
        requests = tracing::field::Empty
    );
    async move {
        #[cfg(unix)]
        serve_inner(shared, stream, id, guard).await;
        #[cfg(windows)]
        serve_inner(shared, stream, id, guard, captured, handshake_deadline).await;
    }
    .instrument(span)
}

#[cfg(windows)]
fn windows_peer_reject_message(reject: &super::win_pipe::PeerReject) -> &'static str {
    use super::win_pipe::PeerReject as R;
    match reject {
        R::PidUnavailable(_) => "named-pipe peer pid unavailable; rejecting",
        R::InvalidPid => "named-pipe peer pid is zero; rejecting",
        R::AccessDenied { .. } => {
            "rejecting connection: process access denied (different user or elevation level)"
        }
        R::SidMismatch => "rejecting connection: peer belongs to another user (SID mismatch)",
        R::AuthIdMismatch => "rejecting connection: peer token logon session mismatch",
        R::NotAlive => "rejecting connection: peer process exited before verification",
        R::Io { .. } => "rejecting connection: peer verification failed",
    }
}

#[cfg(windows)]
type WinReader = FramedRead<handshake::DeadlineIo<super::StreamReadHalf>, ServerCodec>;
#[cfg(windows)]
type WinWriter = handshake::DeadlineIo<super::StreamWriteHalf>;
#[cfg(windows)]
async fn close_win_err(r: WinReader, mut w: WinWriter, err: &HandshakeError, dl: Instant) {
    if let Some((why, cod)) = err.goodbye()
        && w.say_goodbye_until(cod, why, dl).await
    {
        return;
    }
    let _ = r.into_inner().0.unsplit(w.0).disconnect();
}

#[cfg(windows)]
async fn win_verify<T: Send + 'static>(
    stream: &Stream,
    guard: ConnGuard,
    deadline: Instant,
    wait_ready: bool,
    f: impl FnOnce(Arc<std::sync::atomic::AtomicBool>) -> T + Send + 'static,
) -> Option<(ConnGuard, T)> {
    if Instant::now() >= deadline {
        let _ = stream.disconnect();
        return None;
    }
    // Wait for the first client write via readiness before splitting or polling read.
    if wait_ready {
        let ok = handshake::with_deadline(deadline, stream.readable()).await;
        if !matches!(ok, Ok(Ok(()))) {
            let _ = stream.disconnect();
            tracing::info!("handshake failed or timed out");
            return None;
        }
    }
    let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&cancel);
    let run = move || (guard, (!flag.load(Ordering::Acquire)).then(|| f(flag)));
    let res = handshake::with_deadline(deadline, tokio::task::spawn_blocking(run)).await;
    if let Ok(Ok((g, Some(v)))) = res {
        return Some((g, v));
    }
    cancel.store(true, Ordering::Release);
    let _ = stream.disconnect();
    tracing::info!("handshake timed out or verification failed");
    None
}

#[cfg(windows)]
fn lifecycle_caller_for_accept_skew(c: crate::ctx::Caller, skew: bool) -> crate::ctx::Caller {
    let u = crate::ctx::Caller::Unverified {
        conflicting_session_evidence: true,
    };
    if skew && matches!(c, crate::ctx::Caller::Unverified { .. }) {
        u
    } else {
        c
    }
}

#[cfg(windows)]
fn log_windows_peer_reject(peer_pid: Option<u32>, reject: &super::win_pipe::PeerReject) {
    use super::win_pipe::PeerReject as R;
    let message = windows_peer_reject_message(reject);
    match reject {
        R::PidUnavailable(error) => tracing::warn!(%error, "{message}"),
        R::InvalidPid => tracing::warn!("{message}"),
        R::AccessDenied { pid, error } => {
            tracing::warn!(peer_pid = Some(*pid), %error, "{message}");
        }
        R::SidMismatch | R::AuthIdMismatch | R::NotAlive => {
            tracing::warn!(?peer_pid, "{message}");
        }
        R::Io { pid, error } => {
            tracing::warn!(peer_pid = pid.or(peer_pid), %error, "{message}");
        }
    }
}

/// Who the socket peer is, from the kernel.
#[cfg(unix)]
enum Peer {
    /// Another user, or no credentials: rejected.
    Rejected,
    /// This user; the pid when the platform reports it (without one the
    /// classification fails closed).
    Us { pid: Option<u32>, uid: u32 },
}

#[cfg(unix)]
fn peer_of(stream: &tokio::net::UnixStream) -> Peer {
    match stream.peer_cred() {
        Ok(cred) if cred.uid() == rustix::process::getuid().as_raw() => Peer::Us {
            pid: cred.pid().and_then(|pid| u32::try_from(pid).ok()),
            uid: cred.uid(),
        },
        Ok(_) => Peer::Rejected,
        Err(error) => {
            tracing::warn!(%error, "peer credentials unavailable; rejecting");
            Peer::Rejected
        }
    }
}

async fn serve_inner(
    shared: Arc<Shared>,
    stream: Stream,
    id: u64,
    guard: ConnGuard,
    #[cfg(windows)] captured: Result<super::win_pipe::CapturedPeer, super::win_pipe::PeerReject>,
    #[cfg(windows)] handshake_deadline: Instant,
) {
    let me = std::process::id();
    let opts = &shared.opts;
    #[cfg(unix)]
    let _guard = guard;
    #[cfg(unix)]
    let (mut reader, mut write_half, peer, list_peer, uid, handshake_timeout) = {
        let Peer::Us { pid: peer_pid, uid } = peer_of(&stream) else {
            tracing::warn!("rejecting connection from a different user");
            return;
        };
        #[cfg(test)]
        let peer_pid = super::EXTENSION_TEST_PID
            .try_with(|pid| *pid)
            .unwrap_or(peer_pid);
        let mut accepted = None;
        let class = super::peer::classify_with_peer(peer_pid, me, &shared.sessions, &mut accepted);
        let (read_half, write_half) = stream.into_split();
        let reader = FramedRead::new(
            read_half,
            ServerCodec::pre_auth(fleet_protocol::Codec::MessagePack),
        );
        (
            reader,
            write_half,
            class,
            accepted,
            uid,
            opts.handshake_timeout,
        )
    };
    #[cfg(windows)]
    let (mut reader, mut write_half, (peer, skew), uid, _guard) = {
        let captured = match captured {
            Ok(captured) => captured,
            Err(reject) => {
                log_windows_peer_reject(None, &reject);
                return;
            }
        };
        let (peer_pid, skew) = (captured.pid, captured.created_after_accept);
        let dup_pipe = match super::win_pipe::duplicate_pipe_handle(&stream) {
            Ok(dup) => dup,
            Err(error) => {
                log_windows_peer_reject(
                    Some(peer_pid),
                    &super::win_pipe::PeerReject::Io {
                        pid: Some(peer_pid),
                        error,
                    },
                );
                return;
            }
        };
        let job = shared.kernel.deps.supervisor.outer_job().cloned();
        let sess = shared.sessions.clone();
        let run_verify = move |cancel: Arc<std::sync::atomic::AtomicBool>| {
            use std::os::windows::io::AsHandle as _;
            let (p, j) = (dup_pipe.as_handle(), job.as_deref());
            super::win_pipe::verify_and_classify_peer(p, &captured, me, j, &sess, &cancel)
        };
        let dl = handshake_deadline;
        let (class, guard) = match win_verify(&stream, guard, dl, true, run_verify).await {
            Some((g, Ok(class))) => (class, g),
            Some((_, Err(reject))) => {
                log_windows_peer_reject(Some(peer_pid), &reject);
                return;
            }
            None => return,
        };
        let (rh, wh) = tokio::io::split(stream);
        let (dl, c) = (Some(handshake_deadline), fleet_protocol::Codec::MessagePack);
        let rd = FramedRead::new(handshake::DeadlineIo(rh, dl), ServerCodec::pre_auth(c));
        let wh = handshake::DeadlineIo(wh, dl);
        (rd, wh, (class, skew), 0u32, guard)
    };
    let unlimited = peer;
    // While processes of an earlier fleetd run may be alive, no caller
    // outside this daemon's own tree and session is the person.
    let (peer, limited_by_earlier_run) =
        super::peer::limit_for_earlier_run(peer, shared.kernel.leftovers_may_be_alive());
    let earlier_run_hint: Option<Arc<str>> = limited_by_earlier_run.then(|| {
        let home = shared.kernel.deps.paths.home.display().to_string();
        Arc::from(earlier_run_limit_hint(me, &home))
    });

    let (r, w) = (&mut reader, &mut write_half);
    #[cfg(unix)]
    let hs = handshake::run(&shared, peer, r, w, handshake_timeout).await;
    #[cfg(windows)]
    let hs = handshake::run_until(&shared, peer, r, w, handshake_deadline).await;
    let accepted = match hs {
        Ok(accepted) => accepted,
        Err(error) => {
            #[cfg(unix)]
            if let Some((reason, codec)) = error.goodbye() {
                handshake::say_goodbye(&mut write_half, codec, reason).await;
            }
            #[cfg(windows)]
            close_win_err(reader, write_half, &error, handshake_deadline).await;
            match error {
                HandshakeError::Closed => tracing::debug!("handshake: peer closed"),
                other => tracing::info!(%other, "handshake failed"),
            }
            return;
        }
    };
    #[cfg(windows)]
    let write_half = {
        reader.get_mut().1 = None;
        write_half.0
    };
    reader
        .decoder_mut()
        .frames_mut()
        .set_max_frame_len(MAX_FRAME_LEN);

    let client = accepted.hello.client.clone();
    // Whether the limit alone holds this caller back: with no session proof,
    // its own class makes it the person.
    let only_limited = limited_by_earlier_run
        && accepted.direct_proof
        && matches!(accepted.caller, crate::ctx::Caller::Unverified { .. })
        && handshake::policy_caller(
            &handshake::caller_of(unlimited, None, |_| None),
            client.kind,
        )
        .is_person();
    let understands = Understands {
        shapes: accepted.hello.approval_shapes(),
        queued_turn_replies: accepted.hello.understands(feature::QUEUED_TURN_REPLIES),
        replayed_turn_replies: accepted.hello.understands(feature::REPLAYED_TURN_REPLIES),
        held_turn_replies: accepted.hello.understands(feature::HELD_TURN_REPLIES),
        compact_thread_reply: accepted.hello.understands(feature::SESSION_COMPACT_THREAD),
        turn_outcomes: accepted.hello.understands(feature::TURN_OUTCOMES),
        lifecycle: accepted.hello.understands(feature::SESSION_LIFECYCLE),
        pull_requests: accepted.hello.understands(feature::WORKTREE_PULL_REQUEST),
        scheduled_sends: accepted.hello.understands(feature::SCHEDULED_SENDS),
        worktree_groups: accepted.hello.understands(feature::WORKTREE_GROUPS),
        endpoint_api_extensions: accepted.hello.understands(feature::ENDPOINT_API_EXTENSIONS),
    };
    tracing::Span::current().record("client", tracing::field::display(&client.name));
    tracing::info!(
        kind = ?client.kind,
        version = %client.version,
        protocol = accepted.protocol,
        codec = ?accepted.codec,
        caller = accepted.caller.kind(),
        session = ?accepted.caller.session(),
        "client connected"
    );

    let (out, out_rx) = mpsc::channel(opts.outbound_queue);
    let (close_tx, close_rx) = watch::channel(None);
    let mut writer = tokio::spawn(run_writer(
        write_half,
        out_rx,
        close_rx,
        accepted.codec,
        opts.write_timeout,
        super::writer::AccountOutput {
            understands: accepted.hello.understands(feature::SESSION_ACCOUNTS),
            // This ingress is a peer-checked UnixStream. Remote control must
            // use the same guard with local_unix=false, never a claimed kind.
            labels: super::writer::account_labels_allowed(&accepted.hello, true)
                .then(|| Arc::clone(&shared.kernel.deps.endpoints)),
            handoff: accepted.hello.understands(feature::SESSION_HANDOFF),
            session_labels: accepted.hello.understands(feature::SESSION_LABELS),
            focused: accepted.hello.understands(feature::ITEM_FOCUSED_RESPONSE),
        },
    ));

    let mut conn = Conn {
        shared: Arc::clone(&shared),
        id,
        client,
        understands,
        out,
        subs: Arc::new(SubTable::default()),
        cancel: CancellationToken::new(),
        permits: Arc::new(Semaphore::new(opts.max_in_flight)),
        compaction_observer: Arc::new(Semaphore::new(1)),
        next_sub: 1,
        requests: 0,
        caller: accepted.caller.clone(),
        #[cfg(unix)]
        list_peer,
        lifecycle_caller: accepted.lifecycle_caller,
        direct_proof: accepted.direct_proof,
        tool_credential_generation: accepted.tool_credential_generation,
        local_repair: matches!(accepted.caller, crate::ctx::Caller::Person)
            .then(|| Arc::new(crate::ctx::LocalRepair::new(uid))),
        earlier_run_hint,
    };
    #[cfg(windows)]
    {
        conn.lifecycle_caller = lifecycle_caller_for_accept_skew(conn.lifecycle_caller, skew);
    }

    let idle = tokio::time::sleep(opts.idle_timeout);
    tokio::pin!(idle);
    let limit_over = shared.kernel.leftovers_gone();
    tokio::pin!(limit_over);
    let mut decode_failures = 0u32;
    let mut writer_done = false;

    let mode = loop {
        tokio::select! {
            biased;
            () = shared.stop.cancelled() => {
                break CloseMode::Goodbye(GoodbyeReason::Shutdown);
            }
            // Never lifted in place: the client connects again.
            () = &mut limit_over, if only_limited => {
                break CloseMode::Goodbye(GoodbyeReason::Reconnect);
            }
            joined = &mut writer => {
                writer_done = true;
                match joined {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::info!(%error, "connection write failed"),
                    Err(error) => tracing::error!(%error, "writer task failed"),
                }
                break CloseMode::Abort;
            }
            () = &mut idle => {
                tracing::info!(timeout = ?opts.idle_timeout, "lease expired");
                break CloseMode::Goodbye(GoodbyeReason::LeaseExpired);
            }
            item = reader.next() => {
                idle.as_mut().reset(Instant::now() + opts.idle_timeout);
                match item {
                    None => break CloseMode::Abort,
                    Some(Err(error)) => {
                        tracing::info!(%error, "framing error; closing");
                        break CloseMode::Goodbye(GoodbyeReason::ProtocolViolation);
                    }
                    Some(Ok(Err(failure))) => {
                        if let fleet_protocol::Salvage::Request { method, .. } = &failure.salvage
                            && method.as_deref() == Some("run_extension")
                        {
                            conn.audit_invalid_extension();
                        }
                        decode_failures += 1;
                        tracing::debug!(
                            error = %failure,
                            salvage = ?failure.salvage,
                            "undecodable message"
                        );
                        if decode_failures >= MAX_CONSECUTIVE_DECODE_FAILURES {
                            break CloseMode::Goodbye(GoodbyeReason::ProtocolViolation);
                        }
                        if let Some(response) = failure.error_response()
                            && conn.out.send(Outbound::response(response)).await.is_err()
                        {
                            break CloseMode::Abort;
                        }
                    }
                    Some(Ok(Ok(message))) => {
                        decode_failures = 0;
                        if let Flow::Close(mode) = conn.on_message(message).await {
                            break mode;
                        }
                    }
                }
            }
        }
    };

    let requests = conn.requests;
    let subs = conn.subs.len();
    conn.close(mode, &close_tx);
    if !writer_done
        && tokio::time::timeout(opts.write_timeout + Duration::from_secs(1), &mut writer)
            .await
            .is_err()
    {
        writer.abort();
    }
    tracing::Span::current().record("requests", requests);
    tracing::info!(requests, subscriptions = subs, ?mode, "client disconnected");
}

struct Conn {
    shared: Arc<Shared>,
    id: u64,
    client: ClientInfo,
    /// The optional shapes the client understands (`Hello::features`); the
    /// rest are downgraded on the way out (events, snapshots, responses).
    understands: Understands,
    out: mpsc::Sender<Outbound>,
    subs: Arc<SubTable>,
    /// Cancelled when the connection ends; parent of every subscription.
    cancel: CancellationToken,
    permits: Arc<Semaphore>,
    compaction_observer: Arc<Semaphore>,
    next_sub: u64,
    requests: u64,
    /// Who the peer is, fixed at accept (never promoted later).
    caller: crate::ctx::Caller,
    #[cfg(unix)]
    list_peer: Option<super::ListPeer>,
    lifecycle_caller: crate::ctx::Caller,
    direct_proof: bool,
    tool_credential_generation: Option<u64>,
    local_repair: Option<Arc<crate::ctx::LocalRepair>>,
    /// Set when the earlier-run limit made this peer unverified (it would
    /// otherwise have been a would-be person): what its refusals add, the
    /// cause and the recovery.
    earlier_run_hint: Option<Arc<str>>,
}

impl Conn {
    fn close(self, mode: CloseMode, close: &watch::Sender<Option<CloseMode>>) {
        if let Some(local) = &self.local_repair {
            local.disconnect(&self.cancel);
        } else {
            self.cancel.cancel();
        }
        self.shared.kernel.deps.plugins.close_approvals(self.id);
        drop(self);
        let _ = close.send(Some(mode));
    }

    /// Live subscriptions this connection may hold: MCP bridges multiplex
    /// many agents' waiting tools over one connection and get a higher cap.
    fn subscription_cap(&self) -> usize {
        let opts = &self.shared.opts;
        match self.client.kind {
            ClientKind::McpStdio | ClientKind::McpHttp => {
                opts.max_subscriptions_mcp.max(opts.max_subscriptions)
            }
            _ => opts.max_subscriptions,
        }
    }

    async fn on_message(&mut self, message: ClientMessage) -> Flow {
        match message {
            ClientMessage::Request(request) => self.on_request(request).await,
            // Liveness is tracked by the read loop for every frame.
            ClientMessage::LeaseRenew => Flow::Continue,
            ClientMessage::Goodbye => Flow::Close(CloseMode::Abort),
            ClientMessage::Hello(_) | ClientMessage::Auth(_) => {
                Flow::Close(CloseMode::Goodbye(GoodbyeReason::ProtocolViolation))
            }
        }
    }

    /// Queues a response; `Close` when the writer is gone.
    async fn reply(&self, id: u64, result: Result<ResponseBody, ProtoError>) -> Flow {
        let result = explain_earlier_run_limit(result, self.earlier_run_hint.as_deref());
        self.send_reply(id, result).await
    }

    async fn send_reply(&self, id: u64, result: Result<ResponseBody, ProtoError>) -> Flow {
        match self
            .out
            .send(Outbound::response(Response { id, result }))
            .await
        {
            Ok(()) => Flow::Continue,
            Err(_) => Flow::Close(CloseMode::Abort),
        }
    }

    fn audit_invalid_extension(&self) {
        tracing::info!(target: "fleet::audit", caller = self.caller.kind(), phase = "request", result = "invalid", "run_extension");
    }

    async fn on_request(&mut self, request: Request) -> Flow {
        #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
        let received = Instant::now();
        let Request { id, body, meta } = request;
        self.requests += 1;
        self.shared.metrics.requests.fetch_add(1, Ordering::Relaxed);
        if let Err(error) = meta.validate() {
            if matches!(body, RequestBody::RunExtension(_)) {
                self.audit_invalid_extension();
            }
            return self.reply(id, Err(error)).await;
        }
        // Every request is audited and gated here, once, before any method is
        // answered: the ones answered inline below (`Shutdown` among them) and
        // the ones the kernel runs (ARCHITECTURE §4, "Callers").
        let method = body.method();
        let authority = crate::policy::authority(&body);
        crate::policy::audit(&self.caller, self.id, &self.client, &body, authority);
        // A grant's own audit line is the kernel's, which can name the server.
        if let Err(refused) = crate::policy::enforce(
            &self.caller,
            self.id,
            &self.client,
            method,
            authority,
            &self.shared.kernel.deps.config.agent_grants,
        ) {
            if matches!(
                body,
                RequestBody::ListSessionMcpServers | RequestBody::CallSessionMcpTool(_)
            ) {
                return self.send_reply(id, Err(refused.into())).await;
            }
            return self.reply(id, Err(refused.into())).await;
        }
        match body {
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            RequestBody::RunExtension(request) if super::EXTENSION_SOCKET => {
                use super::writer::ExtensionReply;
                let ctx = self.request_context(meta);
                let shared = self.shared.clone();
                let out = self.out.clone();
                let permits = self
                    .permits
                    .clone()
                    .try_acquire_owned()
                    .ok()
                    .zip(shared.request_slots.clone().try_acquire_owned().ok());
                let received = permits.is_some().then_some(received);
                let task = async move {
                    let _permits = permits;
                    let (outcome, audit) = {
                        let run = shared.kernel.run_extension(&ctx, request, received);
                        tokio::pin!(run);
                        tokio::select! {
                            biased;
                            () = shared.stop.cancelled() => {
                                ctx.cancel.cancel();
                                run.await
                            }
                            result = &mut run => result,
                        }
                    };
                    let reply = RunToolReply {
                        list: None,
                        reply: Response::ok(id, ResponseBody::ExtensionOutcome(outcome)),
                        caller: ctx.caller.clone(),
                        generation: ctx.tool_credential_generation,
                        sessions: shared.kernel.sessions.clone(),
                        extension: Some(Box::new(ExtensionReply { shared, ctx, audit })),
                    };
                    let _ = out.send(Outbound::RunTool(Box::new(reply))).await;
                };
                if received.is_some() {
                    self.spawn_request(id, method, task);
                } else {
                    task.await;
                }
                Flow::Continue
            }
            RequestBody::Ping => self.reply(id, Ok(ResponseBody::Pong)).await,
            RequestBody::DaemonStatus => {
                let metrics = &self.shared.metrics;
                let status = self
                    .shared
                    .kernel
                    .status(
                        metrics.connections.load(Ordering::Relaxed),
                        metrics.subscriptions.load(Ordering::Relaxed),
                    )
                    .await
                    .map(|mut status| {
                        status.caller = Some(self.caller.view());
                        status.shared_sessions = Some(SharedSessionsView {
                            leads_own_session: matches!(
                                self.shared.sessions.daemon,
                                DaemonSession::Leads(_)
                            ),
                            recorded: u32::try_from(self.shared.sessions.shared_before.len())
                                .unwrap_or(u32::MAX),
                            unknown: self.shared.sessions.shared_unknown,
                        });
                        ResponseBody::DaemonStatus(status)
                    })
                    .map_err(ProtoError::from);
                self.reply(id, status).await
            }
            RequestBody::Shutdown => {
                tracing::info!(conn = self.id, "shutdown requested by client");
                let flow = self.reply(id, Ok(ResponseBody::Ok)).await;
                // The `Ok` is queued before the stop signal, and the writer
                // delivers everything queued before `Goodbye`.
                self.shared.stop.cancel();
                flow
            }
            RequestBody::Subscribe { filter, after } => self.subscribe(id, filter, after).await,
            RequestBody::OpenSession {
                session,
                tail,
                include_deltas,
                include_commands,
            } => {
                self.open_session(id, session, tail, include_deltas, include_commands)
                    .await
            }
            RequestBody::Unsubscribe { sub } => {
                let known = self.subs.cancel(sub) || (sub.0 >= 1 && sub.0 < self.next_sub);
                let result = if known {
                    Ok(ResponseBody::Ok)
                } else {
                    Err(ProtoError::not_found(format!("subscription {}", sub.0)))
                };
                self.reply(id, result).await
            }
            body => self.dispatch(id, body, meta).await,
        }
    }

    /// Spawns a kernel request, bounded by the per-connection and the
    /// daemon-wide in-flight semaphores.
    async fn dispatch(&mut self, id: u64, body: RequestBody, meta: RequestMeta) -> Flow {
        let observing = matches!(body, RequestBody::CompactSession { observe: true, .. });
        let (local, shared) = if observing {
            (&self.compaction_observer, &self.shared.compaction_observers)
        } else {
            (&self.permits, &self.shared.request_slots)
        };
        let Ok(permit) = Arc::clone(local).try_acquire_owned() else {
            let error = ProtoError::resource_exhausted(format!(
                "too many requests in flight on this connection (limit {})",
                if observing {
                    1
                } else {
                    self.shared.opts.max_in_flight
                }
            ))
            .retry_after_ms(BUSY_RETRY_MS);
            return self.reply(id, Err(error)).await;
        };
        let Ok(global) = Arc::clone(shared).try_acquire_owned() else {
            let error = ProtoError::resource_exhausted(format!(
                "the daemon has too many requests in flight (limit {})",
                self.shared.opts.max_requests
            ))
            .retry_after_ms(BUSY_RETRY_MS);
            return self.reply(id, Err(error)).await;
        };
        let method = body.method();
        let subscribed_create = if matches!(body, RequestBody::CreateSessionWithTurnAndSubscribe(_))
        {
            match self.subscribe_for_create(&meta) {
                Ok(subscription) => Some(subscription),
                Err(error) => return self.reply(id, Err(error)).await,
            }
        } else {
            None
        };
        let ctx = self.request_context(meta);
        let task = run_request(
            Arc::clone(&self.shared.kernel),
            self.shared
                .kernel
                .local_read_guard(&ctx, &body, &self.shared.stop),
            ctx,
            self.lifecycle_caller.clone(),
            id,
            body,
            self.out.clone(),
            (permit, global),
            self.understands,
            self.earlier_run_hint.clone(),
            subscribed_create,
        );
        self.spawn_request(id, method, task);
        Flow::Continue
    }

    fn spawn_request(
        &self,
        id: u64,
        method: &'static str,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        let task = task.instrument(tracing::debug_span!("request", conn = self.id, id, method));
        self.shared.requests.spawn(async move {
            let running = Running(Some(method));
            task.await;
            running.done();
        });
    }

    fn request_context(&self, meta: RequestMeta) -> RequestCtx {
        RequestCtx {
            conn: self.id,
            client: self.client.clone(),
            queued_turn_replies: self.understands.queued_turn_replies,
            replayed_turn_replies: self.understands.replayed_turn_replies,
            held_turn_replies: self.understands.held_turn_replies,
            compact_thread_reply: self.understands.compact_thread_reply,
            meta,
            cancel: self.cancel.child_token(),
            queue: None,
            caller: self.caller.clone(),
            #[cfg(unix)]
            list_peer: self.list_peer,
            tool_credential_generation: self.tool_credential_generation,
            direct_proof: self.direct_proof,
            local_repair: self.local_repair.clone(),
            create_id: None,
        }
    }

    fn subscribe_for_create(
        &mut self,
        meta: &RequestMeta,
    ) -> Result<CreateSubscription, ProtoError> {
        if meta.idempotency_key.is_some() {
            return Err(ProtoError::invalid_request(
                "a subscribed create cannot take an idempotency key",
            ));
        }
        let cap = self.subscription_cap();
        if self.subs.len() >= cap {
            return Err(ProtoError::resource_exhausted(format!(
                "too many subscriptions on this connection (limit {cap})"
            )));
        }
        let session = SessionId::new();
        let filter = SubscriptionFilter {
            sessions: vec![session],
            include_deltas: true,
            topics: Topics {
                sessions: true,
                projects: false,
                worktrees: false,
                session_rows: false,
            },
            ..SubscriptionFilter::default()
        };
        let sub = self
            .shared
            .kernel
            .bus()
            .subscribe(filter, None)
            .map_err(|_| ProtoError::internal("subscribe failed"))?;
        let id = SubscriptionId(self.next_sub);
        self.next_sub += 1;
        let cancel = self.cancel.child_token();
        let slot = SubSlot::register(id, cancel.clone(), &self.subs, &self.shared.metrics);
        Ok(CreateSubscription {
            session,
            forwarder: Forwarder {
                id,
                sub,
                out: self.out.clone(),
                cancel,
                _slot: slot,
                delta_interval: self.shared.opts.delta_interval,
                understands: self.understands,
            },
            forwarders: self.shared.conns.clone(),
        })
    }

    /// Subscribes on the bus and starts the forwarder.
    ///
    /// Ordering contract: the `Subscribed` response is queued before the
    /// forwarder exists, so the client always learns the `sub` id before the
    /// first event for it.
    ///
    /// A cursor the journal cannot honour (`CursorExpired`, `EpochChanged`)
    /// does **not** fail the request: the daemon subscribes live from the
    /// head, answers `Subscribed{cursor: head}` and queues a
    /// `SnapshotRequired{reason}` event first. The subscription stays active,
    /// so a client that re-lists after the notice loses nothing that happens
    /// while it lists (subscribe-then-list), and entity events are idempotent
    /// full upserts. (`Lagged` is different: it ends the subscription.)
    async fn subscribe(
        &mut self,
        id: u64,
        mut filter: SubscriptionFilter,
        after: Option<Cursor>,
    ) -> Flow {
        // Every published event is matched against every filter under the bus
        // lock: bound the filter, and sort it for binary search.
        if let Err(message) = filter.validate() {
            return self
                .reply(id, Err(ProtoError::invalid_request(message)))
                .await;
        }
        filter.normalize();
        let cap = self.subscription_cap();
        if self.subs.len() >= cap {
            let error = ProtoError::resource_exhausted(format!(
                "too many subscriptions on this connection (limit {cap})"
            ));
            return self.reply(id, Err(error)).await;
        }
        let bus = self.shared.kernel.bus();
        let (sub, snapshot) = match bus.subscribe(filter.clone(), after) {
            Ok(sub) => (Ok(sub), None),
            Err(SnapshotRequired(reason)) => (bus.subscribe(filter, None), Some(reason)),
        };
        let Ok(sub) = sub else {
            // Unreachable in practice: subscribing without a cursor cannot
            // be refused.
            let error = ProtoError::internal("subscribe failed");
            return self.reply(id, Err(error)).await;
        };
        let sub_id = SubscriptionId(self.next_sub);
        self.next_sub += 1;
        let cursor = sub.head();
        let flow = self
            .reply(
                id,
                Ok(ResponseBody::Subscribed {
                    sub: sub_id,
                    cursor,
                }),
            )
            .await;
        if matches!(flow, Flow::Close(_)) {
            return flow;
        }
        if let Some(reason) = snapshot {
            self.queue_snapshot(sub_id, cursor, reason).await;
        }
        let cancel = self.cancel.child_token();
        let slot = SubSlot::register(sub_id, cancel.clone(), &self.subs, &self.shared.metrics);
        let forwarder = Forwarder {
            id: sub_id,
            sub,
            out: self.out.clone(),
            cancel,
            _slot: slot,
            delta_interval: self.shared.opts.delta_interval,
            understands: self.understands,
        };
        self.shared.conns.spawn(forwarder.run());
        Flow::Continue
    }

    /// `open_session`: a bounded snapshot plus a subscription that continues
    /// it without a gap or a duplicate.
    ///
    /// The order is the guarantee:
    ///
    /// 1. **register** the bus subscription (from here on every event of the
    ///    session reaches this connection's lane; lane overflow is the usual
    ///    `Lagged` snapshot-required);
    /// 2. **flush** the session actor's held-back item writes and learn the
    ///    session event `seq` the store is complete up to (`event_seq`);
    /// 3. **read** the session row and the newest `tail` items.
    ///
    /// Anything published before step 1 is in the snapshot (it was written by
    /// step 2); anything after step 1 is on the subscription; the overlap
    /// (events after step 1 and at or below `event_seq`) is identified by
    /// `seq`, which the client drops for item upserts. The `SessionOpened`
    /// response is queued before the forwarder starts, like `Subscribed`.
    ///
    /// The snapshot work runs on a task (it flushes and reads the store);
    /// the connection's read loop is not blocked, and the request holds the
    /// same in-flight permits as any service request while it runs.
    async fn open_session(
        &mut self,
        id: u64,
        session: SessionId,
        tail: u32,
        include_deltas: bool,
        include_commands: bool,
    ) -> Flow {
        if tail == 0 || tail > MAX_OPEN_TAIL {
            let error = ProtoError::invalid_request(format!(
                "open_session tail must be 1-{MAX_OPEN_TAIL}, got {tail}"
            ));
            return self.reply(id, Err(error)).await;
        }
        let opts = &self.shared.opts;
        let cap = self.subscription_cap();
        if self.subs.len() >= cap {
            let error = ProtoError::resource_exhausted(format!(
                "too many subscriptions on this connection (limit {cap})"
            ));
            return self.reply(id, Err(error)).await;
        }
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            let error = ProtoError::resource_exhausted(format!(
                "too many requests in flight on this connection (limit {})",
                opts.max_in_flight
            ))
            .retry_after_ms(BUSY_RETRY_MS);
            return self.reply(id, Err(error)).await;
        };
        let Ok(global) = Arc::clone(&self.shared.request_slots).try_acquire_owned() else {
            let error = ProtoError::resource_exhausted(format!(
                "the daemon has too many requests in flight (limit {})",
                opts.max_requests
            ))
            .retry_after_ms(BUSY_RETRY_MS);
            return self.reply(id, Err(error)).await;
        };

        // Step 1: register.
        let filter = SubscriptionFilter {
            projects: Vec::new(),
            sessions: vec![session],
            include_deltas,
            include_commands,
            // A session view needs no catalog changes.
            include_catalogs: false,
            include_jobs: false,
            topics: Topics {
                sessions: true,
                projects: false,
                worktrees: false,
                session_rows: false,
            },
        };
        let Ok(sub) = self.shared.kernel.bus().subscribe(filter, None) else {
            // Unreachable: subscribing without a cursor cannot be refused.
            return self
                .reply(id, Err(ProtoError::internal("subscribe failed")))
                .await;
        };
        let sub_id = SubscriptionId(self.next_sub);
        self.next_sub += 1;
        let cursor = sub.head();
        let cancel = self.cancel.child_token();
        let slot = SubSlot::register(sub_id, cancel.clone(), &self.subs, &self.shared.metrics);
        let forwarder = Forwarder {
            id: sub_id,
            sub,
            out: self.out.clone(),
            cancel: cancel.clone(),
            _slot: slot,
            delta_interval: self.shared.opts.delta_interval,
            understands: self.understands,
        };
        let kernel = Arc::clone(&self.shared.kernel);
        let out = self.out.clone();
        let understands = self.understands;
        let task = async move {
            // Steps 2 and 3.
            let result = kernel
                .sessions
                .open_snapshot(session, tail, include_commands)
                .await;
            drop((permit, global));
            match result {
                Ok(mut snapshot) => {
                    downgrade_approvals(&mut snapshot.pending_approvals, understands.shapes);
                    if !understands.turn_outcomes {
                        downgrade_items(&mut snapshot.items);
                    }
                    if !understands.lifecycle {
                        downgrade_lifecycle(&mut snapshot.items);
                    }
                    let body = ResponseBody::SessionOpened(SessionOpened {
                        session: snapshot.session,
                        items: snapshot.items,
                        before: snapshot.before,
                        sub: sub_id,
                        cursor,
                        event_seq: snapshot.event_seq,
                        pending_approvals: snapshot.pending_approvals,
                        capabilities: snapshot.capabilities,
                        commands: snapshot.commands.map(Box::new),
                    });
                    if out
                        .send(Outbound::response(Response::ok(id, body)))
                        .await
                        .is_ok()
                    {
                        forwarder.run().await;
                    }
                }
                Err(error) => {
                    // The forwarder (and with it the bus subscription and
                    // the table slot) is dropped unused.
                    let _ = out
                        .send(Outbound::response(Response::err(id, error.into())))
                        .await;
                }
            }
        }
        .instrument(tracing::debug_span!(
            "request",
            conn = self.id,
            id,
            method = "open_session"
        ));
        self.shared.conns.spawn(task);
        Flow::Continue
    }

    async fn queue_snapshot(&self, sub: SubscriptionId, cursor: Cursor, reason: SnapshotReason) {
        snapshot_required(&self.out, &self.cancel, sub, cursor, reason).await;
    }
}

struct CreateSubscription {
    session: SessionId,
    forwarder: Forwarder,
    forwarders: TaskTracker,
}

impl CreateSubscription {
    async fn start(self, request: u64) -> Option<(CreateSubscriptionReady, DropGuard)> {
        let ready = CreateSubscriptionReady {
            request,
            session: self.session,
            sub: self.forwarder.id,
            cursor: self.forwarder.sub.head(),
        };
        self.forwarder
            .out
            .send(Outbound::Message(Box::new(
                ServerMessage::CreateSubscriptionReady(ready),
            )))
            .await
            .ok()?;
        let cancel = self.forwarder.cancel.clone().drop_guard();
        self.forwarders.spawn(self.forwarder.run());
        Some((ready, cancel))
    }
}

/// Names in the log the request that the end of the daemon cancels.
struct Running(Option<&'static str>);

impl Running {
    fn done(mut self) {
        self.0 = None;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(method) = self.0 {
            tracing::warn!(method, "request still ran at exit; cancelled");
        }
    }
}

/// Runs one service request to completion and queues its response.
///
/// - A panic in a service becomes an `Internal` error response instead of a
///   client waiting forever.
/// - `meta.deadline_ms`: when it elapses the client gets `Timeout` right
///   away. Except for approval lists, work continues (service futures are
///   not required to be cancellation-safe, and a half-applied mutation is
///   worse than a late one); its result is discarded. So `Timeout` means
///   "may have been applied": mutations that must not repeat carry an
///   idempotency key. Both request permits are held until the work finishes.
/// - The task is not tied to the connection: a client that disconnects does
///   not abort its mutations (`ctx.cancel` does fire, so waits that are only
///   on the client's behalf, like session admission, give up).
#[expect(
    clippy::too_many_arguments,
    reason = "a detached task: each value is moved in from the connection once"
)]
async fn run_request(
    kernel: Arc<Kernel>,
    mut list: Option<crate::kernel::LocalReadGuard>,
    ctx: RequestCtx,
    lifecycle_caller: crate::ctx::Caller,
    id: u64,
    body: RequestBody,
    out: mpsc::Sender<Outbound>,
    _permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
    understands: Understands,
    earlier_run_hint: Option<Arc<str>>,
    subscribed_create: Option<CreateSubscription>,
) {
    let deadline = ctx
        .meta
        .deadline_ms
        .filter(|_| list.is_none())
        .map(Duration::from_millis);
    let observing = matches!(body, RequestBody::CompactSession { observe: true, .. });
    // Not for a tree: its stop goes on, but a session of it can still refuse.
    let one_session = matches!(
        body,
        RequestBody::StopSession {
            scope: fleet_protocol::request::StopScope::Session,
            ..
        }
    );
    let tree = matches!(&body, RequestBody::StopSession { scope, .. } if !scope.is_session());
    let receipt = (deadline.is_some() && one_session)
        .then(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
    let listing = matches!(body, RequestBody::ListExtensionApprovals { .. });
    let subscribed_create = match subscribed_create {
        Some(watch) => {
            let Some(started) = watch.start(id).await else {
                return;
            };
            Some(started)
        }
        None => None,
    };
    let create_id = subscribed_create.as_ref().map(|(ready, _)| ready.session);
    let outcome = {
        let work = AssertUnwindSafe(kernel.handle_with_create_id(
            &ctx,
            body,
            create_id,
            Some(&lifecycle_caller),
            list.as_mut(),
        ))
        .catch_unwind();
        let work = match &receipt {
            Some(flag) => crate::sessions::STOP_ACCEPTED
                .scope((Instant::now(), Arc::clone(flag)), work)
                .left_future(),
            None => work.right_future(),
        };
        tokio::pin!(work);

        match deadline {
            None => work.await,
            Some(limit) => {
                tokio::select! {
                    outcome = &mut work => outcome,
                    () = tokio::time::sleep(limit) => {
                        drop(subscribed_create);
                        if observing || listing {
                            ctx.cancel.cancel();
                        }
                        let mut text = format!("deadline of {} ms exceeded", limit.as_millis());
                        if tree {
                            text = "Fleet still stops the tree. Stop it again to read the result.".into();
                        }
                        let mut error = ProtoError::new(fleet_protocol::ErrorCode::Timeout, text);
                        error.stop_accepted = receipt.is_some_and(|flag| flag.load(Ordering::Acquire));
                        let _ = out.send(Outbound::response(Response::err(id, error))).await;
                        if listing {
                            return;
                        }
                        // Let the work finish (see above); nobody is waiting.
                        let _ = work.await;
                        return;
                    }
                }
            }
        }
    };
    let mut result = into_wire(outcome);
    if let Ok(ResponseBody::SessionDetail(detail)) = &mut result {
        downgrade_approvals(&mut detail.pending_approvals, understands.shapes);
    }
    if !understands.turn_outcomes
        && let Ok(ResponseBody::Transcript(page)) = &mut result
    {
        downgrade_items(&mut page.items);
    }
    if !understands.lifecycle
        && let Ok(ResponseBody::Transcript(page)) = &mut result
    {
        downgrade_lifecycle(&mut page.items);
    }
    if !understands.endpoint_api_extensions
        && let Ok(body) = &mut result
    {
        body.retain_legacy_endpoint_apis();
    }
    if list.is_none() {
        result = explain_earlier_run_limit(result, earlier_run_hint.as_deref());
    }
    let (result, keep_subscription) = match (subscribed_create, result) {
        (Some((ready, cancel)), Ok(ResponseBody::SessionCreated(receipt))) => {
            let followed = ResponseBody::SessionCreatedAndSubscribed {
                receipt,
                sub: ready.sub,
                cursor: ready.cursor,
            };
            (Ok(followed), Some(cancel))
        }
        (_, other) => (other, None),
    };
    let reply = Response { id, result };
    let message = if list
        .as_ref()
        .is_some_and(crate::kernel::LocalReadGuard::github_admitted)
        || matches!(
            &reply.result,
            Ok(ResponseBody::ToolResult { .. }
                | ResponseBody::GithubRead(_)
                | ResponseBody::SessionMcpServers(_)
                | ResponseBody::SessionMcpToolResult(_))
        ) {
        Outbound::RunTool(Box::new(RunToolReply {
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            extension: None,
            list,
            reply,
            caller: ctx.caller.clone(),
            generation: ctx.tool_credential_generation,
            sessions: Arc::clone(&kernel.sessions),
        }))
    } else {
        Outbound::response(reply)
    };
    // The queue closing means the connection is gone; nothing to do.
    if out.send(message).await.is_ok()
        && let Some(cancel) = keep_subscription
    {
        let _ = cancel.disarm();
    }
}

/// What a refused caller is told when the earlier-run limit placed it: the
/// cause, then the same recovery `fleet daemon status` prints
/// ([`fleet_protocol::leftover_recovery`]), with this fleetd's pid and its
/// resolved home.
fn earlier_run_limit_hint(fleetd_pid: u32, home: &str) -> String {
    format!(
        "This caller was not treated as the person because processes left by an earlier \
         fleetd run may still be running (it stopped without cleaning up); until every one is \
         gone, no caller outside fleetd's own processes is the person. List them with `fleet \
         daemon status`. {} After the limit lifts, the app connects again by itself. Then \
         repeat what was refused.",
        fleet_protocol::leftover_recovery(fleetd_pid, home)
    )
}

/// Adds the earlier-run `hint` to an `unauthorized` refusal of a caller the
/// limit placed. Pure.
fn explain_earlier_run_limit(
    result: Result<ResponseBody, ProtoError>,
    hint: Option<&str>,
) -> Result<ResponseBody, ProtoError> {
    match (result, hint) {
        (Err(mut error), Some(hint)) if error.code == fleet_protocol::ErrorCode::Unauthorized => {
            error.message = format!("{} {hint}", error.message);
            Err(error)
        }
        (other, _) => other,
    }
}

type Panicked = Box<dyn std::any::Any + Send>;

fn into_wire(
    outcome: Result<ServiceResult<ResponseBody>, Panicked>,
) -> Result<ResponseBody, ProtoError> {
    match outcome {
        Ok(result) => result.map_err(ProtoError::from),
        Err(_panic) => {
            tracing::error!("request handler panicked");
            Err(ProtoError::internal("internal error"))
        }
    }
}

fn downgrade_lifecycle(items: &mut [fleet_core::event::Item]) {
    for item in items {
        if let Some(older) = item.downgraded_lifecycle() {
            *item = older;
        }
    }
}

#[cfg(all(test, unix))]
pub(crate) async fn queued_run_tool_response_for_test(
    kernel: Arc<Kernel>,
    ctx: RequestCtx,
    revoke: bool,
    goodbye: bool,
) -> Result<Response, Box<dyn std::error::Error>> {
    let session = *ctx.caller.session().ok_or("missing caller session")?;
    let park = Arc::clone(&kernel.sessions);
    Box::pin(queued_reply(
        kernel,
        ctx,
        RequestBody::RunTool {
            name: "fleet_sessions".into(),
            args: serde_json::json!({"scope":"tree"}),
        },
        goodbye,
        false,
        revoke.then_some(async move { park.park(session).await.map(drop) }),
    ))
    .await
}

#[cfg(all(test, unix))]
async fn queued_reply(
    kernel: Arc<Kernel>,
    ctx: RequestCtx,
    body: RequestBody,
    goodbye: bool,
    scripted: bool,
    change: Option<impl Future<Output = ServiceResult<()>>>,
) -> Result<Response, Box<dyn std::error::Error>> {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use fleet_core::event::ApprovalShapes;
    use fleet_protocol::ClientCodec;
    use tokio::sync::oneshot;

    use super::writer::RUN_TOOL_POLL;

    const WAIT: Duration = Duration::from_secs(30);
    let caller = ctx.caller.clone();
    let (out, pending) = mpsc::channel(1);
    let queue = out.clone();
    let (close, mode) = watch::channel(None);
    let shutdown = CloseMode::Goodbye(GoodbyeReason::Shutdown);
    let understands = Understands {
        shapes: ApprovalShapes::default(),
        queued_turn_replies: false,
        replayed_turn_replies: false,
        held_turn_replies: false,
        compact_thread_reply: false,
        turn_outcomes: false,
        lifecycle: false,
        pull_requests: false,
        scheduled_sends: false,
        worktree_groups: false,
        endpoint_api_extensions: true,
    };
    let mut draining;
    if scripted && goodbye && change.is_none() {
        let opts = super::ServerOptions::default();
        let server = super::Server::bind(Arc::clone(&kernel), opts).await?;
        let mut conn = Conn {
            shared: Arc::clone(&server.inner.shared),
            id: ctx.conn,
            client: ctx.client,
            understands,
            out,
            subs: Arc::new(SubTable::default()),
            cancel: ctx.cancel,
            permits: Arc::new(Semaphore::new(1)),
            compaction_observer: Arc::new(Semaphore::new(1)),
            next_sub: 1,
            requests: 0,
            caller: ctx.caller,
            list_peer: ctx.list_peer,
            lifecycle_caller: caller.clone(),
            tool_credential_generation: ctx.tool_credential_generation,
            direct_proof: ctx.direct_proof,
            local_repair: None,
            earlier_run_hint: None,
        };
        let flow = Box::pin(conn.dispatch(42, body, ctx.meta)).await;
        assert!(matches!(flow, Flow::Continue));
        conn.shared.requests.close();
        tokio::time::timeout(WAIT, conn.shared.requests.wait()).await?;
        assert_eq!(pending.len(), 1);
        server.stop_token().cancel();
        let (entered, mut hook) = oneshot::channel();
        draining = Box::pin(server.run_with_pre_shutdown(async move {
            let _ = entered.send(());
            std::future::pending::<()>().await;
        }));
        assert!(futures::poll!(&mut draining).is_pending());
        hook.try_recv()?;
        assert!(!kernel.is_shutting_down());
        conn.close(shutdown, &close);
    } else {
        let permits = || Arc::new(Semaphore::new(1)).try_acquire_owned();
        Box::pin(tokio::time::timeout(
            WAIT,
            run_request(
                Arc::clone(&kernel),
                kernel.local_read_guard(&ctx, &body, &kernel.deps.shutdown),
                ctx,
                caller.clone(),
                42,
                body,
                out,
                (permits()?, permits()?),
                understands,
                Some(Arc::from(earlier_run_limit_hint(4321, "fixture-home"))),
                None,
            ),
        ))
        .await?;
        assert_eq!(pending.len(), 1);
        if goodbye {
            close.send(Some(shutdown))?;
        }
        if scripted && change.is_none() {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(5)).await;
            tokio::time::resume();
        }
    }
    let scripted = scripted && change.is_some();
    let session = *caller.session().ok_or("missing caller session")?;
    let credentials = Arc::clone(&kernel.deps.credentials);
    let (attempt, attempted) = oneshot::channel();
    let (release, mut released) = oneshot::channel();
    let mut attempt = Some(attempt);
    let revoke = change.is_some();
    let poll = move |cx: &mut Context<'_>| {
        if !revoke {
            return Poll::Ready(());
        }
        if let Some(attempt) = attempt.take() {
            let _ = attempt.send(credentials.try_revoke_for_test(session));
            if scripted {
                return Poll::Pending;
            }
        }
        Pin::new(&mut released).poll(cx).map(drop)
    };
    let park = async {
        if let Some(change) = change {
            assert!(
                attempted.await?.is_none(),
                "revocation must wait for the first write poll"
            );
            change.await?;
        }
        let _ = release.send(());
        Ok::<_, Box<dyn std::error::Error>>(())
    };

    let (sender, receiver) = tokio::net::UnixStream::pair()?;
    if scripted {
        tokio::time::timeout(WAIT, sender.writable()).await??;
    }
    let (_, write_half) = sender.into_split();
    let codec = fleet_protocol::Codec::MessagePack;
    let writer = RUN_TOOL_POLL.scope(
        std::cell::RefCell::new(Box::new(poll)),
        run_writer(
            write_half,
            pending,
            mode,
            codec,
            WAIT,
            super::writer::AccountOutput {
                understands: false,
                labels: None,
                handoff: false,
                focused: false,
                session_labels: false,
            },
        ),
    );
    // Without a goodbye the writer ends when the mode's sender is gone: after
    // it took the reply.
    let writer = async {
        let end = async {
            if !goodbye {
                let _ = queue.reserve().await;
                drop(close);
            }
        };
        tokio::join!(writer, end).0
    };
    if scripted {
        let mut writes = futures::stream::FuturesUnordered::new();
        writes.push(Box::pin(tokio::task::unconstrained(writer)));
        tokio::time::pause();
        assert!(futures::poll!(writes.next()).is_pending());
        tokio::time::timeout(Duration::from_secs(7), park).await??;
        let next = tokio::time::timeout(Duration::from_millis(100), writes.next()).await;
        tokio::time::resume();
        next.map_err(|_| "no first-write wake")?
            .ok_or("writer ended")??;
    } else {
        Box::pin(tokio::time::timeout(WAIT, async {
            tokio::try_join!(park, async { Ok(writer.await?) })
        }))
        .await??;
    }
    let mut wire = FramedRead::new(receiver, ClientCodec::new(codec));
    let frame = wire.next().await.ok_or("missing RunTool response")?;
    let ServerMessage::Response(reply) = frame?? else {
        return Err("expected a RunTool response".into());
    };
    if goodbye {
        let frame = wire.next().await.ok_or("missing Goodbye")?;
        assert!(matches!(
            frame??,
            ServerMessage::Goodbye {
                reason: GoodbyeReason::Shutdown
            },
        ));
    }
    Ok(reply)
}

#[cfg(all(unix, feature = "test-support"))]
pub async fn github_session_read_fixture(
    kernel: &Kernel,
    id: fleet_core::SessionId,
    change: impl Future,
) -> ServiceResult<ResponseBody> {
    use crate::ctx::{Caller, Evidence, SessionCaller};

    let [identity] = kernel.sessions.harness_identities(id).identities[..] else {
        panic!("expected one harness process");
    };
    let Some((parent, _)) = fleet_proc::identity::parent_and_start_time(identity.pid) else {
        panic!("expected the harness process parent");
    };
    let ctx = RequestCtx {
        caller: Caller::Session(SessionCaller {
            session: Some(id),
            harness: Some(identity),
            evidence: Evidence::Both,
        }),
        list_peer: Some(crate::server::ListPeer(identity, parent)),
        tool_credential_generation: kernel.sessions.run_tool_generation(id),
        ..RequestCtx::internal()
    };
    kernel
        .fixture_read(
            &ctx,
            RequestBody::GithubPrView {
                repo: "acme/widgets".into(),
                number: 1,
                fields: vec!["title".into()],
            },
            change,
        )
        .await
}

#[cfg(test)]
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod run_mcp {
    use super::*;
    use crate::ctx::{Caller, Evidence, ProcessIdentity, RemoteCaller, SessionCaller};
    use crate::plugins::SelectionChange;
    use crate::policy::McpCliReadGrant;
    use crate::{DaemonConfig, DriverRegistry, Paths};
    use fleet_core::endpoint::SecretRef;
    use fleet_core::mcp_servers::{
        McpAuth, McpServerConfig, McpServerSource, McpServerTransport, SecretSlot,
    };
    use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode};
    use fleet_core::plugins::PluginSelection;
    use fleet_core::session_labels::SessionLabels;
    use fleet_harness::fake::{FakeConfig, FakeDriver};
    use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
    use fleet_protocol::{CreateSession, ErrorCode};
    use serde_json::json;

    struct LocalDriver {
        kind: HarnessKind,
        driver: FakeDriver,
        next_pid: parking_lot::Mutex<Option<u32>>,
    }

    const CALL_SERVER: &str = r"
import json, os, sys, time
assert os.environ['FIXTURE_SLOT'] == 'configured'
assert 'PATH' not in os.environ
def reply(result):
    print(json.dumps(dict(jsonrpc='2.0', id=request['id'], result=result)), flush=True)
def pause():
    open('ready', 'w').close()
    while not os.path.exists('resume'): time.sleep(0.005)
request = json.loads(input())
if os.path.exists('hold-init'): pause()
reply(dict(protocolVersion='2025-11-25', capabilities={'tools':{}}, serverInfo=dict(name='docs', version='1')))
assert json.loads(input())['method'] == 'notifications/initialized'
first = sys.stdin.read(1)
if not first: sys.exit()
open('called', 'w').close()
request = json.loads(first + input())
assert request['method'] == 'tools/call' and request['params']['name'] == 'search'
if request['params']['arguments']['wait']: pause()
reply(dict(content=[dict(type='text', text='done')], isError=False, extra='ignored'))
";

    fn call(server: &str, tool: &str, wait: bool) -> RequestBody {
        serde_json::from_value(json!({"method":"call_session_mcp_tool","params":{
            "server":server,"tool":tool,"arguments":{"wait":wait}
        }}))
        .unwrap()
    }

    #[async_trait::async_trait]
    impl HarnessDriver for LocalDriver {
        fn kind(&self) -> HarnessKind {
            self.kind
        }

        fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
            self.driver.capabilities(agent)
        }

        async fn open(
            &self,
            spec: SessionSpec,
            sink: EventSink,
        ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
            let pid = self.next_pid.lock().take().unwrap_or_else(std::process::id);
            spec.on_process.as_ref().unwrap()(pid);
            self.driver.open(spec, sink).await
        }
    }

    struct Fixture {
        kernel: Arc<Kernel>,
        driver: Arc<LocalDriver>,
        ctx: RequestCtx,
        id: SessionId,
        root: ProcessIdentity,
        dir: crate::test_tempdir::TempDir,
    }

    impl Fixture {
        async fn open(kind: HarnessKind, mode: PermissionMode, grant: bool) -> Self {
            Self::open_with(kind, mode, grant, false, None).await
        }

        async fn for_calls() -> Self {
            Self::open_with(
                HarnessKind::Claude,
                PermissionMode::FullAccess,
                true,
                true,
                None,
            )
            .await
        }

        async fn open_with(
            kind: HarnessKind,
            mode: PermissionMode,
            grant: bool,
            callable: bool,
            github: Option<fleet_github::Config>,
        ) -> Self {
            use std::io::Write as _;
            use std::os::unix::fs::OpenOptionsExt as _;

            let dir = crate::test_tempdir::tempdir().unwrap();
            let mut config = DaemonConfig::default();
            config.agent_grants.mcp_sign_in = true;
            let names = [
                "unset", "docs", "hidden", "relative", "import", "http", "old", "other",
            ];
            if grant {
                crate::secrets::log_capture::logs();
                for name in names.into_iter().filter(|name| *name != "hidden") {
                    config.agent_grants.mcp_cli_read.push(McpCliReadGrant {
                        server: name.parse().unwrap(),
                        revision: if name == "old" { 2 } else { 1 }.try_into().unwrap(),
                        tool: "search".into(),
                    });
                }
            }
            let paths = Paths::new(dir.path().join("home"));
            let driver = Arc::new(LocalDriver {
                kind,
                driver: FakeDriver::new(FakeConfig::default()),
                next_pid: parking_lot::Mutex::new(None),
            });
            let drivers = DriverRegistry::new().with(driver.clone());
            let supervisor = fleet_proc::Supervisor::new();
            let kernel = if let Some(github) = github {
                Kernel::open_with_github(
                    paths,
                    config,
                    drivers,
                    supervisor,
                    github,
                    Arc::new(fleet_github::StaticToken(Some(fleet_github::Token::new(
                        "fixture",
                    )))),
                )
                .await
            } else {
                crate::test_support::open(paths, config, drivers, supervisor).await
            }
            .unwrap();
            let missing = dir.path().join("absent");
            for name in names {
                let slot = if name == "docs" {
                    SecretSlot::Ref(SecretRef(format!("file:{}", missing.display()).into()))
                } else {
                    SecretSlot::Unset
                };
                let transport = if name == "http" {
                    McpServerTransport::Http {
                        url: "https://example.invalid/".into(),
                        headers: vec![(
                            "X-Fixture".into(),
                            SecretSlot::Ref(SecretRef("env:PATH".into())),
                        )],
                    }
                } else if callable && name == "docs" {
                    let path = dir.path().join("value");
                    std::fs::OpenOptions::new()
                        .create_new(true)
                        .write(true)
                        .mode(0o600)
                        .open(&path)
                        .unwrap()
                        .write_all(b"configured")
                        .unwrap();
                    McpServerTransport::Stdio {
                        command: dir.path().join("python3").display().to_string(),
                        args: vec!["-c".into(), CALL_SERVER.into()],
                        env: vec![(
                            "FIXTURE_SLOT".into(),
                            SecretSlot::Ref(SecretRef(format!("file:{}", path.display()).into())),
                        )],
                    }
                } else {
                    McpServerTransport::Stdio {
                        command: if name == "relative" {
                            "relative".into()
                        } else {
                            missing.display().to_string()
                        },
                        args: vec![],
                        env: vec![("FIXTURE_SLOT".into(), slot)],
                    }
                };
                let source = if name == "import" {
                    McpServerSource::Import {
                        tool: "fixture".into(),
                        item: "test".into(),
                    }
                } else {
                    McpServerSource::User
                };
                kernel
                    .deps
                    .mcp_servers
                    .put(
                        McpServerConfig {
                            name: name.parse().unwrap(),
                            description: Some("fixture-detail".into()),
                            transport,
                            auth: McpAuth::None,
                            source,
                        },
                        None,
                    )
                    .await
                    .unwrap();
            }
            let session = kernel
                .sessions
                .create(
                    &RequestCtx::internal(),
                    CreateSession {
                        labels: SessionLabels::default(),
                        select: None,
                        harness: HarnessRef { kind, agent: None },
                        worktree: None,
                        cwd: Some(dir.path().to_owned()),
                        model: None,
                        reasoning_effort: None,
                        permission_mode: Some(mode),
                        endpoint: None,
                        title: None,
                        no_endpoint: true,
                        plugins: None,
                        disabled_skills: vec![],
                        initial_prompt: None,
                        speed: None,
                        mcp_servers: Some(
                            names
                                .into_iter()
                                .filter(|name| *name != "other")
                                .map(Into::into)
                                .collect(),
                        ),
                    },
                )
                .await
                .unwrap();
            let id = session.id;
            let pid = std::process::id();
            let root = ProcessIdentity {
                pid,
                start_time: fleet_proc::process_start_time(pid).unwrap(),
            };
            let ctx = RequestCtx {
                caller: Caller::Session(SessionCaller {
                    session: Some(id),
                    harness: Some(root),
                    evidence: Evidence::Both,
                }),
                tool_credential_generation: kernel.sessions.run_tool_generation(id),
                list_peer: Some(crate::server::ListPeer(root, u32::MAX - 1)),
                ..RequestCtx::internal()
            };
            Self {
                kernel,
                driver,
                ctx,
                id,
                root,
                dir,
            }
        }

        async fn sign_in(&self, ctx: &RequestCtx) -> ErrorCode {
            let body = RequestBody::StartMcpSignIn {
                name: "absent".parse().unwrap(),
            };
            self.kernel.handle(ctx, body).await.unwrap_err().code
        }

        async fn list(&self, ctx: &RequestCtx) -> ServiceResult<serde_json::Value> {
            let ResponseBody::SessionMcpServers(list) = self
                .kernel
                .handle(ctx, RequestBody::ListSessionMcpServers)
                .await?
            else {
                panic!("expected list")
            };
            Ok(serde_json::to_value(list).unwrap())
        }

        async fn select(&self, names: &[&str]) -> ServiceResult<()> {
            let selection = PluginSelection {
                mcp_servers: names.iter().copied().map(Into::into).collect(),
                ..Default::default()
            };
            self.kernel
                .sessions
                .change_plugins(self.id, SelectionChange::Replace(selection))
                .await
                .map(drop)
        }
    }

    #[tokio::test]
    async fn approval_deadline_cancels_the_read() {
        let rig = Fixture::for_calls().await;
        let kernel = &rig.kernel;
        let mut ctx = RequestCtx::internal();
        ctx.caller = Caller::Person;
        ctx.meta.deadline_ms = Some(0);
        let guard = kernel.deps.plugins.selection_lock().lock_owned().await;
        let list = RequestBody::ListExtensionApprovals { after: None };
        let change = None::<std::future::Ready<ServiceResult<()>>>;
        let reply = queued_reply(Arc::clone(kernel), ctx.clone(), list, false, false, change);
        tokio::select! {
            _ = Box::pin(reply) => {},
            () = ctx.cancel.cancelled() => {},
            () = tokio::time::sleep(Duration::from_secs(2)) => {},
        }
        drop(guard);
        assert!(ctx.cancel.is_cancelled());
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn list_peer_observation() {
        use crate::server::peer::{Change, OBSERVED, Observation};

        let mut rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        for fault in [
            Change::PeerGone,
            Change::Reparented,
            Change::Reused,
            Change::Unreadable,
        ] {
            OBSERVED
                .scope(Observation::default(), check_observation(&mut rig, fault))
                .await;
        }
        rig.kernel.shutdown().await;
    }

    async fn check_observation(rig: &mut Fixture, fault: crate::server::peer::Change) {
        use crate::credentials::ProofCheck;
        use crate::server::peer::{Change, OBSERVED, PeerClass, Sessions, classify_with_peer};

        let mut sessions = Sessions {
            daemon: DaemonSession::Unknown,
            shared_before: vec![],
            shared_unknown: false,
        };
        let observe =
            |peer: &mut _| classify_with_peer(Some(u32::MAX), u32::MAX - 1, &sessions, peer);
        let proof = ProofCheck::Valid(rig.id, rig.ctx.tool_credential_generation.unwrap());
        let authority = |root| rig.kernel.deps.credentials.process_authority(root);
        let mut reads = None;
        let result = {
            let class = observe(&mut rig.ctx.list_peer);
            rig.ctx.caller = handshake::caller_of(class, Some(proof), authority);
            assert_eq!(rig.sign_in(&rig.ctx).await, ErrorCode::NotFound);
            let lock = rig.kernel.deps.plugins.selection_lock();
            let held = lock.lock().await;
            let list = || rig.list(&rig.ctx);
            let mut lists = Box::pin(futures::future::join(list(), list()));
            assert!(futures::poll!(&mut lists).is_pending());
            drop(held);
            let (first, second) = lists.await;
            assert!(first.is_ok() && second.is_ok());
            let change = async {
                reads = Some(rig.kernel.deps.mcp_servers.read_counts());
                OBSERVED.with(|seen| seen.change.set(Some(fault)));
                Ok(())
            };
            let reply = Box::pin(queued_reply(
                Arc::clone(&rig.kernel),
                rig.ctx.clone(),
                RequestBody::ListSessionMcpServers,
                false,
                false,
                Some(change),
            ))
            .await
            .unwrap();
            let _held = lock.lock().await;
            let admission = rig.list(&rig.ctx).await.err().map(|error| error.code);
            let delivery = reply.result.err().map(|error| error.code);
            let no_read = Some(rig.kernel.deps.mcp_servers.read_counts()) == reads;
            (admission, delivery, no_read)
        };
        let denied = Some(ErrorCode::Unauthorized);
        assert_eq!(result, (denied, denied, true), "{fault:?}");
        if fault == Change::PeerGone {
            assert_eq!(observe(&mut None), PeerClass::Uncertain);
            return;
        }
        let me = u32::MAX - 1;
        for daemon in [DaemonSession::Shares(42), DaemonSession::Leads(me)] {
            sessions.daemon = daemon;
            let class = classify_with_peer(Some(u32::MAX), me, &sessions, &mut rig.ctx.list_peer);
            for presented in [None, Some(proof)] {
                rig.ctx.caller = handshake::caller_of(class, presented, authority);
                let ctx = &rig.ctx;
                assert_eq!(rig.sign_in(ctx).await, ErrorCode::Unauthorized);
                assert!(matches!(ctx.caller, Caller::Unverified { .. }));
                assert!(ctx.list_peer.is_none());
                assert_eq!(rig.list(ctx).await.err().map(|error| error.code), denied);
                assert_eq!(
                    rig.kernel
                        .handle(ctx, call("docs", "search", false))
                        .await
                        .err()
                        .map(|error| error.code),
                    denied
                );
                assert_eq!(Some(rig.kernel.deps.mcp_servers.read_counts()), reads);
                let kernel = &rig.kernel;
                let body = RequestBody::ParkSession { id: rig.id };
                let park = kernel.handle_with_create_id(ctx, body, None, Some(&ctx.caller), None);
                let error = Box::pin(park).await.unwrap_err();
                assert!(error.message.contains("caller floor plan"));
            }
        }
    }

    #[tokio::test]
    async fn call_policy_and_delivery() {
        let rig = Fixture::for_calls().await;
        let kernel = &rig.kernel;
        let ctx = &rig.ctx;
        let before = kernel.deps.supervisor.spawned_total();
        let denied = |server, tool| kernel.handle(ctx, call(server, tool, false));
        for server in ["hidden", "relative", "import", "other", "old", "absent"] {
            assert_eq!(
                denied(server, "search").await.unwrap_err().code,
                ErrorCode::Unauthorized
            );
        }
        assert_eq!(
            denied("docs", "write").await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        assert_eq!(
            denied("http", "search").await.unwrap_err().code,
            ErrorCode::Unsupported
        );
        for server in ["unset", "docs"] {
            let error = denied(server, "search").await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unavailable);
            assert!(!error.message.contains("python3"));
        }
        std::os::unix::fs::symlink("/usr/bin/python3", rig.dir.path().join("python3")).unwrap();
        let duplicate = kernel.deps.credentials.bind_process(
            rig.root.pid,
            rig.root.start_time,
            rig.id,
            PermissionMode::FullAccess,
        );
        assert_eq!(
            denied("docs", "search").await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        drop(duplicate);
        let mut unverified = ctx.clone();
        unverified.list_peer = None;
        let request = call("docs", "search", false);
        assert_eq!(
            kernel
                .handle(&unverified, request.clone())
                .await
                .unwrap_err()
                .code,
            ErrorCode::Unauthorized
        );
        assert_eq!(kernel.deps.supervisor.spawned_total(), before);
        let invoke = |change| {
            queued_reply(
                Arc::clone(kernel),
                ctx.clone(),
                request.clone(),
                false,
                false,
                change,
            )
        };
        let response = Box::pin(invoke(None)).await.unwrap().result.unwrap();
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            json!({"type":"session_mcp_tool_result",
            "data":{"content":[{"type":"text","text":"done"}],"isError":false}})
        );
        let reply = Box::pin(invoke(Some(rig.select(&[])))).await.unwrap();
        assert_eq!(reply.result.unwrap_err().code, ErrorCode::Unauthorized);
        assert_eq!(
            denied("docs", "search").await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        assert_eq!(kernel.deps.supervisor.spawned_total(), before + 2);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn call_rechecks_after_initialize() {
        for change in ["selection", "caller", "other"] {
            check_call_change("initialize", change).await;
        }
    }

    #[tokio::test]
    async fn call_rechecks_before_delivery() {
        for change in ["caller", "other", "disable", "seen"] {
            check_call_change("call", change).await;
        }
    }

    #[tokio::test]
    async fn call_pending_socket() {
        for change in ["caller", "other"] {
            check_call_change("socket", change).await;
        }
    }

    #[tokio::test]
    async fn call_during_session_stop() {
        let rig = Fixture::for_calls().await;
        let kernel = &rig.kernel;
        let service = &kernel.deps.mcp_servers;
        let before = kernel.deps.supervisor.spawned_total();
        std::os::unix::fs::symlink("/usr/bin/python3", rig.dir.path().join("python3")).unwrap();
        let lock = service.lock_for_migration(&"docs".parse().unwrap());
        let held = lock.mutex.lock().await;
        let request = || kernel.handle(&rig.ctx, call("docs", "search", false));
        let mut pending = Box::pin(request());
        loop {
            assert!(futures::poll!(&mut pending).is_pending());
            if service.calls.admit(rig.id).is_err() {
                break;
            }
            tokio::task::yield_now().await;
        }
        let (closing, release) = kernel.sessions.close_started_gate().arm(rig.id);
        let check = async {
            closing.await.unwrap();
            tokio::time::pause();
            let denied = request().await.unwrap_err();
            tokio::time::resume();
            drop(held);
            let start = pending.await.unwrap_err();
            assert_eq!(kernel.deps.supervisor.spawned_total(), before);
            for error in [denied, start] {
                assert_eq!(error.code, ErrorCode::Unauthorized);
                assert_eq!(
                    error.message,
                    "this session cannot call this managed MCP tool"
                );
            }
            release.send(()).unwrap();
        };
        let (stop, ()) = tokio::join!(kernel.sessions.stop(rig.id), check);
        stop.unwrap();
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn call_bounds_the_complete_request() {
        use fleet_harness::managed_mcp::MAX_MANAGED_MCP_LINE;

        let rig = Fixture::for_calls().await;
        let kernel = &rig.kernel;
        let before = kernel.deps.supervisor.spawned_total();
        let reads = kernel.deps.mcp_servers.read_counts();
        std::os::unix::fs::symlink("/usr/bin/python3", rig.dir.path().join("python3")).unwrap();
        let RequestBody::CallSessionMcpTool(mut body) = call("docs", "search", false) else {
            unreachable!()
        };
        body.arguments
            .insert("text".into(), json!("a".repeat(MAX_MANAGED_MCP_LINE - 32)));
        assert!(serde_json::to_vec(&body.arguments).unwrap().len() < MAX_MANAGED_MCP_LINE);
        let request = RequestBody::CallSessionMcpTool(body);
        let error = kernel.handle(&rig.ctx, request).await.unwrap_err();
        assert_eq!(kernel.deps.supervisor.spawned_total(), before);
        assert_eq!(kernel.deps.mcp_servers.read_counts(), reads);
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn call_audits_only_the_admitted_names() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        let reads = rig.kernel.deps.mcp_servers.read_counts().2;
        let output = rig.dir.path().join("audit.jsonl");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&output).unwrap())
            .json()
            .finish();
        crate::test_tempdir::keep_log_lines();
        let capture = tracing::subscriber::set_default(subscriber);
        let request = serde_json::from_value(json!({"method":"call_session_mcp_tool","params":{
            "server":"docs","tool":"search","arguments":{"query":"argument-marker"}
        }}))
        .unwrap();
        let error = rig.kernel.handle(&rig.ctx, request).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Unavailable);
        assert_eq!(rig.kernel.deps.mcp_servers.read_counts().2, reads + 1);
        drop(capture);
        let log = std::fs::read_to_string(output).unwrap();
        let mut lines = log.lines().filter(|line| line.contains("fleet::audit"));
        let line = lines.next().unwrap();
        assert!(lines.next().is_none());
        assert!(!line.contains("argument-marker") && !line.contains("query"));
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(
            event["fields"],
            json!({
                "message":"allowed: managed MCP tool call", "method":"call_session_mcp_tool",
                "session":rig.id.to_string(), "server":"docs", "tool":"search"
            })
        );
        rig.kernel.shutdown().await;
    }

    #[tokio::test]
    async fn call_start_policy() {
        use crate::mcp_servers::stdio::START_ATTEMPT;
        use std::sync::atomic::{AtomicUsize, Ordering};

        for busy in [false, true] {
            let rig = Fixture::for_calls().await;
            std::os::unix::fs::symlink("/usr/bin/python3", rig.dir.path().join("python3")).unwrap();
            let kernel = Arc::clone(&rig.kernel);
            let before = kernel.deps.supervisor.spawned_total();
            let attempts = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&attempts);
            let probe = move || {
                if count.fetch_add(1, Ordering::Relaxed) == 0 && busy {
                    return Err(std::io::ErrorKind::ExecutableFileBusy.into());
                }
                if busy {
                    kernel.sessions.invalidate_mcp_list(rig.id);
                } else {
                    kernel
                        .deps
                        .credentials
                        .lower_floor(rig.root, PermissionMode::Ask);
                }
                Ok(())
            };
            let request = rig.kernel.handle(&rig.ctx, call("docs", "search", false));
            let result = START_ATTEMPT.scope(Box::new(probe), request).await;
            assert_eq!(rig.kernel.deps.supervisor.spawned_total(), before);
            assert_eq!(attempts.load(Ordering::Relaxed), 1 + usize::from(busy));
            assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
            rig.kernel.shutdown().await;
        }
    }

    #[tokio::test]
    async fn call_pending_stdin() {
        use crate::mcp_servers::stdio::STDIN_POLL;
        use tokio::sync::oneshot;

        let rig = Fixture::for_calls().await;
        let dir = rig.dir.path();
        std::os::unix::fs::symlink("/usr/bin/python3", dir.join("python3")).unwrap();
        let (attempt, attempted) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let probe = async move {
            attempt.send(()).unwrap();
            released.await.unwrap();
        };
        let request = rig.kernel.handle(&rig.ctx, call("docs", "search", false));
        let mut held =
            Box::pin(STDIN_POLL.scope(std::cell::RefCell::new(Box::pin(probe)), request));
        tokio::select! {
            ready = attempted => ready.unwrap(),
            _ = &mut held => panic!("call ended before the first write poll"),
        }
        rig.select(&[]).await.unwrap();
        release.send(()).unwrap();
        let result = held.await;
        assert_eq!(rig.kernel.deps.supervisor.live_count(), 0);
        assert!(!dir.join("called").exists());
        assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
        rig.kernel.shutdown().await;
    }

    fn lower_other(kernel: &Kernel, pid: u32) {
        let credentials = &kernel.deps.credentials;
        let other = ProcessIdentity {
            pid,
            start_time: fleet_proc::process_start_time(pid).unwrap(),
        };
        let _binding =
            credentials.register_process(other, SessionId::new(), PermissionMode::FullAccess);
        let epoch = credentials.authority_generation();
        credentials.lower_floor(other, PermissionMode::Ask);
        assert!(!credentials.authority_settled(epoch));
    }

    async fn check_call_change(phase: &str, change: &str) {
        use fleet_core::plugins::PluginSource;
        let rig = Fixture::for_calls().await;
        let dir = rig.dir.path();
        std::os::unix::fs::symlink("/usr/bin/python3", dir.join("python3")).unwrap();
        if phase == "initialize" {
            std::fs::write(dir.join("hold-init"), []).unwrap();
        }
        let kernel = &rig.kernel;
        let supervisor = &kernel.deps.supervisor;
        let credentials = &kernel.deps.credentials;
        if matches!(change, "seen" | "disable") {
            let path = dir.join("notes");
            let manifest = path.join(".claude-plugin");
            std::fs::create_dir_all(&manifest).unwrap();
            std::fs::write(manifest.join("plugin.json"), r#"{"name":"notes"}"#).unwrap();
            std::fs::write(path.join("fleet-extension.toml"), "api='0.1'\ngrants=[]").unwrap();
            std::fs::write(path.join("extension.wasm"), b"\0asm\x0d\0\x01\0").unwrap();
            let source = PluginSource::Path { path, root: None };
            let digest = kernel.deps.plugins.add(source).await.unwrap().0.root;
            let patch = serde_json::from_value(json!({"enable":["notes"], "extensions":[{
                "op":"enable", "id":"notes", "digest":digest, "mode":"declared", "grants":[]
            }]}))
            .unwrap();
            let enable = SelectionChange::Patch(patch);
            let sessions = &kernel.sessions;
            sessions.change_plugins(rig.id, enable).await.unwrap();
        }
        let apply = || async {
            match change {
                "seen" | "disable" => {
                    let mut person = RequestCtx::internal();
                    person.caller = Caller::Person;
                    let list = RequestBody::ListExtensionApprovals { after: None };
                    let reply = kernel.handle(&person, list).await?;
                    let ResponseBody::ExtensionApprovals(mut page) = reply else {
                        panic!()
                    };
                    let key = page.rows.remove(0).key;
                    let action = serde_json::from_value(json!(change)).unwrap();
                    let edit = RequestBody::EditExtensionApproval { key, action };
                    kernel.handle(&person, edit).await?;
                }
                "selection" => rig.select(&[]).await?,
                "caller" => credentials.lower_floor(rig.root, PermissionMode::Ask),
                "other" => {
                    let mut child = supervisor
                        .spawn(fleet_proc::SpawnSpec::new("/bin/cat"))
                        .unwrap();
                    lower_other(kernel, child.pid());
                    drop(child.take_stdin());
                    child.wait().await.unwrap();
                }
                _ => unreachable!(),
            }
            Ok(())
        };
        let reply = queued_reply(
            Arc::clone(kernel),
            rig.ctx.clone(),
            call("docs", "search", phase == "call"),
            false,
            false,
            (phase == "socket").then(apply),
        );
        let update = async {
            if phase == "socket" {
                return;
            }
            while !dir.join("ready").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            apply().await.unwrap();
            std::fs::write(dir.join("resume"), []).unwrap();
        };
        let (reply, ()) = tokio::time::timeout(
            Duration::from_secs(30),
            futures::future::join(Box::pin(reply), Box::pin(update)),
        )
        .await
        .unwrap();
        let result = reply.unwrap().result;
        assert_eq!(supervisor.live_count(), 0);
        assert_eq!(
            dir.join("called").exists(),
            phase != "initialize" || change == "other"
        );
        if matches!(change, "other" | "seen") {
            assert!(matches!(result, Ok(ResponseBody::SessionMcpToolResult(_))));
        } else {
            assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
        }
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn call_limits_and_cleanup() {
        for stop in ["cancel", "server", "kernel", "deadline"] {
            let rig = Fixture::for_calls().await;
            let kernel = &rig.kernel;
            let ctx = &rig.ctx;
            std::os::unix::fs::symlink("/usr/bin/python3", rig.dir.path().join("python3")).unwrap();
            let ready = rig.dir.path().join("ready");
            let supervisor = &kernel.deps.supervisor;
            let before = supervisor.live_count();
            let body = call("docs", "search", true);
            let server_stop = CancellationToken::new();
            let mut guard = kernel.local_read_guard(ctx, &body, &server_stop);
            let work = kernel.handle_with_create_id(ctx, body.clone(), None, None, guard.as_mut());
            let trigger = async {
                while !ready.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert!(kernel.deps.plugins.selection_lock().try_lock().is_ok());
                let error = kernel.handle(ctx, body).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::ResourceExhausted);
                assert_eq!(supervisor.live_count(), before + 1);
                match stop {
                    "server" => server_stop.cancel(),
                    "kernel" => kernel.shutdown().await,
                    "deadline" => {
                        tokio::time::pause();
                        tokio::time::advance(Duration::from_secs(60)).await;
                        tokio::time::resume();
                    }
                    _ => ctx.cancel.cancel(),
                }
                if stop == "kernel" {
                    assert_eq!(supervisor.live_count(), 0);
                }
            };
            let (result, ()) = tokio::time::timeout(
                Duration::from_secs(75),
                futures::future::join(Box::pin(work), Box::pin(trigger)),
            )
            .await
            .unwrap();
            let message = match stop {
                "cancel" => "managed MCP call cancelled",
                "deadline" => "managed MCP call deadline exceeded",
                _ => "daemon is shutting down",
            };
            assert_eq!(result.unwrap_err().message, message);
            assert_eq!(supervisor.live_count(), before);
            if stop != "kernel" {
                kernel.shutdown().await;
            }
        }
    }

    #[tokio::test]
    async fn active_duplicate_binding() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        let credentials = &rig.kernel.deps.credentials;
        assert!(rig.list(&rig.ctx).await.is_ok());
        let duplicate = credentials.bind_process(
            rig.root.pid,
            rig.root.start_time,
            rig.id,
            PermissionMode::FullAccess,
        );
        assert_eq!(credentials.served_ever(rig.root), [rig.id]);
        let reads = rig.kernel.deps.mcp_servers.read_counts();
        let refusal = rig.list(&rig.ctx).await;
        assert_eq!(refusal.unwrap_err().code, ErrorCode::Unauthorized);
        assert_eq!(rig.kernel.deps.mcp_servers.read_counts(), reads);
        drop(duplicate);
        assert!(rig.list(&rig.ctx).await.is_ok());
        assert!(rig.kernel.deps.mcp_servers.read_counts().0 > reads.0);
        rig.kernel.shutdown().await;
    }

    async fn pending_list(trigger: &str, expected: ErrorCode, pending: bool) {
        let mut rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        if trigger == "refusal" {
            rig.ctx.list_peer = None;
        }
        let credentials = &rig.kernel.deps.credentials;
        let mut replacement = None;
        let change = async {
            for event in trigger.split('+') {
                match event {
                    "kind" => rig.kernel.sessions.change_list_kind(rig.id),
                    "floor" => credentials.lower_floor(rig.root, PermissionMode::Ask),
                    "generation" => replacement = Some(credentials.issue(rig.id).1),
                    "root" => drop(credentials.bind_process(
                        rig.root.pid,
                        rig.root.start_time,
                        SessionId::new(),
                        PermissionMode::FullAccess,
                    )),
                    "deadline" => tokio::time::advance(Duration::from_secs(5)).await,
                    "shutdown" => rig.kernel.deps.shutdown.cancel(),
                    "cancel" => rig.ctx.cancel.cancel(),
                    _ => unreachable!(),
                }
            }
            Ok(())
        };
        let reply = Box::pin(queued_reply(
            Arc::clone(&rig.kernel),
            rig.ctx.clone(),
            RequestBody::ListSessionMcpServers,
            trigger.contains("shutdown"),
            expected != ErrorCode::Unauthorized,
            pending.then_some(change),
        ))
        .await;
        drop(replacement);
        if pending && expected != ErrorCode::Unauthorized {
            if trigger.contains("deadline") {
                rig.ctx.meta.deadline_ms = Some(0);
            }
            let admission = rig.list(&rig.ctx).await.unwrap_err();
            assert_eq!(admission.code, expected, "{trigger}");
            let delivery = reply.as_ref().unwrap().result.as_ref().unwrap_err();
            assert_eq!(delivery.message, admission.message, "{trigger}");
        }
        rig.kernel.shutdown().await;
        let reply = reply.unwrap_or_else(|error| panic!("{trigger}: {error}"));
        let error = reply.result.unwrap_err();
        assert_eq!(error.code, expected, "{trigger}");
        if expected == ErrorCode::Unauthorized {
            let refusal = "this session cannot list managed MCP servers";
            assert_eq!(error.message, refusal, "{trigger}");
        } else if trigger.contains("shutdown") {
            assert_eq!(error.message, "daemon is shutting down");
        }
    }

    #[tokio::test]
    async fn delivery_authority() {
        for gate in ["kind", "floor", "generation", "root", "refusal"] {
            pending_list(gate, ErrorCode::Unauthorized, gate != "refusal").await;
        }
    }

    #[tokio::test]
    async fn pending_deadline() {
        pending_list("deadline", ErrorCode::Timeout, true).await;
    }

    #[tokio::test]
    async fn pending_shutdown() {
        pending_list("shutdown", ErrorCode::Unavailable, true).await;
    }

    #[tokio::test]
    async fn pending_cancel() {
        pending_list("cancel", ErrorCode::Unavailable, true).await;
    }

    #[tokio::test]
    async fn pending_stop_precedence() {
        for trigger in [
            "cancel+deadline",
            "shutdown+deadline",
            "shutdown+cancel",
            "shutdown+cancel+deadline",
        ] {
            pending_list(trigger, ErrorCode::Unavailable, true).await;
        }
    }

    #[tokio::test]
    async fn writable_queue() {
        pending_list("deadline", ErrorCode::Timeout, false).await;
        pending_list("shutdown", ErrorCode::Unavailable, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn selected_metadata() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        let spawned = rig.kernel.deps.supervisor.spawned_total();
        let service = &rig.kernel.deps.mcp_servers;
        let (_, vault, refs) = service.read_counts();
        assert!(refs > 0);
        let expected = json!({"servers":[
            {"name":"docs","readiness":"configured"}, {"name":"unset","readiness":"needs_value"}
        ]});
        let reply = Box::pin(queued_reply(
            Arc::clone(&rig.kernel),
            rig.ctx.clone(),
            RequestBody::ListSessionMcpServers,
            false,
            false,
            None::<std::future::Ready<ServiceResult<()>>>,
        ))
        .await
        .unwrap();
        let ResponseBody::SessionMcpServers(list) = reply.result.unwrap() else {
            panic!("expected managed server metadata")
        };
        assert_eq!(serde_json::to_value(list).unwrap(), expected);
        assert_eq!(rig.list(&rig.ctx).await.unwrap(), expected);
        assert_eq!(service.read_counts().1, vault);
        assert_eq!(service.read_counts().2, refs);
        assert_eq!(rig.kernel.deps.supervisor.spawned_total(), spawned);
        rig.select(&[]).await.unwrap();
        let before = service.read_counts();
        assert_eq!(rig.list(&rig.ctx).await.unwrap(), json!({"servers":[]}));
        assert_eq!(service.read_counts(), before);
        rig.select(&["other", "docs", "old"]).await.unwrap();
        let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
        let bump = "UPDATE mcp_servers SET revision = 2 WHERE name = ?";
        assert_eq!(db.execute(bump, ["old"]).unwrap(), 1);
        let entry = service.get(&"docs".parse().unwrap()).await.unwrap();
        service
            .put(entry.config, Some(entry.revision))
            .await
            .unwrap();
        assert_eq!(rig.list(&rig.ctx).await.unwrap(), json!({"servers":[]}));
        for sql in [
            "UPDATE mcp_servers SET revision = 0 WHERE name = ?",
            "DELETE FROM mcp_servers WHERE name = ?",
        ] {
            assert_eq!(db.execute(sql, ["docs"]).unwrap(), 1);
            let error = rig.list(&rig.ctx).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unavailable);
            assert_eq!(error.message, "managed MCP catalog unavailable");
        }
        drop(db);
        rig.kernel.shutdown().await;
    }

    fn github_view(number: i32) -> RequestBody {
        RequestBody::GithubPrView {
            repo: "acme/widgets".into(),
            number,
            fields: vec!["title".into()],
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn github_read_pending_first_write() {
        for number in [99, 100] {
            check_pending_github_reply(number).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hosted_inheritance_keeps_independent_github_read() {
        use crate::github::tests::inflight::SlowGithub;
        let stub = SlowGithub::start().await.unwrap();
        let mode = PermissionMode::FullAccess;
        let open =
            || Fixture::open_with(HarnessKind::Claude, mode, false, false, Some(stub.config()));
        let rig = open().await;
        let (child, mut process) = github_delegate(&rig, mode).await;
        let remote = rig.kernel.remote_control();
        let mark = async {
            // As a hosted send does.
            let _lock = remote.root_lock(rig.id).await;
            remote.mark_external_root(rig.id).await.map_err(Into::into)
        };
        stub.allow_view();
        let kernel = rig.kernel.clone();
        let reply = queued_reply(kernel, child, github_view(99), false, false, Some(mark));
        let result = Box::pin(reply).await.unwrap().result;
        let refusal = fleet_core::pull_request::EXTERNAL_ROOT_GITHUB_REFUSAL;
        assert_eq!(result.unwrap_err().message, refusal);
        let other = open().await;
        let (peer, mut control) = github_delegate(&other, mode).await;
        stub.allow_view();
        let view = other.kernel.handle(&peer, github_view(99)).await;
        assert!(matches!(view, Ok(ResponseBody::GithubRead(_))));
        other.kernel.shutdown().await;
        rig.kernel.shutdown().await;
        control.wait().await.unwrap();
        process.wait().await.unwrap();
    }

    #[tokio::test]
    async fn github_mark_recheck_obeys_stops_and_store_failure() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, false).await;
        let kernel = &rig.kernel;
        let ctx = &rig.ctx;
        let body = github_view(99);
        let mut guard = kernel.local_read_guard(ctx, &body, &ctx.cancel).unwrap();
        let read = kernel.handle_with_create_id(ctx, body, None, None, Some(&mut guard));
        let _ = read.await;
        assert!(guard.github_admitted());
        let lock = kernel.remote_control().root_lock(rig.id).await;
        let mut read = Box::pin(kernel.recheck_local_read(ctx, &mut guard));
        assert!(futures::poll!(&mut read).is_pending());
        ctx.cancel.cancel();
        let done = tokio::time::timeout(Duration::from_secs(5), read).await;
        assert_eq!(done.unwrap().unwrap_err().message, "GitHub read cancelled");
        drop(lock);
        let db = rusqlite::Connection::open(&kernel.deps.paths.db).unwrap();
        let key = fleet_store::kv::external_root_key(rig.id);
        let corrupt = async {
            db.execute("INSERT INTO kv VALUES (?1,'invalid')", [key])
                .unwrap();
        };
        let result = github_session_read_fixture(kernel, rig.id, corrupt).await;
        assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
        kernel.shutdown().await;
    }

    async fn check_pending_github_reply(number: i32) {
        use crate::github::tests::inflight::SlowGithub;

        let stub = SlowGithub::start().await.unwrap();
        let rig = Fixture::open_with(
            HarnessKind::Claude,
            PermissionMode::FullAccess,
            false,
            false,
            Some(stub.config()),
        )
        .await;
        let kernel = &rig.kernel;
        stub.allow_view();
        let reply = Box::pin(queued_reply(
            Arc::clone(kernel),
            rig.ctx.clone(),
            github_view(number),
            false,
            false,
            Some(lower_parent(&rig)),
        ))
        .await
        .unwrap();
        assert_eq!(reply.result.unwrap_err().code, ErrorCode::Unauthorized);
        kernel.shutdown().await;
    }

    async fn lower_parent(rig: &Fixture) -> ServiceResult<()> {
        use fleet_core::Change;

        let row = rig
            .kernel
            .sessions
            .update_settings(
                rig.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Ask),
                None,
            )
            .await?;
        assert_eq!(row.permission_mode, PermissionMode::Ask);
        Ok(())
    }

    async fn github_delegate(
        rig: &Fixture,
        mode: PermissionMode,
    ) -> (RequestCtx, tokio::process::Child) {
        let process = tokio::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let pid = process.id().unwrap();
        let root = ProcessIdentity {
            pid,
            start_time: fleet_proc::process_start_time(pid).unwrap(),
        };
        *rig.driver.next_pid.lock() = Some(pid);
        let sessions = &rig.kernel.sessions;
        let request = serde_json::from_value(json!({
            "harness":{"kind":"claude"}, "cwd":rig.dir.path(), "permission_mode":mode, "no_endpoint":true
        })).unwrap();
        let child = sessions
            .create_child(&RequestCtx::internal(), rig.id, request)
            .await
            .unwrap();
        assert_eq!(child.parent, Some(rig.id));
        assert_eq!(child.permission_mode, mode);
        assert_eq!(sessions.harness_identities(child.id).identities, [root]);
        let ctx = RequestCtx {
            caller: Caller::Session(SessionCaller {
                session: Some(child.id),
                harness: Some(root),
                evidence: Evidence::Both,
            }),
            tool_credential_generation: sessions.run_tool_generation(child.id),
            list_peer: Some(crate::server::ListPeer(root, std::process::id())),
            ..rig.ctx.clone()
        };
        assert!(ctx.tool_credential_generation.is_some());
        let authority = rig.kernel.reach.authority(&ctx.caller).await;
        assert_eq!(authority.tree, [child.id]);
        assert_eq!(authority.floor, Some(mode));
        (ctx, process)
    }

    #[tokio::test]
    async fn send_from_old_connection_after_pooled_reopen_and_exit() {
        use fleet_protocol::request::{SendOptions, SendTurnIfBusy, StopScope, TurnInput};
        use fleet_protocol::response::TurnReplay;

        Box::pin(tokio::time::timeout(Duration::from_secs(30), async {
            let mode = PermissionMode::FullAccess;
            let rig = Fixture::open(HarnessKind::Claude, mode, false).await;
            let (old, mut process) = github_delegate(&rig, mode).await;
            let (other, mut peer) = github_delegate(&rig, mode).await;
            let sessions = &rig.kernel.sessions;
            let sender = *old.caller.session().unwrap();
            let root = sessions.harness_identities(sender).identities[0];
            let pool = rig.kernel.deps.credentials.bind_process(root.pid, root.start_time, rig.id, mode);
            let send = async |caller: &RequestCtx, key: Option<&str>, text: &str| {
                let ctx = RequestCtx { meta: key.map(RequestMeta::idempotent).unwrap_or_default(),
                    replayed_turn_replies: true, ..caller.clone() };
                let request = RequestBody::SendTurn { session: rig.id, input: TurnInput::text(text),
                    options: SendOptions::default(), if_busy: SendTurnIfBusy::default(), source_label: None };
                let result = Box::pin(rig.kernel.handle(&ctx, request)).await;
                while sessions.activity(rig.id) != crate::sessions::Activity::Free {
                    tokio::task::yield_now().await;
                }
                result
            };
            let own = Some("own");
            let ResponseBody::TurnStarted { turn } = send(&old, own, "same").await.unwrap() else { panic!() };
            for (gone, foreign) in [(false, Some("peer")), (true, Some("peer2"))] {
                let witness = send(&other, foreign, "peer text").await.unwrap();
                assert!(matches!(witness, ResponseBody::TurnStarted { .. }));
                sessions.park(sender).await.unwrap();
                if gone { process.wait().await.unwrap(); } else { *rig.driver.next_pid.lock() = Some(root.pid); }
                sessions.resume(&RequestCtx::internal(), sender, StopScope::Session).await.unwrap();
                assert_ne!(sessions.run_tool_generation(sender).unwrap(), old.tool_credential_generation.unwrap());
                assert_eq!(sessions.harness_identities(sender).identities, [if gone { rig.root } else { root }]);
                let plain = send(&old, None, "same").await;
                let retry = send(&old, own, "same").await;
                let changed = send(&old, own, "different").await;
                let separate = send(&old, foreign, "my text").await;
                if gone {
                    let denied = plain.unwrap_err();
                    assert_eq!(denied.code, ErrorCode::Unauthorized);
                    for result in [retry, changed, separate] { assert_eq!(result.unwrap_err(), denied); }
                } else {
                    assert!(matches!(plain.unwrap(), ResponseBody::TurnStarted { turn: fresh } if fresh != turn));
                    assert!(matches!(retry.unwrap(), ResponseBody::TurnReplayed { turn: first, state: TurnReplay::Ended { .. } } if first == turn));
                    assert!(changed.unwrap_err().message.contains("operation_mismatch"));
                    let answer = separate.unwrap();
                    assert!(matches!(answer, ResponseBody::TurnStarted { .. }));
                    assert_ne!(answer, witness);
                }
            }
            drop(pool);
            peer.wait().await.unwrap();
            rig.kernel.shutdown().await;
        })).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn github_read_lower_mode_delegate() {
        use crate::github::tests::inflight::SlowGithub;
        use fleet_protocol::response::GithubRead;

        let stub = SlowGithub::start().await.unwrap();
        let rig = Fixture::open_with(
            HarnessKind::Claude,
            PermissionMode::FullAccess,
            false,
            false,
            Some(stub.config()),
        )
        .await;
        let (ask, mut ask_process) = github_delegate(&rig, PermissionMode::Ask).await;
        let (full, mut full_process) = github_delegate(&rig, PermissionMode::FullAccess).await;
        stub.allow_view();
        let denied = rig.kernel.handle(&ask, github_view(99)).await;
        stub.allow_view();
        let reply = Box::pin(queued_reply(
            Arc::clone(&rig.kernel),
            full,
            github_view(99),
            false,
            false,
            Some(lower_parent(&rig)),
        ))
        .await
        .unwrap();
        rig.kernel.shutdown().await;
        ask_process.wait().await.unwrap();
        full_process.wait().await.unwrap();
        assert!(matches!(reply.result.unwrap(), ResponseBody::GithubRead(
            GithubRead::View { fields, .. }) if fields["title"] == "Live view"));
        assert_eq!(denied.unwrap_err().code, ErrorCode::Unauthorized);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn github_read_caller_and_slack() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, false).await;
        let read = async |ctx: &RequestCtx| {
            rig.kernel
                .handle(ctx, github_view(99))
                .await
                .unwrap_err()
                .code
        };
        let mut ctx = rig.ctx.clone();
        assert_eq!(read(&ctx).await, ErrorCode::Unavailable);
        ctx.caller = Caller::Person;
        assert_eq!(read(&ctx).await, ErrorCode::Unavailable);
        for caller in [
            Caller::Internal,
            Caller::Remote(RemoteCaller { controller: None }),
            Caller::Unverified {
                conflicting_session_evidence: false,
            },
            Caller::Unverified {
                conflicting_session_evidence: true,
            },
            Caller::Session(SessionCaller {
                session: Some(rig.id),
                harness: Some(rig.root),
                evidence: Evidence::Tree,
            }),
            Caller::Session(SessionCaller {
                session: Some(rig.id),
                harness: None,
                evidence: Evidence::Credential,
            }),
        ] {
            ctx.caller = caller;
            assert_eq!(read(&ctx).await, ErrorCode::Unauthorized);
        }
        ctx = rig.ctx.clone();
        ctx.tool_credential_generation = None;
        assert_eq!(read(&ctx).await, ErrorCode::Unauthorized);
        ctx.tool_credential_generation = rig
            .ctx
            .tool_credential_generation
            .map(|generation| generation + 1);
        assert_eq!(read(&ctx).await, ErrorCode::Unauthorized);
        ctx = rig.ctx.clone();
        ctx.list_peer = None;
        assert_eq!(read(&ctx).await, ErrorCode::Unauthorized);
        let remote = rig.kernel.remote_control();
        remote.mark_external_root(rig.id).await.unwrap();
        assert_eq!(read(&rig.ctx).await, ErrorCode::Unauthorized);
        let key = format!("remote.external-root/{}", rig.id);
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::DeleteKv(key))
            .await
            .unwrap();
        remote.mark_external_root(SessionId::new()).await.unwrap();
        assert_eq!(read(&rig.ctx).await, ErrorCode::Unavailable);
        rig.kernel
            .deps
            .credentials
            .lower_floor(rig.root, PermissionMode::Ask);
        assert_eq!(read(&rig.ctx).await, ErrorCode::Unauthorized);
        rig.kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn caller_and_policy() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, false).await;
        let before = rig.kernel.deps.mcp_servers.read_counts();
        assert_eq!(rig.list(&rig.ctx).await.unwrap(), json!({"servers":[]}));
        assert_eq!(rig.kernel.deps.mcp_servers.read_counts(), before);
        let session = |evidence, session| {
            Caller::Session(SessionCaller {
                session,
                harness: Some(rig.root),
                evidence,
            })
        };
        for caller in [
            Caller::Internal,
            Caller::Person,
            Caller::Remote(RemoteCaller { controller: None }),
            Caller::Unverified {
                conflicting_session_evidence: true,
            },
            session(Evidence::Tree, Some(rig.id)),
            session(Evidence::Credential, Some(rig.id)),
            session(Evidence::Both, None),
        ] {
            let ctx = RequestCtx {
                caller,
                ..rig.ctx.clone()
            };
            assert_eq!(
                rig.list(&ctx).await.unwrap_err().code,
                ErrorCode::Unauthorized
            );
        }
        let mut ctx = rig.ctx.clone();
        ctx.caller = session(Evidence::Tree, Some(rig.id));
        assert_eq!(rig.sign_in(&ctx).await, ErrorCode::NotFound);
        ctx.caller = session(Evidence::Tree, None);
        assert_eq!(rig.sign_in(&ctx).await, ErrorCode::Unauthorized);
        ctx.caller = Caller::Session(SessionCaller {
            session: Some(rig.id),
            harness: None,
            evidence: Evidence::Credential,
        });
        assert_eq!(rig.sign_in(&ctx).await, ErrorCode::Unauthorized);
        let mut ctx = rig.ctx.clone();
        ctx.tool_credential_generation = None;
        assert_eq!(
            rig.list(&ctx).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        ctx.tool_credential_generation = rig
            .ctx
            .tool_credential_generation
            .map(|generation| generation + 1);
        assert_eq!(
            rig.list(&ctx).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        rig.kernel
            .deps
            .credentials
            .lower_floor(rig.root, PermissionMode::Ask);
        assert_eq!(
            rig.list(&rig.ctx).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        rig.kernel.shutdown().await;
        for (kind, mode) in [
            (HarnessKind::Fake, PermissionMode::FullAccess),
            (HarnessKind::Claude, PermissionMode::Ask),
        ] {
            let denied = Fixture::open(kind, mode, true).await;
            assert_eq!(
                denied.list(&denied.ctx).await.unwrap_err().code,
                ErrorCode::Unauthorized
            );
            assert_eq!(
                denied
                    .kernel
                    .handle(&denied.ctx, call("docs", "search", false))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::Unauthorized
            );
            denied.kernel.shutdown().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dedicated_caller() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        let other = rig.kernel.deps.credentials.bind_process(
            rig.root.pid,
            rig.root.start_time,
            SessionId::new(),
            PermissionMode::FullAccess,
        );
        assert_eq!(
            rig.list(&rig.ctx).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        drop(other);
        assert_eq!(
            rig.list(&rig.ctx).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        rig.kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn revocation() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        for case in ["cancel", "disable", "edit", "park"] {
            let ctx = RequestCtx {
                cancel: rig.ctx.cancel.child_token(),
                ..rig.ctx.clone()
            };
            let change = async {
                match case {
                    "cancel" => {
                        ctx.cancel.cancel();
                        Ok(())
                    }
                    "disable" => rig.select(&["unset"]).await,
                    "edit" => {
                        let service = &rig.kernel.deps.mcp_servers;
                        let entry = service.get(&"unset".parse().unwrap()).await?;
                        service
                            .put(entry.config, Some(entry.revision))
                            .await
                            .map(drop)
                    }
                    _ => rig.kernel.sessions.park(rig.id).await.map(drop),
                }
            };
            let reply = Box::pin(queued_reply(
                Arc::clone(&rig.kernel),
                ctx.clone(),
                RequestBody::ListSessionMcpServers,
                case == "park",
                false,
                Some(change),
            ))
            .await
            .unwrap();
            let expected = if case == "cancel" {
                ErrorCode::Unavailable
            } else {
                ErrorCode::Unauthorized
            };
            assert_eq!(reply.result.unwrap_err().code, expected);
        }
        assert_eq!(
            rig.list(&rig.ctx).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        rig.kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deadlines() {
        let rig = Fixture::open(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        let lock = rig.kernel.deps.plugins.selection_lock();
        let held = lock.lock().await;
        let mut ctx = rig.ctx.clone();
        ctx.meta.deadline_ms = Some(1);
        assert_eq!(rig.list(&ctx).await.unwrap_err().code, ErrorCode::Timeout);
        ctx.meta.deadline_ms = None;
        ctx.cancel.cancel();
        assert_eq!(
            rig.list(&ctx).await.unwrap_err().code,
            ErrorCode::Unavailable
        );
        drop(held);
        rig.kernel.shutdown().await;
    }
}

#[cfg(test)]
mod earlier_run_limit_tests {
    use fleet_protocol::{ErrorCode, ProtoError, ResponseBody};

    use super::{earlier_run_limit_hint, explain_earlier_run_limit};

    /// A refused caller that the earlier-run limit placed is told the cause
    /// and the recovery steps, in order, with this fleetd's pid and its
    /// resolved home (so the restart uses it); no other reply changes.
    #[test]
    fn a_limited_callers_refusal_names_the_cause_and_the_recovery() {
        let hint = earlier_run_limit_hint(4321, "/srv/fleet-b");
        let refused = || {
            Err(ProtoError::new(
                ErrorCode::Unauthorized,
                "only the person can do it.",
            ))
        };
        let Err(told) = explain_earlier_run_limit(refused(), Some(&hint)) else {
            panic!("still refused");
        };
        assert!(told.message.starts_with("only the person can do it. "));
        let steps = [
            "processes left by an earlier fleetd run",
            "(1) for each `still running` row, check that `ps -o lstart=,command= -p",
            "never stop a row that cannot be confirmed",
            "(2) send SIGTERM once to fleetd's own pid: `kill -TERM 4321`",
            "(3) wait until that fleetd process has exited (`ps -p 4321` lists nothing)",
            "(4) only then remove /srv/fleet-b/run/children.json",
            "does not prove that the leftovers are gone",
            "(5) run `fleet --home /srv/fleet-b daemon start`",
            "An agent reports the leftovers to its person or lead and stops nothing",
            "fleet never signals a saved process id",
            "the app connects again by itself. Then repeat what was refused",
        ];
        let mut at = 0;
        for step in steps {
            let found = told.message[at..]
                .find(step)
                .unwrap_or_else(|| panic!("{step} (in order): {}", told.message));
            at += found + step.len();
        }
        assert!(hint.len() < 2048);
        // Not limited, or not a refusal: unchanged.
        let plain = explain_earlier_run_limit(refused(), None).unwrap_err();
        assert_eq!(plain.message, "only the person can do it.");
        let other = explain_earlier_run_limit(
            Err(ProtoError::new(ErrorCode::NotFound, "no such session")),
            Some(&hint),
        )
        .unwrap_err();
        assert_eq!(other.message, "no such session");
        assert!(matches!(
            explain_earlier_run_limit(Ok(ResponseBody::Pong), Some(&hint)),
            Ok(ResponseBody::Pong)
        ));
    }
}

#[cfg(test)]
#[cfg(unix)]
mod end_of_limit_tests {
    use fleet_client::{Client, ConnectOptions, DisconnectReason::Goodbye, Paths};
    use fleet_protocol::CallerKind;

    use super::*;
    use crate::server::{EXTENSION_TEST_PID, Server, ServerOptions};

    /// A client as the test runner, or as the process that the caller's scope
    /// names. `then` runs after fleetd looked at the limit for it.
    async fn connect(server: &Server, options: &ConnectOptions, then: impl FnOnce()) -> Client {
        let shared = &server.inner.shared;
        let paths = Paths::new(&shared.kernel.deps.paths.home);
        let serving = async {
            let (stream, _) = server.inner.listener.accept().await.unwrap();
            let guard = ConnGuard::new(&shared.metrics);
            let runner = || fleet_proc::parent_pid(std::process::id());
            let peer = EXTENSION_TEST_PID.try_with(|pid| *pid);
            let peer = peer.unwrap_or_else(|_| runner());
            let conn = serve(Arc::clone(shared), stream, 1, guard);
            let mut conn = Box::pin(EXTENSION_TEST_PID.scope(peer, conn));
            assert!(futures::poll!(&mut conn).is_pending());
            then();
            tokio::spawn(conn);
        };
        let (client, ()) = tokio::join!(Client::connect_with(&paths, options), serving);
        client.unwrap()
    }

    async fn placed(client: &Client) -> CallerKind {
        client.daemon_status().await.unwrap().caller.unwrap().kind
    }

    async fn assert_told_to_reconnect(client: &Client) {
        let end = tokio::time::timeout(Duration::from_secs(30), client.closed()).await;
        assert_eq!(end.unwrap(), Goodbye(GoodbyeReason::Reconnect));
    }

    #[tokio::test]
    async fn the_end_of_the_limit_ends_only_what_it_alone_held_back() {
        let dir = crate::test_tempdir::tempdir().unwrap();
        let (config, drivers) = (crate::DaemonConfig::default(), crate::DriverRegistry::new());
        let (home, children) = (crate::Paths::new(dir.path()), fleet_proc::Supervisor::new());
        let kernel = crate::test_support::open(home, config, drivers, children).await;
        let server = Server::bind(kernel.unwrap(), ServerOptions::default()).await;
        let mut server = server.unwrap();
        // fleetd shares the session of process 1, and the test runner is outside. In a container
        // the runner can be in that session: then fleetd leads one with no process in it.
        let own = fleet_proc::session_id(std::process::id());
        let init = fleet_proc::session_id(1).filter(|id| own != Some(*id));
        let shared = Arc::get_mut(&mut server.inner.shared).unwrap();
        shared.sessions.daemon = init.map_or(DaemonSession::Leads(u32::MAX), DaemonSession::Shares);
        let kernel = Arc::clone(&shared.kernel);
        let gone = fleet_proc::SweepReport::default();
        let mut found = gone.clone();
        found.registry_problem = Some("damaged".into());
        let mut person = ConnectOptions::new(ClientKind::Gui, "limit-test");
        person.session_credential = None;
        let (mut bridge, mut agent) = (person.clone(), person.clone());
        bridge.client.kind = ClientKind::McpHttp;
        let (key, _guard) = kernel.deps.credentials.issue(SessionId::new());
        agent.session_credential = Some(key);
        let remote = person.clone().remote(kernel.remote_secret(), None);
        kernel.set_leftovers(&found);
        let app = connect(&server, &person, || ()).await;
        let bridge = connect(&server, &bridge, || ()).await;
        let agent = connect(&server, &agent, || ()).await;
        let remote = connect(&server, &remote, || ()).await;
        let mut cat = tokio::process::Command::new("cat");
        cat.stdin(std::process::Stdio::piped()).kill_on_drop(true);
        let cat = cat.spawn().unwrap();
        let of = |pid| EXTENSION_TEST_PID.scope(pid, connect(&server, &person, || ()));
        let (shared_session, own_tree) = (of(Some(1)).await, of(cat.id()).await);
        kernel.set_leftovers(&found); // Still limited: this ends nothing.
        assert_eq!(placed(&app).await, CallerKind::Unverified);
        let late = connect(&server, &person, || kernel.set_leftovers(&gone)).await;
        assert_told_to_reconnect(&late).await;
        assert_told_to_reconnect(&app).await;
        assert_eq!(placed(&bridge).await, CallerKind::Unverified);
        assert_eq!(placed(&agent).await, CallerKind::Unverified);
        assert_eq!(placed(&remote).await, CallerKind::Remote);
        if init.is_some() {
            assert_eq!(placed(&shared_session).await, CallerKind::Unverified);
        }
        assert_eq!(placed(&own_tree).await, CallerKind::Session);
        let again = connect(&server, &person, || ()).await;
        assert_eq!(placed(&again).await, CallerKind::Person);
        kernel.shutdown().await;
    }
}

#[cfg(all(test, windows))]
mod windows_conn_tests {
    use std::os::windows::io::AsHandle as _;
    use std::time::Duration;

    use fleet_protocol::{
        Auth, Challenge, ClientCodec, ClientInfo, ClientKind, ClientMessage, Codec, Hello, Nonce,
        Proof, ProtocolRange, ServerCodec, ServerMessage,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::windows::named_pipe::ClientOptions;
    use tokio_util::codec::{Framed, FramedRead};

    use super::handshake::DeadlineIo;
    use super::{HandshakeError, win_verify, windows_peer_reject_message};
    use crate::server::win_pipe::{
        PIPE_IN_BUF_SIZE, PeerReject, WinPipeListener, capture_peer_process, duplicate_pipe_handle,
        generate_pipe_path, verify_captured_peer_binding,
    };
    use crate::server::writer::write_message;

    #[tokio::test]
    async fn dynamic_sqos_anonymous_first_write_rejected_before_second_write() {
        use std::io::{Read as _, Write as _};
        use std::{os::windows::fs::OpenOptionsExt as _, sync::mpsc::channel};
        use windows_sys::Win32::System::Threading::GetCurrentThread;
        use windows_sys::Win32::{Foundation::HANDLE, Security::RevertToSelf};
        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn ImpersonateAnonymousToken(thread: HANDLE) -> i32;
        }
        let (cod, mut frame) = (Codec::MessagePack, bytes::BytesMut::new());
        let enc = fleet_protocol::encode_message_into;
        let mut h = Hello {
            protocol: ProtocolRange::CURRENT,
            codec: cod,
            client: ClientInfo {
                kind: ClientKind::Cli,
                name: "a".repeat(4000).into(),
                version: "".into(),
            },
            features: vec![],
            client_nonce: None,
            session: None,
        };
        // Fill the server input buffer so the first write reaches the kernel before the second write.
        let target = PIPE_IN_BUF_SIZE as usize;
        enc(&mut frame, cod, &ClientMessage::Hello(h.clone()), 8192).unwrap();
        h.client.name.push_str(&"a".repeat(target - frame.len()));
        frame.clear();
        enc(&mut frame, cod, &ClientMessage::Hello(h), 8192).unwrap();
        assert_eq!(frame.len(), target);
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true).write(true).security_qos_flags(0x0015_0000);
        let pipe = generate_pipe_path();
        let mut lis = WinPipeListener::bind(pipe.clone()).unwrap();
        let mut cli = opts.open(&pipe).unwrap();
        let (tx, rx) = channel();
        let thr = std::thread::spawn(move || {
            // SAFETY: `GetCurrentThread` is the current thread pseudo-handle.
            assert_ne!(unsafe { ImpersonateAnonymousToken(GetCurrentThread()) }, 0);
            let w1 = cli.write_all(&frame);
            // SAFETY: Reverts active thread impersonation.
            assert_ne!(unsafe { RevertToSelf() }, 0);
            let _ = (w1.unwrap(), cli.write_all(b"2").unwrap(), tx.send(()));
            cli.read(&mut [0u8; 1])
        });
        let (stream, accepted_at) = lis.accept().await.unwrap();
        assert_eq!(stream.info().unwrap().in_buffer_size, PIPE_IN_BUF_SIZE);
        let cap = capture_peer_process(&stream, accepted_at).unwrap();
        let dup = duplicate_pipe_handle(&stream).unwrap();
        rx.recv().unwrap();
        let dl = super::Instant::now() + Duration::from_secs(5);
        let m = super::Arc::new(crate::server::Metrics::default());
        let run = move |_| verify_captured_peer_binding(dup.as_handle(), &cap, None);
        let out = win_verify(&stream, super::ConnGuard::new(&m), dl, true, run).await;
        let ok = matches!(out, Some((_, Err(PeerReject::SidMismatch))));
        drop((out, stream));
        assert!(ok && m.connections.load(super::Ordering::Relaxed) == 0);
        assert!(matches!(thr.join().unwrap(), Ok(0) | Err(_)));
    }

    #[test]
    fn access_denied_and_sid_mismatch_messages_are_distinct() {
        let access_msg = windows_peer_reject_message(&PeerReject::AccessDenied {
            pid: 42,
            error: std::io::Error::from_raw_os_error(5),
        });
        let sid_msg = windows_peer_reject_message(&PeerReject::SidMismatch);
        assert!(access_msg.contains("different user or elevation level"));
        assert!(sid_msg.contains("another user"));
        assert_ne!(access_msg, sid_msg);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_deadline_rejects_ready_frame_and_caps_goodbye() {
        use fleet_protocol::{DaemonInfo, Epoch, Manifest, Welcome};
        use std::io::ErrorKind::TimedOut;
        use std::{future::Future as _, pin::Pin, task::Poll};
        type Ctx<'a> = std::task::Context<'a>;
        type IoP<T> = Poll<std::io::Result<T>>;
        struct Adv(Duration);
        impl tokio::io::AsyncWrite for Adv {
            fn poll_write(self: Pin<&mut Self>, cx: &mut Ctx<'_>, b: &[u8]) -> IoP<usize> {
                let mut a = std::pin::pin!(tokio::time::advance(self.0));
                let _ = a.as_mut().poll(cx);
                Poll::Ready(Ok(b.len()))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Ctx<'_>) -> IoP<()> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Ctx<'_>) -> IoP<()> {
                Poll::Ready(Ok(()))
            }
        }
        struct PendingWriter;
        impl tokio::io::AsyncWrite for PendingWriter {
            fn poll_write(self: Pin<&mut Self>, _: &mut Ctx<'_>, _: &[u8]) -> IoP<usize> {
                Poll::Pending
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Ctx<'_>) -> IoP<()> {
                Poll::Pending
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Ctx<'_>) -> IoP<()> {
                Poll::Pending
            }
        }
        let pipe = generate_pipe_path();
        let mut lis = WinPipeListener::bind(pipe.clone()).unwrap();
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        cli.write_all(&[0, 0, 0, 2, b'{', b'}']).await.unwrap();
        let (rh, wh) = tokio::io::split(lis.accept().await.unwrap().0);
        let (cod, exp) = (Codec::MessagePack, super::Instant::now());
        let mut rd = FramedRead::new(DeadlineIo(rh, Some(exp)), ServerCodec::pre_auth(cod));
        let res = super::handshake::next_message(&mut rd, cod, exp).await;
        assert!(matches!(res, Err(HandshakeError::Timeout)));
        rd.read_buffer_mut().extend_from_slice(b"\0\0\0\x02{}");
        let r2 = super::handshake::next_message(&mut rd, cod, exp).await;
        assert!(matches!(r2, Err(HandshakeError::Timeout)));
        let mut wh = DeadlineIo(wh, Some(exp));
        let why = super::GoodbyeReason::Unauthorized;
        let dm = DaemonInfo {
            pid: 1,
            version: "".into(),
            started_at: fleet_core::Timestamp(0),
            build: None,
        };
        let msg = ServerMessage::Welcome(Welcome {
            protocol: 1,
            epoch: Epoch(0),
            daemon: dm,
            manifest: Manifest::current(),
        });
        let wres = wh.write_message_until(cod, &msg, exp).await;
        assert!(matches!(wres, Err(HandshakeError::Timeout)));
        assert!(!wh.say_goodbye_until(cod, why, exp).await);
        assert_eq!(wh.write(b"x").await.unwrap_err().kind(), TimedOut);
        let m = super::Arc::new(crate::server::Metrics::default());
        let srv_p = rd.into_inner().0.unsplit(wh.0);
        let ok = win_verify(&srv_p, super::ConnGuard::new(&m), exp, false, |_| ()).await;
        assert!(ok.is_none() && m.connections.load(super::Ordering::Relaxed) == 0);
        assert!(matches!(cli.read(&mut [0u8; 1]).await, Ok(0) | Err(_)));
        let (dl, (mut peer, srv)) = (exp + Duration::from_secs(1), tokio::io::duplex(64));
        let mut r = FramedRead::new(DeadlineIo(srv, Some(dl)), ServerCodec::pre_auth(cod));
        let f = tokio::spawn(async move { super::handshake::next_message(&mut r, cod, dl).await });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        peer.write_all(b"\0\0\0\x02{}").await.unwrap();
        assert!(matches!(f.await.unwrap(), Err(HandshakeError::Timeout)));
        let d2 = super::Instant::now() + Duration::from_millis(10);
        let mut aw = DeadlineIo(Adv(Duration::from_millis(20)), Some(d2));
        assert!(aw.say_goodbye_until(cod, why, d2).await);
        let t0 = super::Instant::now();
        let d5 = t0 + Duration::from_secs(5);
        assert!(
            !DeadlineIo(PendingWriter, Some(d5))
                .say_goodbye_until(cod, why, d5)
                .await
        );
        assert_eq!(
            super::Instant::now().duration_since(t0),
            Duration::from_secs(1)
        );
    }

    #[tokio::test]
    async fn windows_version_mismatch_goodbye_reaches_client() {
        let (cod, pipe) = (Codec::MessagePack, generate_pipe_path());
        let mut lis = WinPipeListener::bind(pipe.clone()).unwrap();
        let cp = ClientOptions::new().open(&pipe).unwrap();
        let mut cli = Framed::new(cp, ClientCodec::new(cod));
        let client = ClientInfo {
            kind: ClientKind::Cli,
            name: "".into(),
            version: "".into(),
        };
        let hello = Hello {
            protocol: ProtocolRange { min: 999, max: 999 },
            codec: cod,
            client,
            features: Vec::new(),
            client_nonce: None,
            session: None,
        };
        cli.send(ClientMessage::Hello(hello)).await.unwrap();
        let (st, _) = lis.accept().await.unwrap();
        st.readable().await.unwrap();
        let (rh, wh) = tokio::io::split(st);
        let dl = super::Instant::now() + Duration::from_secs(5);
        let mut rd = FramedRead::new(DeadlineIo(rh, Some(dl)), ServerCodec::pre_auth(cod));
        let wh = DeadlineIo(wh, Some(dl));
        let err = super::handshake::read_hello(&mut rd, dl).await.unwrap_err();
        super::close_win_err(rd, wh, &err, dl).await;
        let why = super::GoodbyeReason::VersionMismatch;
        let got = cli.next().await;
        assert!(matches!(got, Some(Ok(Ok(ServerMessage::Goodbye { reason }))) if reason == why));
        assert!(cli.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_disconnects_pipe_and_holds_conn_guard_until_verifier_exits() {
        use PeerReject::Io;
        use tokio::sync::oneshot::channel;
        let pipe = generate_pipe_path();
        let mut lis = WinPipeListener::bind(pipe.clone()).unwrap();
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        cli.write_all(b"x").await.unwrap();
        let (mut srv, accepted_at) = lis.accept().await.unwrap();
        srv.read_exact(&mut [0u8; 1]).await.unwrap();
        let dup = duplicate_pipe_handle(&srv).unwrap();
        let cap = capture_peer_process(&srv, accepted_at).unwrap();
        let dl = super::Instant::now() + Duration::from_secs(1);
        let m = super::Arc::new(crate::server::Metrics::default());
        let ((stx, srx), (rtx, rrx), (dtx, drx)) = (channel(), channel::<()>(), channel());
        let grd = super::ConnGuard::new(&m);
        let work = move |flag: super::Arc<std::sync::atomic::AtomicBool>| {
            let _ = (stx.send(()), rrx.blocking_recv());
            let res = verify_captured_peer_binding(dup.as_handle(), &cap, None);
            let _ = dtx.send((flag.load(super::Ordering::Acquire), res));
        };
        let task = tokio::spawn(async move { win_verify(&srv, grd, dl, false, work).await });
        srx.await.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(task.await.unwrap().is_none() && m.connections.load(super::Ordering::Relaxed) == 1);
        assert!(matches!(cli.read(&mut [0u8; 1]).await, Ok(0) | Err(_)));
        drop(rtx);
        let (seen, res) = drx.await.unwrap();
        assert!(seen && matches!(res, Err(Io { error, .. }) if error.raw_os_error() == Some(1368)));
        while m.connections.load(super::Ordering::Relaxed) != 0 {
            std::thread::yield_now();
        }
    }

    #[tokio::test]
    async fn pre_buffered_hello_binding_and_subsequent_frame_round_trip() {
        let pipe = generate_pipe_path();
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();

        let srv = tokio::spawn(async move {
            let (stream, accepted_at) = listener.accept().await.unwrap();
            let captured = capture_peer_process(&stream, accepted_at).unwrap();
            let dup_pipe = duplicate_pipe_handle(&stream).unwrap();
            stream.readable().await.unwrap();

            let in_job = tokio::task::spawn_blocking(move || {
                verify_captured_peer_binding(dup_pipe.as_handle(), &captured, None)
            })
            .await
            .unwrap();
            assert_eq!(in_job.unwrap(), None);
            let (read_half, mut write_half) = tokio::io::split(stream);
            let mut reader = FramedRead::new(read_half, ServerCodec::pre_auth(Codec::MessagePack));

            let first = reader.next().await.unwrap().unwrap().unwrap();
            let ClientMessage::Hello(hello) = first else {
                panic!("expected Hello");
            };
            assert_eq!(hello.client.name, "conn-test");

            let challenge = ServerMessage::Challenge(Challenge {
                nonce: Nonce::random(),
                server_protocol: ProtocolRange::CURRENT,
                daemon_pid: None,
                instance_id: None,
                server_proof: None,
                session_server_proof: None,
                remote_server_proof: None,
            });
            write_message(
                &mut write_half,
                hello.codec,
                &challenge,
                Duration::from_secs(2),
            )
            .await
            .unwrap();

            let second = reader.next().await.unwrap().unwrap().unwrap();
            assert!(matches!(second, ClientMessage::Auth(_)));
        });

        let cli = ClientOptions::new()
            .security_qos_flags(0x0011_0000)
            .open(&pipe)
            .unwrap();
        let mut framed = Framed::new(cli, ClientCodec::new(Codec::MessagePack));
        framed
            .send(ClientMessage::Hello(Hello {
                protocol: ProtocolRange::CURRENT,
                codec: Codec::MessagePack,
                client: ClientInfo {
                    kind: ClientKind::Cli,
                    name: "conn-test".into(),
                    version: "0.0.0".into(),
                },
                features: Vec::new(),
                client_nonce: None,
                session: None,
            }))
            .await
            .unwrap();
        let reply = framed.next().await.unwrap().unwrap().unwrap();
        let ServerMessage::Challenge(challenge) = reply else {
            panic!("expected Challenge");
        };
        framed
            .send(ClientMessage::Auth(Auth {
                proof: Proof::compute(b"test-token", &challenge.nonce),
                session: None,
                remote: None,
            }))
            .await
            .unwrap();
        srv.await.unwrap();
    }

    #[test]
    fn accept_skew_downgrade_retains_lifecycle_admission() {
        use crate::ctx::{Caller, RemoteCaller};
        use crate::policy::{self, AgentGrants};
        use crate::reach::{CallerAuthority, OwnSessions, Reach};
        use fleet_core::model::PermissionMode as M;
        use fleet_protocol::{ErrorCode, RequestBody as R, StopScope};
        let map = super::lifecycle_caller_for_accept_skew;
        let cls = crate::server::peer::PeerClass::Uncertain;
        let unv = super::handshake::caller_of(cls, None, |_| None);
        let rem = Caller::Remote(RemoteCaller { controller: None });
        assert!(map(unv.clone(), false) == unv && map(Caller::Person, true) == Caller::Person);
        assert_eq!(map(rem.clone(), true), rem);
        let lc = map(unv.clone(), true);
        assert_eq!(
            lc,
            Caller::Unverified {
                conflicting_session_evidence: true
            }
        );
        let (grants, ses) = (AgentGrants::default(), fleet_core::SessionId::new());
        let cli = serde_json::from_str(r#"{"kind":"cli","name":"t","version":""}"#).unwrap();
        let stop = R::Interrupt {
            session: ses,
            scope: StopScope::Session,
        };
        let allow = |m, b| policy::enforce(&unv, 1, &cli, m, policy::authority(b), &grants).is_ok();
        assert!(allow("ping", &R::Ping) && allow("interrupt", &stop));
        let own = OwnSessions::default();
        let auth = CallerAuthority {
            floor: Some(M::Plan),
            tree: vec![],
            process: None,
            own,
        };
        let err = Reach::check_target_mode(&auth, ses, M::FullAccess).unwrap_err();
        assert_eq!(err.code, ErrorCode::Unauthorized);
    }

    const CONN_HELPER_ENV: &str = "FLEET_WIN_CONN_SPEC";
    const CONN_HELPER_TEST: &str = "server::conn::windows_conn_tests::win_conn_child_helper";

    #[test]
    fn win_conn_child_helper() {
        use fleet_protocol::{
            CallerKind, ErrorCode, Request, RequestBody as R, RequestMeta, ResponseBody as S,
            StopScope,
        };
        use std::io::{BufRead as _, Write as _};

        let Ok(spec) = std::env::var(CONN_HELPER_ENV) else {
            return;
        };
        let mut go = String::new();
        std::io::stdin().lock().read_line(&mut go).unwrap();
        assert_eq!(go.trim(), "go");

        let parts: Vec<&str> = spec.split('|').collect();
        let [pipe, tok, want_caller, sid_s, want_int] = parts[..] else {
            panic!("bad spec");
        };
        let sid: fleet_core::SessionId = sid_s.parse().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let cli = ClientOptions::new()
                .security_qos_flags(0x0011_0000)
                .open(pipe)
                .unwrap();
            let mut io = Framed::new(cli, ClientCodec::new(Codec::MessagePack));
            let cn = Nonce::random();
            let client = ClientInfo {
                kind: ClientKind::Cli,
                name: "win-conn-child".into(),
                version: "0.0.0".into(),
            };
            let hello = Hello {
                protocol: ProtocolRange::CURRENT,
                codec: Codec::MessagePack,
                client,
                features: Vec::new(),
                client_nonce: Some(cn),
                session: None,
            };
            io.send(ClientMessage::Hello(hello)).await.unwrap();
            let ServerMessage::Challenge(ch) = io.next().await.unwrap().unwrap().unwrap() else {
                panic!("challenge");
            };
            let (pid, inst) = (ch.daemon_pid.unwrap(), ch.instance_id.unwrap());
            let sp = fleet_protocol::server_token_proof(tok.as_bytes(), &cn, &ch.nonce, pid, &inst);
            assert_eq!(ch.server_proof, Some(sp));
            let auth = Auth {
                proof: Proof::compute(tok.as_bytes(), &ch.nonce),
                session: None,
                remote: None,
            };
            io.send(ClientMessage::Auth(auth)).await.unwrap();
            assert!(matches!(
                io.next().await.unwrap().unwrap().unwrap(),
                ServerMessage::Welcome(_)
            ));

            let req = |id, body| {
                ClientMessage::Request(Request {
                    id,
                    meta: RequestMeta::default(),
                    body,
                })
            };
            io.send(req(1, R::Ping)).await.unwrap();
            let ServerMessage::Response(r1) = io.next().await.unwrap().unwrap().unwrap() else {
                panic!("ping");
            };
            assert!(r1.id == 1 && matches!(r1.result, Ok(S::Pong)));

            io.send(req(2, R::DaemonStatus)).await.unwrap();
            let ServerMessage::Response(r2) = io.next().await.unwrap().unwrap().unwrap() else {
                panic!("status");
            };
            let Ok(S::DaemonStatus(st)) = r2.result else {
                panic!("status ok");
            };
            let caller = st.caller.expect("caller");
            if let Some(ws) = want_caller.strip_prefix("session:") {
                let want = (2, CallerKind::Session, Some(ws.parse().unwrap()));
                assert_eq!((r2.id, caller.kind, caller.session), want);
            } else {
                assert_eq!((r2.id, caller.kind), (2, CallerKind::Unverified));
            }

            let ib = R::Interrupt {
                session: sid,
                scope: StopScope::Session,
            };
            io.send(req(3, ib)).await.unwrap();
            let ServerMessage::Response(r3) = io.next().await.unwrap().unwrap().unwrap() else {
                panic!("interrupt");
            };
            let code = if want_int == "conflict" {
                ErrorCode::Conflict
            } else {
                ErrorCode::Unauthorized
            };
            assert!(r3.id == 3 && matches!(r3.result, Err(ref e) if e.code == code));
        });
        let mut out = std::io::stdout().lock();
        writeln!(out, "HELPER_OK=1").unwrap();
        out.flush().unwrap();
    }

    #[tokio::test]
    async fn windows_server_bind_and_accept_skew_real_child_lifecycle_dispatch() {
        use crate::config::{DaemonConfig, Paths};
        use crate::ctx::RequestCtx;
        use crate::kernel::{DriverRegistry, Kernel};
        use crate::secrets::sealed::VaultKeys;
        use crate::server::{Server, ServerOptions};
        use fleet_harness::fake::{FakeConfig, FakeDriver};
        use fleet_proc::{Supervisor, SupervisorConfig};
        use fleet_protocol::request::CreateSession;

        async fn run_bound_helper(
            kernel: &Kernel,
            sid: fleet_core::SessionId,
            spec_env: String,
            limit: Duration,
        ) {
            use fleet_core::model::PermissionMode;
            use fleet_proc::{EnvPolicy, SpawnSpec, StdioMode};

            let spec = SpawnSpec::new(std::env::current_exe().unwrap())
                .args(["--exact", CONN_HELPER_TEST, "--nocapture"])
                .env(EnvPolicy::inherit().set(CONN_HELPER_ENV, spec_env))
                .stdin(StdioMode::Piped)
                .stdout(StdioMode::Piped)
                .stderr(StdioMode::Null);
            let mut child = kernel.deps.supervisor.spawn(spec).unwrap();
            let pid = child.pid();
            let st = fleet_proc::live_process_start_time(pid).unwrap();
            let _bind =
                kernel
                    .deps
                    .credentials
                    .bind_process(pid, st, sid, PermissionMode::FullAccess);
            let (mut c_in, mut c_out, mut buf) = (
                child.take_stdin().unwrap(),
                child.take_stdout().unwrap(),
                Vec::new(),
            );
            let wrote = tokio::time::timeout(limit, async {
                c_in.write_all(b"go\n").await?;
                c_in.flush().await
            })
            .await;
            drop(c_in);
            if !matches!(wrote, Ok(Ok(()))) {
                let _ = child.kill_tree();
                let _ = tokio::time::timeout(limit, child.wait()).await;
                panic!("helper stdin timed out or failed: {wrote:?}");
            }
            let read = tokio::time::timeout(limit, c_out.read_to_end(&mut buf)).await;
            if !matches!(read, Ok(Ok(_))) {
                let _ = child.kill_tree();
                let _ = tokio::time::timeout(limit, child.wait()).await;
                panic!("helper stdout timed out or failed: {read:?}");
            }
            let exit = match tokio::time::timeout(limit, child.wait()).await {
                Ok(Ok(exit)) => exit,
                other => {
                    let _ = child.kill_tree();
                    let _ = tokio::time::timeout(limit, child.wait()).await;
                    panic!("helper wait timed out or failed: {other:?}");
                }
            };
            assert!(
                exit.success() && String::from_utf8_lossy(&buf).contains("HELPER_OK=1"),
                "helper exit={exit:?}"
            );
        }

        let (home, t10) = (
            crate::test_tempdir::tempdir().unwrap(),
            Duration::from_secs(10),
        );
        let cfg = DaemonConfig {
            vault_keys: VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        };
        let fake = super::Arc::new(FakeDriver::new(FakeConfig::default()));
        let sup = Supervisor::with_outer_job(
            SupervisorConfig::default(),
            fleet_proc::create_anonymous_job().unwrap(),
        );
        let drv = DriverRegistry::new().with(fake);
        let kernel = Kernel::open(Paths::new(home.path()), cfg, drv, sup)
            .await
            .unwrap();
        let req: CreateSession = serde_json::from_value(serde_json::json!({
            "harness": { "kind": "fake" }, "cwd": home.path(), "permission_mode": "full_access",
        }))
        .unwrap();
        let sid = kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .unwrap()
            .id;
        let server = Server::bind(super::Arc::clone(&kernel), ServerOptions::default())
            .await
            .unwrap();
        let shared = super::Arc::clone(&server.inner.shared);
        let pipe = server.socket_path().to_path_buf();
        let tok = String::from_utf8(shared.token.to_vec()).unwrap();
        let (stop, srv) = (server.stop_token(), tokio::spawn(server.run()));

        // Phase 1: Normal accept through Server::bind for a child inside agents_job.
        let s1 = format!("{}|{tok}|session:{sid}|{sid}|conflict", pipe.display());
        run_bound_helper(&kernel, sid, s1, t10).await;

        // Phase 2: Accept-skew downgrade (accepted_at = 0) through real serve_inner
        // for a child enrolled in agents_job and bound to the test session.
        let skew_pipe = generate_pipe_path();
        let mut lis = WinPipeListener::bind(skew_pipe.clone()).unwrap();
        let s2 = super::Arc::clone(&shared);
        let skew_srv = tokio::spawn(async move {
            let (stream, _) = lis.accept().await.unwrap();
            let cap = capture_peer_process(&stream, 0);
            assert!(cap.as_ref().unwrap().created_after_accept);
            let grd = super::ConnGuard::new(&s2.metrics);
            super::serve_inner(s2, stream, 99, grd, cap, super::Instant::now() + t10).await;
        });
        let s2_env = format!("{}|{tok}|unverified|{sid}|unauth", skew_pipe.display());
        run_bound_helper(&kernel, sid, s2_env, t10).await;

        tokio::time::timeout(t10, skew_srv).await.unwrap().unwrap();
        stop.cancel();
        tokio::time::timeout(t10, srv)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(home);
    }
}
