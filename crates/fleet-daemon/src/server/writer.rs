//! The per-connection writer: drains the bounded outbound queue, encodes
//! straight into one reusable buffer, and writes batches to the socket.
//!
//! Hot-path notes:
//!
//! - Durable events travel as `Arc<EventBody>` and are serialized from a
//!   borrow ([`EventRef`]), so fan-out to N connections allocates the body
//!   once (in the bus) and never clones it.
//! - Messages are encoded back to back into a single [`BytesMut`] and sent
//!   with one `write_all` per batch, so a burst costs one syscall.
//! - Every socket write is bounded by a timeout: a peer that stops reading is
//!   disconnected instead of pinning a queue and a task forever.

use std::sync::Arc;
use std::task::{Context, ready};
use std::time::Duration;
use std::{future::poll_fn, io, pin::Pin};

use bytes::BytesMut;
use fleet_protocol::{
    Codec, CodecError, Cursor, EventBody, FrameError, GoodbyeReason, MAX_FRAME_LEN, ProtoError,
    Response, ServerMessage, SnapshotReason, SubscriptionId, encode_message_into,
};
use serde::Serialize;
use tokio::io::{AsyncWrite as _, AsyncWriteExt as _};
use tokio::sync::{mpsc, watch};

use super::StreamWriteHalf;
use crate::credentials::ToolRetry;
use crate::{ctx::Caller, error::ServiceError, sessions::SessionManager};

/// Most messages encoded into the buffer before it is written out.
const BATCH_MESSAGES: usize = 64;
/// Buffer size at which a batch is written out regardless of message count.
const BATCH_BYTES: usize = 256 * 1024;
/// Initial buffer capacity.
const INITIAL_BUF: usize = 16 * 1024;
/// A buffer that grew past this (one huge message) is replaced after use.
const MAX_RETAINED_BUF: usize = 1024 * 1024;

#[cfg(all(test, unix))]
type WriteProbe = Box<dyn FnMut(&mut std::task::Context<'_>) -> std::task::Poll<()>>;

#[cfg(all(test, unix))]
tokio::task_local! {
    pub(super) static RUN_TOOL_POLL: std::cell::RefCell<WriteProbe>;
}

/// A message queued for a connection's writer.
pub(super) enum Outbound {
    /// Anything that is not a durable event (responses, deltas, goodbye).
    Message(Box<ServerMessage>),
    RunTool(Box<RunToolReply>),
    /// A durable event, serialized from the shared body without cloning it.
    Event {
        sub: SubscriptionId,
        cursor: Cursor,
        body: Arc<EventBody>,
    },
}

#[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
pub(super) struct ExtensionReply {
    pub(super) shared: Arc<super::Shared>,
    pub(super) ctx: crate::ctx::RequestCtx,
    pub(super) audit: crate::ext_scope::Audit,
}

pub(super) struct RunToolReply {
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(super) extension: Option<Box<ExtensionReply>>,
    pub(super) list: Option<crate::kernel::LocalReadGuard>,
    pub(super) reply: Response,
    pub(super) caller: Caller,
    pub(super) generation: Option<u64>,
    pub(super) sessions: Arc<SessionManager>,
}

impl Outbound {
    pub(super) fn response(response: Response) -> Self {
        Self::Message(Box::new(ServerMessage::Response(response)))
    }
}

/// Account labels never enter the shared journal or remote-control serializer.
/// This projector exists only on the authenticated local socket writer.
pub(super) struct AccountOutput {
    pub(super) understands: bool,
    pub(super) labels: Option<Arc<crate::endpoints::EndpointService>>,
    /// The client lists `session.handoff`; otherwise a harness transition
    /// goes out as a system message with the same words.
    pub(super) handoff: bool,
    /// The client lists `item.focused_response`; otherwise a focused response
    /// goes out as an assistant message that starts with its label.
    pub(super) focused: bool,
    pub(super) session_labels: bool,
}

/// Remote-control ingress must pass `false`, regardless of claimed client kind.
/// Keep the transport decision outside client-controlled Hello fields.
pub(crate) fn account_labels_allowed(hello: &fleet_protocol::Hello, local_unix: bool) -> bool {
    local_unix
        && hello.client.kind == fleet_protocol::ClientKind::Gui
        && hello.understands(fleet_protocol::handshake::feature::SESSION_ACCOUNTS)
        && hello.understands(fleet_protocol::handshake::feature::SESSION_ACCOUNT_LABELS)
}

impl AccountOutput {
    fn item(&self, item: &mut fleet_core::event::Item) {
        use fleet_core::event::{ContentBlock, ItemBody, Role};

        if !self.session_labels
            && let ItemBody::SessionLabels { at, .. } = item.body
        {
            item.body = ItemBody::Message {
                role: Role::System,
                content: vec![ContentBlock::Text {
                    text: format!("Session labels changed · {}", at.as_millis()),
                }],
            };
            return;
        }
        if !self.handoff
            && let Some(older) = item.downgraded_handoff()
        {
            *item = older;
            return;
        }
        if !self.focused
            && let Some(older) = item.downgraded_focused()
        {
            *item = older;
            return;
        }
        let fleet_core::event::ItemBody::AccountTransition(change) = &mut item.body else {
            return;
        };
        change.from_label = None;
        change.to_label = None;
        if !self.understands {
            if let Some(older) = item.downgraded_account() {
                *item = older;
            }
        } else if let Some(labels) = &self.labels {
            labels.label_account(change);
        }
    }

    fn project(&self, mut msg: Outbound) -> Outbound {
        match &mut msg {
            Outbound::Event { body, .. } => {
                if matches!(body.as_ref(), EventBody::Session { event, .. }
                    if matches!(event.kind, fleet_core::EventKind::ItemUpserted { ref item }
                        if matches!(item.body, fleet_core::event::ItemBody::AccountTransition(_)
                            | fleet_core::event::ItemBody::HarnessTransition(_)
                            | fleet_core::event::ItemBody::FocusedResponse { .. })
                            || (!self.session_labels
                                && matches!(item.body, fleet_core::event::ItemBody::SessionLabels { .. }))))
                    && let EventBody::Session { event, .. } = Arc::make_mut(body)
                    && let fleet_core::EventKind::ItemUpserted { item } = &mut event.kind
                {
                    self.item(item);
                }
            }
            Outbound::Message(message) => {
                if let ServerMessage::Response(response) = message.as_mut() {
                    let items = match &mut response.result {
                        Ok(fleet_protocol::ResponseBody::Transcript(page)) => Some(&mut page.items),
                        Ok(fleet_protocol::ResponseBody::SessionOpened(snapshot)) => {
                            Some(&mut snapshot.items)
                        }
                        _ => None,
                    };
                    if let Some(items) = items {
                        for item in items {
                            self.item(item);
                        }
                    }
                }
            }
            Outbound::RunTool(_) => {}
        }
        msg
    }
}

/// How the writer should end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CloseMode {
    /// Flush everything already queued, send `Goodbye`, close.
    Goodbye(GoodbyeReason),
    /// Drop whatever is queued and stop (the peer is gone or misbehaving).
    Abort,
}

/// Borrowed mirror of `ServerMessage::Event` with the identical wire shape.
#[derive(Serialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
enum ServerMessageRef<'a> {
    Event(EventRef<'a>),
    Response(&'a Response),
}

/// Borrowed mirror of `EventEnvelope`.
#[derive(Serialize)]
struct EventRef<'a> {
    sub: SubscriptionId,
    cursor: Cursor,
    body: &'a EventBody,
}

fn encode(buf: &mut BytesMut, codec: Codec, msg: &Outbound) -> Result<(), CodecError> {
    use ServerMessageRef::Response as Reply;
    match msg {
        Outbound::Message(m) => encode_message_into(buf, codec, m.as_ref(), MAX_FRAME_LEN),
        Outbound::RunTool(r) => encode_message_into(buf, codec, &Reply(&r.reply), MAX_FRAME_LEN),
        Outbound::Event { sub, cursor, body } => encode_message_into(
            buf,
            codec,
            &ServerMessageRef::Event(EventRef {
                sub: *sub,
                cursor: *cursor,
                body,
            }),
            MAX_FRAME_LEN,
        ),
    }
}

/// Encodes `msg`; a message that cannot be encoded (too large) is replaced by
/// the closest thing the protocol allows instead of killing the connection.
fn encode_or_substitute(buf: &mut BytesMut, codec: Codec, msg: &Outbound) {
    let Err(error) = encode(buf, codec, msg) else {
        return;
    };
    let too_large = matches!(error, CodecError::Frame(FrameError::TooLarge { .. }));
    tracing::warn!(%error, too_large, "dropping unencodable outbound message");
    let error = ProtoError::internal("response could not be encoded (too large)");
    let oversize_reply = |id| Outbound::response(Response::err(id, error.clone()));
    let substitute = match msg {
        Outbound::RunTool(reply) => Some(oversize_reply(reply.reply.id)),
        Outbound::Message(m) => match m.as_ref() {
            ServerMessage::Response(r) => Some(oversize_reply(r.id)),
            // Deltas are lossy by contract; anything else is not data-bearing.
            _ => None,
        },
        // The client's view is now missing an event: have it re-list.
        Outbound::Event { sub, cursor, .. } => Some(Outbound::Event {
            sub: *sub,
            cursor: *cursor,
            body: Arc::new(EventBody::SnapshotRequired {
                reason: SnapshotReason::Lagged,
            }),
        }),
    };
    if let Some(substitute) = substitute
        && let Err(error) = encode(buf, codec, &substitute)
    {
        tracing::error!(%error, "substitute message failed to encode");
    }
}

async fn flush(
    sock: &mut StreamWriteHalf,
    buf: &mut BytesMut,
    limit: Duration,
    check: Option<(&mut RunToolReply, Codec)>,
) -> io::Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    let write = async {
        let mut count = 0;
        if let Some((reply, codec)) = check {
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            let extension = reply.extension.take();
            #[cfg(all(
                test,
                feature = "ext-host",
                any(target_os = "linux", target_os = "macos")
            ))]
            let split = extension.is_some();
            // The socket may wait before it accepts the first byte.
            let mut write = |cx: &mut Context<'_>| {
                #[cfg(all(test, unix))]
                ready!(
                    RUN_TOOL_POLL
                        .try_with(|probe| probe.borrow_mut()(cx))
                        .unwrap_or(std::task::Poll::Ready(()))
                );
                #[cfg(all(
                    test,
                    feature = "ext-host",
                    any(target_os = "linux", target_os = "macos")
                ))]
                let buf = if split { &buf[..1] } else { &buf[..] };
                Pin::new(&mut *sock).poll_write(cx, buf)
            };
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            if let Some(extension) = extension {
                use fleet_protocol::ResponseBody::ExtensionOutcome;
                let ExtensionReply { shared, ctx, audit } = *extension;
                let Ok(ExtensionOutcome(outcome)) = &reply.reply.result else {
                    unreachable!()
                };
                #[cfg(test)]
                if let Some(id) = ctx.caller.session() {
                    crate::ext_scope::tests::socket::REFUSAL.pause(*id).await;
                }
                let first = audit
                    .release(&shared.kernel, &ctx, outcome, &shared.stop, write)
                    .await;
                match first {
                    Ok(Ok(0)) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(written) => {
                        #[cfg(test)]
                        audit.partial().await;
                        sock.write_all(&buf[written?..]).await?;
                        audit.delivered(outcome);
                        return Ok(());
                    }
                    Err(status) => {
                        let response = Response::ok(reply.reply.id, ExtensionOutcome(status));
                        buf.clear();
                        encode_or_substitute(buf, codec, &Outbound::response(response));
                        return sock.write_all(buf).await;
                    }
                }
            }
            let result = if let Some(list) = &mut reply.list {
                list.guarded(&reply.sessions, &reply.caller, reply.generation, write)
                    .await
            } else {
                let mut retry = ToolRetry::default();
                poll_fn(|cx| {
                    ready!(
                        retry.poll(cx, ServiceError::run_tool_unauthorized, |retry, cx| {
                            reply.sessions.with_tool_caller(
                                retry,
                                &reply.caller,
                                reply.generation,
                                |_| write(cx),
                            )
                        })
                    )?
                    .map(Ok)
                })
                .await
            };
            match result {
                Ok(Ok(0)) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => count = written?,
                Err(error) => {
                    let error = Response::err(reply.reply.id, error.into());
                    buf.clear();
                    encode_or_substitute(buf, codec, &Outbound::response(error));
                }
            }
        }
        sock.write_all(&buf[count..]).await
    };
    tokio::time::timeout(limit, write).await.map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "peer is not reading (write timeout)",
        )
    })??;
    buf.clear();
    if buf.capacity() > MAX_RETAINED_BUF {
        *buf = BytesMut::with_capacity(INITIAL_BUF);
    }
    Ok(())
}

async fn append(
    sock: &mut StreamWriteHalf,
    buf: &mut BytesMut,
    limit: Duration,
    codec: Codec,
    accounts: &AccountOutput,
    msg: Outbound,
) -> io::Result<()> {
    if matches!(msg, Outbound::RunTool(_)) {
        flush(sock, buf, limit, None).await?;
    }
    let mut msg = accounts.project(msg);
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    if let Outbound::RunTool(reply) = &mut msg
        && reply.extension.is_some()
    {
        encode_message_into(
            buf,
            codec,
            &ServerMessageRef::Response(&reply.reply),
            MAX_FRAME_LEN,
        )
        .map_err(io::Error::other)?;
        return flush(sock, buf, limit, Some((reply, codec))).await;
    }
    encode_or_substitute(buf, codec, &msg);
    if let Outbound::RunTool(reply) = &mut msg {
        return flush(sock, buf, limit, Some((reply, codec))).await;
    }
    Ok(())
}

/// Writes one standalone message (used during the handshake, before the
/// writer task exists).
pub(super) async fn write_message(
    sock: &mut StreamWriteHalf,
    codec: Codec,
    msg: &ServerMessage,
    limit: Duration,
) -> io::Result<()> {
    let mut buf = BytesMut::with_capacity(512);
    encode_message_into(&mut buf, codec, msg, MAX_FRAME_LEN)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    flush(sock, &mut buf, limit, None).await
}

/// Runs until `close` fires, its sender is gone, or a write fails. A closed
/// queue alone ends nothing: the close mode can come after it.
///
/// Returns `Err` only for transport failures (including the write timeout);
/// the connection task treats any return as "writer finished".
pub(super) async fn run_writer(
    mut sock: StreamWriteHalf,
    mut rx: mpsc::Receiver<Outbound>,
    mut close: watch::Receiver<Option<CloseMode>>,
    codec: Codec,
    write_timeout: Duration,
    accounts: AccountOutput,
) -> io::Result<()> {
    let mut buf = BytesMut::with_capacity(INITIAL_BUF);
    loop {
        tokio::select! {
            biased;
            changed = close.changed() => {
                let mode = match changed {
                    Ok(()) => (*close.borrow()).unwrap_or(CloseMode::Abort),
                    Err(_) => CloseMode::Abort,
                };
                let CloseMode::Goodbye(reason) = mode else {
                    return Ok(());
                };
                // Refuse new messages, but deliver what is already queued
                // (e.g. the `Ok` for a `Shutdown` request) before Goodbye.
                rx.close();
                while let Ok(msg) = rx.try_recv() {
                    append(&mut sock, &mut buf, write_timeout, codec, &accounts, msg).await?;
                    if buf.len() >= BATCH_BYTES {
                        flush(&mut sock, &mut buf, write_timeout, None).await?;
                    }
                }
                encode_or_substitute(
                    &mut buf,
                    codec,
                    &Outbound::Message(Box::new(ServerMessage::Goodbye { reason })),
                );
                flush(&mut sock, &mut buf, write_timeout, None).await?;
                return sock.shutdown().await;
            }
            Some(first) = rx.recv() => {
                append(&mut sock, &mut buf, write_timeout, codec, &accounts, first).await?;
                for _ in 1..BATCH_MESSAGES {
                    if buf.len() >= BATCH_BYTES {
                        break;
                    }
                    match rx.try_recv() {
                        Ok(next) => {
                            append(&mut sock, &mut buf, write_timeout, codec, &accounts, next).await?;
                        }
                        Err(_) => break,
                    }
                }
                flush(&mut sock, &mut buf, write_timeout, None).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::test_tempdir as tempfile;
    use fleet_core::ProjectId;
    use fleet_protocol::{Epoch, EventEnvelope};

    /// A client without `session.handoff` gets the transition as a system
    /// message on every read path (events, transcript pages, open
    /// snapshots); one that lists it gets the item.
    #[test]
    fn harness_transitions_reach_older_clients_as_system_messages() {
        use fleet_core::EventKind;
        use fleet_core::event::{Item, ItemBody};
        use fleet_core::handoff::{HarnessTransition, TransitionOutcome};
        use fleet_core::model::{HarnessKind, HarnessRef};
        use fleet_core::{ItemId, SessionEvent, SessionId, Timestamp};
        use fleet_protocol::{Page, ResponseBody, SessionOpened};
        let id = SessionId::new();
        let session: fleet_core::model::Session = serde_json::from_value(serde_json::json!({
            "id": id.to_string(), "root": id.to_string(), "depth": 0, "cwd": "/w",
            "harness": {"kind": "codex"}, "permission_mode": "ask", "title": "t",
            "state": {"state": "parked"}, "created_at": 1, "last_active_at": 1
        }))
        .unwrap();
        let item = Item {
            created_at: None,
            source: None,
            id: ItemId::new(),
            turn: None,
            parent: None,
            native_id: None,
            order: Some(3),
            body: ItemBody::HarnessTransition(Box::new(HarnessTransition {
                at: Timestamp(12345),
                from: HarnessRef::new(HarnessKind::Claude),
                from_model: None,
                to: HarnessRef::new(HarnessKind::Codex),
                to_model: None,
                context_bytes: 10,
                items_sent: 1,
                items_omitted: Some(0),
                from_native: None,
                resumed: false,
                impacted: Vec::new(),
                rebuilt: false,
                outcome: TransitionOutcome::Applied,
            })),
            hosted_message_id: None,
        };
        let mut failed = item.clone();
        failed.id = ItemId::new();
        if let ItemBody::HarnessTransition(t) = &mut failed.body {
            t.outcome = TransitionOutcome::Failed {
                code: fleet_core::handoff::HandoffFailure::SignIn,
            };
            // The bounded scan could not count what it left out.
            t.items_omitted = None;
        }
        for (item, handoff) in [&item, &failed]
            .into_iter()
            .flat_map(|item| [(item, false), (item, true)])
        {
            // The whole item as the client must see it: unchanged, or the
            // downgrade with the same id, order and words.
            let expected = if handoff {
                item.clone()
            } else {
                item.downgraded_handoff().unwrap()
            };
            let expected = serde_json::to_string(&expected).unwrap();
            let output = AccountOutput {
                understands: true,
                labels: None,
                handoff,
                focused: true,
                session_labels: true,
            };
            let page = output.project(Outbound::response(Response::ok(
                1,
                ResponseBody::Transcript(Page {
                    items: vec![item.clone()],
                    next: None,
                }),
            )));
            let event = output.project(Outbound::Event {
                sub: SubscriptionId(1),
                cursor: Cursor {
                    epoch: Epoch(1),
                    seq: 3,
                },
                body: Arc::new(EventBody::Session {
                    project: None,
                    event: SessionEvent {
                        session: SessionId::new(),
                        seq: 3,
                        at: Timestamp(12345),
                        kind: EventKind::ItemUpserted { item: item.clone() },
                    },
                }),
            });
            let opened = output.project(Outbound::response(Response::ok(
                2,
                ResponseBody::SessionOpened(SessionOpened {
                    session: session.clone(),
                    items: vec![item.clone()],
                    before: None,
                    sub: SubscriptionId(1),
                    cursor: Cursor {
                        epoch: Epoch(1),
                        seq: 3,
                    },
                    event_seq: 0,
                    pending_approvals: Vec::new(),
                    capabilities: None,
                    commands: None,
                }),
            )));
            for out in [page, event, opened] {
                let mut bytes = BytesMut::new();
                encode(&mut bytes, Codec::Json, &out).unwrap();
                let text = String::from_utf8_lossy(&bytes);
                assert_eq!(text.contains("harness_transition"), handoff, "{text}");
                assert!(text.contains(&expected), "{text} lacks {expected}");
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_queue_that_closes_first_does_not_lose_the_goodbye() {
        use futures::StreamExt as _;
        use tokio_util::codec::FramedRead;

        let limit = Duration::from_secs(30);
        let start = || {
            let (client, server) = tokio::net::UnixStream::pair().unwrap();
            let (out, queue) = mpsc::channel(1);
            let (close, mode) = watch::channel(None);
            let accounts = AccountOutput {
                understands: false,
                labels: None,
                handoff: false,
                focused: false,
                session_labels: false,
            };
            let write_half = server.into_split().1;
            let writer = run_writer(write_half, queue, mode, Codec::Json, limit, accounts);
            let wire = FramedRead::new(client, fleet_protocol::ClientCodec::new(Codec::Json));
            (wire, out, close, Box::pin(writer))
        };
        let reason = GoodbyeReason::LeaseExpired;
        for queue_first in [true, false] {
            let (mut wire, out, close, mut writer) = start();
            if queue_first {
                drop(out);
                assert!(futures::poll!(&mut writer).is_pending());
                close.send(Some(CloseMode::Goodbye(reason))).unwrap();
            } else {
                close.send(Some(CloseMode::Goodbye(reason))).unwrap();
                drop(out);
            }
            tokio::time::timeout(limit, writer).await.unwrap().unwrap();
            let end = wire.next().await.unwrap().unwrap().unwrap();
            assert_eq!(end, ServerMessage::Goodbye { reason });
        }
        // The connection task is gone: no mode comes, and the writer ends.
        let (mut wire, _out, close, writer) = start();
        drop(close);
        tokio::time::timeout(limit, writer).await.unwrap().unwrap();
        assert!(wire.next().await.is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn account_labels_are_local_gui_only_and_never_expose_credentials() {
        use fleet_core::EventKind;
        use fleet_core::event::{AccountTransition, Item, ItemBody};
        use fleet_core::{ItemId, SessionEvent, SessionId, Timestamp};
        use fleet_protocol::{Page, ResponseBody};
        use std::os::unix::fs::PermissionsExt as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        const KEY: &str = "fake-management-secret";
        const TOKEN: &str = "fake-inventory-token";
        const EMAIL: &str = "developer@example.invalid";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&requests);
        let malformed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let invalid = Arc::clone(&malformed);
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let mut chunk = [0; 1024];
                    let read = socket.read(&mut chunk).await.unwrap();
                    assert!(read > 0 && request.len() + read <= 4096);
                    request.extend_from_slice(&chunk[..read]);
                }
                let request = String::from_utf8_lossy(&request);
                assert!(request.starts_with("GET /v8/management/credentials "));
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains(&format!("authorization: bearer {KEY}"))
                );
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let body = if invalid.load(std::sync::atomic::Ordering::Relaxed) {
                    "not-json".to_owned()
                } else {
                    format!(
                        r#"{{"files":[{{"auth_index":"AABBCCDD","email":"\u202e{EMAIL}\u200b","access_token":"{TOKEN}","refresh_token":"{TOKEN}"}}]}}"#
                    )
                };
                socket.write_all(format!("HTTP/1.1 200 OK\r\nX-CPA-VERSION: 8.0.27\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            }
        });
        let home = tempfile::TempDir::new().unwrap();
        let key = home.path().join("management.key");
        std::fs::write(&key, KEY).unwrap();
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
        let kernel = crate::Kernel::open_with(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            crate::endpoints::RoutingConfig {
                account_proxies: vec![crate::endpoints::AccountProxyConfig {
                    name: "cpa".into(),
                    url,
                    client_key: None,
                    management_key: Some(fleet_core::endpoint::SecretRef(
                        format!("file:{}", key.display()).into(),
                    )),
                    keep_chat_on_one_account: true,
                    claude: true,
                    codex: true,
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let item = Item {
            id: ItemId::new(),
            turn: None,
            parent: None,
            native_id: None,
            order: Some(42),
            body: ItemBody::AccountTransition(AccountTransition {
                at: Timestamp(12345),
                first_at: None,
                count: 1,
                connection: "cpa".into(),
                from: "00112233".into(),
                to: "aabbccdd".into(),
                from_label: None,
                to_label: None,
            }),
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        let gui = AccountOutput {
            understands: true,
            labels: Some(Arc::clone(&kernel.deps.endpoints)),
            handoff: true,
            focused: true,
            session_labels: true,
        };
        let mut labeled = item.clone();
        gui.item(&mut labeled);
        assert!(
            matches!(&labeled.body, ItemBody::AccountTransition(c) if c.to_label.is_none()),
            "cold reads return IDs without waiting for secret or network I/O"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                gui.item(&mut labeled);
                if matches!(&labeled.body, ItemBody::AccountTransition(c) if c.to_label.is_some()) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("background inventory refresh");
        let mut hello = fleet_protocol::Hello {
            protocol: fleet_protocol::ProtocolRange::CURRENT,
            codec: Codec::Json,
            client: fleet_protocol::ClientInfo {
                kind: fleet_protocol::ClientKind::Gui,
                name: "test".into(),
                version: "test".into(),
            },
            features: vec![fleet_protocol::handshake::feature::SESSION_ACCOUNTS.into()],
            client_nonce: None,
            session: None,
        };
        assert!(
            !account_labels_allowed(&hello, true),
            "labels require explicit opt-in"
        );
        hello
            .features
            .push(fleet_protocol::handshake::feature::SESSION_ACCOUNT_LABELS.into());
        assert!(account_labels_allowed(&hello, true));
        assert!(
            !account_labels_allowed(&hello, false),
            "remote ingress cannot opt in by claiming Gui"
        );
        hello.client.kind = fleet_protocol::ClientKind::Cli;
        assert!(!account_labels_allowed(&hello, true));
        let ItemBody::AccountTransition(c) = &labeled.body else {
            panic!()
        };
        assert_eq!(c.to_label.as_deref(), Some(EMAIL));
        assert!(
            !format!("{labeled:?}").contains(EMAIL),
            "debug output redacts email"
        );
        for understands in [false, true] {
            let public = AccountOutput {
                understands,
                labels: None,
                handoff: true,
                focused: true,
                session_labels: true,
            };
            let response = public.project(Outbound::response(Response::ok(
                1,
                ResponseBody::Transcript(Page {
                    items: vec![labeled.clone()],
                    next: None,
                }),
            )));
            let Outbound::Message(response) = response else {
                panic!()
            };
            let wire = serde_json::to_string(&response).unwrap();
            for private in [EMAIL, KEY, TOKEN] {
                assert!(
                    !wire.contains(private),
                    "public output must omit private fields"
                );
            }
            if !understands {
                assert!(!wire.contains("account_transition"));
            }
        }
        let original = Arc::new(EventBody::Session {
            project: None,
            event: SessionEvent {
                session: SessionId::new(),
                seq: 42,
                at: Timestamp(12345),
                kind: EventKind::ItemUpserted { item: item.clone() },
            },
        });
        for understands in [false, true] {
            let public = AccountOutput {
                understands,
                labels: None,
                handoff: true,
                focused: true,
                session_labels: true,
            };
            let mut shared = (*original).clone();
            if let EventBody::Session { event, .. } = &mut shared
                && let EventKind::ItemUpserted { item } = &mut event.kind
            {
                *item = labeled.clone();
            }
            let event = public.project(Outbound::Event {
                sub: SubscriptionId(1),
                cursor: Cursor {
                    epoch: Epoch(1),
                    seq: 42,
                },
                body: Arc::new(shared),
            });
            let mut bytes = BytesMut::new();
            encode(&mut bytes, Codec::Json, &event).unwrap();
            let text = String::from_utf8_lossy(&bytes);
            for private in [EMAIL, KEY, TOKEN] {
                assert!(!text.contains(private));
            }
            assert_eq!(text.contains("account_transition"), understands);
        }
        let output = gui.project(Outbound::Event {
            sub: SubscriptionId(1),
            cursor: Cursor {
                epoch: fleet_protocol::Epoch(1),
                seq: 42,
            },
            body: Arc::clone(&original),
        });
        let Outbound::Event { body, .. } = output else {
            panic!()
        };
        let wire = serde_json::to_string(&body).unwrap();
        assert!(wire.contains(EMAIL));
        for secret in [KEY, TOKEN] {
            assert!(!wire.contains(secret));
        }
        assert!(
            !serde_json::to_string(&original).unwrap().contains(EMAIL),
            "shared journal remains ids only"
        );
        malformed.store(true, std::sync::atomic::Ordering::Relaxed);
        kernel.deps.endpoints.expire_account_labels("cpa");
        for _ in 0..20 {
            gui.item(&mut labeled);
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while kernel.deps.endpoints.account_labels_refreshing("cpa") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        gui.item(&mut labeled);
        assert!(
            matches!(&labeled.body, ItemBody::AccountTransition(c) if c.to_label.as_deref() == Some(EMAIL)),
            "malformed refresh preserves last good labels"
        );
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::Relaxed),
            2,
            "one inventory request per expiry despite repeated history reads"
        );
        kernel.shutdown().await;
        server.abort();
    }

    #[test]
    fn borrowed_event_matches_owned_wire_shape() {
        let body = EventBody::ProjectRemoved {
            id: ProjectId::new(),
        };
        let cursor = Cursor {
            epoch: Epoch(7),
            seq: 42,
        };
        let sub = SubscriptionId(3);
        let owned = ServerMessage::Event(EventEnvelope {
            sub,
            cursor,
            body: body.clone(),
        });
        let queued = Outbound::Event {
            sub,
            cursor,
            body: Arc::new(body),
        };
        for codec in [Codec::Json, Codec::MessagePack] {
            let mut a = BytesMut::new();
            encode_message_into(&mut a, codec, &owned, MAX_FRAME_LEN).unwrap();
            let mut b = BytesMut::new();
            encode(&mut b, codec, &queued).unwrap();
            assert_eq!(a, b, "{codec:?}");
        }
    }

    #[test]
    fn outbound_stays_small() {
        // Queue slots are sized by the largest variant; keep it pointer-ish.
        assert!(size_of::<Outbound>() <= 64, "{}", size_of::<Outbound>());
    }
}
