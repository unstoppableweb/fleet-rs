use std::collections::{HashMap, VecDeque, hash_map::Entry as MapEntry};
use std::io;
use std::pin::pin;
use std::sync::Arc;

use agent_client_protocol::{
    Channel, Error, JsonRpcNotification, RawJsonRpcId, RawJsonRpcMessage, RawJsonRpcNotification,
    RawJsonRpcParams, TransportFrame,
};
use futures::{Sink, SinkExt as _, Stream, StreamExt as _};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

mod claims;
mod publications;

pub(crate) use claims::{Claims, PermissionDispatch, PermissionReply};
use claims::{Ingress, RouteIngress, WriteClaim};
pub(crate) use publications::{CancelTicket, PromptTicket, Publications};

const WRITER_ENTRIES: usize = 64;
const SDK_INGRESS_ENTRIES: usize = 4096;
const MAX_OUTBOUND_REQUESTS: usize = SDK_INGRESS_ENTRIES + 1;
const SDK_INGRESS_BYTES: usize = super::MAX_LINE_BYTES;
pub(super) const ROUTE_INGRESS_ENTRIES: usize = 3072;
const ROUTE_INGRESS_BYTES: usize = 16 * 1024 * 1024;
const ROUTE_OVERFLOW: &str = "_fleet/route_overflow";
const REPLAY_TRUNCATED: &str = "_fleet/replay_truncated";

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcNotification)]
#[notification(method = "_fleet/route_overflow")]
pub(super) struct RouteOverflow {
    pub(super) session: String,
    pub(super) route: u64,
}

impl RouteOverflow {
    fn frame(session: &str, route: u64) -> TransportFrame {
        TransportFrame::Single(RawJsonRpcMessage::Notification(RawJsonRpcNotification {
            method: ROUTE_OVERFLOW.into(),
            params: Some(RawJsonRpcParams::Object(Map::from_iter([
                ("session".into(), Value::from(session)),
                ("route".into(), Value::from(route)),
            ]))),
        }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcNotification)]
#[notification(method = "_fleet/replay_truncated")]
pub(super) struct ReplayTruncated {
    pub(super) session: String,
    pub(super) route: u64,
    pub(super) dropped: usize,
}

impl ReplayTruncated {
    fn frame(self) -> TransportFrame {
        TransportFrame::Single(RawJsonRpcMessage::Notification(RawJsonRpcNotification {
            method: REPLAY_TRUNCATED.into(),
            params: Some(RawJsonRpcParams::Object(Map::from_iter([
                ("session".into(), Value::from(self.session)),
                ("route".into(), Value::from(self.route)),
                ("dropped".into(), Value::from(self.dropped)),
            ]))),
        }))
    }
}

#[derive(Default)]
struct IngressBacklog {
    frames: usize,
    bytes: usize,
}

impl IngressBacklog {
    fn full(&self, size: usize, max_entries: usize, max_bytes: usize) -> bool {
        self.frames >= max_entries || self.bytes + size > max_bytes
    }
}

enum IngressScope {
    Route(u64),
    Replay,
    ReplayMarker,
    Response {
        id: RawJsonRpcId,
        route: Option<u64>,
    },
    Other,
    LocalRefusal(oneshot::Sender<()>),
    LocalSettlement(RawJsonRpcId),
}

struct SdkIngress {
    sender: futures::channel::mpsc::UnboundedSender<TransportFrame>,
    queued: VecDeque<(usize, IngressScope)>,
    routes: HashMap<u64, IngressBacklog>,
    replay: IngressBacklog,
    responses: HashMap<Option<u64>, IngressBacklog>,
    response_shares: usize,
    other: IngressBacklog,
}

impl SdkIngress {
    fn reclaim(&mut self, claims: &Claims) {
        let consumed = self.queued.len().saturating_sub(self.sender.len());
        for (size, scope) in self.queued.drain(..consumed) {
            let backlog = match scope {
                IngressScope::Route(route) => {
                    Self::reclaim_bucket(self.routes.entry(route), size);
                    continue;
                }
                IngressScope::Response { id, route } => {
                    claims.settle_outbound(&id);
                    Self::reclaim_bucket(self.responses.entry(route), size);
                    continue;
                }
                IngressScope::Replay => &mut self.replay,
                IngressScope::ReplayMarker => continue,
                IngressScope::Other => &mut self.other,
                IngressScope::LocalRefusal(consumed) => {
                    let _ = consumed.send(());
                    continue;
                }
                IngressScope::LocalSettlement(id) => {
                    claims.settle_outbound(&id);
                    continue;
                }
            };
            backlog.frames -= 1;
            backlog.bytes -= size;
        }
    }

    fn reclaim_bucket<Key>(entry: MapEntry<'_, Key, IngressBacklog>, size: usize) {
        if let MapEntry::Occupied(mut entry) = entry {
            let backlog = entry.get_mut();
            backlog.bytes -= size;
            backlog.frames -= 1;
            if backlog.frames == 0 {
                entry.remove();
            }
        }
    }

    fn push(&mut self, frame: TransportFrame, size: usize, scope: IngressScope) -> bool {
        if self.sender.unbounded_send(frame).is_err() {
            return false;
        }
        let backlog = match scope {
            IngressScope::Route(route) => Some(self.routes.entry(route).or_default()),
            IngressScope::Replay => Some(&mut self.replay),
            IngressScope::Response { route, .. } => Some(self.responses.entry(route).or_default()),
            IngressScope::Other => Some(&mut self.other),
            IngressScope::ReplayMarker
            | IngressScope::LocalRefusal(_)
            | IngressScope::LocalSettlement(_) => None,
        };
        if let Some(backlog) = backlog {
            backlog.frames += 1;
            backlog.bytes += size;
        }
        self.queued.push_back((size, scope));
        true
    }

    fn close(&mut self) {
        self.sender.close_channel();
        self.queued.clear();
    }

    fn push_response(
        &mut self,
        id: RawJsonRpcId,
        route: Option<u64>,
        frame: TransportFrame,
        size: usize,
    ) -> bool {
        let shares = if route.is_some() {
            self.response_shares
        } else {
            1
        };
        let entries = SDK_INGRESS_ENTRIES / shares;
        let bytes = SDK_INGRESS_BYTES / shares;
        if size <= bytes
            && !self
                .responses
                .get(&route)
                .is_some_and(|backlog| backlog.full(size, entries, bytes))
        {
            return self.push(frame, size, IngressScope::Response { id, route });
        }
        let error = Error::new(-32000, "ACP response ingress budget exhausted");
        let error = match route {
            Some(route) => error.data(serde_json::json!({"route": route})),
            None => error,
        };
        let reply = TransportFrame::Single(RawJsonRpcMessage::response(id.clone(), Err(error)));
        self.push(reply, 0, IngressScope::LocalSettlement(id))
    }
}

pub(super) fn route_limits(slots: Option<usize>) -> (usize, usize) {
    let share = slots.unwrap_or(1) + 1;
    let entries = if share == 2 {
        ROUTE_INGRESS_ENTRIES
    } else {
        ROUTE_INGRESS_ENTRIES.min(SDK_INGRESS_ENTRIES / share - 1)
    };
    (entries, ROUTE_INGRESS_BYTES.min(SDK_INGRESS_BYTES / share))
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn admits_shared_window(
    slots: usize,
    requests: usize,
    bytes_per_request: usize,
) -> bool {
    if !(2..claims::MAX_LIVE_CLAIMS).contains(&slots) {
        return false;
    }
    let (_, bytes) = route_limits(Some(slots));
    requests > 0
        && bytes_per_request > 0
        && requests <= claims::MAX_LIVE_CLAIMS / (slots + 1)
        && requests.saturating_mul(bytes_per_request)
            <= bytes.min(claims::MAX_ID_BYTES / (slots + 1))
}

fn overload_result(claims: &Claims, error: Error) -> Result<Result<(), Error>, Error> {
    if claims.is_draining_overload() {
        Ok(Err(error))
    } else {
        Err(error)
    }
}

struct WireCleanup<'wire>(&'wire Claims, Option<&'wire Publications>);

impl Drop for WireCleanup<'_> {
    fn drop(&mut self) {
        self.0.lose_all();
        if let Some(publications) = self.1 {
            publications.bridge_closed();
        }
    }
}

struct SdkOutputDrained;

struct Entry {
    first: Frame,
    following: Vec<Frame>,
    _sdk_credit: Option<OwnedSemaphorePermit>,
}

enum Frame {
    Sdk(TransportFrame),
    SdkFormReply(TransportFrame, claims::Token),
    Permission(claims::PreparedReply),
}

impl Entry {
    fn single(first: Frame, sdk_credit: Option<OwnedSemaphorePermit>) -> Self {
        Self {
            first,
            following: Vec::new(),
            _sdk_credit: sdk_credit,
        }
    }
}

pub(super) async fn drive(
    sdk_peer: Channel,
    claims: Arc<Claims>,
    publications: Option<&Publications>,
    incoming: impl Stream<Item = io::Result<String>>,
    outgoing: impl Sink<String, Error = io::Error>,
    sdk: impl Future<Output = Result<(), Error>>,
) -> Result<(), Error> {
    let _cleanup = WireCleanup(&claims, publications);
    let (sdk_output, sdk_input) = sdk_peer.into_parts();
    let ingress = &Mutex::new(SdkIngress {
        sender: sdk_input,
        queued: VecDeque::new(),
        routes: HashMap::new(),
        replay: IngressBacklog::default(),
        responses: HashMap::new(),
        response_shares: claims.pooled_slots().unwrap_or(1),
        other: IngressBacklog::default(),
    });
    let (outbound, writer) = mpsc::unbounded_channel();
    claims.attach_writer(outbound.clone());
    let (stop_reader, reader_stop) = oneshot::channel();
    let sdk = async {
        let mut sdk = pin!(sdk);
        let result = std::future::poll_fn(|context| {
            #[cfg(test)]
            if let Some(publications) = publications {
                publications.sdk_dispatch_waker.register(context.waker());
                if publications
                    .pause_sdk_until_response
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    return std::task::Poll::Pending;
                }
            }
            let result = sdk.as_mut().poll(context);
            ingress.lock().reclaim(&claims);
            result
        })
        .await;
        let _ = stop_reader.send(());
        ingress.lock().close();
        result
    };
    let ingress_claims = Arc::clone(&claims);
    let read = async {
        let (route_entries, route_bytes) = route_limits(ingress_claims.pooled_slots());
        let mut incoming = pin!(incoming);
        let mut reader_stop = pin!(reader_stop);
        let stopped =
            loop {
                let (mut frame, mut size) = tokio::select! {
                    biased;
                    _ = &mut reader_stop => break true,
                    line = incoming.next() => match line {
                        Some(Ok(line)) => (TransportFrame::parse_json(&line), line.len()),
                        Some(Err(error)) => return Ok(Err(Error::into_internal_error(error))),
                        None => break false,
                    },
                };
                if let TransportFrame::Single(RawJsonRpcMessage::Response(response)) = &mut frame {
                    if let agent_client_protocol::RawJsonRpcResponse::Error { error, .. } = response
                        && let Some(publications) = publications
                    {
                        publications.redact(&mut error.message);
                        if let agent_client_protocol::schema::MaybeUndefined::Value(data) =
                            &mut error.data
                        {
                            publications.redact_data(data);
                        }
                    }
                    if let Some(matched) = ingress_claims.claim_response(response.id()) {
                        let id = response.id().clone();
                        if let Some(publications) = publications {
                            publications.settle_close_response(&id);
                        }
                        let mut input = ingress.lock();
                        input.reclaim(&ingress_claims);
                        if let Some(truncation) = matched.truncation
                            && !input.push(truncation.frame(), 0, IngressScope::ReplayMarker)
                        {
                            break false;
                        }
                        if !input.push_response(id, matched.route, frame, size) {
                            break false;
                        }
                        #[cfg(test)]
                        if let Some(publications) = publications {
                            publications.resume_sdk_dispatch();
                        }
                    }
                    tokio::task::consume_budget().await;
                    continue;
                }
                let admit = |frame, scope| ingress_claims.admit_frame(frame, scope);
                let route = ingress_claims.frame_route(&mut frame);
                if matches!(route, Some((_, RouteIngress::DiscardReplay))) {
                    tokio::task::consume_budget().await;
                    continue;
                }
                if let Some((route, RouteIngress::Sealed)) = route {
                    if matches!(frame, TransportFrame::Single(RawJsonRpcMessage::Request(_)))
                        && let Ingress::WaitForCancellation(token) = admit(frame, Some(route))?
                    {
                        tokio::select! {
                            biased;
                            _ = &mut reader_stop => break true,
                            () = ingress_claims.wait_fault_refusal_written(token) => {}
                        }
                    }
                    tokio::task::consume_budget().await;
                    continue;
                }
                ingress.lock().reclaim(&ingress_claims);
                let scope = match &route {
                    Some((_, RouteIngress::Replay)) => IngressScope::Replay,
                    Some((route, _)) => IngressScope::Route(route.token),
                    None => IngressScope::Other,
                };
                let frame =
                    match route {
                        Some((route, RouteIngress::Replay))
                            if ingress.lock().replay.full(size, route_entries, route_bytes) =>
                        {
                            ingress_claims.record_replay_drop(&route);
                            None
                        }
                        Some((route, RouteIngress::Deliver))
                            if size > route_bytes
                                || ingress.lock().routes.get(&route.token).is_some_and(
                                    |backlog| backlog.full(size, route_entries, route_bytes),
                                ) =>
                        {
                            match ingress_claims.overflow_ingress(&route, &frame) {
                                Ok(true) => {}
                                Ok(false) => {
                                    tokio::task::consume_budget().await;
                                    continue;
                                }
                                Err(error) => return overload_result(&ingress_claims, error),
                            }
                            size = route.session.len() + 128;
                            Some(RouteOverflow::frame(&route.session, route.token))
                        }
                        None if matches!(scope, IngressScope::Other)
                            && ingress.lock().other.full(
                                size,
                                SDK_INGRESS_ENTRIES,
                                SDK_INGRESS_BYTES,
                            ) =>
                        {
                            #[cfg(test)]
                            if let Some(publications) = publications {
                                publications
                                    .pause_in_full_unattributed_backlog(
                                        &frame,
                                        std::time::Duration::from_secs(1),
                                    )
                                    .await;
                            }
                            ingress_claims.refuse_unrouted(&frame)?;
                            None
                        }
                        _ => match admit(frame, route.map(|(route, _)| route)) {
                            Ok(Ingress::Ignored) => None,
                            Ok(Ingress::ForSdk(frame)) => Some(frame),
                            Ok(Ingress::WaitForCancellation(token)) => {
                                tokio::select! {
                                    biased;
                                    _ = &mut reader_stop => break true,
                                    () = ingress_claims.wait_fault_refusal_written(token) => {}
                                }
                                None
                            }
                            Err(error) => return overload_result(&ingress_claims, error),
                        },
                    };
                let Some(frame) = frame else {
                    tokio::task::consume_budget().await;
                    continue;
                };
                if !ingress.lock().push(frame, size, scope) {
                    break false;
                }
                tokio::task::consume_budget().await;
            };
        ingress.lock().close();
        if stopped && ingress_claims.waits_for_peer_eof() {
            while let Some(line) = incoming.next().await {
                if let Err(error) = line {
                    return Ok(Err(Error::into_internal_error(error)));
                }
                tokio::task::consume_budget().await;
            }
        }
        Ok(Ok(()))
    };
    let read = async {
        let result = read.await;
        ingress.lock().close();
        result
    };
    let producers = async {
        let claims = &claims;
        let sdk_output = pin!(sdk_output.filter_map(|frame| admit_sdk_frame(
            frame,
            claims,
            ingress,
            publications
        )));
        let bridge = bridge_sdk(
            sdk_output,
            outbound,
            Arc::new(Semaphore::new(WRITER_ENTRIES)),
            claims,
            publications,
            Some(ingress),
        );
        let finish_output = async {
            let (sdk, SdkOutputDrained) = tokio::try_join!(async { Ok(sdk.await) }, bridge)?;
            claims.detach_writer();
            Ok(sdk)
        };
        let (sdk, read) = tokio::try_join!(finish_output, read)?;
        Ok(read.and(sdk))
    };
    let (drained, ()) = tokio::try_join!(
        producers,
        write_fifo(outgoing, writer, &claims, publications, Some(ingress))
    )?;
    drained
}

async fn admit_sdk_frame(
    frame: TransportFrame,
    claims: &Claims,
    ingress: &Mutex<SdkIngress>,
    publications: Option<&Publications>,
) -> Option<TransportFrame> {
    let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = &frame else {
        return Some(frame);
    };
    #[cfg(test)]
    if request.method.as_ref() == "session/prompt"
        && let Some(publications) = publications
    {
        let gate = publications.prompt_admission_gate.lock().take();
        if let Some((entered, release)) = gate {
            let _ = entered.send(());
            let _ = release.await;
        }
    }
    match claims.admit_outbound(
        &request.id,
        request.params.as_ref(),
        request.method.as_ref() == "session/load",
    ) {
        Ok(true) => Some(frame),
        Ok(false) => None,
        Err(error) => {
            if let Some((_, check)) =
                publications.and_then(|bridge| bridge.take_checked(&request.id))
            {
                check.refuse(fleet_harness::HarnessError::Busy);
            }
            if let Some((publications, id)) = publications.zip(Publications::close_request(&frame))
            {
                publications.refuse_unqueued_close(id);
            }
            if let Some((publications, id)) = publications.zip(Publications::open_request(&frame)) {
                publications.refuse_unwritten_open(id);
            }
            settle_local_request(ingress, &request.id, error).await;
            None
        }
    }
}

async fn settle_local_request(ingress: &Mutex<SdkIngress>, id: &RawJsonRpcId, error: Error) {
    let reply = TransportFrame::Single(RawJsonRpcMessage::response(id.clone(), Err(error)));
    let (consumed, wait) = oneshot::channel();
    if ingress
        .lock()
        .push(reply, 0, IngressScope::LocalRefusal(consumed))
    {
        let _ = wait.await;
    }
}

async fn bridge_sdk(
    mut sdk_output: impl Stream<Item = TransportFrame> + Unpin,
    outbound: mpsc::UnboundedSender<Entry>,
    sdk_slots: Arc<Semaphore>,
    claims: &Claims,
    publications: Option<&Publications>,
    ingress: Option<&Mutex<SdkIngress>>,
) -> Result<SdkOutputDrained, Error> {
    while let Some(mut frame) = sdk_output.next().await {
        let (prompt, marked) = match &frame {
            TransportFrame::Single(RawJsonRpcMessage::Request(request))
                if request.method.as_ref() == "session/prompt" =>
            {
                let marked = matches!(&request.params, Some(RawJsonRpcParams::Object(params))
                    if params.get("_meta").is_some_and(|meta| meta["fleet"]["steer"] == true));
                (Some(request.id.clone()), marked)
            }
            _ => (None, false),
        };
        let cancel = Publications::take_cancel(&mut frame);
        #[cfg(test)]
        if cancel.is_some()
            && let Some(publications) = publications
        {
            let gate = publications.cancel_gate.lock().take();
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                let _ = release.await;
            }
        }
        let sdk_credit = Arc::clone(&sdk_slots)
            .acquire_owned()
            .await
            .map_err(|_| Error::internal_error())?;
        #[cfg(test)]
        if prompt.is_some()
            && let Some(publications) = publications
        {
            let gate = publications.prompt_enqueue_gate.lock().take();
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                let _ = release.await;
            }
        }
        if let Some(id) = &prompt
            && let Some((published, check)) =
                publications.and_then(|bridge| bridge.take_checked(id))
        {
            if !check.commit(id, &published, || {
                claims
                    .enqueue_sdk(frame, sdk_credit, &outbound)
                    .map_err(|_| fleet_harness::HarnessError::Closed)
            }) {
                suppress_sdk_request(claims, ingress, id);
            }
            continue;
        }
        if marked && let Some(id) = &prompt {
            suppress_sdk_request(claims, ingress, id);
            continue;
        }
        if let Some((publications, id)) =
            publications.zip(Publications::close_request(&frame).cloned())
        {
            publications.enqueue_close(&id, || claims.enqueue_sdk(frame, sdk_credit, &outbound))?;
        } else {
            claims.enqueue_sdk(frame, sdk_credit, &outbound)?;
        }
        if let Some(publications) = publications {
            if let Some(id) = prompt {
                publications.prompt_published(&id);
            }
            if let Some(id) = cancel {
                publications.cancel_published(id);
            }
        }
    }
    Ok(SdkOutputDrained)
}

async fn write_fifo(
    outgoing: impl Sink<String, Error = io::Error>,
    mut writer: mpsc::UnboundedReceiver<Entry>,
    claims: &Claims,
    publications: Option<&Publications>,
    ingress: Option<&Mutex<SdkIngress>>,
) -> Result<(), Error> {
    let mut outgoing = pin!(outgoing);
    while let Some(entry) = writer.recv().await {
        for frame in std::iter::once(entry.first).chain(entry.following) {
            let prepared = match frame {
                Frame::Sdk(mut frame) => claims
                    .prepare_sdk_write(&mut frame)
                    .map(|release| (frame, release)),
                Frame::SdkFormReply(frame, token) => Some((frame, WriteClaim::Release(token))),
                Frame::Permission(reply) => claims
                    .prepare_permission_write(reply)
                    .map(|(frame, token)| (frame, WriteClaim::Release(token))),
            };
            let Some((frame, release)) = prepared else {
                continue;
            };
            let close = publications.zip(Publications::close_request(&frame));
            let open = publications.zip(Publications::open_request(&frame));
            let line = frame.to_json()?;
            #[cfg(test)]
            if let Some((publications, _)) = close.or(open) {
                let gate = publications.control_writer_gate.lock().take();
                if let Some((entered, release)) = gate {
                    let _ = entered.send(());
                    let _ = release.await;
                }
            }
            futures::future::poll_fn(|context| outgoing.as_mut().poll_ready(context))
                .await
                .map_err(Error::into_internal_error)?;
            let sent = if let Some((publications, id)) = close {
                publications.admit_close(id, || outgoing.as_mut().start_send(line))
            } else if let Some((publications, id)) = open {
                publications.admit_open(id, || outgoing.as_mut().start_send(line))
            } else {
                Some(outgoing.as_mut().start_send(line))
            };
            let Some(sent) = sent else {
                if let Some((_, id)) = close.or(open) {
                    suppress_sdk_request(claims, ingress, id);
                }
                continue;
            };
            sent.map_err(Error::into_internal_error)?;
            if let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = &frame {
                claims.request_started(&request.id);
            }
            outgoing.flush().await.map_err(Error::into_internal_error)?;
            if let Some((publications, id)) = close {
                publications.close_written(id);
            }
            if let WriteClaim::Release(token) = release {
                claims.written(token);
            }
        }
    }
    outgoing.close().await.map_err(Error::into_internal_error)
}

fn suppress_sdk_request(claims: &Claims, ingress: Option<&Mutex<SdkIngress>>, id: &RawJsonRpcId) {
    if claims.suppress_outbound(id)
        && let Some(ingress) = ingress
    {
        let reply = TransportFrame::Single(RawJsonRpcMessage::response(
            id.clone(),
            Err(Error::request_cancelled()),
        ));
        ingress
            .lock()
            .push(reply, 0, IngressScope::LocalSettlement(id.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::guard::PromptKey;
    use crate::router::{FormIngress, Inbound, PermissionResponder, Router};
    use agent_client_protocol::RawJsonRpcId;
    use agent_client_protocol::v1::schema::{
        RequestPermissionOutcome, RequestPermissionResponse, SelectedPermissionOutcome,
    };
    use serde_json::{Value, json};
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWrite, BufReader, DuplexStream};
    use tokio_util::codec::{FramedWrite, LinesCodec};

    const ADMISSION_BUDGET: Duration = Duration::from_secs(1);

    #[test]
    fn credential_echoes_preserve_unrelated_text() {
        use data_encoding::{BASE64, BASE64URL_NOPAD};
        use fleet_harness::endpoint::Secret;

        let bare = "0123456789abcdefcafebabe99887766ffeeddcc00112233445566778899aabb";
        let full = format!("session.{bare}");
        let bridge = Publications::with_credential(Some(Secret::new(&full)));
        let wrapped = format!("{}\r\n {}\t{}", &bare[..9], &bare[9..23], &bare[23..]);
        let percent = |text: &str| {
            use std::fmt::Write as _;
            let mut output = String::new();
            for byte in text.bytes() {
                write!(output, "%{byte:02x}").unwrap();
            }
            output
        };
        for echo in [
            full.to_ascii_uppercase(),
            bare.to_owned(),
            bare[..16].to_owned(),
            bare[7..30].to_ascii_uppercase(),
            bare[48..].to_owned(),
            wrapped,
            percent(&full),
            percent(bare),
            full.replace('.', "%2E"),
            BASE64.encode(full.as_bytes()),
            BASE64URL_NOPAD.encode(bare.as_bytes()),
        ] {
            let mut text = format!("before: {echo} / after");
            bridge.redact(&mut text);
            assert_eq!(text, "before: [redacted] / after", "unsafe credential echo");
        }
        let safe = "0123456789abcde!0123456789abcde0 11111111111111111111";
        let mut text = safe.to_owned();
        bridge.redact(&mut text);
        assert_eq!(text, safe);
        let token = "???>>>token";
        let bridge = Publications::with_credential(Some(Secret::new(token)));
        for encoding in [BASE64, BASE64URL_NOPAD] {
            let mut text = encoding.encode(token.as_bytes());
            bridge.redact(&mut text);
            assert_eq!(text, "[redacted]", "unsafe encoded token");
        }
        for (secret, safe) in [("1234567", "1234567"), ("abcdefgh.xy", "xy eHk")] {
            let mut text = safe.to_owned();
            Publications::with_credential(Some(Secret::new(secret))).redact(&mut text);
            assert_eq!(text, safe, "a short value was matched");
        }
        // A secret with the text of a field Fleet reads: the field stays.
        for field in [
            "steerRefused",
            "quotaResetTimeStamp",
            "quotaResetDelay",
            "reset_seconds",
            "reset_time",
            "retryDelay",
        ] {
            let bridge = Publications::with_credential(Some(Secret::new(field)));
            let mut data = json!({"_meta":{(field):true}, (format!("{field}!")):field});
            bridge.redact_data(&mut data);
            let expected = json!({"_meta":{(field):true}, "[redacted]!":"[redacted]"});
            assert_eq!(data, expected, "{field}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rpc_error_data_is_scrubbed_before_sdk_dispatch() {
        let token = "session.0123456789abcdefcafebabe99887766";
        let fragment = "89ABCDEFCAFEBABE";
        let bridge =
            Publications::with_credential(Some(fleet_harness::endpoint::Secret::new(token)));
        let (mut sdk, peer) = Channel::duplex();
        let (wire, agent) = tokio::io::duplex(1024);
        let input = futures::stream::once(async move {
            assert!(
                BufReader::new(agent)
                    .lines()
                    .next_line()
                    .await
                    .unwrap()
                    .is_some()
            );
            let data = json!({
                (token):fragment,
                "details":[429,{(fragment):token}],
                "retry":true
            });
            Ok(json!({"jsonrpc":"2.0","id":1,"error":{
                "code":-32000,"message":token,"data":data
            }})
            .to_string())
        })
        .chain(futures::stream::pending());
        let consume = async move {
            sdk.tx
                .unbounded_send(TransportFrame::parse_json(
                    r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
                ))
                .unwrap();
            let Some(TransportFrame::Single(RawJsonRpcMessage::Response(
                agent_client_protocol::RawJsonRpcResponse::Error { error, .. },
            ))) = sdk.rx.next().await
            else {
                panic!("missing error response")
            };
            assert_eq!(error.message, "[redacted]");
            assert_eq!(
                error.data.value(),
                Some(&json!({
                    "[redacted]":"[redacted]",
                    "details":[429,{"[redacted]":"[redacted]"}],
                    "retry":true
                })),
                "unsafe error data keys or values"
            );
            Ok(())
        };
        tokio::time::timeout(
            ADMISSION_BUDGET,
            drive(
                peer,
                Arc::new(Claims::new()),
                Some(&bridge),
                input,
                lines(wire),
                consume,
            ),
        )
        .await
        .unwrap()
        .unwrap();
    }

    fn dispatch_marker(frame: TransportFrame) -> PermissionDispatch {
        let TransportFrame::Single(RawJsonRpcMessage::Notification(marker)) = frame else {
            panic!("expected an ordered Fleet dispatch marker");
        };
        assert_eq!(marker.method.as_ref(), "_fleet/permission_dispatch");
        serde_json::from_value(marker.params.unwrap().into_value()).unwrap()
    }

    struct Admission {
        claims: Arc<Claims>,
        router: Arc<Router>,
        inbox: mpsc::Receiver<Inbound>,
        writer: mpsc::UnboundedReceiver<Entry>,
        outbound: mpsc::UnboundedSender<Entry>,
    }

    impl Admission {
        fn new() -> Self {
            let claims = Arc::new(Claims::new());
            let (outbound, writer) = mpsc::unbounded_channel();
            claims.attach_writer(outbound.clone());
            let router = Arc::new(Router::with_claims(ADMISSION_BUDGET, Arc::clone(&claims)));
            let (session, inbox) = mpsc::channel(32);
            let route = router
                .register(
                    "synthetic-session",
                    session,
                    Arc::new(|| {}),
                    Arc::new(|| {}),
                )
                .unwrap();
            route.refused.start_turn(1, || {});
            Self {
                claims,
                router,
                inbox,
                writer,
                outbound,
            }
        }

        async fn send(&self, id: i64, tool: &str, valid: bool) {
            let options = if valid {
                json!([{"optionId":"synthetic-allow","name":"Allow","kind":"allow_once"}])
            } else {
                json!({})
            };
            let frame = json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission",
                "params":{"sessionId":"synthetic-session","toolCall":{"toolCallId":tool},"options":options}
            });
            let Some(TransportFrame::Single(RawJsonRpcMessage::Notification(dispatch))) = self
                .claims
                .ingress(TransportFrame::parse_json(&frame.to_string()))
                .unwrap()
            else {
                panic!("missing dispatch marker")
            };
            let dispatch: PermissionDispatch =
                serde_json::from_value(dispatch.params.unwrap().into_value()).unwrap();
            let (raw, reply) = dispatch.dispatch(&self.claims).unwrap();
            self.router
                .route_permission(&raw, PermissionResponder::Fleet(reply))
                .await;
        }

        fn batch(&mut self) -> Vec<Value> {
            let entry = self.writer.try_recv().expect("missing published entry");
            std::iter::once(entry.first)
                .chain(entry.following)
                .map(|frame| {
                    let Frame::Permission(reply) = frame else {
                        panic!("expected Fleet reply")
                    };
                    let (frame, token) = self.claims.prepare_permission_write(reply).unwrap();
                    self.claims.written(token);
                    serde_json::from_str(&frame.to_json().unwrap()).unwrap()
                })
                .collect()
        }
    }

    fn allow_once() -> RequestPermissionResponse {
        RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new("synthetic-allow"),
        ))
    }

    const HELD_PERMISSION: &str = r#"{"jsonrpc":"2.0","id":"held-permission","method":"session/request_permission","params":{"sessionId":"synthetic-session","toolCall":{"toolCallId":"synthetic-tool"},"options":[]}}"#;
    const HELD_FORM: &str = r#"{"jsonrpc":"2.0","id":"held-form","method":"elicitation/create","params":{"sessionId":"synthetic-session","mode":"form","message":"Question"}}"#;

    #[test]
    fn strictly_sealed_provisional_requests_reply_once_at_commit_or_fault() {
        for committed in [true, false] {
            let mut admission = Admission::new();
            admission.claims.seal_route("synthetic-session", 1);
            admission.claims.begin_provisional(2);
            for request in [HELD_PERMISSION, HELD_FORM] {
                assert!(
                    admission
                        .claims
                        .ingress(TransportFrame::parse_json(request))
                        .unwrap()
                        .is_none()
                );
            }
            assert!(
                admission.writer.try_recv().is_err(),
                "strict seal replied before the window ended"
            );
            admission.claims.end_provisional(committed);
            let replies = admission.batch();
            assert_eq!(replies.len(), 2);
            assert_eq!(replies[0]["id"], "held-permission");
            assert_eq!(replies[0]["result"]["outcome"]["outcome"], "cancelled");
            assert_eq!(replies[1]["id"], "held-form");
            if committed {
                assert_eq!(replies[1]["error"]["code"], -32800);
            } else {
                assert_eq!(replies[1]["result"]["action"], "cancel");
            }
            admission.claims.end_provisional(!committed);
            assert!(
                admission.writer.try_recv().is_err(),
                "a held request replied twice"
            );
        }
    }

    #[tokio::test]
    async fn provisional_refusal_cancels_held_requests_without_retiring_peers() {
        for rejected_id in [None, Some("synthetic-collision"), Some("synthetic-source")] {
            let mut admission = Admission::new();
            let (peer, mut peer_inbox) = mpsc::channel(4);
            admission
                .router
                .register("synthetic-peer", peer, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap();
            let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
            let window = admission
                .router
                .begin_new(deadline, Some(Arc::new(|| panic!("retired on refusal"))))
                .await
                .unwrap();
            admission.claims.seal_route("synthetic-session", 1);
            for request in [HELD_PERMISSION, HELD_FORM] {
                assert!(
                    admission
                        .claims
                        .ingress(TransportFrame::parse_json(request))
                        .unwrap()
                        .is_none()
                );
            }
            let rejected_route = rejected_id.unwrap_or("synthetic-absent");
            let (rejected, mut rejected_inbox) = mpsc::channel(4);
            if rejected_id.is_some() {
                admission
                    .router
                    .register(rejected_route, rejected, Arc::new(|| {}), Arc::new(|| {}))
                    .unwrap();
            }
            admission
                .router
                .route_update(rejected_route, json!({"discard":true}))
                .await;
            let update = json!({"keep":true});
            admission
                .router
                .route_update("synthetic-peer", update.clone())
                .await;
            assert!(admission.writer.try_recv().is_err());
            window.reject(deadline, rejected_id).await.unwrap();
            let replies = admission.batch();
            assert_eq!(replies.len(), 2);
            assert_eq!(replies[0]["id"], "held-permission");
            assert_eq!(replies[0]["result"]["outcome"]["outcome"], "cancelled");
            assert_eq!(replies[1]["id"], "held-form");
            assert_eq!(replies[1]["result"]["action"], "cancel");
            assert!(admission.writer.try_recv().is_err());
            assert!(rejected_inbox.try_recv().is_err());
            assert!(
                matches!(peer_inbox.try_recv(), Ok(Inbound::Update(actual)) if actual == update)
            );
        }
    }

    #[tokio::test]
    async fn dispatched_peer_cancel_disarms_a_same_generation_allow() {
        let mut admission = Admission::new();
        admission.send(1, "synthetic-tool", true).await;
        let Inbound::Permission(first, PermissionResponder::Fleet(mut first_reply), _) =
            admission.inbox.try_recv().unwrap()
        else {
            panic!("missing automatic candidate");
        };
        let _paused = first.watch.prepare();
        admission.send(2, "synthetic-tool", true).await;
        let Inbound::Permission(_, second_reply, _) = admission.inbox.try_recv().unwrap() else {
            panic!("missing second request");
        };
        let cancel = admission.claims.ingress(TransportFrame::parse_json(
            r#"{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":2}}"#,
        ));
        dispatch_marker(cancel.unwrap().unwrap()).dispatch(&admission.claims);
        assert_eq!(admission.batch()[0]["id"], 2);
        assert!(second_reply.is_cancelled());

        assert!(
            !first
                .watch
                .enqueue(&mut Vec::new(), || {
                    first_reply.respond_automatic(allow_once().outcome)
                })
                .unwrap()
                .unwrap()
        );
        assert!(
            !first_reply.is_cancelled(),
            "the candidate remains available to the person"
        );
        assert!(admission.writer.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn input_error_drains_held_cancellations_to_the_peer() {
        let conn = super::super::Connection::in_memory(ADMISSION_BUDGET);
        let claims = &conn.permission_claims;
        claims
            .register_route("synthetic-session".into(), 1)
            .unwrap();
        let (mut sdk, peer) = Channel::duplex();
        let (wire, agent) = tokio::io::duplex(1024);
        let (input, mut incoming) = mpsc::unbounded_channel();
        let mut run = Box::pin(drive(
            peer,
            Arc::clone(claims),
            None,
            Arc::clone(&conn)
                .watch_agent_output(futures::stream::poll_fn(|cx| incoming.poll_recv(cx))),
            lines(wire),
            async move {
                assert!(sdk.rx.next().await.is_none());
                drop(sdk);
                Ok(())
            },
        ));
        assert!(futures::poll!(&mut run).is_pending());
        let held: Vec<_> = (1..=2)
            .map(|id| {
                let frame = json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission",
                    "params":{"sessionId":"synthetic-session"}});
                let (_, reply) = dispatch_marker(
                    claims
                        .ingress(TransportFrame::parse_json(&frame.to_string()))
                        .unwrap()
                        .unwrap(),
                )
                .dispatch(claims)
                .unwrap();
                assert!(reply.hold());
                reply
            })
            .collect();
        input
            .send(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "synthetic framing error",
            )))
            .unwrap();
        let mut output = BufReader::new(agent).lines();
        let (result, ()) = tokio::time::timeout(ADMISSION_BUDGET, async {
            tokio::join!(run, async {
                for id in 1..=2 {
                    let reply = output
                        .next_line()
                        .await
                        .unwrap()
                        .expect("held reply before writer EOF");
                    let reply: Value = serde_json::from_str(&reply).unwrap();
                    assert_eq!(reply["id"], id);
                    assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
                }
                assert!(output.next_line().await.unwrap().is_none());
            })
        })
        .await
        .unwrap();
        assert_eq!(
            result.unwrap_err().data,
            Some(json!("synthetic framing error"))
        );
        drop(held);
    }

    #[tokio::test]
    async fn queued_form_claim_cannot_follow_a_replacement_route() {
        const SESSION: &str = "synthetic-session";
        const FORM: &str = r#"{"jsonrpc":"2.0","id":"old-form","method":"elicitation/create","params":{"sessionId":"synthetic-session","mode":"form","message":"Question","requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}}"#;
        let claims = Arc::new(Claims::new());
        let router = Arc::new(Router::new(ADMISSION_BUDGET));
        let (old_tx, _old_rx) = mpsc::channel(1);
        let old = router
            .register(SESSION, old_tx, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        claims.register_route(SESSION.into(), old.token).unwrap();
        let queued = claims
            .ingress(TransportFrame::parse_json(FORM))
            .unwrap()
            .unwrap();
        router.unregister(SESSION, old.token);
        let (new_tx, mut new_rx) = mpsc::channel(1);
        router
            .register(SESSION, new_tx, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();

        let (ingress, mut work) = FormIngress::channel(router, Some(Arc::clone(&claims)));
        let (client, mut peer) = Channel::duplex();
        let connection = agent_client_protocol::Client
            .v1()
            .name("test")
            .with_handler(ingress)
            .connect_with(client, async move |cx| {
                tokio::select! {
                    () = cx.incoming_closed() => {},
                    _ = Router::run_forms(&mut work, true) => panic!("form worker stopped"),
                }
                Ok(())
            });
        let exchange = async move {
            peer.tx.unbounded_send(queued).unwrap();
            let mut reply = tokio::select! {
                biased;
                form = new_rx.recv() => panic!("replacement received old work: {}", form.is_some()),
                reply = peer.rx.next() => reply.expect("old claim should settle"),
            };
            assert!(matches!(
                claims.prepare_sdk_write(&mut reply),
                Some(WriteClaim::Release(_))
            ));
            let reply: Value = serde_json::from_str(&reply.to_json().unwrap()).unwrap();
            assert_eq!(reply["id"], "old-form");
            assert_eq!(reply["result"]["action"], "cancel");
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(connection, exchange)
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn route_quota_replies_to_the_request_at_each_boundary() {
        const UPDATE: &str = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-session"}}"#;
        const REQUEST: &str = r#"{"jsonrpc":"2.0","id":"trip","method":"session/request_permission","params":{"sessionId":"synthetic-session"}}"#;
        let slots = 2;
        let (frames, bytes) = route_limits(Some(slots));
        let mut exact_bytes = UPDATE.to_owned();
        exact_bytes.extend(std::iter::repeat_n(' ', bytes - UPDATE.len()));
        for (boundary, prefix) in [
            ("count", vec![UPDATE.to_owned(); frames]),
            ("bytes", vec![exact_bytes]),
        ] {
            let (_sdk, peer) = Channel::duplex();
            let claims = Arc::new(Claims::for_slots(slots));
            claims
                .register_route("synthetic-session".into(), 1)
                .unwrap();
            let (wire, agent) = tokio::io::duplex(1024);
            let mut output = BufReader::new(agent).lines();
            let input = prefix.into_iter().chain([REQUEST.to_owned()]).map(Ok);
            let run = drive(
                peer,
                Arc::clone(&claims),
                None,
                futures::stream::iter(input).chain(futures::stream::pending()),
                lines(wire),
                std::future::pending(),
            );
            tokio::pin!(run);
            let reply = tokio::select! {
                result = &mut run => panic!("{boundary}: sibling wire closed: {result:?}"),
                reply = tokio::time::timeout(ADMISSION_BUDGET, output.next_line()) => {
                    reply.expect("the boundary request must receive a correlated reply")
                         .unwrap().unwrap()
                }
            };
            let reply: Value = serde_json::from_str(&reply).unwrap();
            assert_eq!(reply["id"], "trip", "{boundary}");
            assert_eq!(reply["error"]["code"], -32000, "{boundary}");
            assert!(
                !claims.is_draining_overload(),
                "{boundary}: shared wire retired"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn isolated_overload_publishes_held_replies_before_its_own_eof() {
        const UPDATE: &str = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-session"}}"#;
        let conn = super::super::Connection::in_memory(ADMISSION_BUDGET);
        let claims = &conn.permission_claims;
        claims
            .register_route("synthetic-session".into(), 1)
            .unwrap();
        let (mut sdk, peer) = Channel::duplex();
        let (wire, agent) = tokio::io::duplex(1024);
        let (input, mut incoming) = mpsc::unbounded_channel();
        let (resume_sdk, sdk_resuming) = oneshot::channel();
        let run = super::super::finish_sdk_connection(
            drive(
                peer,
                Arc::clone(claims),
                None,
                futures::stream::poll_fn(|cx| incoming.poll_recv(cx)),
                lines(wire),
                async move {
                    sdk_resuming.await.unwrap();
                    while sdk.rx.next().await.is_some() {}
                    Ok(())
                },
            ),
            &conn,
            ADMISSION_BUDGET,
        );
        tokio::pin!(run);
        assert!(futures::poll!(&mut run).is_pending());

        let request = json!({"jsonrpc":"2.0","id":41,"method":"session/request_permission",
            "params":{"sessionId":"synthetic-session"}});
        let pending = claims
            .ingress(TransportFrame::parse_json(&request.to_string()))
            .unwrap()
            .unwrap();
        let (_, pending) = dispatch_marker(pending).dispatch(claims).unwrap();
        assert!(pending.hold());
        for _ in 0..=ROUTE_INGRESS_ENTRIES {
            input.send(Ok(UPDATE.to_owned())).unwrap();
        }

        let sibling_claims = Arc::new(Claims::for_slots(1));
        sibling_claims
            .register_route("synthetic-session".into(), 1)
            .unwrap();
        let (mut sibling_sdk, sibling_peer) = Channel::duplex();
        let (sibling_wire, sibling_agent) = tokio::io::duplex(1024);
        let (sibling_input, mut sibling_incoming) = mpsc::unbounded_channel();
        let sibling = drive(
            sibling_peer,
            Arc::clone(&sibling_claims),
            None,
            futures::stream::poll_fn(|cx| sibling_incoming.poll_recv(cx)),
            lines(sibling_wire),
            async {
                while let Some(frame) = sibling_sdk.rx.next().await {
                    let (_, reply) = dispatch_marker(frame).dispatch(&sibling_claims).unwrap();
                    drop(reply);
                }
                Ok(())
            },
        );
        tokio::pin!(sibling);

        let mut output = BufReader::new(agent).lines();
        let result = tokio::time::timeout(ADMISSION_BUDGET * 2, async {
            tokio::join!(&mut run, async {
                let reply = output
                    .next_line()
                    .await
                    .unwrap()
                    .expect("held reply before EOF");
                let reply: Value = serde_json::from_str(&reply).unwrap();
                assert_eq!(reply["id"], 41);
                assert_eq!(reply["error"]["code"], -32000);
                resume_sdk.send(()).unwrap();
                assert!(output.next_line().await.unwrap().is_none());
            })
        })
        .await
        .expect("the isolated stream must settle and close within the drain deadline");
        assert!(result.0.is_err());
        sibling_input.send(Ok(request.to_string())).unwrap();
        let mut sibling_output = BufReader::new(sibling_agent).lines();
        let reply = tokio::select! {
            result = &mut sibling => panic!("independent stream closed: {result:?}"),
            reply = tokio::time::timeout(ADMISSION_BUDGET, sibling_output.next_line()) => {
                reply.unwrap().unwrap().unwrap()
            }
        };
        let reply: Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
    }

    #[tokio::test(start_paused = true)]
    async fn a_matched_close_settles_at_a_full_response_reserve() {
        let (mut sdk, peer) = Channel::duplex();
        let claims = Arc::new(Claims::new());
        let router = Arc::new(Router::with_claims(ADMISSION_BUDGET, Arc::clone(&claims)));
        let (session, _inbox) = mpsc::channel(1);
        let route = router
            .register(
                "synthetic-session",
                session,
                Arc::new(|| {}),
                Arc::new(|| {}),
            )
            .unwrap();
        let publications = Publications::default();
        let _handoff = publications
            .track_close(
                &RawJsonRpcId::Number(1),
                router
                    .reserve_close("synthetic-session", route.token)
                    .unwrap(),
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .unwrap();
        let ids = 2..(2 + i64::try_from(SDK_INGRESS_ENTRIES).unwrap());
        for id in ids.clone() {
            sdk.tx
                .unbounded_send(TransportFrame::parse_json(
                    &json!({
                        "jsonrpc": "2.0", "id": id, "method": "synthetic/lookup",
                        "params": {"sessionId": "synthetic-session"}
                    })
                    .to_string(),
                ))
                .unwrap();
        }
        sdk.tx.unbounded_send(TransportFrame::parse_json(r#"{"jsonrpc":"2.0","id":1,"method":"session/close","params":{"sessionId":"synthetic-session"}}"#)).unwrap();
        let (wire, peer_input) = tokio::io::duplex(1024);
        let (start, started) = oneshot::channel();
        let (full, at_capacity) = oneshot::channel();
        let (fed, received) = oneshot::channel();
        let frames = std::iter::repeat_n(
            r#"{"jsonrpc":"2.0","id":"1","result":{}}"#,
            SDK_INGRESS_ENTRIES,
        )
        .map(|frame| Ok(frame.to_owned()));
        let input = futures::stream::once(async move {
            started.await.unwrap();
            futures::stream::iter(
                frames.chain(ids.clone().map(|id| Ok(response(id).to_json().unwrap()))),
            )
        })
        .flatten()
        .chain(futures::stream::once(async move {
            full.send(()).unwrap();
            Ok(response(1).to_json().unwrap())
        }))
        .chain(futures::stream::iter([Ok(response(1).to_json().unwrap())]))
        .chain(futures::stream::once(async move {
            fed.send(()).unwrap();
            std::future::pending::<io::Result<String>>().await
        }));
        let queued = peer.tx.clone();
        let sdk = async {
            at_capacity.await.unwrap();
            received.await.unwrap();
            assert_eq!(queued.len(), SDK_INGRESS_ENTRIES + 1);
            for expected in 2..(2 + i64::try_from(SDK_INGRESS_ENTRIES).unwrap()) {
                assert!(
                    matches!(sdk.rx.next().await, Some(TransportFrame::Single(RawJsonRpcMessage::Response(response))) if *response.id() == RawJsonRpcId::Number(expected))
                );
            }
            let close = sdk.rx.try_recv().ok();
            assert!(
                matches!(
                    close,
                    Some(TransportFrame::Single(RawJsonRpcMessage::Response(
                        agent_client_protocol::RawJsonRpcResponse::Error {
                            id: RawJsonRpcId::Number(1),
                            ..
                        }
                    )))
                ),
                "the pending close must receive a correlated local error"
            );
            assert!(
                futures::poll!(sdk.rx.next()).is_pending(),
                "unmatched and duplicate replies must not reach the SDK"
            );
            assert!(!claims.attached("synthetic-session"));
            drop(sdk);
            Ok(())
        };
        let run = Box::pin(drive(
            peer,
            Arc::clone(&claims),
            Some(&publications),
            input,
            lines(wire),
            sdk,
        ));
        let receive = async {
            let mut lines = BufReader::new(peer_input).lines();
            for _ in 0..=SDK_INGRESS_ENTRIES {
                assert!(lines.next_line().await.unwrap().is_some());
            }
            start.send(()).unwrap();
        };
        let (result, ()) =
            tokio::time::timeout(ADMISSION_BUDGET, async { tokio::join!(run, receive) })
                .await
                .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn unscoped_ingress_bounds_keep_a_registered_route_live() {
        let notification = r#"{"jsonrpc":"2.0","method":"synthetic/update"}"#;
        let inputs = std::iter::repeat_n(notification.to_owned(), SDK_INGRESS_ENTRIES + 1);
        let (mut sdk, peer) = Channel::duplex();
        let claims = Arc::new(Claims::new());
        claims.register_route("synthetic-peer".into(), 1).unwrap();
        let (wire, _agent) = tokio::io::duplex(1024);
        let (read_all, done) = oneshot::channel();
        let mut signal = Some(read_all);
        let input = inputs.chain([r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-peer"}}"#.into()]).map(Ok);
        let input = futures::stream::iter(input).chain(futures::stream::poll_fn(move |_| {
            if let Some(signal) = signal.take() {
                signal.send(()).unwrap();
            }
            Poll::Pending
        }));
        let consume = async {
            done.await.unwrap();
            for _ in 0..SDK_INGRESS_ENTRIES {
                sdk.rx.next().await.unwrap();
            }
            assert!(
                matches!(sdk.rx.next().await, Some(TransportFrame::Single(RawJsonRpcMessage::Notification(update))) if update.method.as_ref() == "session/update")
            );
            assert!(futures::poll!(sdk.rx.next()).is_pending());
            drop(sdk);
            Ok(())
        };
        tokio::time::timeout(
            ADMISSION_BUDGET,
            drive(peer, claims, None, input, lines(wire), consume),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn full_unattributed_backlog_refuses_a_late_form_on_the_wire() {
        const FORM_ID: &str = "late-backlog-form";
        let form = json!({
            "jsonrpc": "2.0",
            "id": FORM_ID,
            "method": "elicitation/create",
            "params": {
                "sessionId": "synthetic-late-session",
                "mode": "form",
                "message": "Choose an option",
                "requestedSchema": {"type": "object", "properties": {}}
            }
        })
        .to_string();
        let update = r#"{"jsonrpc":"2.0","method":"synthetic/update"}"#;
        let (mut sdk, peer) = Channel::duplex();
        let claims = Arc::new(Claims::new());
        let publications = Arc::new(Publications::default());
        let (backlog_reached, wait_for_backlog) = oneshot::channel();
        let (release_reader, resume_reader) = oneshot::channel();
        *publications.full_unattributed_backlog_gate.lock() = Some((
            RawJsonRpcId::Str(FORM_ID.into()),
            (backlog_reached, resume_reader),
        ));
        let (start_sdk, sdk_started) = oneshot::channel();
        let sdk = async move {
            tokio::time::timeout(ADMISSION_BUDGET, async move {
                sdk_started.await.unwrap();
                for _ in 0..SDK_INGRESS_ENTRIES {
                    let frame = sdk
                        .rx
                        .next()
                        .await
                        .expect("queued notification reaches SDK");
                    assert!(matches!(
                        frame,
                        TransportFrame::Single(RawJsonRpcMessage::Notification(notification))
                            if notification.method.as_ref() == "synthetic/update"
                    ));
                }
                assert!(
                    sdk.rx.next().await.is_none(),
                    "the late form must not be dispatched to the SDK"
                );
                drop(sdk);
                Ok(())
            })
            .await
            .expect("SDK dispatch and shutdown must finish")
        };
        let (input_tx, mut incoming) = mpsc::unbounded_channel();
        for _ in 0..SDK_INGRESS_ENTRIES {
            input_tx.send(Ok(update.to_owned())).unwrap();
        }
        input_tx.send(Ok(form)).unwrap();
        let input = futures::stream::poll_fn(move |context| incoming.poll_recv(context));
        let (wire, agent) = tokio::io::duplex(1024);
        let mut output = BufReader::new(agent).lines();
        let mut run = Box::pin(drive(
            peer,
            Arc::clone(&claims),
            Some(&publications),
            input,
            lines(wire),
            sdk,
        ));

        tokio::select! {
            result = &mut run => panic!("reader stopped before reaching the full-backlog branch: {result:?}"),
            result = tokio::time::timeout(ADMISSION_BUDGET, wait_for_backlog) => {
                result.expect("reader did not reach the full-backlog branch")
                    .expect("full-backlog gate sender must stay open");
            }
        }
        claims
            .register_route("synthetic-late-session".into(), 1)
            .unwrap();
        release_reader.send(()).unwrap();

        let reply = tokio::select! {
            result = &mut run => panic!("wire stopped before replying to the form: {result:?}"),
            reply = tokio::time::timeout(ADMISSION_BUDGET, output.next_line()) => {
                reply.expect("late form must receive a wire reply").unwrap().unwrap()
            }
        };
        drop(input_tx);
        start_sdk.send(()).unwrap();
        tokio::time::timeout(ADMISSION_BUDGET, &mut run)
            .await
            .expect("reader and SDK bridge must finish")
            .unwrap();

        let reply: Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["id"], FORM_ID);
        assert_eq!(reply["result"]["action"], "cancel");
        assert!(
            tokio::time::timeout(ADMISSION_BUDGET, output.next_line())
                .await
                .expect("wire must close after the single refusal")
                .unwrap()
                .is_none(),
            "the same connection must receive exactly one refusal"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn valid_permission_waits_for_its_full_inbox() {
        let mut admission = Admission::new();
        for _ in 0..admission.inbox.max_capacity() {
            admission
                .router
                .route_update("synthetic-session", json!({}))
                .await;
        }
        let target = json!({"jsonrpc":"2.0","id":1,"method":"session/request_permission",
            "params":{"sessionId":"synthetic-session","toolCall":{"toolCallId":"synthetic-tool"},
                "options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]}});
        let marker = dispatch_marker(
            admission
                .claims
                .ingress(TransportFrame::parse_json(&target.to_string()))
                .unwrap()
                .unwrap(),
        );
        let (request, reply) = marker.dispatch(&admission.claims).unwrap();
        let deliver = admission
            .router
            .route_permission(&request, PermissionResponder::Fleet(reply));
        tokio::pin!(deliver);
        assert!(
            futures::poll!(deliver.as_mut()).is_pending(),
            "a valid request waits for space"
        );
        assert!(admission.writer.try_recv().is_err(), "no early reply");
        assert!(matches!(
            admission.inbox.recv().await,
            Some(Inbound::Update(_))
        ));
        tokio::time::timeout(ADMISSION_BUDGET, deliver)
            .await
            .unwrap();
        while let Ok(message) = admission.inbox.try_recv() {
            if let Inbound::Permission(_, _, _) = message {
                return;
            }
        }
        panic!("missing valid permission request");
    }

    #[tokio::test(start_paused = true)]
    async fn unmatched_responses_do_not_consume_healthy_reply_credit() {
        response_credit(ExtraResponses::Unknown).await;
    }

    #[tokio::test(start_paused = true)]
    async fn duplicate_responses_do_not_consume_healthy_reply_credit() {
        response_credit(ExtraResponses::Duplicate).await;
    }

    #[tokio::test(start_paused = true)]
    async fn r4_matched_responses_settle_in_order_at_count_and_byte_limits() {
        response_credit(ExtraResponses::Matched).await;
        response_credit(ExtraResponses::MatchedBytes).await;
    }

    #[tokio::test(start_paused = true)]
    async fn r1_response_pressure_preserves_a_sibling_routes_reply() {
        response_credit(ExtraResponses::SplitRoutes).await;
    }

    #[derive(Clone, Copy)]
    enum ExtraResponses {
        Unknown,
        Duplicate,
        Matched,
        MatchedBytes,
        SplitRoutes,
    }

    #[tokio::test(start_paused = true)]
    async fn outbound_cap_refusal_settles_the_unqueued_native_close() {
        let claims = Arc::new(Claims::new());
        let router = Arc::new(Router::with_claims(ADMISSION_BUDGET, Arc::clone(&claims)));
        let (inbox, _actor) = mpsc::channel(1);
        let route = router
            .register("closing", inbox, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let publications = Publications::default();
        let id = i64::try_from(MAX_OUTBOUND_REQUESTS).unwrap();
        for slot in 0..id {
            assert!(
                claims
                    .admit_outbound(&RawJsonRpcId::Number(slot), None, false)
                    .unwrap()
            );
        }
        let _handoff = publications
            .track_close(
                &RawJsonRpcId::Number(id),
                router.reserve_close("closing", route.token).unwrap(),
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .unwrap();
        let (mut sdk, peer) = Channel::duplex();
        let frame = json!({"jsonrpc":"2.0","method":"session/close","id":id,
            "params":{"sessionId":"closing"}});
        sdk.tx
            .unbounded_send(TransportFrame::parse_json(&frame.to_string()))
            .unwrap();
        let (wire, _agent) = tokio::io::duplex(1024);
        let live = Arc::clone(&claims);
        let consume = async move {
            let TransportFrame::Single(RawJsonRpcMessage::Response(response)) =
                sdk.rx.next().await.unwrap()
            else {
                panic!("expected a local close refusal");
            };
            assert_eq!(*response.id(), RawJsonRpcId::Number(id));
            assert!(matches!(
                response,
                agent_client_protocol::RawJsonRpcResponse::Error { .. }
            ));
            assert!(
                !live.attached("closing"),
                "a definitive local refusal must settle its reservation"
            );
            drop(sdk);
            Ok(())
        };
        tokio::time::timeout(
            ADMISSION_BUDGET,
            drive(
                peer,
                Arc::clone(&claims),
                Some(&publications),
                futures::stream::pending(),
                lines(wire),
                consume,
            ),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn r2_saturated_stream_spills_placement_and_keeps_existing_rpcs_live() {
        use crate::connection::{Connection, tests::serve_in_memory};
        use crate::pool::{Placement, Pool};
        use crate::session::{Tuning, open_test_session};
        use fleet_core::model::{HarnessKind, PermissionMode};
        use fleet_harness::{HarnessSession as _, SessionSpec};
        use tokio::io::AsyncWriteExt as _;
        use tokio::time::Instant;

        let (sdk, peer) = Channel::duplex();
        let (mut sdk_rx, sdk_tx) = sdk.into_parts();
        let saturated = Connection::in_memory(ADMISSION_BUDGET);
        let claims = Arc::clone(&saturated.permission_claims);
        let pool = Pool::with_test_connection(Arc::clone(&saturated));
        let (to_agent, second_input) = tokio::io::duplex(4096);
        let (from_agent, mut second_output) = tokio::io::duplex(4096);
        let (second, serve) = serve_in_memory(ADMISSION_BUDGET, to_agent, from_agent);
        pool.add_test_connection(Arc::clone(&second));
        let (wire, agent) = tokio::io::duplex(1024);
        let (send, mut input) = mpsc::unbounded_channel();
        let (stop, mut sdk_done) = oneshot::channel();
        let (received, mut replies) = mpsc::channel(1);
        let sdk = async move {
            loop {
                tokio::select! {
                    _ = &mut sdk_done => return Ok(()),
                    frame = sdk_rx.next() => received.send(frame.unwrap()).await.unwrap(),
                }
            }
        };
        let capacity = MAX_OUTBOUND_REQUESTS;
        let request = |id| {
            TransportFrame::parse_json(
                &json!({"jsonrpc":"2.0","id":id,
                    "method":"session/set_mode","params":{"sessionId":"synthetic-peer"}
                })
                .to_string(),
            )
        };
        let peer_work = async {
            let mut output = BufReader::new(agent).lines();
            for id in 1..=capacity {
                sdk_tx.unbounded_send(request(id)).unwrap();
                let frame: Value =
                    serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(frame["id"], id);
            }
            let slot = pool
                .acquire(Placement {
                    agent: &saturated.agent,
                    routed: false,
                    mode: PermissionMode::Ask,
                    env: Vec::new(),
                    inherited: crate::env::InheritedEnv::Vars(Vec::new()),
                    plugins: None,
                    native: None,
                    deadline: Instant::now() + ADMISSION_BUDGET,
                    model_choice: None,
                })
                .await
                .unwrap();
            assert!(Arc::ptr_eq(slot.connection(), &second));
            let (result, ()) = tokio::join!(serve, async {
                let second_peer = async {
                    let mut lines = BufReader::new(second_input).lines();
                    for (method, result) in [
                        ("initialize", json!({"protocolVersion":1})),
                        ("session/new", json!({"sessionId":"synthetic-new"})),
                    ] {
                        let request: Value =
                            serde_json::from_str(&lines.next_line().await.unwrap().unwrap())
                                .unwrap();
                        assert_eq!(request["method"], method);
                        let reply = json!({"jsonrpc":"2.0","id":request["id"],"result":result});
                        second_output
                            .write_all(format!("{reply}\n").as_bytes())
                            .await
                            .unwrap();
                    }
                };
                let open_new = async {
                    let mut spec = SessionSpec::new(
                        fleet_core::SessionId::new(),
                        HarnessKind::Acp,
                        std::env::temp_dir(),
                    );
                    spec.permission_mode = PermissionMode::Ask;
                    let (sink, _events) = fleet_harness::sink::channel(8);
                    let tuning = Tuning {
                        new_session_timeout: ADMISSION_BUDGET,
                        compact_timeout: ADMISSION_BUDGET,
                        cancel_grace: ADMISSION_BUDGET,
                        close_timeout: ADMISSION_BUDGET,
                        emit_replay: false,
                    };
                    let opened = open_test_session(slot, spec, sink, tuning, None)
                        .await
                        .unwrap();
                    assert_eq!(opened.native_ref().id.as_deref(), Some("synthetic-new"));
                };
                tokio::join!(second_peer, open_new);
                second_output.shutdown().await.unwrap();
            });
            result.unwrap();
            for excess in [capacity + 1, capacity + 2] {
                sdk_tx.unbounded_send(request(excess)).unwrap();
                tokio::select! {
                    line = output.next_line() => panic!("an excess request reached the peer: {line:?}"),
                    frame = replies.recv() => {
                        assert!(matches!(frame, Some(TransportFrame::Single(RawJsonRpcMessage::Response(
                            agent_client_protocol::RawJsonRpcResponse::Error { id: RawJsonRpcId::Number(id), .. }
                        ))) if usize::try_from(id).unwrap() == excess));
                    }
                }
            }
            send.send(Ok(json!({"jsonrpc":"2.0","id":1,"result":{}}).to_string()))
                .unwrap();
            assert!(
                matches!(replies.recv().await, Some(TransportFrame::Single(RawJsonRpcMessage::Response(response)))
                    if *response.id() == RawJsonRpcId::Number(1))
            );
            sdk_tx.unbounded_send(request(capacity + 3)).unwrap();
            let frame: Value =
                serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(frame["id"], capacity + 3);
            assert!(saturated.is_draining());
            stop.send(()).unwrap();
            drop(sdk_tx);
        };
        let stream = futures::stream::poll_fn(|cx| input.poll_recv(cx));
        let (result, ()) = Box::pin(tokio::time::timeout(ADMISSION_BUDGET, async {
            tokio::join!(
                drive(peer, claims, None, stream, lines(wire), sdk),
                peer_work
            )
        }))
        .await
        .unwrap();
        result.unwrap();
    }

    async fn response_credit(extra: ExtraResponses) {
        let (sdk, peer) = Channel::duplex();
        let (mut sdk_rx, sdk_tx) = sdk.into_parts();
        let claims = Arc::new(if matches!(extra, ExtraResponses::SplitRoutes) {
            Claims::for_slots(2)
        } else {
            Claims::new()
        });
        claims.register_route("synthetic-peer".into(), 1).unwrap();
        claims
            .register_route("synthetic-sibling".into(), 2)
            .unwrap();
        let (wire, agent) = tokio::io::duplex(1024);
        let (first, input) = oneshot::channel();
        let (read_all, done) = oneshot::channel();
        let mut signal = Some(read_all);
        let (full, at_capacity) = oneshot::channel();
        let mut full = Some(full);
        let (submitted, reserve) = match extra {
            ExtraResponses::Matched => (SDK_INGRESS_ENTRIES + 1, Some(SDK_INGRESS_ENTRIES)),
            ExtraResponses::MatchedBytes => (65, Some(63)),
            ExtraResponses::SplitRoutes => (33, Some(31)),
            _ => (2, None),
        };
        let reply = |id| json!({"jsonrpc":"2.0","id":id,"result":{}}).to_string();
        let input = futures::stream::once(async move { input.await.unwrap() })
            .flat_map(move |()| {
                let responses = match extra {
                    ExtraResponses::Matched => (1..=submitted).map(reply).collect::<Vec<_>>(),
                    ExtraResponses::MatchedBytes => (1..=submitted)
                        .map(|id| {
                            json!({"jsonrpc":"2.0","id":id,"result":"x".repeat(1024 * 1024)})
                                .to_string()
                        })
                        .collect(),
                    ExtraResponses::SplitRoutes => {
                        let last = reserve.unwrap();
                        let sized = |id, bytes| {
                            json!({"jsonrpc":"2.0","id":id,"result":"x".repeat(bytes)}).to_string()
                        };
                        let mut frames = (1..last)
                            .map(|id| sized(id, 1024 * 1024))
                            .collect::<Vec<_>>();
                        let used = frames.iter().map(String::len).sum::<usize>();
                        frames.push(sized(last, 32 * 1024 * 1024 - used - sized(last, 0).len()));
                        frames.push(sized(last + 1, 32 * 1024 * 1024 - sized(last + 1, 0).len()));
                        frames.push(reply(submitted));
                        frames
                    }
                    ExtraResponses::Unknown | ExtraResponses::Duplicate => {
                        let unwanted = if matches!(extra, ExtraResponses::Duplicate) {
                            1
                        } else {
                            99
                        };
                        std::iter::once(reply(1))
                            .chain(std::iter::repeat_n(reply(unwanted), SDK_INGRESS_ENTRIES))
                            .chain(std::iter::once(reply(2)))
                            .collect()
                    }
                };
                futures::stream::iter(responses.into_iter().enumerate())
            })
            .map(move |(index, frame)| {
                if reserve == Some(index)
                    && let Some(full) = full.take()
                {
                    full.send(()).unwrap();
                }
                Ok(frame)
            })
            .chain(futures::stream::poll_fn(move |_| {
                if let Some(signal) = signal.take() {
                    signal.send(()).unwrap();
                }
                Poll::Pending
            }));
        let queued = peer.tx.clone();
        let sdk = async move {
            if let Some(reserve) = reserve {
                at_capacity.await.unwrap();
                done.await
                    .expect("the reader must not block on a full response reserve");
                assert_eq!(queued.len(), submitted);
                assert!(submitted > reserve);
            } else {
                done.await.unwrap();
            }
            for expected in 1..=submitted {
                let frame = sdk_rx.next().await.unwrap();
                let TransportFrame::Single(RawJsonRpcMessage::Response(response)) = frame else {
                    panic!("expected a matched response");
                };
                assert_eq!(
                    *response.id(),
                    RawJsonRpcId::Number(i64::try_from(expected).unwrap())
                );
                let sibling = matches!(extra, ExtraResponses::SplitRoutes) && expected == submitted;
                if !sibling && reserve.is_some_and(|reserve| expected > reserve) {
                    assert!(
                        matches!(response, agent_client_protocol::RawJsonRpcResponse::Error { error, .. }
                        if serde_json::to_value(&error).unwrap()["data"] == json!({"route":1}))
                    );
                } else {
                    assert!(matches!(
                        response,
                        agent_client_protocol::RawJsonRpcResponse::Result { .. }
                    ));
                }
            }
            assert!(futures::poll!(sdk_rx.next()).is_pending());
            Ok(())
        };
        let (result, ()) = tokio::time::timeout(ADMISSION_BUDGET, async {
            tokio::join!(drive(peer, claims, None, input, lines(wire), sdk), async {
                let mut output = BufReader::new(agent).lines();
                for id in 1..=submitted {
                    let session = if matches!(extra, ExtraResponses::SplitRoutes) && id == submitted
                    {
                        "synthetic-sibling"
                    } else {
                        "synthetic-peer"
                    };
                    let frame = json!({"jsonrpc":"2.0","id":id,"method":"session/set_mode",
                        "params":{"sessionId":session}});
                    sdk_tx
                        .unbounded_send(TransportFrame::parse_json(&frame.to_string()))
                        .unwrap();
                    assert!(output.next_line().await.unwrap().is_some());
                }
                if matches!(extra, ExtraResponses::Matched) {
                    sdk_tx.unbounded_send(TransportFrame::parse_json(
                        r#"{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":1}}"#,
                    )).unwrap();
                    assert!(output.next_line().await.unwrap().is_some());
                }
                first.send(()).unwrap();
                drop(sdk_tx);
            })
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn sdk_ingress_accepts_a_stall_recovery_burst() {
        let burst = 3000;
        let claims = Arc::new(Claims::new());
        claims.register_route("synthetic-peer".into(), 1).unwrap();
        let (queued, resume) = oneshot::channel();
        let (consumed, finish) = oneshot::channel();
        let (mut sdk, peer) = Channel::duplex();
        let (wire, _agent) = tokio::io::duplex(1024);
        let notifications = (0..burst).map(|number| {
            Ok(json!({"jsonrpc":"2.0","method":"session/update","params":{
                "sessionId":"synthetic-peer","update":{"number":number}
            }})
            .to_string())
        });
        let mut queued = Some(queued);
        let input =
            futures::stream::iter(notifications).chain(futures::stream::poll_fn(move |_| {
                if let Some(queued) = queued.take() {
                    let _ = queued.send(());
                }
                Poll::Pending
            }));
        let consumer = async {
            resume
                .await
                .expect("the reader must accept the burst while dispatch is stalled");
            for number in 0..burst {
                let Some(TransportFrame::Single(RawJsonRpcMessage::Notification(update))) =
                    sdk.rx.next().await
                else {
                    panic!("missing queued session update");
                };
                assert_eq!(
                    update.params.unwrap().into_value()["update"]["number"],
                    number
                );
            }
            drop(sdk);
            consumed.send(()).unwrap();
        };
        let (result, ()) = tokio::time::timeout(ADMISSION_BUDGET, async {
            tokio::join!(
                drive(peer, claims, None, input, lines(wire), async {
                    finish.await.unwrap();
                    Ok(())
                }),
                consumer
            )
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_claim_budget_keeps_pooled_ingress_moving() {
        let claims = Arc::new(Claims::for_slots(2));
        let router = Router::with_claims(ADMISSION_BUDGET, Arc::clone(&claims));
        let (route_a, mut inbox_a) = mpsc::channel(1);
        let (route_b, mut inbox_b) = mpsc::channel(1);
        for (session, inbox) in [("synthetic-a", route_a), ("synthetic-b", route_b)] {
            router
                .register(session, inbox, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap();
        }
        let capacity = 2 * claims::MAX_LIVE_CLAIMS;
        let permission = |id, session| {
            json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
                "sessionId":session, "toolCall":{"toolCallId":"synthetic-tool"}, "options":[]
            }})
        };
        let reserve = 2 * claims::REFUSAL_CLAIMS;
        let input = (0..capacity + reserve)
            .map(|id| permission(id, if id % 2 == 0 { "synthetic-a" } else { "synthetic-b" }))
            .chain([
                json!({"jsonrpc":"2.0", "method":"session/update", "params":{"sessionId":"synthetic-b"}}),
                json!({"jsonrpc":"2.0", "method":"$/cancel_request", "params":{"requestId":1}}),
            ])
            .map(|frame| Ok(frame.to_string()));
        let (mut sdk, peer) = Channel::duplex();
        let (wire, agent) = tokio::io::duplex(1024);
        let (stop, sdk_done) = oneshot::channel();
        let (written, ready) = oneshot::channel();
        sdk.tx
            .unbounded_send(TransportFrame::parse_json(
                r#"{"jsonrpc":"2.0","id":"synthetic-outbound","method":"synthetic/lookup"}"#,
            ))
            .unwrap();
        let input = futures::stream::once(async move {
            ready.await.unwrap();
            futures::stream::iter(input)
        })
        .flatten()
        .chain(futures::stream::pending());
        let started = tokio::time::Instant::now();
        let joined = tokio::time::timeout(ADMISSION_BUDGET * 2, async {
            tokio::join!(
                drive(peer, Arc::clone(&claims), None, input, lines(wire), async {
                    sdk_done.await.unwrap();
                    Ok(())
                }),
                async {
                    let mut output = BufReader::new(agent).lines();
                    let request: Value = serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
                    assert_eq!(request["id"], "synthetic-outbound");
                    written.send(()).unwrap();
                    let mut held = Vec::new();
                    for _ in 0..capacity {
                        let frame = sdk.rx.next().await.expect("reader stopped before the budget filled");
                        held.push(dispatch_marker(frame).dispatch(&claims).unwrap().1);
                    }
                    for _ in 0..reserve {
                        let refused = sdk.rx.next().await.expect("over-budget request stopped the reader");
                        let (request, responder) = dispatch_marker(refused).dispatch(&claims).unwrap();
                        router.route_permission(&request, PermissionResponder::Fleet(responder)).await;
                    }
                    assert!(matches!(inbox_a.try_recv(), Ok(Inbound::PermissionRefused(_))));
                    assert!(matches!(inbox_b.try_recv(), Ok(Inbound::PermissionRefused(_))));
                    let Some(TransportFrame::Single(RawJsonRpcMessage::Notification(update))) = sdk.rx.next().await else {
                        panic!("missing pooled peer update")
                    };
                    assert_eq!(update.method.as_ref(), "session/update");
                    router.route_update("synthetic-b", json!({"number":1})).await;
                    assert!(matches!(inbox_b.try_recv(), Ok(Inbound::Update(update)) if update["number"] == 1));
                    dispatch_marker(sdk.rx.next().await.unwrap()).dispatch(&claims);
                    assert!(held[1].is_cancelled());
                    assert!(!held[0].is_cancelled());
                    for id in (capacity..capacity + reserve).chain([1]) {
                        let refusal: Value = serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
                        assert_eq!(refusal["id"], id);
                        assert_eq!(refusal["result"]["outcome"]["outcome"], "cancelled");
                    }
                    assert_eq!(started.elapsed(), Duration::ZERO);
                    claims.lose_all();
                    stop.send(()).unwrap();
                    drop(sdk);
                }
            )
        }).await.expect("pooled ingress stalled");
        joined.0.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn route_ingress_exhaustion_refuses_the_check_and_preserves_its_peer() {
        check_route_ingress_exhaustion(true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn notification_overflow_seals_only_its_route() {
        check_route_ingress_exhaustion(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn duplicate_at_route_ingress_limit_leaves_original_live() {
        let claims = Arc::new(Claims::for_slots(2));
        let (entries, _) = route_limits(claims.pooled_slots());
        claims
            .register_route("synthetic-stalled".into(), 1)
            .unwrap();
        claims
            .register_route("synthetic-healthy".into(), 2)
            .unwrap();
        let (mut sdk, peer) = Channel::duplex();
        let (wire, _agent) = tokio::io::duplex(1024);
        let check = json!({"jsonrpc":"2.0", "id":7, "method":"session/request_permission", "params":{
            "sessionId":"synthetic-stalled", "toolCall":{"toolCallId":"synthetic-tool"}, "options":[]
        }}).to_string();
        let update = |session| {
            json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                "sessionId":session, "update":{}
            }})
            .to_string()
        };
        let input = std::iter::once(check.clone())
            .chain((1..entries).map(|_| update("synthetic-stalled")))
            .chain([check, update("synthetic-healthy")]);
        let (read_all, done) = oneshot::channel();
        let mut signal = Some(read_all);
        let input =
            futures::stream::iter(input.map(Ok)).chain(futures::stream::poll_fn(move |_| {
                if let Some(signal) = signal.take() {
                    signal.send(()).unwrap();
                }
                Poll::Pending
            }));
        let (stop, sdk_done) = oneshot::channel();
        let (result, ()) = tokio::time::timeout(ADMISSION_BUDGET, async {
            tokio::join!(drive(peer, Arc::clone(&claims), None, input, lines(wire), async {
                sdk_done.await.unwrap();
                Ok(())
            }), async {
                done.await.unwrap();
                assert_eq!(claims.publication_for(7), Some(false), "the original is still pending");
                for _ in 0..entries {
                    sdk.rx.next().await.unwrap();
                }
                assert!(matches!(sdk.rx.next().await, Some(TransportFrame::Single(RawJsonRpcMessage::Notification(update)))
                    if update.params.as_ref().is_some_and(|params| params.clone().into_value()["sessionId"] == "synthetic-healthy")));
                stop.send(()).unwrap();
                drop(sdk);
            })
        }).await.unwrap();
        result.unwrap();
    }

    async fn check_route_ingress_exhaustion(request: bool) {
        let claims = Arc::new(Claims::for_slots(2));
        let (entries, _) = route_limits(claims.pooled_slots());
        claims
            .register_route("synthetic-stalled".into(), 1)
            .unwrap();
        claims
            .register_route("synthetic-healthy".into(), 2)
            .unwrap();
        let (mut sdk, peer) = Channel::duplex();
        let (wire, agent) = tokio::io::duplex(1024);
        let update = |session, number| {
            json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                "sessionId":session, "update":{"number":number}
            }})
            .to_string()
        };
        let check = json!({"jsonrpc":"2.0", "id": "synthetic-excess", "method":"session/request_permission", "params":{
            "sessionId":"synthetic-stalled", "toolCall":{"toolCallId":"synthetic-tool"}, "options":[]
        }}).to_string();
        let overflow = if request {
            check
        } else {
            update("synthetic-stalled", entries)
        };
        let input = (0..entries)
            .map(|number| update("synthetic-stalled", number))
            .chain([overflow, update("synthetic-healthy", 1)])
            .map(Ok);
        let (read_all, done) = oneshot::channel();
        let mut signal = Some(read_all);
        let input = futures::stream::iter(input).chain(futures::stream::poll_fn(move |_| {
            if let Some(signal) = signal.take() {
                signal.send(()).unwrap();
            }
            Poll::Pending
        }));
        let (stop, sdk_done) = oneshot::channel();
        let (result, ()) = tokio::time::timeout(ADMISSION_BUDGET, async {
            tokio::join!(
                drive(peer, Arc::clone(&claims), None, input, lines(wire), async {
                    sdk_done.await.unwrap();
                    Ok(())
                }),
                async {
                    done.await.unwrap();
                    if request {
                        let mut output = BufReader::new(agent).lines();
                        let reply: Value = serde_json::from_str(&output.next_line().await.unwrap().expect("correlated route refusal")).unwrap();
                        assert_eq!(reply["id"], "synthetic-excess");
                        assert_eq!(reply["error"]["code"], -32000);
                    }
                    for _ in 0..entries {
                        assert!(matches!(sdk.rx.next().await, Some(TransportFrame::Single(RawJsonRpcMessage::Notification(update))) if update.method.as_ref() == "session/update"));
                    }
                    assert!(matches!(sdk.rx.next().await, Some(TransportFrame::Single(RawJsonRpcMessage::Notification(seal))) if seal.method.as_ref() == ROUTE_OVERFLOW));
                    assert!(matches!(sdk.rx.next().await, Some(TransportFrame::Single(RawJsonRpcMessage::Notification(update))) if update.params.as_ref().is_some_and(|params| params.clone().into_value()["sessionId"] == "synthetic-healthy")));
                    stop.send(()).unwrap();
                    drop(sdk);
                }
            )
        }).await.expect("route overload did not settle while SDK dispatch was paused");
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn refusal_credit_exhaustion_seals_only_its_route() {
        let conn = super::super::Connection::in_memory_pooled(ADMISSION_BUDGET);
        let claims = &conn.permission_claims;
        let (mut sdk, peer) = Channel::duplex();
        let (stalled, _stalled_inbox) = mpsc::channel(1);
        let (healthy, mut healthy_inbox) = mpsc::channel(1);
        for (session, inbox) in [
            ("synthetic-stalled", stalled),
            ("synthetic-healthy", healthy),
        ] {
            conn.router
                .register(session, inbox, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap();
        }
        let (wire, agent) = tokio::io::duplex(1024);
        let (send, mut input) = mpsc::unbounded_channel();
        let mut run = Box::pin(drive(
            peer,
            Arc::clone(claims),
            None,
            futures::stream::poll_fn(|cx| input.poll_recv(cx)),
            lines(wire),
            std::future::pending(),
        ));
        assert!(futures::poll!(&mut run).is_pending());

        let request = |id: Value, session: &str| {
            json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
                "sessionId":session, "toolCall":{"toolCallId":"synthetic-tool"}, "options":[]
            }})
            .to_string()
        };
        let mut pending = Vec::new();
        let capacity = claims::MAX_LIVE_CLAIMS + claims::REFUSAL_CLAIMS;
        for id in 0..capacity {
            let claim = claims
                .ingress(TransportFrame::parse_json(&request(
                    json!(id),
                    "synthetic-stalled",
                )))
                .unwrap()
                .unwrap();
            let (_, reply) = dispatch_marker(claim).dispatch(claims).unwrap();
            assert_eq!(reply.over_budget, id >= claims::MAX_LIVE_CLAIMS);
            pending.push(reply);
        }
        let mut output = BufReader::new(agent).lines();
        send.send(Ok(request(json!("synthetic-excess"), "synthetic-stalled")))
            .unwrap();
        send.send(Ok(request(json!("synthetic-sealed"), "synthetic-stalled")))
            .unwrap();
        send.send(Ok(request(
            json!("synthetic-healthy-check"),
            "synthetic-healthy",
        )))
        .unwrap();
        send.send(Ok(
            json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                "sessionId":"synthetic-healthy", "update":{"number":1}
            }})
            .to_string(),
        ))
        .unwrap();
        let peer = async {
            let line = output
                .next_line()
                .await
                .unwrap()
                .expect("correlated overload reply");
            let overload: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(overload["id"], "synthetic-excess");
            assert_eq!(overload["error"]["code"], -32000);
            assert!(pending.iter().all(PermissionReply::is_cancelled));
            let Some(TransportFrame::Single(RawJsonRpcMessage::Notification(seal))) =
                sdk.rx.next().await
            else {
                panic!("missing route overload marker");
            };
            assert_eq!(seal.method.as_ref(), ROUTE_OVERFLOW);
            let (healthy, reply) = dispatch_marker(sdk.rx.next().await.unwrap())
                .dispatch(claims)
                .unwrap();
            assert_eq!(healthy["sessionId"], "synthetic-healthy");
            assert!(!reply.over_budget);
            reply
                .respond(Ok(RequestPermissionResponse::new(
                    RequestPermissionOutcome::Cancelled,
                )))
                .unwrap();
            let Some(TransportFrame::Single(RawJsonRpcMessage::Notification(update))) =
                sdk.rx.next().await
            else {
                panic!("missing healthy peer's update");
            };
            assert_eq!(update.method.as_ref(), "session/update");
            conn.router
                .route_update("synthetic-healthy", json!({"number":1}))
                .await;
            assert!(
                matches!(healthy_inbox.try_recv(), Ok(Inbound::Update(update)) if update["number"] == 1)
            );
            for id in (0..capacity)
                .map(|id| json!(id))
                .chain([json!("synthetic-healthy-check")])
            {
                let reply: Value =
                    serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(reply["id"], id);
                if id == "synthetic-healthy-check" {
                    assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
                } else {
                    assert_eq!(reply["error"]["code"], -32000);
                }
            }
        };
        tokio::select! {
            result = &mut run => panic!("scoped overload closed the wire: {result:?}"),
            result = tokio::time::timeout(ADMISSION_BUDGET, peer) => result.unwrap(),
        }
        assert!(!conn.is_dead());
    }

    #[tokio::test(start_paused = true)]
    async fn saturated_refusals_publish_one_ordered_batch_while_peer_progresses() {
        let mut admission = Admission::new();
        let (peer, mut updates) = mpsc::channel(1);
        admission
            .router
            .register("synthetic-peer", peer, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        admission.send(1, "synthetic-tool", true).await;
        let Ok(Inbound::Permission(request, responder, _charge)) = admission.inbox.try_recv()
        else {
            panic!("missing candidate")
        };
        let watch = &request.watch;
        let _pause = watch.prepare();

        for id in 2..=17 {
            admission.send(id, "synthetic-tool", false).await;
        }
        assert!(
            admission.writer.try_recv().is_err(),
            "the held prefix has not published"
        );
        admission
            .router
            .route_update("synthetic-peer", json!({"progress":true}))
            .await;
        assert!(
            matches!(updates.try_recv(), Ok(Inbound::Update(update)) if update["progress"] == true)
        );
        admission.send(18, "synthetic-tool", false).await;
        let batch = admission.batch();
        assert_eq!(
            batch
                .iter()
                .map(|reply| reply["id"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            (2..=18).collect::<Vec<_>>()
        );
        assert_eq!(batch[16]["result"]["outcome"]["outcome"], "cancelled");
        assert!(
            watch
                .enqueue(&mut Vec::new(), || responder
                    .respond_with_result(Ok(allow_once())))
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn earlier_fleet_allow_publishes_before_later_same_tool_refusal() {
        let mut admission = Admission::new();
        admission.send(1, "synthetic-tool", true).await;
        let Ok(Inbound::Permission(request, responder, _charge)) = admission.inbox.try_recv()
        else {
            panic!("missing candidate")
        };
        let watch = &request.watch;
        let _pause = watch.prepare();
        watch
            .enqueue(&mut Vec::new(), || {
                responder.respond_with_result(Ok(allow_once()))
            })
            .unwrap()
            .unwrap();
        admission.send(2, "synthetic-tool", false).await;
        assert_eq!(
            admission.batch()[0]["result"]["outcome"]["optionId"],
            "synthetic-allow"
        );
        assert_eq!(admission.batch()[0]["id"], 2);
    }

    #[tokio::test(start_paused = true)]
    async fn unrelated_fleet_refusal_does_not_wait_for_a_candidate() {
        let mut admission = Admission::new();
        admission.send(1, "synthetic-tool", true).await;
        let Ok(Inbound::Permission(request, responder, _charge)) = admission.inbox.try_recv()
        else {
            panic!("missing candidate")
        };
        let watch = &request.watch;
        let _pause = watch.prepare();
        admission.send(2, "synthetic-other", false).await;
        assert_eq!(admission.batch()[0]["id"], 2);
        watch
            .enqueue(&mut Vec::new(), || {
                responder.respond_with_result(Ok(allow_once()))
            })
            .unwrap()
            .unwrap();
        assert_eq!(admission.batch()[0]["id"], 1);
    }

    #[tokio::test(start_paused = true)]
    async fn held_refusals_expire_without_the_actor_reaching_commit() {
        let mut admission = Admission::new();
        admission.send(1, "synthetic-tool", true).await;
        let Ok(Inbound::Permission(request, mut_responder, _charge)) = admission.inbox.try_recv()
        else {
            panic!("missing candidate")
        };
        let watch = &request.watch;
        let _pause = watch.prepare();
        let first_refusal = tokio::time::Instant::now();
        admission.send(2, "synthetic-tool", false).await;
        tokio::time::advance(ADMISSION_BUDGET / 2).await;
        admission.send(3, "synthetic-tool", false).await;
        assert!(admission.writer.try_recv().is_err());
        let entry = tokio::time::timeout(2 * ADMISSION_BUDGET, admission.writer.recv())
            .await
            .expect("expiry did not publish")
            .unwrap();
        assert_eq!(first_refusal.elapsed(), ADMISSION_BUDGET);
        let mut frames = std::iter::once(entry.first).chain(entry.following);
        for id in 2..=3 {
            let Some(Frame::Permission(reply)) = frames.next() else {
                panic!("missing ordered refusal")
            };
            let (frame, _) = admission.claims.prepare_permission_write(reply).unwrap();
            let reply: Value = serde_json::from_str(&frame.to_json().unwrap()).unwrap();
            assert_eq!(reply["id"], id);
        }
        assert!(frames.next().is_none());
        let mut responder = Some(mut_responder);
        assert!(
            watch
                .enqueue(&mut Vec::new(), || responder
                    .take()
                    .unwrap()
                    .respond_with_result(Ok(allow_once())))
                .is_none()
        );
        assert!(
            responder.is_some(),
            "the candidate can still go to the person"
        );
    }

    fn claims_for_responses() -> Claims {
        let claims = Claims::new();
        for id in 0..=4 {
            assert!(
                claims
                    .claim(&agent_client_protocol::RawJsonRpcId::Number(id))
                    .unwrap()
                    .is_some()
            );
        }
        claims
    }

    fn response(id: i64) -> TransportFrame {
        TransportFrame::parse_json(&format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{}}}}"#))
    }

    fn batch() -> Entry {
        Entry {
            first: Frame::Sdk(response(1)),
            following: vec![Frame::Sdk(response(2)), Frame::Sdk(response(3))],
            _sdk_credit: None,
        }
    }

    fn lines(writer: impl AsyncWrite) -> impl Sink<String, Error = io::Error> {
        futures::SinkExt::<String>::sink_map_err(
            FramedWrite::new(writer, LinesCodec::new()),
            super::super::codec_error,
        )
    }

    struct ReadyBarrier<'a> {
        ready: oneshot::Receiver<()>,
        output: &'a mut Vec<String>,
    }

    impl Sink<String> for ReadyBarrier<'_> {
        type Error = io::Error;

        fn poll_ready(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            pin!(&mut self.ready)
                .poll(cx)
                .map(|result| result.map_err(io::Error::other))
        }

        fn start_send(self: std::pin::Pin<&mut Self>, frame: String) -> io::Result<()> {
            self.get_mut().output.push(frame);
            Ok(())
        }

        fn poll_flush(self: std::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: std::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn close_expiring_while_the_sink_is_unready_never_reaches_it() {
        const SESSION: &str = "synthetic-session";
        let claims = Arc::new(Claims::new());
        let router = Arc::new(Router::with_claims(ADMISSION_BUDGET, Arc::clone(&claims)));
        let (old, _old_inbox) = mpsc::channel(1);
        let route = router
            .register(SESSION, old, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let reservations = Publications::default();
        let _handoff = reservations
            .track_close(
                &RawJsonRpcId::Number(1),
                router.reserve_close(SESSION, route.token).unwrap(),
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .unwrap();
        let (outbound, writer) = mpsc::unbounded_channel();
        let close = TransportFrame::parse_json(
            r#"{"jsonrpc":"2.0","id":1,"method":"session/close","params":{"sessionId":"synthetic-session"}}"#,
        );
        assert!(
            reservations
                .enqueue_close(&RawJsonRpcId::Number(1), || outbound
                    .send(Entry::single(Frame::Sdk(close), None))
                    .map_err(|_| ()))
                .is_ok()
        );
        drop(outbound);
        let (release, ready) = oneshot::channel();
        let mut output = Vec::new();
        {
            let mut writing = pin!(write_fifo(
                ReadyBarrier {
                    ready,
                    output: &mut output
                },
                writer,
                &claims,
                Some(&reservations),
                None,
            ));
            assert!(futures::poll!(&mut writing).is_pending());
            tokio::time::advance(ADMISSION_BUDGET).await;
            assert!(claims.attached(SESSION));
            release.send(()).unwrap();
            tokio::time::timeout(ADMISSION_BUDGET, writing)
                .await
                .unwrap()
                .unwrap();
        }
        assert!(output.is_empty(), "the FIFO delivered an expired close");
        assert!(!claims.attached(SESSION));
        let replacement = Admission::new();
        replacement
            .router
            .route_update(SESSION, json!({"replacement": true}))
            .await;
        let mut inbox = replacement.inbox;
        assert!(
            matches!(inbox.try_recv(), Ok(Inbound::Update(update)) if update["replacement"] == true)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_seal_cannot_replace_a_form_answer_already_in_the_fifo() {
        let admission = Admission::new();
        let claimed = admission.claims.ingress(TransportFrame::parse_json(
            r#"{"jsonrpc":"2.0","id":"synthetic-form","method":"elicitation/create","params":{"sessionId":"synthetic-session","mode":"form","message":"Question"}}"#,
        )).unwrap().unwrap();
        let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = claimed else {
            panic!("expected SDK form claim");
        };
        let reply = TransportFrame::Single(RawJsonRpcMessage::response(
            request.id,
            Ok(json!({"action":"accept","content":{"answer":"yes"}})),
        ));
        bridge_sdk(
            futures::stream::iter([reply]),
            admission.outbound,
            Arc::new(Semaphore::new(1)),
            &admission.claims,
            None,
            None,
        )
        .await
        .unwrap();
        admission.claims.seal_route("synthetic-session", 1);
        admission.claims.detach_writer();
        let (wire, peer) = tokio::io::duplex(1024);
        tokio::time::timeout(
            ADMISSION_BUDGET,
            write_fifo(lines(wire), admission.writer, &admission.claims, None, None),
        )
        .await
        .unwrap()
        .unwrap();
        let mut messages = BufReader::new(peer).lines();
        let answer: Value =
            serde_json::from_str(&messages.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(answer["id"], "synthetic-form");
        assert_eq!(answer["result"]["action"], "accept");
        assert!(messages.next_line().await.unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn paused_bridge_acknowledges_each_prompt_after_fifo_admission() {
        let (sdk, peer) = Channel::duplex();
        let (output, _input) = peer.into_parts();
        let prompts = Arc::new(Publications::default());
        let first_key = PromptKey {
            route: 1,
            turn: 2,
            sequence: 2,
        };
        let first = prompts
            .track(&RawJsonRpcId::Number(8), first_key, None)
            .unwrap();
        let steer = prompts
            .track(
                &RawJsonRpcId::Number(9),
                PromptKey {
                    sequence: 3,
                    ..first_key
                },
                None,
            )
            .unwrap();
        let frames = [
            r#"{"jsonrpc":"2.0","method":"session/set_mode","id":7}"#,
            r#"{"jsonrpc":"2.0","method":"session/prompt","id":8}"#,
            r#"{"jsonrpc":"2.0","method":"synthetic/notice"}"#,
            r#"{"jsonrpc":"2.0","method":"session/prompt","id":9}"#,
        ];
        for frame in frames {
            sdk.tx
                .unbounded_send(TransportFrame::parse_json(frame))
                .unwrap();
        }
        drop(sdk);
        let (outbound, mut writer) = mpsc::unbounded_channel();
        let claims = Claims::new();
        let mut bridge = pin!(bridge_sdk(
            output,
            outbound,
            Arc::new(Semaphore::new(1)),
            &claims,
            Some(&prompts),
            None,
        ));
        for (index, expected) in frames.into_iter().enumerate() {
            let poll = futures::poll!(&mut bridge);
            assert_eq!(poll.is_ready(), index == 3);
            assert_eq!(*first.published.borrow(), index >= 1);
            assert_eq!(*steer.published.borrow(), index == 3);
            let Frame::Sdk(frame) = writer.try_recv().unwrap().first else {
                panic!("expected SDK output")
            };
            let frame = frame.to_json().unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&frame).unwrap(),
                serde_json::from_str::<serde_json::Value>(expected).unwrap()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fifo_does_not_split_a_published_batch() {
        let (outbound, writer) = mpsc::unbounded_channel();
        outbound
            .send(batch())
            .unwrap_or_else(|_| panic!("batch slot"));
        let (wire, peer) = tokio::io::duplex(1);
        let claims = claims_for_responses();
        let driver = write_fifo(lines(wire), writer, &claims, None, None);
        let mut driver = pin!(driver);
        assert!(futures::poll!(&mut driver).is_pending());
        outbound
            .send(Entry::single(Frame::Sdk(response(4)), None))
            .unwrap_or_else(|_| panic!("frame slot"));
        drop(outbound);
        let read = async move {
            let mut peer = BufReader::new(peer).lines();
            let mut ids = Vec::new();
            while let Some(line) = peer.next_line().await.unwrap() {
                let frame: serde_json::Value = serde_json::from_str(&line).unwrap();
                ids.push(frame["id"].as_i64().unwrap());
            }
            ids
        };
        let (result, ids) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            tokio::join!(driver, read)
        })
        .await
        .unwrap();
        result.unwrap();
        assert_eq!(ids, [1, 2, 3, 4]);
    }

    #[tokio::test(start_paused = true)]
    async fn paused_sdk_bridge_keeps_steered_prompt_and_mixed_writer_traffic_ordered() {
        let mut admission = Admission::new();
        let (peer, mut updates) = mpsc::channel(1);
        admission
            .router
            .register("synthetic-peer", peer, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let (sdk, peer) = Channel::duplex();
        let (output, _input) = peer.into_parts();
        let publications = Arc::new(Publications::default());
        let key = PromptKey {
            route: 1,
            turn: 1,
            sequence: 1,
        };
        let original = publications
            .track(&RawJsonRpcId::Number(101), key, None)
            .unwrap();
        let steer = publications
            .track(
                &RawJsonRpcId::Number(102),
                PromptKey { sequence: 2, ..key },
                None,
            )
            .unwrap();
        for id in [101, 102] {
            assert!(
                admission
                    .claims
                    .admit_outbound(&RawJsonRpcId::Number(id), None, false)
                    .unwrap()
            );
            sdk.tx
                .unbounded_send(TransportFrame::parse_json(
                    &json!({
                        "jsonrpc":"2.0", "method":"session/prompt", "id":id,
                        "params":{"sessionId":"synthetic-session","prompt":[]}
                    })
                    .to_string(),
                ))
                .unwrap();
        }
        let mut bridge = pin!(bridge_sdk(
            output,
            admission.outbound.clone(),
            Arc::new(Semaphore::new(1)),
            &admission.claims,
            Some(&publications),
            None,
        ));
        assert!(futures::poll!(&mut bridge).is_pending());
        assert!(*original.published.borrow());
        assert!(
            !*steer.published.borrow(),
            "the original prompt credit still holds the bridge"
        );

        let inbound = admission
            .claims
            .ingress(TransportFrame::parse_json(
                r#"{"jsonrpc":"2.0","id":"synthetic-sdk","method":"synthetic/request"}"#,
            ))
            .unwrap()
            .unwrap();
        let TransportFrame::Single(RawJsonRpcMessage::Request(inbound)) = inbound else {
            panic!("expected SDK request");
        };
        sdk.tx
            .unbounded_send(TransportFrame::parse_json(
                &json!({"jsonrpc":"2.0","id":inbound.id,"result":{}}).to_string(),
            ))
            .unwrap();
        sdk.tx
            .unbounded_send(TransportFrame::parse_json(
                r#"{"jsonrpc":"2.0","method":"synthetic/notice"}"#,
            ))
            .unwrap();

        admission.send(1, "synthetic-tool", true).await;
        let Ok(Inbound::Permission(request, responder, _charge)) = admission.inbox.try_recv()
        else {
            panic!("missing candidate");
        };
        let _pending = request.watch.prepare();
        for id in 2..=18 {
            admission.send(id, "synthetic-tool", false).await;
        }
        admission
            .router
            .route_update("synthetic-peer", json!({"progress":true}))
            .await;
        assert!(
            matches!(updates.try_recv(), Ok(Inbound::Update(update)) if update["progress"] == true)
        );
        assert!(!*steer.published.borrow());
        drop(sdk);
        let (wire, peer) = tokio::io::duplex(1);
        let write = write_fifo(lines(wire), admission.writer, &admission.claims, None, None);
        let read = async {
            let mut peer = BufReader::new(peer).lines();
            let mut frames = Vec::new();
            while let Some(line) = peer.next_line().await.unwrap() {
                frames.push(serde_json::from_str::<Value>(&line).unwrap());
            }
            frames
        };
        let producer = async {
            let SdkOutputDrained = bridge.await.unwrap();
            assert!(*steer.published.borrow());
            admission.claims.detach_writer();
            drop(admission.outbound);
        };
        let (result, frames, ()) = tokio::time::timeout(ADMISSION_BUDGET, async {
            tokio::join!(write, read, producer)
        })
        .await
        .unwrap();
        result.unwrap();
        assert_eq!(frames[0]["id"], 101);
        assert_eq!(
            frames[1..18]
                .iter()
                .map(|frame| frame["id"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            (2..=18).collect::<Vec<_>>()
        );
        assert_eq!(frames[18]["id"], 102);
        assert_eq!(frames[19]["id"], "synthetic-sdk");
        assert_eq!(frames[20]["method"], "synthetic/notice");
        assert_eq!(frames.len(), 21);
        drop(responder);
    }

    #[tokio::test(start_paused = true)]
    async fn sdk_and_blocked_writer_share_one_drain_deadline() {
        let budget = Duration::from_secs(4);
        let conn = super::super::Connection::in_memory(budget);
        let claims = Arc::clone(&conn.permission_claims);
        let (sdk, peer) = Channel::duplex();
        let (wire, mut agent) = tokio::io::duplex(1);
        let (finish_sdk, sdk_done) = oneshot::channel();
        let mut run = pin!(super::super::finish_sdk_connection(
            drive(
                peer,
                Arc::clone(&claims),
                None,
                futures::stream::pending(),
                lines(wire),
                async {
                    sdk_done.await.unwrap();
                    drop(sdk);
                    Ok(())
                }
            ),
            &conn,
            budget,
        ));
        assert!(futures::poll!(&mut run).is_pending());
        let (tx, mut inbox) = mpsc::channel(2);
        let session = "synthetic-session";
        let route = conn
            .router
            .register(session, tx, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        route.refused.start_turn(1, || {});
        let marker = |id, tool, options| {
            let message = json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission",
                "params":{"sessionId":session,"toolCall":{"toolCallId":tool},"options":options}});
            dispatch_marker(
                claims
                    .ingress(TransportFrame::parse_json(&message.to_string()))
                    .unwrap()
                    .unwrap(),
            )
        };
        let queued = async |marker: PermissionDispatch| {
            let (request, reply) = marker.dispatch(&claims).unwrap();
            conn.router
                .route_permission(&request, PermissionResponder::Fleet(reply))
                .await;
        };
        let options = json!([{"optionId":"synthetic-allow","name":"Allow","kind":"allow_once"}]);
        let ingress = marker(1, "synthetic-ingress", options.clone());
        queued(marker(2, "synthetic-tool", options.clone())).await;
        let Ok(Inbound::Permission(candidate, responder, _charge)) = inbox.try_recv() else {
            panic!("missing candidate for the approval store");
        };
        let was_cancelled = crate::session::store_permission_for_test(responder);
        let _preparation = candidate.watch.prepare();
        queued(marker(3, "synthetic-inbox", options)).await;
        queued(marker(4, "synthetic-tool", json!({}))).await;
        for id in 1..=4 {
            assert_eq!(
                claims.publication_for(id),
                Some(false),
                "claim {id} was not held at the seal"
            );
        }
        let seal = tokio::time::Instant::now();
        conn.mark_dead();
        for id in 1..=4 {
            assert_eq!(
                claims.publication_for(id),
                Some(true),
                "claim {id} was not swept at the seal"
            );
        }
        assert!(ingress.dispatch(&claims).is_none());
        let Ok(Inbound::Permission(_, in_inbox, _charge)) = inbox.try_recv() else {
            panic!("missing queued permission");
        };
        assert!(in_inbox.is_cancelled());
        assert!(was_cancelled());
        assert!(futures::poll!(&mut run).is_pending());
        tokio::time::advance(budget * 3 / 4).await;
        finish_sdk.send(()).unwrap();
        assert!(
            futures::poll!(&mut run).is_pending(),
            "the writer is still blocked after SDK drain"
        );
        let error = run.await.unwrap_err();
        assert_eq!(error.message, "ACP shutdown drain timed out");
        assert_eq!(tokio::time::Instant::now(), seal + budget);
        let mut prefix = Vec::new();
        agent.read_to_end(&mut prefix).await.unwrap();
        assert_eq!(prefix, b"{");
        for id in 1..=4 {
            assert_eq!(
                claims.publication_for(id),
                None,
                "claim {id} survived transport loss"
            );
        }
    }

    struct FailOnce {
        wire: DuplexStream,
        remaining: usize,
        failed: bool,
    }

    impl AsyncWrite for FailOnce {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.remaining == 0 && !self.failed {
                self.failed = true;
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            let count = if self.failed {
                bytes.len()
            } else {
                bytes.len().min(self.remaining)
            };
            let result = pin!(&mut self.wire).poll_write(cx, &bytes[..count]);
            if let Poll::Ready(Ok(written)) = result {
                self.remaining = self.remaining.saturating_sub(written);
            }
            result
        }

        fn poll_flush(self: std::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            pin!(&mut self.wire).poll_shutdown(cx)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fifo_write_failure_closes_with_only_the_written_prefix() {
        for partial in [0, 5] {
            let first = response(1).to_json().unwrap() + "\n";
            let second = response(2).to_json().unwrap();
            let expected = format!("{first}{}", &second[..partial]);
            let (wire, mut peer) = tokio::io::duplex(1024);
            let (outbound, writer) = mpsc::unbounded_channel();
            outbound
                .send(batch())
                .unwrap_or_else(|_| panic!("batch slot"));
            outbound
                .send(Entry::single(Frame::Sdk(response(4)), None))
                .unwrap_or_else(|_| panic!("frame slot"));
            drop(outbound);
            let claims = claims_for_responses();
            let result = write_fifo(
                lines(FailOnce {
                    wire,
                    remaining: expected.len(),
                    failed: false,
                }),
                writer,
                &claims,
                None,
                None,
            )
            .await;
            let mut received = String::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                peer.read_to_string(&mut received),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                result.is_err(),
                "failure after {partial} bytes of the next frame"
            );
            assert_eq!(received, expected, "bytes before peer EOF");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn writer_failure_loses_unwritten_claims_and_closes_wire() {
        let (sdk, sdk_peer) = Channel::duplex();
        let (mut sdk_input, sdk_output) = sdk.into_parts();
        let claims = Arc::new(Claims::new());
        let (wire, mut peer) = tokio::io::duplex(1024);
        let incoming = futures::stream::iter([Ok(
            r#"{"jsonrpc":"2.0","id":"synthetic-request","method":"synthetic/check"}"#.into(),
        )])
        .chain(futures::stream::pending());
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            drive(
                sdk_peer,
                Arc::clone(&claims),
                None,
                incoming,
                lines(FailOnce {
                    wire,
                    remaining: 5,
                    failed: false,
                }),
                async move {
                    let Some(TransportFrame::Single(
                        agent_client_protocol::RawJsonRpcMessage::Request(request),
                    )) = sdk_input.next().await
                    else {
                        panic!("missing request");
                    };
                    let reply = agent_client_protocol::RawJsonRpcMessage::response(
                        request.id,
                        Ok(serde_json::json!({})),
                    );
                    sdk_output
                        .unbounded_send(TransportFrame::Single(reply))
                        .unwrap();
                    std::future::pending().await
                },
            ),
        )
        .await
        .unwrap();
        assert!(result.is_err());
        assert!(claims.original_id(&RawJsonRpcId::Number(0)).is_none());
        let mut received = String::new();
        peer.read_to_string(&mut received).await.unwrap();
        assert_eq!(received, r#"{"jso"#);
    }

    #[tokio::test(start_paused = true)]
    async fn failure_inside_a_fleet_batch_loses_unwritten_claims_and_closes_peer() {
        use serde_json::{Value, json};

        let budget = std::time::Duration::from_secs(1);
        for partial in [0, 5] {
            let (sdk, sdk_peer) = Channel::duplex();
            let (mut sdk_input, _sdk_output) = sdk.into_parts();
            let claims = Arc::new(Claims::new());
            let (wire, mut peer) = tokio::io::duplex(4096);
            let receive = futures::stream::iter((0..3).map(|id| {
                Ok(
                    json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission",
                    "params":{"sessionId":"synthetic-session"}})
                    .to_string(),
                )
            }))
            .chain(futures::stream::pending());
            let cancel =
                json!({"jsonrpc":"2.0","id":0,"result":{"outcome":{"outcome":"cancelled"}}});
            let claims_at_seal = Arc::clone(&claims);
            let result = tokio::time::timeout(
                budget,
                drive(
                    sdk_peer,
                    Arc::clone(&claims),
                    None,
                    receive,
                    lines(FailOnce {
                        wire,
                        remaining: cancel.to_string().len() + 1 + partial,
                        failed: false,
                    }),
                    async move {
                        for _ in 0..3 {
                            assert!(matches!(
                                sdk_input.next().await,
                                Some(TransportFrame::Single(RawJsonRpcMessage::Notification(_)))
                            ));
                        }
                        claims_at_seal.seal();
                        std::future::pending().await
                    },
                ),
            )
            .await
            .expect("writer did not close the transport");
            assert!(result.is_err());
            for id in 0..3 {
                assert!(claims.original_id(&RawJsonRpcId::Number(id)).is_none());
            }
            let mut received = String::new();
            tokio::time::timeout(budget, peer.read_to_string(&mut received))
                .await
                .expect("the peer did not see EOF")
                .unwrap();
            let (first, rest) = received.split_once('\n').unwrap();
            assert_eq!(serde_json::from_str::<Value>(first).unwrap(), cancel);
            assert_eq!(rest, &r#"{"jso"#[..partial]);
        }
    }
}
