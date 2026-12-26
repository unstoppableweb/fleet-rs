use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use agent_client_protocol::v1::schema::{CancelNotification, SessionId};
use agent_client_protocol::{RawJsonRpcId, RawJsonRpcMessage, RawJsonRpcParams, TransportFrame};
use data_encoding::{BASE64, BASE64URL};
use fleet_harness::endpoint::{ResolvedAuth, Secret};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::guard::PromptKey;
use crate::lifecycle::DispatchProof;
use crate::pool::NativeClaim;
use crate::router::CloseReservation;
use crate::session::CheckedPrompt;

const CANCEL_TICKET: &str = "fleet.cancelPublication";

#[derive(Default)]
pub(crate) struct Publications {
    credential: Option<Box<Redactor>>,
    endpoint: std::sync::OnceLock<Option<Box<Redactor>>>,
    prompts: Mutex<HashMap<RawJsonRpcId, PromptPublication>>,
    cancels: Mutex<HashMap<u64, watch::Sender<bool>>>,
    controls: Mutex<ControlLedger>,
    next_cancel: AtomicU64,
    #[cfg(test)]
    pub(crate) cancel_gate: Mutex<Option<PublicationGate>>,
    #[cfg(test)]
    pub(crate) prompt_admission_gate: Mutex<Option<PublicationGate>>,
    #[cfg(test)]
    pub(crate) prompt_enqueue_gate: Mutex<Option<PublicationGate>>,
    #[cfg(test)]
    pub(crate) close_started: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    #[cfg(test)]
    pub(crate) disconnect_before_restore_init: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pub(crate) control_writer_gate: Mutex<Option<PublicationGate>>,
    #[cfg(test)]
    pub(crate) full_unattributed_backlog_gate: Mutex<Option<(RawJsonRpcId, PublicationGate)>>,
    #[cfg(test)]
    pub(crate) close_submitted: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pub(crate) pause_sdk_until_response: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pub(super) sdk_dispatch_waker: futures::task::AtomicWaker,
}

#[cfg(test)]
pub(crate) type PublicationGate = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[derive(Default)]
struct ControlLedger {
    closed: bool,
    shutdown_cutoff: Option<Instant>,
    closes: HashMap<RawJsonRpcId, (CloseOwner, CloseState, Arc<DispatchProof>)>,
    opens: HashMap<RawJsonRpcId, OpenDispatch>,
}

type ForkCheck = (
    fleet_harness::spi::OpenCheck,
    Option<fleet_harness::AuthorityEpoch>,
    tokio::sync::oneshot::Sender<fleet_harness::HarnessError>,
);

struct OpenDispatch {
    check: Option<ForkCheck>,
    native: Option<Arc<NativeClaim>>,
    proof: Arc<DispatchProof>,
}

enum CloseOwner {
    Routed { _reservation: CloseReservation },
    Unrouted { _claim: Option<Arc<NativeClaim>> },
}

enum CloseState {
    Prepared(Instant),
    Queued(Instant),
    Writing { replied: bool },
    Written,
}

enum HandoffKind {
    Close,
    Open,
}

pub(crate) struct HandoffTicket<'wire> {
    owner: &'wire Publications,
    id: RawJsonRpcId,
    kind: HandoffKind,
    proof: Arc<DispatchProof>,
}

impl HandoffTicket<'_> {
    pub(crate) fn dispatch_proof(&self) -> Arc<DispatchProof> {
        Arc::clone(&self.proof)
    }
}

impl Drop for HandoffTicket<'_> {
    fn drop(&mut self) {
        match self.kind {
            HandoffKind::Close => self.owner.refuse_unqueued_close(&self.id),
            HandoffKind::Open => self.owner.refuse_unwritten_open(&self.id),
        }
    }
}

pub(crate) struct PromptTicket {
    owner: Arc<Publications>,
    pub(crate) id: RawJsonRpcId,
    checked: bool,
    pub(crate) key: PromptKey,
    pub(crate) published: watch::Receiver<bool>,
}

struct PromptPublication(watch::Sender<bool>, Option<CheckedPrompt>);

pub(crate) struct CancelTicket {
    owner: Arc<Publications>,
    id: u64,
    pub(crate) published: watch::Receiver<bool>,
}

const FRAGMENT: usize = 16;
/// A shorter value would match ordinary text.
const MIN_SECRET: usize = 8;

/// The long field names Fleet reads in the data of an agent error.
const ERROR_FIELDS: [&str; 6] = [
    "steerRefused",
    "quotaResetTimeStamp",
    "quotaResetDelay",
    "reset_seconds",
    "reset_time",
    "retryDelay",
];

struct Redactor {
    literal: Secret,
    fragments: HashSet<[u8; FRAGMENT]>,
    encoded: Vec<Secret>,
    hex: bool,
}

fn diagnostic_bytes(text: &str, normalize: bool) -> impl Iterator<Item = (usize, usize, u8)> {
    let mut offset = 0;
    std::iter::from_fn(move || {
        let start = offset;
        let mut byte = *text.as_bytes().get(start)?;
        offset += 1;
        if normalize
            && byte == b'%'
            && let Some(pair) = text.get(offset..offset + 2)
            && pair.bytes().all(|digit| digit.is_ascii_hexdigit())
            && let Ok(decoded) = u8::from_str_radix(pair, 16)
        {
            byte = decoded;
            offset += 2;
        }
        Some((start, offset, byte))
    })
    .filter(move |&(_, _, byte)| !normalize || (!byte.is_ascii_whitespace() && byte != 0x0b))
}

impl Redactor {
    fn new(literal: Secret) -> Option<Box<Self>> {
        let full = literal.expose();
        if full.len() < MIN_SECRET {
            return None;
        }
        let bare = full.rsplit_once('.').map_or(full, |(_, suffix)| suffix);
        let bare = if bare.len() < MIN_SECRET { full } else { bare };
        let hex = bare.bytes().all(|byte| byte.is_ascii_hexdigit());
        let mut encoded = Vec::new();
        for value in [full, bare].into_iter().filter(|value| !value.is_empty()) {
            for alphabet in [BASE64, BASE64URL] {
                let padded = alphabet.encode(value.as_bytes());
                for form in [padded.as_str(), padded.trim_end_matches('=')] {
                    if !encoded.iter().any(|item: &Secret| item.expose() == form) {
                        encoded.push(Secret::new(form));
                    }
                }
            }
        }
        let fragments = bare
            .as_bytes()
            .array_windows::<FRAGMENT>()
            .map(|chunk| chunk.map(|byte| byte.to_ascii_lowercase()))
            .collect();
        Some(Box::new(Self {
            literal,
            fragments,
            encoded,
            hex,
        }))
    }

    fn match_len(&self, bytes: &[u8]) -> usize {
        let full = self.literal.expose();
        if bytes
            .get(..full.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(full.as_bytes()))
        {
            return full.len();
        }
        for pattern in &self.encoded {
            if bytes.starts_with(pattern.expose().as_bytes()) {
                return pattern.expose().len();
            }
        }
        if self.fragments.is_empty()
            && let Some((_, bare)) = full.rsplit_once('.')
            && bare.len() >= MIN_SECRET
            && bytes
                .get(..bare.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(bare.as_bytes()))
        {
            return bare.len();
        }
        if let Some(prefix) = bytes.first_chunk::<FRAGMENT>()
            && (!self.hex || prefix.iter().all(u8::is_ascii_hexdigit))
            && self
                .fragments
                .contains(&prefix.map(|byte| byte.to_ascii_lowercase()))
        {
            return FRAGMENT;
        }
        0
    }

    fn redact(&self, text: &mut String) {
        if !self.fragments.is_empty() && text.len() < FRAGMENT {
            return;
        }
        if self
            .literal
            .expose()
            .bytes()
            .any(|byte| byte == b'%' || byte.is_ascii_whitespace() || byte == 0x0b)
        {
            self.redact_pass(text, false);
        }
        self.redact_pass(text, true);
    }

    fn redact_pass(&self, text: &mut String, normalize: bool) {
        let bytes: Vec<_> = diagnostic_bytes(text, normalize)
            .map(|(_, _, byte)| byte)
            .collect();
        let mut output = String::new();
        let mut through = 0;
        let mut copied = 0;
        for (index, (start, end, _)) in diagnostic_bytes(text, normalize).enumerate() {
            let len = self.match_len(&bytes[index..]);
            if len != 0 && index >= through && start >= copied {
                output.push_str(&text[copied..text.floor_char_boundary(start)]);
                output.push_str("[redacted]");
            }
            through = through.max(index + len);
            if index < through {
                copied = text.ceil_char_boundary(end);
            }
        }
        if copied != 0 {
            output.push_str(&text[copied..]);
            *text = output;
        }
    }
}

impl Publications {
    pub(crate) fn with_credential(credential: Option<Secret>) -> Self {
        Self {
            credential: credential.and_then(Redactor::new),
            ..Self::default()
        }
    }

    /// Learns the endpoint secret, the same for every session of the process.
    pub(crate) fn learn(&self, auth: &ResolvedAuth) {
        if let ResolvedAuth::Bearer(secret) | ResolvedAuth::ApiKey(secret) = auth {
            self.endpoint.get_or_init(|| Redactor::new(secret.clone()));
        }
    }

    pub(crate) fn redact(&self, text: &mut String) {
        let endpoint = self.endpoint.get().into_iter().flatten();
        for redactor in self.credential.iter().chain(endpoint) {
            redactor.redact(text);
        }
    }

    pub(super) fn redact_data(&self, data: &mut serde_json::Value) {
        use serde_json::Value;
        if self.credential.is_none() && self.endpoint.get().is_none() {
            return;
        }
        match data {
            Value::String(text) => self.redact(text),
            Value::Array(items) => {
                for item in items {
                    self.redact_data(item);
                }
            }
            Value::Object(fields) => {
                for (mut key, mut item) in std::mem::take(fields) {
                    if !ERROR_FIELDS.contains(&key.as_str()) {
                        self.redact(&mut key);
                    }
                    self.redact_data(&mut item);
                    fields.insert(key, item);
                }
            }
            _ => {}
        }
    }

    #[cfg(test)]
    pub(super) async fn pause_in_full_unattributed_backlog(
        &self,
        frame: &TransportFrame,
        timeout: std::time::Duration,
    ) {
        let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = frame else {
            return;
        };
        let gate = {
            let mut gate = self.full_unattributed_backlog_gate.lock();
            if gate
                .as_ref()
                .is_some_and(|(expected, _)| expected == &request.id)
            {
                gate.take()
            } else {
                None
            }
        };
        if let Some((_, (entered, release))) = gate {
            let _ = entered.send(());
            tokio::time::timeout(timeout, release)
                .await
                .expect("the test must release the full-backlog reader gate")
                .expect("the full-backlog reader release channel must stay open");
        }
    }

    #[cfg(test)]
    pub(crate) fn resume_sdk_dispatch(&self) {
        if self
            .pause_sdk_until_response
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            self.sdk_dispatch_waker.wake();
        }
    }

    #[cfg(test)]
    pub(crate) fn fill_prompt_publications_for_test(self: &Arc<Self>) -> Vec<PromptTicket> {
        let key = PromptKey {
            route: 0,
            turn: 0,
            sequence: 0,
        };
        (0..super::MAX_OUTBOUND_REQUESTS)
            .map(|index| {
                let id = RawJsonRpcId::Str(format!("test-publication-{index}"));
                self.track(&id, key, None).unwrap()
            })
            .collect()
    }

    pub(crate) fn track(
        self: &Arc<Self>,
        id: &RawJsonRpcId,
        key: PromptKey,
        check: Option<CheckedPrompt>,
    ) -> Option<PromptTicket> {
        let mut prompts = self.prompts.lock();
        let checked = check.is_some();
        if checked && prompts.len() >= super::MAX_OUTBOUND_REQUESTS {
            return None;
        }
        let (sender, published) = watch::channel(false);
        prompts.insert(id.clone(), PromptPublication(sender, check));
        Some(PromptTicket {
            owner: Arc::clone(self),
            id: id.clone(),
            checked,
            key,
            published,
        })
    }

    pub(crate) fn prompt_published(&self, id: &RawJsonRpcId) {
        if let Some(PromptPublication(sender, _)) = self.prompts.lock().remove(id) {
            sender.send_replace(true);
        }
    }

    pub(crate) fn take_checked(
        &self,
        id: &RawJsonRpcId,
    ) -> Option<(watch::Sender<bool>, CheckedPrompt)> {
        let mut prompts = self.prompts.lock();
        prompts.get(id)?.1.as_ref()?;
        let PromptPublication(sender, check) = prompts.remove(id)?;
        Some((sender, check?))
    }

    pub(crate) fn track_cancel(
        self: &Arc<Self>,
        session: SessionId,
    ) -> (CancelNotification, CancelTicket) {
        let id = self.next_cancel.fetch_add(1, Ordering::Relaxed);
        let (acknowledge, published) = watch::channel(false);
        self.cancels.lock().insert(id, acknowledge);
        let cancel = CancelNotification::new(session).meta(serde_json::Map::from_iter([(
            CANCEL_TICKET.into(),
            id.into(),
        )]));
        (
            cancel,
            CancelTicket {
                owner: Arc::clone(self),
                id,
                published,
            },
        )
    }

    pub(super) fn take_cancel(frame: &mut TransportFrame) -> Option<u64> {
        let TransportFrame::Single(RawJsonRpcMessage::Notification(notification)) = frame else {
            return None;
        };
        if notification.method.as_ref() != "session/cancel" {
            return None;
        }
        let Some(RawJsonRpcParams::Object(params)) = &mut notification.params else {
            return None;
        };
        let meta = params.get_mut("_meta")?.as_object_mut()?;
        let id = meta.remove(CANCEL_TICKET)?.as_u64();
        if meta.is_empty() {
            params.remove("_meta");
        }
        id
    }

    pub(super) fn cancel_published(&self, id: u64) {
        if let Some(acknowledge) = self.cancels.lock().remove(&id) {
            acknowledge.send_replace(true);
        }
    }

    pub(crate) fn track_close(
        &self,
        id: &RawJsonRpcId,
        reservation: CloseReservation,
        deadline: Instant,
    ) -> Option<HandoffTicket<'_>> {
        self.track_close_owner(
            id,
            CloseOwner::Routed {
                _reservation: reservation,
            },
            deadline,
        )
    }

    pub(crate) fn track_unrouted_close(
        &self,
        id: &RawJsonRpcId,
        claim: Option<Arc<NativeClaim>>,
        deadline: Instant,
    ) -> Option<HandoffTicket<'_>> {
        self.track_close_owner(id, CloseOwner::Unrouted { _claim: claim }, deadline)
    }

    fn track_close_owner(
        &self,
        id: &RawJsonRpcId,
        owner: CloseOwner,
        deadline: Instant,
    ) -> Option<HandoffTicket<'_>> {
        let mut controls = self.controls.lock();
        if controls.closed {
            return None;
        }
        let Entry::Vacant(entry) = controls.closes.entry(id.clone()) else {
            return None;
        };
        let proof = Arc::new(DispatchProof::default());
        entry.insert((owner, CloseState::Prepared(deadline), Arc::clone(&proof)));
        Some(HandoffTicket {
            owner: self,
            id: id.clone(),
            kind: HandoffKind::Close,
            proof,
        })
    }

    pub(super) fn enqueue_close<T, E>(
        &self,
        id: &RawJsonRpcId,
        enqueue: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let (result, refused) = {
            let mut controls = self.controls.lock();
            let result = enqueue();
            let refused = match controls.closes.entry(id.clone()) {
                Entry::Occupied(mut entry) => match entry.get().1 {
                    CloseState::Prepared(deadline) if result.is_ok() => {
                        entry.get_mut().1 = CloseState::Queued(deadline);
                        None
                    }
                    CloseState::Prepared(_) => Some(entry.remove()),
                    _ => None,
                },
                Entry::Vacant(_) => None,
            };
            (result, refused)
        };
        drop(refused);
        result
    }

    pub(super) fn refuse_unqueued_close(&self, id: &RawJsonRpcId) {
        let suppressed = {
            let mut controls = self.controls.lock();
            match controls.closes.get(id) {
                Some((_, CloseState::Prepared(_), _)) => controls.closes.remove(id),
                _ => None,
            }
        };
        drop(suppressed);
    }

    pub(super) fn close_request(frame: &TransportFrame) -> Option<&RawJsonRpcId> {
        let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = frame else {
            return None;
        };
        (request.method.as_ref() == "session/close").then_some(&request.id)
    }

    pub(super) fn open_request(frame: &TransportFrame) -> Option<&RawJsonRpcId> {
        let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = frame else {
            return None;
        };
        matches!(
            request.method.as_ref(),
            "session/resume" | "session/load" | "session/fork"
        )
        .then_some(&request.id)
    }

    pub(crate) fn track_restore(
        &self,
        id: &RawJsonRpcId,
        native: Arc<NativeClaim>,
    ) -> Option<HandoffTicket<'_>> {
        self.track_open(id, Some(native), Arc::default(), None)
    }

    pub(crate) fn track_fork(
        &self,
        id: &RawJsonRpcId,
        proof: Arc<DispatchProof>,
        check: ForkCheck,
    ) -> Option<HandoffTicket<'_>> {
        self.track_open(id, None, proof, Some(check))
    }

    fn track_open(
        &self,
        id: &RawJsonRpcId,
        native: Option<Arc<NativeClaim>>,
        proof: Arc<DispatchProof>,
        check: Option<ForkCheck>,
    ) -> Option<HandoffTicket<'_>> {
        let mut controls = self.controls.lock();
        if controls.closed {
            return None;
        }
        let Entry::Vacant(entry) = controls.opens.entry(id.clone()) else {
            return None;
        };
        entry.insert(OpenDispatch {
            check,
            native,
            proof: Arc::clone(&proof),
        });
        Some(HandoffTicket {
            owner: self,
            id: id.clone(),
            kind: HandoffKind::Open,
            proof,
        })
    }

    pub(super) fn refuse_unwritten_open(&self, id: &RawJsonRpcId) {
        let suppressed = self.controls.lock().opens.remove(id);
        drop(suppressed);
    }

    pub(super) fn admit_open<T>(&self, id: &RawJsonRpcId, admit: impl FnOnce() -> T) -> Option<T> {
        let check = self.controls.lock().opens.get_mut(id)?.check.take();
        // The ingress check takes the router lock, so it runs before the ledger lock.
        let check = check.map(|(ingress, authority, refuse)| (ingress(), authority, refuse));
        let (result, open) = {
            let mut controls = self.controls.lock();
            let within_cutoff = controls
                .shutdown_cutoff
                .is_none_or(|cutoff| Instant::now() < cutoff);
            let open = controls.opens.remove(id)?;
            let allowed = check.is_none_or(|(ingress, authority, refuse)| {
                ingress
                    .and_then(|()| fleet_harness::AuthorityEpoch::check(authority.as_ref()))
                    .map_err(|error| refuse.send(error))
                    .is_ok()
            });
            let result = (within_cutoff && allowed && open.proof.start()).then(|| {
                if let Some(native) = &open.native {
                    native.begin_restore();
                }
                admit()
            });
            (result, open)
        };
        drop(open);
        result
    }

    pub(crate) fn set_shutdown_cutoff(&self, cutoff: Instant) {
        let mut controls = self.controls.lock();
        controls.shutdown_cutoff = Some(
            controls
                .shutdown_cutoff
                .map_or(cutoff, |old| old.min(cutoff)),
        );
    }

    pub(crate) fn shutdown_cutoff(&self) -> Option<Instant> {
        self.controls.lock().shutdown_cutoff
    }

    pub(super) fn admit_close<T>(&self, id: &RawJsonRpcId, admit: impl FnOnce() -> T) -> Option<T> {
        let suppressed = {
            let mut controls = self.controls.lock();
            let cutoff = controls.shutdown_cutoff;
            let Entry::Occupied(mut close) = controls.closes.entry(id.clone()) else {
                return None;
            };
            let CloseState::Queued(deadline) = close.get().1 else {
                return None;
            };
            let deadline = cutoff.map_or(deadline, |cutoff| deadline.min(cutoff));
            if Instant::now() < deadline && close.get().2.start() {
                close.get_mut().1 = CloseState::Writing { replied: false };
                return Some(admit());
            }
            close.remove()
        };
        drop(suppressed);
        None
    }

    pub(super) fn close_written(&self, id: &RawJsonRpcId) {
        let settled = {
            let mut controls = self.controls.lock();
            match controls.closes.get_mut(id).map(|(_, state, _)| state) {
                Some(CloseState::Writing { replied: true }) => controls.closes.remove(id),
                Some(state @ CloseState::Writing { replied: false }) => {
                    *state = CloseState::Written;
                    None
                }
                _ => None,
            }
        };
        drop(settled);
    }

    pub(super) fn settle_close_response(&self, id: &RawJsonRpcId) {
        let settled = {
            let mut controls = self.controls.lock();
            match controls.closes.get_mut(id).map(|(_, state, _)| state) {
                Some(CloseState::Prepared(_) | CloseState::Queued(_)) | None => None,
                Some(CloseState::Writing { replied }) => {
                    *replied = true;
                    None
                }
                Some(CloseState::Written) => controls.closes.remove(id),
            }
        };
        drop(settled);
    }

    pub(super) fn bridge_closed(&self) {
        self.prompts.lock().clear();
        self.cancels.lock().clear();
        let pending = {
            let mut controls = self.controls.lock();
            controls.closed = true;
            (
                std::mem::take(&mut controls.closes),
                std::mem::take(&mut controls.opens),
            )
        };
        drop(pending);
    }
}

impl Drop for PromptTicket {
    fn drop(&mut self) {
        if !self.checked {
            self.owner.prompts.lock().remove(&self.id);
        }
    }
}

impl CancelTicket {
    pub(crate) fn abandon(&self) {
        self.owner.cancels.lock().remove(&self.id);
    }
}

impl Drop for CancelTicket {
    fn drop(&mut self) {
        self.abandon();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::Connection;
    use crate::env::InheritedEnv;
    use crate::pool::{Placement, Pool};
    use fleet_core::model::PermissionMode;
    use std::time::Duration;

    #[test]
    fn a_fork_checks_its_authority_while_it_holds_the_ledger() {
        use fleet_harness::spi::OpenCheck;
        use fleet_harness::{AuthorityEpoch, HarnessError};

        let ledger = Arc::new(Publications::default());
        let request = RawJsonRpcId::Number(1);
        // What the writer sent, the reason for the caller, and whether the proof is unsent.
        let fork = |ingress: OpenCheck, authority: AuthorityEpoch| {
            let proof = Arc::new(DispatchProof::default());
            let (refuse, mut refusal) = tokio::sync::oneshot::channel();
            let check = (ingress, Some(authority), refuse);
            let _ticket = ledger
                .track_fork(&request, Arc::clone(&proof), check)
                .unwrap();
            let sent = ledger.admit_open(&request, || "written");
            (sent, refusal.try_recv().ok(), proof.suppress())
        };

        // Another thread holds the ledger when the writer asks for it, and lowers
        // the authority before it lets go.
        let floor = Arc::new(AtomicU64::new(0));
        let (holder, lowered) = (Arc::clone(&ledger), Arc::clone(&floor));
        let ingress: OpenCheck = Arc::new(move || {
            let (holder, lowered) = (Arc::clone(&holder), Arc::clone(&lowered));
            let (busy, held) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ledger = holder.controls.lock();
                busy.send(()).unwrap();
                lowered.fetch_add(1, Ordering::SeqCst);
            });
            held.recv_timeout(Duration::from_secs(30)).unwrap();
            Ok(())
        });
        let refused = fork(ingress, AuthorityEpoch::now(floor));
        assert!(
            matches!(refused, (None, Some(HarnessError::AuthorityChanged), true)),
            "{refused:?}"
        );

        let watched = Arc::clone(&ledger);
        let gate = move |go: &mut dyn FnMut()| {
            assert!(watched.controls.is_locked(), "checked before the ledger");
            go();
            true
        };
        let current = AuthorityEpoch::now(Arc::default()).with_check(Arc::new(gate));
        let sent = fork(Arc::new(|| Ok(())), current);
        assert!(matches!(sent, (Some("written"), None, false)), "{sent:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn refuse_unwritten_restore_releases_only_the_matching_claim() {
        let budget = Duration::from_secs(1);
        let conn = Connection::in_memory(budget);
        let pool = Pool::with_test_connection(Arc::clone(&conn));
        let placement = || Placement {
            agent: &conn.agent,
            routed: false,
            mode: PermissionMode::Ask,
            env: Vec::new(),
            inherited: InheritedEnv::Vars(Vec::new()),
            plugins: None,
            native: Some("synthetic-session"),
            deadline: Instant::now() + budget,
            model_choice: None,
        };
        let slot = pool.acquire(placement()).await.unwrap();
        let publications = Publications::default();
        let request = RawJsonRpcId::Number(1);
        let _handoff = publications
            .track_restore(&request, slot.restore_claim().unwrap())
            .unwrap();
        drop(slot);
        publications.refuse_unwritten_open(&RawJsonRpcId::Number(2));
        assert!(matches!(
            pool.acquire(placement()).await,
            Err(fleet_harness::HarnessError::Busy)
        ));
        publications.refuse_unwritten_open(&request);
        assert_eq!(publications.admit_open(&request, || "written"), None);
        assert!(pool.acquire(placement()).await.is_ok());
    }
}
