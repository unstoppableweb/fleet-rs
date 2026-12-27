//! Origin-scoped Remote Control state. The short state lock is the admission
//! fence; durable writes serialize separately and recheck that fence after I/O.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use data_encoding::BASE64URL_NOPAD;
use fleet_canopy::{CanopyError, Origin};
use fleet_core::remote::MessagingChannel::{self, Slack};
use fleet_core::remote::MessagingMode;
use fleet_core::{
    SessionId, Timestamp, TurnId,
    remote::{
        AdmitRefusal, LeaseEnd, MessagingChange, MintFailure, PairingOutcome, PairingRequest,
        PinRecord, RemoteControl, RemoteDevice, RemoteErrorReason, RemoteKind, RemoteMessaging,
        RemotePairing, RemotePairingLink, RemotePairingRequest, RemoteSession, RemoteState,
        valid_slack_id,
    },
};
use fleet_harness::endpoint::Secret;
use fleet_harness::spi::CommitGate;
use fleet_protocol::{Catalog, RequestBody, ResponseBody};
use fleet_relay::{
    DeviceId, Identity,
    pairing::{self, PairingSecret},
};
use fleet_store::{Store, WriteCmd, kv};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use zeroize::Zeroizing;

use super::CanopyService;
use crate::{
    catalog_events::CatalogEvents,
    ctx::RequestCtx,
    error::{ServiceError, ServiceResult},
    secrets::vault::Vault,
};

const PAIRING_TTL: Duration = Duration::from_secs(180);
const MAX_PENDING: usize = 16;

const SLACK_OFF: &str = "This computer isn't listening for Slack mentions yet.";
const SLACK_RAISED: &str = "remote.slack-raised";
const MISSING: &str = "Slack target worktree is not available on this computer.";
const RATE: &str = "Slack message rate limit reached. Try again shortly.";
const REFUSED: &str = "Slack message could not be delivered.";
const LATER: &str = "Slack message could not be delivered. Fleet is continuing this session. Send it again in a minute.";
type SlackReply = Result<serde_json::Value, &'static str>;
type SlackThreads = HashMap<String, HashMap<String, fleet_core::SessionId>>;
type SlackTurns = std::collections::VecDeque<(String, SessionId, TurnId, String)>;
type Wire = fleet_relay::codec::Value;
type ReadAccess = Arc<dyn Fn() -> bool + Send + Sync>;

#[derive(Debug)]
pub struct HostedSend {
    pub project: fleet_core::ProjectId,
    pub worktree: fleet_core::WorktreeId,
    pub chat: SessionId,
    pub command: String,
    pub message: String,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostedStart {
    Started(TurnId),
    Replay(TurnId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HostedError {
    #[error("This computer has not allowed that device.")]
    Unauthorized,
    #[error("This chat is not available.")]
    Missing,
    #[error("This chat is busy. No message was sent.")]
    Busy,
    #[error("This chat is not running. Waiting will not help. No message was sent.")]
    NotRunning,
    #[error("This key was used for a different message.")]
    Mismatch,
    #[error("This message was already sent in this chat.")]
    MessageIdInUse,
    #[error("Fleet is continuing this chat. No message was sent. Send it again in a minute.")]
    Continuing,
    #[error("Fleet refused this message.")]
    Refused,
    #[error("Fleet does not know yet if this was sent. Look at the chat first.")]
    Unconfirmed,
    #[error("Fleet gave this to the agent, but does not know if it ran. Look at the chat first.")]
    EndUnknown,
}

impl crate::Kernel {
    pub async fn send_hosted(
        &self,
        (run, lease): (u64, &str),
        request: &HostedSend,
        active: impl Fn(&mut dyn FnMut()) -> bool + Send + Sync + 'static,
    ) -> Result<HostedStart, HostedError> {
        use HostedError::{Missing, Refused, Unauthorized, Unconfirmed};
        let remote = self.remote_control();
        if !remote.import_slack_roots().await.map_err(|_| Refused)? {
            return Err(Refused);
        }
        let source = (run, lease.to_owned());
        let id = request.chat;
        let admitted = move |inner: &Inner| {
            let session = inner.sessions.get(&source.1);
            RemoteService::slack_owner(inner, Some(&source))
                && session.is_some_and(|live| live.display.kind == RemoteKind::Hosted)
        };
        let sender = {
            let inner = remote.inner.lock();
            if !admitted(&inner) || !active(&mut || {}) {
                return Err(Unauthorized);
            }
            let mut chats = inner.slack.threads.values().flat_map(HashMap::values);
            if chats.any(|chat| *chat == id) {
                return Err(Missing);
            }
            let account = &inner.auth.as_ref().ok_or(Unauthorized)?.account;
            let (identity, _) = inner.identity.as_ref().ok_or(Unauthorized)?;
            (account.clone(), identity.install_id.clone())
        };
        let authorize: CommitGate = Arc::new(move |action| {
            let inner = remote.inner.lock();
            admitted(&inner) && active(action)
        });
        let (tree, project) = (request.worktree, request.project);
        let index = self.worktrees.clone();
        let verified = index.verify_checkout(tree).await.ok_or(Missing)?;
        let check = authorize.clone();
        let closed = self.sessions.tab_closed(id);
        let commit: CommitGate = Arc::new(move |action| {
            let mut allowed = false;
            index.with_verified_checkout(tree, &verified, &mut || {
                allowed = !closed.load(Ordering::Acquire) && check(action);
            });
            allowed
        });
        let sessions = self.sessions.clone();
        let current = commit.clone();
        let guard: crate::reach::SendGuard = Arc::new(move || {
            let sessions = sessions.clone();
            let current = current.clone();
            Box::pin(async move {
                let row = sessions.get(id).await?;
                let ceiling = sessions.autonomy(id, row.permission_mode).ceiling;
                if row.hidden
                    || row.parent.is_some()
                    || row.root != id
                    || row.project_id != Some(project)
                    || row.worktree_id != Some(tree)
                    || !ceiling.within(crate::reach::REMOTE_FLOOR)
                    || sessions.worktrees().verify_checkout(tree).await.is_none()
                    || !current(&mut || {})
                {
                    return Err(ServiceError::not_found("chat").not_sent());
                }
                Ok(())
            })
        });
        let check = crate::reach::CommitCheck {
            gate: commit,
            direct_slack: false,
        };
        let send = self.broker.hosted_send(request, sender, guard, check);
        let answer = tokio::time::timeout(Duration::from_secs(10), send).await;
        #[cfg(feature = "test-support")]
        self.remote_control().hosted_reply.pause(id).await;
        match answer.unwrap_or(Err(Unconfirmed)) {
            result if authorize(&mut || {}) => result,
            Ok(HostedStart::Started(_)) | Err(Unconfirmed) => Err(Unconfirmed),
            _ => Err(Unauthorized),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SlackIndex {
    Accounts(SlackThreads),
    Unscoped {
        #[serde(flatten)]
        _chats: HashMap<String, fleet_core::SessionId>,
    },
}

struct SlackPending {
    message: String,
    mode: fleet_core::model::PermissionMode,
    source: Option<(u64, String)>,
    active: CommitGate,
    account: String,
    id: String,
    result: watch::Receiver<Option<SlackReply>>,
    cancel: CancellationToken,
}

#[derive(Default)]
struct SlackState {
    reported_maps: HashSet<String>,
    stale: Arc<AtomicBool>,
    turns: Arc<SlackTurns>,
    threads: SlackThreads,
    recent: std::collections::VecDeque<(String, serde_json::Value)>,
    last: Option<std::time::Instant>,
    #[cfg(feature = "test-support")]
    clock: Option<std::time::Instant>,
    #[cfg(feature = "test-support")]
    before_send: Option<(oneshot::Sender<SessionId>, oneshot::Receiver<()>)>,
    pending: Option<Arc<SlackPending>>,
}

impl SlackState {
    fn withdraw_status(&mut self) {
        std::mem::take(&mut self.stale).store(true, Ordering::Release);
    }

    fn set_threads(&mut self, threads: SlackThreads) {
        self.withdraw_status();
        self.threads = threads;
    }
}

/// One live host generation. Secret bytes are zeroized and never formatted.
#[derive(Clone)]
pub struct RemoteRun {
    /// The sealed identity, loaded for this run only.
    pub pkcs8: Zeroizing<Vec<u8>>,
    /// Stable for this origin and data root.
    pub install_id: String,
    /// Changes whenever a host run starts.
    pub generation: u64,
    /// Whether the configured Canopy origin is loopback.
    pub allow_loopback: bool,
}
impl std::fmt::Debug for RemoteRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteRun")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// One token for one relay connection attempt.
pub struct MintedTokenParts {
    /// Opaque bearer, zeroized on drop.
    pub token: Zeroizing<String>,
    /// Relay websocket URL.
    pub relay_url: String,
    /// Server expiry.
    pub expires_at: Timestamp,
}
impl std::fmt::Debug for MintedTokenParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MintedTokenParts").finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Settings {
    enabled: bool,
    name: String,
}
#[derive(Clone, Serialize, Deserialize)]
struct PublicIdentity {
    public_key: String,
    device_id: String,
    install_id: String,
}
struct PairingWindow {
    secret: PairingSecret,
    expires_at: Timestamp,
    deadline: tokio::time::Instant,
}
struct Pending {
    display: RemotePairingRequest,
    request: PairingRequest,
    generation: u64,
    removal_epoch: u64,
    deadline: tokio::time::Instant,
    // Set while one approval saves the pin: its outcome, once it settles.
    deciding: Option<watch::Receiver<Option<PairingOutcome>>>,
    answer: oneshot::Sender<PairingOutcome>,
}

/// The sign-in a host run belongs to. Any change (a new sign-in attempt, a
/// new committed account or a new key) stops the run and ends its sessions,
/// as Canopy's ingest stream does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RemoteAuth {
    /// The Canopy service's sign-in generation; a sign-out suspends it.
    pub(super) epoch: u64,
    /// The committed account's id.
    pub(super) account: String,
    /// The server's id of the key fleet holds (`userApiKey.id`).
    pub(super) key_id: String,
}

/// A device as one account knows it: (account id, device id).
type DeviceKey = (String, String);

/// The key of `device` in the current sign-in's account, if signed in.
fn device_key(inner: &Inner, device: &str) -> Option<DeviceKey> {
    inner
        .auth
        .as_ref()
        .map(|auth| (auth.account.clone(), device.to_owned()))
}

/// The removal epoch of `device` in the current account.
fn removal_epoch(inner: &Inner, device: &str) -> u64 {
    device_key(inner, device)
        .and_then(|key| inner.removal_epochs.get(&key).copied())
        .unwrap_or(0)
}

/// Marks a device as committing while a pairing saves its pin.
struct Committing<'a> {
    inner: &'a Mutex<Inner>,
    key: DeviceKey,
}
impl<'a> Committing<'a> {
    fn start(inner: &'a Mutex<Inner>, key: DeviceKey) -> Self {
        inner.lock().committing.insert(key.clone());
        Self { inner, key }
    }
}
impl Drop for Committing<'_> {
    fn drop(&mut self) {
        let mut inner = self.inner.lock();
        inner.committing.remove(&self.key);
        inner.remove_after_commit.remove(&self.key);
    }
}

/// Set when a link pairing's caller drops its future.
#[derive(Default)]
struct Withdrawal(Arc<AtomicBool>);
impl Drop for Withdrawal {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Whether `pin` belongs to the account of the current sign-in. Pins of
/// another account, and pins saved without an account, are not admissible:
/// they are kept on disk but invisible.
fn admissible(inner: &Inner, pin: &PinRecord) -> bool {
    pin.account.as_deref().is_some_and(|account| {
        inner
            .auth
            .as_ref()
            .is_some_and(|auth| auth.account == account)
    })
}

/// What an approval does after its first look at the request.
enum Approval {
    /// Another approval is saving the pin: report its outcome.
    Wait(watch::Receiver<Option<PairingOutcome>>),
    /// This approval saves the pin and reports through `settled`.
    Commit {
        pin: PinRecord,
        generation: u64,
        removal_epoch: u64,
        settled: watch::Sender<Option<PairingOutcome>>,
    },
}

/// A pin as `remote.devices` stores it. A staged pin was saved before its
/// pairing's final check: `open` drops it, so a pairing that ended during the
/// save never pins the device after a restart.
#[derive(Serialize, Deserialize)]
struct StoredPin {
    #[serde(flatten)]
    pin: PinRecord,
    #[serde(default, skip_serializing_if = "is_false")]
    staged: bool,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if signature"
)]
fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct StoredMessaging {
    #[serde(flatten)]
    settings: RemoteMessaging,
    slack_account: Option<String>,
}

#[derive(Clone, Default, PartialEq, Eq)]
struct SlackLevel {
    raised: bool,
    account: Option<String>,
    mode: MessagingMode,
    storage_unavailable: bool,
}

impl SlackLevel {
    fn limit_for(&self, account: &str) -> fleet_core::model::PermissionMode {
        if !self.storage_unavailable && self.account.as_deref() == Some(account) {
            self.mode.session_mode()
        } else {
            fleet_core::model::PermissionMode::Ask
        }
    }
}

#[derive(Clone)]
pub(crate) struct SlackGate {
    pub(crate) gate: CommitGate,
    pub(crate) blocking_chat: Option<SessionId>,
    unreadable: Arc<AtomicBool>,
}

impl SlackGate {
    fn fixed(unreadable: bool, blocking_chat: Option<SessionId>) -> Self {
        Self {
            gate: Arc::new(|_| false),
            blocking_chat,
            unreadable: Arc::new(AtomicBool::new(unreadable)),
        }
    }

    pub(crate) fn check(&self) -> bool {
        (self.gate)(&mut || {})
    }

    pub(crate) fn is_unreadable(&self) -> bool {
        self.unreadable.load(Ordering::Acquire)
    }
}

impl Inner {
    fn account(&self) -> Option<&str> {
        let id = self.auth.as_ref()?.account.as_str();
        (!id.trim().is_empty()).then_some(id)
    }

    fn slack_mode(&self) -> MessagingMode {
        let owner = self.messaging.slack_account.as_deref();
        if owner.is_some() && self.account() == owner {
            self.messaging.settings.channels["slack"].mode()
        } else {
            MessagingMode::Ask
        }
    }

    fn active_slack_mode(&self) -> MessagingMode {
        if !self.stopped && self.settings.enabled && self.messaging.settings.active(Slack) {
            self.slack_mode()
        } else {
            MessagingMode::Ask
        }
    }

    fn visible_messaging(&self) -> RemoteMessaging {
        let mut settings = self.messaging.settings.clone();
        settings.set_slack_mode(self.slack_mode());
        settings
    }
}

struct LiveSession {
    display: RemoteSession,
    public_key: String,
    pinned: Arc<AtomicBool>,
    end: watch::Sender<Option<LeaseEnd>>,
}
struct Inner {
    slack: SlackState,
    settings: Settings,
    messaging: StoredMessaging,
    identity: Option<(PublicIdentity, Zeroizing<Vec<u8>>)>,
    pins: Vec<PinRecord>,
    // Per (account, device): a pairing and a removal of one account never
    // touch another account's pin of the same device.
    removal_epochs: HashMap<DeviceKey, u64>,
    // Devices removed in memory whose save failed: a retry saves again.
    unsaved_removals: HashSet<DeviceKey>,
    // Devices whose pin a pairing is saving now; a removal of one of them
    // is not refused as unknown, and the commit sees it.
    committing: HashSet<DeviceKey>,
    // A removal arrived while the device's pin was being saved: the commit
    // does not apply the pin, and the removal's save follows it.
    remove_after_commit: HashSet<DeviceKey>,
    pending: HashMap<String, Pending>,
    pairing_window: Option<PairingWindow>,
    sessions: HashMap<String, LiveSession>,
    auth: Option<RemoteAuth>,
    auth_storage_unavailable: bool,
    suspended_auth: Option<u64>,
    disable_revision: u64,
    generation: u64,
    host_state: RemoteState,
    storage_failed: bool,
    stopped: bool,
}

/// Owns durable settings, identity and pins, and the atomic authorization fence.
pub struct RemoteService {
    #[cfg(feature = "test-support")]
    pub hosted_reply: crate::sessions::TestPause,
    pub(crate) sessions: OnceLock<Weak<crate::sessions::SessionManager>>,
    origin: Origin,
    store: Store,
    vault: Arc<dyn Vault>,
    catalogs: CatalogEvents,
    canopy: OnceLock<Weak<CanopyService>>,
    commit: tokio::sync::Mutex<()>,
    slack_imported: tokio::sync::Mutex<bool>,
    roots: crate::worktrees::ledger::KeyedLocks,
    tasks: TaskTracker,
    inner: Mutex<Inner>,
    slack_level: Mutex<SlackLevel>,
    slack_links: Arc<tokio::sync::RwLock<u64>>,
    run: watch::Sender<Option<RemoteRun>>,
    name: watch::Sender<String>,
}
impl std::fmt::Debug for RemoteService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteService")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

impl RemoteService {
    pub(super) async fn open(
        store: Store,
        vault: Arc<dyn Vault>,
        origin: Origin,
        hostname: &str,
        catalogs: CatalogEvents,
    ) -> ServiceResult<Arc<Self>> {
        let settings = load(&store, format!("remote.settings/{}", origin.key()))
            .await?
            .unwrap_or(Settings {
                enabled: false,
                name: format!("{hostname} (fleet)"),
            });
        let messaging = load(&store, format!("remote.messaging/{}", origin.key()))
            .await?
            .unwrap_or_default();
        let flag = store.read(|db| kv::get(db, SLACK_RAISED)).await;
        let pins: Vec<PinRecord> =
            load::<Vec<StoredPin>>(&store, format!("remote.devices/{}", origin.key()))
                .await?
                .unwrap_or_default()
                .into_iter()
                .filter(|stored| !stored.staged)
                .map(|stored| stored.pin)
                .collect();
        let slack_key = format!("remote.slack/{}", origin.key());
        let threads = match load(&store, slack_key).await.unwrap_or_default() {
            Some(SlackIndex::Accounts(map)) => map,
            _ => HashMap::new(),
        };
        let turns = load::<SlackTurns>(&store, format!("remote.slack-turns/{}", origin.key()))
            .await
            .unwrap_or_else(|_| {
                tracing::warn!("Could not load Slack turns; starting with an empty index");
                None
            })
            .unwrap_or_default();
        let service = Arc::new(Self {
            #[cfg(feature = "test-support")]
            hosted_reply: crate::sessions::TestPause::default(),
            sessions: OnceLock::new(),
            origin,
            store,
            vault,
            catalogs,
            canopy: OnceLock::new(),
            commit: tokio::sync::Mutex::new(()),
            slack_imported: tokio::sync::Mutex::new(false),
            slack_level: Mutex::default(),
            slack_links: Arc::default(),
            roots: crate::worktrees::ledger::KeyedLocks::default(),
            tasks: TaskTracker::new(),
            run: watch::channel(None).0,
            name: watch::channel(settings.name.clone()).0,
            inner: Mutex::new(Inner {
                slack: SlackState {
                    turns: Arc::new(turns),
                    threads,
                    ..SlackState::default()
                },
                settings,
                messaging,
                identity: None,
                pins,
                removal_epochs: HashMap::new(),
                unsaved_removals: HashSet::new(),
                committing: HashSet::new(),
                remove_after_commit: HashSet::new(),
                pending: HashMap::new(),
                pairing_window: None,
                sessions: HashMap::new(),
                auth: None,
                auth_storage_unavailable: false,
                suspended_auth: None,
                disable_revision: 0,
                generation: 0,
                host_state: RemoteState::Connecting,
                storage_failed: false,
                stopped: false,
            }),
        });
        service.slack_level.lock().raised = !matches!(flag, Ok(None));
        let importer = Arc::clone(&service);
        service.tasks.spawn(async move {
            let _ = importer.import_slack_roots().await;
        });
        if service.inner.lock().settings.enabled {
            service.load_identity().await;
        }
        Ok(service)
    }

    pub(super) fn bind(&self, canopy: Weak<CanopyService>) {
        let _ = self.canopy.set(canopy);
    }

    async fn finish<T: Send + 'static>(
        &self,
        work: impl std::future::Future<Output = ServiceResult<T>> + Send + 'static,
    ) -> ServiceResult<T> {
        let task = {
            let inner = self.inner.lock();
            if inner.stopped {
                return Err(ServiceError::unavailable("Remote Control is shutting down"));
            }
            self.tasks.spawn(work)
        };
        task.await
            .map_err(|_| ServiceError::internal("Remote Control operation interrupted"))?
    }

    pub(super) async fn shutdown(&self) {
        self.sync_auth(None, false, true);
        {
            let _inner = self.inner.lock();
            self.tasks.close();
        }
        self.tasks.wait().await;
    }

    pub fn get_remote_messaging(&self) -> RemoteMessaging {
        self.inner.lock().visible_messaging()
    }

    async fn import_slack_roots(&self) -> fleet_store::Result<bool> {
        let mut imported = self.slack_imported.lock().await;
        if !*imported {
            let maps = self
                .store
                .read(|db| fleet_store::kv::entries_with_prefix(db, "remote.slack/"))
                .await?;
            let active = format!("remote.slack/{}", self.origin.key());
            let mut threads = SlackThreads::new();
            let mut complete = true;
            for (key, bytes) in maps {
                let Ok(index) = serde_json::from_slice(&bytes) else {
                    if self.inner.lock().slack.reported_maps.insert(key.clone()) {
                        tracing::warn!(%key, "Cannot read Slack thread map");
                    }
                    complete = false;
                    continue;
                };
                let ids: Vec<_> = match index {
                    SlackIndex::Accounts(map) => {
                        let ids = map.values().flat_map(HashMap::values).copied().collect();
                        if key == active {
                            threads = map;
                        }
                        ids
                    }
                    SlackIndex::Unscoped { _chats: chats } => chats.into_values().collect(),
                };
                for id in ids {
                    if !self.has_external_mark(id).await? {
                        self.mark_external_root(id).await?;
                    }
                }
            }
            if !complete {
                return Ok(false);
            }
            let mut inner = self.inner.lock();
            if inner.slack.threads != threads {
                inner.slack.set_threads(threads);
            }
            *imported = true;
        }
        Ok(true)
    }

    pub(crate) async fn root_lock(&self, id: SessionId) -> crate::worktrees::ledger::KeyGuard {
        self.roots.lock(id.to_string()).await
    }

    pub(crate) async fn mark_external_root(&self, id: SessionId) -> fleet_store::Result<()> {
        let key = fleet_store::kv::external_root_key(id);
        let write = WriteCmd::PutKv { key, value: vec![] };
        self.store.write(write).await.map(|_| ())
    }

    async fn write_slack_owner(&self, id: SessionId, account: Option<&str>) -> ServiceResult<()> {
        let value = match account {
            Some(a) => serde_json::to_vec(&(self.origin.key(), a))
                .map_err(|_| ServiceError::internal("Invalid Remote Control state"))?,
            None => vec![],
        };
        let key = format!("remote.slack-owner/{id}");
        self.write_link(WriteCmd::PutKv { key, value }).await
    }

    async fn write_link(&self, write: WriteCmd) -> ServiceResult<()> {
        let (links, store) = (Arc::clone(&self.slack_links), self.store.clone());
        self.finish(async move {
            let mut revision = links.write().await;
            *revision += 1;
            store.write(write).await.map(|_| ()).map_err(Into::into)
        })
        .await
    }

    async fn slack_configured(&self) -> bool {
        use fleet_store::kv::has_prefix as has;
        let on = {
            let i = self.inner.lock();
            let c = &i.messaging.settings.channels["slack"];
            c.enabled || c.worktree.is_some() || i.messaging.slack_account.is_some()
        } || !self.inner.lock().slack.threads.is_empty();
        on || self
            .store
            .read(|d| Ok(has(d, "remote.slack-owner/")? || has(d, "remote.slack/")?))
            .await
            .unwrap_or(true)
    }

    pub(crate) async fn inherit_slack_owner(
        &self,
        sources: &[SessionId],
        unknown_caller: bool,
        id: SessionId,
    ) -> ServiceResult<bool> {
        let (mut owner, mut fail_closed) = (None::<String>, false);
        for &src in sources {
            match load::<(String, String)>(&self.store, format!("remote.slack-owner/{src}")).await {
                Ok(None) => {}
                Ok(Some((o, a))) if o == self.origin.key() => match &owner {
                    None => owner = Some(a),
                    Some(prev) if prev == &a => {}
                    Some(_) => fail_closed = true,
                },
                _ => fail_closed = true,
            }
        }
        let clamped = unknown_caller && !fail_closed && self.slack_configured().await;
        fail_closed |= clamped;
        if fail_closed || owner.is_some() {
            let acct = (!fail_closed).then_some(owner.as_deref()).flatten();
            self.write_slack_owner(id, acct).await?;
        }
        Ok(clamped)
    }

    async fn turn_account(
        &self,
        root: SessionId,
        binding: &mut Option<(String, String)>,
        mode: fleet_core::model::PermissionMode,
    ) -> Result<Option<String>, SlackGate> {
        if mode.within(fleet_core::model::PermissionMode::Ask) {
            return Ok(None);
        }
        if binding.is_none() {
            let key = format!("remote.slack-owner/{root}");
            let bytes = match self
                .store
                .read(move |conn| fleet_store::kv::get(conn, &key))
                .await
            {
                Ok(None) => return Ok(None),
                Ok(Some(bytes)) if bytes.is_empty() => {
                    return Err(SlackGate::fixed(false, Some(root)));
                }
                Ok(Some(bytes)) => bytes,
                Err(_) => return Err(SlackGate::fixed(true, None)),
            };
            let Ok(record) = serde_json::from_slice(&bytes) else {
                return Err(SlackGate::fixed(true, Some(root)));
            };
            *binding = Some(record);
        }
        let Some((_, account)) = binding
            .as_ref()
            .filter(|(o, _)| o.as_str() == self.origin.key())
        else {
            return Err(SlackGate::fixed(false, Some(root)));
        };
        Ok(Some(account.clone()))
    }

    pub(crate) async fn slack_turn_gate(
        self: &Arc<Self>,
        root: SessionId,
        binding: &mut Option<(String, String)>,
        mode: fleet_core::model::PermissionMode,
        automatic: bool,
    ) -> Option<SlackGate> {
        let account = match self.turn_account(root, binding, mode).await {
            Ok(account) => account,
            Err(gate) => return Some(gate),
        };
        let checked = automatic.then(|| self.slack_level.lock().clone());
        let mut revision = None;
        if let Some(level) = checked.as_ref().filter(|l| l.raised) {
            let active = level.account.clone().unwrap_or_default();
            let full = level.mode == MessagingMode::FullAccess;
            if !full || active.is_empty() || level.storage_unavailable {
                return Some(SlackGate::fixed(level.storage_unavailable, None));
            }
            let expected = (self.origin.key().to_owned(), active);
            revision = Some(*self.slack_links.read().await);
            let blocker = self
                .store
                .read(move |db| {
                    let prefix = "remote.slack-owner/";
                    for (key, bytes) in kv::entries_with_prefix(db, prefix)? {
                        let owner = serde_json::from_slice::<(String, String)>(&bytes);
                        if owner.as_ref().ok() != Some(&expected) {
                            let chat = key.strip_prefix(prefix).and_then(|id| id.parse().ok());
                            return Ok(Some((chat, !bytes.is_empty() && owner.is_err())));
                        }
                    }
                    for (key, bytes) in kv::entries_with_prefix(db, "remote.slack/")? {
                        let map = match serde_json::from_slice(&bytes)? {
                            SlackIndex::Accounts(map) => map,
                            SlackIndex::Unscoped { _chats: chats } => {
                                return Ok(Some((chats.into_values().next(), true)));
                            }
                        };
                        let foreign = key != format!("remote.slack/{}", expected.0);
                        for (account, threads) in map {
                            if (foreign || account != expected.1)
                                && let Some(chat) = threads.into_values().next()
                            {
                                return Ok(Some((Some(chat), false)));
                            }
                        }
                    }
                    Ok(None)
                })
                .await;
            match blocker {
                Ok(None) => {}
                Ok(Some((chat, unreadable))) => return Some(SlackGate::fixed(unreadable, chat)),
                Err(_) => return Some(SlackGate::fixed(true, None)),
            }
        } else if account.is_none() {
            return None;
        }
        let remote = self.clone();
        let unreadable = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&unreadable);
        let gate: CommitGate = Arc::new(move |submit| {
            let level = remote.slack_level.lock();
            let changed = level.raised && checked.as_ref().is_some_and(|old| old != &*level);
            let links = remote.slack_links.try_read().ok();
            let stale = revision.is_some_and(|rev| links.as_deref() != Some(&rev));
            let denied = |name: &str| !mode.within(level.limit_for(name));
            if changed || stale || account.as_deref().is_some_and(denied) {
                flag.store(level.storage_unavailable, Ordering::Release);
                return false;
            }
            submit();
            true
        });
        Some(SlackGate {
            gate,
            unreadable,
            blocking_chat: None,
        })
    }

    pub(crate) async fn slack_root_limit(
        &self,
        root: SessionId,
    ) -> Option<fleet_core::model::PermissionMode> {
        match load::<(String, String)>(&self.store, format!("remote.slack-owner/{root}")).await {
            Ok(None) => None,
            Ok(Some((origin, account))) if origin == self.origin.key() => {
                Some(self.slack_level.lock().limit_for(&account))
            }
            _ => Some(fleet_core::model::PermissionMode::Ask),
        }
    }

    #[cfg(feature = "test-support")]
    pub fn set_auth_storage_unavailable(&self, unavailable: bool) {
        let mut inner = self.inner.lock();
        inner.auth_storage_unavailable = unavailable;
        self.publish_level(&inner);
    }

    pub(crate) async fn is_external_root(&self, id: SessionId) -> ServiceResult<bool> {
        Ok(self.root_mark(id).await?.unwrap_or(true))
    }

    pub(crate) async fn root_mark(&self, id: SessionId) -> ServiceResult<Option<bool>> {
        if !self.import_slack_roots().await? {
            return Ok(None);
        }
        Ok(Some(self.has_external_mark(id).await?))
    }

    async fn has_external_mark(&self, id: SessionId) -> fleet_store::Result<bool> {
        let key = fleet_store::kv::external_root_key(id);
        let row = self
            .store
            .read(move |db| fleet_store::kv::get(db, &key))
            .await?;
        Ok(row.is_some())
    }

    pub fn messaging_active_for_run(&self, run: u64, channel: MessagingChannel) -> bool {
        let inner = self.inner.lock();
        Self::live(&inner) && inner.generation == run && inner.messaging.settings.active(channel)
    }

    #[cfg(feature = "test-support")]
    pub async fn hold_remote_commit(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.commit.lock().await
    }

    #[cfg(feature = "test-support")]
    pub fn pause_slack(&self) -> (oneshot::Receiver<SessionId>, oneshot::Sender<()>) {
        let (send, ready) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        self.inner.lock().slack.before_send = Some((send, wait));
        (ready, resume)
    }

    #[cfg(feature = "test-support")]
    pub fn advance_slack_time(&self) {
        let state = &mut self.inner.lock().slack;
        let last = state.last.unwrap_or_else(std::time::Instant::now);
        state.clock = Some(last + Duration::from_secs(2));
    }

    #[cfg(feature = "test-support")]
    pub async fn slack_slots_match(&self, count: usize) -> bool {
        let key = format!("remote.slack/{}", self.origin.key());
        let Ok(Some(rows)) = load::<SlackThreads>(&self.store, key).await else {
            return false;
        };
        rows == self.inner.lock().slack.threads
            && rows.values().all(|threads| !threads.is_empty())
            && rows.values().map(HashMap::len).sum::<usize>() == count
    }

    pub fn check_slack_text(text: &str) -> Result<(), &'static str> {
        if text.chars().take(4001).count() > 4000 {
            return Err("Slack message exceeds the 4,000-character limit.");
        }
        Ok(())
    }

    fn slack_owner(inner: &Inner, source: Option<&(u64, String)>) -> bool {
        let Some((run, id)) = source else {
            return cfg!(feature = "test-support");
        };
        Self::live(inner)
            && inner.generation == *run
            && inner.sessions.get(id).is_some_and(|session| {
                inner.pins.iter().any(|pin| {
                    pin.device_id == session.display.device
                        && pin.kind == session.display.kind
                        && pin.public_key == session.public_key
                        && admissible(inner, pin)
                        && session.pinned.load(Ordering::Acquire)
                })
            })
    }

    pub async fn read_slack(
        &self,
        source: Option<(u64, String)>,
        chat: &str,
        message: &str,
        open: impl Fn() -> bool + Send + Sync,
    ) -> Result<(Wire, ReadAccess), &'static str> {
        const DENY: &str = "This remote channel is not available.";
        let scope = |inner: &Inner| {
            if !inner.messaging.settings.active(Slack)
                || !Self::slack_owner(inner, source.as_ref())
                || !open()
            {
                return Err(SLACK_OFF);
            }
            let tree = inner.messaging.settings.channels["slack"]
                .worktree
                .ok_or(SLACK_OFF)?;
            let account = &inner.auth.as_ref().ok_or(SLACK_OFF)?.account;
            let chats = inner.slack.threads.get(account);
            let id = chats.and_then(|map| map.get(&format!("{tree}:{chat}")).copied());
            Ok((account.clone(), tree, id))
        };
        let (key, links, stale) = {
            let inner = self.inner.lock();
            (
                scope(&inner)?,
                inner.slack.turns.clone(),
                inner.slack.stale.clone(),
            )
        };
        let enabled = move || !stale.load(Ordering::Acquire);
        let missing = || Wire::object([("state", Wire::from("not_found"))]);
        let (account, tree, session) = &key;
        let Some(id) = *session else {
            return Ok((missing(), Arc::new(enabled)));
        };
        let linked = links
            .iter()
            .find(|(owner, session, _, key)| owner == account && *session == id && key == message);
        let Some((_, _, turn, _)) = linked else {
            return Ok((missing(), Arc::new(enabled)));
        };
        let sessions = self.sessions.get().and_then(Weak::upgrade).ok_or(DENY)?;
        let closed = sessions.tab_closed(id);
        if closed.load(Ordering::Acquire) {
            return Err(DENY);
        }
        let trees = sessions.worktrees();
        let get = async || sessions.get_optional(id).await.map_err(|_| DENY);
        let Some(row) = get().await? else {
            return Ok((missing(), Arc::new(enabled)));
        };
        let checkout = trees.verify_checkout(*tree).await.ok_or(DENY)?;
        if row.hidden || row.parent.is_some() || row.worktree_id != Some(*tree) {
            return Err(DENY);
        }
        let (state, stopped) = sessions.slack_status(&row, *turn).await.map_err(|_| DENY)?;
        let mut reply = serde_json::json!({"state":state,"worktreeId":tree});
        if stopped {
            reply["closed"] = true.into();
        }
        let Some(latest) = get().await? else {
            return Ok((missing(), Arc::new(enabled)));
        };
        if latest.hidden
            || latest.parent.is_some()
            || latest.worktree_id != Some(*tree)
            || trees.verify_checkout(*tree).await.as_ref() != Some(&checkout)
        {
            return Err(DENY);
        }
        let mut current = Err(DENY);
        trees.with_verified_checkout(*tree, &checkout, &mut || {
            current = scope(&self.inner.lock());
        });
        if current? != key || closed.load(Ordering::Acquire) {
            return Err(DENY);
        }
        let trees = Arc::clone(trees);
        let tree = *tree;
        let access = move || {
            enabled() && !closed.load(Ordering::Acquire) && trees.checkout_current(tree, &checkout)
        };
        Ok((reply.into(), Arc::new(access)))
    }

    #[cfg(feature = "test-support")]
    pub fn authority_held(&self) -> bool {
        self.inner.try_lock().is_none()
    }

    #[cfg(feature = "test-support")]
    pub async fn deliver_slack(
        self: &Arc<Self>,
        id: &str,
        thread: &str,
        message: &str,
        text: &str,
        active: impl Fn() -> bool + Send + Sync + 'static,
    ) -> SlackReply {
        self.deliver_slack_for_run(None, id, thread, message, text, move |run| {
            if !active() {
                return false;
            }
            run();
            true
        })
        .await
    }

    pub async fn deliver_slack_for_run(
        self: &Arc<Self>,
        source: Option<(u64, String)>,
        id: &str,
        thread: &str,
        message: &str,
        text: &str,
        active: impl Fn(&mut dyn FnMut()) -> bool + Send + Sync + 'static,
    ) -> SlackReply {
        Self::check_slack_text(text)?;
        if text.trim().is_empty()
            || !(1..=1024).contains(&id.len())
            || !valid_slack_id(thread)
            || !valid_slack_id(message)
        {
            return Err(REFUSED);
        }
        let (mut result, duplicate) = {
            let mut inner = self.inner.lock();
            if inner.stopped
                || !inner.messaging.settings.active(Slack)
                || !Self::slack_owner(&inner, source.as_ref())
                || (source.is_some() && !active(&mut || {}))
            {
                return Err(SLACK_OFF);
            }
            let target = &inner.messaging.settings.channels["slack"];
            let worktree = target.worktree.ok_or(MISSING)?;
            let model = target.model.clone();
            let mode = inner.slack_mode().session_mode();
            let account = inner.auth.as_ref().ok_or(SLACK_OFF)?.account.clone();
            let state = &mut inner.slack;
            if let Some((_, reply)) = state
                .recent
                .iter()
                .find(|(owner, reply)| owner == &account && reply["commandId"] == id)
            {
                return Ok(reply.clone());
            }
            if let Some(current) = &state.pending {
                if current.account != account || current.id != id {
                    return Err(RATE);
                }
                (current.result.clone(), true)
            } else {
                let now = std::time::Instant::now();
                #[cfg(feature = "test-support")]
                let now = state.clock.unwrap_or(now);
                if state
                    .last
                    .is_some_and(|last| now.duration_since(last).as_secs() < 2)
                {
                    return Err(RATE);
                }
                state.last = Some(now);
                let (done, result) = watch::channel(None);
                let pending = Arc::new(SlackPending {
                    message: message.to_owned(),
                    mode,
                    source,
                    active: Arc::new(active),
                    account,
                    id: id.to_owned(),
                    result: result.clone(),
                    cancel: CancellationToken::new(),
                });
                state.pending = Some(Arc::clone(&pending));
                let owner = Arc::clone(self);
                let (thread, text) = (thread.to_owned(), text.to_owned());
                let mut reply = serde_json::json!({"commandId": id, "revision": 0, "worktreeId": worktree,
                    "messageId": message, "outcome":"already_applied"});
                self.tasks.spawn(async move {
                    let send = owner.send_slack(&pending, thread, text, worktree, model);
                    let sent = send.await;
                    let mut inner = owner.inner.lock();
                    let state = &mut inner.slack;
                    if matches!(&state.pending, Some(current) if Arc::ptr_eq(current, &pending)) {
                        state.pending = None;
                    }
                    let recorded = sent.map(|session| {
                        reply["entityId"] = session.to_string().into();
                        let entry = (pending.account.clone(), reply.clone());
                        state.recent.push_front(entry);
                        state.recent.truncate(256);
                        reply
                    });
                    let cancelled = pending.cancel.is_cancelled();
                    done.send_replace(Some(if cancelled { Err(SLACK_OFF) } else { recorded }));
                });
                (result, false)
            }
        };
        result.changed().await.map_err(|_| REFUSED)?;
        let mut reply = result.borrow().clone().ok_or(REFUSED)??;
        if !duplicate {
            reply["outcome"] = "applied".into();
            reply["delivery"] = "accepted".into();
        }
        Ok(reply)
    }

    async fn send_slack(
        self: &Arc<Self>,
        pending: &SlackPending,
        thread: String,
        text: String,
        worktree: fleet_core::WorktreeId,
        model: Option<String>,
    ) -> Result<SessionId, &'static str> {
        use crate::ctx::{Caller, RemoteCaller};
        use fleet_core::event::TurnInput;
        use fleet_core::model::{HarnessKind, HarnessRef, SessionState::Parked, WorktreeState};
        use fleet_protocol::error::ErrorCode::NotFound;
        if !self.import_slack_roots().await.map_err(|_| REFUSED)? {
            return Err(REFUSED);
        }
        let sessions = self.sessions.get().and_then(Weak::upgrade).ok_or(REFUSED)?;
        sessions.wait_for_worktrees().await.map_err(|_| REFUSED)?;
        let commit = self.commit.lock().await;
        let mut accounts = self.inner.lock().slack.threads.clone();
        drop(commit);
        let target = self
            .store
            .read(move |db| fleet_store::worktrees::get(db, worktree))
            .await
            .map_err(|_| MISSING)?;
        if !target.is_some_and(|row| row.state == WorktreeState::Ready) {
            return Err(MISSING);
        }
        let trees = sessions.worktrees();
        let verified = trees.verify_checkout(worktree).await.ok_or(MISSING)?;
        let mut ctx = RequestCtx::internal();
        ctx.cancel = pending.cancel.child_token();
        ctx.caller = Caller::Remote(RemoteCaller { controller: None });
        let owner = Arc::clone(self);
        let (account, cancel) = (pending.account.clone(), pending.cancel.clone());
        let active = pending.active.clone();
        let source = pending.source.clone();
        let mode = pending.mode;
        let authorize: CommitGate = Arc::new(move |action| {
            let inner = owner.inner.lock();
            let settings = &inner.messaging.settings;
            !inner.stopped
                && !cancel.is_cancelled()
                && matches!(&inner.auth, Some(auth) if auth.account == account)
                && settings.active(Slack)
                && settings.channels.get("slack").and_then(|row| row.worktree) == Some(worktree)
                && mode.within(inner.slack_mode().session_mode())
                && Self::slack_owner(&inner, source.as_ref())
                && active(action)
        });
        let allowed = || authorize(&mut || {});
        let mut worktrees = HashMap::new();
        let mut dead = HashSet::new();
        for &id in accounts.values().flat_map(HashMap::values) {
            let keep = match sessions.get(id).await {
                Ok(row) => {
                    worktrees.insert(id, row.worktree_id);
                    let parked = if !row.hidden
                        && row.state == Parked
                        && let Some(target) = row.worktree_id
                    {
                        self.store
                            .read(move |db| fleet_store::worktrees::get(db, target))
                            .await
                            .map_err(|_| REFUSED)?
                            .is_some_and(|tree| tree.state == WorktreeState::Ready)
                    } else {
                        false
                    };
                    !row.hidden && (row.state.is_live() || parked)
                }
                Err(error) if error.code == NotFound => false,
                Err(_) => return Err(REFUSED),
            };
            if !keep {
                dead.insert(id);
            }
        }
        let prune = |_: &String, threads: &mut HashMap<_, _>| {
            threads.retain(|_, id| !dead.contains(id));
            !threads.is_empty()
        };
        if !dead.is_empty() {
            let _commit = self.commit.lock().await;
            accounts.clone_from(&self.inner.lock().slack.threads);
            accounts.retain(prune);
            self.save("slack", &accounts).await.map_err(|_| REFUSED)?;
            self.inner.lock().slack.set_threads(accounts.clone());
        }
        let threads = accounts.get(&pending.account);
        let thread = format!("{worktree}:{thread}");
        let mut created = false;
        let id = if let Some(&id) = threads.and_then(|map| map.get(&thread))
            && worktrees.get(&id).copied().flatten() == Some(worktree)
        {
            match load::<(String, String)>(&self.store, format!("remote.slack-owner/{id}")).await {
                Ok(None) => self
                    .write_slack_owner(id, Some(&pending.account))
                    .await
                    .map_err(|_| REFUSED)?,
                Ok(Some((o, a))) if o == self.origin.key() && a == pending.account => {}
                _ => return Err(REFUSED),
            }
            id
        } else {
            if accounts.values().map(HashMap::len).sum::<usize>() >= 3 {
                return Err("Slack reached the limit of 3 sessions on this computer.");
            }
            if !allowed() {
                return Err(SLACK_OFF);
            }
            let request = fleet_protocol::request::CreateSession {
                harness: HarnessRef::new(HarnessKind::Codex),
                worktree: Some(worktree),
                model: model.map(Into::into),
                permission_mode: Some(mode),
                initial_prompt: None,
                cwd: None,
                select: None,
                speed: None,
                reasoning_effort: None,
                endpoint: None,
                title: None,
                labels: fleet_core::session_labels::SessionLabels::default(),
                mcp_servers: None,
                no_endpoint: false,
                plugins: None,
                disabled_skills: Vec::new(),
            };
            let id = SessionId::new();
            self.mark_external_root(id).await.map_err(|_| REFUSED)?;
            self.write_slack_owner(id, Some(&pending.account))
                .await
                .map_err(|_| REFUSED)?;
            ctx.create_id = Some(id);
            let id = match sessions.create(&ctx, request).await {
                Ok(row) => row.id,
                Err(error) if error.code == NotFound => return Err(MISSING),
                Err(_) => return Err(REFUSED),
            };
            let commit = self.commit.lock().await;
            let previous = self.inner.lock().slack.threads.clone();
            if !allowed() {
                drop(commit);
                sessions.stop_if_unused(id).await;
                return Err(SLACK_OFF);
            }
            accounts.clone_from(&previous);
            let chats = accounts.entry(pending.account.clone()).or_default();
            chats.insert(thread.clone(), id);
            if self.save("slack", &accounts).await.is_err() {
                drop(commit);
                sessions.stop_if_unused(id).await;
                return Err(REFUSED);
            }
            if !allowed() {
                if self.save("slack", &previous).await.is_err() {
                    tracing::warn!("Could not restore Slack chats");
                }
                drop(commit);
                sessions.stop_if_unused(id).await;
                return Err(SLACK_OFF);
            }
            self.inner.lock().slack.set_threads(accounts);
            created = true;
            id
        };
        let mut input = TurnInput::text(text).from_origin(fleet_core::handoff::InputOrigin::Fleet);
        input.meta.set_source(ctx.sent_source(None).ok_or(REFUSED)?);
        let manager = Arc::clone(&sessions);
        let check = authorize.clone();
        let expected = Arc::new(verified.clone());
        let guard: crate::reach::SendGuard = Arc::new(move || {
            let manager = Arc::clone(&manager);
            let allowed = Arc::clone(&check);
            let expected = expected.clone();
            Box::pin(async move {
                let row = manager.get(id).await?;
                let ceiling = manager.autonomy(id, row.permission_mode).ceiling;
                if manager.worktrees().verify_checkout(worktree).await.as_ref() != Some(&*expected)
                    || !allowed(&mut || {})
                    || row.hidden
                    || row.worktree_id != Some(worktree)
                    || !ceiling.within(mode)
                {
                    return Err(ServiceError::unavailable(REFUSED).not_sent());
                }
                Ok(())
            })
        });
        let index = trees.clone();
        let check = authorize.clone();
        let current = Arc::new(move |action: &mut dyn FnMut()| {
            let mut sent = false;
            index.with_verified_checkout(worktree, &verified, &mut || sent = check(action));
            sent
        });
        #[cfg(feature = "test-support")]
        {
            let pause = self.inner.lock().slack.before_send.take();
            if let Some((ready, wait)) = pause {
                let _ = ready.send(id);
                let _ = wait.await;
            }
        }
        let check = crate::reach::CommitCheck {
            gate: current,
            direct_slack: true,
        };
        let send = sessions.send_checked(&ctx, id, input, guard, check, None);
        let sent = send.await;
        if let Err(error) = sent {
            if created && (error.not_sent || !allowed()) {
                let commit = self.commit.lock().await;
                let mut rows = self.inner.lock().slack.threads.clone();
                if let Some(chats) = rows.get_mut(&pending.account)
                    && chats.get(&thread) == Some(&id)
                {
                    chats.remove(&thread);
                    rows.retain(|_, chats| !chats.is_empty());
                    if self.save("slack", &rows).await.is_err() {
                        tracing::warn!("Could not save Slack chats after refusal");
                    }
                    self.inner.lock().slack.set_threads(rows);
                }
                drop(commit);
                sessions.stop_if_unused(id).await;
            }
            return Err(if !allowed() {
                SLACK_OFF
            } else if trees.verify_checkout(worktree).await.is_none() {
                MISSING
            } else if error.message == crate::sessions::RESTART_REFUSAL {
                LATER
            } else {
                REFUSED
            });
        }
        let turn = sent.map_err(|_| REFUSED)?;
        let _commit = self.commit.lock().await;
        let links = {
            let mut inner = self.inner.lock();
            let links = Arc::make_mut(&mut inner.slack.turns);
            links.retain(|(_, chat, ..)| !dead.contains(chat));
            links.push_front((pending.account.clone(), id, turn, pending.message.clone()));
            links.truncate(256);
            inner.slack.turns.clone()
        };
        if self.save("slack-turns", links.as_ref()).await.is_err() {
            tracing::warn!("Could not save Slack turns");
        }
        Ok(id)
    }

    async fn set_remote_messaging(
        self: &Arc<Self>,
        mut change: MessagingChange,
    ) -> ServiceResult<RemoteMessaging> {
        if let MessagingChange::Channel {
            model: fleet_core::Change::Set(model),
            ..
        } = &mut change
        {
            let trimmed = model.trim();
            if !(1..=256).contains(&trimmed.len()) {
                return Err(ServiceError::invalid(
                    "Model must contain 1 to 256 UTF-8 bytes",
                ));
            }
            if trimmed.len() != model.len() {
                *model = trimmed.to_owned();
            }
        }
        let account = self.inner.lock().account().map(str::to_owned);
        let owner = Arc::clone(self);
        self.finish(async move {
            let _commit = owner.commit.lock().await;
            let mut next = owner.inner.lock().messaging.clone();
            if let MessagingChange::PermissionMode {
                permission_mode, ..
            } = change
            {
                if owner.inner.lock().account() != account.as_deref() {
                    return Err(ServiceError::conflict("The Canopy account changed."));
                }
                next.slack_account = match permission_mode {
                    MessagingMode::Ask => None,
                    _ => Some(account.ok_or_else(|| {
                        ServiceError::conflict("Sign in to Canopy before you raise the Slack mode.")
                    })?),
                };
            }
            next.settings.apply(change);
            if next == owner.inner.lock().messaging {
                return Ok(owner.get_remote_messaging());
            }
            let raise = next.settings.channels["slack"].mode() != MessagingMode::Ask;
            if let Err(error) = owner.persist("messaging", &next, raise).await {
                let inner = owner.inner.lock();
                if (!next.settings.master || !next.settings.channels["slack"].enabled)
                    && !inner.auth_storage_unavailable
                    && inner.active_slack_mode() != MessagingMode::Ask
                {
                    return Err(ServiceError::internal(
                        "Fleet could not save the off setting. The raised Slack permission level is still active.",
                    ));
                }
                return Err(error);
            }
            let mut inner = owner.inner.lock();
            let previous = inner.slack_mode().session_mode();
            let old = &inner.messaging.settings;
            let new = &next.settings;
            let changed = (old.master && !new.master)
                || (old.channels["slack"].enabled && !new.channels["slack"].enabled)
                || old.channels["slack"].worktree != new.channels["slack"].worktree;
            inner.messaging = next;
            owner.publish_level(&inner);
            if changed {
                inner.slack.withdraw_status();
            }
            if changed || !previous.within(inner.slack_mode().session_mode()) {
                Self::cancel_slack_send(&inner);
            }
            let settings = inner.visible_messaging();
            drop(inner);
            owner.announce();
            Ok(settings)
        })
        .await
    }

    /// Changes settings; the durable operation survives cancellation of its caller.
    pub async fn set_remote_control(
        self: &Arc<Self>,
        enabled: Option<bool>,
        name: Option<String>,
    ) -> ServiceResult<RemoteControl> {
        let owner = Arc::clone(self);
        let revision = self.inner.lock().disable_revision;
        self.finish(async move {
            owner
                .set_remote_control_inner(enabled, name, revision)
                .await
        })
        .await
    }

    /// Settles a pairing; once started its durable write survives caller cancellation.
    pub async fn decide_remote_pairing(
        self: &Arc<Self>,
        request: &str,
        approve: bool,
    ) -> ServiceResult<RemoteControl> {
        let owner = Arc::clone(self);
        let request = request.to_owned();
        self.finish(async move { owner.decide_remote_pairing_inner(&request, approve).await })
            .await
    }

    /// The host runs exactly while this watch contains a generation.
    pub fn run(&self) -> watch::Receiver<Option<RemoteRun>> {
        self.run.subscribe()
    }
    /// Follows device renames without restarting the host.
    pub fn name(&self) -> watch::Receiver<String> {
        self.name.subscribe()
    }

    fn announce(&self) {
        self.catalogs.announce(Catalog::RemoteControl);
    }
    fn live(inner: &Inner) -> bool {
        inner.settings.enabled && inner.identity.is_some() && inner.auth.is_some() && !inner.stopped
    }
    fn cancel_inactive(&self) {
        let inner = self.inner.lock();
        if let Some(pending) = inner.slack.pending.clone()
            && (!Self::slack_owner(&inner, pending.source.as_ref())
                || !(pending.active)(&mut || {}))
        {
            drop(inner);
            pending.cancel.cancel();
        }
    }

    fn cancel_slack_send(inner: &Inner) {
        if let Some(pending) = &inner.slack.pending {
            pending.cancel.cancel();
        }
    }
    fn end_sessions(inner: &mut Inner, reason: LeaseEnd) {
        for (_, session) in inner.sessions.drain() {
            session.pinned.store(false, Ordering::Release);
            session.end.send_replace(Some(reason));
        }
        inner.slack.withdraw_status();
        Self::cancel_slack_send(inner);
    }
    // A request whose approval is saving is left in place: its commit
    // answers it, so the host and the person always get the same outcome.
    fn cancel_pending(inner: &mut Inner) {
        let open: Vec<_> = inner
            .pending
            .iter()
            .filter(|(_, request)| request.deciding.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        for id in open {
            if let Some(request) = inner.pending.remove(&id) {
                let _ = request.answer.send(PairingOutcome::Cancelled);
            }
        }
    }
    fn sync_run(&self, inner: &mut Inner) {
        let current = self.run.borrow().as_ref().map(|run| run.generation);
        if Self::live(inner) {
            if current.is_none() {
                inner.generation = inner.generation.wrapping_add(1);
                inner.host_state = RemoteState::Connecting;
                if let Some((identity, pkcs8)) = &inner.identity {
                    self.run.send_replace(Some(RemoteRun {
                        pkcs8: pkcs8.clone(),
                        install_id: identity.install_id.clone(),
                        generation: inner.generation,
                        allow_loopback: self
                            .origin
                            .address_policy()
                            .is_ok_and(|policy| policy != fleet_oauth::AddressPolicy::Public),
                    }));
                }
            }
        } else {
            inner.pairing_window = None;
            if current.is_some() {
                self.run.send_replace(None);
                Self::end_sessions(inner, LeaseEnd::Disabled);
                Self::cancel_pending(inner);
            }
        }
    }

    pub(super) fn suspend_auth(&self, epoch: u64) {
        self.inner.lock().suspended_auth = Some(epoch);
        self.sync_auth(None, false, false);
    }

    fn publish_level(&self, inner: &Inner) {
        let mut level = self.slack_level.lock(); // Lock order: inner -> slack_level -> fork_claim.
        let next = SlackLevel {
            raised: level.raised
                || inner.messaging.settings.channels["slack"].mode() != MessagingMode::Ask,
            account: inner.account().map(str::to_owned),
            mode: inner.active_slack_mode(),
            storage_unavailable: inner.auth_storage_unavailable,
        };
        let prev = std::mem::replace(&mut *level, next.clone());
        let dropped = (!prev.storage_unavailable && next.storage_unavailable)
            || (prev.account.is_some() && prev.account != next.account)
            || !prev.mode.session_mode().within(next.mode.session_mode());
        if dropped && let Some(sessions) = self.sessions.get().and_then(Weak::upgrade) {
            #[cfg(feature = "test-support")]
            assert!(self.slack_level.try_lock().is_none());
            sessions.note_authority_lowered();
        }
    }

    pub(super) fn sync_auth(
        &self,
        auth: Option<RemoteAuth>,
        storage_unavailable: bool,
        shutdown: bool,
    ) {
        let mut inner = self.inner.lock();
        let auth = auth.filter(|auth| inner.suspended_auth != Some(auth.epoch));
        let changed = inner.auth != auth
            || inner.auth_storage_unavailable != storage_unavailable
            || (!inner.stopped && shutdown);
        let previous_mode = inner.slack_mode();
        if inner.auth != auth {
            if inner.auth.as_ref().map(|old| &old.account) != auth.as_ref().map(|to| &to.account) {
                inner.slack.last = None;
            }
            inner.auth = auth;
            inner.pairing_window = None;
            self.run.send_replace(None);
            Self::end_sessions(&mut inner, LeaseEnd::Disabled);
            Self::cancel_pending(&mut inner);
        }
        inner.auth_storage_unavailable = storage_unavailable;
        let mode_changed = inner.slack_mode() != previous_mode;
        inner.stopped |= shutdown;
        if changed {
            self.publish_level(&inner);
        }
        self.sync_run(&mut inner);
        // While Remote Control is off its public state stays `off` whatever
        // the sign-in does, except a sign-in change can still change the
        // effective Slack permission mode.
        if (changed && inner.settings.enabled) || mode_changed {
            self.announce();
        }
    }

    /// The periodic retries; the Canopy service calls this every 30 s. A
    /// removal whose save failed is saved again from memory.
    pub async fn maintain(&self) {
        if !self.inner.lock().unsaved_removals.is_empty() {
            let _commit = self.commit.lock().await;
            let pins = self.inner.lock().pins.clone();
            if self.save("devices", &pins).await.is_ok() {
                self.inner.lock().unsaved_removals.clear();
                self.announce();
            }
        }
        let retry = {
            let inner = self.inner.lock();
            inner.settings.enabled && inner.identity.is_none() && !inner.stopped
        };
        if retry && self.vault.key_ready() {
            let _commit = self.commit.lock().await;
            self.load_identity().await;
        }
    }

    async fn load_identity(&self) {
        let result = self.read_or_create_identity().await;
        let mut inner = self.inner.lock();
        let before = inner.storage_failed;
        let loaded = inner.identity.is_none() && result.is_ok();
        if let Ok(identity) = result {
            inner.identity = Some(identity);
            inner.storage_failed = false;
        } else {
            inner.storage_failed = true;
        }
        self.sync_run(&mut inner);
        if before != inner.storage_failed || loaded {
            self.announce();
        }
    }

    async fn read_or_create_identity(&self) -> Result<(PublicIdentity, Zeroizing<Vec<u8>>), ()> {
        let row: Option<PublicIdentity> = load(
            &self.store,
            format!("remote.identity/{}", self.origin.key()),
        )
        .await
        .map_err(|_| ())?;
        let vault = Arc::clone(&self.vault);
        let id = format!("canopy/{}/relay-identity", self.origin.key());
        let expected = row.clone();
        let (pkcs8, public_key, device_id, install_id) = tokio::task::spawn_blocking(move || {
            let existing = vault.get(&id).map_err(|_| ())?;
            // A missing/corrupt secret must never replace an existing identity.
            let pkcs8 = match existing {
                Some(record) => Zeroizing::new(
                    BASE64URL_NOPAD
                        .decode(record.expose().as_bytes())
                        .map_err(|_| ())?,
                ),
                None if expected.is_some() => return Err(()),
                None => {
                    vault.writable(&id).map_err(|_| ())?;
                    let bytes = Zeroizing::new(Identity::generate_pkcs8().map_err(|_| ())?);
                    vault
                        .put(&id, &Secret::new(BASE64URL_NOPAD.encode(&bytes)))
                        .map_err(|_| ())?;
                    bytes
                }
            };
            let identity = Identity::from_pkcs8(&pkcs8).map_err(|_| ())?;
            let public_key = identity.public_key().to_base64url();
            let device_id = identity.device_id().as_str().to_owned();
            if expected
                .as_ref()
                .is_some_and(|row| row.public_key != public_key || row.device_id != device_id)
            {
                return Err(());
            }
            let install_id = expected.map_or_else(opaque_id, |row| row.install_id);
            Ok((pkcs8, public_key, device_id, install_id))
        })
        .await
        .map_err(|_| ())??;
        let identity = PublicIdentity {
            public_key,
            device_id,
            install_id,
        };
        if row.is_none() {
            self.save("identity", &identity).await.map_err(|_| ())?;
        }
        Ok((identity, pkcs8))
    }

    async fn save<T: Serialize + Sync>(&self, kind: &str, value: &T) -> ServiceResult<()> {
        self.persist(kind, value, false).await
    }

    async fn persist(&self, kind: &str, value: &impl Serialize, raise: bool) -> ServiceResult<()> {
        let value = serde_json::to_vec(value)
            .map_err(|_| ServiceError::internal("Remote Control state could not be encoded"))?;
        let key = format!("remote.{kind}/{}", self.origin.key());
        let mut write = WriteCmd::PutKv { key, value };
        if raise {
            let key = SLACK_RAISED.into();
            write = WriteCmd::Batch(vec![write, WriteCmd::PutKv { key, value: vec![] }]);
        }
        if kind == "slack" {
            return self.write_link(write).await;
        }
        self.store
            .write(write)
            .await
            .map_err(|_| ServiceError::internal("Remote Control state could not be saved"))?;
        Ok(())
    }

    /// Reads public state from memory only.
    pub fn get_remote_control(&self) -> RemoteControl {
        let inner = self.inner.lock();
        let state = if !inner.unsaved_removals.is_empty() {
            // A removal is in effect in memory but not saved yet; maintain()
            // retries it. Until then a restart could bring the device back.
            RemoteState::Error {
                reason: RemoteErrorReason::StorageUnavailable,
                detail: Some("removal_not_saved".to_owned()),
            }
        } else if inner.settings.enabled && inner.storage_failed {
            RemoteState::Error {
                reason: RemoteErrorReason::StorageUnavailable,
                detail: None,
            }
        } else if !inner.settings.enabled {
            RemoteState::Off
        } else if inner.auth.is_none() {
            RemoteState::SignedOut
        } else {
            inner.host_state.clone()
        };
        let mut pending: Vec<_> = inner.pending.values().map(|p| p.display.clone()).collect();
        pending.sort_by(|a, b| a.request.cmp(&b.request));
        RemoteControl {
            enabled: inner.settings.enabled && !inner.storage_failed,
            name: inner.settings.name.clone(),
            state,
            devices: inner
                .pins
                .iter()
                .filter(|p| admissible(&inner, p))
                .map(|p| RemoteDevice {
                    device: p.device_id.clone(),
                    name: p.name.clone(),
                    platform: p.platform.clone(),
                    kind: p.kind,
                    paired_at: p.paired_at,
                })
                .collect(),
            sessions: inner.sessions.values().map(|s| s.display.clone()).collect(),
            pairing: RemotePairing {
                link_expires_at: inner
                    .pairing_window
                    .as_ref()
                    .filter(|window| window.deadline > tokio::time::Instant::now())
                    .map(|window| window.expires_at),
                pending,
            },
        }
    }

    /// Opens a fresh ten-minute link while the host is live.
    pub fn open_remote_pairing(&self) -> ServiceResult<RemotePairingLink> {
        let mut inner = self.inner.lock();
        if !Self::live(&inner) {
            return Err(ServiceError::unavailable("Remote Control is not running"));
        }
        let identity = inner
            .identity
            .as_ref()
            .ok_or_else(|| ServiceError::unavailable("Remote Control identity is unavailable"))?;
        let device = DeviceId::parse(&identity.0.device_id)
            .map_err(|_| ServiceError::internal("Remote Control identity is invalid"))?;
        let secret = PairingSecret::generate()
            .map_err(|_| ServiceError::unavailable("Could not create a pairing secret"))?;
        let link = pairing::link(self.origin.as_str(), &device, &secret)
            .map_err(|_| ServiceError::internal("Could not create a pairing link"))?;
        let expires_at = Timestamp(Timestamp::now().0.saturating_add(600_000));
        inner.pairing_window = Some(PairingWindow {
            secret,
            expires_at,
            deadline: tokio::time::Instant::now() + pairing::WINDOW,
        });
        self.announce();
        Ok(RemotePairingLink { link, expires_at })
    }

    /// Closes the link, if open.
    pub fn close_remote_pairing(&self) {
        if self.inner.lock().pairing_window.take().is_some() {
            self.announce();
        }
    }

    /// Changes settings. Disable wins in memory even when its durable save fails.
    async fn set_remote_control_inner(
        &self,
        enabled: Option<bool>,
        name: Option<String>,
        revision: u64,
    ) -> ServiceResult<RemoteControl> {
        let name = name.map(|s| s.trim().to_owned());
        if name
            .as_ref()
            // Canopy's relay counts UTF-16 code units (1 to 120), and drops a
            // device update that breaks the rule.
            .is_some_and(|s| !(1..=120).contains(&s.encode_utf16().count()))
        {
            return Err(ServiceError::invalid(
                "Remote Control name must be 1 to 120 characters (UTF-16 code units)",
            ));
        }
        if enabled == Some(false) {
            let mut inner = self.inner.lock();
            inner.disable_revision = inner.disable_revision.wrapping_add(1);
            inner.settings.enabled = false;
            inner.storage_failed = false;
            self.publish_level(&inner);
            Self::cancel_pending(&mut inner);
            Self::end_sessions(&mut inner, LeaseEnd::Disabled);
            self.sync_run(&mut inner);
            self.announce();
        }
        let _commit = self.commit.lock().await;
        let (mut settings, overtaken) = {
            let inner = self.inner.lock();
            (inner.settings.clone(), inner.disable_revision != revision)
        };
        if let Some(enabled) = enabled {
            settings.enabled = enabled;
        }
        // A disable that started after this call must also win on disk.
        if overtaken {
            settings.enabled = false;
        }
        if let Some(name) = name {
            settings.name = name;
        }
        self.save("settings", &settings).await?;
        {
            let mut inner = self.inner.lock();
            // A disable that started during the save; it saves after this.
            if inner.disable_revision != revision {
                settings.enabled = false;
            }
            inner.settings = settings;
            self.publish_level(&inner);
            self.name.send_if_modified(|name| {
                if *name == inner.settings.name {
                    false
                } else {
                    name.clone_from(&inner.settings.name);
                    true
                }
            });
            self.sync_run(&mut inner);
        }
        if enabled == Some(true) && self.inner.lock().identity.is_none() {
            self.load_identity().await;
        }
        self.announce();
        Ok(self.get_remote_control())
    }

    /// A pin is unavailable as soon as removal starts.
    pub fn pinned(&self, device_id: &str) -> Option<PinRecord> {
        let inner = self.inner.lock();
        inner
            .pins
            .iter()
            .find(|pin| pin.device_id == device_id && admissible(&inner, pin))
            .cloned()
    }

    /// Finds a pin by its public key. Removal hides it before the save starts.
    pub fn pinned_by_key(&self, public_key: &str) -> Option<PinRecord> {
        let inner = self.inner.lock();
        inner
            .pins
            .iter()
            .find(|pin| pin.public_key == public_key && admissible(&inner, pin))
            .cloned()
    }

    /// Spends a browser proof once and saves its pin before approving it.
    pub async fn pair_by_proof(
        self: &Arc<Self>,
        request: PairingRequest,
        transcript: [u8; 32],
        proof: String,
    ) -> PairingOutcome {
        self.pair_by_proof_in(None, request, transcript, proof)
            .await
    }

    /// [`Self::pair_by_proof`] for a host of one run: a host of an older run
    /// is declined.
    pub async fn pair_by_proof_for_run(
        self: &Arc<Self>,
        run: u64,
        request: PairingRequest,
        transcript: [u8; 32],
        proof: String,
    ) -> PairingOutcome {
        self.pair_by_proof_in(Some(run), request, transcript, proof)
            .await
    }

    async fn pair_by_proof_in(
        self: &Arc<Self>,
        run: Option<u64>,
        request: PairingRequest,
        transcript: [u8; 32],
        proof: String,
    ) -> PairingOutcome {
        let (generation, removal_epoch) = {
            let inner = self.inner.lock();
            if request.kind != RemoteKind::Browser
                || !Self::live(&inner)
                || run.is_some_and(|run| run != inner.generation)
            {
                return PairingOutcome::Declined;
            }
            (inner.generation, removal_epoch(&inner, &request.device_id))
        };
        let owner = Arc::clone(self);
        // The tracked task finishes or repairs the save even if the caller
        // leaves. A caller that leaves withdraws: the flag is set when this
        // future drops, and the final check cancels the pairing.
        let withdrawn = Withdrawal::default();
        let flag = Arc::clone(&withdrawn.0);
        self.finish(async move {
            Ok(owner
                .pair_by_proof_inner(request, transcript, proof, generation, removal_epoch, flag)
                .await)
        })
        .await
        .unwrap_or(PairingOutcome::Failed)
    }

    async fn pair_by_proof_inner(
        &self,
        request: PairingRequest,
        transcript: [u8; 32],
        proof: String,
        generation: u64,
        removal_epoch: u64,
        withdrawn: Arc<AtomicBool>,
    ) -> PairingOutcome {
        let _commit = self.commit.lock().await;
        let pin = {
            let mut inner = self.inner.lock();
            if !pairing_admissible(&inner, generation, &request.device_id, removal_epoch)
                || !inner.pairing_window.as_ref().is_some_and(|window| {
                    window.deadline > tokio::time::Instant::now()
                        && pairing::verify_proof(&window.secret, &transcript, &proof)
                })
            {
                return PairingOutcome::Declined;
            }
            // Spend before the first await. A failed save requires a new link.
            let deadline = inner
                .pairing_window
                .take()
                .map_or_else(tokio::time::Instant::now, |window| window.deadline);
            (
                PinRecord {
                    device_id: request.device_id.clone(),
                    public_key: request.public_key,
                    name: request.name,
                    platform: request.platform,
                    kind: request.kind,
                    paired_at: Timestamp::now(),
                    account: inner.auth.as_ref().map(|auth| auth.account.clone()),
                },
                deadline,
            )
        };
        let (pin, deadline) = pin;
        let device = pin.device_id.clone();
        let outcome = self
            .commit_pin(pin, removal_epoch, |inner| {
                pairing_admissible(inner, generation, &device, removal_epoch)
                    && !withdrawn.load(Ordering::Acquire)
                    // A link that expired before the final check pairs nothing.
                    && deadline > tokio::time::Instant::now()
            })
            .await;
        self.announce();
        outcome
    }

    /// Saves an approved pin in two steps; the caller holds the commit lock.
    ///
    /// The first save stages the pin, which `open` drops. The final check
    /// (`still_valid`) after that save is the order point. A pairing that
    /// ended before it (a disable, a sign-out, a removal, an expiry or a
    /// withdrawal) is cancelled, and its staged pin never pins the device. A
    /// pairing that passes it wins: its final save is submitted and nothing
    /// undoes it. A disable or a sign-out that starts during the final save
    /// takes effect right after, like for any pin, so no session is admitted
    /// while Remote Control is off or signed out. Only a removal of this
    /// device can still end it: that removal waits for the commit lock and
    /// then saves its own list, which removes the pin.
    async fn commit_pin(
        &self,
        pin: PinRecord,
        removal_epoch: u64,
        still_valid: impl Fn(&Inner) -> bool,
    ) -> PairingOutcome {
        let key = (
            pin.account.clone().unwrap_or_default(),
            pin.device_id.clone(),
        );
        let _committing = Committing::start(&self.inner, key.clone());
        let same =
            |other: &PinRecord| other.device_id == pin.device_id && other.account == pin.account;
        // The staged list keeps a re-paired device's committed pin, so a
        // failed or interrupted re-pair leaves the old pairing in place.
        let staged: Vec<StoredPin> = {
            let inner = self.inner.lock();
            inner
                .pins
                .iter()
                .map(|other| StoredPin {
                    pin: other.clone(),
                    staged: false,
                })
                .chain(std::iter::once(StoredPin {
                    pin: pin.clone(),
                    staged: true,
                }))
                .collect()
        };
        if self.save("devices", &staged).await.is_err() {
            return PairingOutcome::Failed;
        }
        let final_pins = {
            let inner = self.inner.lock();
            // A removal that arrived before the final check cancels: no
            // final pin is written, and its staged pin is dropped.
            (still_valid(&inner) && !inner.remove_after_commit.contains(&key)).then(|| {
                let mut pins = inner.pins.clone();
                pins.retain(|other| !same(other));
                pins.push(pin.clone());
                pins
            })
        };
        let Some(final_pins) = final_pins else {
            // The staged pin is dropped at the next start, also when this
            // repair fails.
            let pins = self.inner.lock().pins.clone();
            let _ = self.save("devices", &pins).await;
            return PairingOutcome::Cancelled;
        };
        if self.save("devices", &final_pins).await.is_err() {
            // The staged pin stays on disk and is dropped at the next start.
            return PairingOutcome::Failed;
        }
        let mut inner = self.inner.lock();
        // The marker comes first: a removal during the final save also
        // advanced the epoch, and the approval still won (decision A).
        if !inner.remove_after_commit.contains(&key)
            && inner.removal_epochs.get(&key).copied().unwrap_or(0) != removal_epoch
        {
            // A removal that started before this commit; its own save, after
            // this one, removes the pin.
            return PairingOutcome::Cancelled;
        }
        if inner.remove_after_commit.contains(&key) {
            // A removal during the final save: the approval won (decision A),
            // so both sides get Approved; the pin never enters memory, and the
            // removal's save follows this one. No pairing is reported as
            // cancelled while its pin is on disk.
            return PairingOutcome::Approved;
        }
        // Apply only this pin: a removal of another device during the saves
        // already changed memory, and its own save follows this one.
        if admissible(&inner, &pin) {
            Self::unpin(&inner, &pin.device_id);
        }
        inner.pins.retain(|other| !same(other));
        inner.pins.push(pin);
        PairingOutcome::Approved
    }

    /// Registers a bounded, cancellable three-minute code request.
    pub async fn request_pairing(self: &Arc<Self>, request: PairingRequest) -> PairingOutcome {
        self.request_pairing_in(None, request).await
    }

    /// [`Self::request_pairing`] for a host of one run: a host of an older
    /// run is refused.
    pub async fn request_pairing_for_run(
        self: &Arc<Self>,
        run: u64,
        request: PairingRequest,
    ) -> PairingOutcome {
        self.request_pairing_in(Some(run), request).await
    }

    async fn request_pairing_in(
        self: &Arc<Self>,
        run: Option<u64>,
        request: PairingRequest,
    ) -> PairingOutcome {
        let id = opaque_id();
        let (answer, result) = oneshot::channel();
        let deadline = tokio::time::Instant::now() + PAIRING_TTL;
        {
            let mut inner = self.inner.lock();
            if !Self::live(&inner)
                || run.is_some_and(|run| run != inner.generation)
                || inner.pending.len() >= MAX_PENDING
            {
                return PairingOutcome::Cancelled;
            }
            let generation = inner.generation;
            let removal_epoch = removal_epoch(&inner, &request.device_id);
            let display = RemotePairingRequest {
                request: id.clone(),
                controller_name: request.name.clone(),
                kind: request.kind,
                code: request.code.clone(),
                expires_at: Timestamp(Timestamp::now().0.saturating_add(180_000)),
            };
            inner.pending.insert(
                id.clone(),
                Pending {
                    display,
                    request,
                    generation,
                    removal_epoch,
                    deadline,
                    deciding: None,
                    answer,
                },
            );
        }
        let deciding = id.clone();
        let _guard = PairingGuard {
            service: Arc::clone(self),
            id,
        };
        self.announce();
        let mut result = result;
        tokio::select! {
            biased;
            outcome = &mut result => outcome.unwrap_or(PairingOutcome::Cancelled),
            () = tokio::time::sleep_until(deadline) => {
                // Under the state lock: an outcome already sent wins; a
                // request whose approval is saving waits for that save;
                // otherwise the request expires here, so no approval can
                // start after this.
                let saving = {
                    let mut inner = self.inner.lock();
                    if let Ok(outcome) = result.try_recv() {
                        return outcome;
                    }
                    let saving = inner
                        .pending
                        .get(&deciding)
                        .is_some_and(|pending| pending.deciding.is_some());
                    if !saving {
                        inner.pending.remove(&deciding);
                    }
                    saving
                };
                if saving {
                    result.await.unwrap_or(PairingOutcome::Cancelled)
                } else {
                    self.announce();
                    PairingOutcome::Expired
                }
            }
        }
    }

    /// Settles one request, saving an approved pin before answering the host.
    async fn decide_remote_pairing_inner(
        &self,
        request: &str,
        approve: bool,
    ) -> ServiceResult<RemoteControl> {
        let step = {
            let mut inner = self.inner.lock();
            let account = inner.auth.as_ref().map(|auth| auth.account.clone());
            let Some(pending) = inner.pending.get_mut(request) else {
                return Err(ServiceError::not_found("Remote pairing request"));
            };
            // A second approval waits for the first and reports its outcome,
            // so it never says "not paired" for a device the first one pins.
            if let Some(first) = &pending.deciding {
                if !approve {
                    return Err(ServiceError::conflict(
                        "Remote pairing request is already being decided",
                    ));
                }
                Approval::Wait(first.clone())
            } else {
                if pending.deadline <= tokio::time::Instant::now() {
                    if let Some(pending) = inner.pending.remove(request) {
                        let _ = pending.answer.send(PairingOutcome::Expired);
                    }
                    self.announce();
                    return Err(ServiceError::not_found("Remote pairing request"));
                }
                if !approve {
                    if let Some(pending) = inner.pending.remove(request) {
                        let _ = pending.answer.send(PairingOutcome::Declined);
                    }
                    self.announce();
                    drop(inner);
                    return Ok(self.get_remote_control());
                }
                let (settled, first) = watch::channel(None);
                pending.deciding = Some(first);
                Approval::Commit {
                    pin: PinRecord {
                        device_id: pending.request.device_id.clone(),
                        public_key: pending.request.public_key.clone(),
                        name: pending.request.name.clone(),
                        platform: pending.request.platform.clone(),
                        kind: pending.request.kind,
                        paired_at: Timestamp::now(),
                        account,
                    },
                    generation: pending.generation,
                    removal_epoch: pending.removal_epoch,
                    settled,
                }
            }
        };
        let (pin, generation, removal_epoch, settled) = match step {
            Approval::Wait(mut first) => {
                let outcome = first
                    .wait_for(Option::is_some)
                    .await
                    .ok()
                    .and_then(|outcome| *outcome)
                    .unwrap_or(PairingOutcome::Cancelled);
                return self.approval_result(outcome);
            }
            Approval::Commit {
                pin,
                generation,
                removal_epoch,
                settled,
            } => (pin, generation, removal_epoch, settled),
        };
        let _commit = self.commit.lock().await;
        let valid = {
            let mut inner = self.inner.lock();
            let valid = pairing_valid(&inner, request, generation, &pin.device_id);
            if !valid && let Some(pending) = inner.pending.remove(request) {
                let outcome = if pending.deadline <= tokio::time::Instant::now() {
                    PairingOutcome::Expired
                } else {
                    PairingOutcome::Cancelled
                };
                let _ = pending.answer.send(outcome);
            }
            valid
        };
        if !valid {
            settled.send_replace(Some(PairingOutcome::Cancelled));
            self.announce();
            return Err(pairing_cancelled());
        }
        let device = pin.device_id.clone();
        // An expiry before the final check cancels the pairing (decision A);
        // the deadline branch waits for this outcome.
        let outcome = self
            .commit_pin(pin, removal_epoch, |inner| {
                pairing_valid(inner, request, generation, &device)
            })
            .await;
        if let Some(pending) = self.inner.lock().pending.remove(request) {
            let _ = pending.answer.send(outcome);
        }
        settled.send_replace(Some(outcome));
        self.announce();
        self.approval_result(outcome)
    }

    /// What an approval answers the person for the outcome of its save.
    fn approval_result(&self, outcome: PairingOutcome) -> ServiceResult<RemoteControl> {
        match outcome {
            PairingOutcome::Approved => Ok(self.get_remote_control()),
            PairingOutcome::Failed => Err(ServiceError::internal(
                "Remote Control state could not be saved",
            )),
            _ => Err(pairing_cancelled()),
        }
    }

    /// Removes a pin immediately, then persists the remaining public pins.
    pub async fn remove_remote_device(
        self: &Arc<Self>,
        device: &str,
    ) -> ServiceResult<RemoteControl> {
        let owner = Arc::clone(self);
        let device = device.to_owned();
        self.finish(async move {
            owner.remove(&device, None).await?;
            Ok(owner.get_remote_control())
        })
        .await
    }

    async fn remove(&self, device: &str, except: Option<&str>) -> ServiceResult<()> {
        let key = {
            let mut inner = self.inner.lock();
            // Removal acts on the current account's pin only.
            let Some(key) = device_key(&inner, device) else {
                return Err(ServiceError::not_found("Remote device"));
            };
            if let Some(id) = except {
                // `pair.revoke`: its session must still be live, under this
                // lock, so an ended session cannot remove a pin.
                if inner.sessions.get(id).is_none_or(|session| {
                    session.display.device != device || !session.pinned.load(Ordering::Acquire)
                }) {
                    return Err(ServiceError::conflict("Remote session already ended"));
                }
            } else if !inner
                .pins
                .iter()
                .any(|pin| pin.device_id == device && admissible(&inner, pin))
                && !inner.unsaved_removals.contains(&key)
                && !inner.committing.contains(&key)
            {
                return Err(ServiceError::not_found("Remote device"));
            }
            if inner.committing.contains(&key) {
                // The pin is being saved: the commit sees this marker, and
                // this removal's save follows the commit.
                inner.remove_after_commit.insert(key.clone());
            }
            // Always: a request for this device that is queued behind the
            // commit keeps the old epoch and is cancelled by its final check.
            let epoch = inner.removal_epochs.entry(key.clone()).or_default();
            *epoch = epoch.wrapping_add(1);
            let account = key.0.clone();
            Self::unpin(&inner, device);
            inner.pins.retain(|p| {
                !(p.device_id == device && p.account.as_deref() == Some(account.as_str()))
            });
            inner.sessions.retain(|id, session| {
                let end = session.display.device == device && Some(id.as_str()) != except;
                if end {
                    session.end.send_replace(Some(LeaseEnd::Revoked));
                }
                !end
            });
            let ids: Vec<_> = inner
                .pending
                .iter()
                // A request that is saving is answered by its commit, which
                // sees this removal.
                .filter(|(_, p)| p.request.device_id == device && p.deciding.is_none())
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                if let Some(pending) = inner.pending.remove(&id) {
                    let _ = pending.answer.send(PairingOutcome::Cancelled);
                }
            }
            key
        };
        self.cancel_inactive();
        self.announce();
        let _commit = self.commit.lock().await;
        let pins = self.inner.lock().pins.clone();
        let saved = self.save("devices", &pins).await;
        let changed = {
            let mut inner = self.inner.lock();
            if saved.is_ok() {
                inner.unsaved_removals.remove(&key)
            } else {
                inner.unsaved_removals.insert(key)
            }
        };
        // The state shows `removal_not_saved` while a removal is unsaved.
        if changed {
            self.announce();
        }
        saved
    }

    /// Registers a lease atomically with the pin/key/kind and run checks.
    pub fn admit(
        self: &Arc<Self>,
        device_id: &str,
        public_key: &str,
        kind: RemoteKind,
    ) -> Result<SessionLease, AdmitRefusal> {
        self.admit_in(None, device_id, public_key, kind)
    }

    /// [`Self::admit`] for a host of one run: a host of an older run is
    /// refused, atomically with the registry.
    pub fn admit_for_run(
        self: &Arc<Self>,
        run: u64,
        device_id: &str,
        public_key: &str,
        kind: RemoteKind,
    ) -> Result<SessionLease, AdmitRefusal> {
        self.admit_in(Some(run), device_id, public_key, kind)
    }

    fn unpin(inner: &Inner, device: &str) {
        for session in inner.sessions.values() {
            if session.display.device == device {
                session.pinned.store(false, Ordering::Release);
            }
        }
    }

    fn admit_in(
        self: &Arc<Self>,
        run: Option<u64>,
        device_id: &str,
        public_key: &str,
        kind: RemoteKind,
    ) -> Result<SessionLease, AdmitRefusal> {
        let mut inner = self.inner.lock();
        if !Self::live(&inner) || run.is_some_and(|run| run != inner.generation) {
            return Err(AdmitRefusal::Disabled);
        }
        let pin = inner
            .pins
            .iter()
            .find(|p| {
                p.device_id == device_id
                    && p.public_key == public_key
                    && p.kind == kind
                    && admissible(&inner, p)
            })
            .ok_or(AdmitRefusal::NotPaired)?;
        let id = opaque_id();
        let display = RemoteSession {
            session: id.clone(),
            device: device_id.to_owned(),
            name: pin.name.clone(),
            kind,
            started_at: Timestamp::now(),
        };
        let (end, ended) = watch::channel(None);
        let pinned = Arc::new(AtomicBool::new(true));
        let session = LiveSession {
            display,
            public_key: public_key.to_owned(),
            pinned: pinned.clone(),
            end,
        };
        inner.sessions.insert(id.clone(), session);
        self.announce();
        Ok(SessionLease {
            pinned,
            id,
            device: device_id.to_owned(),
            service: Arc::clone(self),
            ended,
        })
    }

    /// Ends exactly one live session.
    pub fn disconnect_remote_session(&self, session: &str) -> ServiceResult<RemoteControl> {
        let mut inner = self.inner.lock();
        let ended = inner
            .sessions
            .remove(session)
            .ok_or_else(|| ServiceError::not_found("Remote session"))?;
        ended.end.send_replace(Some(LeaseEnd::Disconnected));
        drop(inner);
        self.cancel_inactive();
        self.announce();
        Ok(self.get_remote_control())
    }

    /// The requesting lease survives until its caller has sent the revoke reply.
    pub async fn revoke(self: &Arc<Self>, lease: &SessionLease) -> ServiceResult<()> {
        if !Arc::ptr_eq(self, &lease.service) {
            return Err(ServiceError::invalid(
                "Remote lease belongs to another service",
            ));
        }
        let owner = Arc::clone(self);
        let device = lease.device.clone();
        let id = lease.id.clone();
        self.finish(async move { owner.remove(&device, Some(&id)).await })
            .await
    }

    /// Records a host state, without copying arbitrary text into public events.
    pub fn report_state(&self, state: RemoteState) {
        let state = match state {
            RemoteState::Error { reason, detail } => RemoteState::Error {
                reason,
                detail: detail.filter(|code| {
                    (1..=64).contains(&code.len())
                        && code.bytes().all(|byte| {
                            byte.is_ascii_lowercase()
                                || byte.is_ascii_digit()
                                || matches!(byte, b'_' | b'.' | b'-')
                        })
                }),
            },
            RemoteState::Connecting | RemoteState::Online => state,
            _ => return,
        };
        let mut inner = self.inner.lock();
        if Self::live(&inner) && inner.host_state != state {
            inner.host_state = state;
            self.announce();
        }
    }

    /// Mints one token; rejected keys expire through Canopy's existing guarded path.
    pub async fn mint_relay_token(&self) -> Result<MintedTokenParts, MintFailure> {
        let owner = self
            .canopy
            .get()
            .and_then(Weak::upgrade)
            .ok_or(MintFailure::SignedOut)?;
        let device = {
            let inner = self.inner.lock();
            if !Self::live(&inner) {
                return Err(MintFailure::SignedOut);
            }
            inner
                .identity
                .as_ref()
                .map(|(id, _)| id.device_id.clone())
                .ok_or(MintFailure::Unavailable)?
        };
        let (epoch, key) = {
            let inner = owner.inner.lock();
            (
                inner.generation,
                inner.key.clone().ok_or(MintFailure::SignedOut)?,
            )
        };
        match owner.client.mint_relay_token(&key, &device).await {
            Ok(parts) => {
                let token = Zeroizing::new(parts.token);
                let expires_at = parts
                    .expires_at
                    .parse::<jiff::Timestamp>()
                    .map_err(|_| MintFailure::Unavailable)?
                    .as_millisecond();
                Ok(MintedTokenParts {
                    token,
                    relay_url: parts.relay_url,
                    expires_at: Timestamp(expires_at),
                })
            }
            Err(CanopyError::Unauthorized) => {
                owner.expire_rejected_key(epoch, &key).await;
                Err(MintFailure::SignedOut)
            }
            Err(CanopyError::Http { status, code, .. }) if status < 500 => {
                Err(MintFailure::Refused { code })
            }
            Err(_) => Err(MintFailure::Unavailable),
        }
    }
}

fn pairing_admissible(inner: &Inner, generation: u64, device: &str, removal_epoch: u64) -> bool {
    RemoteService::live(inner)
        && inner.generation == generation
        && removal_epoch == self::removal_epoch(inner, device)
}
fn pairing_valid(inner: &Inner, id: &str, generation: u64, device: &str) -> bool {
    inner.pending.get(id).is_some_and(|p| {
        pairing_admissible(inner, generation, device, p.removal_epoch)
            && p.deadline > tokio::time::Instant::now()
            && !p.answer.is_closed()
    })
}

/// The approval did not pair the device: the request expired, or a removal,
/// a disable or the controller ended it first.
fn pairing_cancelled() -> ServiceError {
    ServiceError::conflict(
        "Remote pairing request ended before it was approved; the device is not paired",
    )
}

fn opaque_id() -> String {
    uuid::Builder::from_random_bytes(rand::random())
        .into_uuid()
        .to_string()
}
async fn load<T: serde::de::DeserializeOwned + Send + 'static>(
    store: &Store,
    key: String,
) -> ServiceResult<Option<T>> {
    store
        .read(move |conn| fleet_store::kv::get(conn, &key))
        .await?
        .map(|bytes| {
            serde_json::from_slice(&bytes)
                .map_err(|_| ServiceError::internal("Invalid Remote Control state"))
        })
        .transpose()
}
struct PairingGuard {
    service: Arc<RemoteService>,
    id: String,
}
impl Drop for PairingGuard {
    fn drop(&mut self) {
        if self.service.inner.lock().pending.remove(&self.id).is_some() {
            self.service.announce();
        }
    }
}

/// One live session. Dropping it deregisters and announces the change.
#[derive(Debug)]
pub struct SessionLease {
    pinned: Arc<AtomicBool>,
    id: String,
    device: String,
    service: Arc<RemoteService>,
    ended: watch::Receiver<Option<LeaseEnd>>,
}
impl SessionLease {
    pub fn pin_current(&self) -> bool {
        self.pinned.load(Ordering::Acquire)
    }

    /// Opaque public session id.
    pub fn id(&self) -> &str {
        &self.id
    }
    /// Why this session must close, or `None` while it may continue.
    #[must_use]
    pub fn end(&self) -> Option<LeaseEnd> {
        (*self.ended.borrow()).or_else(|| {
            // The registry dropped the session without a reason.
            self.ended
                .has_changed()
                .is_err()
                .then_some(LeaseEnd::Disabled)
        })
    }
    /// Waits until this session must close. Can be called more than once.
    pub async fn ended(&self) -> LeaseEnd {
        let mut ended = self.ended.clone();
        loop {
            if let Some(reason) = *ended.borrow_and_update() {
                return reason;
            }
            if ended.changed().await.is_err() {
                return LeaseEnd::Disabled;
            }
        }
    }
}
impl Drop for SessionLease {
    fn drop(&mut self) {
        if self
            .service
            .inner
            .lock()
            .sessions
            .remove(&self.id)
            .is_some()
        {
            self.service.cancel_inactive();
            self.service.announce();
        }
    }
}

pub(crate) async fn handle(
    service: &Arc<RemoteService>,
    _ctx: &RequestCtx,
    body: RequestBody,
) -> ServiceResult<ResponseBody> {
    let result = match body {
        RequestBody::OpenRemotePairing => {
            return service
                .open_remote_pairing()
                .map(ResponseBody::RemotePairingLink);
        }
        RequestBody::CloseRemotePairing => {
            service.close_remote_pairing();
            return Ok(ResponseBody::Ok);
        }
        RequestBody::GetRemoteControl => service.get_remote_control(),
        RequestBody::GetRemoteMessaging => {
            return Ok(ResponseBody::RemoteMessaging(
                service.get_remote_messaging(),
            ));
        }
        RequestBody::SetRemoteMessaging(change) => {
            return service
                .set_remote_messaging(change)
                .await
                .map(ResponseBody::RemoteMessaging);
        }
        RequestBody::SetRemoteControl { enabled, name } => {
            service.set_remote_control(enabled, name).await?
        }
        RequestBody::DecideRemotePairing { request, approve } => {
            service.decide_remote_pairing(&request, approve).await?
        }
        RequestBody::RemoveRemoteDevice { device } => service.remove_remote_device(&device).await?,
        RequestBody::DisconnectRemoteSession { session } => {
            service.disconnect_remote_session(&session)?
        }
        _ => return Err(ServiceError::invalid("Expected a Remote Control method")),
    };
    Ok(ResponseBody::RemoteControl(result))
}
