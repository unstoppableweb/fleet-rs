//! The daemon's Canopy sign-in owner. Public account facts and sealed keys
//! commit together; an exchange that loses its generation revokes its key.

use std::{collections::HashMap, sync::Arc, time::Duration};

use fleet_canopy::{CanopyError, Client, ClientInfo, ExchangeError, Origin, TokenResponse};
use fleet_core::{
    CanopySignInId, Timestamp,
    canopy::{
        CanopyAccount, CanopyAccountChange, CanopyAccountState, CanopyChangeKind, CanopyIdentity,
        CanopyKeyCleanup, CanopySignInResult, CanopySignInStarted, CanopySignOutReason,
        CanopySignedIn, CanopySignedOut, CanopyWebLink,
    },
};
use fleet_harness::endpoint::Secret as VaultSecret;
use fleet_oauth::{
    CallbackBind, CallbackCancelHandle, CallbackError, CallbackHost, CallbackServer, Pkce, Secret,
    State,
};
use fleet_protocol::Catalog;
use fleet_store::{Store, WriteCmd};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time::Instant};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    catalog_events::CatalogEvents,
    error::{ServiceError, ServiceResult},
    secrets::{SecretError, vault::Vault},
};

mod ingest;
pub mod remote;
mod turn_signal;
pub use ingest::IngestCounters;
pub use turn_signal::SignalCounters;

const RETENTION: Duration = Duration::from_mins(10);
const MAX_ATTEMPTS: usize = 256;
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(30);

/// Coordinates one origin's browser attempts and durable account state.
pub struct CanopyService {
    origin: Origin,
    client: Client,
    store: Store,
    vault: Arc<dyn Vault>,
    catalogs: CatalogEvents,
    shutdown: CancellationToken,
    tasks: TaskTracker,
    // Durable auth changes share this lock; the short state lock never spans I/O.
    commit: tokio::sync::Mutex<()>,
    refresh: tokio::sync::Mutex<()>,
    signals: turn_signal::Signals,
    ingest: ingest::Ingest,
    inner: Mutex<Inner>,
    device_id: String,
    hostname: String,
    remote: Arc<remote::RemoteService>,
}

struct Inner {
    generation: u64,
    account: CanopyAccountState,
    last_change: Option<CanopyAccountChange>,
    key: Option<Secret>,
    committed: Option<CanopySignedIn>,
    pending_cleanup: bool,
    turn_signal: Option<bool>,
    ingest: Option<bool>,
    signal_blocked: bool,
    // Shared restriction revision: either stream invalidates an older refresh
    // answer while its blocked bit remains independent.
    signal_revision: u64,
    ingest_blocked: bool,
    ingest_refresh_running: bool,
    ingest_clear_pending: bool,
    current: Option<Arc<Attempt>>,
    attempts: HashMap<CanopySignInId, Arc<Attempt>>,
}

impl Inner {
    fn record_change(
        &mut self,
        kind: CanopyChangeKind,
        account: Option<CanopyIdentity>,
        previous: Option<CanopyIdentity>,
    ) {
        let seq = self
            .last_change
            .as_ref()
            .map_or(1, |change| change.seq.saturating_add(1));
        self.last_change = Some(CanopyAccountChange {
            seq,
            kind,
            account,
            previous,
            at: Timestamp::now(),
        });
    }
}

struct Attempt {
    id: CanopySignInId,
    generation: u64,
    state: State,
    pkce: Pkce,
    redirect_uri: String,
    deadline: Instant,
    cancel: CallbackCancelHandle,
    claimed: std::sync::atomic::AtomicBool,
    responder_active: std::sync::atomic::AtomicBool,
    result: watch::Sender<Option<CanopySignInResult>>,
    completed: Mutex<Option<Instant>>,
}

#[derive(Serialize, Deserialize)]
struct StoredAccount {
    origin: String,
    #[serde(flatten)]
    signed_in: CanopySignedIn,
}

// Plaintext exists only while encoding/decoding the sealed vault record.
#[derive(Serialize, Deserialize)]
struct StoredKey {
    key_id: String,
    token: String,
}

fn encode_key(key_id: &str, token: &Secret) -> Result<VaultSecret, SecretError> {
    serde_json::to_string(&StoredKey {
        key_id: key_id.into(),
        token: token.expose().into(),
    })
    .map(VaultSecret::new)
    .map_err(|_| SecretError::Invalid("could not encode Canopy credential".into()))
}

/// A key fleet holds or discards, with the public id Canopy web lists it by.
struct HeldKey {
    token: Secret,
    key_id: Option<String>,
}

impl HeldKey {
    fn new(token: Secret, key_id: impl Into<String>) -> Self {
        Self {
            token,
            key_id: Some(key_id.into()),
        }
    }
}

struct CommitSuccess {
    key: Secret,
    account: CanopySignedIn,
    previous: Option<HeldKey>,
}

struct CommitFailure {
    key: HeldKey,
    unavailable: bool,
    abandoned: Option<HeldKey>,
    revoke_new: bool,
}

impl CommitFailure {
    fn new(key: HeldKey, unavailable: bool, retained: Option<&HeldKey>) -> Self {
        let revoke_new = retained.map(|retained| &retained.token) != Some(&key.token);
        Self {
            key,
            unavailable,
            abandoned: None,
            revoke_new,
        }
    }
}

fn decode_key(value: &VaultSecret) -> Result<StoredKey, SecretError> {
    let key: StoredKey = serde_json::from_str(value.expose())
        .map_err(|_| SecretError::Invalid("invalid Canopy credential record".into()))?;
    if key.token.is_empty() || key.key_id.is_empty() {
        return Err(SecretError::Invalid(
            "invalid Canopy credential record".into(),
        ));
    }
    Ok(key)
}

fn is_key_rejection(error: &CanopyError) -> bool {
    matches!(error, CanopyError::Unauthorized)
}

// Memory is an additional cleanup target, never the rollback source of truth.
fn replaced_keys(
    current: &Secret,
    stored: Option<HeldKey>,
    cached: Option<HeldKey>,
) -> impl Iterator<Item = HeldKey> {
    let stored = stored.filter(|key| key.token != *current);
    let cached = cached.filter(|key| {
        key.token != *current
            && stored
                .as_ref()
                .is_none_or(|stored| stored.token != key.token)
    });
    stored.into_iter().chain(cached)
}

impl std::fmt::Debug for CanopyService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CanopyService")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

impl CanopyService {
    /// Opens the account using the same vault instance as the other daemon services.
    /// Restores local state without contacting Canopy.
    pub async fn open(
        store: Store,
        vault: Arc<dyn Vault>,
        origin: Origin,
        build_id: &str,
        catalogs: CatalogEvents,
        shutdown: CancellationToken,
    ) -> ServiceResult<Arc<Self>> {
        let device_id = if let Some(bytes) = store
            .read(|conn| fleet_store::kv::get(conn, "canopy.device_id"))
            .await?
        {
            // Empty means unreadable: the row stays, and `start` refuses a sign-in.
            String::from_utf8(bytes).unwrap_or_default()
        } else {
            let id = uuid::Builder::from_random_bytes(rand::random())
                .into_uuid()
                .to_string();
            store
                .write(WriteCmd::PutKv {
                    key: "canopy.device_id".into(),
                    value: id.as_bytes().to_vec(),
                })
                .await?;
            id
        };
        #[cfg(unix)]
        let hostname = rustix::system::uname()
            .nodename()
            .to_string_lossy()
            .trim()
            .to_owned();
        #[cfg(not(unix))]
        let hostname = std::env::var("COMPUTERNAME")
            .unwrap_or_default()
            .trim()
            .to_owned();
        let hostname = if hostname.is_empty() {
            "unknown".to_owned()
        } else {
            hostname
        };
        let remote = remote::RemoteService::open(
            store.clone(),
            Arc::clone(&vault),
            origin.clone(),
            &hostname,
            catalogs.clone(),
        )
        .await?;
        let service = Arc::new(Self {
            client: Client::with_version_and_build(
                origin.clone(),
                env!("CARGO_PKG_VERSION"),
                build_id,
            ),
            origin,
            store,
            vault,
            catalogs,
            shutdown,
            tasks: TaskTracker::new(),
            commit: tokio::sync::Mutex::new(()),
            refresh: tokio::sync::Mutex::new(()),
            signals: turn_signal::Signals::new(),
            ingest: ingest::Ingest::new(),
            inner: Mutex::new(Inner {
                generation: 0,
                account: signed_out(None),
                last_change: None,
                key: None,
                committed: None,
                pending_cleanup: false,
                turn_signal: None,
                ingest: None,
                signal_blocked: false,
                signal_revision: 0,
                ingest_blocked: false,
                ingest_refresh_running: false,
                ingest_clear_pending: false,
                current: None,
                attempts: HashMap::new(),
            }),
            device_id,
            hostname,
            remote,
        });
        service.remote.bind(Arc::downgrade(&service));
        service.restore().await;
        turn_signal::Signals::start(&service);
        ingest::Ingest::start(&service);
        let owner = Arc::downgrade(&service);
        let shutdown = service.shutdown.clone();
        service.tasks.spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(MAINTENANCE_INTERVAL) => {}
                }
                let Some(owner) = owner.upgrade() else { return };
                owner.maintain().await;
            }
        });
        Ok(service)
    }

    fn vault_id(&self) -> String {
        format!("canopy/{}/api-key", self.origin.key())
    }
    fn account_id(&self) -> String {
        format!("canopy.account/{}", self.origin.key())
    }
    fn client_info(&self) -> ClientInfo<'_> {
        ClientInfo {
            name: "Fleet",
            device_id: &self.device_id,
            version: env!("CARGO_PKG_VERSION"),
            hostname: &self.hostname,
        }
    }

    async fn read_record(&self) -> Result<Option<VaultSecret>, SecretError> {
        let vault = Arc::clone(&self.vault);
        let id = self.vault_id();
        tokio::task::spawn_blocking(move || vault.get(&id))
            .await
            .map_err(|_| SecretError::Unavailable("Canopy vault read interrupted".into()))?
    }

    async fn read_key(&self) -> Result<Option<StoredKey>, SecretError> {
        self.read_record()
            .await?
            .as_ref()
            .map(decode_key)
            .transpose()
    }

    async fn restore(&self) {
        let id = self.account_id();
        let row = self
            .store
            .read(move |conn| fleet_store::kv::get(conn, &id))
            .await;
        let key = self.read_key().await;
        let preference = self.load_turn_signal_preference().await;
        let ingest_preference = self.load_ingest_preference().await;
        let storage_unavailable = matches!(&key, Err(SecretError::SecureStorage(_)));
        // The guard must end before the await below, so it lives in this block.
        let restored_account = {
            let mut inner = self.inner.lock();
            // A failed Off save remains authoritative for this daemon session.
            // Only a saved On request may release it; a fresh daemon uses the durable value.
            if inner.turn_signal != Some(false) {
                inner.turn_signal = preference;
            }
            if inner.ingest != Some(false) {
                inner.ingest = ingest_preference;
            }
            inner.account = signed_out(None);
            inner.committed = None;
            inner.key = None;
            let mut restored = false;
            match key {
                Err(SecretError::SecureStorage(_)) => {
                    inner.account = signed_out(Some(CanopySignOutReason::StorageUnavailable));
                }
                Ok(Some(key)) => {
                    if let Ok(Some(bytes)) = row
                        && let Some(mut stored) = decode_stored_account(&bytes)
                        && stored.origin == self.origin.as_str()
                        && key.key_id == stored.signed_in.key_id
                    {
                        stored.signed_in.telemetry.turn_signal = inner.turn_signal;
                        stored.signed_in.telemetry.ingest = inner.ingest;
                        inner.account =
                            CanopyAccountState::SignedIn(Box::new(stored.signed_in.clone()));
                        inner.committed = Some(stored.signed_in);
                        inner.key = Some(Secret::new(key.token));
                        restored = true;
                    }
                }
                _ => {}
            }
            // Without a matching saved account, queued rows have no verified
            // account to deliver to. Retain this gate until the origin is cleared.
            if !restored && !storage_unavailable {
                inner.ingest_clear_pending = true;
            }
            inner
                .committed
                .as_ref()
                .filter(|_| restored)
                .map(|account| account.account.id.clone())
        };
        // Other accounts' rows go at every restore, so a delete that failed
        // before a restart (a replaced account's batches) is retried, not lost.
        let cleared = match restored_account {
            Some(account) => self
                .store
                .write(WriteCmd::ClearCanopyOutbox {
                    origin: self.origin.key().to_owned(),
                    keep_account: Some(account),
                })
                .await
                .is_ok(),
            None => true,
        };
        let mut inner = self.inner.lock();
        if !cleared {
            inner.ingest_clear_pending = true;
        }
        self.sync_streams(&inner, self.shutdown.is_cancelled());
    }

    fn needs_storage_retry(&self) -> bool {
        let inner = self.inner.lock();
        !inner.pending_cleanup
            && inner.account == signed_out(Some(CanopySignOutReason::StorageUnavailable))
    }

    async fn retry_unavailable_storage(&self) {
        if self.needs_storage_retry() && self.vault.key_ready() {
            let _commit = self.commit.lock().await;
            if !self.shutdown.is_cancelled() && self.needs_storage_retry() {
                let before = self.inner.lock().account.clone();
                self.restore().await;
                // A key that loads while the header still refuses changes nothing: stay quiet.
                if self.inner.lock().account != before {
                    self.catalogs.announce(Catalog::Canopy);
                }
            }
        }
    }

    async fn maintain(&self) {
        let pending_cleanup = self.inner.lock().pending_cleanup;
        if pending_cleanup {
            let _commit = self.commit.lock().await;
            if self.shutdown.is_cancelled() {
                return;
            }
            // A new sign-in may have superseded the failed logout while we waited.
            if self.inner.lock().pending_cleanup {
                let (vault_deleted, row_deleted) = self.delete_records().await;
                if vault_deleted && row_deleted {
                    self.inner.lock().pending_cleanup = false;
                }
            }
        }
        self.retry_unavailable_storage().await;
        self.remote.maintain().await;
        self.retry_ingest_clear().await;
    }

    async fn retry_ingest_clear(&self) {
        if !self.inner.lock().ingest_clear_pending {
            return;
        }
        let _commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() || !self.inner.lock().ingest_clear_pending {
            return;
        }
        if self.clear_ingest_outbox().await.is_err() {
            tracing::warn!("Canopy ingest outbox clear is still pending");
        }
    }

    async fn clear_ingest_outbox(&self) -> ServiceResult<()> {
        {
            let mut inner = self.inner.lock();
            inner.ingest_clear_pending = true;
            self.sync_streams(&inner, self.shutdown.is_cancelled());
        }
        self.store
            .write(WriteCmd::ClearCanopyOutbox {
                origin: self.origin.key().to_owned(),
                keep_account: None,
            })
            .await
            .map_err(|_| ServiceError::internal("Canopy ingest outbox clear failed"))?;
        let mut inner = self.inner.lock();
        inner.ingest_clear_pending = false;
        self.sync_streams(&inner, self.shutdown.is_cancelled());
        Ok(())
    }

    /// Reads only local state, retrying a boot refusal once the shared vault is ready.
    pub async fn account(&self) -> CanopyAccount {
        self.retry_unavailable_storage().await;
        self.snapshot()
    }

    /// Mints a single-use web sign-in link for this account, without retaining it.
    pub async fn open_web(self: &Arc<Self>, path: String) -> ServiceResult<CanopyWebLink> {
        if !fleet_canopy::validate_web_path(&path) {
            return Err(ServiceError::invalid(
                "Canopy web path must be a local absolute path",
            ));
        }
        self.retry_unavailable_storage().await;
        let commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        let (generation, key) = {
            let inner = self.inner.lock();
            match &inner.account {
                CanopyAccountState::SignedIn(account) if account.expired => {
                    return Err(ServiceError::invalid(
                        "Canopy sign-in expired; sign in again",
                    ));
                }
                CanopyAccountState::SignedIn(_) => {}
                _ => {
                    return Err(ServiceError::invalid(
                        "sign in to Canopy before opening its web app",
                    ));
                }
            }
            let key = inner
                .key
                .clone()
                .ok_or_else(|| ServiceError::unavailable("Canopy credential unavailable"))?;
            (inner.generation, key)
        };
        let owner = Arc::clone(self);
        let task = self
            .tasks
            .spawn(async move { owner.open_web_inner(path, generation, key).await });
        drop(commit);
        task.await
            .map_err(|_| ServiceError::internal("Canopy web request interrupted"))?
    }

    async fn open_web_inner(
        &self,
        path: String,
        generation: u64,
        key: Secret,
    ) -> ServiceResult<CanopyWebLink> {
        let result = tokio::select! {
            biased;
            () = self.shutdown.cancelled() => return Err(ServiceError::unavailable("Canopy is shutting down")),
            result = self.client.auth_link(&key, &path) => result,
        };
        // An observed rejection closes both telemetry streams before waiting
        // for persistence, as the streams' own 401 handling does.
        if matches!(&result, Err(CanopyError::Unauthorized)) {
            self.observe_rejection(generation, &key);
        }
        let commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        {
            let inner = self.inner.lock();
            if inner.generation != generation
                || inner.key.as_ref() != Some(&key)
                || !matches!(inner.account, CanopyAccountState::SignedIn(_))
            {
                return Err(ServiceError::conflict(
                    "Canopy account changed while opening the web app; try again",
                ));
            }
        }
        match result {
            Ok(link) => {
                if matches!(&self.inner.lock().account, CanopyAccountState::SignedIn(account) if account.expired)
                {
                    return Err(ServiceError::invalid(
                        "Canopy sign-in expired; sign in again",
                    ));
                }
                Ok(link)
            }
            Err(CanopyError::Unauthorized) => {
                // `expire_rejected_key` takes the commit lock and rechecks the
                // generation and key itself.
                drop(commit);
                self.expire_rejected_key(generation, &key).await;
                Err(ServiceError::unavailable(
                    "Canopy sign-in expired; sign in again",
                ))
            }
            Err(error) => Err(ServiceError::unavailable(format!(
                "Canopy web link failed ({})",
                error.category()
            ))),
        }
    }

    /// Refreshes public facts on request, keeping the key even if Canopy rejects it.
    pub async fn refresh(self: &Arc<Self>) -> ServiceResult<CanopyAccount> {
        self.retry_unavailable_storage().await;
        let commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        let credentials = {
            let inner = self.inner.lock();
            if matches!(inner.account, CanopyAccountState::SignedIn(_)) {
                inner.key.clone().map(|key| (inner.generation, key))
            } else {
                None
            }
        };
        let Some((generation, key)) = credentials else {
            return Ok(self.snapshot());
        };
        let owner = Arc::clone(self);
        let task = self
            .tasks
            .spawn(async move { owner.refresh_inner(generation, key).await });
        drop(commit);
        task.await
            .map_err(|_| ServiceError::internal("Canopy refresh interrupted"))?
    }

    async fn refresh_inner(&self, generation: u64, key: Secret) -> ServiceResult<CanopyAccount> {
        let _refresh = tokio::select! {
            biased;
            () = self.shutdown.cancelled() => {
                return Err(ServiceError::unavailable("Canopy is shutting down"));
            }
            guard = self.refresh.lock() => guard,
        };
        let revision = {
            let inner = self.inner.lock();
            (inner.generation == generation && inner.key.as_ref() == Some(&key))
                .then_some(inner.signal_revision)
        };
        let Some(revision) = revision else {
            return Ok(self.snapshot());
        };
        let ((account, account_observation), (entitlements, entitlements_observation)) = tokio::select! {
            biased;
            () = self.shutdown.cancelled() => {
                return Err(ServiceError::unavailable("Canopy is shutting down"));
            }
            results = async {
                tokio::join!(async {
                    let result = self.client.account(&key).await;
                    let observation = match &result {
                        Err(error) if is_key_rejection(error) => {
                            self.observe_rejection(generation, &key)
                        }
                        Ok(account) => {
                            let signal = account.telemetry.turn_signal_prohibited()
                                .then(|| self.block_turn_signals(generation, &key))
                                .flatten();
                            let ingest = account.telemetry.ingest_prohibited()
                                .then(|| self.block_ingest(generation, &key))
                                .flatten();
                            signal.into_iter().chain(ingest).max()
                        }
                        Err(_) => None,
                    };
                    (result, observation)
                }, async {
                    let result = self.client.entitlements(&key).await;
                    let observation = if result.as_ref().err().is_some_and(is_key_rejection) {
                        self.observe_rejection(generation, &key)
                    } else { None };
                    (result, observation)
                })
            } => results,
        };
        let observed_revision = [account_observation, entitlements_observation]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(revision);
        let _commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        let previous = {
            let inner = self.inner.lock();
            if inner.generation == generation
                && inner.key.as_ref() == Some(&key)
                && inner.signal_revision == observed_revision
            {
                inner.committed.clone()
            } else {
                None
            }
        };
        let Some(previous) = previous else {
            // Neither a successful read nor a rejection belongs to a newer sign-in.
            return Ok(self.snapshot());
        };
        let account_succeeded = account.is_ok();
        let mut updated = previous.clone();
        if account.as_ref().err().is_some_and(is_key_rejection)
            || entitlements.as_ref().err().is_some_and(is_key_rejection)
        {
            updated.expired = true;
        } else {
            // A proxy's ordinary HTTP 401 does not prove the Canopy key was rejected.
            if let Some(error) = account
                .as_ref()
                .err()
                .into_iter()
                .chain(entitlements.as_ref().err())
                .find(|error| matches!(error, CanopyError::Http { status: 401, .. }))
            {
                return Err(refresh_error(error));
            }
            match (account, entitlements) {
                (Err(error), Err(_)) => return Err(refresh_error(&error)),
                (account, entitlements) => {
                    if let Ok(account) = account {
                        updated.account = account.account;
                        updated.organizations = account.organizations;
                        updated.personal_organization = account.personal_organization;
                        updated.teams = account.teams;
                        updated.capabilities = account.capabilities;
                        updated.telemetry = account.telemetry;
                    }
                    if let Ok(entitlements) = entitlements {
                        updated.entitlements = Some(entitlements);
                    }
                    updated.expired = false;
                }
            }
        }
        let key_rejected = !previous.expired && updated.expired;
        let (turn_signal, ingest) = {
            let inner = self.inner.lock();
            (inner.turn_signal, inner.ingest)
        };
        updated.telemetry.turn_signal = turn_signal;
        updated.telemetry.ingest = ingest;
        let changed = updated != previous;
        let may_relax_signals =
            account_succeeded && !updated.expired && !updated.telemetry.turn_signal_prohibited();
        let may_relax_ingest =
            account_succeeded && !updated.expired && !updated.telemetry.ingest_prohibited();
        // A failed policy save leaves a restriction only in memory. Even when the
        // new facts equal the older durable snapshot, save the fresh evidence
        // before relaxing. A partial refresh has no policy evidence to do so.
        let needs_policy_save = {
            let inner = self.inner.lock();
            (may_relax_signals && inner.signal_blocked)
                || (may_relax_ingest && inner.ingest_blocked)
        };
        if changed || needs_policy_save {
            let value = serde_json::to_vec(&StoredAccount {
                origin: self.origin.as_str().into(),
                signed_in: updated.clone(),
            })
            .map_err(|_| ServiceError::internal("Canopy account encoding failed"))?;
            self.store
                .write(WriteCmd::PutKv {
                    key: self.account_id(),
                    value,
                })
                .await
                .map_err(|_| ServiceError::internal("Canopy account save failed"))?;
            {
                let mut inner = self.inner.lock();
                // A stream rejection may arrive while the writer saves this older refresh.
                if inner.signal_revision != observed_revision {
                    drop(inner);
                    return Ok(self.snapshot());
                }
                inner.committed = Some(updated.clone());
                inner.account = CanopyAccountState::SignedIn(Box::new(updated));
                if key_rejected {
                    inner.record_change(
                        CanopyChangeKind::SignedOut,
                        None,
                        Some(CanopyIdentity::from(&previous)),
                    );
                }
            }
            if changed {
                self.catalogs.announce(Catalog::Canopy);
            }
        }
        {
            let mut inner = self.inner.lock();
            if may_relax_signals && inner.signal_revision == observed_revision {
                inner.signal_blocked = false;
            }
            if may_relax_ingest && inner.signal_revision == observed_revision {
                inner.ingest_blocked = false;
            }
            self.sync_streams(&inner, self.shutdown.is_cancelled());
        }
        Ok(self.snapshot())
    }

    pub(super) async fn refresh_rejected_ingest(
        &self,
        generation: u64,
        key: Secret,
    ) -> ServiceResult<CanopyAccount> {
        self.refresh_inner(generation, key).await
    }

    fn telemetry_id(&self) -> String {
        format!("canopy.telemetry/{}", self.origin.key())
    }

    fn ingest_id(&self) -> String {
        format!("canopy.ingest/{}", self.origin.key())
    }

    async fn load_turn_signal_preference(&self) -> Option<bool> {
        let id = self.telemetry_id();
        match self
            .store
            .read(move |conn| fleet_store::kv::get(conn, &id))
            .await
        {
            Ok(None) => None,
            Ok(Some(bytes)) => Some(serde_json::from_slice::<bool>(&bytes).unwrap_or(false)),
            Err(_) => Some(false),
        }
    }

    async fn load_ingest_preference(&self) -> Option<bool> {
        let id = self.ingest_id();
        match self
            .store
            .read(move |conn| fleet_store::kv::get(conn, &id))
            .await
        {
            Ok(None) => None,
            Ok(Some(bytes)) => Some(serde_json::from_slice::<bool>(&bytes).unwrap_or(false)),
            Err(_) => Some(false),
        }
    }

    /// Sets the member's per-origin switch. An organization can still prohibit sending.
    pub async fn set_telemetry(
        self: &Arc<Self>,
        turn_signal: bool,
    ) -> ServiceResult<CanopyAccount> {
        let commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        let owner = Arc::clone(self);
        let task = self
            .tasks
            .spawn(async move { owner.set_telemetry_inner(turn_signal).await });
        drop(commit);
        task.await
            .map_err(|_| ServiceError::internal("Canopy telemetry update interrupted"))?
    }

    async fn set_telemetry_inner(&self, turn_signal: bool) -> ServiceResult<CanopyAccount> {
        let _commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        // An off request changes memory before I/O, even if its durable save fails.
        if !turn_signal {
            self.apply_turn_signal_preference(false);
        }
        self.store
            .write(WriteCmd::PutKv {
                key: self.telemetry_id(),
                value: if turn_signal {
                    b"true".to_vec()
                } else {
                    b"false".to_vec()
                },
            })
            .await
            .map_err(|_| ServiceError::internal("Canopy telemetry preference save failed"))?;
        // Relaxing the member's choice requires a successful durable save.
        if turn_signal {
            self.apply_turn_signal_preference(true);
        }
        Ok(self.snapshot())
    }

    /// Sets the member's per-origin telemetry-ingest switch (Phase 10b).
    pub async fn set_ingest(self: &Arc<Self>, ingest: bool) -> ServiceResult<CanopyAccount> {
        let commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        let owner = Arc::clone(self);
        let task = self
            .tasks
            .spawn(async move { owner.set_ingest_inner(ingest).await });
        drop(commit);
        task.await
            .map_err(|_| ServiceError::internal("Canopy ingest update interrupted"))?
    }

    async fn set_ingest_inner(&self, ingest: bool) -> ServiceResult<CanopyAccount> {
        let _commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        if ingest {
            let prohibited = match &self.inner.lock().account {
                CanopyAccountState::SignedIn(account) => account.telemetry.ingest_prohibited(),
                _ => false,
            };
            if prohibited {
                return Err(ServiceError::invalid(
                    "telemetry ingest is prohibited by an organization policy of this Canopy account",
                ));
            }
            let (preference, clear_pending) = {
                let inner = self.inner.lock();
                (inner.ingest, inner.ingest_clear_pending)
            };
            if preference != Some(true) || clear_pending {
                // A fresh opt-in starts with an empty origin queue. This also
                // recovers a prior clear that failed before this process began.
                self.clear_ingest_outbox().await?;
            }
        } else {
            // Off is authoritative for this daemon run, even if its save fails.
            self.apply_ingest_preference(false);
            self.ingest.wait_disabled().await;
        }
        let preference = self
            .store
            .write(WriteCmd::PutKv {
                key: self.ingest_id(),
                value: if ingest {
                    b"true".to_vec()
                } else {
                    b"false".to_vec()
                },
            })
            .await;
        let cleared = if ingest {
            Ok(())
        } else {
            self.clear_ingest_outbox().await
        };
        if preference.is_err() {
            return Err(ServiceError::internal(
                "Canopy ingest preference save failed",
            ));
        }
        cleared?;
        if ingest {
            // On is applied only after the durable preference exists.
            self.apply_ingest_preference(true);
        }
        Ok(self.snapshot())
    }

    fn apply_turn_signal_preference(&self, turn_signal: bool) {
        let changed = {
            let mut inner = self.inner.lock();
            let changed = inner.turn_signal != Some(turn_signal);
            inner.turn_signal = Some(turn_signal);
            if let Some(account) = inner.committed.as_mut() {
                account.telemetry.turn_signal = Some(turn_signal);
            }
            if let CanopyAccountState::SignedIn(account) = &mut inner.account {
                account.telemetry.turn_signal = Some(turn_signal);
            }
            // Only a successful safe refresh may release an observed storage/network restriction.
            self.sync_streams(&inner, false);
            changed
        };
        if changed {
            self.catalogs.announce(Catalog::Canopy);
        }
    }

    fn block_turn_signals(&self, generation: u64, key: &Secret) -> Option<u64> {
        let mut inner = self.inner.lock();
        if inner.generation == generation && inner.key.as_ref() == Some(key) {
            inner.signal_blocked = true;
            inner.signal_revision = inner.signal_revision.wrapping_add(1);
            self.sync_streams(&inner, self.shutdown.is_cancelled());
            return Some(inner.signal_revision);
        }
        None
    }

    fn block_ingest(&self, generation: u64, key: &Secret) -> Option<u64> {
        let mut inner = self.inner.lock();
        if inner.generation == generation && inner.key.as_ref() == Some(key) {
            inner.ingest_blocked = true;
            inner.signal_revision = inner.signal_revision.wrapping_add(1);
            self.sync_streams(&inner, self.shutdown.is_cancelled());
            return Some(inner.signal_revision);
        }
        None
    }

    fn apply_ingest_preference(&self, ingest: bool) {
        let changed = {
            let mut inner = self.inner.lock();
            let changed = inner.ingest != Some(ingest);
            inner.ingest = Some(ingest);
            if let Some(account) = inner.committed.as_mut() {
                account.telemetry.ingest = Some(ingest);
            }
            if let CanopyAccountState::SignedIn(account) = &mut inner.account {
                account.telemetry.ingest = Some(ingest);
            }
            self.sync_streams(&inner, self.shutdown.is_cancelled());
            changed
        };
        if changed {
            self.catalogs.announce(Catalog::Canopy);
        }
    }

    /// The in-process Remote Control service used by fleetd.
    pub fn remote_control(&self) -> Arc<remote::RemoteService> {
        Arc::clone(&self.remote)
    }

    fn sync_streams(&self, inner: &Inner, shutdown: bool) {
        // The run follows the generation, the committed account and its key,
        // like the ingest stream: a sign-in to another account or a new key
        // stops the old host run and ends its sessions.
        let auth = inner
            .committed
            .as_ref()
            .filter(|account| !account.expired && inner.key.is_some())
            .map(|account| remote::RemoteAuth {
                epoch: inner.generation,
                account: account.account.id.clone(),
                key_id: account.key_id.clone(),
            });
        self.remote.sync_auth(auth, shutdown);
        self.signals.sync(inner, shutdown);
        self.ingest.sync(inner, shutdown);
    }

    fn snapshot(&self) -> CanopyAccount {
        let inner = self.inner.lock();
        CanopyAccount {
            origin: self.origin.as_str().into(),
            state: inner.account.clone(),
            last_change: inner.last_change.clone(),
        }
    }

    async fn ensure_storable(&self) -> ServiceResult<()> {
        let vault = Arc::clone(&self.vault);
        let id = self.vault_id();
        match tokio::task::spawn_blocking(move || vault.writable(&id)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(SecretError::SecureStorage(_))) => {
                let mut inner = self.inner.lock();
                if inner.key.is_none() && inner.current.is_none() {
                    inner.account = signed_out(Some(CanopySignOutReason::StorageUnavailable));
                    self.catalogs.announce(Catalog::Canopy);
                }
                Err(ServiceError::unavailable(
                    "storage_unavailable: fleet cannot store Canopy sign-ins securely: the OS keychain is unavailable or locked",
                ))
            }
            _ => Err(ServiceError::internal("Canopy vault write failed")),
        }
    }

    /// Begins one ten-minute attempt, replacing any previous pending attempt.
    pub async fn start(self: &Arc<Self>) -> ServiceResult<CanopySignInStarted> {
        if self.device_id.is_empty() {
            return Err(ServiceError::unavailable(
                "Fleet cannot read its saved device id, so a Canopy sign-in cannot start",
            ));
        }
        self.ensure_storable().await?;
        let _commit = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        if self.needs_storage_retry() {
            self.restore().await;
        }
        {
            let mut inner = self.inner.lock();
            inner.attempts.retain(|_, a| {
                a.completed
                    .lock()
                    .is_none_or(|at| Instant::now().duration_since(at) < RETENTION)
            });
            if inner.attempts.len() >= MAX_ATTEMPTS || self.tasks.len() >= MAX_ATTEMPTS * 2 {
                return Err(ServiceError::exhausted(
                    "too many Canopy sign-in attempts",
                    1_000,
                ));
            }
        }
        let server = CallbackServer::bind(CallbackBind {
            path: fleet_canopy::CALLBACK_PATH.into(),
            host: CallbackHost::Loopback127,
            port: None,
        })
        .await
        .map_err(|_| ServiceError::unavailable("Canopy callback bind failed"))?;
        let pkce = Pkce::generate();
        let state = State::generate();
        let authorize_url = fleet_canopy::authorize_url(
            &self.origin,
            &pkce,
            &state,
            server.redirect_uri(),
            &self.client_info(),
        );
        let deadline = Instant::now() + fleet_oauth::DEFAULT_CALLBACK_TIMEOUT;
        let expires_at = Timestamp(Timestamp::now().0.saturating_add(
            i64::try_from(fleet_oauth::DEFAULT_CALLBACK_TIMEOUT.as_millis()).unwrap_or(i64::MAX),
        ));
        let attempt = {
            let mut inner = self.inner.lock();
            if let Some(old) = inner.current.take() {
                Self::complete(&old, CanopySignInResult::Replaced);
            }
            inner.generation = inner.generation.wrapping_add(1);
            let attempt = Arc::new(Attempt {
                id: CanopySignInId::new(),
                generation: inner.generation,
                state,
                pkce,
                redirect_uri: server.redirect_uri().into(),
                deadline,
                cancel: server.cancellation_handle(),
                claimed: std::sync::atomic::AtomicBool::new(false),
                responder_active: std::sync::atomic::AtomicBool::new(false),
                result: watch::channel(None).0,
                completed: Mutex::new(None),
            });
            inner.account = CanopyAccountState::SigningIn {
                attempt: attempt.id,
                expires_at,
            };
            inner.current = Some(Arc::clone(&attempt));
            inner.attempts.insert(attempt.id, Arc::clone(&attempt));
            self.sync_streams(&inner, false);
            attempt
        };
        self.catalogs.announce(Catalog::Canopy);
        let owner = Arc::clone(self);
        let pending = Arc::clone(&attempt);
        self.tasks.spawn(async move {
            let callback = tokio::select! {
                () = owner.shutdown.cancelled() => Err(CallbackError::Cancelled),
                result = server.accept(pending.state.clone(), pending.deadline) => result,
            };
            owner.loopback(pending, callback).await;
        });
        let weak = Arc::downgrade(self);
        let pending = Arc::clone(&attempt);
        let shutdown = self.shutdown.clone();
        self.tasks.spawn(async move {
            let outcome = tokio::select! {
                () = shutdown.cancelled() => CanopySignInResult::Cancelled,
                _ = wait_result(&pending) => return,
                () = tokio::time::sleep_until(pending.deadline) => CanopySignInResult::Expired,
            };
            if let Some(owner) = weak.upgrade() {
                owner.fail(&pending, outcome).await;
            }
        });
        Ok(CanopySignInStarted {
            attempt: attempt.id,
            authorize_url,
            redirect_uri: attempt.redirect_uri.clone(),
            expires_at,
        })
    }

    fn attempt(&self, id: CanopySignInId) -> ServiceResult<Arc<Attempt>> {
        let mut inner = self.inner.lock();
        if inner.attempts.get(&id).is_some_and(|a| {
            a.completed
                .lock()
                .is_some_and(|at| Instant::now().duration_since(at) >= RETENTION)
        }) {
            inner.attempts.remove(&id);
        }
        inner
            .attempts
            .get(&id)
            .cloned()
            .ok_or_else(|| ServiceError::not_found("Canopy sign-in attempt"))
    }

    /// Waits without cancelling the attempt when the caller disconnects.
    pub async fn wait(&self, id: CanopySignInId) -> ServiceResult<CanopySignInResult> {
        let attempt = self.attempt(id)?;
        wait_result(&attempt).await
    }

    /// Claims a validated pasted callback exactly once; malformed pastes stay open.
    pub async fn finish(
        self: &Arc<Self>,
        id: CanopySignInId,
        callback_url: String,
    ) -> ServiceResult<CanopySignInResult> {
        let attempt = self.attempt(id)?;
        if attempt.result.borrow().is_some() {
            return wait_result(&attempt).await;
        }
        let params = fleet_oauth::parse_callback_url(&callback_url, &attempt.redirect_uri)
            .map_err(|_| {
                ServiceError::invalid("callback URL does not match this Canopy sign-in attempt")
            })?;
        if !attempt.state.matches(&params.state)
            || (params.code.is_none() && params.error.is_none())
        {
            return Err(ServiceError::invalid(
                "callback state does not match this Canopy sign-in attempt",
            ));
        }
        let commit_guard = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        if !attempt
            .claimed
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            let owner = Arc::clone(self);
            let pending = Arc::clone(&attempt);
            self.tasks.spawn(async move {
                owner.process(pending, params.code, None).await;
            });
        }
        drop(commit_guard);
        wait_result(&attempt).await
    }

    async fn loopback(
        self: &Arc<Self>,
        attempt: Arc<Attempt>,
        callback: Result<fleet_oauth::Callback, CallbackError>,
    ) {
        match callback {
            Ok(callback) => {
                attempt
                    .responder_active
                    .store(true, std::sync::atomic::Ordering::Release);
                if attempt
                    .claimed
                    .swap(true, std::sync::atomic::Ordering::AcqRel)
                {
                    respond(
                        callback.responder,
                        &wait_result(&attempt)
                            .await
                            .unwrap_or(CanopySignInResult::Cancelled),
                        &self.origin,
                    )
                    .await;
                } else {
                    self.process(
                        Arc::clone(&attempt),
                        Some(callback.code),
                        Some(callback.responder),
                    )
                    .await;
                }
                attempt
                    .responder_active
                    .store(false, std::sync::atomic::Ordering::Release);
                attempt.cancel.cancel();
            }
            Err(CallbackError::Denied { responder, .. }) => {
                attempt
                    .responder_active
                    .store(true, std::sync::atomic::Ordering::Release);
                self.fail(&attempt, CanopySignInResult::Denied).await;
                respond(responder, &CanopySignInResult::Denied, &self.origin).await;
                attempt
                    .responder_active
                    .store(false, std::sync::atomic::Ordering::Release);
                attempt.cancel.cancel();
            }
            Err(CallbackError::StateMismatch { responder }) => {
                attempt
                    .responder_active
                    .store(true, std::sync::atomic::Ordering::Release);
                self.fail(&attempt, CanopySignInResult::StateMismatch).await;
                respond(responder, &CanopySignInResult::StateMismatch, &self.origin).await;
                attempt
                    .responder_active
                    .store(false, std::sync::atomic::Ordering::Release);
                attempt.cancel.cancel();
            }
            Err(CallbackError::Expired) => self.fail(&attempt, CanopySignInResult::Expired).await,
            Err(_) => {
                // Cancelling the listener after a pasted callback must not cancel its exchange.
                if !attempt.claimed.load(std::sync::atomic::Ordering::Acquire) {
                    self.fail(&attempt, CanopySignInResult::Cancelled).await;
                }
            }
        }
    }

    /// Cancels a pending attempt under the same lock as token commit.
    pub async fn cancel(&self, id: CanopySignInId) -> ServiceResult<()> {
        let attempt = self.attempt(id)?;
        self.fail(&attempt, CanopySignInResult::Cancelled).await;
        Ok(())
    }

    fn complete(attempt: &Attempt, result: CanopySignInResult) {
        if attempt.result.borrow().is_none() {
            *attempt.completed.lock() = Some(Instant::now());
            attempt.result.send_replace(Some(result));
            if !attempt
                .responder_active
                .load(std::sync::atomic::Ordering::Acquire)
            {
                attempt.cancel.cancel();
            }
        }
    }

    fn clear_current(&self, attempt: &Attempt) {
        let mut inner = self.inner.lock();
        if inner
            .current
            .as_ref()
            .is_some_and(|current| current.id == attempt.id)
        {
            inner.current = None;
            inner.account = inner.committed.clone().map_or_else(
                || signed_out(None),
                |a| CanopyAccountState::SignedIn(Box::new(a)),
            );
            self.sync_streams(&inner, self.shutdown.is_cancelled());
            self.catalogs.announce(Catalog::Canopy);
        }
    }

    fn settle(&self, attempt: &Attempt, result: CanopySignInResult) {
        self.clear_current(attempt);
        Self::complete(attempt, result);
    }

    async fn fail(&self, attempt: &Attempt, result: CanopySignInResult) {
        let _commit = self.commit.lock().await;
        self.settle(attempt, result);
    }

    fn stale(&self, attempt: &Attempt) -> Option<CanopySignInResult> {
        if let Some(result) = attempt.result.borrow().clone() {
            return Some(result);
        }
        if self.shutdown.is_cancelled() {
            return Some(CanopySignInResult::Cancelled);
        }
        if Instant::now() >= attempt.deadline {
            return Some(CanopySignInResult::Expired);
        }
        let inner = self.inner.lock();
        if inner.generation != attempt.generation
            || inner.current.as_ref().is_none_or(|a| a.id != attempt.id)
        {
            return Some(CanopySignInResult::Replaced);
        }
        None
    }

    async fn process(
        self: &Arc<Self>,
        attempt: Arc<Attempt>,
        code: Option<Secret>,
        responder: Option<fleet_oauth::Responder>,
    ) {
        let Some(code) = code else {
            self.fail(&attempt, CanopySignInResult::Denied).await;
            if let Some(responder) = responder {
                respond(responder, &CanopySignInResult::Denied, &self.origin).await;
            }
            return;
        };
        if let Some(result) = self.stale(&attempt) {
            self.fail(&attempt, result.clone()).await;
            if let Some(responder) = responder {
                respond(responder, &result, &self.origin).await;
            }
            return;
        }
        let exchanged = self
            .client
            .exchange_code(
                code.expose(),
                &attempt.pkce,
                &attempt.redirect_uri,
                &self.client_info(),
                &fleet_canopy::correlation_id(&attempt.state),
            )
            .await;
        let token = match exchanged {
            Ok(token) => token,
            Err(ExchangeError {
                error,
                issued_key,
                issued_key_id,
            }) => {
                let status = match error {
                    CanopyError::Http { status, .. } => Some(status),
                    CanopyError::Unauthorized => Some(401),
                    _ => None,
                };
                let commit_guard = self.commit.lock().await;
                // Never revoke the key fleet still holds, should Canopy answer with it again.
                let issued_key = issued_key
                    .filter(|key| self.inner.lock().key.as_ref() != Some(key))
                    .map(|token| HeldKey {
                        token,
                        key_id: issued_key_id,
                    });
                let cleanup = self.revoke_all(issued_key).await;
                let result = CanopySignInResult::ExchangeFailed { status, cleanup };
                self.settle(&attempt, result.clone());
                drop(commit_guard);
                if let Some(responder) = responder {
                    respond(responder, &result, &self.origin).await;
                }
                return;
            }
        };
        let commit_guard = self.commit.lock().await;
        if let Some(result) = self.stale(&attempt) {
            self.settle(&attempt, result.clone());
            let revoke_new = self.inner.lock().key.as_ref() != Some(&token.token);
            drop(commit_guard);
            if revoke_new {
                // The result is already settled; a failed revoke is logged with the key id.
                self.revoke_all([HeldKey::new(token.token, token.key_id)])
                    .await;
            }
            if let Some(responder) = responder {
                respond(responder, &result, &self.origin).await;
            }
            return;
        }
        let cached_key = self.cached_key();
        let previous_identity = self
            .inner
            .lock()
            .committed
            .as_ref()
            .map(CanopyIdentity::from);
        let change_kind = if previous_identity.is_some() {
            CanopyChangeKind::Replaced
        } else {
            CanopyChangeKind::SignedIn
        };
        let result = self.commit_token(token).await;
        // Cleanup revokes run under the commit lock, so the attempt's result
        // can carry their outcome and nothing settles the attempt meanwhile.
        let result = match result {
            Ok(CommitSuccess {
                key,
                account,
                previous,
            }) => {
                let obsolete = replaced_keys(&key, previous, cached_key).collect::<Vec<_>>();
                let account_id = account.account.id.clone();
                {
                    let mut inner = self.inner.lock();
                    inner.key = Some(key);
                    inner.pending_cleanup = false;
                    inner.committed = Some(account.clone());
                    inner.record_change(
                        change_kind,
                        Some(CanopyIdentity::from(&account)),
                        previous_identity,
                    );
                    inner.account = CanopyAccountState::SignedIn(Box::new(account));
                    inner.current = None;
                    inner.signal_blocked = false;
                    inner.signal_revision = inner.signal_revision.wrapping_add(1);
                    inner.ingest_blocked = false;
                    inner.ingest_refresh_running = false;
                    self.sync_streams(&inner, false);
                }
                // A replaced account's queued batches are never sent, whatever
                // the new account's own ingest state; a failed delete keeps the
                // gate closed until maintenance clears the origin.
                if self
                    .store
                    .write(WriteCmd::ClearCanopyOutbox {
                        origin: self.origin.key().to_owned(),
                        keep_account: Some(account_id),
                    })
                    .await
                    .is_err()
                {
                    let mut inner = self.inner.lock();
                    inner.ingest_clear_pending = true;
                    self.sync_streams(&inner, false);
                }
                let clear_pending = self.inner.lock().ingest_clear_pending;
                if clear_pending && self.clear_ingest_outbox().await.is_err() {
                    tracing::warn!(
                        "Canopy sign-in kept ingest disabled until its outbox can be cleared"
                    );
                }
                self.catalogs.announce(Catalog::Canopy);
                let cleanup = self.revoke_all(obsolete).await;
                CanopySignInResult::SignedIn {
                    account: Box::new(self.snapshot()),
                    cleanup,
                }
            }
            Err(CommitFailure {
                key,
                unavailable,
                abandoned,
                revoke_new,
            }) => {
                let (cached_abandoned, revoke_new) = {
                    let inner = self.inner.lock();
                    (
                        if inner.key.is_none() {
                            cached_key
                        } else {
                            None
                        },
                        revoke_new && inner.key.as_ref() != Some(&key.token),
                    )
                };
                let obsolete =
                    replaced_keys(&key.token, abandoned, cached_abandoned).collect::<Vec<_>>();
                self.clear_current(&attempt);
                let cleanup = self
                    .revoke_all(revoke_new.then_some(key).into_iter().chain(obsolete))
                    .await;
                if unavailable {
                    CanopySignInResult::StorageUnavailable { cleanup }
                } else {
                    CanopySignInResult::StorageFailed { cleanup }
                }
            }
        };
        self.settle(&attempt, result.clone());
        drop(commit_guard);
        if let Some(responder) = responder {
            respond(responder, &result, &self.origin).await;
        }
    }

    // The key fleet holds now, with the committed account's key id.
    fn cached_key(&self) -> Option<HeldKey> {
        let inner = self.inner.lock();
        inner.key.clone().map(|token| HeldKey {
            token,
            key_id: inner
                .committed
                .as_ref()
                .map(|account| account.key_id.clone()),
        })
    }

    fn key_name(&self) -> String {
        format!("Fleet ({})", self.hostname)
    }

    /// Revokes keys fleet discarded, together, and reports how it went.
    /// `None` when there was nothing to revoke.
    async fn revoke_all(
        &self,
        keys: impl IntoIterator<Item = HeldKey>,
    ) -> Option<CanopyKeyCleanup> {
        let outcomes = futures::future::join_all(keys.into_iter().map(|key| async move {
            let outcome = self.revoke(&key.token).await;
            (key.key_id, outcome)
        }))
        .await;
        if outcomes.is_empty() {
            return None;
        }
        let mut cleanup = CanopyKeyCleanup {
            revoked: true,
            error: None,
            key_name: self.key_name(),
            unrevoked_key_ids: Vec::new(),
        };
        for (key_id, outcome) in outcomes {
            if outcome.revoked {
                continue;
            }
            tracing::warn!(
                key_id = key_id.as_deref().unwrap_or("unknown"),
                error = outcome.error.as_deref().unwrap_or("unknown"),
                "Canopy did not revoke a key fleet discarded; revoke it in Canopy web's API keys"
            );
            cleanup.revoked = false;
            if cleanup.error.is_none() {
                cleanup.error = outcome.error;
            }
            cleanup.unrevoked_key_ids.extend(key_id);
        }
        Some(cleanup)
    }

    // A write may have replaced the file before returning an error. Restore
    // exact bytes, including an unparseable record, and verify uncertain acks.
    async fn rollback(&self, previous: Option<VaultSecret>) -> bool {
        let vault = Arc::clone(&self.vault);
        let id = self.vault_id();
        let restored = tokio::task::spawn_blocking(move || {
            let result = match &previous {
                Some(record) => vault.put(&id, record),
                None => vault.delete(&id),
            };
            result.is_ok()
                || vault.get(&id).is_ok_and(|current| {
                    current.as_ref().map(VaultSecret::expose)
                        == previous.as_ref().map(VaultSecret::expose)
                })
        })
        .await
        .unwrap_or(false);
        if restored {
            return true;
        }
        let vault = Arc::clone(&self.vault);
        let id = self.vault_id();
        let vault_deleted = matches!(
            tokio::task::spawn_blocking(move || vault.delete(&id)).await,
            Ok(Ok(()))
        );
        let row_deleted = self
            .store
            .write(WriteCmd::DeleteKv(self.account_id()))
            .await
            .is_ok();
        {
            let mut inner = self.inner.lock();
            if let Some(previous) = inner.committed.as_ref().map(CanopyIdentity::from) {
                inner.record_change(CanopyChangeKind::SignedOut, None, Some(previous));
            }
            inner.key = None;
            inner.committed = None;
            inner.account = signed_out(None);
            self.sync_streams(&inner, self.shutdown.is_cancelled());
        }
        self.catalogs.announce(Catalog::Canopy);
        tracing::warn!(
            vault_deleted,
            row_deleted,
            "Canopy storage rollback failed; signed out locally"
        );
        false
    }

    async fn commit_token(&self, token: TokenResponse) -> Result<CommitSuccess, CommitFailure> {
        let previous = match self.read_record().await {
            Ok(record) => record,
            Err(error) => {
                return Err(CommitFailure::new(
                    HeldKey::new(token.token, token.key_id),
                    matches!(error, SecretError::SecureStorage(_)),
                    None,
                ));
            }
        };
        let previous_key = previous
            .as_ref()
            .and_then(|record| decode_key(record).ok())
            .map(|key| HeldKey::new(Secret::new(key.token), key.key_id));
        if previous.is_some() && previous_key.is_none() {
            tracing::warn!(
                "Canopy previous vault record is unparseable; no usable stored key to revoke"
            );
        }
        let mut telemetry = token.telemetry;
        let (turn_signal, ingest) = {
            let inner = self.inner.lock();
            (inner.turn_signal, inner.ingest)
        };
        telemetry.turn_signal = turn_signal;
        telemetry.ingest = ingest;
        let account = CanopySignedIn {
            account: token.account,
            key_id: token.key_id,
            key_name: Some(self.key_name()),
            organizations: token.organizations,
            personal_organization: token.personal_organization,
            teams: token.teams,
            capabilities: token.capabilities,
            entitlements: None,
            telemetry,
            signed_in_at: Timestamp::now(),
            expired: false,
        };
        let Ok(bytes) = serde_json::to_vec(&StoredAccount {
            origin: self.origin.as_str().into(),
            signed_in: account.clone(),
        }) else {
            return Err(CommitFailure::new(
                HeldKey::new(token.token, account.key_id),
                false,
                previous_key.as_ref(),
            ));
        };
        let Ok(key) = encode_key(&account.key_id, &token.token) else {
            return Err(CommitFailure::new(
                HeldKey::new(token.token, account.key_id),
                false,
                previous_key.as_ref(),
            ));
        };
        let vault = Arc::clone(&self.vault);
        let id = self.vault_id();
        let write = tokio::task::spawn_blocking(move || vault.put(&id, &key)).await;
        if !matches!(write, Ok(Ok(()))) {
            let unavailable = matches!(write, Ok(Err(SecretError::SecureStorage(_))));
            let restored = self.rollback(previous).await;
            let mut failure = CommitFailure::new(
                HeldKey::new(token.token, account.key_id),
                unavailable,
                if restored {
                    previous_key.as_ref()
                } else {
                    None
                },
            );
            if !restored {
                failure.abandoned = previous_key;
            }
            return Err(failure);
        }
        if self
            .store
            .write(WriteCmd::PutKv {
                key: self.account_id(),
                value: bytes,
            })
            .await
            .is_err()
        {
            let restored = self.rollback(previous).await;
            let mut failure = CommitFailure::new(
                HeldKey::new(token.token, account.key_id),
                false,
                if restored {
                    previous_key.as_ref()
                } else {
                    None
                },
            );
            if !restored {
                failure.abandoned = previous_key;
            }
            return Err(failure);
        }
        Ok(CommitSuccess {
            key: token.token,
            account,
            previous: previous_key,
        })
    }

    async fn revoke(&self, key: &Secret) -> CanopySignedOut {
        match tokio::time::timeout(Duration::from_secs(15), self.client.revoke_current_key(key))
            .await
        {
            Ok(Ok(())) => CanopySignedOut {
                revoked: true,
                error: None,
            },
            Ok(Err(error)) => CanopySignedOut {
                revoked: false,
                error: Some(error.category()),
            },
            Err(_) => CanopySignedOut {
                revoked: false,
                error: Some("timeout".into()),
            },
        }
    }

    /// Removes local credentials before best-effort revocation, even if the caller disconnects.
    /// Without `force`, a locked keychain that hides the stored key refuses
    /// and changes nothing, so fleet can still revoke the key once it opens.
    pub async fn sign_out(self: &Arc<Self>, force: bool) -> ServiceResult<CanopySignedOut> {
        let owner = Arc::clone(self);
        let commit_guard = self.commit.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("Canopy is shutting down"));
        }
        let task = self
            .tasks
            .spawn(async move { owner.sign_out_inner(force).await });
        drop(commit_guard);
        task.await
            .map_err(|_| ServiceError::internal("Canopy sign-out interrupted"))?
    }

    async fn sign_out_inner(&self, force: bool) -> ServiceResult<CanopySignedOut> {
        let commit_guard = self.commit.lock().await;
        let cached = self.inner.lock().key.clone();
        let (key, key_error) = if let Some(key) = cached {
            (Some(key), None)
        } else {
            match self.read_key().await {
                Ok(Some(key)) => (Some(Secret::new(key.token)), None),
                Ok(None) => (None, None),
                Err(SecretError::SecureStorage(_)) if !force => {
                    return Err(ServiceError::unavailable(format!(
                        "the OS keychain is locked, so fleet cannot read the stored Canopy key to revoke it; unlock it and sign out again, or force the sign-out and revoke \"{}\" in Canopy web's API keys",
                        self.key_name()
                    )));
                }
                Err(SecretError::SecureStorage(_)) => (None, Some("storage_unavailable")),
                Err(_) => (None, Some("storage_failed")),
            }
        };
        {
            let mut inner = self.inner.lock();
            inner.generation = inner.generation.wrapping_add(1);
            self.remote.suspend_auth(inner.generation);
            inner.signal_blocked = true;
            inner.ingest_blocked = true;
            inner.ingest_clear_pending = true;
            self.sync_streams(&inner, false);
            if let Some(attempt) = inner.current.take() {
                Self::complete(&attempt, CanopySignInResult::Cancelled);
                inner.account = inner.committed.clone().map_or_else(
                    || signed_out(None),
                    |account| CanopyAccountState::SignedIn(Box::new(account)),
                );
            }
        }
        let (vault_deleted, row_deleted) = self.delete_records().await;
        let pending_cleanup = !vault_deleted && !row_deleted;
        {
            let mut inner = self.inner.lock();
            if let Some(previous) = inner.committed.as_ref().map(CanopyIdentity::from) {
                inner.record_change(CanopyChangeKind::SignedOut, None, Some(previous));
            }
            inner.pending_cleanup = pending_cleanup;
            inner.key = None;
            inner.committed = None;
            inner.account = signed_out(None);
            inner.ingest_refresh_running = false;
            self.sync_streams(&inner, self.shutdown.is_cancelled());
        }
        self.ingest.wait_disabled().await;
        if self.clear_ingest_outbox().await.is_err() {
            tracing::warn!("Canopy sign-out could not clear the telemetry-ingest outbox");
        }
        self.catalogs.announce(Catalog::Canopy);
        drop(commit_guard);
        let result = match key {
            Some(key) => self.revoke(&key).await,
            None => CanopySignedOut {
                revoked: false,
                error: key_error.map(str::to_owned),
            },
        };
        if pending_cleanup {
            return Err(ServiceError::internal(if result.revoked {
                "fleet signed out of Canopy in this session but could not remove the stored key; run `fleet canopy logout` again (the key was revoked)"
            } else {
                "fleet signed out of Canopy in this session but could not remove the stored key; run `fleet canopy logout` again (Canopy did not revoke the key; revoke the Fleet key on the web)"
            }));
        }
        Ok(result)
    }

    async fn delete_records(&self) -> (bool, bool) {
        let vault = Arc::clone(&self.vault);
        let id = self.vault_id();
        let vault_deleted = matches!(
            tokio::task::spawn_blocking(move || vault.delete(&id)).await,
            Ok(Ok(()))
        );
        if !vault_deleted {
            tracing::warn!("Canopy vault delete failed; continuing local sign-out");
        }
        let row_deleted = self
            .store
            .write(WriteCmd::DeleteKv(self.account_id()))
            .await
            .is_ok();
        if !row_deleted {
            // Continue local sign-out even when deleting public facts fails.
            tracing::warn!("Canopy account row delete failed; continuing local sign-out");
        }
        (vault_deleted, row_deleted)
    }

    /// Stops admission, settles pending attempts and drains exchanged-key cleanup.
    pub async fn shutdown(&self) {
        // Kernel shutdown interrupts sessions after this gate closes; those endings are not captured.
        self.sync_streams(&self.inner.lock(), true);
        self.shutdown.cancel();
        self.remote.shutdown().await;
        {
            let _commit = self.commit.lock().await;
            self.tasks.close();
            let attempt = self.inner.lock().current.clone();
            if let Some(attempt) = attempt {
                self.settle(&attempt, CanopySignInResult::Cancelled);
            }
        }
        self.tasks.wait().await;
    }
}

// Legacy snapshots with missing policy material are not an explicit readable empty policy.
fn decode_stored_account(bytes: &[u8]) -> Option<StoredAccount> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let readable = value
        .get("telemetry")
        .and_then(|policy| policy.get("organizations"))
        .is_some_and(serde_json::Value::is_array);
    let mut stored: StoredAccount = serde_json::from_value(value).ok()?;
    if !readable {
        stored.signed_in.telemetry.enforcement_unavailable = true;
    }
    Some(stored)
}

fn refresh_error(error: &CanopyError) -> ServiceError {
    ServiceError::unavailable(format!("Canopy refresh failed ({})", error.category()))
}

fn signed_out(reason: Option<CanopySignOutReason>) -> CanopyAccountState {
    CanopyAccountState::SignedOut { reason }
}

async fn wait_result(attempt: &Attempt) -> ServiceResult<CanopySignInResult> {
    let mut result = attempt.result.subscribe();
    loop {
        if let Some(value) = result.borrow_and_update().clone() {
            return Ok(value);
        }
        result
            .changed()
            .await
            .map_err(|_| ServiceError::unavailable("Canopy sign-in interrupted"))?;
    }
}

async fn respond(responder: fleet_oauth::Responder, result: &CanopySignInResult, origin: &Origin) {
    if matches!(result, CanopySignInResult::SignedIn { .. }) {
        // Only the exact production origin carries the product brand; any other is named.
        let message = if origin.as_str() == Origin::PRODUCTION {
            "Fleet is connected to Unstoppable Code".to_owned()
        } else {
            format!(
                "Fleet is connected to Canopy at {origin}. This is not the production origin ({}); continue only if you configured it.",
                Origin::PRODUCTION
            )
        };
        let _ = responder.respond_success("Connected", message).await;
    } else {
        let _ = responder
            .respond_failure("Not connected", "Fleet could not complete this sign-in.")
            .await;
    }
}
