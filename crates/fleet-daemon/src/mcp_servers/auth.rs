//! Fleet-owned OAuth sign-in and refresh for managed HTTP MCP servers.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use fleet_core::mcp_servers::{
    CallbackHost as CoreCallbackHost, McpAuth, McpAuthState, McpCallback, McpSecretSlotId,
    McpServerEntry, McpServerName, McpServerTransport, McpSignInResult, McpSignInStarted,
    McpSignOutResult, SecretSlot, SignOutReason,
};
use fleet_core::{McpSignInId, Timestamp};
use fleet_gateway::{Credential, CredentialLookup, CredentialRejectedFn, CredentialSource};
use fleet_harness::endpoint::Secret as HarnessSecret;
use fleet_oauth::{
    AddressPolicy, CallbackBind, CallbackError, CallbackHost, CallbackServer, ClientMetadata,
    ClientRegistration, Discovery, DiscoverySnapshot, DiscoveryStep, OAuthError, Pkce, State,
    TerminalError, TokenError, authorize_url, challenge_scopes, discover_with_policy,
    exchange_code, parse_callback_url, probe_initialize, refresh, register, revoke, select_scopes,
};
use fleet_protocol::event::Catalog;
use fleet_store::WriteCmd;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::McpServerService;
use crate::error::{ServiceError, ServiceResult};
use crate::secrets::SecretError;

const ATTEMPT_LIFETIME: Duration = Duration::from_mins(10);
const RESULT_RETENTION: Duration = Duration::from_mins(10);
const MIN_REFRESH_DELAY: Duration = Duration::from_secs(10);
const FIRST_RETRY_DELAY: Duration = Duration::from_secs(30);
const MAX_RETRY_DELAY: Duration = Duration::from_mins(10);
const MAX_PERSISTENCE_ATTEMPTS: u8 = 3;
const MAX_RETAINED_ATTEMPTS: usize = 256;
const MAX_ATTEMPTS_PER_SERVER: usize = 8;
const MAX_REJECTED_REFRESHES: u8 = 3;
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(30);
const SIGN_OUT_REVOKE_TIMEOUT: Duration = Duration::from_secs(15);

/// The vault entry containing the private token set for one MCP server.
pub(super) fn token_vault_key(name: &McpServerName) -> String {
    // This is a logical vault id, not a filesystem path. The vault hashes it.
    format!("mcp-oauth/{name}")
}

/// Coordinates MCP OAuth attempts, private token storage, and scheduled refresh.
pub struct McpAuthService {
    catalog: Weak<McpServerService>,
    shutdown: CancellationToken,
    inner: Mutex<Inner>,
    cells: Mutex<HashMap<McpServerName, Arc<RwLock<Option<CurrentCredential>>>>>,
    next_generation: AtomicU64,
    scheduler: Mutex<Scheduler>,
    scheduler_notify: Notify,
    scheduler_started: AtomicBool,
    tasks: TaskTracker,
    /// Set once the vault's entries were all read, so each is sealed.
    vault_sealed: AtomicBool,
}

struct Inner {
    states: HashMap<McpServerName, McpAuthState>,
    tokens: HashMap<McpServerName, Arc<TokenRecord>>,
    attempts_by_server: HashMap<McpServerName, Arc<Attempt>>,
    attempts_by_id: HashMap<McpSignInId, Arc<Attempt>>,
    refresh_in_flight: HashSet<McpServerName>,
    immediate_requested: HashMap<McpServerName, u64>,
    retry_counts: HashMap<McpServerName, u32>,
    rejected_refreshes: HashMap<McpServerName, u8>,
    pending_propagation: HashSet<McpServerName>,
    pending_denials: HashMap<McpServerName, McpSignInId>,
}

struct Attempt {
    id: McpSignInId,
    name: McpServerName,
    revision: u64,
    bound_url: String,
    state: State,
    pkce: Pkce,
    deadline: Instant,
    redirect_uri: Mutex<Option<String>>,
    setup: Mutex<Option<AttemptSetup>>,
    callback_cancel: Mutex<Option<fleet_oauth::CallbackCancelHandle>>,
    result_tx: watch::Sender<Option<McpSignInResult>>,
    result_set: AtomicBool,
    completed_at: Mutex<Option<Instant>>,
    claimed: AtomicBool,
    committed: AtomicBool,
    callback_responder_active: AtomicBool,
}

#[derive(Clone)]
struct AttemptSetup {
    discovery: Discovery,
    registration: ClientRegistration,
}

enum SignInCommit {
    SignedIn(Box<McpServerEntry>),
    ServerChanged,
    Expired,
}

#[derive(Clone)]
struct TokenRecord {
    sign_in_id: McpSignInId,
    access: fleet_oauth::Secret,
    refresh: Option<fleet_oauth::Secret>,
    registration: ClientRegistration,
    discovery: Discovery,
    bound_url: String,
    expires_at: Option<SystemTime>,
    expires_deadline: Option<Instant>,
    invalid_expiry: bool,
    // Runtime-only: an expired grant restored at boot can recover via refresh.
    recovering_at_boot: bool,
    // A rotated grant remains usable while its bounded vault retry is pending.
    persistence_attempts: u8,
    issued_at: SystemTime,
    scopes: Vec<String>,
    generation: u64,
    issue_revision: u64,
    last_refresh: Option<Instant>,
}

struct CurrentCredential {
    authorization: http::HeaderValue,
    bound_url: String,
    sign_in_id: McpSignInId,
    expires_at: Option<Instant>,
    generation: u64,
}

#[derive(Default)]
struct Scheduler {
    deadlines: BTreeMap<Instant, HashMap<McpServerName, u64>>,
    by_server: HashMap<McpServerName, (Instant, u64)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredTokenSet {
    sign_in_id: McpSignInId,
    access: String,
    refresh: Option<String>,
    #[serde(rename = "expires_at")]
    expires_at_ms: Option<i64>,
    #[serde(rename = "issued_at")]
    issued_at_ms: i64,
    scopes: Vec<String>,
    issue_revision: u64,
    registration: StoredRegistration,
    discovery: DiscoverySnapshot,
    bound_url: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRegistration {
    issuer: String,
    redirect_uri: String,
    client_id: String,
    client_secret: Option<String>,
    token_endpoint_auth_method: String,
}

impl std::fmt::Debug for McpAuthService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpAuthService").finish_non_exhaustive()
    }
}

impl McpAuthService {
    /// Creates the OAuth owner. The weak catalog handle prevents a service cycle.
    #[must_use]
    pub fn new(catalog: Weak<McpServerService>, shutdown: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            catalog,
            shutdown,
            inner: Mutex::new(Inner {
                states: HashMap::new(),
                tokens: HashMap::new(),
                attempts_by_server: HashMap::new(),
                attempts_by_id: HashMap::new(),
                refresh_in_flight: HashSet::new(),
                immediate_requested: HashMap::new(),
                retry_counts: HashMap::new(),
                rejected_refreshes: HashMap::new(),
                pending_propagation: HashSet::new(),
                pending_denials: HashMap::new(),
            }),
            cells: Mutex::new(HashMap::new()),
            next_generation: AtomicU64::new(1),
            scheduler: Mutex::new(Scheduler::default()),
            scheduler_notify: Notify::new(),
            scheduler_started: AtomicBool::new(false),
            vault_sealed: AtomicBool::new(false),
            tasks: TaskTracker::new(),
        })
    }

    /// Restores token sets without contacting any provider and starts refresh scheduling.
    pub async fn initialize(self: &Arc<Self>) -> ServiceResult<()> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        catalog.attach_auth(Arc::clone(self));
        // Read rows independently: one corrupt catalog item must not prevent
        // unrelated servers or the daemon from starting.
        let names = catalog
            .db
            .read(|conn| {
                let mut query = conn.prepare("SELECT name FROM mcp_servers ORDER BY name")?;
                let rows = query.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
            })
            .await?;
        for raw_name in names {
            self.restore(raw_name).await;
        }
        if !self.scheduler_started.swap(true, Ordering::AcqRel) {
            let service = Arc::downgrade(self);
            self.tasks.spawn(scheduler_loop(service));
            let service = Arc::downgrade(self);
            self.tasks.spawn(maintenance_loop(service));
        }
        Ok(())
    }

    /// Restores one server's stored grant, network-free (boot, and a retry
    /// once the OS keychain is available again).
    async fn restore(self: &Arc<Self>, raw_name: String) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        let Ok(name) = McpServerName::new(raw_name) else {
            return;
        };
        let mut entry = match catalog.find(&name).await {
            Ok(Some(entry)) => entry,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(server = %name, error = %error.message, "unreadable MCP catalog item left signed out");
                return;
            }
        };
        if !matches!(entry.config.auth, McpAuth::OAuth { .. }) {
            return;
        }
        let Some(bound_url) = configured_url(&entry) else {
            return;
        };
        let invalidated_revision = match self.invalidated_revision(&entry.config.name).await {
            Ok(revision) => revision,
            Err(error) => {
                tracing::warn!(server = %entry.config.name, error = %error.message, "unreadable MCP invalidation marker left signed out");
                self.set_state(entry.config.name.clone(), signed_out(None));
                return;
            }
        };
        let stored = match self.read_token_set(&entry.config.name).await {
            Ok(stored) => stored,
            Err(error) => {
                tracing::warn!(server = %entry.config.name, error = %error.message, "unreadable MCP grant left signed out");
                let reason =
                    is_storage_unavailable(&error).then_some(SignOutReason::StorageUnavailable);
                self.set_state(entry.config.name.clone(), signed_out(reason));
                return;
            }
        };
        let Some(stored) = stored else {
            self.set_state(entry.config.name.clone(), signed_out(None));
            return;
        };
        let denied = self.denied_sign_in(&entry.config.name).await;
        match denied {
            Ok(Some(id)) if id == stored.sign_in_id => {
                self.set_state(
                    entry.config.name.clone(),
                    signed_out(Some(SignOutReason::RefreshRefused)),
                );
                return;
            }
            Err(error) => {
                tracing::warn!(server = %entry.config.name, error = %error.message, "unreadable MCP grant denial left signed out");
                self.set_state(entry.config.name.clone(), signed_out(None));
                return;
            }
            _ => {}
        }
        let decoded = decode_token_set(stored);
        let Ok(mut record) = decoded else {
            tracing::warn!(server = %entry.config.name, "invalid MCP grant metadata left signed out");
            self.set_state(entry.config.name.clone(), signed_out(None));
            return;
        };
        if record.bound_url != bound_url {
            let _ = self.delete_token_set(&entry.config.name).await;
            self.set_state(
                entry.config.name.clone(),
                signed_out(Some(SignOutReason::ServerChanged)),
            );
            return;
        }
        if record.issue_revision <= invalidated_revision {
            // The database watermark is the durable denial. A stale file
            // may survive a failed unlink, but it is never installed.
            let _ = self.delete_token_set(&entry.config.name).await;
            self.set_state(
                entry.config.name.clone(),
                signed_out(Some(SignOutReason::ServerChanged)),
            );
            return;
        }
        if record.invalid_expiry {
            let _ = self.delete_token_set(&entry.config.name).await;
            self.set_state(
                entry.config.name.clone(),
                signed_out(Some(SignOutReason::Expired)),
            );
            return;
        }
        record.recovering_at_boot = record.refresh.is_some()
            && record
                .expires_deadline
                .is_some_and(|deadline| deadline <= Instant::now());
        if !record.recovering_at_boot
            && record
                .expires_deadline
                .is_some_and(|deadline| deadline <= Instant::now())
        {
            let _ = self.delete_token_set(&entry.config.name).await;
            self.set_state(
                entry.config.name.clone(),
                signed_out(Some(SignOutReason::Expired)),
            );
            return;
        }
        self.install_token(entry.config.name.clone(), record.clone());
        self.set_state(
            entry.config.name.clone(),
            signed_in(record.expires_at, record.scopes.clone()),
        );
        if let Some(deadline) = next_refresh_deadline(&record, true) {
            self.schedule(entry.config.name.clone(), record.generation, deadline);
        }
        entry.auth_state = self.auth_state(&entry);
        entry.derive_status();
    }

    /// Retries servers whose grant could not be read because the OS keychain
    /// had not answered at boot, once a request in flight is answered, under
    /// each server's lock so a concurrent sign-in wins. It never asks the
    /// keychain itself: after a refusal (Deny, locked), only a sign-in or a
    /// restart asks again, so a person is not prompted in the background.
    async fn retry_unavailable_storage(self: &Arc<Self>) {
        let waiting: Vec<McpServerName> = {
            let inner = self.inner.lock();
            inner
                .states
                .iter()
                .filter(|(name, state)| {
                    **state == signed_out(Some(SignOutReason::StorageUnavailable))
                        && !inner.tokens.contains_key(*name)
                })
                .map(|(name, _)| name.clone())
                .collect()
        };
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        if waiting.is_empty() || !catalog.vault.key_ready() {
            return;
        }
        for name in waiting {
            let lock = catalog.lock(&name);
            let guard = lock.mutex.lock().await;
            let still_waiting = self.inner.lock().states.get(&name)
                == Some(&signed_out(Some(SignOutReason::StorageUnavailable)));
            if still_waiting {
                self.restore(name.as_str().to_owned()).await;
            }
            let changed = self.inner.lock().states.get(&name)
                != Some(&signed_out(Some(SignOutReason::StorageUnavailable)));
            drop(guard);
            if changed {
                tracing::info!(server = %name, "MCP grant state restored once the OS keychain answered");
                self.publish_or_warn(&name, true).await;
            }
        }
    }

    /// Once the OS keychain has answered, reads every stored value and grant
    /// one time, so what a daemon before sealing left in plaintext is sealed
    /// now rather than at its next use. Never asks the keychain itself.
    async fn seal_vault_once(&self) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        if self.vault_sealed.load(Ordering::Relaxed) || !catalog.vault.key_ready() {
            return;
        }
        self.vault_sealed.store(true, Ordering::Relaxed);
        catalog.seal_vault_entries().await;
    }

    /// Stops admission and drains refresh exchanges and pending token persistence.
    /// In-flight network requests retain fleet-oauth's 15-second timeout.
    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        {
            // Serialize closing the tracker with dispatch's task admission.
            let _inner = self.inner.lock();
            self.tasks.close();
        }
        let attempts: Vec<_> = self
            .inner
            .lock()
            .attempts_by_server
            .values()
            .cloned()
            .collect();
        for attempt in attempts {
            self.settle_shutdown_attempt(&attempt).await;
        }
        self.tasks.wait().await;
        self.flush_pending_persistence().await;
    }

    async fn flush_pending_persistence(&self) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        let names: Vec<_> = self
            .inner
            .lock()
            .tokens
            .iter()
            .filter(|(_, record)| record.persistence_attempts > 0)
            .map(|(name, _)| name.clone())
            .collect();
        for name in names {
            let lock = catalog.lock(&name);
            let _guard = lock.mutex.lock().await;
            // Re-read under the server lock: another shutdown, sign-out or
            // catalog mutation may already have persisted or removed the grant.
            let record = self
                .inner
                .lock()
                .tokens
                .get(&name)
                .filter(|record| {
                    (1..MAX_PERSISTENCE_ATTEMPTS).contains(&record.persistence_attempts)
                })
                .cloned();
            let Some(record) = record else {
                continue;
            };
            let mut replacement = (*record).clone();
            for _ in record.persistence_attempts..MAX_PERSISTENCE_ATTEMPTS {
                replacement.persistence_attempts += 1;
                if self.write_token_set(&name, &replacement).await.is_ok() {
                    replacement.persistence_attempts = 0;
                    break;
                }
            }
            if replacement.persistence_attempts > 0 {
                tracing::error!(server = %name, attempts = replacement.persistence_attempts,
                    "flushing pending MCP token persistence during shutdown failed");
            }
            // Only bookkeeping changes; shutdown must not publish credentials
            // or enqueue another retry. Retain exhausted grants for revocation.
            self.inner.lock().tokens.insert(name, Arc::new(replacement));
        }
    }

    async fn settle_shutdown_attempt(&self, attempt: &Arc<Attempt>) {
        if let Some(catalog) = self.catalog.upgrade() {
            let lock = catalog.lock(&attempt.name);
            let _guard = lock.mutex.lock().await;
            // A commit may be waiting to notify sessions after installation.
            // Its success must be published by the committing task, not cancelled.
            if !attempt.committed.load(Ordering::Acquire) {
                self.complete_attempt(attempt, McpSignInResult::Cancelled);
            }
        } else if !attempt.committed.load(Ordering::Acquire) {
            self.complete_attempt(attempt, McpSignInResult::Cancelled);
        }
    }

    /// Starts one ten-minute OAuth attempt for an enabled HTTP OAuth server.
    pub async fn start(self: &Arc<Self>, name: McpServerName) -> ServiceResult<McpSignInStarted> {
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("MCP OAuth is shutting down"));
        }
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let lock = catalog.lock(&name);
        let server_guard = lock.mutex.lock().await;
        let entry = catalog
            .find(&name)
            .await?
            .ok_or_else(|| ServiceError::not_found(format!("MCP server {name}")))?;
        let (bound_url, scopes, client_id, client_secret_slot, callback) =
            match (&entry.config.transport, &entry.config.auth) {
                (
                    McpServerTransport::Http { url, .. },
                    McpAuth::OAuth {
                        scopes,
                        client_id,
                        client_secret,
                        callback,
                    },
                ) => (
                    url.clone(),
                    scopes.clone(),
                    client_id.clone(),
                    client_secret.clone(),
                    callback.clone(),
                ),
                _ => return Err(ServiceError::invalid("MCP server does not use HTTP OAuth")),
            };
        if let Err(error) = self.ensure_storable(&name).await {
            drop(server_guard);
            if is_storage_unavailable(&error) {
                self.publish_or_warn(&name, false).await;
            }
            return Err(error);
        }
        // Resolve the configured client secret while the same per-server lock
        // still protects the revision and exact URL captured by this attempt.
        let configured_client_secret = if client_id.is_some() {
            match &client_secret_slot {
                SecretSlot::Unset => None,
                slot => catalog
                    .resolve_slot(&name, &McpSecretSlotId::ClientSecret, slot)
                    .await
                    .map(fleet_oauth::Secret::new)
                    .map(Some)
                    .map_err(|_| {
                        ServiceError::unavailable("MCP OAuth client secret is unavailable")
                    })?,
            }
        } else {
            None
        };

        let deadline = Instant::now()
            .checked_add(ATTEMPT_LIFETIME)
            .ok_or_else(|| ServiceError::unavailable("MCP sign-in deadline is unavailable"))?;
        let (result_tx, _) = watch::channel(None);
        let attempt = Arc::new(Attempt {
            id: McpSignInId::new(),
            name: name.clone(),
            revision: entry.revision,
            bound_url: bound_url.clone(),
            state: State::generate(),
            pkce: Pkce::generate(),
            deadline,
            redirect_uri: Mutex::new(None),
            setup: Mutex::new(None),
            callback_cancel: Mutex::new(None),
            result_tx,
            result_set: AtomicBool::new(false),
            completed_at: Mutex::new(None),
            claimed: AtomicBool::new(false),
            committed: AtomicBool::new(false),
            callback_responder_active: AtomicBool::new(false),
        });
        let previous = {
            let mut inner = self.inner.lock();
            prune_attempts(&mut inner, Some(&name));
            if inner.attempts_by_id.len() >= MAX_RETAINED_ATTEMPTS
                || inner
                    .attempts_by_id
                    .values()
                    .filter(|entry| entry.name == name)
                    .count()
                    >= MAX_ATTEMPTS_PER_SERVER
            {
                return Err(ServiceError::exhausted(
                    "too many MCP sign-in attempts",
                    1_000,
                ));
            }
            let previous = inner
                .attempts_by_server
                .insert(name.clone(), Arc::clone(&attempt));
            inner
                .attempts_by_id
                .insert(attempt.id, Arc::clone(&attempt));
            if !inner.tokens.contains_key(&name) {
                inner.states.insert(name.clone(), McpAuthState::SigningIn);
            }
            previous
        };
        if let Some(previous) = previous
            && !previous.committed.load(Ordering::Acquire)
        {
            self.complete_attempt(&previous, McpSignInResult::Replaced);
        }
        drop(server_guard);
        self.publish_state_change(&name, false).await?;

        let callback_config = callback_bind(callback.as_ref());
        let callback_server = match bind_callback(callback_config, &attempt, &self.shutdown).await {
            Ok(server) => server,
            Err(error) => {
                self.fail_setup(&attempt, signed_out(None));
                return Err(error);
            }
        };
        let redirect_uri = callback_server.redirect_uri().to_owned();
        *attempt.redirect_uri.lock() = Some(redirect_uri.clone());
        *attempt.callback_cancel.lock() = Some(callback_server.cancellation_handle());

        let setup_attempt = Arc::clone(&attempt);
        let setup_redirect_uri = redirect_uri.clone();
        let setup = async move {
            let policy = AddressPolicy::for_resource(&setup_attempt.bound_url)
                .map_err(OAuthError::at(DiscoveryStep::ServerUrl))
                .map_err(|error| {
                    self.fail_setup(&setup_attempt, signed_out(None));
                    ServiceError::invalid(format!("discovery failed: {error}"))
                })?;
            let challenge = probe_initialize(&setup_attempt.bound_url, &policy)
                .await
                .map_err(|error| {
                    self.fail_setup(&setup_attempt, signed_out(None));
                    ServiceError::unavailable(format!("discovery failed: {error}"))
                })?;
            let challenge_scopes = challenge_scopes(challenge.as_deref())
                .map_err(OAuthError::at(DiscoveryStep::InitializeProbe))
                .map_err(|error| {
                    self.fail_setup(&setup_attempt, signed_out(None));
                    ServiceError::invalid(format!("discovery failed: {error}"))
                })?;
            let discovery =
                discover_with_policy(&setup_attempt.bound_url, challenge.as_deref(), &policy)
                    .await
                    .map_err(|error| {
                        self.fail_setup(&setup_attempt, signed_out(None));
                        ServiceError::unavailable(format!("discovery failed: {error}"))
                    })?;
            let registration = self
                .client_registration(
                    &discovery,
                    &setup_redirect_uri,
                    client_id.as_deref(),
                    configured_client_secret,
                )
                .await
                .inspect_err(|_| {
                    self.fail_setup(&setup_attempt, signed_out(None));
                })?;
            let current_entry = self
                .current_attempt_entry(&setup_attempt)
                .await
                .inspect_err(|_| {
                    self.fail_setup(&setup_attempt, signed_out(None));
                })?;
            if current_entry.is_none() {
                self.fail_setup(
                    &setup_attempt,
                    signed_out(Some(SignOutReason::ServerChanged)),
                );
                return Err(ServiceError::conflict("MCP server changed during sign-in"));
            }
            let authorize = authorize_url(
                &discovery,
                &registration.client_id,
                &setup_redirect_uri,
                &setup_attempt.pkce,
                &setup_attempt.state,
                Some(
                    &select_scopes(
                        &scopes,
                        &challenge_scopes,
                        &discovery.protected_resource_metadata().scopes_supported,
                    )
                    .join(" "),
                ),
            )
            .map_err(|error| {
                self.fail_setup(&setup_attempt, signed_out(None));
                ServiceError::invalid(format!("discovery failed: {error}"))
            })?;
            *setup_attempt.setup.lock() = Some(AttemptSetup {
                discovery,
                registration,
            });
            Ok::<_, ServiceError>(authorize)
        };
        let authorize = tokio::select! {
            biased;
            result = setup => result?,
            result = wait_attempt(&attempt) => {
                return Err(setup_interrupted_error(&result?));
            }
            () = self.shutdown.cancelled() => {
                self.complete_attempt(&attempt, McpSignInResult::Cancelled);
                return Err(ServiceError::unavailable("MCP OAuth is shutting down"));
            }
        };
        if attempt.result_set.load(Ordering::Acquire) {
            let result = wait_attempt(&attempt).await?;
            return Err(setup_interrupted_error(&result));
        }

        let weak = Arc::downgrade(self);
        let callback_attempt = Arc::clone(&attempt);
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            let expected_issuer = callback_attempt.setup.lock().as_ref().map(|setup| {
                (
                    setup.discovery.issuer().to_owned(),
                    setup.discovery.authorization_iss_parameter_supported(),
                )
            });
            let callback = tokio::select! {
                () = shutdown.cancelled() => Err(CallbackError::Cancelled),
                callback = callback_server.accept_with_issuer(callback_attempt.state.clone(), callback_attempt.deadline,
                    expected_issuer) => callback,
            };
            if let Some(service) = weak.upgrade() {
                service.handle_loopback(callback_attempt, callback).await;
            }
        });

        Ok(McpSignInStarted {
            attempt: attempt.id,
            authorize_url: authorize,
            redirect_uri,
            expires_at: timestamp_from_instant(attempt.deadline),
        })
    }

    /// Waits for the callback, exchange, and durable token commit.
    pub async fn wait(&self, attempt: McpSignInId) -> ServiceResult<McpSignInResult> {
        let attempt = self
            .inner
            .lock()
            .attempts_by_id
            .get(&attempt)
            .cloned()
            .ok_or_else(|| ServiceError::not_found("MCP sign-in attempt"))?;
        let result = wait_attempt(&attempt).await?;
        Ok(result)
    }

    /// Completes an attempt from a pasted loopback callback URL.
    pub async fn finish(
        self: &Arc<Self>,
        attempt_id: McpSignInId,
        callback_url: String,
    ) -> ServiceResult<McpSignInResult> {
        let attempt = self
            .inner
            .lock()
            .attempts_by_id
            .get(&attempt_id)
            .cloned()
            .ok_or_else(|| ServiceError::not_found("MCP sign-in attempt"))?;
        if attempt.result_set.load(Ordering::Acquire) {
            return wait_attempt(&attempt).await;
        }
        if self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("MCP OAuth is shutting down"));
        }
        let redirect_uri = attempt
            .redirect_uri
            .lock()
            .clone()
            .ok_or_else(|| ServiceError::conflict("MCP sign-in setup is incomplete"))?;
        let params = parse_callback_url(&callback_url, &redirect_uri).map_err(|_| {
            ServiceError::invalid("callback URL does not match this sign-in attempt")
        })?;
        let setup = attempt
            .setup
            .lock()
            .clone()
            .ok_or_else(|| ServiceError::conflict("MCP sign-in setup is incomplete"))?;
        if !attempt.state.matches(&params.state)
            || setup
                .discovery
                .validate_callback_issuer(params.iss.as_deref())
                .is_err()
            || (params.code.is_none() && params.error.is_none())
        {
            return Err(ServiceError::invalid(
                "callback state or issuer does not match this sign-in attempt",
            ));
        }
        if !attempt.claimed.swap(true, Ordering::AcqRel) {
            if Instant::now() >= attempt.deadline {
                self.finish_failure(&attempt, McpSignInResult::Expired, signed_out(None))
                    .await?;
            } else {
                let result = self.process_callback(&attempt, &setup, params).await;
                self.finish_attempt_result(&attempt, result).await?;
            }
        }
        let result = wait_attempt(&attempt).await?;
        Ok(result)
    }

    /// Cancels a pending attempt.
    pub async fn cancel(self: &Arc<Self>, attempt_id: McpSignInId) -> ServiceResult<()> {
        let attempt = self
            .inner
            .lock()
            .attempts_by_id
            .get(&attempt_id)
            .cloned()
            .ok_or_else(|| ServiceError::not_found("MCP sign-in attempt"))?;
        let Some(catalog) = self.catalog.upgrade() else {
            if !attempt.committed.load(Ordering::Acquire)
                && !attempt.result_set.load(Ordering::Acquire)
            {
                self.complete_attempt(&attempt, McpSignInResult::Cancelled);
            }
            return Ok(());
        };
        let lock = catalog.lock(&attempt.name);
        let guard = lock.mutex.lock().await;
        if self.is_current_attempt(&attempt)
            && !attempt.committed.load(Ordering::Acquire)
            && !attempt.result_set.load(Ordering::Acquire)
        {
            let state_changed = self.set_attempt_state_if_current(&attempt, None);
            self.complete_attempt(&attempt, McpSignInResult::Cancelled);
            drop(guard);
            self.publish_state_change(&attempt.name, state_changed)
                .await?;
        } else {
            drop(guard);
            if !attempt.committed.load(Ordering::Acquire)
                && !attempt.result_set.load(Ordering::Acquire)
            {
                self.complete_attempt(&attempt, McpSignInResult::Cancelled);
            }
        }
        Ok(())
    }

    /// Signs out locally before best-effort revocation of the removed grant.
    pub async fn sign_out(
        self: &Arc<Self>,
        name: McpServerName,
    ) -> ServiceResult<McpSignOutResult> {
        let owner = Arc::clone(self);
        tokio::spawn(async move { owner.sign_out_inner(name).await })
            .await
            .map_err(|_| ServiceError::unavailable("MCP sign-out operation interrupted"))?
    }

    async fn sign_out_inner(
        self: &Arc<Self>,
        name: McpServerName,
    ) -> ServiceResult<McpSignOutResult> {
        let catalog = self
            .catalog
            .upgrade()
            .ok_or_else(|| ServiceError::unavailable("MCP catalog is shutting down"))?;
        let lock = catalog.lock(&name);
        let server_guard = lock.mutex.lock().await;
        let mut entry = catalog
            .find(&name)
            .await?
            .ok_or_else(|| ServiceError::not_found(format!("MCP server {name}")))?;
        let old_attempt = self.inner.lock().attempts_by_server.get(&name).cloned();
        if let Some(attempt) = old_attempt {
            self.complete_attempt(&attempt, McpSignInResult::Cancelled);
        }
        let token_set = self.inner.lock().tokens.get(&name).cloned();
        self.delete_token_set(&name).await?;
        self.inner.lock().tokens.remove(&name);
        self.inner.lock().retry_counts.remove(&name);
        self.inner.lock().immediate_requested.remove(&name);
        self.unschedule(&name);
        self.remove_cell(&name);
        self.set_state(name.clone(), signed_out(Some(SignOutReason::Revoked)));
        entry.auth_state = self.auth_state(&entry);
        entry.derive_status();
        drop(server_guard);
        // Committed: a failed notification must not skip the revoke below.
        self.publish_or_warn(&name, true).await;

        let revoked = if let Some(token_set) = token_set {
            let token = token_set.refresh.as_ref().unwrap_or(&token_set.access);
            let hint = if token_set.refresh.is_some() {
                Some("refresh_token")
            } else {
                Some("access_token")
            };
            token_set.discovery.revocation_endpoint().is_some()
                && tokio::time::timeout(
                    SIGN_OUT_REVOKE_TIMEOUT,
                    revoke(&token_set.discovery, &token_set.registration, token, hint),
                )
                .await
                .is_ok_and(|result| result.is_ok())
        } else {
            false
        };
        Ok(McpSignOutResult { entry, revoked })
    }

    /// Overlays in-memory auth state on a raw catalog entry and derives status.
    pub fn decorate(&self, entry: &mut McpServerEntry) {
        entry.auth_state = if matches!(entry.config.auth, McpAuth::OAuth { .. }) {
            self.auth_state(entry)
        } else {
            McpAuthState::None
        };
        entry.derive_status();
    }

    /// Creates a credential source bound to the exact URL and the sign-in
    /// captured at route open: a refresh within that sign-in keeps serving, a
    /// new sign-in (possibly another account) does not until a new route opens.
    pub fn credential(
        self: &Arc<Self>,
        name: &McpServerName,
        bound_url: &str,
        sign_in_id: McpSignInId,
    ) -> Arc<dyn CredentialSource> {
        Arc::new(McpCredentialSource {
            cell: self.token_cell(name),
            bound_url: bound_url.to_owned(),
            sign_in_id,
            service: Arc::downgrade(self),
            name: name.clone(),
        })
    }

    /// Returns a nonblocking rejection callback that schedules one refresh per generation.
    pub fn rejection_handler(self: &Arc<Self>, name: &McpServerName) -> CredentialRejectedFn {
        let service = Arc::downgrade(self);
        let name = name.clone();
        Arc::new(move |status, generation| {
            if status == 401
                && let Some(service) = service.upgrade()
            {
                service.request_immediate_refresh(&name, generation);
            }
        })
    }

    /// The server a live sign-in attempt is for, for audit lines.
    pub(crate) fn attempt_server(&self, attempt: McpSignInId) -> Option<McpServerName> {
        self.inner
            .lock()
            .attempts_by_id
            .get(&attempt)
            .map(|attempt| attempt.name.clone())
    }

    /// Returns the stable, non-secret identity of the current OAuth sign-in.
    pub fn sign_in_id(&self, name: &McpServerName) -> Option<McpSignInId> {
        self.inner
            .lock()
            .tokens
            .get(name)
            .map(|record| record.sign_in_id)
    }

    /// Invalidates an OAuth grant after its target changes or the row is removed.
    /// The caller holds the catalog's per-server lock.
    pub async fn invalidate(&self, name: &McpServerName) -> ServiceResult<()> {
        // The read only picks the final displayed state; the grant cleanup
        // below must happen whatever it returns (the change is committed).
        let exists_as_oauth = match self.catalog.upgrade() {
            Some(catalog) => match catalog.find(name).await {
                Ok(entry) => {
                    entry.is_some_and(|entry| matches!(entry.config.auth, McpAuth::OAuth { .. }))
                }
                Err(e) => {
                    tracing::warn!(server = %name, error = %e.message, "reading the MCP catalog during invalidation failed");
                    false
                }
            },
            None => false,
        };
        let attempt = self.inner.lock().attempts_by_server.get(name).cloned();
        if let Some(attempt) = attempt {
            self.complete_attempt(&attempt, McpSignInResult::ServerChanged);
        }
        self.inner.lock().tokens.remove(name);
        self.inner.lock().retry_counts.remove(name);
        self.inner.lock().immediate_requested.remove(name);
        self.unschedule(name);
        self.remove_cell(name);
        if exists_as_oauth {
            self.set_state(name.clone(), signed_out(Some(SignOutReason::ServerChanged)));
        } else {
            self.inner.lock().states.remove(name);
        }
        let delete_result = self.delete_token_set(name).await;
        if let Some(catalog) = self.catalog.upgrade() {
            catalog.catalogs.announce(Catalog::McpServers);
        }
        delete_result
    }

    async fn handle_loopback(
        self: &Arc<Self>,
        attempt: Arc<Attempt>,
        callback: Result<fleet_oauth::Callback, CallbackError>,
    ) {
        match callback {
            Ok(callback) => {
                attempt
                    .callback_responder_active
                    .store(true, Ordering::Release);
                if attempt.result_set.load(Ordering::Acquire) {
                    if let Ok(result) = wait_attempt(&attempt).await {
                        respond_with_result(callback.responder, &result).await;
                    }
                    Self::release_callback_responder(&attempt);
                    return;
                }
                if attempt.claimed.swap(true, Ordering::AcqRel) {
                    if let Ok(result) = wait_attempt(&attempt).await {
                        respond_with_result(callback.responder, &result).await;
                    }
                    Self::release_callback_responder(&attempt);
                    return;
                }
                let fleet_oauth::Callback {
                    code,
                    iss,
                    responder,
                } = callback;
                let setup = attempt.setup.lock().clone();
                let result = if let Some(setup) = setup {
                    let params = fleet_oauth::CallbackParams {
                        code: Some(code),
                        state: attempt.state.as_str().to_owned(),
                        iss,
                        error: None,
                        error_description: None,
                    };
                    self.process_callback(&attempt, &setup, params).await
                } else {
                    McpSignInResult::DiscoveryFailed {
                        reason: "attempt_setup_unavailable".into(),
                    }
                };
                let response_result = result.clone();
                let commit_result = self.finish_attempt_result(&attempt, result).await;
                respond_with_result(responder, &response_result).await;
                Self::release_callback_responder(&attempt);
                if let Err(error) = commit_result {
                    tracing::debug!(server = %attempt.name, error = %error.message, "MCP OAuth callback commit failed");
                }
            }
            Err(CallbackError::Denied { responder, .. }) => {
                attempt
                    .callback_responder_active
                    .store(true, Ordering::Release);
                let _ = self
                    .finish_failure(&attempt, McpSignInResult::Denied, signed_out(None))
                    .await;
                let _ = responder
                    .respond_failure("Sign-in denied", "Return to Fleet to try again.")
                    .await;
                Self::release_callback_responder(&attempt);
            }
            Err(CallbackError::StateMismatch { responder }) => {
                attempt
                    .callback_responder_active
                    .store(true, Ordering::Release);
                let _ = self
                    .finish_failure(&attempt, McpSignInResult::StateMismatch, signed_out(None))
                    .await;
                let _ = responder
                    .respond_failure("Sign-in failed", "The callback did not match this attempt.")
                    .await;
                Self::release_callback_responder(&attempt);
            }
            Err(CallbackError::Expired) => {
                let _ = self
                    .finish_failure(&attempt, McpSignInResult::Expired, signed_out(None))
                    .await;
            }
            Err(CallbackError::Cancelled | CallbackError::Io) => {
                if self.shutdown.is_cancelled() {
                    self.settle_shutdown_attempt(&attempt).await;
                } else {
                    let _ = self.cancel(attempt.id).await;
                }
            }
        }
    }

    async fn process_callback(
        self: &Arc<Self>,
        attempt: &Arc<Attempt>,
        setup: &AttemptSetup,
        params: fleet_oauth::CallbackParams,
    ) -> McpSignInResult {
        if Instant::now() >= attempt.deadline {
            return McpSignInResult::Expired;
        }
        if params.error.is_some() {
            return McpSignInResult::Denied;
        }
        if !attempt.state.matches(&params.state) {
            return McpSignInResult::StateMismatch;
        }
        if setup
            .discovery
            .validate_callback_issuer(params.iss.as_deref())
            .is_err()
        {
            return McpSignInResult::StateMismatch;
        }
        let Some(code) = params.code else {
            return McpSignInResult::StateMismatch;
        };
        if self
            .current_attempt_entry(attempt)
            .await
            .ok()
            .flatten()
            .is_none()
        {
            return McpSignInResult::ServerChanged;
        }
        let redirect_uri = attempt.redirect_uri.lock().clone().unwrap_or_default();
        let tokens = match exchange_code(
            &setup.discovery,
            &setup.registration,
            &redirect_uri,
            &code,
            &attempt.pkce,
        )
        .await
        {
            Ok(tokens) if tokens.token_type.eq_ignore_ascii_case("bearer") => tokens,
            Ok(_) => return McpSignInResult::ExchangeFailed { status: None },
            Err(error) => {
                if is_invalid_client(&error) {
                    self.evict_registration(setup.discovery.issuer(), &redirect_uri)
                        .await;
                }
                return McpSignInResult::ExchangeFailed {
                    status: oauth_status(&error),
                };
            }
        };
        let generation = self.generation();
        let record = token_record(
            tokens,
            setup.discovery.clone(),
            attempt.bound_url.clone(),
            generation,
            attempt.revision,
            attempt.id,
            None,
        );
        match self.commit_sign_in(attempt, record).await {
            Ok(SignInCommit::SignedIn(entry)) => McpSignInResult::SignedIn { entry },
            Ok(SignInCommit::ServerChanged) => McpSignInResult::ServerChanged,
            Ok(SignInCommit::Expired) => McpSignInResult::Expired,
            Err(_) => McpSignInResult::Storage,
        }
    }

    async fn commit_sign_in(
        self: &Arc<Self>,
        attempt: &Arc<Attempt>,
        record: TokenRecord,
    ) -> ServiceResult<SignInCommit> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let lock = catalog.lock(&attempt.name);
        let server_guard = lock.mutex.lock().await;
        let Some(mut entry) = catalog.find(&attempt.name).await? else {
            return Ok(SignInCommit::ServerChanged);
        };
        if self.shutdown.is_cancelled()
            || Instant::now() >= attempt.deadline
            || record.invalid_expiry
            || record
                .expires_deadline
                .is_some_and(|deadline| deadline <= Instant::now())
        {
            return Ok(SignInCommit::Expired);
        }
        if entry.revision != attempt.revision
            || configured_url(&entry).as_deref() != Some(attempt.bound_url.as_str())
            || !self.is_current_attempt(attempt)
        {
            return Ok(SignInCommit::ServerChanged);
        }
        self.write_token_set(&attempt.name, &record).await?;
        self.install_token(attempt.name.clone(), record.clone());
        self.inner.lock().rejected_refreshes.remove(&attempt.name);
        attempt.committed.store(true, Ordering::Release);
        self.set_state(
            attempt.name.clone(),
            signed_in(record.expires_at, record.scopes.clone()),
        );
        entry.auth_state = self.auth_state(&entry);
        entry.derive_status();
        drop(server_guard);
        // The lifecycle job first: an installed token must never lack one.
        if let Some(deadline) = next_refresh_deadline(&record, false) {
            self.schedule(attempt.name.clone(), record.generation, deadline);
        }
        self.publish_or_warn(&attempt.name, true).await;
        Ok(SignInCommit::SignedIn(Box::new(entry)))
    }

    async fn finish_attempt_result(
        self: &Arc<Self>,
        attempt: &Arc<Attempt>,
        result: McpSignInResult,
    ) -> ServiceResult<()> {
        if !attempt.result_set.load(Ordering::Acquire) {
            let state_changed = match &result {
                McpSignInResult::SignedIn { .. } => false,
                McpSignInResult::ServerChanged => {
                    // A stale callback only rejects itself: a grant that is still
                    // installed keeps its state (a real change invalidated it).
                    let installed = self.inner.lock().tokens.contains_key(&attempt.name);
                    self.set_attempt_state_if_current(
                        attempt,
                        (!installed).then(|| signed_out(Some(SignOutReason::ServerChanged))),
                    )
                }
                _ => self.set_attempt_state_if_current(attempt, None),
            };
            // Resolve the waiter first; a failed notification must not strand it.
            self.complete_attempt(attempt, result);
            if state_changed {
                self.publish_or_warn(&attempt.name, true).await;
            }
        }
        Ok(())
    }

    async fn finish_failure(
        self: &Arc<Self>,
        attempt: &Arc<Attempt>,
        result: McpSignInResult,
        state: McpAuthState,
    ) -> ServiceResult<()> {
        let state = (!matches!(&state, McpAuthState::SignedOut { reason: None })).then_some(state);
        let state_changed = self.set_attempt_state_if_current(attempt, state);
        self.complete_attempt(attempt, result);
        if state_changed {
            self.publish_or_warn(&attempt.name, true).await;
        }
        Ok(())
    }

    fn fail_setup(&self, attempt: &Arc<Attempt>, state: McpAuthState) {
        let installed = self.inner.lock().tokens.contains_key(&attempt.name);
        let state = (!installed && !matches!(&state, McpAuthState::SignedOut { reason: None }))
            .then_some(state);
        if self.set_attempt_state_if_current(attempt, state)
            && let Some(catalog) = self.catalog.upgrade()
        {
            catalog.catalogs.announce(Catalog::McpServers);
        }
        self.complete_attempt(
            attempt,
            McpSignInResult::DiscoveryFailed {
                reason: "sign_in_setup_failed".into(),
            },
        );
    }

    fn release_callback_responder(attempt: &Attempt) {
        attempt
            .callback_responder_active
            .store(false, Ordering::Release);
        // The responder has sent its page and its task owns the listener until
        // that write completes. Drop the cancel sender without signalling it.
        attempt.callback_cancel.lock().take();
    }

    fn complete_attempt(&self, attempt: &Arc<Attempt>, result: McpSignInResult) {
        if attempt
            .result_set
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        *attempt.completed_at.lock() = Some(Instant::now());
        attempt.result_tx.send_replace(Some(result));
        if !attempt.callback_responder_active.load(Ordering::Acquire)
            && let Some(cancel) = attempt.callback_cancel.lock().take()
        {
            cancel.cancel();
        }
        {
            let mut inner = self.inner.lock();
            if inner
                .attempts_by_server
                .get(&attempt.name)
                .is_some_and(|current| Arc::ptr_eq(current, attempt))
            {
                inner.attempts_by_server.remove(&attempt.name);
            }
        }
    }

    async fn current_attempt_entry(
        &self,
        attempt: &Arc<Attempt>,
    ) -> ServiceResult<Option<McpServerEntry>> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let lock = catalog.lock(&attempt.name);
        let _server_guard = lock.mutex.lock().await;
        let Some(entry) = catalog.find(&attempt.name).await? else {
            return Ok(None);
        };
        Ok((entry.revision == attempt.revision
            && configured_url(&entry).as_deref() == Some(attempt.bound_url.as_str())
            && self.is_current_attempt(attempt))
        .then_some(entry))
    }

    fn is_current_attempt(&self, attempt: &Arc<Attempt>) -> bool {
        self.inner
            .lock()
            .attempts_by_server
            .get(&attempt.name)
            .is_some_and(|current| Arc::ptr_eq(current, attempt))
    }

    async fn client_registration(
        &self,
        discovery: &Discovery,
        redirect_uri: &str,
        client_id: Option<&str>,
        configured_client_secret: Option<fleet_oauth::Secret>,
    ) -> ServiceResult<ClientRegistration> {
        if let Some(client_id) = client_id {
            let auth_method = if configured_client_secret.is_none() {
                "none"
            } else {
                let supported = discovery.token_endpoint_auth_methods_supported();
                if supported.is_empty()
                    || supported
                        .iter()
                        .any(|method| method == "client_secret_basic")
                {
                    "client_secret_basic"
                } else if supported
                    .iter()
                    .any(|method| method == "client_secret_post")
                {
                    "client_secret_post"
                } else {
                    return Err(ServiceError::invalid(
                        "client registration failed: unsupported client authentication",
                    ));
                }
            };
            return Ok(ClientRegistration {
                client_id: client_id.to_owned(),
                client_secret: configured_client_secret,
                token_endpoint_auth_method: auth_method.into(),
            });
        }

        let key = registration_cache_key(discovery.issuer(), redirect_uri);
        if let Some(value) = self.read_vault(&key).await?
            && let Ok(cached) = serde_json::from_str::<StoredRegistration>(value.expose())
            && cached.issuer == discovery.issuer()
            && cached.redirect_uri == redirect_uri
        {
            return Ok(to_registration(cached));
        }
        let Some(endpoint) = discovery.registration_endpoint() else {
            return Err(ServiceError::unavailable(
                "client registration failed: no registration endpoint",
            ));
        };
        let registration = register(
            endpoint,
            ClientMetadata::fleet(redirect_uri),
            discovery.address_policy(),
        )
        .await
        .map_err(|error| {
            ServiceError::unavailable(format!("client registration failed: {error}"))
        })?;
        let cached = StoredRegistration {
            issuer: discovery.issuer().to_owned(),
            redirect_uri: redirect_uri.to_owned(),
            client_id: registration.client_id.clone(),
            client_secret: registration
                .client_secret
                .as_ref()
                .map(|secret| secret.expose().to_owned()),
            token_endpoint_auth_method: registration.token_endpoint_auth_method.clone(),
        };
        let serialized = serde_json::to_string(&cached)
            .map_err(|_| ServiceError::internal("MCP OAuth registration storage failed"))?;
        self.write_vault(&key, &serialized).await.map_err(|_| {
            ServiceError::unavailable("client registration failed: storage unavailable")
        })?;
        Ok(registration)
    }

    fn auth_state(&self, entry: &McpServerEntry) -> McpAuthState {
        if !matches!(entry.config.auth, McpAuth::OAuth { .. }) {
            return McpAuthState::None;
        }
        self.inner
            .lock()
            .states
            .get(&entry.config.name)
            .cloned()
            .unwrap_or_else(|| signed_out(None))
    }

    fn set_state(&self, name: McpServerName, state: McpAuthState) {
        self.inner.lock().states.insert(name, state);
    }

    fn set_attempt_state_if_current(
        &self,
        attempt: &Arc<Attempt>,
        state: Option<McpAuthState>,
    ) -> bool {
        let mut inner = self.inner.lock();
        let current = inner
            .attempts_by_server
            .get(&attempt.name)
            .is_some_and(|current| Arc::ptr_eq(current, attempt));
        if !current || attempt.result_set.load(Ordering::Acquire) {
            return false;
        }
        if state.is_none()
            && !matches!(
                inner.states.get(&attempt.name),
                Some(McpAuthState::SigningIn)
            )
        {
            return false;
        }
        let state = state.unwrap_or_else(|| {
            inner.tokens.get(&attempt.name).map_or_else(
                || signed_out(None),
                |record| signed_in(record.expires_at, record.scopes.clone()),
            )
        });
        if inner.states.get(&attempt.name) == Some(&state) {
            return false;
        }
        inner.states.insert(attempt.name.clone(), state);
        true
    }

    fn install_token(&self, name: McpServerName, record: TokenRecord) {
        let current = CurrentCredential {
            authorization: prepared_bearer(record.access.expose()),
            bound_url: record.bound_url.clone(),
            sign_in_id: record.sign_in_id,
            expires_at: record.expires_deadline,
            generation: record.generation,
        };
        *self.token_cell(&name).write() = Some(current);
        self.inner.lock().tokens.insert(name, Arc::new(record));
    }

    fn remove_cell(&self, name: &McpServerName) {
        if let Some(cell) = self.cells.lock().remove(name) {
            *cell.write() = None;
        }
    }

    fn token_cell(&self, name: &McpServerName) -> Arc<RwLock<Option<CurrentCredential>>> {
        Arc::clone(self.cells.lock().entry(name.clone()).or_default())
    }

    fn generation(&self) -> u64 {
        self.next_generation.fetch_add(1, Ordering::Relaxed)
    }

    fn schedule(&self, name: McpServerName, generation: u64, deadline: Instant) {
        let inner = self.inner.lock();
        if self.shutdown.is_cancelled() {
            return;
        }
        if inner
            .tokens
            .get(&name)
            .is_none_or(|record| record.generation != generation)
        {
            return;
        }
        let mut scheduler = self.scheduler.lock();
        if let Some((previous_deadline, previous_generation)) =
            scheduler.by_server.get(&name).copied()
        {
            if previous_generation == generation && previous_deadline <= deadline {
                return;
            }
            if let Some(jobs) = scheduler.deadlines.get_mut(&previous_deadline) {
                jobs.remove(&name);
                if jobs.is_empty() {
                    scheduler.deadlines.remove(&previous_deadline);
                }
            }
        }
        scheduler
            .deadlines
            .entry(deadline)
            .or_default()
            .insert(name.clone(), generation);
        scheduler.by_server.insert(name, (deadline, generation));
        drop(scheduler);
        self.scheduler_notify.notify_one();
    }

    fn unschedule(&self, name: &McpServerName) {
        let mut scheduler = self.scheduler.lock();
        if let Some((deadline, generation)) = scheduler.by_server.remove(name)
            && let Some(jobs) = scheduler.deadlines.get_mut(&deadline)
        {
            if jobs.get(name) == Some(&generation) {
                jobs.remove(name);
            }
            if jobs.is_empty() {
                scheduler.deadlines.remove(&deadline);
            }
        }
        drop(scheduler);
        self.scheduler_notify.notify_one();
    }

    fn request_immediate_refresh(self: &Arc<Self>, name: &McpServerName, generation: u64) {
        let mut inner = self.inner.lock();
        if self.shutdown.is_cancelled() {
            return;
        }
        let Some(token) = inner
            .tokens
            .get(name)
            .filter(|token| token.generation == generation)
            .cloned()
        else {
            return;
        };
        if inner.immediate_requested.get(name) == Some(&generation) {
            return;
        }
        inner.immediate_requested.insert(name.clone(), generation);
        let rejected = inner.rejected_refreshes.entry(name.clone()).or_default();
        if *rejected >= MAX_REJECTED_REFRESHES {
            drop(inner);
            let owner = Arc::clone(self);
            let name = name.clone();
            tokio::spawn(async move {
                let _ = owner.terminal_refresh_failure(&name, generation).await;
            });
            return;
        }
        *rejected += 1;
        drop(inner);
        let now = Instant::now();
        let deadline = token
            .last_refresh
            .and_then(|last| last.checked_add(MIN_REFRESH_DELAY))
            .unwrap_or(now)
            .max(now);
        self.schedule(name.clone(), generation, deadline);
    }

    async fn refresh_generation(self: &Arc<Self>, name: McpServerName, generation: u64) {
        if self.shutdown.is_cancelled() {
            return;
        }
        let token = self.inner.lock().tokens.get(&name).cloned();
        let Some(token) = token.filter(|token| token.generation == generation) else {
            return;
        };
        if (token.refresh.is_none() || token.persistence_attempts > 0)
            && token
                .expires_deadline
                .is_some_and(|expires| Instant::now() >= expires)
        {
            let _ = self.expire_token(&name, generation).await;
            return;
        }
        if token.persistence_attempts > 0 {
            self.retry_persistence(&name, token).await;
            return;
        }
        let Some(refresh_token) = token.refresh.clone() else {
            if self.inner.lock().immediate_requested.get(&name) == Some(&generation) {
                let _ = self
                    .remove_token_if_current(&name, generation, SignOutReason::Expired, true)
                    .await;
            }
            return;
        };
        // Once sent, the provider may rotate before we receive its response.
        // Let the bounded request finish even when shutdown begins meanwhile.
        let result = refresh(&token.discovery, &token.registration, &refresh_token).await;
        match result {
            Ok(mut refreshed) => {
                if refreshed.refresh.is_none() {
                    refreshed.refresh = Some(refresh_token);
                }
                if !refreshed.token_type.eq_ignore_ascii_case("bearer") {
                    self.transient_refresh_failure(&name, generation, &token)
                        .await;
                    return;
                }
                let refreshed_record = token_record(
                    refreshed,
                    token.discovery.clone(),
                    token.bound_url.clone(),
                    self.generation(),
                    token.issue_revision,
                    token.sign_in_id,
                    Some(Instant::now()),
                );
                if refreshed_record.invalid_expiry {
                    self.transient_refresh_failure(&name, generation, &token)
                        .await;
                    return;
                }
                let _ = self
                    .commit_refresh(&name, generation, token, refreshed_record)
                    .await;
            }
            Err(error @ OAuthError::Token(TokenError::Terminal(_))) => {
                if is_invalid_client(&error) {
                    // Only a fixed callback reuses a cached registration
                    // (the ephemeral port changes the redirect), so that is
                    // the one entry to evict.
                    if let Some(redirect) = self.fixed_redirect(&name).await {
                        self.evict_registration(token.discovery.issuer(), &redirect)
                            .await;
                    }
                }
                let _ = self.terminal_refresh_failure(&name, generation).await;
            }
            Err(_) => {
                self.transient_refresh_failure(&name, generation, &token)
                    .await;
            }
        }
    }

    async fn commit_refresh(
        self: &Arc<Self>,
        name: &McpServerName,
        old_generation: u64,
        old_record: Arc<TokenRecord>,
        mut new_record: TokenRecord,
    ) -> ServiceResult<()> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Ok(());
        };
        let lock = catalog.lock(name);
        let server_guard = lock.mutex.lock().await;
        // A catalog read error must not drop a rotated grant: under the server
        // lock, a URL change or removal has already invalidated the token, so
        // the generation check below still guards the binding.
        let url_changed = match catalog.find(name).await {
            Ok(None) => true,
            Ok(Some(entry)) => {
                configured_url(&entry).as_deref() != Some(old_record.bound_url.as_str())
            }
            Err(e) => {
                tracing::warn!(server = %name, error = %e.message, "reading the MCP catalog during refresh failed");
                false
            }
        };
        if url_changed
            || self
                .inner
                .lock()
                .tokens
                .get(name)
                .is_none_or(|current| current.generation != old_generation)
        {
            drop(server_guard);
            self.revoke_record(&new_record).await;
            return Ok(());
        }
        // The provider may already have invalidated the previous refresh
        // token. Keep its replacement even if the vault is unavailable.
        let mut persistence = self.write_token_set(name, &new_record).await;
        // Shutdown is not invalidation: a rotated refresh token may be the
        // only valid copy. Save it even during shutdown, then leave gateway
        // installation and scheduling to the next boot. Check after the write
        // as shutdown can also arrive while the vault operation is in flight.
        if self.shutdown.is_cancelled() {
            // The scheduler has stopped: spend the remaining bounded attempts
            // in this drain instead of leaving a persistence job for later.
            for _ in 1..MAX_PERSISTENCE_ATTEMPTS {
                if persistence.is_ok() {
                    break;
                }
                persistence = self.write_token_set(name, &new_record).await;
            }
            // A sign-out queued on the server lock must revoke the replacement,
            // even if it could not be persisted. Do not publish it to the gateway.
            self.inner
                .lock()
                .tokens
                .insert(name.clone(), Arc::new(new_record));
            if let Err(error) = &persistence {
                tracing::error!(server = %name, attempts = MAX_PERSISTENCE_ATTEMPTS,
                    error = %error.message, "persisting a rotated MCP token set during shutdown failed");
            }
            return persistence;
        }
        let persisted = persistence.is_ok();
        if !persisted {
            new_record.persistence_attempts = 1;
        }
        self.install_token(name.clone(), new_record.clone());
        self.inner.lock().retry_counts.remove(name);
        self.set_state(
            name.clone(),
            signed_in(new_record.expires_at, new_record.scopes.clone()),
        );
        if persisted {
            if let Some(deadline) = next_refresh_deadline(&new_record, false) {
                self.schedule(name.clone(), new_record.generation, deadline);
            }
        } else {
            self.schedule_persistence_retry(name, &new_record);
        }
        drop(server_guard);
        self.publish_or_warn(name, false).await;
        Ok(())
    }

    fn schedule_persistence_retry(&self, name: &McpServerName, record: &TokenRecord) {
        let retry = Instant::now() + FIRST_RETRY_DELAY;
        let deadline = record
            .expires_deadline
            .map_or(retry, |expiry| retry.min(expiry));
        self.set_state(
            name.clone(),
            McpAuthState::RefreshFailing {
                since: Timestamp::now(),
                retry_at: timestamp_from_instant(deadline),
            },
        );
        self.schedule(name.clone(), record.generation, deadline);
    }

    async fn retry_persistence(self: &Arc<Self>, name: &McpServerName, record: Arc<TokenRecord>) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        let lock = catalog.lock(name);
        let guard = lock.mutex.lock().await;
        if self
            .inner
            .lock()
            .tokens
            .get(name)
            .is_none_or(|current| current.generation != record.generation)
        {
            return;
        }
        let mut replacement = (*record).clone();
        if record.persistence_attempts >= MAX_PERSISTENCE_ATTEMPTS {
            drop(guard);
            let _ = self
                .remove_token_if_current(name, record.generation, SignOutReason::Expired, true)
                .await;
        } else if self.write_token_set(name, &record).await.is_ok() {
            replacement.persistence_attempts = 0;
            self.install_token(name.clone(), replacement.clone());
            self.set_state(
                name.clone(),
                signed_in(replacement.expires_at, replacement.scopes.clone()),
            );
            if let Some(deadline) = next_refresh_deadline(&replacement, false) {
                self.schedule(name.clone(), replacement.generation, deadline);
            }
            drop(guard);
            let _ = self.publish_state_change(name, false).await;
        } else if record.persistence_attempts + 1 >= MAX_PERSISTENCE_ATTEMPTS {
            replacement.persistence_attempts = MAX_PERSISTENCE_ATTEMPTS;
            self.install_token(name.clone(), replacement);
            drop(guard);
            let _ = self
                .remove_token_if_current(name, record.generation, SignOutReason::Expired, true)
                .await;
        } else {
            replacement.persistence_attempts += 1;
            self.install_token(name.clone(), replacement.clone());
            self.schedule_persistence_retry(name, &replacement);
            drop(guard);
            let _ = self.publish_state_change(name, false).await;
        }
    }

    async fn transient_refresh_failure(
        self: &Arc<Self>,
        name: &McpServerName,
        generation: u64,
        token: &TokenRecord,
    ) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        let lock = catalog.lock(name);
        let server_guard = lock.mutex.lock().await;
        // As in `commit_refresh`: a read error falls back to the generation
        // check rather than leaving the token without a retry.
        let url_changed = match catalog.find(name).await {
            Ok(None) => return,
            Ok(Some(entry)) => configured_url(&entry).as_deref() != Some(token.bound_url.as_str()),
            Err(_) => false,
        };
        if url_changed
            || self
                .inner
                .lock()
                .tokens
                .get(name)
                .is_none_or(|current| current.generation != generation)
        {
            return;
        }
        if token.refresh.is_none()
            && token
                .expires_deadline
                .is_some_and(|expires| Instant::now() >= expires)
        {
            drop(server_guard);
            let _ = self.expire_token(name, generation).await;
            return;
        }
        let retry_count = {
            let mut inner = self.inner.lock();
            let count = inner.retry_counts.entry(name.clone()).or_default();
            *count = count.saturating_add(1);
            *count
        };
        let multiplier = 1_u32
            .checked_shl(retry_count.saturating_sub(1).min(20))
            .unwrap_or(u32::MAX);
        let delay = FIRST_RETRY_DELAY
            .saturating_mul(multiplier)
            .min(MAX_RETRY_DELAY);
        let now = Instant::now();
        let retry_at = now.checked_add(delay).unwrap_or(now);
        let deadline = if token.refresh.is_some() {
            retry_at
        } else {
            token
                .expires_deadline
                .map_or(retry_at, |expires| retry_at.min(expires))
        };
        let first_failure = self
            .inner
            .lock()
            .states
            .get(name)
            .and_then(|state| match state {
                McpAuthState::RefreshFailing { since, .. } => Some(*since),
                _ => None,
            })
            .unwrap_or_else(Timestamp::now);
        self.set_state(
            name.clone(),
            McpAuthState::RefreshFailing {
                since: first_failure,
                retry_at: timestamp_from_instant(deadline),
            },
        );
        self.schedule(name.clone(), generation, deadline);
        drop(server_guard);
        let _ = self.publish_state_change(name, false).await;
    }

    async fn terminal_refresh_failure(
        self: &Arc<Self>,
        name: &McpServerName,
        generation: u64,
    ) -> ServiceResult<()> {
        self.remove_token_if_current(name, generation, SignOutReason::RefreshRefused, true)
            .await
    }

    async fn expire_token(
        self: &Arc<Self>,
        name: &McpServerName,
        generation: u64,
    ) -> ServiceResult<()> {
        self.remove_token_if_current(name, generation, SignOutReason::Expired, true)
            .await
    }

    async fn remove_token_if_current(
        self: &Arc<Self>,
        name: &McpServerName,
        generation: u64,
        reason: SignOutReason,
        mark_sessions: bool,
    ) -> ServiceResult<()> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Ok(());
        };
        let lock = catalog.lock(name);
        let server_guard = lock.mutex.lock().await;
        if self
            .inner
            .lock()
            .tokens
            .get(name)
            .is_none_or(|record| record.generation != generation)
        {
            return Ok(());
        }
        // Stop serving the grant first: a vault error must never keep a refused
        // or expired credential active. The stored copy is removed after.
        let sign_in_id = self
            .inner
            .lock()
            .tokens
            .get(name)
            .map(|record| record.sign_in_id);
        self.remove_cell(name);
        self.inner.lock().tokens.remove(name);
        self.set_state(name.clone(), signed_out(Some(reason)));
        let denial = if let Some(id) = sign_in_id {
            catalog
                .db
                .write(WriteCmd::PutKv {
                    key: denied_sign_in_key(name),
                    value: id.to_string().into_bytes(),
                })
                .await
                .map(|_| ())
                .map_err(ServiceError::from)
        } else {
            Ok(())
        };
        if denial.is_err() {
            if let Some(id) = sign_in_id {
                self.inner.lock().pending_denials.insert(name.clone(), id);
            }
        } else {
            self.inner.lock().pending_denials.remove(name);
        }
        self.inner.lock().retry_counts.remove(name);
        self.inner.lock().immediate_requested.remove(name);
        self.unschedule(name);
        let deleted = self.delete_token_set(name).await;
        drop(server_guard);
        self.publish_or_warn(name, mark_sessions).await;
        if let Err(e) = &deleted {
            tracing::warn!(server = %name, error = %e.message, "deleting a signed-out MCP token set failed");
        }
        // Either durable denial or deletion suffices to prevent restoration.
        // Always attempt both, including when the database write failed.
        denial.and(deleted)
    }

    /// [`Self::publish_state_change`] where the state itself is already
    /// committed: a failure is logged (sessions catch up at their next
    /// selection change or reopen), never allowed to undo or strand the commit.
    async fn publish_or_warn(&self, name: &McpServerName, mark_sessions: bool) {
        if let Err(e) = self.publish_state_change(name, mark_sessions).await {
            tracing::warn!(server = %name, error = %e.message, "announcing an MCP auth change failed");
            if mark_sessions {
                self.inner.lock().pending_propagation.insert(name.clone());
            }
        }
    }

    async fn publish_state_change(
        &self,
        name: &McpServerName,
        mark_sessions: bool,
    ) -> ServiceResult<()> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        catalog.catalogs.announce(Catalog::McpServers);
        if !mark_sessions {
            return Ok(());
        }
        let selection_guard = catalog.selection_lock.lock().await;
        let (updates, affected, _) = catalog.selection_updates_locked(name, false).await?;
        if !updates.is_empty() {
            catalog.db.write(WriteCmd::Batch(updates)).await?;
        }
        drop(selection_guard);
        self.inner.lock().pending_propagation.remove(name);
        catalog.notify_sessions(&affected).await;
        Ok(())
    }

    async fn read_token_set(&self, name: &McpServerName) -> ServiceResult<Option<StoredTokenSet>> {
        let key = token_vault_key(name);
        let Some(secret) = self.read_vault(&key).await? else {
            return Ok(None);
        };
        if let Ok(stored) = serde_json::from_str(secret.expose()) {
            Ok(Some(stored))
        } else {
            Err(ServiceError::internal(
                "MCP OAuth stored token format is unreadable",
            ))
        }
    }

    async fn retry_denials(&self) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        let pending: Vec<_> = self
            .inner
            .lock()
            .pending_denials
            .iter()
            .map(|(name, id)| (name.clone(), *id))
            .collect();
        for (name, id) in pending {
            let lock = catalog.lock(&name);
            let _guard = lock.mutex.lock().await;
            if self.inner.lock().pending_denials.get(&name) != Some(&id) {
                continue;
            }
            let denied = catalog
                .db
                .write(WriteCmd::PutKv {
                    key: denied_sign_in_key(&name),
                    value: id.to_string().into_bytes(),
                })
                .await
                .is_ok();
            // The vault can recover independently of the database. Do not
            // delete a newer sign-in's token while retrying this old denial.
            let deleted = if self.inner.lock().tokens.contains_key(&name) {
                true
            } else {
                self.delete_token_set(&name).await.is_ok()
            };
            if denied && deleted {
                self.inner.lock().pending_denials.remove(&name);
            }
        }
    }

    async fn denied_sign_in(&self, name: &McpServerName) -> ServiceResult<Option<McpSignInId>> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let key = denied_sign_in_key(name);
        let value = catalog
            .db
            .read(move |conn| fleet_store::kv::get(conn, &key))
            .await?;
        value
            .map(|bytes| {
                std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .ok_or_else(|| ServiceError::internal("MCP OAuth grant denial is corrupt"))
            })
            .transpose()
    }

    async fn revoke_record(&self, record: &TokenRecord) {
        let token = record.refresh.as_ref().unwrap_or(&record.access);
        let hint = if record.refresh.is_some() {
            "refresh_token"
        } else {
            "access_token"
        };
        if record.discovery.revocation_endpoint().is_some() {
            let _ = tokio::time::timeout(
                SIGN_OUT_REVOKE_TIMEOUT,
                revoke(&record.discovery, &record.registration, token, Some(hint)),
            )
            .await;
        }
    }

    async fn invalidated_revision(&self, name: &McpServerName) -> ServiceResult<u64> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let key = format!("mcp_oauth_invalidated_revision/{name}");
        let stored = catalog
            .db
            .read(move |conn| fleet_store::kv::get(conn, &key))
            .await?;
        let Some(stored) = stored else {
            return Ok(0);
        };
        let bytes: [u8; 8] = stored
            .as_slice()
            .try_into()
            .map_err(|_| ServiceError::internal("MCP OAuth invalidation watermark is corrupt"))?;
        Ok(u64::from_le_bytes(bytes))
    }

    async fn write_token_set(
        &self,
        name: &McpServerName,
        record: &TokenRecord,
    ) -> ServiceResult<()> {
        let value = encode_token_set(record)?;
        self.write_vault(&token_vault_key(name), &value).await
    }

    async fn delete_token_set(&self, name: &McpServerName) -> ServiceResult<()> {
        self.delete_vault(&token_vault_key(name)).await
    }

    async fn read_vault(&self, key: &str) -> ServiceResult<Option<HarnessSecret>> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let vault = Arc::clone(&catalog.vault);
        let key = key.to_owned();
        tokio::task::spawn_blocking(move || vault.get(&key))
            .await
            .map_err(|_| ServiceError::internal("MCP vault operation interrupted"))?
            .map(|value| value.map(|secret| HarnessSecret::new(secret.expose())))
            .map_err(|error| vault_error(error, "MCP vault read failed"))
    }

    async fn write_vault(&self, key: &str, value: &str) -> ServiceResult<()> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let vault = Arc::clone(&catalog.vault);
        let key = key.to_owned();
        let value = HarnessSecret::new(value);
        tokio::task::spawn_blocking(move || vault.put(&key, &value))
            .await
            .map_err(|_| ServiceError::internal("MCP vault operation interrupted"))?
            .map_err(|error| vault_error(error, "MCP vault write failed"))
    }

    /// Refuses a sign-in that could not be stored before its browser step,
    /// as Canopy's `assertCanWrite` does, and says why in the auth state.
    async fn ensure_storable(&self, name: &McpServerName) -> ServiceResult<()> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let vault = Arc::clone(&catalog.vault);
        let key = token_vault_key(name);
        let result = tokio::task::spawn_blocking(move || vault.writable(&key))
            .await
            .map_err(|_| ServiceError::internal("MCP vault operation interrupted"))?
            .map_err(|error| vault_error(error, "MCP vault write failed"));
        if let Err(error) = &result
            && is_storage_unavailable(error)
            && !self.inner.lock().tokens.contains_key(name)
        {
            self.set_state(
                name.clone(),
                signed_out(Some(SignOutReason::StorageUnavailable)),
            );
        }
        result
    }

    /// Drops a cached dynamic registration the provider no longer accepts,
    /// so the next sign-in registers a fresh client.
    async fn evict_registration(&self, issuer: &str, redirect_uri: &str) {
        if let Err(e) = self
            .delete_vault(&registration_cache_key(issuer, redirect_uri))
            .await
        {
            tracing::warn!(error = %e.message, "evicting a rejected MCP client registration failed");
        }
    }

    /// The redirect URI of a server's fixed `callback`, if it has one.
    async fn fixed_redirect(&self, name: &McpServerName) -> Option<String> {
        let catalog = self.catalog.upgrade()?;
        let entry = catalog.find(name).await.ok()??;
        let McpAuth::OAuth {
            callback: Some(callback),
            ..
        } = &entry.config.auth
        else {
            return None;
        };
        let host = match callback.host {
            CoreCallbackHost::Loopback127 => "127.0.0.1",
            CoreCallbackHost::Localhost => "localhost",
        };
        Some(format!("http://{host}:{}{}", callback.port, callback.path))
    }

    async fn delete_vault(&self, key: &str) -> ServiceResult<()> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Err(ServiceError::unavailable("MCP catalog is shutting down"));
        };
        let vault = Arc::clone(&catalog.vault);
        let key = key.to_owned();
        tokio::task::spawn_blocking(move || vault.delete(&key))
            .await
            .map_err(|_| ServiceError::internal("MCP vault operation interrupted"))?
            .map_err(|_| ServiceError::internal("MCP vault delete failed"))
    }
}

struct McpCredentialSource {
    cell: Arc<RwLock<Option<CurrentCredential>>>,
    bound_url: String,
    sign_in_id: McpSignInId,
    service: Weak<McpAuthService>,
    name: McpServerName,
}

#[async_trait]
impl CredentialSource for McpCredentialSource {
    async fn current(&self) -> Option<(Credential, u64)> {
        let cell = self.cell.read();
        let current = cell.as_ref()?;
        if current.bound_url != self.bound_url
            || current.sign_in_id != self.sign_in_id
            || current
                .expires_at
                .is_some_and(|expires| Instant::now() >= expires)
        {
            return None;
        }
        Some((
            Credential::Bearer(HarnessSecret::new(
                current
                    .authorization
                    .to_str()
                    .ok()?
                    .strip_prefix("Bearer ")?,
            )),
            current.generation,
        ))
    }

    fn current_header(&self) -> CredentialLookup {
        let cell = self.cell.read();
        let Some(current) = cell.as_ref().filter(|current| {
            current.bound_url == self.bound_url
                && current.sign_in_id == self.sign_in_id
                && current
                    .expires_at
                    .is_none_or(|expires| Instant::now() < expires)
        }) else {
            return CredentialLookup::Ready(None);
        };
        CredentialLookup::Ready(Some((
            http::header::AUTHORIZATION,
            current.authorization.clone(),
            current.generation,
        )))
    }

    fn observe_response(&self, status: u16, generation: u64) {
        if (200..300).contains(&status)
            && let Some(service) = self.service.upgrade()
        {
            let mut inner = service.inner.lock();
            if inner
                .tokens
                .get(&self.name)
                .is_some_and(|record| record.generation == generation)
            {
                inner.rejected_refreshes.remove(&self.name);
            }
        }
    }

    fn required(&self) -> bool {
        true
    }
}

fn prepared_bearer(access: &str) -> http::HeaderValue {
    let mut value = http::HeaderValue::from_str(&format!("Bearer {access}"))
        .unwrap_or_else(|_| http::HeaderValue::from_static(""));
    value.set_sensitive(true);
    // Promote Bytes' backing storage while installing, before the first request.
    let shared = value.clone();
    drop(value);
    shared
}

fn denied_sign_in_key(name: &McpServerName) -> String {
    format!("mcp_oauth_denied_sign_in/{name}")
}

fn prune_attempts(inner: &mut Inner, incoming: Option<&McpServerName>) {
    let now = Instant::now();
    inner.attempts_by_id.retain(|_, attempt| {
        attempt
            .completed_at
            .lock()
            .is_none_or(|completed| now.saturating_duration_since(completed) < RESULT_RETENTION)
    });
    loop {
        let server_full = incoming.is_some_and(|name| {
            inner
                .attempts_by_id
                .values()
                .filter(|attempt| &attempt.name == name)
                .count()
                >= MAX_ATTEMPTS_PER_SERVER
        });
        if !server_full && inner.attempts_by_id.len() < MAX_RETAINED_ATTEMPTS {
            break;
        }
        let oldest = inner
            .attempts_by_id
            .values()
            .filter(|attempt| !server_full || Some(&attempt.name) == incoming)
            .filter_map(|attempt| attempt.completed_at.lock().map(|at| (at, attempt.id)))
            .min_by_key(|(at, _)| *at)
            .map(|(_, id)| id);
        let Some(id) = oldest else {
            break;
        };
        inner.attempts_by_id.remove(&id);
    }
}

async fn maintenance_loop(service: Weak<McpAuthService>) {
    loop {
        let Some(owner) = service.upgrade() else {
            return;
        };
        tokio::select! {
            () = owner.shutdown.cancelled() => {
                let attempts: Vec<_> = owner.inner.lock().attempts_by_server.values().cloned().collect();
                for attempt in attempts { owner.settle_shutdown_attempt(&attempt).await; }
                return;
            }
            () = tokio::time::sleep(MAINTENANCE_INTERVAL) => {
                prune_attempts(&mut owner.inner.lock(), None);
                owner.retry_denials().await;
                owner.retry_unavailable_storage().await;
                owner.seal_vault_once().await;
                let pending: Vec<_> = owner.inner.lock().pending_propagation.iter().cloned().collect();
                for name in pending { owner.publish_or_warn(&name, true).await; }
            }
        }
    }
}

async fn scheduler_loop(service: Weak<McpAuthService>) {
    loop {
        let Some(owner) = service.upgrade() else {
            return;
        };
        if owner.shutdown.is_cancelled() {
            return;
        }
        let next_deadline = owner
            .scheduler
            .lock()
            .deadlines
            .first_key_value()
            .map(|(at, _)| *at);
        let notified = owner.scheduler_notify.notified();
        let shutdown = owner.shutdown.clone();
        let due = match next_deadline {
            Some(deadline) => Some(tokio::select! {
                () = shutdown.cancelled() => return,
                () = notified => continue,
                () = tokio::time::sleep_until(deadline) => owner.take_due(Instant::now()),
            }),
            None => {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = notified => continue,
                }
            }
        };
        if let Some(due) = due {
            for (name, generation) in due {
                owner.dispatch_refresh(name, generation);
            }
        }
    }
}

impl McpAuthService {
    fn take_due(&self, now: Instant) -> Vec<(McpServerName, u64)> {
        let mut scheduler = self.scheduler.lock();
        let mut due = Vec::new();
        while scheduler
            .deadlines
            .first_key_value()
            .is_some_and(|(deadline, _)| *deadline <= now)
        {
            if let Some((deadline, jobs)) = scheduler.deadlines.pop_first() {
                for (name, generation) in jobs {
                    if scheduler.by_server.get(&name) == Some(&(deadline, generation)) {
                        scheduler.by_server.remove(&name);
                        due.push((name, generation));
                    }
                }
            }
        }
        due
    }

    fn dispatch_refresh(self: &Arc<Self>, name: McpServerName, generation: u64) {
        let tracking = {
            let mut inner = self.inner.lock();
            if self.shutdown.is_cancelled() {
                return;
            }
            if inner.refresh_in_flight.insert(name.clone()) {
                Some(self.tasks.token())
            } else {
                None
            }
        };
        let Some(tracking) = tracking else {
            let current_generation = self
                .inner
                .lock()
                .tokens
                .get(&name)
                .map(|token| token.generation);
            if current_generation == Some(generation) {
                let deadline = Instant::now()
                    .checked_add(MIN_REFRESH_DELAY)
                    .unwrap_or_else(Instant::now);
                self.schedule(name, generation, deadline);
            }
            return;
        };
        let owner = Arc::clone(self);
        tokio::spawn(async move {
            let _tracking = tracking;
            owner.refresh_generation(name.clone(), generation).await;
            owner.inner.lock().refresh_in_flight.remove(&name);
        });
    }
}

async fn wait_attempt(attempt: &Arc<Attempt>) -> ServiceResult<McpSignInResult> {
    let mut result_rx = attempt.result_tx.subscribe();
    loop {
        if let Some(result) = result_rx.borrow().clone() {
            return Ok(result);
        }
        result_rx
            .changed()
            .await
            .map_err(|_| ServiceError::unavailable("MCP sign-in attempt ended"))?;
    }
}

async fn respond_with_result(responder: fleet_oauth::Responder, result: &McpSignInResult) {
    match result {
        McpSignInResult::SignedIn { .. } => {
            let _ = responder
                .respond_success("Connected", "Fleet can use this server.")
                .await;
        }
        McpSignInResult::Denied => {
            let _ = responder
                .respond_failure("Sign-in denied", "Return to Fleet to try again.")
                .await;
        }
        McpSignInResult::Expired => {
            let _ = responder
                .respond_failure("Sign-in expired", "Return to Fleet to start again.")
                .await;
        }
        _ => {
            let _ = responder
                .respond_failure("Sign-in failed", "Return to Fleet to try again.")
                .await;
        }
    }
}

async fn bind_callback(
    bind: CallbackBind,
    attempt: &Arc<Attempt>,
    shutdown: &CancellationToken,
) -> ServiceResult<CallbackServer> {
    let fixed_port = bind.port.is_some();
    let mut last_error = None;
    for _ in 0..40 {
        if shutdown.is_cancelled() || attempt.result_set.load(Ordering::Acquire) {
            return Err(ServiceError::unavailable("MCP sign-in was cancelled"));
        }
        match CallbackServer::bind(bind.clone()).await {
            Ok(server) => return Ok(server),
            Err(error) => {
                last_error = Some(error);
                if !fixed_port {
                    break;
                }
                tokio::select! {
                    () = shutdown.cancelled() => return Err(ServiceError::unavailable("MCP sign-in was cancelled")),
                    () = tokio::time::sleep(Duration::from_millis(25)) => {}
                }
            }
        }
    }
    let error = last_error.map_or("callback listener unavailable".to_owned(), |error| {
        error.to_string()
    });
    Err(ServiceError::unavailable(format!(
        "MCP OAuth callback unavailable: {error}"
    )))
}

fn is_invalid_client(error: &OAuthError) -> bool {
    matches!(
        error,
        OAuthError::Token(TokenError::Terminal(TerminalError::InvalidClient))
    )
}

fn callback_bind(callback: Option<&McpCallback>) -> CallbackBind {
    match callback {
        Some(callback) => CallbackBind {
            port: Some(callback.port),
            host: match callback.host {
                CoreCallbackHost::Loopback127 => CallbackHost::Loopback127,
                CoreCallbackHost::Localhost => CallbackHost::Localhost,
            },
            path: callback.path.clone(),
        },
        None => CallbackBind {
            port: None,
            host: CallbackHost::Loopback127,
            path: "/callback".into(),
        },
    }
}

fn configured_url(entry: &McpServerEntry) -> Option<String> {
    match &entry.config.transport {
        McpServerTransport::Http { url, .. } => Some(url.clone()),
        McpServerTransport::Stdio { .. } => None,
    }
}

fn registration_cache_key(issuer: &str, redirect_uri: &str) -> String {
    use sha2::{Digest as _, Sha256};
    let mut digest = Sha256::new();
    digest.update(issuer.as_bytes());
    digest.update([0]);
    digest.update(redirect_uri.as_bytes());
    format!(
        "mcp-oauth-registration/{}",
        data_encoding::HEXLOWER.encode(&digest.finalize())
    )
}

fn to_stored_registration(
    issuer: &str,
    redirect_uri: &str,
    registration: &ClientRegistration,
) -> StoredRegistration {
    StoredRegistration {
        issuer: issuer.to_owned(),
        redirect_uri: redirect_uri.to_owned(),
        client_id: registration.client_id.clone(),
        client_secret: registration
            .client_secret
            .as_ref()
            .map(|secret| secret.expose().to_owned()),
        token_endpoint_auth_method: registration.token_endpoint_auth_method.clone(),
    }
}

fn to_registration(stored: StoredRegistration) -> ClientRegistration {
    ClientRegistration {
        client_id: stored.client_id,
        client_secret: stored.client_secret.map(fleet_oauth::Secret::new),
        token_endpoint_auth_method: stored.token_endpoint_auth_method,
    }
}

fn token_record(
    token_set: fleet_oauth::TokenSet,
    discovery: Discovery,
    bound_url: String,
    generation: u64,
    issue_revision: u64,
    sign_in_id: McpSignInId,
    last_refresh: Option<Instant>,
) -> TokenRecord {
    let lifetime = token_set
        .expires_at
        .zip(Some(token_set.issued_at))
        .and_then(|(expires, issued)| expires.duration_since(issued).ok());
    let expires_deadline =
        lifetime.and_then(|lifetime| monotonic_deadline(Instant::now(), lifetime));
    let invalid_expiry = token_set.expires_at.is_some() && expires_deadline.is_none();
    TokenRecord {
        sign_in_id,
        access: token_set.access,
        refresh: token_set.refresh,
        registration: token_set.registration,
        discovery,
        bound_url,
        expires_at: token_set.expires_at,
        expires_deadline,
        invalid_expiry,
        recovering_at_boot: false,
        persistence_attempts: 0,
        issued_at: token_set.issued_at,
        scopes: token_set.scopes,
        generation,
        issue_revision,
        last_refresh,
    }
}

fn setup_interrupted_error(result: &McpSignInResult) -> ServiceError {
    match result {
        McpSignInResult::ServerChanged => {
            ServiceError::conflict("MCP server changed during sign-in")
        }
        McpSignInResult::Expired => ServiceError::conflict("MCP sign-in expired during setup"),
        McpSignInResult::Replaced => ServiceError::conflict("MCP sign-in was replaced"),
        McpSignInResult::Cancelled => ServiceError::conflict("MCP sign-in was cancelled"),
        _ => ServiceError::conflict("MCP sign-in ended during setup"),
    }
}

fn next_refresh_deadline(record: &TokenRecord, restored: bool) -> Option<Instant> {
    let now = Instant::now();
    let expires_at = record.expires_deadline?;
    if record.recovering_at_boot {
        return now.checked_add(MIN_REFRESH_DELAY);
    }
    if record.refresh.is_none() {
        return Some(expires_at);
    }
    let lifetime = record
        .expires_at
        .zip(Some(record.issued_at))
        .and_then(|(expires, issued)| expires.duration_since(issued).ok())?;
    if lifetime.is_zero() {
        return Some(expires_at);
    }
    let eighty_percent = lifetime.mul_f64(0.8);
    let desired = if restored {
        let remaining = expires_at.saturating_duration_since(now);
        let original_lifetime = lifetime;
        let elapsed = original_lifetime.saturating_sub(remaining);
        let until_refresh = eighty_percent.saturating_sub(elapsed);
        monotonic_deadline(now, until_refresh)?
    } else {
        expires_at.checked_sub(lifetime.saturating_sub(eighty_percent))?
    };
    let min_from_refresh = record
        .last_refresh
        .and_then(|last| last.checked_add(MIN_REFRESH_DELAY));
    let min_from_now = restored
        .then(|| monotonic_deadline(now, MIN_REFRESH_DELAY))
        .flatten();
    Some(
        desired
            .max(min_from_refresh.unwrap_or(desired))
            .max(min_from_now.unwrap_or(desired))
            .min(expires_at),
    )
}

fn encode_token_set(record: &TokenRecord) -> ServiceResult<String> {
    let expires_at_ms = record.expires_at.map(system_time_ms).transpose()?;
    let registration = to_stored_registration(record.discovery.issuer(), "", &record.registration);
    let stored = StoredTokenSet {
        sign_in_id: record.sign_in_id,
        access: record.access.expose().to_owned(),
        refresh: record
            .refresh
            .as_ref()
            .map(|token| token.expose().to_owned()),
        expires_at_ms,
        issued_at_ms: system_time_ms(record.issued_at)?,
        scopes: record.scopes.clone(),
        issue_revision: record.issue_revision,
        registration,
        discovery: record.discovery.snapshot(),
        bound_url: record.bound_url.clone(),
    };
    serde_json::to_string(&stored)
        .map_err(|_| ServiceError::internal("MCP OAuth token storage failed"))
}

fn decode_token_set(stored: StoredTokenSet) -> Result<TokenRecord, ()> {
    let discovery = Discovery::from_snapshot(stored.discovery).map_err(|_| ())?;
    if stored.bound_url.is_empty()
        || stored.access.is_empty()
        || !stored.access.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(());
    }
    let expires_at = stored.expires_at_ms.map(system_time_from_ms).transpose()?;
    let issued_at = system_time_from_ms(stored.issued_at_ms)?;
    let remaining = expires_at.map(|expires| {
        expires
            .duration_since(SystemTime::now())
            .unwrap_or(Duration::ZERO)
    });
    let expires_deadline =
        remaining.and_then(|remaining| monotonic_deadline(Instant::now(), remaining));
    let invalid_expiry = expires_at.is_some_and(|expires| expires < issued_at)
        || (expires_at.is_some() && expires_deadline.is_none());
    let registration = ClientRegistration {
        client_id: stored.registration.client_id,
        client_secret: stored
            .registration
            .client_secret
            .map(fleet_oauth::Secret::new),
        token_endpoint_auth_method: stored.registration.token_endpoint_auth_method,
    };
    Ok(TokenRecord {
        sign_in_id: stored.sign_in_id,
        access: fleet_oauth::Secret::new(stored.access),
        refresh: stored.refresh.map(fleet_oauth::Secret::new),
        registration,
        discovery,
        bound_url: stored.bound_url,
        expires_at,
        expires_deadline,
        invalid_expiry,
        recovering_at_boot: false,
        persistence_attempts: 0,
        issued_at,
        scopes: stored.scopes,
        generation: 0,
        issue_revision: stored.issue_revision,
        last_refresh: None,
    })
}

/// Prefix of the error for an unavailable OS keychain (sealed vault).
const STORAGE_UNAVAILABLE: &str =
    "fleet cannot store MCP sign-ins securely: the OS keychain is unavailable or locked";

fn vault_error(error: SecretError, what: &'static str) -> ServiceError {
    match error {
        SecretError::SecureStorage(reason) => {
            ServiceError::unavailable(format!("{STORAGE_UNAVAILABLE} ({reason})"))
        }
        _ => ServiceError::internal(what),
    }
}

fn is_storage_unavailable(error: &ServiceError) -> bool {
    error.message.starts_with(STORAGE_UNAVAILABLE)
}

fn signed_out(reason: Option<SignOutReason>) -> McpAuthState {
    McpAuthState::SignedOut { reason }
}

fn signed_in(expires_at: Option<SystemTime>, scopes: Vec<String>) -> McpAuthState {
    McpAuthState::SignedIn {
        expires_at: expires_at.map(timestamp_from_system_time),
        scopes,
    }
}

fn timestamp_from_system_time(time: SystemTime) -> Timestamp {
    Timestamp(
        i64::try_from(time.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis()))
            .unwrap_or(i64::MAX),
    )
}

fn timestamp_from_instant(deadline: Instant) -> Timestamp {
    let remaining = deadline.saturating_duration_since(Instant::now());
    Timestamp(
        Timestamp::now()
            .0
            .saturating_add(duration_millis(remaining)),
    )
}

fn monotonic_deadline(now: Instant, lifetime: Duration) -> Option<Instant> {
    now.checked_add(lifetime)
}

fn duration_millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn system_time_ms(time: SystemTime) -> ServiceResult<i64> {
    let elapsed = time
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ServiceError::internal("MCP OAuth time is invalid"))?;
    i64::try_from(elapsed.as_millis())
        .map_err(|_| ServiceError::internal("MCP OAuth time is invalid"))
}

fn system_time_from_ms(ms: i64) -> Result<SystemTime, ()> {
    let ms = u64::try_from(ms).map_err(|_| ())?;
    UNIX_EPOCH.checked_add(Duration::from_millis(ms)).ok_or(())
}

fn oauth_status(error: &OAuthError) -> Option<u16> {
    match error {
        OAuthError::HttpStatus { status } => Some(*status),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn monotonic_deadline_rejects_unrepresentable_lifetime() {
        assert!(monotonic_deadline(Instant::now(), Duration::MAX).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_timer_uses_monotonic_lifetime_and_clamps_to_expiry() {
        let issued_at = SystemTime::now();
        let expires_at = issued_at.checked_add(Duration::from_mins(1)).unwrap();
        let now = Instant::now();
        let record = TokenRecord {
            sign_in_id: McpSignInId::new(),
            access: fleet_oauth::Secret::new("access"),
            refresh: Some(fleet_oauth::Secret::new("refresh")),
            registration: ClientRegistration {
                client_id: "client".into(),
                client_secret: None,
                token_endpoint_auth_method: "none".into(),
            },
            discovery: test_discovery(),
            bound_url: "http://127.0.0.1:12345/mcp".into(),
            expires_at: Some(expires_at),
            expires_deadline: monotonic_deadline(now, Duration::from_mins(1)),
            invalid_expiry: false,
            recovering_at_boot: false,
            persistence_attempts: 0,
            issued_at,
            scopes: Vec::new(),
            generation: 1,
            issue_revision: 1,
            last_refresh: None,
        };
        let deadline = next_refresh_deadline(&record, false).unwrap();
        assert_eq!(deadline.duration_since(now), Duration::from_secs(48));
        tokio::time::advance(Duration::from_secs(47)).await;
        assert!(deadline > Instant::now());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(deadline, Instant::now());

        let almost_expired = TokenRecord {
            expires_deadline: monotonic_deadline(Instant::now(), Duration::from_secs(5)),
            ..record
        };
        assert_eq!(
            next_refresh_deadline(&almost_expired, true),
            almost_expired.expires_deadline
        );
    }

    #[tokio::test(start_paused = true)]
    async fn immediate_refresh_obeys_minimum_spacing_after_prior_refresh() {
        let service = McpAuthService::new(Weak::new(), CancellationToken::new());
        let name = McpServerName::new("spacing").unwrap();
        let last_refresh = Instant::now();
        service.inner.lock().tokens.insert(
            name.clone(),
            Arc::new(TokenRecord {
                sign_in_id: McpSignInId::new(),
                access: fleet_oauth::Secret::new("access"),
                refresh: Some(fleet_oauth::Secret::new("refresh")),
                registration: ClientRegistration {
                    client_id: "client".into(),
                    client_secret: None,
                    token_endpoint_auth_method: "none".into(),
                },
                discovery: test_discovery(),
                bound_url: "http://127.0.0.1:12345/mcp".into(),
                expires_at: None,
                expires_deadline: None,
                invalid_expiry: false,
                recovering_at_boot: false,
                persistence_attempts: 0,
                issued_at: SystemTime::now(),
                scopes: Vec::new(),
                generation: 42,
                issue_revision: 1,
                last_refresh: Some(last_refresh),
            }),
        );

        service.request_immediate_refresh(&name, 42);

        assert_eq!(
            service.scheduler.lock().by_server.get(&name),
            Some(&(last_refresh.checked_add(MIN_REFRESH_DELAY).unwrap(), 42))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stale_immediate_job_cannot_replace_new_generation_deadline() {
        let service = McpAuthService::new(Weak::new(), CancellationToken::new());
        let name = McpServerName::new("race").unwrap();
        let make_record = |generation| TokenRecord {
            sign_in_id: McpSignInId::new(),
            access: fleet_oauth::Secret::new("access"),
            refresh: None,
            registration: ClientRegistration {
                client_id: "client".into(),
                client_secret: None,
                token_endpoint_auth_method: "none".into(),
            },
            discovery: test_discovery(),
            bound_url: "http://127.0.0.1:12345/mcp".into(),
            expires_at: None,
            expires_deadline: None,
            invalid_expiry: false,
            recovering_at_boot: false,
            persistence_attempts: 0,
            issued_at: SystemTime::now(),
            scopes: Vec::new(),
            generation,
            issue_revision: 1,
            last_refresh: None,
        };
        let now = Instant::now();
        service.install_token(name.clone(), make_record(1));
        // Pause generation 1 after the callback captured its token, then let
        // a refresh install and schedule generation 2 before resuming it.
        service.install_token(name.clone(), make_record(2));
        let newer_deadline = now + Duration::from_secs(48);
        service.schedule(name.clone(), 2, newer_deadline);
        service.schedule(name.clone(), 1, now);
        assert_eq!(
            service.scheduler.lock().by_server.get(&name),
            Some(&(newer_deadline, 2)),
            "stale job replaced the new expiry/refresh job"
        );
        assert_eq!(service.take_due(now), Vec::<(McpServerName, u64)>::new());
        assert_eq!(service.take_due(newer_deadline), vec![(name.clone(), 2)]);
        // Also reject it after generation 2's job has been dispatched: the
        // installed generation is the authority even with an empty queue.
        service.schedule(name, 1, now);
        assert_eq!(service.take_due(now), Vec::<(McpServerName, u64)>::new());
    }

    #[tokio::test(start_paused = true)]
    async fn attempt_retention_has_global_server_and_age_bounds() {
        let service = McpAuthService::new(Weak::new(), CancellationToken::new());
        let now = Instant::now();
        let attempt = |name| {
            let (result_tx, _) = watch::channel(None);
            Arc::new(Attempt {
                id: McpSignInId::new(),
                name,
                revision: 1,
                bound_url: "http://127.0.0.1/mcp".into(),
                state: State::generate(),
                pkce: Pkce::generate(),
                deadline: now + ATTEMPT_LIFETIME,
                redirect_uri: Mutex::new(None),
                setup: Mutex::new(None),
                callback_cancel: Mutex::new(None),
                result_tx,
                result_set: AtomicBool::new(false),
                completed_at: Mutex::new(None),
                claimed: AtomicBool::new(false),
                committed: AtomicBool::new(false),
                callback_responder_active: AtomicBool::new(false),
            })
        };
        for index in 0..300 {
            let name = McpServerName::new(format!("retained-{index}")).unwrap();
            let mut inner = service.inner.lock();
            prune_attempts(&mut inner, Some(&name));
            let entry = attempt(name.clone());
            inner.attempts_by_id.insert(entry.id, Arc::clone(&entry));
            inner.attempts_by_server.insert(name, Arc::clone(&entry));
            drop(inner);
            service.fail_setup(&entry, signed_out(None));
        }
        assert!(
            service.inner.lock().attempts_by_id.len() <= 256,
            "burst retained more than the global result limit"
        );
        let name = McpServerName::new("one-server").unwrap();
        for _ in 0..32 {
            let mut inner = service.inner.lock();
            prune_attempts(&mut inner, Some(&name));
            let entry = attempt(name.clone());
            inner.attempts_by_id.insert(entry.id, Arc::clone(&entry));
            drop(inner);
            service.complete_attempt(&entry, McpSignInResult::Replaced);
        }
        assert!(
            service
                .inner
                .lock()
                .attempts_by_id
                .values()
                .filter(|entry| entry.name == name)
                .count()
                <= 8
        );
        tokio::time::advance(RESULT_RETENTION).await;
        prune_attempts(&mut service.inner.lock(), None);
        assert_eq!(service.inner.lock().attempts_by_id.len(), 0);
    }

    #[test]
    fn prepared_mcp_header_lookup_shares_storage_and_checks_binding() {
        let authorization = prepared_bearer("access");
        let stored_pointer = authorization.as_bytes().as_ptr();
        let id = McpSignInId::new();
        let source = McpCredentialSource {
            cell: Arc::new(RwLock::new(Some(CurrentCredential {
                authorization,
                bound_url: "http://127.0.0.1/mcp".into(),
                sign_in_id: id,
                expires_at: None,
                generation: 4,
            }))),
            bound_url: "http://127.0.0.1/mcp".into(),
            sign_in_id: id,
            service: Weak::new(),
            name: McpServerName::new("header").unwrap(),
        };
        for _ in 0..4 {
            let CredentialLookup::Ready(Some((name, header, generation))) = source.current_header()
            else {
                panic!("prepared source fell back to async allocation");
            };
            assert_eq!(name, http::header::AUTHORIZATION);
            assert_eq!(header.as_bytes(), b"Bearer access");
            assert_eq!(
                header.as_bytes().as_ptr(),
                stored_pointer,
                "lookup allocated a fresh header buffer"
            );
            assert!(header.is_sensitive());
            assert_eq!(generation, 4);
        }
        source.cell.write().as_mut().unwrap().sign_in_id = McpSignInId::new();
        assert!(matches!(
            source.current_header(),
            CredentialLookup::Ready(None)
        ));
    }

    fn test_discovery() -> Discovery {
        let origin = "http://127.0.0.1:12345";
        let resource = format!("{origin}/mcp");
        let snapshot: DiscoverySnapshot = serde_json::from_value(json!({
            "resource": resource,
            "protected_resource_metadata": {
                "resource": resource,
                "authorization_servers": [origin],
                "scopes_supported": ["mcp.read"]
            },
            "authorization_server": {
                "issuer": origin,
                "authorization_endpoint": format!("{origin}/authorize"),
                "token_endpoint": format!("{origin}/token"),
                "registration_endpoint": format!("{origin}/register"),
                "revocation_endpoint": format!("{origin}/revoke"),
                "code_challenge_methods_supported": ["S256"],
                "authorization_response_iss_parameter_supported": true,
                "token_endpoint_auth_methods_supported": ["none"],
                "scopes_supported": ["mcp.read"]
            },
            "scopes_supported": ["mcp.read"]
        }))
        .unwrap();
        Discovery::from_snapshot(snapshot).unwrap()
    }
}
