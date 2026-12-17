//! Versioned managed MCP catalog, secret resolution, and selection coordination.

use std::collections::HashMap;
use std::future::Future;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use compact_str::CompactString;
use fleet_core::Timestamp;
use fleet_core::event::{Notice, Severity};
use fleet_core::mcp_servers::{
    McpAuth, McpAuthState, McpSecretSlotId, McpServerConfig, McpServerEntry, McpServerName,
    McpServerTransport, SecretSlot,
};
use fleet_core::model::HarnessKind;
use fleet_core::{McpSignInId, SessionId};
use fleet_gateway::RouteHandle;
use fleet_harness::endpoint::Secret;
use fleet_harness::{McpServerSpec, McpTransport as SpecTransport};
use fleet_protocol::event::Catalog;
use fleet_store::{SelectionScope, Store, WriteCmd};
use parking_lot::Mutex;
use tokio::sync::Mutex as AsyncMutex;

use crate::catalog_events::CatalogEvents;
use crate::endpoints::EndpointService;
use crate::error::{ServiceError, ServiceResult};
use crate::secrets::{SecretError, SecretStore, vault::Vault};
use crate::sessions::SessionManager;

pub mod auth;
pub(crate) mod stdio;

type Locks = Arc<Mutex<HashMap<McpServerName, Weak<tokio::sync::Mutex<()>>>>>;

/// A catalog service shared by the kernel and future selection/auth services.
#[derive(Clone)]
pub struct McpServerService {
    db: Store,
    vault: Arc<dyn Vault>,
    secrets: Arc<SecretStore>,
    catalogs: CatalogEvents,
    locks: Locks,
    selection_lock: Arc<AsyncMutex<()>>,
    sessions: Arc<OnceLock<Weak<SessionManager>>>,
    auth: Arc<OnceLock<Arc<auth::McpAuthService>>>,
    #[cfg(test)]
    catalog_reads: Arc<AtomicUsize>,
    #[cfg(test)]
    vault_reads: Arc<AtomicUsize>,
    #[cfg(test)]
    ref_reads: Arc<AtomicUsize>,
}

impl std::fmt::Debug for McpServerService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpServerService")
            .field("db", &self.db)
            .field("vault", &self.vault)
            .field("secrets", &self.secrets)
            .field("catalogs", &self.catalogs)
            .field("locks", &self.locks)
            .field("selection_lock", &self.selection_lock)
            .field("sessions", &self.sessions)
            .field("auth_attached", &self.auth.get().is_some())
            .finish_non_exhaustive()
    }
}

/// Managed MCP specs and revision inputs for a session fingerprint.
#[derive(Debug, Default)]
pub struct ManagedMcpSpecs {
    pub(crate) env_names: Vec<String>,
    pub(crate) stdio: Vec<McpServerSpec>,
    /// Resolved server specs safe to hand to a harness.
    pub specs: Vec<McpServerSpec>,
    /// Catalog revisions for selected, present servers.
    pub revisions: Vec<(CompactString, u64)>,
    /// Public sign-in state for selected, present OAuth servers. Expiry,
    /// scopes, refresh failures, and token generations are deliberately not
    /// session identity.
    pub auth_states: Vec<(CompactString, McpAuthState)>,
    /// Private identities of active OAuth sign-ins, used only to fingerprint
    /// the admitted upstream session. `None` allocates nothing for selections
    /// without an active OAuth grant.
    pub auth_sign_in_ids: Option<Vec<(CompactString, McpSignInId)>>,
    /// Per-server warnings for entries that could not be injected.
    pub notices: Vec<Notice>,
    /// OAuth routes held for the lifetime of the admitted harness.
    pub route_guards: Vec<McpSessionRoute>,
}

/// A session's admitted OAuth route and the identity it was created for.
/// Shared ownership keeps the old route alive until a replacement is applied.
#[derive(Clone, Debug)]
pub struct McpSessionRoute {
    name: McpServerName,
    bound_url: String,
    sign_in_id: McpSignInId,
    revision: u64,
    handle: Arc<RouteHandle>,
}

// Lock entries disappear when their last user finishes. The registry lock
// protects both acquisition and cleanup, so one server cannot get two locks.
pub(crate) struct ServerLock {
    name: McpServerName,
    pub(crate) mutex: Arc<tokio::sync::Mutex<()>>,
    registry: Locks,
}
impl Drop for ServerLock {
    fn drop(&mut self) {
        let mut registry = self.registry.lock();
        if Arc::strong_count(&self.mutex) == 1 {
            registry.remove(&self.name);
        }
    }
}

impl McpServerService {
    /// Wires persistence, a vault backend, and catalog invalidations.
    #[must_use]
    pub fn new(db: Store, vault: Arc<dyn Vault>, catalogs: CatalogEvents) -> Self {
        Self::new_with_selection(
            db,
            vault,
            catalogs,
            Arc::new(SecretStore::new()),
            Arc::new(AsyncMutex::new(())),
        )
    }

    /// Wires the shared reference resolver and plugin-selection lock used by
    /// catalog readiness mutations and selection writes.
    #[must_use]
    pub fn new_with_selection(
        db: Store,
        vault: Arc<dyn Vault>,
        catalogs: CatalogEvents,
        secrets: Arc<SecretStore>,
        selection_lock: Arc<AsyncMutex<()>>,
    ) -> Self {
        Self {
            db,
            vault,
            secrets,
            catalogs,
            locks: Arc::default(),
            selection_lock,
            sessions: Arc::new(OnceLock::new()),
            auth: Arc::new(OnceLock::new()),
            #[cfg(test)]
            catalog_reads: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            vault_reads: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            ref_reads: Arc::default(),
        }
    }

    /// Registers a weak session-manager reference for cancellation-safe
    /// post-commit pending notifications.
    pub(crate) fn register_sessions(&self, sessions: Weak<SessionManager>) {
        let _ = self.sessions.set(sessions);
    }

    /// Attaches the daemon's OAuth service after both services have been
    /// constructed. Clones share the same once-cell.
    pub(crate) fn attach_auth(&self, auth: Arc<auth::McpAuthService>) {
        let _ = self.auth.set(auth);
    }

    /// The attached OAuth service, if kernel initialization has completed.
    #[must_use]
    pub(crate) fn auth(&self) -> Option<Arc<auth::McpAuthService>> {
        self.auth.get().cloned()
    }

    fn decorate(&self, entry: &mut McpServerEntry) {
        if let Some(auth) = self.auth() {
            auth.decorate(entry);
        } else {
            entry.auth_state = if matches!(&entry.config.auth, McpAuth::OAuth { .. }) {
                McpAuthState::SignedOut { reason: None }
            } else {
                McpAuthState::None
            };
            entry.status = entry.config.status_with_auth(&entry.auth_state);
        }
    }

    fn lock(&self, name: &McpServerName) -> ServerLock {
        let mut registry = self.locks.lock();
        let mutex = registry
            .get(name)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let mutex = Arc::new(tokio::sync::Mutex::new(()));
                registry.insert(name.clone(), Arc::downgrade(&mutex));
                mutex
            });
        ServerLock {
            name: name.clone(),
            mutex,
            registry: Arc::clone(&self.locks),
        }
    }

    /// Acquires the server's normal mutation lock for the importer migration.
    /// Callers then take the shared plugin-selection lock, matching the order
    /// used by `put` and keeping name conflicts insert-only.
    pub(crate) fn lock_for_migration(&self, name: &McpServerName) -> ServerLock {
        self.lock(name)
    }

    /// Lists public configurations only, in catalog-name order.
    pub async fn list(&self) -> ServiceResult<Vec<McpServerEntry>> {
        #[cfg(test)]
        self.catalog_reads.fetch_add(1, Ordering::Relaxed);
        let mut entries = self.db.read(fleet_store::mcp_servers::list).await?;
        for entry in &mut entries {
            self.decorate(entry);
        }
        Ok(entries)
    }

    pub(crate) async fn permitted_metadata(
        &self,
        session: SessionId,
        opened: Vec<(CompactString, u64)>,
        config: Arc<crate::DaemonConfig>,
    ) -> ServiceResult<Vec<fleet_protocol::SessionMcpServer>> {
        use fleet_core::mcp_servers::{McpServerSource, McpServerStatus};
        use fleet_protocol::{McpReadiness, SessionMcpServer};

        if opened.is_empty() || config.agent_grants.mcp_cli_read.is_empty() {
            return Ok(Vec::new());
        }
        #[cfg(test)]
        let reads = Arc::clone(&self.catalog_reads);
        self.db
            .read(move |conn| {
                let mut selected =
                    fleet_store::plugins::selection(conn, SelectionScope::Session(session))?
                        .unwrap_or_default()
                        .selection;
                selected.validate().map_err(|_| {
                    fleet_store::StoreError::Corrupt("invalid session selection".into())
                })?;
                selected.normalize();
                let mut servers = Vec::new();
                for name in selected.mcp_servers {
                    let Some((_, revision)) = opened.iter().find(|(server, _)| *server == name)
                    else {
                        continue;
                    };
                    let Some(grant) = config.agent_grants.mcp_cli_read.iter().find(|grant| {
                        grant.server.as_str() == name.as_str() && grant.revision.get() == *revision
                    }) else {
                        continue;
                    };
                    #[cfg(test)]
                    reads.fetch_add(1, Ordering::Relaxed);
                    let entry = fleet_store::mcp_servers::get(conn, &grant.server)?
                        .filter(|entry| entry.revision != 0)
                        .ok_or_else(|| {
                            fleet_store::StoreError::Corrupt("invalid managed MCP entry".into())
                        })?;
                    let McpServerTransport::Stdio { command, .. } = entry.config.transport else {
                        continue;
                    };
                    if entry.revision != *revision
                        || entry.config.source != McpServerSource::User
                        || !std::path::Path::new(&command).is_absolute()
                    {
                        continue;
                    }
                    let readiness = match entry.status {
                        McpServerStatus::Ready => McpReadiness::Configured,
                        McpServerStatus::NeedsValue { .. } => McpReadiness::NeedsValue,
                        McpServerStatus::NeedsSignIn => continue,
                    };
                    servers.push(SessionMcpServer {
                        name: entry.config.name,
                        readiness,
                    });
                }
                Ok(servers)
            })
            .await
            .map_err(|_| ServiceError::unavailable("managed MCP catalog unavailable"))
    }

    #[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
    pub(crate) fn read_counts(&self) -> (usize, usize, usize) {
        (
            self.catalog_reads.load(Ordering::Relaxed),
            self.vault_reads.load(Ordering::Relaxed),
            self.ref_reads.load(Ordering::Relaxed),
        )
    }

    /// Reads every stored value and OAuth grant once, so each is sealed now
    /// rather than at its next use, then reports how many vault files are
    /// still not sealed records: a count, never names. Client registrations
    /// and values of removed servers have no id here, so they are counted.
    pub(crate) async fn seal_vault_entries(&self) {
        let Ok(entries) = self.list().await else {
            return;
        };
        let ids: Vec<String> = entries
            .iter()
            .flat_map(|entry| {
                let name = &entry.config.name;
                let grant = matches!(entry.config.auth, McpAuth::OAuth { .. })
                    .then(|| auth::token_vault_key(name));
                entry
                    .config
                    .slots()
                    .into_iter()
                    .filter(|(_, slot)| matches!(slot, SecretSlot::Stored))
                    .map(|(id, _)| vault_key(name, &id))
                    .chain(grant)
                    .collect::<Vec<_>>()
            })
            .collect();
        let vault = Arc::clone(&self.vault);
        let unsealed = tokio::task::spawn_blocking(move || {
            for id in &ids {
                // A refusal keeps the file; its next read reports it.
                let _ = vault.get(id);
            }
            vault.unsealed_entries()
        })
        .await;
        match unsealed {
            Ok(Ok(0)) | Err(_) => {}
            Ok(Ok(files)) => tracing::warn!(
                files,
                "vault files are still not sealed; each is sealed at its next use"
            ),
            Ok(Err(error)) => tracing::warn!(%error, "counting unsealed vault files failed"),
        }
    }

    async fn find(&self, name: &McpServerName) -> ServiceResult<Option<McpServerEntry>> {
        #[cfg(test)]
        self.catalog_reads.fetch_add(1, Ordering::Relaxed);
        let name = name.clone();
        Ok(self
            .db
            .read(move |conn| fleet_store::mcp_servers::get(conn, &name))
            .await?)
    }

    /// Fetches a public entry, or `not_found`.
    pub async fn get(&self, name: &McpServerName) -> ServiceResult<McpServerEntry> {
        let mut entry = self
            .find(name)
            .await?
            .ok_or_else(|| ServiceError::not_found(format!("MCP server {name}")))?;
        self.decorate(&mut entry);
        Ok(entry)
    }

    /// Resolves selected catalog entries into harness specs and their
    /// revision inputs. An empty selection returns before reading either the
    /// catalog or the vault.
    pub async fn specs_for(&self, names: &[CompactString]) -> ServiceResult<ManagedMcpSpecs> {
        self.specs_for_inner(names, None, false, false).await
    }

    /// Resolves selected entries for one session, registering OAuth routes on
    /// the shared endpoint gateway for the harness that is opening.
    pub async fn specs_for_session(
        &self,
        names: &[CompactString],
        session: SessionId,
        endpoints: &EndpointService,
        current_routes: &[McpSessionRoute],
        harness: HarnessKind,
        opening: bool,
    ) -> ServiceResult<ManagedMcpSpecs> {
        self.specs_for_inner(
            names,
            Some((session, endpoints, current_routes)),
            harness == HarnessKind::Claude,
            opening,
        )
        .await
    }

    async fn specs_for_inner(
        &self,
        names: &[CompactString],
        route: Option<(SessionId, &EndpointService, &[McpSessionRoute])>,
        claude: bool,
        opening: bool,
    ) -> ServiceResult<ManagedMcpSpecs> {
        if names.is_empty() {
            return Ok(ManagedMcpSpecs::default());
        }
        let mut result = ManagedMcpSpecs {
            env_names: Vec::new(),
            stdio: Vec::new(),
            specs: Vec::with_capacity(names.len()),
            revisions: Vec::with_capacity(names.len()),
            auth_states: Vec::with_capacity(names.len()),
            auth_sign_in_ids: None,
            notices: Vec::with_capacity(names.len()),
            route_guards: Vec::new(),
        };
        for name in names {
            let catalog_name = name
                .as_str()
                .parse::<McpServerName>()
                .map_err(|_| ServiceError::invalid(format!("invalid MCP server name `{name}`")))?;
            let lock = self.lock(&catalog_name);
            let _guard = lock.mutex.lock().await;
            let Some(mut entry) = self.find(&catalog_name).await? else {
                result
                    .notices
                    .push(skipped_notice(name, "its catalog entry was removed"));
                continue;
            };
            self.decorate(&mut entry);
            result.revisions.push((name.clone(), entry.revision));
            result
                .auth_states
                .push((name.clone(), entry.auth_state.clone()));
            if matches!(&entry.config.auth, McpAuth::OAuth { .. })
                && let Some(sign_in_id) =
                    self.auth().and_then(|auth| auth.sign_in_id(&catalog_name))
            {
                result
                    .auth_sign_in_ids
                    .get_or_insert_with(Vec::new)
                    .push((name.clone(), sign_in_id));
            }
            if claude {
                result
                    .env_names
                    .extend(
                        entry
                            .config
                            .slots()
                            .into_iter()
                            .filter_map(|(_, slot)| match slot {
                                SecretSlot::Ref(reference) => {
                                    reference.0.strip_prefix("env:").map(str::to_owned)
                                }
                                _ => None,
                            }),
                    );
                let message = match entry.config.transport {
                    McpServerTransport::Http { .. } => {
                        "Claude sessions do not use managed HTTP MCP servers."
                    }
                    McpServerTransport::Stdio { .. } => {
                        if !opening {
                            continue;
                        }
                        if name.as_str() != fleet_harness::tools::FLEET_MCP_SERVER_NAME
                            && let Ok(spec) = self.spec_for(&entry, None, &mut Vec::new()).await
                        {
                            result.stdio.push(spec);
                            continue;
                        }
                        fleet_harness::managed_mcp::MANAGED_STDIO_UNAVAILABLE
                    }
                };
                result.notices.push(managed_skipped_notice(message.into()));
                continue;
            }
            // Keep the selected config and its derived vault reads on the
            // same side of a stored-secret target change.
            match self.spec_for(&entry, route, &mut result.route_guards).await {
                Ok(spec) => result.specs.push(spec),
                Err(SpecSkip::NeedsSignIn) => {
                    result.notices.push(needs_sign_in_notice(name));
                }
                Err(SpecSkip::Skipped(reason)) => {
                    result.notices.push(skipped_notice(name, &reason));
                }
            }
        }
        Ok(result)
    }

    async fn spec_for(
        &self,
        entry: &McpServerEntry,
        route: Option<(SessionId, &EndpointService, &[McpSessionRoute])>,
        route_guards: &mut Vec<McpSessionRoute>,
    ) -> Result<McpServerSpec, SpecSkip> {
        let name = &entry.config.name;
        let transport = match &entry.config.transport {
            McpServerTransport::Stdio { command, args, env } => {
                let mut resolved = Vec::with_capacity(env.len());
                for (key, slot) in env {
                    let id = McpSecretSlotId::Env { key: key.clone() };
                    let value = self.resolve_slot(name, &id, slot).await?;
                    resolved.push((key.clone(), value));
                }
                SpecTransport::Stdio {
                    command: command.clone(),
                    args: args.clone(),
                    env: resolved,
                }
            }
            McpServerTransport::Http { url, headers } => {
                if matches!(&entry.config.auth, McpAuth::OAuth { .. })
                    && !entry.auth_state.is_signed_in()
                {
                    return Err(SpecSkip::NeedsSignIn);
                }
                let mut resolved = Vec::with_capacity(headers.len() + 1);
                for (header, slot) in headers {
                    let id = McpSecretSlotId::Header {
                        name: header.clone(),
                    };
                    let value = self.resolve_slot(name, &id, slot).await?;
                    resolved.push((header.clone(), value));
                }
                match &entry.config.auth {
                    McpAuth::Bearer { secret } => {
                        let id = McpSecretSlotId::Bearer;
                        let value = self.resolve_slot(name, &id, secret).await?;
                        resolved.push(("Authorization".into(), format!("Bearer {value}")));
                        SpecTransport::Http {
                            url: url.clone(),
                            headers: resolved,
                        }
                    }
                    McpAuth::OAuth { .. } => {
                        let Some((session, endpoints, current_routes)) = route else {
                            return Err(SpecSkip::Skipped(
                                "it needs an active session to create its OAuth route".into(),
                            ));
                        };
                        let Some(auth) = self.auth() else {
                            return Err(SpecSkip::NeedsSignIn);
                        };
                        let Some(sign_in_id) = auth.sign_in_id(name) else {
                            return Err(SpecSkip::NeedsSignIn);
                        };
                        let existing = current_routes.iter().find(|route| {
                            route.name == *name
                                && route.bound_url == *url
                                && route.sign_in_id == sign_in_id
                                && route.revision == entry.revision
                                && route.handle.session() == session
                        });
                        let route = if let Some(existing) = existing {
                            existing.clone()
                        } else {
                            let required_message =
                                format!("fleet: sign in to {name} (fleet mcp-server login {name})");
                            let handle = endpoints
                                .register_mcp_route(
                                    session,
                                    url.clone(),
                                    auth.credential(name, url, sign_in_id),
                                    resolved,
                                    required_message,
                                    Some(auth.rejection_handler(name)),
                                )
                                .await
                                .map_err(|error| SpecSkip::Skipped(error.message))?;
                            McpSessionRoute {
                                name: name.clone(),
                                bound_url: url.clone(),
                                sign_in_id,
                                revision: entry.revision,
                                handle: Arc::new(handle),
                            }
                        };
                        let route_url = format!("{}/", route.handle.base_url());
                        let route_token = route.handle.token().to_owned();
                        route_guards.push(route);
                        SpecTransport::Http {
                            url: route_url,
                            headers: vec![(
                                "Authorization".into(),
                                format!("Bearer {route_token}"),
                            )],
                        }
                    }
                    McpAuth::None => SpecTransport::Http {
                        url: url.clone(),
                        headers: resolved,
                    },
                }
            }
        };
        Ok(McpServerSpec {
            name: name.as_str().into(),
            transport,
        })
    }

    /// A slot's value, or why the server is skipped. Stored values are
    /// sealed, so an unavailable OS keychain skips the server and says so.
    async fn resolve_slot(
        &self,
        name: &McpServerName,
        id: &McpSecretSlotId,
        slot: &SecretSlot,
    ) -> Result<String, SpecSkip> {
        #[cfg(test)]
        if matches!(slot, SecretSlot::Ref(_)) {
            self.ref_reads.fetch_add(1, Ordering::Relaxed);
        }
        let unreadable =
            || SpecSkip::Skipped(format!("it has an unreadable secret in <{}>", id.key()));
        match slot {
            SecretSlot::Unset => Err(SpecSkip::Skipped(format!(
                "it has an unfilled slot <{}>",
                id.key()
            ))),
            SecretSlot::Ref(reference) => self
                .secrets
                .resolve(reference)
                .await
                .map(|secret| secret.expose().to_owned())
                .map_err(|_| unreadable()),
            SecretSlot::Stored => {
                #[cfg(test)]
                self.vault_reads.fetch_add(1, Ordering::Relaxed);
                let vault = Arc::clone(&self.vault);
                let key = vault_key(name, id);
                match tokio::task::spawn_blocking(move || vault.get(&key)).await {
                    Ok(Ok(Some(secret))) if !secret.expose().is_empty() => {
                        Ok(secret.expose().to_owned())
                    }
                    Ok(Err(SecretError::SecureStorage(_))) => Err(SpecSkip::Skipped(format!(
                        "its stored secret in <{}> is sealed and {STORAGE_UNAVAILABLE}",
                        id.key()
                    ))),
                    _ => Err(unreadable()),
                }
            }
        }
    }

    /// Inserts (`None`) or replaces (`Some(current revision)`) a config.
    /// Stored slots must already belong to this server, and target changes
    /// clear them even when an edit writes back the old Stored markers.
    pub async fn put(
        &self,
        config: McpServerConfig,
        expected_revision: Option<u64>,
    ) -> ServiceResult<McpServerEntry> {
        if expected_revision.is_none() {
            validate_config_for_write(&config, None)?;
        } else {
            config
                .validate()
                .map_err(|e| ServiceError::invalid(e.to_string()))?;
        }
        let this = self.clone();
        // A caller disconnect cannot cancel a half-committed file/DB mutation.
        complete(async move { this.put_inner(config, expected_revision).await }).await
    }

    /// Builds the insert-only row for an atomic wrapper migration. The caller
    /// must hold `lock_for_migration` and the shared selection lock through
    /// the ensuing batch write.
    pub(crate) async fn prepare_migration_entry(
        &self,
        config: McpServerConfig,
    ) -> ServiceResult<McpServerEntry> {
        validate_config_for_write(&config, None)?;
        let name = config.name.clone();
        if self.find(&name).await?.is_some() {
            return Err(ServiceError::conflict(format!(
                "managed MCP server `{name}` already exists and was not replaced"
            )));
        }
        let key = revision_key(&name);
        let previous = self
            .db
            .read(move |conn| fleet_store::kv::get(conn, &key))
            .await?;
        let previous = previous
            .map(|bytes| {
                let bytes: [u8; 8] = bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| ServiceError::internal("MCP revision watermark is corrupt"))?;
                Ok::<_, ServiceError>(u64::from_le_bytes(bytes))
            })
            .transpose()?
            .unwrap_or(0);
        let revision = next_revision(previous)?;
        let now = Timestamp::now();
        let status = config.status();
        Ok(McpServerEntry {
            config,
            revision,
            created_at: now,
            updated_at: now,
            auth_state: McpAuthState::None,
            status,
        })
    }

    /// Publishes the managed-server change and marks migrated sessions pending
    /// after the shared plugin/server/selection transaction commits.
    pub(crate) async fn migration_committed(
        &self,
        mut entry: McpServerEntry,
        affected_sessions: &[fleet_core::SessionId],
    ) -> McpServerEntry {
        self.catalogs.announce(Catalog::McpServers);
        self.notify_sessions(affected_sessions).await;
        self.decorate(&mut entry);
        entry
    }

    async fn put_inner(
        &self,
        mut config: McpServerConfig,
        expected: Option<u64>,
    ) -> ServiceResult<McpServerEntry> {
        let lock = self.lock(&config.name);
        let _guard = lock.mutex.lock().await;
        let selection_guard = self.selection_lock.lock().await;
        let old = self.find(&config.name).await?;
        check_revision(old.as_ref(), expected)?;
        validate_config_for_write(&config, old.as_ref().map(|e| &e.config))?;
        let previous_slots: HashMap<_, _> = old
            .as_ref()
            .map(|e| {
                e.config
                    .slots()
                    .into_iter()
                    .map(|(id, s)| (id.key(), s))
                    .collect()
            })
            .unwrap_or_default();
        for (id, slot) in config.slots() {
            if matches!(slot, SecretSlot::Stored)
                && !matches!(previous_slots.get(&id.key()), Some(SecretSlot::Stored))
            {
                return Err(ServiceError::invalid(format!(
                    "MCP server {} slot {} is not stored",
                    config.name,
                    id.key()
                )));
            }
        }
        let changed_target = old
            .as_ref()
            .is_some_and(|e| target_changed(&e.config, &config));
        let oauth_removed = old.as_ref().is_some_and(|entry| {
            matches!(&entry.config.auth, McpAuth::OAuth { .. })
                && !matches!(&config.auth, McpAuth::OAuth { .. })
        });
        if changed_target {
            let ids: Vec<_> = config
                .slots()
                .into_iter()
                .filter(|(_, s)| matches!(s, SecretSlot::Stored))
                .map(|(id, _)| id)
                .collect();
            for id in ids {
                if let Some(slot) = config.slot_mut(&id) {
                    *slot = SecretSlot::Unset;
                }
            }
        }
        // Values of slots that stop being Stored (removed slots too) are
        // deleted only after the row commits.
        let mut unused = Vec::new();
        if let Some(old) = &old {
            let kept: HashMap<_, _> = config
                .slots()
                .into_iter()
                .map(|(id, s)| (id.key(), s))
                .collect();
            let ids = old
                .config
                .slots()
                .into_iter()
                .filter(|(id, _)| {
                    changed_target || !matches!(kept.get(&id.key()), Some(SecretSlot::Stored))
                })
                .map(|(id, _)| vault_key(&config.name, &id));
            unused.extend(ids);
        }
        let revision = if let Some(entry) = &old {
            next_revision(entry.revision)?
        } else {
            let key = revision_key(&config.name);
            let previous = self
                .db
                .read(move |conn| fleet_store::kv::get(conn, &key))
                .await?;
            let previous = previous
                .map(|bytes| {
                    let bytes: [u8; 8] = bytes
                        .as_slice()
                        .try_into()
                        .map_err(|_| ServiceError::internal("MCP revision watermark is corrupt"))?;
                    Ok::<_, ServiceError>(u64::from_le_bytes(bytes))
                })
                .transpose()?
                .unwrap_or(0);
            next_revision(previous)?
        };
        let now = Timestamp::now();
        let status = config.status();
        let entry = McpServerEntry {
            config,
            revision,
            created_at: old.as_ref().map_or(now, |e| e.created_at),
            updated_at: now,
            auth_state: McpAuthState::None,
            status,
        };
        let (updates, affected_sessions, _) = self
            .selection_updates_locked(&entry.config.name, false)
            .await?;
        let mut writes = Vec::with_capacity(updates.len() + 2);
        writes.push(WriteCmd::PutMcpServer {
            entry: entry.clone(),
            expected_revision: expected,
        });
        if (changed_target || oauth_removed)
            && let Some(old) = &old
        {
            writes.push(WriteCmd::PutKv {
                key: oauth_invalidated_revision_key(&old.config.name),
                value: old.revision.to_le_bytes().to_vec(),
            });
        }
        writes.extend(updates);
        let outcome = self.db.write(WriteCmd::Batch(writes)).await?;
        if outcome.rows == 0 {
            return Err(ServiceError::conflict("MCP server revision changed"));
        }
        self.catalogs.announce(Catalog::McpServers);
        drop(selection_guard);
        let invalidation = if changed_target || oauth_removed {
            if let Some(auth) = self.auth() {
                auth.invalidate(&entry.config.name).await
            } else {
                Ok(())
            }
        } else {
            Ok(())
        };
        self.notify_sessions(&affected_sessions).await;
        self.delete_values_after_commit(unused).await;
        invalidation?;
        let mut entry = entry;
        self.decorate(&mut entry);
        Ok(entry)
    }

    /// Removes a config and all its vault entries under the server's lock.
    pub async fn remove(&self, name: McpServerName) -> ServiceResult<()> {
        let this = self.clone();
        complete(async move {
            let lock = this.lock(&name);
            let _guard = lock.mutex.lock().await;
            let selection_guard = this.selection_lock.lock().await;
            let entry = this
                .find(&name)
                .await?
                .ok_or_else(|| ServiceError::not_found(format!("MCP server {name}")))?;
            let unused = entry
                .config
                .slots()
                .into_iter()
                .map(|(id, _)| vault_key(&name, &id))
                .collect();
            let (updates, affected_sessions, projects) =
                this.selection_updates_locked(&name, true).await?;
            // Preserve only a revision watermark, never config or values. A
            // recreated name must reject credential writes from its old life,
            // including after a daemon restart. The same batch scrubs project
            // and session selections, so the name cannot become enabled again
            // merely by re-adding it.
            let mut writes = Vec::with_capacity(updates.len() + 3);
            writes.push(WriteCmd::PutKv {
                key: revision_key(&name),
                value: entry.revision.to_le_bytes().to_vec(),
            });
            writes.push(WriteCmd::PutKv {
                key: oauth_invalidated_revision_key(&name),
                value: entry.revision.to_le_bytes().to_vec(),
            });
            let removed_name = name.clone();
            writes.push(WriteCmd::DeleteMcpServer(name));
            writes.extend(updates);
            this.db.write(WriteCmd::Batch(writes)).await?;
            this.catalogs.announce(Catalog::McpServers);
            for project in projects {
                this.catalogs.announce(Catalog::ProjectPlugins { project });
            }
            drop(selection_guard);
            let invalidation = if let Some(auth) = this.auth() {
                auth.invalidate(&removed_name).await
            } else {
                Ok(())
            };
            this.notify_sessions(&affected_sessions).await;
            this.delete_values_after_commit(unused).await;
            invalidation?;
            Ok(())
        })
        .await
    }

    /// Stores a credential once, returning only the public Stored marker.
    pub async fn set_secret(
        &self,
        name: McpServerName,
        slot: McpSecretSlotId,
        value: Secret,
        expected_revision: u64,
    ) -> ServiceResult<McpServerEntry> {
        if value.expose().is_empty() || value.expose().len() > 16 * 1024 {
            return Err(ServiceError::invalid(
                "MCP secret must contain 1 to 16384 bytes",
            ));
        }
        let this = self.clone();
        complete(async move {
            let lock = this.lock(&name);
            let _guard = lock.mutex.lock().await;
            let selection_guard = this.selection_lock.lock().await;
            let mut entry = this
                .find(&name)
                .await?
                .ok_or_else(|| ServiceError::not_found(format!("MCP server {name}")))?;
            check_revision(Some(&entry), Some(expected_revision))?;
            let revision = next_revision(entry.revision)?;
            let previous_config = entry.config.clone();
            let target = entry
                .config
                .slot_mut(&slot)
                .ok_or_else(|| missing_slot(&name, &slot))?;
            *target = SecretSlot::Stored;
            entry
                .config
                .validate_for_update(&previous_config)
                .map_err(|error| ServiceError::invalid(error.to_string()))?;
            let key = vault_key(&name, &slot);
            let (updates, affected_sessions, _) =
                this.selection_updates_locked(&name, false).await?;
            let vault = Arc::clone(&this.vault);
            // The revision and slot checks run before any vault read or write.
            let (key, previous) = blocking(move || {
                // A sealed value that no longer opens has nothing to restore,
                // and setting it again is how it is repaired.
                let previous = match vault.get(&key) {
                    Err(SecretError::Invalid(_)) => None,
                    previous => previous?,
                };
                vault.put(&key, &value)?;
                Ok((key, previous))
            })
            .await?;
            entry.revision = revision;
            entry.updated_at = Timestamp::now();
            entry.status = entry.config.status();
            let mut writes = Vec::with_capacity(updates.len() + 1);
            writes.push(WriteCmd::PutMcpServer {
                entry: entry.clone(),
                expected_revision: Some(expected_revision),
            });
            writes.extend(updates);
            let result = this.db.write(WriteCmd::Batch(writes)).await;
            if result.as_ref().is_err() || result.as_ref().is_ok_and(|outcome| outcome.rows == 0) {
                let vault = Arc::clone(&this.vault);
                blocking(move || match previous {
                    Some(value) => vault.put(&key, &value),
                    None => vault.delete(&key),
                })
                .await?;
                result?;
                return Err(ServiceError::conflict("MCP server revision changed"));
            }
            this.catalogs.announce(Catalog::McpServers);
            drop(selection_guard);
            this.notify_sessions(&affected_sessions).await;
            this.decorate(&mut entry);
            Ok(entry)
        })
        .await
    }

    /// Clears a slot and its stored credential, with optimistic concurrency.
    pub async fn clear_secret(
        &self,
        name: McpServerName,
        slot: McpSecretSlotId,
        expected_revision: u64,
    ) -> ServiceResult<McpServerEntry> {
        let this = self.clone();
        complete(async move {
            let lock = this.lock(&name);
            let _guard = lock.mutex.lock().await;
            let selection_guard = this.selection_lock.lock().await;
            let mut entry = this
                .find(&name)
                .await?
                .ok_or_else(|| ServiceError::not_found(format!("MCP server {name}")))?;
            check_revision(Some(&entry), Some(expected_revision))?;
            let revision = next_revision(entry.revision)?;
            *entry
                .config
                .slot_mut(&slot)
                .ok_or_else(|| missing_slot(&name, &slot))? = SecretSlot::Unset;
            entry.revision = revision;
            entry.updated_at = Timestamp::now();
            entry.status = entry.config.status();
            // Commit the row and selection generations first: a failed write
            // must leave a Stored slot with its value. A failed delete only
            // leaves an orphan file.
            let (updates, affected_sessions, _) =
                this.selection_updates_locked(&name, false).await?;
            let mut writes = Vec::with_capacity(updates.len() + 1);
            writes.push(WriteCmd::PutMcpServer {
                entry: entry.clone(),
                expected_revision: Some(expected_revision),
            });
            writes.extend(updates);
            let outcome = this.db.write(WriteCmd::Batch(writes)).await?;
            if outcome.rows == 0 {
                return Err(ServiceError::conflict("MCP server revision changed"));
            }
            this.catalogs.announce(Catalog::McpServers);
            drop(selection_guard);
            this.notify_sessions(&affected_sessions).await;
            this.delete_values_after_commit(vec![vault_key(&name, &slot)])
                .await;
            this.decorate(&mut entry);
            Ok(entry)
        })
        .await
    }

    /// Deletes values whose slots a committed write already stopped using.
    /// A failure leaves an unreferenced file (logged), never a Stored slot
    /// without its value.
    async fn delete_values_after_commit(&self, keys: Vec<String>) {
        if let Err(e) = self.delete_values(keys).await {
            tracing::warn!(error = %e.message, "deleting unused MCP vault values failed");
        }
    }

    async fn delete_values(&self, keys: Vec<String>) -> ServiceResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let vault = Arc::clone(&self.vault);
        blocking(move || {
            for key in keys {
                vault.delete(&key)?;
            }
            Ok(())
        })
        .await
    }

    async fn selection_updates_locked(
        &self,
        name: &McpServerName,
        scrub: bool,
    ) -> ServiceResult<(
        Vec<WriteCmd>,
        Vec<fleet_core::SessionId>,
        Vec<fleet_core::ProjectId>,
    )> {
        let rows = self.db.read(fleet_store::plugins::selections).await?;
        let mut writes = Vec::with_capacity(rows.len());
        let mut sessions = Vec::with_capacity(rows.len());
        let mut projects = Vec::with_capacity(rows.len());
        for (scope, id, mut record) in rows {
            if !record
                .selection
                .mcp_servers
                .iter()
                .any(|server| server.as_str() == name.as_str())
            {
                continue;
            }
            if !scrub && scope != "session" {
                continue;
            }
            if scrub {
                record
                    .selection
                    .mcp_servers
                    .retain(|server| server.as_str() != name.as_str());
            }
            record.generation = record
                .generation
                .checked_add(1)
                .ok_or_else(|| ServiceError::conflict("plugin selection generation exhausted"))?;
            let uuid = uuid::Uuid::from_bytes(id);
            let scope = match scope.as_str() {
                "session" => {
                    let session = fleet_core::SessionId::from_uuid(uuid);
                    if let Some(manager) = self.sessions.get().and_then(Weak::upgrade) {
                        manager.invalidate_mcp_list(session);
                    }
                    sessions.push(session);
                    SelectionScope::Session(session)
                }
                "project" if scrub => {
                    projects.push(fleet_core::ProjectId::from_uuid(uuid));
                    SelectionScope::Project(fleet_core::ProjectId::from_uuid(uuid))
                }
                _ => continue,
            };
            writes.push(WriteCmd::PutPluginSelection { scope, record });
        }
        Ok((writes, sessions, projects))
    }

    async fn notify_sessions(&self, sessions: &[fleet_core::SessionId]) {
        if sessions.is_empty() {
            return;
        }
        if let Some(manager) = self.sessions.get().and_then(Weak::upgrade) {
            manager.plugins_catalog_changed(sessions.to_vec()).await;
        }
    }
}

fn next_revision(revision: u64) -> ServiceResult<u64> {
    revision
        .checked_add(1)
        .filter(|&r| r <= i64::MAX.cast_unsigned())
        .ok_or_else(|| ServiceError::conflict("MCP server revision exhausted"))
}
fn validate_config_for_write(
    config: &McpServerConfig,
    previous: Option<&McpServerConfig>,
) -> ServiceResult<()> {
    let checked = match previous {
        Some(old) => config.validate_for_update(old),
        None => config.validate_for_write(),
    };
    checked.map_err(|e| ServiceError::invalid(e.to_string()))?;
    // An OAuth server is reached through a gateway MCP route: refuse a URL
    // the route cannot carry now, not after sign-in reports it ready.
    if let (McpServerTransport::Http { url, .. }, McpAuth::OAuth { .. }) =
        (&config.transport, &config.auth)
    {
        fleet_gateway::validate_mcp_upstream(url).map_err(|e| {
            ServiceError::invalid(format!("fleet's auth route cannot reach this URL: {e}"))
        })?;
    }
    Ok(())
}
fn skipped_notice(name: &str, reason: &str) -> Notice {
    managed_skipped_notice(format!("MCP server `{name}` was skipped because {reason}"))
}

fn managed_skipped_notice(message: String) -> Notice {
    Notice {
        severity: Severity::Warning,
        code: "mcp_server_skipped".into(),
        message,
        limit: None,
        compaction: None,
    }
}
fn needs_sign_in_notice(name: &str) -> Notice {
    Notice {
        severity: Severity::Warning,
        code: "mcp_server_needs_sign_in".into(),
        message: format!("MCP server `{name}` needs sign-in; run `fleet mcp-server login {name}`"),
        limit: None,
        compaction: None,
    }
}
enum SpecSkip {
    NeedsSignIn,
    Skipped(String),
}
fn check_revision(old: Option<&McpServerEntry>, expected: Option<u64>) -> ServiceResult<()> {
    if old.map(|e| e.revision) == expected {
        Ok(())
    } else {
        Err(ServiceError::conflict("MCP server revision changed"))
    }
}
fn missing_slot(name: &McpServerName, slot: &McpSecretSlotId) -> ServiceError {
    ServiceError::invalid(format!("MCP server {name} has no slot {}", slot.key()))
}
fn revision_key(name: &McpServerName) -> String {
    format!("mcp_server_revision/{name}")
}
/// Durable OAuth-token invalidation cutoff, written atomically with catalog
/// target changes/removals so a failed vault deletion cannot restore an old
/// grant after restart or a later same-name re-add.
pub(crate) fn oauth_invalidated_revision_key(name: &McpServerName) -> String {
    format!("mcp_oauth_invalidated_revision/{name}")
}
/// Sealed only; the vault moves a value an older daemon kept under `mcp/`.
fn vault_key(name: &McpServerName, slot: &McpSecretSlotId) -> String {
    format!("mcp-value/{name}/{}", slot.key())
}
fn target_changed(old: &McpServerConfig, new: &McpServerConfig) -> bool {
    match (&old.transport, &new.transport) {
        // Any textual change counts: a spurious clear is harmless, a missed one
        // would send a stored value to another target.
        (McpServerTransport::Http { url: a, .. }, McpServerTransport::Http { url: b, .. }) => {
            a != b
        }
        (
            McpServerTransport::Stdio {
                command: a,
                args: aa,
                ..
            },
            McpServerTransport::Stdio {
                command: b,
                args: ba,
                ..
            },
        ) => a != b || aa != ba,
        _ => true,
    }
}
/// How a refused seal reads: the README's "Secure storage and the OS keychain".
const STORAGE_UNAVAILABLE: &str = "the OS keychain is unavailable or locked";

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, SecretError> + Send + 'static,
) -> ServiceResult<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| ServiceError::internal("MCP vault operation interrupted"))?
        .map_err(|error| match error {
            SecretError::SecureStorage(reason) => ServiceError::unavailable(format!(
                "fleet stores MCP secrets sealed, and {STORAGE_UNAVAILABLE} ({reason}); \
                 use an `env:` or `file:` reference instead"
            )),
            _ => ServiceError::internal("MCP vault operation failed"),
        })
}
async fn complete<T: Send + 'static>(
    work: impl Future<Output = ServiceResult<T>> + Send + 'static,
) -> ServiceResult<T> {
    tokio::spawn(work)
        .await
        .map_err(|_| ServiceError::internal("MCP catalog operation interrupted"))?
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::bus::{BusConfig, EventBus};
    use fleet_protocol::event::Epoch;
    use fleet_store::StoreConfig;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn empty_selection_skips_catalog_and_vault_reads() {
        let dir = tempfile::tempdir().unwrap();
        let db = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let vault =
            Arc::new(crate::secrets::vault::FileVault::open(dir.path().join("secrets")).unwrap());
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let catalogs = CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO);
        let service = McpServerService::new(db, vault, catalogs);

        let specs = service.specs_for(&[]).await.unwrap();

        assert_eq!(specs.specs.len(), 0);
        assert_eq!(specs.revisions.len(), 0);
        assert_eq!(specs.notices.len(), 0);
        assert_eq!(service.catalog_reads.load(Ordering::Relaxed), 0);
        assert_eq!(service.vault_reads.load(Ordering::Relaxed), 0);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stored_non_host_file_reference_lists_allows_other_slot_rotation_and_refuses_read() {
        use fleet_core::endpoint::SecretRef;
        use fleet_core::mcp_servers::{McpAuth, McpServerSource, McpServerTransport, SecretSlot};

        let dir = tempfile::tempdir().unwrap();
        let db = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let vault =
            Arc::new(crate::secrets::vault::FileVault::open(dir.path().join("secrets")).unwrap());
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let catalogs = CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO);
        let service = McpServerService::new(db.clone(), vault, catalogs);

        let name: McpServerName = "srv-stored".parse().unwrap();
        let initial = McpServerConfig {
            name: name.clone(),
            description: None,
            transport: McpServerTransport::Stdio {
                command: "npx".into(),
                args: vec![],
                env: vec![
                    (
                        "OLD_REF".into(),
                        SecretSlot::Ref(SecretRef("file:~/../shared/token".into())),
                    ),
                    ("ROTATE".into(), SecretSlot::Unset),
                ],
            },
            auth: McpAuth::None,
            source: McpServerSource::User,
        };
        let now = Timestamp::now();
        let entry = McpServerEntry {
            config: initial.clone(),
            revision: 1,
            created_at: now,
            updated_at: now,
            status: initial.status(),
            auth_state: McpAuthState::None,
        };
        db.write(WriteCmd::PutMcpServer {
            entry,
            expected_revision: None,
        })
        .await
        .unwrap();

        let listed = service.list().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].config.name, name);

        let rotated = service
            .set_secret(
                name.clone(),
                McpSecretSlotId::Env {
                    key: "ROTATE".into(),
                },
                Secret::new("fresh-token"),
                1,
            )
            .await
            .unwrap();
        assert_eq!(rotated.revision, 2);

        let mut edited = rotated.config.clone();
        edited.description = Some("updated".into());
        let updated = service.put(edited, Some(2)).await.unwrap();
        assert_eq!(updated.revision, 3);

        let mut bad_new = updated.config.clone();
        if let McpServerTransport::Stdio { env, .. } = &mut bad_new.transport {
            env.push((
                "NEW_BAD".into(),
                SecretSlot::Ref(SecretRef("file:/etc/tok".into())),
            ));
        }
        assert!(service.put(bad_new, Some(3)).await.is_err());

        let store = crate::secrets::SecretStore::with_ttl(Duration::ZERO);
        assert!(
            store
                .resolve(&SecretRef("file:~/../shared/token".into()))
                .await
                .is_err()
        );
    }
}
