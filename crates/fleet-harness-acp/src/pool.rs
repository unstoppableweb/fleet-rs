//! The agent process pool.
//!
//! Connections are keyed by everything that makes two sessions unable to
//! share a process: agent id, version, command line, the permission mode the
//! session opens in, and the shared launch environment (daemon env,
//! static agent env, endpoint routing and per-session edits; hashed because it
//! can hold credentials). Dedicated slots never reuse a process.
//!
//! The mode is in the key because the daemon holds an agent process to the
//! lowest autonomy of every session it has served (ARCHITECTURE section 4,
//! "Reach"): a `plan` session sharing a process would lower every
//! `full_access` neighbour. Each connection keeps that sticky *floor* too. A
//! session lowered below the key's mode lowers it, and the connection then
//! *drains*: it takes no new sessions (new ones and resumes go to a fresh
//! process) and is shut down as soon as its last session leaves. A session
//! may not be raised above its connection's floor in place ([`Slot::floor`]);
//! it reopens on a process for its new mode.
//!
//! Each connection hosts up to `max_sessions_per_process` sessions; further
//! sessions spill to a new process. A connection that has held no session for
//! `idle_ttl` is shut down; the timer is event-driven (armed when the last
//! session leaves), so an idle pool costs nothing.
//!
//! A connection is inserted into the pool as soon as its process is spawned,
//! before `initialize` completes. Concurrent `open`s therefore pile onto the
//! starting process rather than each spawning their own.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::model::PermissionMode;
use fleet_core::session_credential::SessionCredential;
use fleet_harness::endpoint::GatewayEnvBinding;
use fleet_harness::spi::{OpenCheck, check_admission};
use fleet_harness::{EventSink, HarnessError, ModelChoiceFence};
use fleet_proc::{ShutdownLadder, Supervisor};
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::agents::AcpAgentConfig;
use crate::connection::{ConnParams, Connection, OnDead};
use crate::driver::OpenStep;
use crate::env::{CanonicalEnvEdits, InheritedEnv};
use crate::session::CONFIRM_BUDGET;

const MAX_POOLED_CHILDREN_PER_KEY: usize = 16;
const WAIT_FOR_REAP: &str = "ACP process reap is pending; retry after confirmed process exit";
const POOL_FULL: &str = "ACP process pool is full; retry after a session releases its lease";

/// Placement and admission identity. Reuse also requires the same removal generation.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct PoolKey {
    agent: CompactString,
    mode: PermissionMode,
    version: String,
    command: PathBuf,
    args: Vec<String>,
    env_sig: [u8; 32],
    pub(crate) dedicated: bool,
    pub(crate) routed: bool,
    /// The plugin folder the sessions send, for an agent that reads plugins
    /// from a workspace folder (`agy`): its processes serve one folder only.
    plugins: Option<[u8; 32]>,
}

impl PoolKey {
    /// Builds the key for `agent` sessions opened in `mode`, launched with
    /// the inherited daemon variables `inherited` and the environment edits
    /// `env`.
    #[cfg(test)]
    pub(crate) fn new(
        agent: &AcpAgentConfig,
        mode: PermissionMode,
        env: &[(String, Option<String>)],
        inherited: &InheritedEnv,
    ) -> Self {
        let canonical = CanonicalEnvEdits::from_edits(&agent.env, env);
        Self::from_canonical(agent, mode, &canonical, inherited)
    }

    /// Builds the key from already canonicalized environment edits.
    pub(crate) fn from_canonical(
        agent: &AcpAgentConfig,
        mode: PermissionMode,
        env: &CanonicalEnvEdits,
        inherited: &InheritedEnv,
    ) -> Self {
        let mut hasher = Sha256::new();
        inherited.hash_into(&mut hasher);
        env.hash_into(&mut hasher);
        Self {
            agent: agent.id.clone(),
            mode,
            version: agent.version.clone(),
            command: agent.command.clone(),
            args: agent.args.clone(),
            env_sig: hasher.finalize().into(),
            dedicated: false,
            routed: false,
            plugins: None,
        }
    }

    /// Keys processes by the plugin folder the session will actually send
    /// (its path, device and inode); no folder sent, no part.
    #[must_use]
    pub(crate) fn with_plugins(mut self, folder: Option<&(PathBuf, (u64, u64))>) -> Self {
        if let Some((path, (dev, ino))) = folder {
            let mut hasher = Sha256::new();
            hasher.update(path.as_os_str().as_encoded_bytes());
            hasher.update([0]);
            hasher.update(dev.to_be_bytes());
            hasher.update(ino.to_be_bytes());
            self.plugins = Some(hasher.finalize().into());
        }
        self
    }

    /// The mode every session on these processes opens in.
    pub(crate) fn mode(&self) -> PermissionMode {
        self.mode
    }
}

impl fmt::Debug for PoolKey {
    /// Never prints the environment, only that it was hashed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolKey")
            .field("agent", &self.agent)
            .field("mode", &self.mode)
            .field("version", &self.version)
            .field(
                "env_sig",
                &format_args!("{:02x}{:02x}..", self.env_sig[0], self.env_sig[1]),
            )
            .finish_non_exhaustive()
    }
}

/// Pool tuning.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PoolConfig {
    pub(crate) idle_ttl: Duration,
    pub(crate) init_timeout: Duration,
    pub(crate) stall_timeout: Duration,
    pub(crate) ladder: ShutdownLadder,
}

pub(crate) struct PoolInner {
    #[cfg(test)]
    before_spawn: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    gateway_env: GatewayEnvBinding,
    state: Mutex<PoolState>,
    owners: Mutex<NativeOwners>,
    next_id: AtomicU64,
    closed: AtomicBool,
    reaped: Notify,
    supervisor: Supervisor,
    config: PoolConfig,
}

#[derive(Default)]
struct PoolState {
    shutdown_cutoff: Arc<Mutex<Option<Instant>>>,
    agents: HashMap<CompactString, HashMap<PoolKey, PlacementBucket>>,
}

#[derive(Default)]
struct PlacementBucket {
    conns: Vec<Arc<Connection>>,
    retained_idle: HashSet<u64>,
}

impl PoolState {
    fn bucket_mut(&mut self, key: &PoolKey) -> Option<&mut PlacementBucket> {
        self.agents.get_mut(&key.agent)?.get_mut(key)
    }

    fn insert(&mut self, conn: Arc<Connection>) {
        let _ = conn.pool_cutoff.set(Arc::clone(&self.shutdown_cutoff));
        self.agents
            .entry(conn.key.agent.clone())
            .or_default()
            .entry(conn.key.clone())
            .or_default()
            .conns
            .push(conn);
    }

    fn connections(&self) -> impl Iterator<Item = &Arc<Connection>> {
        self.agents
            .values()
            .flat_map(HashMap::values)
            .flat_map(|bucket| &bucket.conns)
    }
}

#[derive(Default)]
struct NativeOwners {
    by_adapter: HashMap<CompactString, HashMap<Arc<str>, NativeConversation>>,
    by_connection: HashMap<u64, HashSet<Arc<str>>>,
}

#[derive(Default)]
struct NativeConversation {
    owner: Option<NativeOwner>,
    prior: HashMap<u64, Weak<Connection>>,
}

struct NativeOwner {
    connection: Weak<Connection>,
    id: u64,
    pending_reap: bool,
}

impl NativeOwners {
    fn conversation(&self, agent: &CompactString, native: &str) -> Option<&NativeConversation> {
        self.by_adapter.get(agent)?.get(native)
    }

    fn get(&self, agent: &CompactString, native: &str) -> Option<&NativeOwner> {
        self.conversation(agent, native)?.owner.as_ref()
    }

    fn insert(&mut self, conn: &Arc<Connection>, native: &Arc<str>) {
        let conversation = self
            .by_adapter
            .entry(conn.key.agent.clone())
            .or_default()
            .entry(Arc::clone(native))
            .or_default();
        conversation.owner = Some(NativeOwner {
            connection: Arc::downgrade(conn),
            id: conn.id,
            pending_reap: false,
        });
        self.by_connection
            .entry(conn.id)
            .or_default()
            .insert(Arc::clone(native));
    }

    fn release(&mut self, agent: &CompactString, native: &str, connection: u64, bound: bool) {
        let Some(ids) = self.by_adapter.get_mut(agent) else {
            return;
        };
        let Some(conversation) = ids.get_mut(native) else {
            return;
        };
        let detached = conversation.owner.take_if(|owner| owner.id == connection);
        if bound && let Some(owner) = detached {
            conversation.prior.insert(connection, owner.connection);
            return;
        }
        conversation.prior.remove(&connection);
        if conversation.owner.is_none() && conversation.prior.is_empty() {
            ids.remove(native);
        }
        if ids.is_empty() {
            self.by_adapter.remove(agent);
        }
        if let Some(ids) = self.by_connection.get_mut(&connection) {
            ids.remove(native);
            if ids.is_empty() {
                self.by_connection.remove(&connection);
            }
        }
    }

    fn reaped(&mut self, agent: &CompactString, connection: u64) {
        for native in self.by_connection.remove(&connection).into_iter().flatten() {
            self.release(agent, &native, connection, false);
        }
    }
}

pub(crate) struct NativeClaim {
    pool: Weak<PoolInner>,
    adapter: CompactString,
    native: Arc<str>,
    connection: u64,
    restore_unconfirmed: AtomicBool,
    bound: AtomicBool,
}

impl NativeClaim {
    fn reserve(pool: &Arc<PoolInner>, conn: &Arc<Connection>, native: &str) -> Arc<Self> {
        let native = Arc::<str>::from(native);
        pool.owners.lock().insert(conn, &native);
        Arc::new(Self {
            pool: Arc::downgrade(pool),
            adapter: conn.key.agent.clone(),
            native,
            connection: conn.id,
            restore_unconfirmed: AtomicBool::new(false),
            bound: AtomicBool::new(false),
        })
    }

    pub(crate) fn mark_bound(&self) {
        self.bound.store(true, Ordering::Release);
    }

    pub(crate) fn begin_restore(&self) {
        self.restore_unconfirmed.store(true, Ordering::Release);
    }
}

impl Drop for NativeClaim {
    fn drop(&mut self) {
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        let mut owners = pool.owners.lock();
        if self.restore_unconfirmed.load(Ordering::Acquire) {
            if let Some(owner) = owners
                .by_adapter
                .get_mut(&self.adapter)
                .and_then(|ids| ids.get_mut(&self.native))
                .and_then(|conversation| conversation.owner.as_mut())
                .filter(|owner| owner.id == self.connection)
            {
                owner.pending_reap = true;
                if let Some(conn) = owner.connection.upgrade() {
                    conn.retire();
                }
            }
        } else {
            owners.release(
                &self.adapter,
                &self.native,
                self.connection,
                self.bound.load(Ordering::Acquire),
            );
        }
    }
}

/// Shared handle to the pool.
#[derive(Clone)]
pub(crate) struct Pool {
    inner: Arc<PoolInner>,
}

pub(crate) struct Placement<'a> {
    pub(crate) agent: &'a Arc<AcpAgentConfig>,
    pub(crate) routed: bool,
    pub(crate) mode: PermissionMode,
    pub(crate) env: Vec<(String, Option<String>)>,
    pub(crate) inherited: InheritedEnv,
    pub(crate) plugins: Option<&'a (PathBuf, (u64, u64))>,
    pub(crate) native: Option<&'a str>,
    pub(crate) deadline: Instant,
    pub(crate) model_choice: Option<&'a EventSink>,
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("processes", &self.process_count())
            .finish_non_exhaustive()
    }
}

/// A reserved session slot on a connection; releasing it may arm idle
/// shutdown.
pub(crate) struct Slot {
    conn: Arc<Connection>,
    pool: Weak<PoolInner>,
    native: Option<Arc<NativeClaim>>,
}

impl Slot {
    #[cfg(test)]
    pub(crate) fn in_memory(conn: Arc<Connection>) -> Self {
        conn.reserve_unchecked();
        Self {
            conn,
            pool: Weak::new(),
            native: None,
        }
    }

    fn placed(pool: &Arc<PoolInner>, conn: Arc<Connection>, native: Option<&str>) -> Self {
        let native = native.map(|native| NativeClaim::reserve(pool, &conn, native));
        Self {
            conn,
            pool: Arc::downgrade(pool),
            native,
        }
    }

    pub(crate) fn register_native<T>(
        &self,
        native: &str,
        register: impl FnOnce(Option<Arc<NativeClaim>>) -> Result<T, HarnessError>,
    ) -> Result<T, HarnessError> {
        let pool = self.pool.upgrade();
        let _placements = pool.as_ref().map(|pool| pool.state.lock());
        let unavailable = self.native.is_none()
            && pool
                .as_ref()
                .is_some_and(|pool| pool.blocks_registration(&self.conn.key.agent, native));
        self.conn
            .while_alive(|| {
                let claim = if let Some(claim) = &self.native {
                    if claim.native.as_ref() != native {
                        return Err(HarnessError::Closed);
                    }
                    Some(Arc::clone(claim))
                } else if let Some(pool) = &pool {
                    if unavailable || self.conn.permission_claims.has_bound(native) {
                        self.conn.exclude_fresh_placement();
                        return Err(HarnessError::Busy);
                    }
                    Some(NativeClaim::reserve(pool, &self.conn, native))
                } else {
                    None
                };
                register(claim)
            })
            .ok_or(HarnessError::Closed)?
    }

    pub(crate) fn restore_claim(&self) -> Option<Arc<NativeClaim>> {
        self.native.clone()
    }

    pub(crate) fn bind_target(&mut self, native: &str) -> Result<(), HarnessError> {
        self.native = self.register_native(native, Ok)?;
        Ok(())
    }

    pub(crate) fn confirm_restore(&self) {
        if let Some(claim) = &self.native {
            claim.restore_unconfirmed.store(false, Ordering::Release);
        }
    }

    pub(crate) fn connection(&self) -> &Arc<Connection> {
        &self.conn
    }

    pub(crate) fn retire_when_idle(&self) {
        let pool = self.pool.upgrade();
        let _placements = pool.as_ref().map(|pool| pool.state.lock());
        self.conn.retire();
    }

    /// The lowest mode any session on this process has run in. A session
    /// may run in this mode or below it here; a higher mode needs a process
    /// for it (the session reopens).
    pub(crate) fn floor(&self) -> PermissionMode {
        self.conn.floor()
    }

    /// Records that this slot's session now runs in `mode`: lowers the
    /// process floor, and drains the process once it is below the key's
    /// mode. Taken under the pool lock, which `acquire` reserves under, so
    /// no session can be placed on the process after this returns.
    pub(crate) fn lower_floor(&self, mode: PermissionMode) {
        let pool = self.pool.upgrade();
        let _placements = pool.as_ref().map(|pool| pool.state.lock());
        if self.conn.lower_floor(mode) {
            tracing::debug!(
                agent = %self.conn.agent.id,
                conn = self.conn.id,
                ?mode,
                "ACP agent process draining: a session was lowered below its key's mode"
            );
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let pool = self.pool.upgrade();
        let epoch = {
            let mut placements = pool.as_ref().map(|pool| pool.state.lock());
            drop(self.native.take());
            let Some(epoch) = self.conn.release() else {
                return;
            };
            if self.conn.key.dedicated {
                self.conn.retire();
            } else if let Some(state) = &mut placements
                && !self.conn.is_dead()
                && !self.conn.is_draining()
                && let Some(bucket) = state.bucket_mut(&self.conn.key)
            {
                if bucket.retained_idle.len() >= MAX_POOLED_CHILDREN_PER_KEY {
                    self.conn.retire();
                } else {
                    bucket.retained_idle.insert(self.conn.id);
                }
            }
            epoch
        };
        if pool.is_some() || self.conn.key.dedicated {
            PoolInner::arm_idle_timer(pool.as_ref(), Arc::clone(&self.conn), epoch);
        }
    }
}

impl Pool {
    pub(crate) fn has_live_native(&self, adapter: &CompactString, native: &str) -> bool {
        self.inner
            .owners
            .lock()
            .get(adapter, native)
            .is_some_and(|owner| {
                !owner.pending_reap
                    && owner
                        .connection
                        .upgrade()
                        .is_some_and(|conn| !conn.is_dead())
            })
    }

    pub(crate) fn gateway_env(&self) -> &GatewayEnvBinding {
        &self.inner.gateway_env
    }

    #[cfg(test)]
    pub(crate) fn with_test_connection(conn: Arc<Connection>) -> Self {
        let pool = Self::new(
            Supervisor::new(),
            PoolConfig {
                idle_ttl: crate::DEFAULT_IDLE_TTL,
                init_timeout: Duration::from_secs(1),
                stall_timeout: Duration::from_secs(1),
                ladder: ShutdownLadder::default(),
            },
        );
        pool.add_test_connection(conn);
        pool
    }

    #[cfg(test)]
    pub(crate) fn add_test_connection(&self, conn: Arc<Connection>) {
        self.inner.state.lock().insert(conn);
    }

    #[cfg(test)]
    pub(crate) fn remove_test_connection(&self, conn: &Connection) {
        assert!(self.inner.state.lock().bucket_mut(&conn.key).is_some());
        self.inner.remove(&conn.key, conn.id);
        assert!(self.inner.state.lock().bucket_mut(&conn.key).is_none());
    }

    pub(crate) fn new(supervisor: Supervisor, config: PoolConfig) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                #[cfg(test)]
                before_spawn: Mutex::default(),
                gateway_env: GatewayEnvBinding::default(),
                state: Mutex::default(),
                owners: Mutex::default(),
                next_id: AtomicU64::new(1),
                closed: AtomicBool::new(false),
                reaped: Notify::new(),
                supervisor,
                config,
            }),
        }
    }

    /// Reserves a slot for a session of `agent` opened in the spec's mode and
    /// launched with `env` on top of `inherited`, spawning a process only
    /// when no live, non-draining one for the key has room. `plugins` (the
    /// plugin folder the session will send, for an agent that reads it from
    /// a workspace folder) is part of the key.
    #[cfg(test)]
    pub(crate) async fn acquire(&self, placement: Placement<'_>) -> Result<Slot, HarnessError> {
        self.acquire_checked(placement, None).await
    }

    pub(crate) async fn acquire_checked(
        &self,
        placement: Placement<'_>,
        build_check: Option<&OpenCheck>,
    ) -> Result<Slot, HarnessError> {
        self.acquire_with_open_id(placement, build_check, None, None)
            .await
    }

    pub(crate) async fn acquire_with_open_id(
        &self,
        placement: Placement<'_>,
        build_check: Option<&OpenCheck>,
        open_id: Option<SessionId>,
        credential: Option<&SessionCredential>,
    ) -> Result<Slot, HarnessError> {
        let Placement {
            agent,
            routed,
            mode,
            env,
            inherited,
            plugins,
            native,
            deadline,
            model_choice,
        } = placement;
        let inner = &self.inner;
        let canonical_env = CanonicalEnvEdits::from_edits(&agent.env, &env);
        let mut key =
            PoolKey::from_canonical(agent, mode, &canonical_env, &inherited).with_plugins(plugins);
        key.routed = routed;
        let max = agent.effective_sessions_per_process();
        let credential = credential.filter(|_| max == 1);
        key.dedicated = credential.is_some();
        let deadline = deadline.min(Instant::now() + inner.config.stall_timeout);
        let settings_deadline = deadline.min(Instant::now() + CONFIRM_BUDGET);
        #[cfg(windows)]
        let mut verified_command: Option<crate::agents::VerifiedLaunch> = None;
        loop {
            let reaped = inner.reaped.notified();
            tokio::pin!(reaped);
            reaped.as_mut().enable();
            // Release the placement lock before logging on unwind, too.
            let spawn_step;
            #[cfg(windows)]
            let mut verify_launch = false;
            let settings = {
                let mut state = inner.state.lock();
                let removals = inner.gateway_env.get().map(|names| names.read());
                let removal_generation = removals.as_ref().map_or(0, |names| names.len());
                if inner.closed.load(Ordering::Acquire) {
                    return Err(HarnessError::Closed);
                }
                if inner.supervisor.orphan_registry().is_some_and(|registry| {
                    registry.has_unproven_inherited_matching(|record| {
                        match record.label.strip_prefix("acp:") {
                            Some(adapter) => adapter.is_empty() || adapter == key.agent.as_str(),
                            None => {
                                record.label != "codex app-server"
                                    && record.label != "fleet-ext-host"
                                    && record
                                        .label
                                        .strip_prefix("claude:")
                                        .is_none_or(str::is_empty)
                            }
                        }
                    })
                }) {
                    return Err(HarnessError::Unavailable(
                        "ACP startup proof is incomplete; wait for previous children to be confirmed gone, or check the daemon's registry diagnostic".into(),
                    ));
                }
                if Instant::now() >= deadline {
                    return Err(HarnessError::Unavailable(WAIT_FOR_REAP.into()));
                }
                let mut settings = None;
                let mut disconnected_owner = false;
                if let Some(native) = native {
                    if let Some(owner) = inner.owners.lock().get(&key.agent, native) {
                        if !owner.pending_reap
                            && owner
                                .connection
                                .upgrade()
                                .is_some_and(|conn| !conn.is_dead())
                        {
                            return Err(HarnessError::Busy);
                        }
                        disconnected_owner = true;
                    }
                    let mut pending_prompt = false;
                    for conn in state
                        .agents
                        .get(&key.agent)
                        .into_iter()
                        .flat_map(HashMap::values)
                        .flat_map(|bucket| &bucket.conns)
                    {
                        pending_prompt |= conn.prompts.pending(native);
                        if settings.is_none() && conn.settings_fence.unsettled(native) {
                            settings = Some((native, Arc::clone(&conn.settings_fence)));
                        }
                        disconnected_owner |=
                            conn.is_dead() && conn.permission_claims.has_bound(native);
                    }
                    if pending_prompt {
                        return Err(HarnessError::Unavailable(
                            "ACP native work is unsettled; retry after its reply or confirmed process exit".into(),
                        ));
                    }
                }
                if settings.is_some() {
                    settings
                } else if disconnected_owner {
                    None
                } else {
                    let bucket = state.bucket_mut(&key);
                    let list = if let Some(bucket) = bucket {
                        if !key.dedicated
                            && let Some(conn) = bucket.conns.iter().find(|conn| {
                                conn.removal_generation == removal_generation
                                    && conn.router.eligible(native.is_none())
                                    && conn.try_reserve(max, native)
                            })
                        {
                            bucket.retained_idle.remove(&conn.id);
                            return Ok(Slot::placed(inner, Arc::clone(conn), native));
                        }
                        bucket.conns.as_slice()
                    } else {
                        &[]
                    };
                    let at_capacity = if max > 1 {
                        list.len() >= MAX_POOLED_CHILDREN_PER_KEY
                    } else {
                        list.len() as u64
                            >= fleet_core::limits::LimitKey::MaxLiveSessions.spec().max
                            || list
                                .iter()
                                .filter(|conn| {
                                    conn.is_empty() || conn.is_dead() || conn.is_draining()
                                })
                                .take(MAX_POOLED_CHILDREN_PER_KEY)
                                .count()
                                >= MAX_POOLED_CHILDREN_PER_KEY
                    };
                    #[cfg(windows)]
                    let verify_now = agent.ri_fleet_home.is_some() && verified_command.is_none();
                    #[cfg(not(windows))]
                    let verify_now = false;
                    if at_capacity {
                        let reap_pending = list
                            .iter()
                            .any(|conn| conn.is_dead() || (conn.is_empty() && conn.is_draining()));
                        if !reap_pending {
                            let Some(idle) = list.iter().find(|conn| conn.is_empty()) else {
                                return Err(HarnessError::Unavailable(POOL_FULL.into()));
                            };
                            idle.retire();
                        }
                        None
                    } else if verify_now {
                        #[cfg(windows)]
                        {
                            verify_launch = true;
                        }
                        None
                    } else {
                        let weak = Arc::downgrade(inner);
                        let on_dead: OnDead = Arc::new(move |key, id| {
                            if let Some(pool) = weak.upgrade() {
                                pool.remove(key, id);
                            }
                        });
                        drop(removals);
                        #[cfg(test)]
                        if let Some(before_spawn) = inner.before_spawn.lock().take() {
                            before_spawn();
                        }
                        check_admission(build_check)?;
                        spawn_step = open_id.map(|id| OpenStep::new("spawn", id));
                        let conn = Connection::spawn(
                            ConnParams {
                                id: inner.next_id.fetch_add(1, Ordering::Relaxed),
                                key: key.clone(),
                                agent: Arc::clone(agent),
                                #[cfg(windows)]
                                launch_command: verified_command.take(),
                                env: canonical_env,
                                inherited,
                                supervisor: inner.supervisor.clone(),
                                ladder: inner.config.ladder,
                                init_timeout: inner.config.init_timeout,
                                stall_timeout: inner.config.stall_timeout,
                                on_dead,
                            },
                            &inner.gateway_env,
                            credential,
                        );
                        let slot = conn.map(|conn| {
                            conn.reserve_unchecked();
                            state.insert(Arc::clone(&conn));
                            Slot::placed(inner, conn, native)
                        });
                        drop(state);
                        if let Some(step) = spawn_step {
                            step.finish(&slot);
                        }
                        return slot;
                    }
                }
            };
            #[cfg(windows)]
            if verify_launch {
                let verify = Arc::clone(agent);
                let resolved = tokio::time::timeout_at(
                    deadline,
                    tokio::task::spawn_blocking(move || verify.launch_command()),
                )
                .await
                .map_err(|_| HarnessError::Timeout("checking ri executable"))?
                .map_err(|error| HarnessError::Unavailable(error.to_string()))??;
                verified_command = Some(resolved);
                continue;
            }
            #[cfg(windows)]
            {
                verified_command = None;
            }
            if let Some((native, fence)) = settings {
                if let Some(sink) = model_choice {
                    let watched = Arc::clone(&fence);
                    let native = native.to_owned();
                    sink.watch_open_model_choice(ModelChoiceFence::new(move || {
                        watched.unsettled(&native)
                    }));
                }
                tokio::time::timeout_at(settings_deadline, fence.wait_for_proof(native))
                    .await
                    .map_err(|_| {
                        HarnessError::Timeout("unanswered model or effort request before restore")
                    })?;
                continue;
            }
            tokio::time::timeout_at(deadline, reaped)
                .await
                .map_err(|_| HarnessError::Unavailable(WAIT_FOR_REAP.into()))?;
        }
    }

    /// Live (not dead) agent processes in the pool.
    pub(crate) fn process_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .connections()
            .filter(|c| !c.is_dead())
            .count()
    }

    pub(crate) fn begin_shutdown(&self, cutoff: Instant) {
        let state = self.inner.state.lock();
        {
            let mut current = state.shutdown_cutoff.lock();
            *current = Some(current.map_or(cutoff, |old| old.min(cutoff)));
        }
        self.inner.closed.store(true, Ordering::Release);
        for conn in state.connections() {
            conn.set_shutdown_cutoff(cutoff);
        }
        self.inner.reaped.notify_waiters();
    }

    /// Closes admission and waits for the bounded shutdown attempts.
    /// Unconfirmed processes remain charged to the pool.
    pub(crate) async fn shutdown(&self) {
        self.begin_shutdown(Instant::now());
        let all: Vec<Arc<Connection>> = {
            let state = self.inner.state.lock();
            state.connections().cloned().collect()
        };
        futures::future::join_all(all.iter().map(|c| c.stop())).await;
    }
}

impl PoolInner {
    fn blocks_registration(&self, adapter: &CompactString, native: &str) -> bool {
        let prior = {
            let owners = self.owners.lock();
            let Some(conversation) = owners.conversation(adapter, native) else {
                return false;
            };
            if conversation.owner.is_some() {
                return true;
            }
            conversation.prior.values().cloned().collect::<Vec<_>>()
        };
        prior.iter().any(|prior| {
            prior.upgrade().is_none_or(|conn| {
                conn.prompts.pending(native)
                    || conn.settings_fence.unsettled(native)
                    || conn.is_dead()
            })
        })
    }

    fn remove(&self, key: &PoolKey, id: u64) {
        let mut state = self.state.lock();
        self.owners.lock().reaped(&key.agent, id);
        if let Some(placements) = state.agents.get_mut(&key.agent) {
            if let Some(bucket) = placements.get_mut(key) {
                bucket.retained_idle.remove(&id);
                bucket.conns.retain(|conn| conn.id != id);
                if bucket.conns.is_empty() {
                    placements.remove(key);
                }
            }
            if placements.is_empty() {
                state.agents.remove(&key.agent);
            }
        }
        self.reaped.notify_waiters();
    }

    fn arm_idle_timer(pool: Option<&Arc<Self>>, conn: Arc<Connection>, epoch: u64) {
        let started = Instant::now();
        let deadline = started + pool.map_or(CONFIRM_BUDGET, |pool| pool.config.idle_ttl);
        let Some(runtime) = conn
            .cleanup_runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        let weak = pool.map_or_else(Weak::new, Arc::downgrade);
        runtime.spawn(async move {
            let deadline = if conn.key.dedicated {
                conn.control_deadline(deadline.min(started + CONFIRM_BUDGET))
            } else {
                let _ = tokio::time::timeout_at(deadline, conn.wait_retiring()).await;
                deadline
            };
            if !conn.idle_since(epoch) || conn.is_dead() {
                return;
            }
            let deadline = conn.drain_deadline(deadline);
            let _ = tokio::time::timeout_at(deadline, async {
                tokio::join!(
                    conn.settings_fence.drain(),
                    conn.permission_claims.drain_saturated_outbound(),
                );
            })
            .await;
            if conn.key.dedicated {
                conn.stop().await;
            } else if let Some(pool) = weak.upgrade() {
                pool.reap_if_idle(&conn, epoch).await;
            }
        });
    }

    async fn reap_if_idle(&self, conn: &Arc<Connection>, epoch: u64) {
        {
            // Check and retire under the pool lock: `acquire` reserves under
            // the same lock, so a session can never land on a connection
            // that is being reaped.
            let _placements = self.state.lock();
            if !conn.idle_since(epoch) || conn.is_dead() {
                return;
            }
            conn.retire();
        }
        tracing::debug!(agent = %conn.agent.id, conn = conn.id, "idle ACP agent process shutting down");
        conn.stop().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agent() -> AcpAgentConfig {
        AcpAgentConfig::new("a", "/bin/a").version("1")
    }

    fn none() -> InheritedEnv {
        InheritedEnv::Vars(Vec::new())
    }

    const TEST_STALL: Duration = Duration::from_secs(1);
    const TEST_IDLE: Duration = Duration::from_secs(300);

    fn test_pool(supervisor: Supervisor) -> Pool {
        Pool::new(
            supervisor,
            PoolConfig {
                idle_ttl: TEST_IDLE,
                init_timeout: TEST_STALL,
                stall_timeout: TEST_STALL,
                ladder: ShutdownLadder::default(),
            },
        )
    }

    fn test_placement<'a>(
        agent: &'a Arc<AcpAgentConfig>,
        native: Option<&'a str>,
    ) -> Placement<'a> {
        Placement {
            agent,
            routed: false,
            mode: PermissionMode::Ask,
            env: Vec::new(),
            inherited: none(),
            plugins: None,
            native,
            deadline: Instant::now() + TEST_STALL,
            model_choice: None,
        }
    }

    #[tokio::test]
    async fn the_spawn_step_event_is_logged_outside_the_placement_lock() {
        use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

        const CHILD: &str = "FLEET_ACP_SPAWN_STEP_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "pool::tests::the_spawn_step_event_is_logged_outside_the_placement_lock",
                ])
                .env(CHILD, "1")
                .output()
                .await
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let pool = test_pool(Supervisor::new());
        let unlocked = Arc::new(Mutex::new(Vec::new()));
        let writer = {
            let inner = Arc::clone(&pool.inner);
            let unlocked = Arc::clone(&unlocked);
            move || {
                unlocked.lock().push(inner.state.try_lock().is_some());
                std::io::sink()
            }
        };
        let layer = tracing_subscriber::fmt::layer()
            .with_writer(writer)
            .with_filter(tracing_subscriber::filter::filter_fn(|meta| {
                meta.name() == "acp_open_step"
            }));
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (ok_cmd, ok_args) = noop_command();
        for (command, args, ok) in [
            (ok_cmd, ok_args, true),
            (dir.path().join("absent"), Vec::new(), false),
        ] {
            let agent = Arc::new(AcpAgentConfig::new("synthetic", command).args(args));
            let result = Box::pin(pool.acquire_with_open_id(
                test_placement(&agent, None),
                None,
                Some(SessionId::new()),
                None,
            ))
            .await;
            assert_eq!(result.is_ok(), ok);
            assert_eq!(
                std::mem::take(&mut *unlocked.lock()),
                [true],
                "each spawn event runs outside the placement lock"
            );
        }
        pool.shutdown().await;
    }

    fn test_connections(pool: &Pool, agent: &AcpAgentConfig, count: usize) -> Vec<Arc<Connection>> {
        test_connections_in_mode(pool, agent, count, PermissionMode::Ask)
    }

    fn test_connections_in_mode(
        pool: &Pool,
        agent: &AcpAgentConfig,
        count: usize,
        mode: PermissionMode,
    ) -> Vec<Arc<Connection>> {
        let key = PoolKey::new(agent, mode, &[], &none());
        let connections: Vec<_> = (0..count)
            .map(|_| {
                let mut conn = Connection::in_memory(TEST_STALL);
                let inner = Arc::get_mut(&mut conn).unwrap();
                inner.id = pool.inner.next_id.fetch_add(1, Ordering::Relaxed);
                inner.key = key.clone();
                conn.reserve_unchecked();
                conn
            })
            .collect();
        for conn in &connections {
            pool.add_test_connection(Arc::clone(conn));
        }
        connections
    }

    #[tokio::test(start_paused = true)]
    async fn shared_open_waits_for_route_readiness_after_ingress_commit() {
        let pool = test_pool(Supervisor::new());
        let agent = Arc::new(
            agent()
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        );
        let connection = test_connections(&pool, &agent, 1).pop().unwrap();
        let router = &connection.router;
        let end = Instant::now() + TEST_STALL;
        let opening = router.begin_new(end, None).await.unwrap();
        let (inbox, _receiver) = tokio::sync::mpsc::channel(1);
        let route = router
            .register("opening", inbox, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let ready = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&ready);
        router.set_quiescent(
            "opening",
            route.token,
            Arc::new(move || observed.load(Ordering::Acquire)),
        );
        let admission = opening.finish(end).await.unwrap();
        *pool.inner.before_spawn.lock() = Some(Box::new(|| {
            panic!("the compatible child still has room during open");
        }));
        let slot = pool.acquire(test_placement(&agent, None)).await.unwrap();
        assert!(Arc::ptr_eq(slot.connection(), &connection));
        let mut next = std::pin::pin!(router.begin_new(end, None));
        assert!(futures::poll!(&mut next).is_pending());
        ready.store(true, Ordering::Release);
        drop(admission);
        next.await.unwrap().finish(end).await.unwrap();
        ready.store(false, Ordering::Release);
        assert!(!router.eligible(true));
    }

    #[test]
    fn noop_child() {}

    fn noop_command() -> (PathBuf, Vec<String>) {
        #[cfg(windows)]
        {
            (
                std::env::current_exe().unwrap(),
                vec!["--exact".into(), "pool::tests::noop_child".into()],
            )
        }
        #[cfg(not(windows))]
        {
            ("true".into(), Vec::new())
        }
    }

    fn noop_agent(id: &str) -> AcpAgentConfig {
        let (cmd, args) = noop_command();
        AcpAgentConfig::new(id, cmd).args(args)
    }

    #[test]
    fn canonical_env_edits_align_pool_key_and_launch_env() {
        let base = AcpAgentConfig::new("a", "agent");
        let inherited = InheritedEnv::Vars(Vec::new());
        let build = |agent: &AcpAgentConfig, edits: &[(&str, Option<&str>)]| {
            let owned: Vec<(String, Option<String>)> = edits
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.map(str::to_owned)))
                .collect();
            let canonical = CanonicalEnvEdits::from_edits(&agent.env, &owned);
            let key = PoolKey::from_canonical(agent, PermissionMode::Ask, &canonical, &inherited);
            let policy = crate::connection::spawn_spec_canonical(
                agent,
                &agent.command,
                &inherited,
                &canonical,
            )
            .env_policy()
            .clone();
            (key, policy)
        };

        #[cfg(windows)]
        {
            // Windows: Set then Remove collapses to Remove; Remove then Set collapses to Set.
            let (set_then_remove_key, set_then_remove_env) =
                build(&base, &[("FOO", Some("1")), ("foo", None)]);
            let (only_remove_key, only_remove_env) = build(&base, &[("foo", None)]);
            let (upper_remove_key, _) = build(&base, &[("FOO", None)]);
            assert_eq!(set_then_remove_key, only_remove_key);
            assert_eq!(set_then_remove_key, upper_remove_key);
            assert_eq!(set_then_remove_env, only_remove_env);

            let (remove_then_set_key, remove_then_set_env) =
                build(&base, &[("FOO", None), ("foo", Some("2"))]);
            let (only_set_key, only_set_env) = build(&base, &[("foo", Some("2"))]);
            let (upper_set_key, _) = build(&base, &[("FOO", Some("2"))]);
            assert_eq!(remove_then_set_key, only_set_key);
            assert_eq!(remove_then_set_key, upper_set_key);
            assert_eq!(remove_then_set_env, only_set_env);

            // Windows: distinct effective edits yield distinct keys and launch policies.
            let (a_removed_key, a_removed_env) = build(&base, &[("A", Some("1")), ("a", None)]);
            let (a_set_key, a_set_env) = build(&base, &[("A", None), ("a", Some("1"))]);
            assert_ne!(a_removed_key, a_set_key);
            assert_ne!(a_removed_env, a_set_env);
            assert_eq!(a_removed_env, build(&base, &[("a", None)]).1);
            assert_eq!(a_set_env, build(&base, &[("a", Some("1"))]).1);

            // Windows: ordinal case-equivalent keys collapse with last-edit-wins semantics.
            let (umlaut_upper_key, umlaut_upper_env) =
                build(&base, &[("\u{00e4}", Some("1")), ("\u{00c4}", Some("2"))]);
            let (umlaut_final_key, umlaut_final_env) = build(&base, &[("\u{00c4}", Some("2"))]);
            let (umlaut_lower_key, umlaut_lower_env) =
                build(&base, &[("\u{00c4}", Some("2")), ("\u{00e4}", Some("1"))]);
            assert_eq!(umlaut_upper_key, umlaut_final_key);
            assert_eq!(umlaut_upper_env, umlaut_final_env);
            assert_ne!(umlaut_upper_key, umlaut_lower_key);
            assert_ne!(umlaut_upper_env, umlaut_lower_env);

            let (greek_override_key, greek_override_env) = build(
                &base,
                &[("APP_\u{1f80}", Some("1")), ("APP_\u{1f88}", Some("2"))],
            );
            let (greek_final_key, greek_final_env) = build(&base, &[("APP_\u{1f88}", Some("2"))]);
            let (greek_reverse_key, greek_reverse_env) = build(
                &base,
                &[("APP_\u{1f88}", Some("2")), ("APP_\u{1f80}", Some("1"))],
            );
            assert_eq!(greek_override_key, greek_final_key);
            assert_eq!(greek_override_env, greek_final_env);
            assert_ne!(greek_override_key, greek_reverse_key);
            assert_ne!(greek_override_env, greek_reverse_env);

            // Windows: U+00DF and SS stay distinct under ordinal folding.
            let (sharp_then_remove_ss_key, sharp_then_remove_ss_env) =
                build(&base, &[("STRA\u{00df}E", Some("1")), ("STRASSE", None)]);
            let (remove_ss_then_sharp_key, _) =
                build(&base, &[("STRASSE", None), ("STRA\u{00df}E", Some("1"))]);
            let (only_remove_ss_key, only_remove_ss_env) = build(&base, &[("STRASSE", None)]);
            let (only_sharp_key, only_sharp_env) = build(&base, &[("STRA\u{00df}E", Some("1"))]);
            assert_eq!(sharp_then_remove_ss_key, remove_ss_then_sharp_key);
            assert_ne!(sharp_then_remove_ss_key, only_remove_ss_key);
            assert_ne!(sharp_then_remove_ss_key, only_sharp_key);
            assert_ne!(sharp_then_remove_ss_env, only_remove_ss_env);
            assert_ne!(sharp_then_remove_ss_env, only_sharp_env);
        }

        #[cfg(not(windows))]
        {
            // Unix: keys stay case-sensitive while identical-key overrides collapse.
            let (unix_a_removed_key, unix_a_removed_env) =
                build(&base, &[("A", Some("1")), ("A", None)]);
            let (unix_a_set_key, unix_a_set_env) = build(&base, &[("A", None), ("A", Some("1"))]);
            assert_eq!(unix_a_removed_key, build(&base, &[("A", None)]).0);
            assert_eq!(unix_a_removed_env, build(&base, &[("A", None)]).1);
            assert_eq!(unix_a_set_key, build(&base, &[("A", Some("1"))]).0);
            assert_eq!(unix_a_set_env, build(&base, &[("A", Some("1"))]).1);
            assert_ne!(unix_a_removed_key, unix_a_set_key);
            assert_ne!(unix_a_removed_env, unix_a_set_env);

            let (unix_case_ab_key, _) = build(&base, &[("A", Some("1")), ("a", None)]);
            let (unix_case_ba_key, _) = build(&base, &[("A", None), ("a", Some("1"))]);
            assert_ne!(unix_case_ab_key, unix_case_ba_key);

            let (unix_u1, _) = build(&base, &[("\u{00e4}", Some("1")), ("\u{00c4}", Some("2"))]);
            let (unix_u2, _) = build(&base, &[("\u{00c4}", Some("2")), ("\u{00e4}", Some("1"))]);
            assert_eq!(unix_u1, unix_u2);
        }
    }

    #[cfg(windows)]
    #[test]
    fn pool_key_merges_windows_ordinal_case_env_edits() {
        let base = AcpAgentConfig::new("a", r"C:\bin\a.exe").env("Path", r"C:\first");
        let inherited = InheritedEnv::Vars(Vec::new());
        let k1 = PoolKey::new(
            &base,
            PermissionMode::Ask,
            &[("PATH".into(), Some(r"C:\second".into()))],
            &inherited,
        );
        let k2 = PoolKey::new(
            &AcpAgentConfig::new("a", r"C:\bin\a.exe"),
            PermissionMode::Ask,
            &[("path".into(), Some(r"C:\second".into()))],
            &inherited,
        );
        assert_eq!(k1, k2);

        let plain = AcpAgentConfig::new("a", r"C:\bin\a.exe");
        let edits_a = vec![
            ("APP_\u{1f80}".into(), Some("1".into())),
            ("APP_\u{1f88}".into(), Some("2".into())),
        ];
        let edits_b = vec![
            ("APP_\u{1f88}".into(), Some("2".into())),
            ("APP_\u{1f80}".into(), Some("1".into())),
        ];
        let edits_final = vec![("APP_\u{1f88}".into(), Some("2".into()))];
        assert_eq!(
            PoolKey::new(&plain, PermissionMode::Ask, &edits_a, &inherited),
            PoolKey::new(&plain, PermissionMode::Ask, &edits_final, &inherited)
        );
        assert_ne!(
            PoolKey::new(&plain, PermissionMode::Ask, &edits_a, &inherited),
            PoolKey::new(&plain, PermissionMode::Ask, &edits_b, &inherited)
        );
        assert_eq!(
            crate::connection::spawn_spec(&plain, &plain.command, &inherited, &edits_a)
                .env_policy(),
            crate::connection::spawn_spec(&plain, &plain.command, &inherited, &edits_final)
                .env_policy()
        );
        assert_ne!(
            crate::connection::spawn_spec(&plain, &plain.command, &inherited, &edits_a)
                .env_policy(),
            crate::connection::spawn_spec(&plain, &plain.command, &inherited, &edits_b)
                .env_policy()
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_ordinal_env_folding_aligns_pool_key_and_child_env() {
        use std::ffi::OsStr;

        const CHILD_MODE: &str = "FLEET_ACP_WIN_ORDINAL_ENV_CHILD";
        if let Some(mode) = std::env::var_os(CHILD_MODE) {
            match mode.to_str() {
                Some("distinct_sharp_s") => {
                    assert_eq!(
                        std::env::var_os("STRA\u{00df}E").as_deref(),
                        Some(OsStr::new("sharp"))
                    );
                    assert_eq!(
                        std::env::var_os("STRASSE").as_deref(),
                        Some(OsStr::new("double"))
                    );
                }
                Some("remove_ss_keeps_sharp_s") => {
                    assert_eq!(
                        std::env::var_os("STRA\u{00df}E").as_deref(),
                        Some(OsStr::new("sharp"))
                    );
                    assert_eq!(std::env::var_os("STRASSE"), None);
                }
                Some("folded_1f80_override") => {
                    assert_eq!(
                        std::env::var_os("APP_\u{1f80}").as_deref(),
                        Some(OsStr::new("second"))
                    );
                    assert_eq!(
                        std::env::var_os("APP_\u{1f88}").as_deref(),
                        Some(OsStr::new("second"))
                    );
                }
                Some("folded_1f80_remove") => {
                    assert_eq!(std::env::var_os("APP_\u{1f80}"), None);
                    assert_eq!(std::env::var_os("APP_\u{1f88}"), None);
                }
                other => panic!("unexpected child mode: {other:?}"),
            }
            return;
        }

        let exe = std::env::current_exe().unwrap();
        let inherited = InheritedEnv::resolve(&fleet_harness::EnvInherit::Minimal, &[]);
        let supervisor = Supervisor::new();
        let test_name = "pool::tests::windows_ordinal_env_folding_aligns_pool_key_and_child_env";
        let spawn_case = |agent: &AcpAgentConfig, edits: &[(String, Option<String>)]| {
            let canonical = CanonicalEnvEdits::from_edits(&agent.env, edits);
            let key = PoolKey::from_canonical(agent, PermissionMode::Ask, &canonical, &inherited);
            let spec = crate::connection::spawn_spec_canonical(
                agent,
                &agent.command,
                &inherited,
                &canonical,
            )
            .stdin(fleet_proc::StdioMode::Null)
            .stdout(fleet_proc::StdioMode::Null)
            .stderr(fleet_proc::StdioMode::Null);
            (key, spec)
        };

        let make_agent = || AcpAgentConfig::new("ordinal-env", &exe).args(["--exact", test_name]);

        // Case 1: U+00DF and SS stay distinct in PoolKey and the spawned child environment.
        let both_agent = make_agent().env("STRA\u{00df}E", "sharp");
        let both_edits = vec![
            ("STRASSE".into(), Some("double".into())),
            (CHILD_MODE.into(), Some("distinct_sharp_s".into())),
        ];
        let (key_both, spec_both) = spawn_case(&both_agent, &both_edits);
        let key_both_swapped = PoolKey::new(
            &make_agent().env("STRASSE", "double"),
            PermissionMode::Ask,
            &[
                ("STRA\u{00df}E".into(), Some("sharp".into())),
                (CHILD_MODE.into(), Some("distinct_sharp_s".into())),
            ],
            &inherited,
        );
        assert_eq!(key_both, key_both_swapped);
        let child_both = supervisor.spawn(spec_both).unwrap();
        let status_both = child_both.wait().await.unwrap();
        assert!(
            status_both.success(),
            "distinct_sharp_s failed: {status_both:?}"
        );

        // Case 2: Removing STRASSE removes only STRASSE while keeping STRA\u{00df}E.
        let remove_ss_agent = make_agent()
            .env("STRA\u{00df}E", "sharp")
            .env("STRASSE", "double");
        let remove_ss_edits = vec![
            ("STRASSE".into(), None),
            (CHILD_MODE.into(), Some("remove_ss_keeps_sharp_s".into())),
        ];
        let (key_remove_ss, spec_remove_ss) = spawn_case(&remove_ss_agent, &remove_ss_edits);
        let key_only_remove_ss = PoolKey::new(
            &make_agent(),
            PermissionMode::Ask,
            &[
                ("STRASSE".into(), None),
                (CHILD_MODE.into(), Some("remove_ss_keeps_sharp_s".into())),
            ],
            &inherited,
        );
        assert_ne!(key_remove_ss, key_only_remove_ss);
        assert_ne!(key_remove_ss, key_both);
        let child_remove_ss = supervisor.spawn(spec_remove_ss).unwrap();
        let status_remove_ss = child_remove_ss.wait().await.unwrap();
        assert!(
            status_remove_ss.success(),
            "remove_ss_keeps_sharp_s failed: {status_remove_ss:?}"
        );

        // Case 3: U+1F80 and U+1F88 fold identically in PoolKey and child override.
        let fold_override_agent = make_agent().env("APP_\u{1f80}", "first");
        let fold_override_edits = vec![
            ("APP_\u{1f88}".into(), Some("second".into())),
            (CHILD_MODE.into(), Some("folded_1f80_override".into())),
        ];
        let (key_fold_override, spec_fold_override) =
            spawn_case(&fold_override_agent, &fold_override_edits);
        let key_fold_single = PoolKey::new(
            &make_agent(),
            PermissionMode::Ask,
            &[
                ("APP_\u{1f80}".into(), Some("second".into())),
                (CHILD_MODE.into(), Some("folded_1f80_override".into())),
            ],
            &inherited,
        );
        assert_eq!(key_fold_override, key_fold_single);
        let child_fold_override = supervisor.spawn(spec_fold_override).unwrap();
        let status_fold_override = child_fold_override.wait().await.unwrap();
        assert!(
            status_fold_override.success(),
            "folded_1f80_override failed: {status_fold_override:?}"
        );

        // Case 4: Removing APP_\u{1f88} removes APP_\u{1f80} in PoolKey and child environment.
        let fold_remove_agent = make_agent().env("APP_\u{1f80}", "first");
        let fold_remove_edits = vec![
            ("APP_\u{1f88}".into(), None),
            (CHILD_MODE.into(), Some("folded_1f80_remove".into())),
        ];
        let (key_fold_remove, spec_fold_remove) =
            spawn_case(&fold_remove_agent, &fold_remove_edits);
        let key_fold_remove_single = PoolKey::new(
            &make_agent(),
            PermissionMode::Ask,
            &[
                ("APP_\u{1f80}".into(), None),
                (CHILD_MODE.into(), Some("folded_1f80_remove".into())),
            ],
            &inherited,
        );
        assert_eq!(key_fold_remove, key_fold_remove_single);
        let child_fold_remove = supervisor.spawn(spec_fold_remove).unwrap();
        let status_fold_remove = child_fold_remove.wait().await.unwrap();
        assert!(
            status_fold_remove.success(),
            "folded_1f80_remove failed: {status_fold_remove:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn policy_growth_before_spawn_keeps_the_new_child_reusable() {
        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor.clone());
        let names = fleet_harness::endpoint::GatewayEnvNames::default();
        pool.gateway_env().bind(&names).unwrap();
        *pool.inner.before_spawn.lock() = Some(Box::new(move || {
            names
                .write()
                .insert("FLEET_TEST_SYNTHETIC_LATE_REMOVAL".into());
        }));
        let agent = Arc::new(
            noop_agent("synthetic")
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        );
        let first = pool.acquire(test_placement(&agent, None)).await.unwrap();
        let second = pool.acquire(test_placement(&agent, None)).await.unwrap();
        let reused = first.connection().id == second.connection().id;
        let generation = first.connection().removal_generation;
        drop((first, second));
        pool.shutdown().await;
        assert_eq!(
            (generation, reused, supervisor.spawned_total()),
            (1, true, 1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_removal_requires_a_new_process() {
        let pool = test_pool(Supervisor::new());
        let names = fleet_harness::endpoint::GatewayEnvNames::default();
        pool.gateway_env().bind(&names).unwrap();
        let agent = Arc::new(AcpAgentConfig::new("synthetic", "/missing/synthetic-acp"));
        let old = test_connections(&pool, &agent, 1).pop().unwrap();
        old.release().unwrap();
        let slot = pool.acquire(test_placement(&agent, None)).await.unwrap();
        assert_eq!(slot.connection().id, old.id);
        drop(slot);
        names.write().insert("FLEET_TEST_SYNTHETIC_PROXY".into());
        assert!(matches!(
            pool.acquire(test_placement(&agent, None)).await,
            Err(HarnessError::Launch { .. })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn policy_growth_keeps_old_process_permits_until_reap() {
        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor.clone());
        let names = fleet_harness::endpoint::GatewayEnvNames::default();
        pool.gateway_env().bind(&names).unwrap();
        let agent = Arc::new(
            noop_agent("synthetic")
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        );
        let old = test_connections(&pool, &agent, MAX_POOLED_CHILDREN_PER_KEY);
        names.write().insert("FLEET_TEST_SYNTHETIC_PROXY".into());
        assert!(
            matches!(pool.acquire(test_placement(&agent, None)).await, Err(HarnessError::Unavailable(reason)) if reason == POOL_FULL)
        );
        old[0].mark_dead();
        assert!(
            matches!(pool.acquire(test_placement(&agent, None)).await, Err(HarnessError::Unavailable(reason)) if reason == WAIT_FOR_REAP)
        );
        assert_eq!(supervisor.spawned_total(), 0);
        pool.inner.remove(&old[0].key, old[0].id);
        let slot = pool.acquire(test_placement(&agent, None)).await.unwrap();
        assert_eq!(supervisor.spawned_total(), 1);
        drop(slot);
        pool.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn draining_placements_do_not_charge_other_keys() {
        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor.clone());
        let agent = Arc::new(noop_agent("synthetic"));
        let draining = test_connections(&pool, &agent, MAX_POOLED_CHILDREN_PER_KEY);
        for conn in &draining {
            conn.retire();
        }
        assert!(
            matches!(pool.acquire(test_placement(&agent, None)).await, Err(HarnessError::Unavailable(reason)) if reason == POOL_FULL)
        );
        let slot = pool
            .acquire(Placement {
                mode: PermissionMode::Plan,
                ..test_placement(&agent, None)
            })
            .await
            .unwrap();
        assert_eq!(supervisor.spawned_total(), 1);
        drop(slot);
        pool.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_registration_refuses_an_id_with_a_prior_native_hold() {
        use crate::guard::PromptKey;

        const NATIVE: &str = "held-conversation";
        let pool = test_pool(Supervisor::new());
        let agent = Arc::new(agent());
        let old = test_connections(&pool, &agent, 1).pop().unwrap();
        let mut fresh_streams =
            test_connections_in_mode(&pool, &agent, 2, PermissionMode::Plan).into_iter();
        let original = Slot::placed(&pool.inner, Arc::clone(&old), None);
        let fresh = Slot::placed(&pool.inner, fresh_streams.next().unwrap(), None);
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let route = register_test_route(&original, NATIVE, tx.clone()).unwrap();
        let prompt = PromptKey {
            route: route.token,
            turn: 1,
            sequence: 1,
        };
        old.prompts.sent(&NATIVE.into(), prompt);
        old.router.unregister(NATIVE, route.token);
        assert!(!old.permission_claims.attached(NATIVE));

        assert!(matches!(
            register_test_route(&fresh, NATIVE, tx.clone()),
            Err(HarnessError::Busy)
        ));
        old.prompts.settled(NATIVE, prompt);
        let replacement = Slot::placed(&pool.inner, fresh_streams.next().unwrap(), None);
        assert!(register_test_route(&replacement, NATIVE, tx).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn native_conversation_holds_survive_a_pool_key_change() {
        use crate::guard::PromptKey;

        const SESSION: &str = "synthetic-id";
        let pool = test_pool(Supervisor::new());
        let agent = Arc::new(agent());
        let old = test_connections(&pool, &agent, 1).pop().unwrap();
        let eligible = test_connections_in_mode(&pool, &agent, 1, PermissionMode::Plan)
            .pop()
            .unwrap();
        eligible.release().unwrap();
        let placement = || {
            let mut placement = test_placement(&agent, Some(SESSION));
            placement.mode = PermissionMode::Plan;
            placement
        };
        let id: Arc<str> = SESSION.into();
        old.permission_claims
            .register_route(Arc::clone(&id), 1)
            .unwrap();
        old.permission_claims.release_route(SESSION, 1);
        let prompt = PromptKey {
            route: 1,
            turn: 1,
            sequence: 1,
        };
        old.prompts.sent(&id, prompt);
        assert!(matches!(pool.acquire(placement()).await,
            Err(HarnessError::Unavailable(reason)) if reason.contains("native work is unsettled")));
        old.prompts.settled(SESSION, prompt);
        old.settings_fence.enter(SESSION);
        assert!(matches!(
            pool.acquire(placement()).await,
            Err(HarnessError::Timeout(
                "unanswered model or effort request before restore"
            ))
        ));
        old.settings_fence.leave(SESSION);
        old.mark_dead();
        old.permission_claims.lose_for_test();
        assert!(matches!(pool.acquire(placement()).await,
            Err(HarnessError::Unavailable(reason)) if reason == WAIT_FOR_REAP));
    }

    #[tokio::test(start_paused = true)]
    async fn disconnected_owner_blocks_same_id_until_reap_proof() {
        const SESSION: &str = "synthetic-id";
        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor.clone());
        let agent = Arc::new(agent());
        let connections = test_connections(&pool, &agent, 2);
        let old = &connections[0];
        let eligible = &connections[1];
        old.permission_claims
            .register_route(SESSION.into(), 1)
            .unwrap();
        old.permission_claims.release_route(SESSION, 1);
        old.release().unwrap();
        eligible.release().unwrap();
        old.mark_dead();
        old.permission_claims.lose_for_test();

        let deadline = Instant::now() + TEST_STALL;
        for _ in 0..2 {
            let mut placement = test_placement(&agent, Some(SESSION));
            placement.deadline = deadline;
            assert!(matches!(
                pool.acquire(placement).await,
                Err(HarnessError::Unavailable(reason)) if reason == WAIT_FOR_REAP
            ));
            assert_eq!(Instant::now(), deadline);
        }
        assert_eq!(supervisor.spawned_total(), 0);
        pool.inner.remove(&old.key, old.id);
        let slot = pool
            .acquire(test_placement(&agent, Some(SESSION)))
            .await
            .unwrap();
        assert_eq!(slot.connection().id, eligible.id);
    }

    #[tokio::test(start_paused = true)]
    async fn retired_stream_keeps_its_process_permit_until_reap() {
        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor.clone());
        let agent = Arc::new(
            noop_agent("synthetic-agent")
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        );
        let connections = test_connections(&pool, &agent, MAX_POOLED_CHILDREN_PER_KEY);
        for conn in &connections {
            conn.reserve_unchecked();
        }
        assert!(matches!(
            pool.acquire(test_placement(&agent, None)).await,
            Err(HarnessError::Unavailable(_))
        ));
        assert!(
            connections
                .iter()
                .all(|conn| !conn.is_dead() && !conn.is_draining())
        );
        let old = &connections[0];
        old.permission_claims
            .register_route("synthetic-id".into(), 1)
            .unwrap();
        old.permission_claims.release_route("synthetic-id", 1);
        assert!(old.release().is_none());
        old.release().unwrap();
        let first = pool.acquire(test_placement(&agent, Some("synthetic-id")));
        let second = pool.acquire(test_placement(&agent, Some("synthetic-id")));
        tokio::pin!(first, second);
        assert!(futures::poll!(&mut first).is_pending());
        assert!(old.is_draining());
        old.mark_dead();
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(supervisor.spawned_total(), 0);
        pool.inner.remove(&old.key, old.id);
        let (first, second) = tokio::join!(first, second);
        assert_ne!(first.is_ok(), second.is_ok());
        assert_eq!(supervisor.spawned_total(), 1);
        pool.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn restart_admission_requires_read_only_registry_proof() {
        use fleet_proc::{OrphanRecord, OrphanRegistry, SupervisorConfig};

        let agent = Arc::new(AcpAgentConfig::new(
            "synthetic-agent",
            "missing-synthetic-program",
        ));
        let registry_file = tempfile::NamedTempFile::new().unwrap();
        let present = OrphanRecord::for_pid(
            std::process::id(),
            std::process::id(),
            "acp:synthetic-agent",
        );
        let contents = serde_json::json!({"version":1,"children":[present]});
        std::fs::write(registry_file.path(), serde_json::to_vec(&contents).unwrap()).unwrap();
        let registry = OrphanRegistry::open(registry_file.path()).unwrap();
        let supervisor = Supervisor::with_config(SupervisorConfig {
            orphans: Some(registry.clone()),
            ..SupervisorConfig::default()
        });
        let pool = test_pool(supervisor.clone());
        assert!(
            matches!(pool.acquire(test_placement(&agent, Some("synthetic-id"))).await,
            Err(HarnessError::Unavailable(reason)) if reason.contains("startup proof"))
        );
        assert_eq!(supervisor.spawned_total(), 0);
        assert!(!registry.recheck().may_be_alive());
        assert!(matches!(
            pool.acquire(test_placement(&agent, Some("synthetic-id")))
                .await,
            Err(HarnessError::Launch { .. })
        ));

        std::fs::write(registry_file.path(), "{}").unwrap();
        let registry = OrphanRegistry::open(registry_file.path()).unwrap();
        let pool = test_pool(Supervisor::with_config(SupervisorConfig {
            orphans: Some(registry),
            ..SupervisorConfig::default()
        }));
        assert!(matches!(pool.acquire(test_placement(&agent, None)).await,
            Err(HarnessError::Unavailable(reason)) if reason.contains("startup proof")));
    }

    #[tokio::test(start_paused = true)]
    async fn r1_unrelated_inherited_children_do_not_block_acp_placement() {
        use fleet_proc::{OrphanRecord, OrphanRegistry, SupervisorConfig};

        let agent = Arc::new(agent());
        for (label, blocked) in [
            ("codex app-server", false),
            ("fleet-ext-host", false),
            ("acp:other", false),
            ("unknown", true),
        ] {
            let registry_file = tempfile::NamedTempFile::new().unwrap();
            let record = OrphanRecord::for_pid(std::process::id(), std::process::id(), label);
            let contents = serde_json::json!({"version":1,"children":[record]});
            std::fs::write(registry_file.path(), serde_json::to_vec(&contents).unwrap()).unwrap();
            let registry = OrphanRegistry::open(registry_file.path()).unwrap();
            assert!(registry.has_unproven_inherited());
            let pool = test_pool(Supervisor::with_config(SupervisorConfig {
                orphans: Some(registry),
                ..SupervisorConfig::default()
            }));
            let eligible = test_connections(&pool, &agent, 1).pop().unwrap();
            eligible.release().unwrap();
            let result = pool
                .acquire(test_placement(&agent, Some("synthetic-id")))
                .await;
            if blocked {
                assert!(
                    matches!(result, Err(HarnessError::Unavailable(reason)) if reason.contains("startup proof"))
                );
            } else {
                assert_eq!(result.unwrap().connection().id, eligible.id, "{label}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn r1_refused_placements_leave_no_empty_keys() {
        let pool = test_pool(Supervisor::new());
        let agent = Arc::new(agent());
        let conn = test_connections(&pool, &agent, 1).pop().unwrap();
        conn.settings_fence.enter("synthetic-id");
        for index in 0..6 {
            let mut placement = test_placement(&agent, Some("synthetic-id"));
            placement.env = vec![("SYNTHETIC_SPLIT".into(), Some(index.to_string()))];
            assert!(matches!(
                pool.acquire(placement).await,
                Err(HarnessError::Timeout(_))
            ));
        }
        assert_eq!(pool.inner.state.lock().agents[&agent.id].len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn r1_pending_reap_is_distinct_from_a_full_pool() {
        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor);
        let agent = Arc::new(
            agent()
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        );
        let connections = test_connections(&pool, &agent, MAX_POOLED_CHILDREN_PER_KEY);
        for conn in &connections {
            conn.reserve_unchecked();
        }
        let full = pool.acquire(test_placement(&agent, None)).await;
        assert!(
            matches!(full, Err(HarnessError::Unavailable(reason)) if reason.contains("pool is full"))
        );
        connections[0].mark_dead();
        let pending = pool.acquire(test_placement(&agent, None)).await;
        assert!(
            matches!(pending, Err(HarnessError::Unavailable(reason)) if reason == WAIT_FOR_REAP)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn owned_id_uses_a_never_bound_stream_at_the_process_cap() {
        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor.clone());
        let agent = Arc::new(agent());
        let connections = test_connections(&pool, &agent, MAX_POOLED_CHILDREN_PER_KEY);
        let original = &connections[0];
        let eligible = &connections[1];
        let original_slot = Slot::placed(&pool.inner, Arc::clone(original), None);
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let registration = register_test_route(&original_slot, "synthetic-id", tx).unwrap();
        eligible.release().unwrap();
        assert!(matches!(
            pool.acquire(test_placement(&agent, Some("synthetic-id")))
                .await,
            Err(HarnessError::Busy)
        ));
        original
            .router
            .unregister("synthetic-id", registration.token);
        drop(original_slot);
        let slot = pool
            .acquire(test_placement(&agent, Some("synthetic-id")))
            .await
            .unwrap();
        assert_eq!(slot.connection().id, eligible.id);
        assert_eq!(supervisor.spawned_total(), 0);
    }

    fn register_test_route(
        slot: &Slot,
        native: &str,
        tx: tokio::sync::mpsc::Sender<crate::router::Inbound>,
    ) -> Result<crate::router::Registration, HarnessError> {
        slot.register_native(native, |claim| {
            slot.connection()
                .router
                .register_with_stall_token(
                    native,
                    tx,
                    Arc::new(|_| {}),
                    Arc::new(|| {}),
                    claim,
                    false,
                )
                .map_err(|_| HarnessError::Busy)
        })
    }

    #[tokio::test(start_paused = true)]
    async fn r2_native_owners_are_indexed_until_detach_or_reap() {
        let pool = test_pool(Supervisor::new());
        let agent = Arc::new(agent());
        let connections = test_connections(&pool, &agent, 2);
        for conn in &connections {
            conn.release().unwrap();
        }
        let native = "synthetic-indexed";
        let slot = pool.acquire(test_placement(&agent, None)).await.unwrap();
        let conn = slot.connection();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let registration = register_test_route(&slot, native, tx).unwrap();
        assert!(
            pool.inner
                .owners
                .lock()
                .get(&conn.key.agent, native)
                .is_some()
        );
        assert!(matches!(
            pool.acquire(test_placement(&agent, Some(native))).await,
            Err(HarnessError::Busy)
        ));
        conn.router.unregister(native, registration.token);
        assert!(
            pool.inner
                .owners
                .lock()
                .get(&conn.key.agent, native)
                .is_none()
        );

        let next = pool
            .acquire(test_placement(&agent, Some(native)))
            .await
            .unwrap();
        let next_conn = next.connection();
        assert_ne!(conn.id, next_conn.id);
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        register_test_route(&next, native, tx).unwrap();
        next_conn.lose_in_memory(crate::connection::Lost::Shutdown);
        assert!(
            pool.inner
                .owners
                .lock()
                .get(&conn.key.agent, native)
                .is_some()
        );
        pool.inner.remove(&next_conn.key, next_conn.id);
        assert!(
            pool.inner
                .owners
                .lock()
                .get(&conn.key.agent, native)
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn r2_post_rpc_collision_excludes_only_fresh_placement() {
        let pool = test_pool(Supervisor::new());
        let agent = Arc::new(
            agent()
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        );
        let owner = test_connections_in_mode(&pool, &agent, 1, PermissionMode::Plan)
            .pop()
            .unwrap();
        let connections = test_connections(&pool, &agent, 2);
        let [first, second] = connections.as_slice() else {
            panic!("two Ask streams")
        };
        let native = "synthetic-duplicate";
        let existing = Slot::placed(&pool.inner, Arc::clone(first), None);
        let (existing_tx, mut existing_rx) = tokio::sync::mpsc::channel(1);
        register_test_route(&existing, "synthetic-existing", existing_tx).unwrap();
        let mut placement = test_placement(&agent, None);
        placement.mode = PermissionMode::Plan;
        let slot = pool.acquire(placement).await.unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        register_test_route(&slot, native, tx).unwrap();

        let issued = pool.acquire(test_placement(&agent, None)).await.unwrap();
        assert!(Arc::ptr_eq(issued.connection(), first));
        assert!(matches!(
            issued.register_native(native, |_| panic!("duplicate must not attach")),
            Err::<(), _>(HarnessError::Busy)
        ));
        drop(issued);
        let fresh = pool.acquire(test_placement(&agent, None)).await.unwrap();
        assert!(Arc::ptr_eq(fresh.connection(), second));
        let restore = pool
            .acquire(test_placement(&agent, Some("synthetic-other")))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(restore.connection(), first));
        assert!(owner.permission_claims.attached(native));
        first
            .router
            .route_update("synthetic-existing", serde_json::json!({"ok":true}))
            .await;
        assert!(
            matches!(existing_rx.recv().await, Some(crate::router::Inbound::Update(value)) if value["ok"] == true)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dedicated_drain_stops_at_four_seconds_without_losing_the_fence() {
        let pool = test_pool(Supervisor::new());
        let mut conn = Connection::in_memory(TEST_STALL);
        Arc::get_mut(&mut conn).unwrap().key.dedicated = true;
        conn.reserve_unchecked();
        conn.settings_fence.enter("pending");
        drop(Slot::placed(&pool.inner, Arc::clone(&conn), None));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(3999)).await;
        tokio::task::yield_now().await;
        assert!(!conn.is_dead());
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
        assert!(conn.is_dead(), "dedicated drain exceeded four seconds");
        assert!(conn.settings_fence.unsettled("pending"));
    }

    #[tokio::test(start_paused = true)]
    async fn retire_keeps_a_guarded_setting_until_its_reply_or_the_idle_cutoff() {
        let pool = test_pool(Supervisor::new());
        let agent = Arc::new(agent());
        for confirm in [true, false] {
            let started = Instant::now();
            let connections = test_connections(&pool, &agent, 1);
            let conn = &connections[0];
            let slot = Slot {
                conn: Arc::clone(conn),
                pool: Arc::downgrade(&pool.inner),
                native: None,
            };
            conn.settings_fence.enter("synthetic-id");
            slot.retire_when_idle();
            assert!(!conn.try_reserve(2, None));
            drop(slot);
            tokio::task::yield_now().await;
            tokio::time::advance(TEST_IDLE / 2).await;
            assert!(!conn.is_dead());
            assert!(matches!(
                pool.acquire(test_placement(&agent, Some("synthetic-id")))
                    .await,
                Err(HarnessError::Timeout(
                    "unanswered model or effort request before restore"
                ))
            ));
            if confirm {
                conn.settings_fence.leave("synthetic-id");
            } else {
                tokio::time::advance(TEST_IDLE / 2).await;
            }
            tokio::task::yield_now().await;
            assert!(conn.is_dead());
            assert!(!confirm || Instant::now() < started + TEST_IDLE);
        }
    }

    /// Gate items 2 and 3: an agent that reads plugins from a workspace folder
    /// gets one process per folder it sends; no folder keeps the plain key.
    #[test]
    fn plugin_selections_split_the_key() {
        let base = PoolKey::new(&agent(), PermissionMode::Ask, &[], &none());
        let a = (PathBuf::from("/sel/a"), (1, 10));
        let a_again = (PathBuf::from("/sel/a"), (1, 10));
        let rebuilt = (PathBuf::from("/sel/a"), (1, 11));
        let b = (PathBuf::from("/sel/b"), (1, 12));
        assert_eq!(base.clone().with_plugins(None), base);
        assert_eq!(
            base.clone().with_plugins(Some(&a)),
            base.clone().with_plugins(Some(&a_again))
        );
        assert_ne!(
            base.clone().with_plugins(Some(&a)),
            base.clone().with_plugins(Some(&rebuilt))
        );
        assert_ne!(
            base.clone().with_plugins(Some(&a)),
            base.clone().with_plugins(Some(&b))
        );
        assert_ne!(base.clone().with_plugins(Some(&a)), base);
    }

    #[test]
    fn key_ignores_env_order_but_not_values() {
        let a = agent();
        let k1 = PoolKey::new(
            &a,
            PermissionMode::Ask,
            &[("A".into(), Some("1".into())), ("B".into(), None)],
            &none(),
        );
        let k2 = PoolKey::new(
            &a,
            PermissionMode::Ask,
            &[("B".into(), None), ("A".into(), Some("1".into()))],
            &none(),
        );
        let k3 = PoolKey::new(
            &a,
            PermissionMode::Ask,
            &[("A".into(), Some("2".into())), ("B".into(), None)],
            &none(),
        );
        assert_eq!(k1, k2);
        assert_ne!(k1, k3);
    }

    /// The daemon holds a process to the lowest mode it served,
    /// so sessions opened in different modes must never share one.
    #[test]
    fn key_separates_permission_modes() {
        let key = |mode| PoolKey::new(&agent(), mode, &[], &none());
        assert_ne!(key(PermissionMode::Plan), key(PermissionMode::FullAccess));
        assert_eq!(
            key(PermissionMode::FullAccess),
            key(PermissionMode::FullAccess)
        );
        assert_eq!(key(PermissionMode::Plan).mode(), PermissionMode::Plan);
    }

    #[test]
    fn key_separates_versions_and_hides_secrets() {
        let k1 = PoolKey::new(
            &agent(),
            PermissionMode::Ask,
            &[("TOKEN".into(), Some("hunter2".into()))],
            &none(),
        );
        let k2 = PoolKey::new(
            &agent().version("2"),
            PermissionMode::Ask,
            &[("TOKEN".into(), Some("hunter2".into()))],
            &none(),
        );
        assert_ne!(k1, k2);
        assert!(!format!("{k1:?}").contains("hunter2"));
    }

    #[test]
    fn key_includes_the_inherited_environment() {
        let var = |v: &str| InheritedEnv::Vars(vec![("ANTHROPIC_API_KEY".into(), v.into())]);
        let a = PoolKey::new(&agent(), PermissionMode::Ask, &[], &var("one"));
        assert_eq!(
            a,
            PoolKey::new(&agent(), PermissionMode::Ask, &[], &var("one"))
        );
        assert_ne!(
            a,
            PoolKey::new(&agent(), PermissionMode::Ask, &[], &var("two"))
        );
        assert_ne!(a, PoolKey::new(&agent(), PermissionMode::Ask, &[], &none()));
        assert_ne!(
            PoolKey::new(&agent(), PermissionMode::Ask, &[], &none()),
            PoolKey::new(
                &agent(),
                PermissionMode::Ask,
                &[],
                &InheritedEnv::All { digest: [0; 32] }
            )
        );
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn windows_ri_launch_check_runs_outside_pool_lock() {
        use std::sync::atomic::AtomicUsize;

        struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let ri_exe = dir.path().join("ri.exe");
        std::fs::write(&ri_exe, b"ri-v1").unwrap();

        let supervisor = Supervisor::new();
        let pool = Arc::new(test_pool(supervisor.clone()));
        let other = Arc::new(
            AcpAgentConfig::new("other", "unused")
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        );
        let existing = test_connections(&pool, &other, 1).pop().unwrap();

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = Arc::clone(&calls);
        let mut ri = AcpAgentConfig::ri(&ri_exe, &home);
        ri.launch_check_gate = Some(Arc::new(move || {
            calls_hook.fetch_add(1, Ordering::SeqCst);
            let _ = entered_tx.send(());
            let _ = release_rx.lock().recv_timeout(Duration::from_secs(5));
        }));
        let ri = Arc::new(ri);
        let release_guard = ReleaseOnDrop(Some(release_tx));

        let ri_task = {
            let pool = Arc::clone(&pool);
            let ri = Arc::clone(&ri);
            tokio::spawn(async move { pool.acquire(test_placement(&ri, None)).await })
        };
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("ri launch check should enter blocking worker");

        let other_acquire = {
            let pool = Arc::clone(&pool);
            let other = Arc::clone(&other);
            tokio::spawn(async move { pool.acquire(test_placement(&other, None)).await })
        };
        let slot = tokio::time::timeout(Duration::from_millis(250), other_acquire)
            .await
            .expect("unrelated pool admission must not wait on ri launch check")
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(slot.connection(), &existing));
        drop(slot);

        let remove_task = {
            let inner = Arc::clone(&pool.inner);
            let key = existing.key.clone();
            let id = existing.id;
            tokio::task::spawn_blocking(move || inner.remove(&key, id))
        };
        tokio::time::timeout(Duration::from_millis(250), remove_task)
            .await
            .expect("unrelated connection removal must not wait on ri launch check")
            .unwrap();
        assert_eq!(pool.process_count(), 0);

        drop(release_guard);
        let intact = ri_task.await.unwrap().err();
        assert!(
            matches!(intact, Some(HarnessError::Launch { .. })),
            "intact executable reaches spawn; got {intact:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let ri_replace = Arc::new(AcpAgentConfig::ri(&ri_exe, &home));
        std::fs::rename(&ri_exe, dir.path().join("ri-old.exe")).unwrap();
        std::fs::write(&ri_exe, b"ri-v2").unwrap();
        let replaced = pool.acquire(test_placement(&ri_replace, None)).await.err();
        assert!(
            matches!(
                replaced,
                Some(HarnessError::Unavailable(ref msg))
                    if msg.contains("Check [ri].binary; ri works after the person restarts Fleet")
            ),
            "replaced executable must fail identity check; got {replaced:?}"
        );
        assert_eq!(supervisor.spawned_total(), 0);
        pool.shutdown().await;
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn windows_ri_launch_pins_executable_and_ancestors_across_spawn() {
        let dir = crate::test_tempdir::tempdir().unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let grandparent = dir.path().join("grandparent");
        let parent = grandparent.join("parent");
        std::fs::create_dir_all(&parent).unwrap();
        let ri_exe = parent.join("ri.exe");
        let other_exe = dir.path().join("other.exe");
        std::fs::copy(std::env::current_exe().unwrap(), &ri_exe).unwrap();
        std::fs::write(&other_exe, b"replacement").unwrap();

        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor.clone());
        let mut ri = AcpAgentConfig::ri(&ri_exe, &home);
        ri.args = vec!["--exact".into(), "__nonexistent_probe__".into()];
        let ri = Arc::new(ri);

        let checked = Arc::new(AtomicBool::new(false));
        let checked_hook = Arc::clone(&checked);
        let ri_check = ri_exe.clone();
        let other_check = other_exe.clone();
        let parent_check = parent.clone();
        let grandparent_check = grandparent.clone();
        let parent_moved = grandparent.join("parent-moved");
        let grandparent_moved = dir.path().join("grandparent-moved");
        let gp_moved_hook = grandparent_moved.clone();
        *pool.inner.before_spawn.lock() = Some(Box::new(move || {
            assert!(
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&ri_check)
                    .is_err(),
                "pinned executable must deny write opens"
            );
            assert!(
                std::fs::remove_file(&ri_check).is_err(),
                "pinned executable must deny delete"
            );
            assert!(
                std::fs::rename(&other_check, &ri_check).is_err(),
                "pinned executable must deny replace"
            );
            assert!(
                std::fs::rename(&parent_check, &parent_moved).is_err(),
                "pinned parent directory must deny rename"
            );
            assert!(
                std::fs::rename(&grandparent_check, &gp_moved_hook).is_err(),
                "pinned grandparent directory must deny rename"
            );
            checked_hook.store(true, Ordering::SeqCst);
        }));

        let slot = pool.acquire(test_placement(&ri, None)).await.unwrap();
        assert!(checked.load(Ordering::SeqCst));
        assert_eq!(supervisor.spawned_total(), 1);
        drop(slot);
        pool.shutdown().await;

        // After spawn returns and the child exits, handles are dropped so
        // writing the binary and renaming the grandparent succeed again.
        let unlock_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if std::fs::OpenOptions::new()
                .write(true)
                .open(&ri_exe)
                .is_ok()
            {
                break;
            }
            assert!(
                Instant::now() < unlock_deadline,
                "executable must unlock after spawn completes"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        loop {
            if std::fs::rename(&grandparent, &grandparent_moved).is_ok() {
                break;
            }
            assert!(
                Instant::now() < unlock_deadline,
                "grandparent must unlock after spawn completes"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn windows_ri_authority_change_during_launch_check_leaves_uncommitted() {
        struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let dir = crate::test_tempdir::tempdir().unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let ri_exe = dir.path().join("ri.exe");
        std::fs::write(&ri_exe, b"ri-v1").unwrap();

        let supervisor = Supervisor::new();
        let pool = Arc::new(test_pool(supervisor.clone()));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let mut ri = AcpAgentConfig::ri(&ri_exe, &home);
        ri.launch_check_gate = Some(Arc::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().recv_timeout(Duration::from_secs(5));
        }));
        let ri = Arc::new(ri);
        let release_guard = ReleaseOnDrop(Some(release_tx));

        let epoch = Arc::new(AtomicU64::new(1));
        let committed = Arc::new(AtomicBool::new(false));
        let check: OpenCheck = {
            let epoch = Arc::clone(&epoch);
            let committed = Arc::clone(&committed);
            Arc::new(move || {
                if epoch.load(Ordering::Acquire) != 1 {
                    return Err(HarnessError::AuthorityChanged);
                }
                committed.store(true, Ordering::Relaxed);
                Ok(())
            })
        };

        let task = {
            let pool = Arc::clone(&pool);
            let ri = Arc::clone(&ri);
            tokio::spawn(async move {
                pool.acquire_checked(test_placement(&ri, None), Some(&check))
                    .await
                    .err()
            })
        };
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("ri launch check should enter blocking worker");
        assert!(
            !committed.load(Ordering::Relaxed),
            "committed must stay false during out-of-lock launch check"
        );
        epoch.store(2, Ordering::Release);
        drop(release_guard);

        let err = task.await.unwrap();
        assert!(
            matches!(err, Some(HarnessError::AuthorityChanged)),
            "expected AuthorityChanged, got {err:?}"
        );
        assert!(
            !committed.load(Ordering::Relaxed),
            "authority change before spawn must leave committed false"
        );
        assert_eq!(supervisor.spawned_total(), 0);
        pool.shutdown().await;
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_ri_launch_error_redacts_fleet_home() {
        let dir = crate::test_tempdir::tempdir().unwrap();
        let home = dir.path().join("secret-fleet-home");
        let bin_dir = home.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let ri_exe = bin_dir.join("ri.exe");
        std::fs::write(&ri_exe, b"not-a-valid-win32-image").unwrap();

        let supervisor = Supervisor::new();
        let pool = test_pool(supervisor);
        let ri = Arc::new(AcpAgentConfig::ri(&ri_exe, &home));
        let calls_before = crate::plugin_dir::home_forms_thread_calls();
        let err = pool.acquire(test_placement(&ri, None)).await.err();
        let calls_after = crate::plugin_dir::home_forms_thread_calls();
        assert_eq!(
            calls_after, calls_before,
            "spawn-error redaction must not walk disk on the pool-lock thread"
        );
        let Some(HarnessError::Launch { program, message }) = err else {
            panic!("expected Launch error, got {err:?}");
        };
        let home_str = home.to_string_lossy().into_owned();
        assert!(
            program.contains("$FLEET_HOME")
                && !program.contains(&home_str)
                && !program.contains("secret-fleet-home"),
            "program must mask fleet home: {program}"
        );
        assert!(
            !message.contains(&home_str) && !message.contains("secret-fleet-home"),
            "launch diagnostic must mask fleet home: {message}"
        );
        pool.shutdown().await;
    }
}
