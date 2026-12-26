//! [`AcpDriver`]: the [`HarnessDriver`] for Agent Client Protocol agents.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::{CloseSessionRequest, SessionId as AcpSessionId};
use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::acp_lifecycle::{BINDING_CONFLICT, Namespace, NativeKey, NativeStore};
use fleet_core::capabilities::{ModelInfo, SelectOptionInfo, UsageReporting};
use fleet_core::endpoint::EndpointApi;
use fleet_core::model::{HarnessKind, PermissionMode};
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV, SESSION_ID_ENV};
use fleet_core::{Capabilities, EndpointId, OperationId, SessionId, Timestamp};
use fleet_harness::acp::{AcpFailure, ForkDiscard};
use fleet_harness::agent_build::{reserved_var, retired_path_edit, valid_path_entry};
use fleet_harness::endpoint::{GatewayEnvNames, ResolvedAuth, ResolvedEndpoint};
use fleet_harness::spi::SelectTemplate;
use fleet_harness::{
    AgentInfo, EventSink, HarnessDriver, HarnessError, HarnessSession, ListChanged, SessionSpec,
};
use fleet_proc::{ShutdownLadder, Supervisor};
use parking_lot::Mutex;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::agents::{AcpAgentConfig, EndpointEnvMapping};
use crate::catalog::Catalog;
use crate::connection::AgentCaps;
use crate::env::InheritedEnv;
use crate::lifecycle::{
    ADMISSION_TIMEOUT, BoundJournal, Lifecycle, STORE_TIMEOUT, Settlement, SettlementOutcome,
};
use crate::pool::{Placement, Pool, PoolConfig};
use crate::session::{self, Advertised, Tuning};

/// Default idle time before an empty agent process is shut down.
pub const DEFAULT_IDLE_TTL: Duration = Duration::from_secs(300);

/// Default time one session's full inbox may hold up the connection's
/// dispatch loop before the session is dropped.
pub const DEFAULT_STALL_TIMEOUT: Duration = Duration::from_secs(10);

/// Driver configuration.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AcpDriverConfig {
    /// Configured agents, selected by `HarnessRef::agent`.
    pub agents: Vec<AcpAgentConfig>,
    /// Agent used when a session names none (`None` = the only configured
    /// agent, if there is exactly one).
    pub default_agent: Option<CompactString>,
    /// Idle time before an agent process with no sessions is shut down.
    pub idle_ttl: Duration,
    /// Bound on process start + `initialize`.
    pub init_timeout: Duration,
    /// Bound on `session/new`, `session/load`, `session/resume`.
    pub new_session_timeout: Duration,
    /// Bound on the advertised `/compact` prompt.
    pub compact_timeout: Duration,
    /// How long a turn may linger after `session/cancel` before fleet ends
    /// it as `Interrupted` on its own.
    pub cancel_grace: Duration,
    /// Bound on `session/close`.
    pub close_timeout: Duration,
    /// Surface `session/load` replay as transcript items. Off by default: the
    /// daemon already holds the history and replay would duplicate it. When
    /// on, the daemon must keep draining the session's event stream while
    /// `open` is still running (the replay is emitted during it).
    pub emit_replay: bool,
    /// How long a session whose inbox stays full may hold up the shared
    /// connection (and so every other session on that agent process) before
    /// it is dropped: the session fails with a clear error and the agent is
    /// told to cancel and close it.
    pub stall_timeout: Duration,
    /// Shutdown ladder for agent processes.
    pub ladder: ShutdownLadder,
    /// Process supervisor; `None` creates a private one.
    pub supervisor: Option<Supervisor>,
}

impl Default for AcpDriverConfig {
    fn default() -> Self {
        Self {
            agents: Vec::new(),
            default_agent: None,
            idle_ttl: DEFAULT_IDLE_TTL,
            init_timeout: Duration::from_secs(60),
            new_session_timeout: Duration::from_secs(120),
            compact_timeout: Duration::from_secs(120),
            cancel_grace: Duration::from_secs(30),
            close_timeout: Duration::from_secs(5),
            emit_replay: false,
            stall_timeout: DEFAULT_STALL_TIMEOUT,
            ladder: ShutdownLadder::default(),
            supervisor: None,
        }
    }
}

impl AcpDriverConfig {
    /// An empty configuration with default limits.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds an agent.
    #[must_use]
    pub fn agent(mut self, agent: AcpAgentConfig) -> Self {
        self.agents.push(agent);
        self
    }

    /// Sets the default agent id.
    #[must_use]
    pub fn default_agent(mut self, id: impl Into<CompactString>) -> Self {
        self.default_agent = Some(id.into());
        self
    }

    /// Sets the idle shutdown time.
    #[must_use]
    pub fn idle_ttl(mut self, ttl: Duration) -> Self {
        self.idle_ttl = ttl;
        self
    }

    /// Uses a shared process supervisor.
    #[must_use]
    pub fn supervisor(mut self, supervisor: Supervisor) -> Self {
        self.supervisor = Some(supervisor);
        self
    }

    /// Sets the cancel grace period.
    #[must_use]
    pub fn cancel_grace(mut self, grace: Duration) -> Self {
        self.cancel_grace = grace;
        self
    }

    /// Sets the process shutdown ladder.
    #[must_use]
    pub fn ladder(mut self, ladder: ShutdownLadder) -> Self {
        self.ladder = ladder;
        self
    }

    /// Sets the stall timeout.
    #[must_use]
    pub fn stall_timeout(mut self, timeout: Duration) -> Self {
        self.stall_timeout = timeout;
        self
    }

    /// Surfaces `session/load` replay as items on isolated streams, subject
    /// to a separate bound on queued replay frames and bytes.
    #[must_use]
    pub fn emit_replay(mut self, emit: bool) -> Self {
        self.emit_replay = emit;
        self
    }
}

/// Runs ACP agents in a process pool, with one active session per process.
#[derive(Debug)]
pub struct AcpDriver {
    agents: HashMap<CompactString, Arc<AcpAgentConfig>>,
    default_agent: Option<CompactString>,
    pool: Pool,
    tuning: Tuning,
    lifecycle: Arc<Lifecycle>,
    /// What each agent advertised the last time a process initialized.
    learned: Mutex<HashMap<CompactString, AgentCaps>>,
    /// The models and reasoning efforts each agent offered the last session
    /// that opened (a session setting in ACP: nothing is known before one
    /// has).
    offers: Mutex<HashMap<(CompactString, Option<EndpointId>), Offers>>,
    /// The daemon's "what `list_harnesses` answers changed" callback.
    changed: Arc<Changed>,
    catalog: Catalog,
}

/// The registered [`ListChanged`] callback, if any.
#[derive(Default)]
pub(crate) struct Changed(Mutex<Option<ListChanged>>);

impl std::fmt::Debug for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.lock().is_some() {
            "Changed(registered)"
        } else {
            "Changed(none)"
        })
    }
}

impl Changed {
    pub(crate) fn set(&self, changed: ListChanged) {
        *self.0.lock() = Some(changed);
    }

    /// Calls the callback (outside the lock).
    pub(crate) fn notify(&self) {
        let callback = self.0.lock().clone();
        if let Some(callback) = callback {
            callback();
        }
    }
}

/// What an agent's session said it can choose between.
#[derive(Debug, Default)]
struct Offers {
    catalog: CancellationToken,
    models: Vec<ModelInfo>,
    effort: bool,
    advertised_selects: bool,
    selects: Option<Vec<SelectOptionInfo>>,
}

fn offer_key(
    agent: &AcpAgentConfig,
    endpoint: Option<EndpointId>,
) -> (CompactString, Option<EndpointId>) {
    let endpoint = endpoint.filter(|_| agent.env_from_endpoint == Some(EndpointEnvMapping::Gemini));
    (agent.id.clone(), endpoint)
}

impl AcpDriver {
    fn record_offers(
        &self,
        agent: &AcpAgentConfig,
        endpoint: Option<EndpointId>,
        catalog: CancellationToken,
        advertised: Advertised,
    ) -> bool {
        let Advertised {
            models,
            selects,
            effort,
            defaults_known,
        } = advertised;
        let key = offer_key(agent, endpoint);
        let mut offers = self.offers.lock();
        if catalog.is_cancelled() {
            return false;
        }
        offers.retain(|_, offers| {
            !offers.catalog.is_cancelled() || !offers.models.is_empty() || offers.effort
        });
        let mut changed = false;
        if !models.is_empty() || effort {
            let current = offers.entry(key).or_default();
            if !models.is_empty() && (defaults_known || current.models.is_empty()) {
                changed = current.models != models || current.effort != effort;
                current.models = models;
                current.effort = effort;
            } else if effort && !current.effort {
                current.effort = true;
                changed = true;
            }
        }
        let key = (agent.id.clone(), endpoint);
        if let Some(mut selects) = selects {
            let current = offers.entry(key).or_default();
            if current.catalog.is_cancelled() {
                current.selects = None;
                current.advertised_selects = false;
            }
            current.catalog = catalog;
            if !defaults_known {
                for option in &mut selects {
                    option.default_value = current
                        .selects
                        .iter()
                        .flatten()
                        .find(|old| old.id == option.id)
                        .and_then(|old| old.default_value.as_ref())
                        .filter(|default| option.values.iter().any(|value| &value.id == *default))
                        .cloned();
                }
            }
            changed |= current.selects.as_ref().map_or_else(
                || !selects.is_empty() || agent.catalog_command.is_some(),
                |old| old != &selects,
            );
            current.advertised_selects |= !selects.is_empty();
            current.selects = Some(selects);
        }
        changed
    }

    /// Creates a driver. Must be called within a Tokio runtime only when
    /// sessions are opened; construction itself spawns nothing.
    #[must_use]
    pub fn new(config: AcpDriverConfig) -> Self {
        let AcpDriverConfig {
            agents,
            default_agent,
            idle_ttl,
            init_timeout,
            new_session_timeout,
            compact_timeout,
            cancel_grace,
            close_timeout,
            emit_replay,
            stall_timeout,
            ladder,
            supervisor,
        } = config;
        let default_agent = default_agent.or_else(|| {
            let mut eligible = agents.iter().filter(|agent| {
                agent.antigravity_preset
                    != Some(fleet_core::endpoint::AntigravityPreset::AutoRegistered)
            });
            let only = eligible.next()?;
            eligible.next().is_none().then(|| only.id.clone())
        });
        let agents: HashMap<_, _> = agents
            .into_iter()
            .map(|mut agent| {
                let routed = agent.routed.as_deref().unwrap_or(&agent);
                if agent.required_account_proxy.is_some()
                    && !valid_proxy_url_mapping(routed, cfg!(windows))
                    && agent.unavailable_reason.is_none()
                {
                    agent.unavailable_reason = Some(REQUIRED_PROXY_URL_MAPPING.into());
                }
                (agent.id.clone(), Arc::new(agent))
            })
            .collect();
        for agent in agents
            .values()
            .filter(|agent| agent.peer_request_window_configured)
        {
            tracing::warn!(agent = %agent.id, "peer_request_window is not supported; using one session per process");
        }
        let supervisor = supervisor.unwrap_or_default();
        Self {
            agents,
            default_agent,
            catalog: Catalog::new(supervisor.clone()),
            pool: Pool::new(
                supervisor,
                PoolConfig {
                    idle_ttl,
                    init_timeout,
                    stall_timeout,
                    ladder,
                },
            ),
            tuning: Tuning {
                new_session_timeout,
                compact_timeout,
                cancel_grace,
                close_timeout,
                emit_replay,
            },
            learned: Mutex::new(HashMap::new()),
            lifecycle: Arc::default(),
            offers: Mutex::new(HashMap::new()),
            changed: Arc::default(),
        }
    }

    #[cfg(feature = "test-support")]
    pub fn catalog_tasks(&self) -> usize {
        self.catalog.task_count()
    }

    /// Live agent processes currently pooled.
    #[must_use]
    pub fn process_count(&self) -> usize {
        self.pool.process_count()
    }

    /// What `agent` advertised when a process last initialized, if any has.
    #[must_use]
    pub fn advertised_caps(&self, agent: &str) -> Option<AgentCaps> {
        self.learned.lock().get(agent).cloned()
    }

    fn configured_agent(&self, agent: Option<&str>) -> Result<&Arc<AcpAgentConfig>, HarnessError> {
        let id = agent.or(self.default_agent.as_deref());
        let Some(id) = id else {
            return Err(HarnessError::Launch {
                program: "acp".to_owned(),
                message: "no ACP agent selected and no default agent configured".to_owned(),
            });
        };
        self.agents.get(id).ok_or_else(|| HarnessError::Launch {
            program: id.to_owned(),
            message: "unknown ACP agent id".to_owned(),
        })
    }

    fn resolve(&self, agent: Option<&str>) -> Result<&Arc<AcpAgentConfig>, HarnessError> {
        let agent = self.configured_agent(agent)?;
        if let Some(reason) = &agent.unavailable_reason {
            return Err(HarnessError::Unavailable(reason.clone()));
        }
        Ok(agent)
    }

    async fn close_fork_child(
        &self,
        source: &fleet_core::model::Session,
        native: &fleet_core::model::NativeRef,
        launch: &fleet_harness::spi::ForkLaunch<'_>,
        discard: Option<ForkDiscard<'_>>,
    ) -> Result<(), HarnessError> {
        let endpoint = launch.endpoint;
        if source.endpoint.is_some() && endpoint.is_none() {
            return Err(HarnessError::Unsupported(
                "the fork child's endpoint is unavailable",
            ));
        }
        let id = native
            .id
            .as_ref()
            .ok_or(HarnessError::Unsupported("fork has no session id"))?;
        let agent = self.resolve(source.harness.agent.as_deref())?;
        let key = NativeKey {
            namespace: Namespace {
                agent: agent.id.to_string(),
                store: NativeStore::for_route(&agent.id, endpoint.is_some()),
            },
            native_id: id.clone(),
        };
        if discard.is_some_and(|discard| &key != discard.target) {
            return Err(HarnessError::Protocol(
                "ACP fork discard route changed".into(),
            ));
        }
        let _claim = self.lifecycle.created(key)?;
        let required = agent.required_account_proxy.is_some();
        let agent = endpoint.and(agent.routed.as_ref()).unwrap_or(agent);
        let slot = self
            .pool
            .acquire_checked(
                Placement {
                    agent,
                    routed: endpoint.is_some(),
                    mode: source.reopen_mode(),
                    env: launch_env(agent, endpoint, launch.env, required)?,
                    inherited: InheritedEnv::resolve(launch.env_inherit, &agent.env_inherit),
                    plugins: None,
                    native: Some(id),
                    deadline: tokio::time::Instant::now() + self.tuning.new_session_timeout,
                    model_choice: None,
                },
                launch.check_open.as_ref(),
            )
            .await?;
        let up = slot.connection().wait_ready().await?;
        if !up.caps.close {
            return Err(HarnessError::Unsupported("agent cannot close a fork child"));
        }
        session::discard_fork_child(
            &slot,
            &up.cx,
            AcpSessionId::new(id.clone()),
            self.tuning.close_timeout,
            discard,
        )
        .await
    }
}

/// Capabilities of `config`: conservative static knowledge until the agent
/// has said what it supports, then what it advertised in `initialize`.
pub(crate) fn capabilities_for(
    config: &AcpAgentConfig,
    learned: Option<&AgentCaps>,
) -> Capabilities {
    Capabilities {
        interrupt: true,
        steer_mid_turn: !config.require_model
            && config.legacy_steer()
            && !learned.is_some_and(|caps| caps.steer),
        compact: config.compact_by_command,
        resume: learned.map_or(config.known.resume, AgentCaps::can_resume),
        fork: learned.is_some_and(|c| c.fork),
        mcp_stdio: true,
        mcp_http: learned.map_or(config.known.mcp_http, |c| c.mcp_http),
        plan_updates: true,
        model_select: config.known.model_select,
        plugins: config.claude_code_plugins || config.agents_dir_plugins.is_some(),
        endpoint_routing: config.env_from_endpoint.is_some(),
        // Every ACP agent takes `resource_link` blocks; images go inline
        // only to an agent that advertised `promptCapabilities.image`.
        attachments: true,
        image_input: learned.is_some_and(|c| c.image),
        system_prompt: learned.map_or(config.known.system_prompt, |c| {
            c.system_prompt_meta.is_some()
        }),
        usage: UsageReporting::PerTurn,
        permission_modes: config.permission_modes.clone(),
        sessions_per_process: config.effective_sessions_per_process(),
        ..Capabilities::default()
    }
}

const REQUIRED_PROXY_URL_MAPPING: &str = "required proxy needs an endpoint URL mapping";

fn valid_proxy_url_mapping(agent: &AcpAgentConfig, windows: bool) -> bool {
    agent
        .env_from_endpoint
        .as_ref()
        .is_some_and(|mapping| valid_proxy_mapping(mapping, windows, None))
}

impl EndpointEnvMapping {
    #[must_use]
    pub fn valid_for_required_proxy(&self, env_key: Option<&str>) -> bool {
        valid_proxy_mapping(self, cfg!(windows), env_key)
    }
}

fn valid_proxy_mapping(mapping: &EndpointEnvMapping, windows: bool, env_key: Option<&str>) -> bool {
    match mapping {
        EndpointEnvMapping::Vars {
            base_url,
            bearer,
            api_key,
        } => {
            let valid = |name: &str| {
                let mut bytes = name.bytes();
                bytes
                    .next()
                    .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
                    && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                    && {
                        let folded = windows.then(|| name.to_ascii_uppercase());
                        let key = folded.as_deref().unwrap_or(name);
                        !reserved_var(key)
                            && !matches!(
                                key,
                                SESSION_HOME_ENV | SESSION_CREDENTIAL_ENV | SESSION_ID_ENV
                            )
                    }
            };
            let Some(url) = base_url.as_deref().filter(|name| valid(name)) else {
                return false;
            };
            [bearer, api_key].into_iter().flatten().all(|name| {
                valid(name) && url != name.as_str() && (!windows || !url.eq_ignore_ascii_case(name))
            }) && env_key.is_none_or(|key| {
                key == "PATH" || (windows && key.eq_ignore_ascii_case("PATH")) || valid(key)
            })
        }
        _ => true,
    }
}

fn check_launch_mode(agent: &AcpAgentConfig, mode: PermissionMode) -> Result<(), HarnessError> {
    if mode != PermissionMode::FullAccess {
        if agent.ri_fleet_home.is_some() {
            return Err(HarnessError::Unsupported("ri requires Full Access"));
        }
        if agent.permission_modes.as_slice() == [PermissionMode::FullAccess] {
            return Err(HarnessError::Unsupported("ACP agent requires Full Access"));
        }
    }
    Ok(())
}

/// The environment edits that distinguish one agent process from another for
/// this session. Required routing takes precedence over session edits.
pub(crate) fn launch_env(
    agent: &AcpAgentConfig,
    endpoint: Option<&ResolvedEndpoint>,
    edits: &[(String, Option<String>)],
    required: bool,
) -> Result<Vec<(String, Option<String>)>, HarnessError> {
    if required && (endpoint.is_none() || !valid_proxy_url_mapping(agent, cfg!(windows))) {
        return Err(HarnessError::Unsupported(REQUIRED_PROXY_URL_MAPPING));
    }
    let mut env = Vec::new();
    let gemini = agent.env_from_endpoint == Some(EndpointEnvMapping::Gemini);
    if !gemini && let Some(endpoint) = endpoint {
        if agent.ri_fleet_home.is_some() && endpoint.api != EndpointApi::OpenAiChat {
            return Err(HarnessError::Unsupported(
                "ri requires an OpenAI Chat endpoint",
            ));
        }
        if agent.ri_fleet_home.is_some() && !endpoint.headers.is_empty() {
            return Err(HarnessError::Unsupported(
                "ri requires a gateway route for OpenAI Chat endpoints with static headers.",
            ));
        }
        // Starting an unrouted process for a session that asked for routing
        // would silently use the wrong account.
        let mapping = agent
            .env_from_endpoint
            .as_ref()
            .ok_or(HarnessError::Unsupported(
                "this ACP agent has no endpoint mapping",
            ))?;
        env.extend(mapping.env_edits(endpoint));
    }
    let route_len = env.len();
    let agent_path = agent
        .env
        .iter()
        .rfind(|(k, _)| crate::env::env_key_eq(k, "PATH"))
        .map(|(_, v)| v);
    let ferric_bin = edits
        .iter()
        .rfind(|(key, _)| crate::env::env_key_eq(key, "FERRIC_HOME"))
        .and_then(|(_, value)| value.as_deref())
        .map(|home| std::path::Path::new(home).join("bin"));
    for (key, value) in edits {
        let is_path = crate::env::env_key_eq(key, "PATH");
        let value = match (is_path, value, agent_path, ferric_bin.as_ref()) {
            (true, Some(path), Some(agent_path), Some(bin)) => {
                let dirs: Vec<_> = std::env::split_paths(agent_path).collect();
                if !dirs.iter().all(|entry| valid_path_entry(entry)) {
                    return Err(HarnessError::Unavailable(
                        "Custom ACP PATH has an empty, relative, or old build-guard entry".into(),
                    ));
                }
                let dirs = dirs.into_iter().chain(std::env::split_paths(path));
                let path = std::env::join_paths(
                    std::iter::once(bin.clone()).chain(dirs.filter(|dir| dir != bin)),
                )
                .ok()
                .and_then(|path| path.into_string().ok())
                .ok_or_else(|| HarnessError::Unavailable("Cannot join custom ACP PATH".into()))?;
                Some(path)
            }
            (true, _, Some(_), None) => continue,
            _ => value.clone(),
        };
        env.push((key.clone(), value));
    }
    if ferric_bin.is_none() {
        env.extend(agent_path.and_then(|path| retired_path_edit(path.as_ref())));
    }
    if gemini && let Some(endpoint) = endpoint {
        if endpoint.api != EndpointApi::Gemini || matches!(endpoint.auth, ResolvedAuth::None) {
            return Err(HarnessError::Unsupported(
                "Antigravity requires a Gemini endpoint",
            ));
        }
        env.extend(EndpointEnvMapping::Gemini.env_edits(endpoint));
    }
    if required {
        env.rotate_left(route_len);
    }
    Ok(env)
}

#[async_trait]
impl HarnessDriver for AcpDriver {
    fn uses_acp_journal(&self) -> bool {
        true
    }

    async fn retry_acp_close(
        &self,
        mut spec: SessionSpec,
        key: NativeKey,
        previous: OperationId,
    ) -> Result<(), HarnessError> {
        let deadline = tokio::time::Instant::now() + ADMISSION_TIMEOUT;
        let claim = self.lifecycle.restore(key.clone(), deadline).await?;
        claim.closing();
        let configured = self.resolve(Some(&key.namespace.agent))?;
        let routed = spec.endpoint.as_ref().and(configured.routed.as_ref());
        if key.namespace.store != NativeStore::for_route(&configured.id, routed.is_some()) {
            return Err(HarnessError::Unavailable(BINDING_CONFLICT.into()));
        }
        let agent = routed.unwrap_or(configured);
        check_launch_mode(agent, spec.permission_mode)?;
        let launch = agent.ri_launch(&mut spec.cwd).await?.map(Arc::new);
        let agent = launch.as_ref().unwrap_or(agent);
        let journal = spec
            .acp_journal
            .as_ref()
            .ok_or(HarnessError::Unsupported("ACP native close recovery"))?;
        let required = configured.required_account_proxy.is_some();
        let env = launch_env(agent, spec.endpoint.as_ref(), &spec.env, required)?;
        let inherited = InheritedEnv::resolve(&spec.env_inherit, &agent.env_inherit);
        let slot = self
            .pool
            .acquire_checked(
                Placement {
                    agent,
                    routed: spec.endpoint.is_some(),
                    mode: spec.permission_mode,
                    env,
                    inherited,
                    plugins: None,
                    native: Some(&key.native_id),
                    deadline,
                    model_choice: None,
                },
                spec.check_open.as_ref(),
            )
            .await?;
        let connection = slot.connection();
        let _work = connection.router.begin_work()?;
        let wire = connection
            .publications
            .as_deref()
            .ok_or(HarnessError::Closed)?;
        let native = slot.register_native(&key.native_id, Ok)?;
        if let Some(on_process) = &spec.on_process {
            on_process(connection.pid());
        }
        let up = tokio::time::timeout_at(
            deadline.min(tokio::time::Instant::now() + Duration::from_secs(10)),
            connection.wait_ready(),
        )
        .await
        .map_err(|_| HarnessError::Timeout("prepare ACP native close retry"))??;
        if !up.caps.close {
            return Err(HarnessError::Unsupported("session/close"));
        }
        let attempt = OperationId::new();
        let mut settlement = Settlement::new(Arc::clone(journal), key.clone(), attempt);
        let reply_limit = self.tuning.close_timeout.min(Duration::from_secs(5));
        let wall = Timestamp::now().0.saturating_add(
            i64::try_from((STORE_TIMEOUT + reply_limit + STORE_TIMEOUT).as_millis())
                .unwrap_or(i64::MAX),
        );
        let begin = tokio::time::timeout_at(
            deadline.min(tokio::time::Instant::now() + STORE_TIMEOUT),
            journal.begin_retry(&key, previous, attempt, Timestamp(wall)),
        )
        .await;
        if let Ok(result) = begin {
            result?;
        } else {
            let _ = settlement.commit(deadline).await;
            return Err(HarnessError::Timeout("commit ACP native close retry"));
        }
        let reply_deadline =
            connection.control_deadline(deadline.min(tokio::time::Instant::now() + reply_limit));
        if tokio::time::Instant::now() >= reply_deadline {
            let _ = settlement.commit(deadline).await;
            return Err(HarnessError::Timeout("dispatch ACP native close retry"));
        }
        let close = up
            .cx
            .prepare_request(CloseSessionRequest::new(AcpSessionId::new(
                key.native_id.as_str(),
            )));
        let Some(handoff) = wire.track_unrouted_close(close.raw_id(), native, reply_deadline)
        else {
            let _ = settlement.commit(deadline).await;
            return Err(HarnessError::Closed);
        };
        settlement.track_dispatch(handoff.dispatch_proof());
        settlement.outcome(SettlementOutcome::Close(
            Err(AcpFailure {
                reason: "ACP native close retry did not confirm an outcome".into(),
                settled: false,
            }),
            deadline.into_std(),
        ));
        let result = tokio::time::timeout_at(reply_deadline, close.block_task()).await;
        if settlement.is_unsent() {
            settlement.commit(deadline).await?;
            return Err(HarnessError::Unavailable(
                "ACP native close retry was not sent; retry Stop".into(),
            ));
        }
        let mut outcome = close_retry_outcome(
            result.as_ref().ok(),
            tokio::time::Instant::now() < reply_deadline,
        );
        if let Err(failure) = &mut outcome {
            if !failure.settled && connection.is_dead() {
                failure.settled = matches!(
                    tokio::time::timeout_at(reply_deadline, connection.wait_history_process_exit())
                        .await,
                    Ok(true)
                );
            }
            failure.reason.push_str(if failure.settled {
                "; retry Stop to confirm the native close"
            } else {
                "; retry Stop after the adapter proves the earlier close has settled"
            });
        }
        let failure = outcome.as_ref().err().map(|report| report.reason.clone());
        let commit_before = deadline.min(tokio::time::Instant::now() + STORE_TIMEOUT);
        settlement.outcome(SettlementOutcome::Close(outcome, commit_before.into_std()));
        settlement.commit(commit_before).await?;
        failure.map_or(Ok(()), |reason| Err(HarnessError::Unavailable(reason)))
    }

    fn set_gateway_env_names(&self, names: GatewayEnvNames) -> Result<(), HarnessError> {
        self.pool.gateway_env().bind(&names)
    }

    async fn discard_fork(
        &self,
        source: &fleet_core::model::Session,
        native: &fleet_core::model::NativeRef,
        launch: fleet_harness::spi::ForkLaunch<'_>,
    ) -> Result<(), HarnessError> {
        self.close_fork_child(source, native, &launch, None).await
    }

    async fn discard_acp_fork(
        &self,
        source: &fleet_core::model::Session,
        native: &fleet_core::model::NativeRef,
        launch: fleet_harness::spi::ForkLaunch<'_>,
        discard: ForkDiscard<'_>,
    ) -> Result<(), HarnessError> {
        self.close_fork_child(source, native, &launch, Some(discard))
            .await
    }

    fn kind(&self) -> HarnessKind {
        HarnessKind::Acp
    }

    fn required_account_proxy(&self, agent: Option<&str>) -> Option<(EndpointApi, Option<&str>)> {
        let config = self.configured_agent(agent).ok()?;
        let (api, default) = config.required_account_proxy.as_ref()?;
        Some((*api, default.as_deref()))
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.capabilities_for_route(agent, None)
    }

    fn capabilities_for_route(
        &self,
        agent: Option<&str>,
        endpoint: Option<EndpointId>,
    ) -> Capabilities {
        let Ok(config) = self.configured_agent(agent) else {
            return Capabilities {
                sessions_per_process: 1,
                ..Capabilities::default()
            };
        };
        let learned = self.learned.lock().get(&config.id).cloned();
        let mut caps = capabilities_for(config, learned.as_ref());
        caps.reasoning_effort = self
            .offers
            .lock()
            .get(&offer_key(config, endpoint))
            .is_some_and(|offers| offers.effort);
        caps
    }

    async fn models(&self, agent: Option<&str>) -> Vec<ModelInfo> {
        self.models_for_route(agent, None).await
    }

    async fn models_for_route(
        &self,
        agent: Option<&str>,
        endpoint: Option<EndpointId>,
    ) -> Vec<ModelInfo> {
        let Ok(config) = self.resolve(agent) else {
            return Vec::new();
        };
        self.offers
            .lock()
            .get(&offer_key(config, endpoint))
            .map(|offers| offers.models.clone())
            .unwrap_or_default()
    }

    fn warm_select_catalog(&self, agent: &str) {
        if let Ok(config) = self.resolve(Some(agent)) {
            self.catalog.warm(config, self.changed.clone());
        }
    }

    fn select_templates(&self, agent: &str) -> Vec<SelectTemplate> {
        self.agents
            .get(agent)
            .and_then(|config| self.catalog.get(config))
            .unwrap_or_default()
    }

    fn observed_select_options(
        &self,
        agent: Option<&str>,
        endpoint: Option<EndpointId>,
    ) -> Option<Vec<SelectOptionInfo>> {
        let config = self.resolve(agent).ok()?;
        self.offers
            .lock()
            .get(&(config.id.clone(), endpoint))
            .filter(|offers| !offers.catalog.is_cancelled())
            .and_then(|offers| offers.selects.clone())
    }

    fn catalog_routes(&self, agent: &str) -> Option<Vec<EndpointId>> {
        let config = self.agents.get(agent)?;
        let mut routes: Vec<_> = self
            .offers
            .lock()
            .iter()
            .filter(|((id, _), offers)| {
                id == agent
                    && ((!offers.catalog.is_cancelled()
                        && (config.catalog_command.is_some() || offers.advertised_selects))
                        || !offers.models.is_empty()
                        || offers.effort)
            })
            .filter_map(|((_, endpoint), _)| *endpoint)
            .collect();
        routes.sort_unstable();
        (config.env_from_endpoint == Some(EndpointEnvMapping::Gemini) || !routes.is_empty())
            .then_some(routes)
    }

    fn shares_route_models(&self, agent: &str) -> bool {
        self.resolve(Some(agent))
            .is_ok_and(|config| config.env_from_endpoint != Some(EndpointEnvMapping::Gemini))
    }

    /// `session/load` restores the conversation under the agent's saved
    /// selectors, and an ACP selector always holds a value: a restart that
    /// names nothing keeps whatever the agent restored, so a reset selects the
    /// agent's own defaults explicitly.
    fn resume_keeps_settings(&self, _agent: Option<&str>) -> bool {
        true
    }

    fn confirms_settings(&self, agent: Option<&str>) -> bool {
        self.resolve(agent).is_ok_and(|config| config.require_model)
    }

    fn on_list_changed(&self, changed: ListChanged) {
        self.changed.set(changed);
    }

    fn agents(&self) -> Vec<AgentInfo> {
        let mut agents: Vec<AgentInfo> = self
            .agents
            .values()
            .map(|a| AgentInfo {
                id: a.id.to_string(),
                display_name: a.display_name.clone(),
                unavailable_reason: a.unavailable_reason.clone(),
                antigravity_preset: a.antigravity_preset,
            })
            .collect();
        agents.sort_by(|a, b| a.id.cmp(&b.id));
        agents
    }

    fn default_agent(&self) -> Option<String> {
        self.default_agent.as_ref().map(ToString::to_string)
    }

    async fn open(
        &self,
        mut spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let configured = self.resolve(spec.harness.agent.as_deref())?;
        let routed = spec.endpoint.as_ref().and(configured.routed.as_ref());
        let agent = routed.unwrap_or(configured);
        check_launch_mode(agent, spec.permission_mode)?;
        let launch = agent.ri_launch(&mut spec.cwd).await?.map(Arc::new);
        let agent = launch.as_ref().unwrap_or(agent);
        let namespace = Namespace {
            agent: configured.id.to_string(),
            store: NativeStore::for_route(&configured.id, routed.is_some()),
        };
        let gate_deadline = tokio::time::Instant::now() + ADMISSION_TIMEOUT;
        let mut generation = None;
        let mut fork = None;
        let mut claim = None;
        if let Some(native) = spec.resume.as_ref().filter(|native| native.id.is_some()) {
            let conflict = || HarnessError::Unavailable(BINDING_CONFLICT.into());
            let continuing = matches!(spec.resume_mode, fleet_harness::ResumeMode::Continue);
            let mut source_journal = None;
            let key = if let Some(journal) = &spec.acp_journal {
                let owner = if continuing {
                    spec.session
                } else {
                    journal.fork_source().ok_or_else(conflict)?
                };
                let saved = tokio::time::timeout_at(gate_deadline, journal.binding(owner))
                    .await
                    .map_err(|_| HarnessError::Timeout("read ACP native binding"))??
                    .ok_or_else(conflict)?;
                if native.id.as_deref() != Some(saved.key.native_id.as_str())
                    || saved.key.namespace != namespace
                {
                    return Err(conflict());
                }
                if continuing {
                    generation = Some(saved.generation);
                } else {
                    source_journal = Some(BoundJournal {
                        journal: Arc::clone(journal),
                        session: owner,
                        key: saved.key.clone(),
                        generation: Some(saved.generation),
                    });
                }
                saved.key
            } else {
                NativeKey::for_ref(native, Some(namespace.clone()))
                    .filter(|key| key.namespace == namespace)
                    .ok_or_else(conflict)?
            };
            if continuing {
                if self.pool.has_live_native(&configured.id, &key.native_id) {
                    return Err(HarnessError::Busy);
                }
                claim = Some(self.lifecycle.restore(key, gate_deadline).await?);
            } else {
                fork = Some(session::ForkOpen {
                    claim: Arc::new(self.lifecycle.fork(key, gate_deadline).await?),
                    journal: source_journal,
                });
            }
        }
        let required = configured.required_account_proxy.is_some();
        let env = launch_env(agent, spec.endpoint.as_ref(), &spec.env, required)?;
        let inherited = InheritedEnv::resolve(&spec.env_inherit, &agent.env_inherit);
        // `agy` reads plugins per workspace folder set: the folder is
        // prepared first, and one process serves sessions that send the same
        // folder (or none), never a mix.
        let prepared = session::prepare_plugins(&spec, agent).await;
        let admitted = tokio::time::Instant::now();
        let open_deadline = admitted + Duration::from_secs(120);
        let placement_deadline = (admitted + self.tuning.new_session_timeout).min(open_deadline);
        let native = claim.as_ref().map(|claim| claim.key().native_id.as_str());
        let (slot, ingress, _restore_work) = loop {
            if tokio::time::Instant::now() >= placement_deadline {
                return Err(HarnessError::Timeout("ACP connection admission"));
            }
            let slot = self
                .pool
                .acquire_with_open_id(
                    Placement {
                        agent,
                        routed: spec.endpoint.is_some(),
                        mode: spec.permission_mode,
                        env: env.clone(),
                        inherited: inherited.clone(),
                        plugins: session::sent_folder(&prepared),
                        native,
                        deadline: placement_deadline,
                        model_choice: (agent.require_model
                            && spec.model_hold.as_ref().is_some_and(|hold| hold.chosen))
                        .then_some(&sink),
                    },
                    spec.launch_check().as_ref(),
                    Some(spec.session),
                    spec.credential.as_ref(),
                )
                .await?;
            let conn = slot.connection();
            if let (Some(cleaner), Some(endpoint)) = (&conn.publications, &spec.endpoint) {
                cleaner.learn(&endpoint.auth);
            }
            let step = OpenStep::new("initialize", spec.session);
            let ready = tokio::time::timeout_at(open_deadline, conn.wait_ready())
                .await
                .unwrap_or(Err(HarnessError::Timeout("initialize ACP connection")));
            step.finish(&ready);
            ready?;
            if let Some((_, committed)) = &spec.open_authority {
                committed.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            if agent.ri_fleet_home.is_some() {
                spec.ensure_can_open()?;
            }
            if claim.is_some() {
                let work = conn.router.work_until(open_deadline).await?;
                break (slot, None, Some(work));
            }
            let connection = Arc::clone(conn);
            let retire: Arc<dyn Fn() + Send + Sync> =
                Arc::new(move || connection.retire_provisional());
            let result = if fork.is_some() {
                conn.router.begin_fork(open_deadline, Some(retire)).await
            } else {
                conn.router.begin_new(open_deadline, Some(retire)).await
            };
            match result {
                Ok(ingress) => break (slot, Some(ingress), None),
                Err(HarnessError::Busy) => tokio::task::yield_now().await,
                Err(error) => return Err(error),
            }
        };
        let conn = Arc::clone(slot.connection());
        if let Some(on_process) = &spec.on_process {
            on_process(conn.pid());
        }
        let endpoint = spec.endpoint_id;
        let catalog = spec.endpoint_catalog.clone().unwrap_or_default();
        let result = tokio::time::timeout_at(
            open_deadline,
            session::open(
                slot,
                spec,
                sink,
                self.tuning,
                prepared,
                session::Ownership {
                    lifecycle: Arc::clone(&self.lifecycle),
                    namespace,
                    claim,
                    generation,
                    fork,
                    ingress,
                    open_deadline,
                },
            ),
        )
        .await
        .map_err(|_| HarnessError::Timeout("open ACP session"))?;
        // What `list_harnesses` answers for this agent comes from these two
        // maps: the daemon is told when either really changed.
        let mut changed = false;
        if let Some(mut caps) = conn.caps_now() {
            // Routing belongs to the connection.
            caps.routed = false;
            let before = self.learned.lock().insert(agent.id.clone(), caps.clone());
            changed |= before.as_ref() != Some(&caps);
        }
        if let Ok(session) = &result {
            changed |= self.record_offers(agent, endpoint, catalog, session.advertised());
        }
        if changed {
            self.changed.notify();
        }
        Ok(result?)
    }

    fn begin_shutdown(&self, cutoff: tokio::time::Instant) {
        self.catalog.close(cutoff);
        self.pool.begin_shutdown(cutoff);
    }

    async fn shutdown(&self) {
        tokio::join!(self.pool.shutdown(), self.catalog.shutdown());
    }
}

pub(crate) struct OpenStep {
    step: &'static str,
    attempt_id: SessionId,
    started: Instant,
    elapsed: Option<Duration>,
    outcome: &'static str,
}

impl OpenStep {
    pub(crate) fn new(step: &'static str, attempt_id: SessionId) -> Self {
        Self {
            step,
            attempt_id,
            started: Instant::now(),
            elapsed: None,
            outcome: "cancelled",
        }
    }

    pub(crate) fn finish<T>(mut self, result: &Result<T, HarnessError>) {
        self.record(result);
    }

    pub(crate) fn record<T>(&mut self, result: &Result<T, HarnessError>) {
        self.elapsed = Some(self.started.elapsed());
        self.outcome = match result {
            Ok(_) => "ok",
            Err(HarnessError::Timeout(_)) => "timeout",
            Err(HarnessError::Closed) => "closed",
            Err(_) => "error",
        };
    }
}

impl Drop for OpenStep {
    fn drop(&mut self) {
        let elapsed = self.elapsed.unwrap_or_else(|| self.started.elapsed());
        tracing::info!(
            name: "acp_open_step",
            parent: None,
            step = self.step,
            elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            outcome = self.outcome,
            attempt_id = %self.attempt_id,
            "acp_open_step"
        );
    }
}

fn close_retry_outcome<Reply>(
    reply: Option<&Result<Reply, agent_client_protocol::Error>>,
    on_time: bool,
) -> Result<(), AcpFailure> {
    match reply {
        Some(Ok(_)) if on_time => Ok(()),
        Some(Ok(_)) => Err(AcpFailure {
            reason: "ACP native close retry reply arrived after its deadline".into(),
            settled: true,
        }),
        Some(Err(_)) => Err(AcpFailure {
            reason: "ACP native close retry was not confirmed".into(),
            settled: false,
        }),
        None => Err(AcpFailure {
            reason: "ACP native close retry timed out".into(),
            settled: false,
        }),
    }
}

#[cfg(test)]
#[test]
fn close_retry_cancellation_does_not_settle() {
    let cancelled = agent_client_protocol::Error::request_cancelled();
    assert!(matches!(
        close_retry_outcome::<()>(Some(&Err(cancelled)), true),
        Err(AcpFailure { settled: false, .. })
    ));
    assert!(close_retry_outcome(Some(&Ok(())), true).is_ok());
    assert!(matches!(
        close_retry_outcome(Some(&Ok(())), false),
        Err(AcpFailure { settled: true, .. })
    ));
}

#[cfg(test)]
#[test]
fn required_proxy_child_url_mapping() {
    let route = ResolvedEndpoint {
        name: "proxy".into(),
        api: EndpointApi::Anthropic,
        base_url: "http://127.0.0.1:1/r/test".into(),
        auth: ResolvedAuth::Bearer(fleet_harness::endpoint::Secret::new("test-token")),
        headers: std::collections::BTreeMap::new(),
        compat: fleet_core::endpoint::EndpointCompat::default(),
        model_override: None,
    };
    let inherited = InheritedEnv::Vars(vec![]);
    for (url, credential, bearer, unix, windows) in [
        (" \t", "TOKEN", true, false, false),
        ("PROXY_URL", "FLEET_BUILD_SLOT_TOKEN", true, false, false),
        ("PATH", "TOKEN", true, false, false),
        ("PROXY=URL", "TOKEN", true, false, false),
        ("PROXY\0URL", "TOKEN", true, false, false),
        ("FLEET_BUILD_SLOT_URL", "TOKEN", true, false, false),
        ("PROXY_URL", "proxy_url", true, true, false),
        ("PROXY_URL", "TOKEN", true, true, true),
        ("STRAßE", "STRASSE", true, false, false),
        ("PROXY_URL", "Proxy_Url", false, true, false),
        ("_proxy_url2", "Token_2", true, true, true),
    ] {
        let mut agent =
            AcpAgentConfig::new("fixture", "unused").endpoint_mapping(EndpointEnvMapping::Vars {
                base_url: Some(url.into()),
                bearer: bearer.then(|| credential.into()),
                api_key: (!bearer).then(|| credential.into()),
            });
        agent.required_account_proxy = Some((EndpointApi::Anthropic, None));
        agent.routed = Some(Arc::new(agent.clone()));
        agent.env_from_endpoint = None;
        let driver = AcpDriver::new(AcpDriverConfig::new().agent(agent));
        let preset = &driver.agents["fixture"];
        let routed = preset.routed.as_deref().unwrap_or(preset);
        for (windows, allowed) in [(false, unix), (true, windows)] {
            let valid = valid_proxy_url_mapping(routed, windows);
            assert_eq!(valid, allowed, "URL {url:?}, Windows {windows}");
        }
        let allowed = if cfg!(windows) { windows } else { unix };
        let available = preset.unavailable_reason.is_none();
        assert_eq!(available, allowed, "register {url:?}");
        let session = [(url.into(), Some("native".into()))];
        let env = launch_env(routed, Some(&route), &session, true);
        assert_eq!(env.is_ok(), allowed, "launch {url:?}");
        if let Ok(env) = env {
            let mut cmd = tokio::process::Command::new("unused");
            crate::connection::spawn_spec(routed, &routed.command, &inherited, &env)
                .env_policy()
                .apply(&mut cmd);
            for (key, expected) in [(url, route.base_url.as_str()), (credential, "test-token")] {
                assert!(cmd.as_std().get_envs().any(|(name, value)| {
                    name == key && value == Some(std::ffi::OsStr::new(expected))
                }));
            }
        }
    }
}

#[cfg(test)]
mod close_retry_tests {
    use super::*;
    use fleet_core::{
        SessionId,
        acp_lifecycle::{Namespace, NativeBinding},
        model::NativeRef,
    };
    use fleet_harness::acp::{AcpJournal, AcpWork};
    use fleet_store::{
        Store, StoreConfig, WriteCmd,
        acp_lifecycle::{
            self as state, OperationChange, OperationFailure, OperationKind, Reconciliation,
        },
    };
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn full_access_only_agent_rejects_ask_before_launch() {
        let mut agent = AcpAgentConfig::new("custom", "true");
        agent.permission_modes = vec![PermissionMode::FullAccess];
        let sup = Supervisor::new();
        let driver = AcpDriver::new(AcpDriverConfig::new().agent(agent).supervisor(sup.clone()));
        let spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, ".".into());
        let (sink, _stream) = fleet_harness::sink::channel(8);
        let result = driver.open(spec, sink).await;
        assert_eq!(sup.spawned_total(), 0, "Ask starts no child");
        assert!(matches!(result, Err(HarnessError::Unsupported(_))));
    }

    #[tokio::test]
    async fn ri_refuses_an_ask_mode_cold_close_retry() {
        let home = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let binary = {
            let path = home.path().join("ri.exe");
            std::fs::write(&path, b"").unwrap();
            path
        };
        #[cfg(not(windows))]
        let binary = home.path().join("ri");
        let agent = AcpAgentConfig::ri(binary, home.path());
        let driver = AcpDriver::new(AcpDriverConfig::new().agent(agent));
        let mut spec =
            SessionSpec::new(SessionId::new(), HarnessKind::Acp, workspace.path().into());
        spec.permission_mode = PermissionMode::Ask;
        let key = NativeKey {
            namespace: Namespace {
                agent: "ri".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-close-retry".into(),
        };
        let error = driver
            .retry_acp_close(spec, key, OperationId::new())
            .await
            .unwrap_err();
        assert!(
            matches!(error, HarnessError::Unsupported("ri requires Full Access")),
            "{error}"
        );
        assert!(!home.path().join("acp").exists());
    }

    #[cfg(windows)]
    #[test]
    fn check_recovery_env_helper() {
        let Some(marker) = std::env::var_os("FLEET_ACP_RECOVERY_MARKER") else {
            return;
        };
        let ok = std::env::var_os(SESSION_ID_ENV).is_none()
            && std::env::var_os(SESSION_CREDENTIAL_ENV).is_none()
            && std::env::var_os(SESSION_HOME_ENV).as_deref() == Some(std::ffi::OsStr::new("probe"));
        if ok {
            let _ = std::fs::write(marker, b"");
            std::process::exit(0);
        }
        std::process::exit(1);
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn native_close_recovery_strips_session_identity() {
        let home = tempfile::tempdir().unwrap();
        let marker = home.path().join("checked");
        #[cfg(unix)]
        let agent = {
            let script = r#"
                test -z "${FLEET_SESSION_ID+x}" &&
                test -z "${FLEET_SESSION_CREDENTIAL+x}" &&
                test "$FLEET_SESSION_HOME" = probe && : > "$1"
            "#;
            AcpAgentConfig::new("fixture", "/bin/sh").args([
                "-c",
                script,
                "fixture",
                marker.to_str().unwrap(),
            ])
        };
        #[cfg(windows)]
        let agent = AcpAgentConfig::new("fixture", std::env::current_exe().unwrap())
            .args([
                "--exact",
                "driver::close_retry_tests::check_recovery_env_helper",
            ])
            .env("FLEET_ACP_RECOVERY_MARKER", marker.to_str().unwrap());
        let agent = agent
            .env("FLEET_SESSION_ID", "old")
            .env("FLEET_SESSION_CREDENTIAL", "old");
        let driver = AcpDriver::new(AcpDriverConfig::new().agent(agent));
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, home.path().into());
        spec.env_inherit = fleet_harness::EnvInherit::All;
        spec.env
            .push(("FLEET_SESSION_HOME".into(), Some("probe".into())));
        spec.acp_journal = Some(Arc::new(RetryJournal {
            store: Store::open(home.path().join("fleet.db"), StoreConfig::default()).unwrap(),
            saturate_after_begin: None,
        }));
        let key = NativeKey {
            namespace: Namespace {
                agent: "fixture".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic".into(),
        };
        let _ = driver.retry_acp_close(spec, key, OperationId::new()).await;
        driver.shutdown().await;
        assert!(marker.exists(), "unsafe recovery environment");
    }

    struct RetryJournal {
        store: Store,
        saturate_after_begin: Option<Arc<crate::connection::Connection>>,
    }

    impl RetryJournal {
        async fn write(
            &self,
            key: &NativeKey,
            change: OperationChange,
        ) -> Result<(), HarnessError> {
            self.store
                .write(WriteCmd::ChangeAcpOperation {
                    key: key.clone(),
                    change,
                })
                .await
                .map_err(|error| HarnessError::Unavailable(error.to_string()))?;
            Ok(())
        }
    }

    #[async_trait]
    impl AcpJournal for RetryJournal {
        async fn binding(
            &self,
            _session: SessionId,
        ) -> Result<Option<NativeBinding>, HarnessError> {
            unreachable!("rowless retry uses the saved key")
        }

        async fn publish_new(
            &self,
            _: OperationId,
            _: &NativeKey,
            _: NativeRef,
        ) -> Result<NativeBinding, HarnessError> {
            unreachable!("retry does not open")
        }

        async fn begin(
            &self,
            _: &NativeKey,
            _: SessionId,
            _: Option<[u8; 16]>,
            _: OperationId,
            _: AcpWork,
        ) -> Result<(), HarnessError> {
            unreachable!("retry has a predecessor")
        }

        async fn not_dispatched(
            &self,
            key: &NativeKey,
            attempt: OperationId,
        ) -> Result<(), HarnessError> {
            self.write(
                key,
                OperationChange::Reconcile {
                    attempt,
                    proof: Reconciliation::NotDispatched,
                },
            )
            .await
        }

        async fn finish_open(
            &self,
            _: &NativeKey,
            _: OperationId,
            _: Result<(), AcpFailure>,
        ) -> Result<(), HarnessError> {
            unreachable!("retry does not open")
        }

        async fn begin_retry(
            &self,
            key: &NativeKey,
            previous: OperationId,
            attempt: OperationId,
            reply_deadline: Timestamp,
        ) -> Result<(), HarnessError> {
            self.write(
                key,
                OperationChange::RetryClose {
                    previous,
                    attempt,
                    reply_deadline,
                },
            )
            .await?;
            if let Some(conn) = &self.saturate_after_begin {
                conn.permission_claims.fill_outbound_for_test();
            }
            Ok(())
        }

        async fn finish_retry(
            &self,
            key: &NativeKey,
            attempt: OperationId,
            result: Result<(), AcpFailure>,
            _: std::time::Instant,
        ) -> Result<(), HarnessError> {
            self.write(
                key,
                OperationChange::FinishOrphanClose {
                    attempt,
                    outcome: result.map_err(|failure| OperationFailure {
                        reason: failure.reason,
                        settled: failure.settled,
                    }),
                },
            )
            .await
        }
    }

    #[tokio::test]
    async fn retry_close_bridge_refusal_keeps_the_predecessor_and_allows_a_later_retry() {
        let home = tempfile::tempdir().unwrap();
        let store = Store::open(home.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(4096);
        let budget = Duration::from_secs(5);
        let mut fixture = crate::connection::Connection::in_memory(budget);
        let connection = Arc::get_mut(&mut fixture).unwrap();
        connection.key = crate::pool::PoolKey::new(
            &connection.agent,
            fleet_core::model::PermissionMode::Ask,
            &[],
            &InheritedEnv::resolve(&fleet_harness::EnvInherit::default(), &[]),
        );
        let (conn, serve) =
            crate::connection::tests::serve_in_memory_on(fixture, budget, to_agent, from_agent);
        let (to_retry, retry_in) = tokio::io::duplex(4096);
        let (from_retry, mut retry_out) = tokio::io::duplex(4096);
        let mut retry_fixture = crate::connection::Connection::in_memory(budget);
        let retry_connection = Arc::get_mut(&mut retry_fixture).unwrap();
        retry_connection.id = conn.id + 1;
        retry_connection.key = conn.key.clone();
        let (retry_conn, retry_serve) = crate::connection::tests::serve_in_memory_on(
            retry_fixture,
            budget,
            to_retry,
            from_retry,
        );
        let id = SessionId::new();
        let previous = OperationId::new();
        let key = NativeKey {
            namespace: Namespace {
                agent: conn.agent.id.to_string(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-close-retry".into(),
        };
        let now = Timestamp::now();
        let row = serde_json::from_value(json!({
            "id": id, "root": id, "depth": 0, "cwd": home.path(),
            "harness": {"kind": "acp", "agent": key.namespace.agent}, "permission_mode": "ask",
            "state": {"state": "idle"}, "title": "synthetic", "native": {"id": key.native_id},
            "created_at": now, "last_active_at": now,
        }))
        .unwrap();
        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertSession(row),
                WriteCmd::ChangeAcpOperation {
                    key: key.clone(),
                    change: OperationChange::Begin {
                        session: id,
                        generation: None,
                        attempt: previous,
                        kind: OperationKind::Close,
                        reply_deadline: Some(Timestamp(i64::MAX)),
                    },
                },
                WriteCmd::DeleteSession(id),
                WriteCmd::ChangeAcpOperation {
                    key: key.clone(),
                    change: OperationChange::FinishOrphanClose {
                        attempt: previous,
                        outcome: Err(OperationFailure {
                            reason: "synthetic predecessor".into(),
                            settled: true,
                        }),
                    },
                },
            ]))
            .await
            .unwrap();
        let peer = async {
            let mut lines = BufReader::new(agent_in).lines();
            let init: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            let initialized = json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"close":{}}}}});
            agent_out
                .write_all(format!("{initialized}\n").as_bytes())
                .await
                .unwrap();
            conn.wait_ready().await.unwrap();
            let mut driver = AcpDriver::new(AcpDriverConfig::new().agent((*conn.agent).clone()));
            driver.pool = Pool::with_test_connection(Arc::clone(&conn));
            let spec = |saturate_after_begin| {
                let mut spec = SessionSpec::new(id, HarnessKind::Acp, home.path().to_owned());
                spec.permission_mode = fleet_core::model::PermissionMode::Ask;
                spec.acp_journal = Some(Arc::new(RetryJournal {
                    store: store.clone(),
                    saturate_after_begin,
                }));
                spec
            };
            let error = tokio::select! {
                biased;
                frame = lines.next_line() => panic!("refused close reached the peer: {frame:?}"),
                result = driver.retry_acp_close(spec(Some(Arc::clone(&conn))), key.clone(), previous) => result.unwrap_err(),
            };
            let read_key = key.clone();
            let saved = store
                .read(move |db| state::operation(db, &read_key))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(saved.attempt, previous);
            assert!(error.to_string().contains("was not sent"), "{error:?}");
            assert!(matches!(
                saved.state,
                state::OperationState::Failed { settled: true, .. }
            ));
            agent_out.shutdown().await.unwrap();
            driver.pool.add_test_connection(retry_conn);
            let (result, ()) = tokio::join!(
                driver.retry_acp_close(spec(None), key.clone(), previous),
                async {
                    let mut lines = BufReader::new(retry_in).lines();
                    let init: Value =
                        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    let initialized = json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"close":{}}}}});
                    retry_out
                        .write_all(format!("{initialized}\n").as_bytes())
                        .await
                        .unwrap();
                    let close: Value =
                        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    assert_eq!(close["method"], "session/close");
                    assert_eq!(close["params"]["sessionId"], key.native_id);
                    let reply = json!({"jsonrpc":"2.0","id":close["id"],"result":{}});
                    retry_out
                        .write_all(format!("{reply}\n").as_bytes())
                        .await
                        .unwrap();
                }
            );
            result.unwrap();
            assert!(
                store
                    .read(move |db| state::operation(db, &key))
                    .await
                    .unwrap()
                    .is_none()
            );
            retry_out.shutdown().await.unwrap();
        };
        let (result, retried, ()) =
            tokio::time::timeout(budget * 3, async { tokio::join!(serve, retry_serve, peer) })
                .await
                .unwrap();
        result.unwrap();
        retried.unwrap();
        store.close().await.unwrap();
    }
}
