//! [`CodexDriver`]: the [`HarnessDriver`] for `codex app-server`.
//!
//! # Where per-session configuration goes
//!
//! Verified against codex-cli 0.164.0 (see the crate docs): the free-form
//! `config` object of `thread/start|resume|fork` carries **thread-scoped**
//! dotted config overrides, including `model_provider` and
//! `model_providers.<id>.*` (a mock server received the thread's own base URL
//! and `http_headers`), `mcp_servers.<name>`, and `features.*`. So by default
//! (`EndpointScope::Thread`) endpoint routing does **not** split the process
//! pool: sessions with different endpoints share app-server processes. The
//! endpoint credential travels as an `Authorization` header in that thread's
//! config instead of the process environment. `EndpointScope::Process` keeps
//! the original behaviour (routing as `-c` overrides + env in the
//! [`SpawnProfile`]) for operators who prefer process isolation.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::Capabilities;
use fleet_core::capabilities::{ModelInfo, UsageReporting};
use fleet_core::commands::CommandSyntax;
use fleet_core::event::{EventKind, Notice, Severity};
use fleet_core::model::{HarnessKind, PermissionMode};
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_ID_ENV};
use fleet_harness::agent_build::OLD_SLOT_PREFIX;
use fleet_harness::endpoint::{
    CODEX_KEY_ENV, CODEX_PROVIDER_ID, GatewayEnvNames, affinity_headers, codex_config,
};
use fleet_harness::sink::{EventSink, HarnessEvent};
use fleet_harness::spi::{OpenCheck, check_admission};
use fleet_harness::tools::{FLEET_MCP_SERVER_NAME, McpServerSpec, McpTransport, ToolHost};
use fleet_harness::{
    EnvInherit, HarnessDriver, HarnessError, HarnessSession, ListChanged, ResumeMode, SessionSpec,
};
use fleet_proc::Supervisor;
use serde_json::{Value, json};
use tracing::{debug, warn};

use crate::catalog::{self, ModelCatalog};
use crate::connection::{Connection, ConnectionConfig, ForkOpen};
use crate::error::CodexError;
use crate::mapping::{ModePolicies, ModePolicy};
use crate::pool::{Pool, PoolConfig};
use crate::process::{Connector, EnvScope, SpawnConnector, SpawnProfile};
use crate::protocol::methods::client;
use crate::protocol::requests::{
    ConfigReadParams, ConfigReadResponse, DynamicToolSpec, ModelListParams, SelectedCapabilityRoot,
    ThreadConfig, ThreadForkParams, ThreadIdParams, ThreadInjectItemsParams, ThreadOpenResponse,
    ThreadResumeParams, ThreadStartParams,
};
use crate::session::{CodexSession, SessionConfig, SessionParts};
use crate::transition::{self, RolloutLookup, Seed};

const SHELL_PATH_KEY: &str = "shell_environment_policy.set.PATH";

/// A process of an earlier daemon run, named by its pid and start time
/// (together they name one process, also after its pid is reused).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EarlierProcess {
    /// Its process id.
    pub pid: u32,
    /// Its start time, as `fleet_proc::process_start_time` reports it.
    pub start_time: fleet_proc::StartTime,
}

/// Where a session's endpoint routing is applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EndpointScope {
    /// In the thread's `config` (default): processes are shared across
    /// endpoints.
    #[default]
    Thread,
    /// In the process (`-c` overrides + env): one process pool per endpoint.
    Process,
}

/// How fleet tools reach the model.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ToolInjection {
    /// Dynamic tools on `thread/start`, served over the app-server connection
    /// (no extra process or socket). Not available on `thread/resume`: a
    /// resumed thread keeps the dynamic tools it was started with (and they
    /// are served), and otherwise falls back to the HTTP MCP route when one
    /// is offered.
    #[default]
    Dynamic,
    /// The per-session HTTP MCP route via thread-scoped `mcp_servers`.
    McpHttp,
}

/// Driver configuration.
#[derive(Debug, Clone)]
pub struct CodexConfig {
    /// The `codex` executable.
    pub binary: PathBuf,
    /// Directory for Fleet shell shims, if enabled.
    #[cfg(unix)]
    pub patch_bin: Option<PathBuf>,
    /// Extra `-c key=value` overrides for every process (values are TOML
    /// literals). Part of the spawn profile.
    pub extra_config_overrides: Vec<(String, String)>,
    /// Base environment edits for every process (`None` removes a variable).
    /// Unlike per-session assignments, these are subject to gateway removals.
    pub extra_env: Vec<(String, Option<String>)>,
    /// Threads per process before the pool spawns another.
    pub max_threads_per_process: usize,
    /// How long a process without threads is kept.
    pub idle_ttl: Duration,
    /// Timeout of ordinary requests (`turn/start`, `thread/start`, ...).
    pub request_timeout: Duration,
    /// Longest a resume or fork waits for an earlier app-server to confirm
    /// it released the thread (see [`crate::pool::Pool::await_release`])
    /// before it fails as retryable.
    pub release_wait: Duration,
    /// File that keeps quarantined threads across daemon restarts (see
    /// [`crate::pool::Pool::with_quarantine_log`]). `None` keeps them in
    /// memory only.
    pub quarantine_log: Option<PathBuf>,
    /// The app-servers of an earlier daemon run that this run's orphan sweep
    /// found still running. The sweep signals nothing (they exit on their
    /// stdin EOF) and does not wait for them, and any of them
    /// may still hold a thread (also one that no log names, after a crash):
    /// every load of an existing thread waits until all of them are
    /// confirmed gone (see [`crate::pool::Pool::expect_gone`]).
    pub swept_app_servers: Vec<EarlierProcess>,
    /// The sweep could not prove gone a record that may be an app-server
    /// (no start time, unreadable state): every load of an existing thread
    /// waits for it like for a swept app-server that never exits, and is
    /// refused at `release_wait` (retryable). A later restart that proves
    /// it gone lifts this.
    pub swept_unknown: bool,
    /// Approval policy + sandbox per permission mode.
    pub mode_policies: ModePolicies,
    /// Where endpoint routing is applied.
    pub endpoint_scope: EndpointScope,
    /// How fleet tools are injected.
    pub tool_injection: ToolInjection,
    /// Disable plugins, apps and every ambient MCP server for fleet threads
    /// (each enabled server would otherwise start per thread; at hundreds of
    /// threads that is hundreds of extra processes).
    pub disable_ambient_mcp: bool,
    /// Extra thread-scoped config for every thread (dotted key → JSON value).
    pub extra_thread_config: Vec<(String, Value)>,
    /// How long to wait for `turn/completed` after `turn/interrupt` before
    /// ending the turn ourselves.
    pub interrupt_grace: Duration,
    /// Deadline of one dynamic tool call.
    pub tool_call_timeout: Duration,
    /// Longest a session waits before re-reading its skill list after the
    /// server reports `skills/changed` (each thread waits a fixed fraction of
    /// it, so a process hosting thousands of threads does not stampede).
    pub skills_jitter: Duration,
    /// Connection tunables (line limit, inbox capacity, handshake timeout).
    pub connection: ConnectionConfig,
}

impl Default for CodexConfig {
    fn default() -> Self {
        Self {
            binary: PathBuf::from("codex"),
            #[cfg(unix)]
            patch_bin: None,
            extra_config_overrides: Vec::new(),
            extra_env: Vec::new(),
            max_threads_per_process: 64,
            idle_ttl: Duration::from_secs(300),
            request_timeout: Duration::from_secs(60),
            release_wait: Duration::from_secs(60),
            quarantine_log: None,
            swept_app_servers: Vec::new(),
            swept_unknown: false,
            mode_policies: ModePolicies::default(),
            endpoint_scope: EndpointScope::default(),
            tool_injection: ToolInjection::default(),
            disable_ambient_mcp: true,
            extra_thread_config: Vec::new(),
            interrupt_grace: Duration::from_secs(15),
            tool_call_timeout: Duration::from_secs(600),
            skills_jitter: crate::skills::DEFAULT_JITTER,
            connection: ConnectionConfig::default(),
        }
    }
}

impl CodexConfig {
    pub(crate) fn app_server_profile(
        &self,
        mode: PermissionMode,
        overrides: Vec<(String, String)>,
        mut env: Vec<(String, Option<String>)>,
        scope: EnvScope,
    ) -> SpawnProfile {
        clear_old_slots(&mut env, &self.extra_env);
        env.push((SESSION_ID_ENV.into(), None));
        SpawnProfile::new(
            self.binary.as_os_str(),
            mode,
            self.extra_config_overrides.iter().cloned().chain(overrides),
            self.extra_env.iter().cloned(),
        )
        .with_session_env(env)
        .with_env_scope(scope)
    }
}

/// Runs Codex threads on pooled `codex app-server` processes.
#[derive(Debug, Clone)]
pub struct CodexDriver {
    cfg: Arc<CodexConfig>,
    pool: Pool,
    /// The cached `model/list` answer.
    catalog: Arc<ModelCatalog>,
    discovery: Arc<ModelDiscovery>,
    seed_read_limiter: SeedReadLimiter,
    #[cfg(test)]
    pub(crate) rollout_entry_budget: usize,
}

struct ModelDiscovery {
    profile: SpawnProfile,
    check: Option<OpenCheck>,
}

impl std::fmt::Debug for ModelDiscovery {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("ModelDiscovery")
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl CodexDriver {
    /// A driver spawning real processes through a fresh [`Supervisor`].
    #[must_use]
    pub fn new(cfg: CodexConfig) -> Self {
        Self::with_supervisor(cfg, Supervisor::new())
    }

    /// A driver spawning through a shared [`Supervisor`] (so the daemon sees
    /// every child process).
    #[must_use]
    pub fn with_supervisor(cfg: CodexConfig, supervisor: Supervisor) -> Self {
        let connection = ConnectionConfig {
            request_timeout: cfg.request_timeout,
            ..cfg.connection.clone()
        };
        Self::with_connector(cfg, Arc::new(SpawnConnector::new(supervisor, connection)))
    }

    /// A driver starting processes with a custom connector (tests).
    #[must_use]
    pub fn with_connector(cfg: CodexConfig, connector: Arc<dyn Connector>) -> Self {
        let pool_cfg = PoolConfig {
            max_threads_per_process: cfg.max_threads_per_process,
            idle_ttl: cfg.idle_ttl,
        };
        let pool = match &cfg.quarantine_log {
            Some(path) => Pool::with_quarantine_log(connector, pool_cfg, path.clone()),
            None => Pool::new(connector, pool_cfg),
        };
        pool.expect_gone(cfg.swept_app_servers.iter().map(|p| (p.pid, p.start_time)));
        if cfg.swept_unknown {
            pool.expect_unknown();
        }
        Self {
            discovery: Arc::new(ModelDiscovery {
                profile: discovery_profile(&cfg, &[], &EnvInherit::default()),
                check: None,
            }),
            cfg: Arc::new(cfg),
            pool,
            catalog: Arc::default(),
            seed_read_limiter: SeedReadLimiter::new(MAX_CONCURRENT_SEED_READS),
            #[cfg(test)]
            rollout_entry_budget: transition::MAX_SCANNED_ENTRIES,
        }
    }

    /// Applies the daemon's agent build environment and prerequisite to discovery.
    #[must_use]
    pub fn with_discovery_env(
        mut self,
        env: &[(String, Option<String>)],
        inherited: &EnvInherit,
        check: Option<OpenCheck>,
    ) -> Self {
        self.discovery = Arc::new(ModelDiscovery {
            profile: discovery_profile(&self.cfg, env, inherited),
            check,
        });
        self
    }

    /// The process pool (metrics, tests).
    #[must_use]
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The driver configuration.
    #[must_use]
    pub fn config(&self) -> &CodexConfig {
        &self.cfg
    }
}

#[async_trait]
impl HarnessDriver for CodexDriver {
    async fn discard_fork(
        &self,
        source: &fleet_core::model::Session,
        native: &fleet_core::model::NativeRef,
        launch: fleet_harness::spi::ForkLaunch<'_>,
    ) -> Result<(), HarnessError> {
        let thread_id = native
            .id
            .clone()
            .ok_or(HarnessError::Unsupported("fork has no thread id"))?;
        let _thread_lock = self
            .pool
            .lock_thread(&thread_id, self.cfg.release_wait)
            .await?;
        self.pool
            .await_release(&thread_id, self.cfg.release_wait)
            .await?;
        let profile = self.cfg.app_server_profile(
            source.authorized_mode.unwrap_or(source.permission_mode),
            Vec::new(),
            launch.env.to_vec(),
            EnvScope::from(launch.env_inherit),
        );
        let lease = self
            .pool
            .acquire_checked(&profile, None, launch.check_open.as_ref())
            .await?;
        lease
            .connection()
            .discard_fork(thread_id, self.cfg.request_timeout)
            .await?;
        Ok(())
    }

    fn kind(&self) -> HarnessKind {
        HarnessKind::Codex
    }

    /// A model list refreshed in the background that differs from the one
    /// held is reported (`list_harnesses` served the stale one meanwhile).
    fn on_list_changed(&self, changed: ListChanged) {
        self.catalog.on_change(changed);
    }

    fn capabilities(&self, _agent: Option<&str>) -> Capabilities {
        Capabilities {
            steer_mid_turn: true,
            interrupt: true,
            resume: true,
            fork: true,
            // `thread/compact/start`, which takes no instructions.
            compact: true,
            compact_instructions: false,
            native_subagents: true,
            in_band_tools: self.cfg.tool_injection == ToolInjection::Dynamic,
            mcp_stdio: true,
            mcp_http: true,
            plan_updates: true,
            model_select: true,
            reasoning_effort: true,
            speed: true,
            plugins: true,
            endpoint_routing: true,
            // Images as `localImage` inputs, other files as paths in the
            // prompt (`session.rs`, `to_user_input`).
            attachments: true,
            image_input: true,
            // The thread's field replaces the configured developer
            // instructions, so fleet's append would drop them.
            system_prompt: false,
            usage: UsageReporting::Cumulative,
            permission_modes: vec![
                PermissionMode::Ask,
                PermissionMode::AcceptEdits,
                PermissionMode::Plan,
                PermissionMode::FullAccess,
            ],
            sessions_per_process: u32::try_from(self.cfg.max_threads_per_process)
                .unwrap_or(u32::MAX),
            account_plan: None,
        }
    }

    fn set_gateway_env_names(&self, names: GatewayEnvNames) -> Result<(), HarnessError> {
        self.pool.set_gateway_env_names(&names)
    }

    async fn models(&self, _agent: Option<&str>) -> Vec<ModelInfo> {
        let driver = self.clone();
        self.catalog
            .get(move || async move { driver.fetch_models().await })
            .await
    }

    async fn models_for_speed(&self, _agent: Option<&str>) -> Vec<ModelInfo> {
        let driver = self.clone();
        self.catalog
            .get_fresh(move || async move { driver.fetch_models().await })
            .await
    }

    /// `thread/resume` answers with the model and effort the thread runs
    /// (`ThreadResumeResponse.model` / `.reasoningEffort`), and its params
    /// carry no effort at all: a resume that names nothing may keep what the
    /// thread last ran with, so a reset selects the defaults explicitly.
    fn resume_keeps_settings(&self, _agent: Option<&str>) -> bool {
        true
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let mut retry_error = None;
        let (plan, _thread_lock, lease) = loop {
            #[cfg(unix)]
            let plan = if self.cfg.patch_bin.is_some() {
                let (cfg, spec) = (Arc::clone(&self.cfg), spec.clone());
                tokio::task::spawn_blocking(move || plan_open(&cfg, &spec))
                    .await
                    .map_err(|err| HarnessError::Unavailable(format!("Codex open: {err}")))?
            } else {
                plan_open(&self.cfg, &spec)
            };
            #[cfg(not(unix))]
            let plan = plan_open(&self.cfg, &spec);
            let plan = match plan {
                Err(HarnessError::MissingStartFile(program)) => {
                    let message = format!("cannot execute Codex: {program}");
                    return Err(retry_error.unwrap_or(HarnessError::Unavailable(message)));
                }
                plan => plan?,
            };
            // The thread must not load here while an earlier process may still
            // hold it (two writers of one rollout). Waited for before taking a
            // lease, so the wait holds no pool slot. The thread lock is held
            // through the load: no other open of the thread runs in between.
            let _thread_lock = match plan.kind.loads_thread() {
                Some(thread_id) => {
                    let lock = self
                        .pool
                        .lock_thread(thread_id, self.cfg.release_wait)
                        .await?;
                    self.pool
                        .await_release(thread_id, self.cfg.release_wait)
                        .await?;
                    Some(lock)
                }
                None => None,
            };
            match self
                .pool
                .acquire_checked(
                    &plan.profile,
                    plan.kind.loads_thread(),
                    plan.build_check.as_ref(),
                )
                .await
            {
                Ok(lease) => break (plan, _thread_lock, lease),
                Err(error @ HarnessError::MissingStartFile(_)) if retry_error.is_none() => {
                    retry_error = Some(error);
                }
                Err(error) => return Err(error),
            }
        };
        spec.ensure_can_open()?;
        let conn = lease.connection().clone();
        if let Some(on_process) = &spec.on_process
            && let Some(pid) = conn.os_pid()
        {
            on_process(pid);
        }
        let catalog = self.catalog.clone();
        conn.on_account_updated(Arc::new(move || catalog.invalidate()));

        let mut config = plan.config.clone();
        // Codex persists the provider separately from thread config. Omitting
        // it on a native resume can restore a previous Fleet proxy provider.
        let native_provider = spec.endpoint.is_none()
            && matches!(plan.kind, OpenKind::Resume { .. } | OpenKind::Fork { .. })
            && !config.0.contains_key("model_provider");
        // Transitions prepare config after checking that history can be carried over.
        if !matches!(plan.kind, OpenKind::Transition { .. }) {
            self.prepare_thread_config(&conn, &plan, &mut config, native_provider)
                .await?;
        }
        // Does the thread load plugins? (Unset means the server's default.)
        let plugins_loaded = config.0.get("features.plugins") != Some(&Value::Bool(false));
        let OpenedThread {
            response,
            inbox,
            notices: opened_notices,
        } = self
            .open_thread(&conn, &plan, lease.profile(), config, &sink)
            .await?;
        debug!(thread = %response.thread.id, kind = ?plan.kind, "codex thread opened");

        // Announce what the plan could not deliver, then the resume handle.
        for event in plan.notices.iter().chain(&opened_notices) {
            let _ = sink.emit(event.clone()).await;
        }
        // The ref records which plugin roots the thread carries, so a later
        // resume with another selection knows it must rebuild the thread.
        let native = fleet_core::model::NativeRef {
            id: Some(response.thread.id.clone()),
            extra: plan.native_extra.clone(),
        };
        let _ = sink.send(HarnessEvent::NativeRef(native.clone())).await;

        let model = plan.model.clone().or(response.thread.model.clone());
        let session = CodexSession::spawn(SessionParts {
            #[cfg(unix)]
            install: Arc::new((plan.configured, lease.profile().clone())),
            build_check: spec.check_open,
            lease,
            inbox,
            sink,
            mode: spec.permission_mode,
            config: SessionConfig {
                policies: self.cfg.mode_policies,
                request_timeout: self.cfg.request_timeout,
                interrupt_grace: self.cfg.interrupt_grace,
                tool_call_timeout: self.cfg.tool_call_timeout,
                model,
                reasoning_effort: plan.reasoning_effort.clone(),
                speed: spec.speed,
                developer_instructions: plan.developer_instructions.clone(),
                skills_jitter: self.cfg.skills_jitter,
            },
            host: plan.host,
            fleet_tool_names: plan.fleet_tool_names,
            native_extra: plan.native_extra,
            cwd: plan.cwd,
            plugins_loaded,
            plan_unknown: !matches!(plan.kind, OpenKind::Start),
        });
        Ok(session)
    }

    fn command_syntax(&self, _agent: Option<&str>) -> CommandSyntax {
        CommandSyntax::Dollar
    }

    async fn shutdown(&self) {
        self.pool.shutdown().await;
    }
}

impl CodexDriver {
    /// Asks a pooled `codex app-server` for its models (`model/list`). The
    /// process is the one a session with default settings would use, so it
    /// is not wasted: it serves the next session, or idles out.
    async fn fetch_models(&self) -> Result<Vec<ModelInfo>, HarnessError> {
        let check = self.discovery.check.as_ref();
        let lease = self
            .pool
            .acquire_checked(&self.discovery.profile, None, check)
            .await?;
        let conn = lease.connection();
        let catalog = self.catalog.clone();
        conn.on_account_updated(Arc::new(move || catalog.invalidate()));
        let timeout = self.cfg.request_timeout;
        catalog::read_all(|cursor| {
            let params = ModelListParams {
                cursor,
                limit: Some(catalog::PAGE),
            };
            async move {
                let slot = conn.reserve_for(client::MODEL_LIST, timeout).await?;
                check_admission(check)?;
                Ok(conn
                    .submit(slot, client::MODEL_LIST, &params)?
                    .response(timeout)
                    .await?)
            }
        })
        .await
    }

    /// Resolves native auth and shell policy, and disables ambient MCP when requested.
    /// A provider lookup must succeed: falling back can reuse a proxy the
    /// person explicitly switched away from.
    async fn prepare_thread_config(
        &self,
        conn: &Connection,
        plan: &OpenPlan,
        config: &mut ThreadConfig,
        native_provider: bool,
    ) -> Result<(), HarnessError> {
        if !(self.cfg.disable_ambient_mcp || native_provider || plan.inherited_shell_path) {
            return Ok(());
        }
        check_admission(plan.build_check.as_ref())?;
        let params = ConfigReadParams {
            cwd: Some(plan.cwd.clone()),
        };
        let method = client::CONFIG_READ;
        let timeout = self.cfg.request_timeout;
        let started = tokio::time::Instant::now();
        let response = match conn.reserve_for(method, timeout).await {
            Ok(slot) => {
                // The build guard can change while the writer queue is full.
                check_admission(plan.build_check.as_ref())?;
                match conn.submit(slot, method, &params) {
                    Ok(request) => {
                        request
                            .response(timeout.saturating_sub(started.elapsed()))
                            .await
                    }
                    Err(err) => Err(err),
                }
            }
            Err(err) => Err(err),
        };
        let response: ConfigReadResponse = match response {
            Ok(response) => response,
            Err(err) if native_provider => return Err(err.into()),
            Err(err) => {
                if plan.inherited_shell_path {
                    config.0.remove(SHELL_PATH_KEY);
                }
                warn!(%err, "config/read failed; using available thread configuration");
                return Ok(());
            }
        };
        if plan.inherited_shell_path
            && let Some(policy) = &response.config.shell_environment_policy
        {
            config.0.remove(SHELL_PATH_KEY);
            if let Some(path) = policy.pointer("/set/PATH").and_then(Value::as_str) {
                config.set(SHELL_PATH_KEY, shell_path_with_fallbacks(path));
            }
        }
        if native_provider {
            config.set(
                "model_provider",
                response
                    .config
                    .model_provider
                    .as_deref()
                    .unwrap_or("openai"),
            );
        }
        if !self.cfg.disable_ambient_mcp {
            return Ok(());
        }
        for (name, server) in response.config.mcp_servers {
            if !server.enabled || name == FLEET_MCP_SERVER_NAME {
                continue;
            }
            if name.contains(['.', '"', ' ']) {
                warn!(server = %name, "cannot address this MCP server in a config path; left enabled");
                continue;
            }
            if config.0.contains_key(&format!("mcp_servers.{name}")) {
                continue; // configured for this thread on purpose
            }
            config.set(format!("mcp_servers.{name}.enabled"), false);
        }
        Ok(())
    }

    async fn open_thread(
        &self,
        conn: &Connection,
        plan: &OpenPlan,
        profile: &SpawnProfile,
        config: ThreadConfig,
        sink: &EventSink,
    ) -> Result<OpenedThread, HarnessError> {
        let policy = plan.policy;
        // The typed field wins over persisted provider metadata; a config
        // override alone is not sufficient on Codex 0.164.
        let model_provider = config
            .0
            .get("model_provider")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                profile
                    .config_overrides()
                    .iter()
                    .find(|(key, _)| key == "model_provider")
                    .and_then(|(_, literal)| {
                        toml_literal_to_json(literal).as_str().map(str::to_owned)
                    })
            });
        let (response, inbox) = match &plan.kind {
            OpenKind::Start => self.start_thread(conn, plan, config, None).await?,
            OpenKind::Transition {
                source,
                release_source,
            } => {
                return self
                    .transition_thread(conn, plan, config, source, *release_source, sink)
                    .await;
            }
            OpenKind::Resume { thread_id } => {
                let params = ThreadResumeParams {
                    thread_id: thread_id.clone(),
                    exclude_turns: true,
                    cwd: Some(plan.cwd.clone()),
                    model: plan.model.clone(),
                    model_provider,
                    approval_policy: Some(policy.approval),
                    approvals_reviewer: Some("user"),
                    sandbox: Some(policy.sandbox),
                    developer_instructions: plan.developer_instructions.clone(),
                    config,
                };
                self.request_thread(
                    conn,
                    plan.build_check.as_ref(),
                    client::THREAD_RESUME,
                    Some(thread_id),
                    &params,
                    || None,
                )
                .await?
            }
            OpenKind::Fork {
                thread_id,
                last_turn_id,
            } => {
                let params = ThreadForkParams {
                    thread_id: thread_id.clone(),
                    last_turn_id: last_turn_id.clone(),
                    exclude_turns: true,
                    cwd: Some(plan.cwd.clone()),
                    model: plan.model.clone(),
                    model_provider,
                    approval_policy: Some(policy.approval),
                    sandbox: Some(policy.sandbox),
                    developer_instructions: plan.developer_instructions.clone(),
                    config,
                };
                self.request_thread(
                    conn,
                    plan.build_check.as_ref(),
                    client::THREAD_FORK,
                    Some(thread_id),
                    &params,
                    || {
                        Some(ForkOpen {
                            source: thread_id.clone(),
                            sink: sink.clone(),
                            extra: plan.native_extra.clone(),
                        })
                    },
                )
                .await?
            }
        };
        Ok(OpenedThread::plain(response, inbox))
    }

    async fn request_thread<P: serde::Serialize + ?Sized>(
        &self,
        conn: &Connection,
        check: Option<&OpenCheck>,
        method: &'static str,
        archive_source: Option<&str>,
        params: &P,
        fork: impl Fn() -> Option<ForkOpen>,
    ) -> Result<(ThreadOpenResponse, crate::connection::ThreadInbox), HarnessError> {
        let timeout = self.cfg.request_timeout;
        let attempt = || async {
            let fork = fork();
            let Some(check) = check else {
                return Ok(if let Some(fork) = fork {
                    conn.open_fork_thread(method, params, timeout, fork).await
                } else {
                    conn.open_thread(method, params, timeout).await
                });
            };
            let started = tokio::time::Instant::now();
            let slot = conn.reserve_for(method, timeout).await?;
            check()?;
            Ok::<_, HarnessError>(
                conn.open_thread_with(
                    method,
                    params,
                    timeout.saturating_sub(started.elapsed()),
                    fork,
                    Some(slot),
                )
                .await,
            )
        };
        match attempt().await? {
            Err(error)
                if error.is_archived()
                    && let Some(thread_id) = archive_source =>
            {
                let method = client::THREAD_UNARCHIVE;
                let params = ThreadIdParams {
                    thread_id: thread_id.to_owned(),
                };
                let started = tokio::time::Instant::now();
                let slot = conn.reserve_for(method, timeout).await?;
                check_admission(check)?;
                conn.submit(slot, method, &params)?
                    .response::<Value>(timeout.saturating_sub(started.elapsed()))
                    .await?;
                attempt().await?
            }
            other => other,
        }
        .map_err(CodexError::into)
    }

    /// `thread/start` with the plan's parameters (including the plugin roots).
    async fn start_thread(
        &self,
        conn: &Connection,
        plan: &OpenPlan,
        config: ThreadConfig,
        fork: Option<ForkOpen>,
    ) -> Result<(ThreadOpenResponse, crate::connection::ThreadInbox), HarnessError> {
        let params = ThreadStartParams {
            cwd: Some(plan.cwd.clone()),
            model: plan.model.clone(),
            approval_policy: Some(plan.policy.approval),
            approvals_reviewer: Some("user"),
            sandbox: Some(plan.policy.sandbox),
            developer_instructions: plan.developer_instructions.clone(),
            config,
            dynamic_tools: plan.dynamic_tools.clone(),
            ephemeral: None,
            selected_capability_roots: (!plan.plugin_roots.is_empty())
                .then(|| plan.plugin_roots.clone()),
        };
        self.request_thread(
            conn,
            plan.build_check.as_ref(),
            client::THREAD_START,
            None,
            &params,
            || fork.clone(),
        )
        .await
    }

    /// Capability transition (see [`crate::transition`]): a new thread with
    /// the plan's plugin roots that carries `source`'s conversation.
    ///
    /// On any failure the provisional thread is archived and dropped, and the
    /// source thread is untouched: the session stays on it (the daemon leaves
    /// it parked).
    async fn transition_thread(
        &self,
        conn: &Connection,
        plan: &OpenPlan,
        mut config: ThreadConfig,
        source: &str,
        release_source: bool,
        sink: &EventSink,
    ) -> Result<OpenedThread, HarnessError> {
        let budget = transition::MAX_SCANNED_ENTRIES;
        #[cfg(test)]
        let budget = budget.min(self.rollout_entry_budget);
        let seed_timeout = self.cfg.request_timeout.min(TRANSITION_SEED_READ_TIMEOUT);
        let seed = self.load_seed(conn, source, budget, seed_timeout).await?;
        self.prepare_thread_config(conn, plan, &mut config, false)
            .await?;
        let (response, inbox) = self
            .start_thread(
                conn,
                plan,
                config,
                (!release_source).then(|| ForkOpen {
                    source: source.to_owned(),
                    sink: sink.clone(),
                    extra: plan.native_extra.clone(),
                }),
            )
            .await?;
        let carried = seed.items.len();
        let injected = async {
            for batch in transition::chunks(seed.items) {
                let params = ThreadInjectItemsParams {
                    thread_id: response.thread.id.clone(),
                    items: batch,
                };
                conn.request::<_, Value>(
                    client::THREAD_INJECT_ITEMS,
                    &params,
                    self.cfg.request_timeout,
                )
                .await?;
            }
            Ok::<(), CodexError>(())
        }
        .await;
        if let Err(err) = injected {
            warn!(%err, thread = %response.thread.id, "plugin transition failed; dropping the new thread");
            drop(inbox);
            if conn
                .discard_fork(response.thread.id.clone(), TRANSITION_CLEANUP)
                .await
                .is_ok()
                && !release_source
            {
                let _ = sink
                    .confirm_fork_discard(fleet_core::model::NativeRef {
                        id: Some(response.thread.id),
                        ..fleet_core::model::NativeRef::default()
                    })
                    .await;
            }
            return Err(err.into());
        }
        if release_source {
            // The source was not loaded in this process, or was parked:
            // best effort, it stays resumable either way.
            let unsubscribe = ThreadIdParams {
                thread_id: source.to_owned(),
            };
            let _ = conn
                .request::<_, Value>(client::THREAD_UNSUBSCRIBE, &unsubscribe, TRANSITION_CLEANUP)
                .await;
        }
        let message = if carried == 0 {
            "the plugin selection changed; the previous conversation had no history, so a fresh thread was started".to_owned()
        } else {
            format!(
                "the plugin selection changed: the conversation ({carried} history items) was carried over to a new Codex thread"
            )
        };
        Ok(OpenedThread {
            response,
            inbox,
            notices: vec![EventKind::Notice {
                notice: Notice {
                    severity: Severity::Info,
                    code: "plugins_transition".into(),
                    message,
                    limit: None,
                    compaction: None,
                },
            }],
        })
    }

    /// The replayable history of `source`, read from its rollout.
    async fn load_seed(
        &self,
        conn: &Connection,
        source: &str,
        budget: usize,
        timeout: Duration,
    ) -> Result<Seed, HarnessError> {
        use RolloutLookup::{Found, InvalidId, LimitReached, NotFound, Unreadable};
        let home = conn
            .server_info()
            .and_then(|info| info.codex_home.as_deref())
            .filter(|home| !home.is_empty())
            .map(PathBuf::from)
            .ok_or_else(|| {
                HarnessError::Protocol(
                    "Codex did not report CODEX_HOME at initialize; cannot carry over history"
                        .to_owned(),
                )
            })?;
        let source_owned = source.to_owned();
        await_seed_task(&self.seed_read_limiter, source, timeout, move || {
            let message = match transition::find_rollout(&home, &source_owned, budget) {
                Found(path) => {
                    return transition::read_seed(&home, &path)
                        .map_err(|e| HarnessError::Protocol(e.to_string()));
                }
                NotFound => format!(
                    "cannot carry thread `{source_owned}` over to the new plugin selection: its history file was not found under CODEX_HOME"
                ),
                LimitReached(root) => format!("The rollout search reached its limit in {root}."),
                Unreadable(root) => format!("Cannot complete the rollout search in {root}."),
                InvalidId => "Use a canonical lowercase UUID for the thread ID.".to_owned(),
            };
            Err(HarnessError::Protocol(message))
        })
        .await
    }
}

#[derive(Debug)]
struct SourceEntry {
    sem: Arc<tokio::sync::Semaphore>,
    refs: usize,
}

type SourceSemMap = std::collections::HashMap<String, SourceEntry>;

/// Bounds concurrent blocking rollout reads globally and per source thread.
#[derive(Debug, Clone)]
struct SeedReadLimiter {
    global: Arc<tokio::sync::Semaphore>,
    per_source: Arc<parking_lot::Mutex<SourceSemMap>>,
}

struct SourceHandle {
    sem: Arc<tokio::sync::Semaphore>,
    per_source: Arc<parking_lot::Mutex<SourceSemMap>>,
    source: String,
}

impl Drop for SourceHandle {
    fn drop(&mut self) {
        let mut map = self.per_source.lock();
        if let Some(entry) = map.get_mut(&self.source) {
            entry.refs -= 1;
            if entry.refs == 0 {
                map.remove(&self.source);
            }
        }
    }
}

/// Permits held by a blocking rollout task until the task exits.
struct SeedReadPermits {
    _global: tokio::sync::OwnedSemaphorePermit,
    _source_permit: tokio::sync::OwnedSemaphorePermit,
    _source_handle: SourceHandle,
}

impl SeedReadLimiter {
    fn new(max_concurrent: usize) -> Self {
        Self {
            global: Arc::new(tokio::sync::Semaphore::new(max_concurrent)),
            per_source: Arc::new(parking_lot::Mutex::new(SourceSemMap::new())),
        }
    }

    fn source_handle(&self, source: &str) -> SourceHandle {
        let mut map = self.per_source.lock();
        let entry = map.entry(source.to_owned()).or_insert_with(|| SourceEntry {
            sem: Arc::new(tokio::sync::Semaphore::new(1)),
            refs: 0,
        });
        entry.refs += 1;
        let sem = Arc::clone(&entry.sem);
        SourceHandle {
            sem,
            per_source: Arc::clone(&self.per_source),
            source: source.to_owned(),
        }
    }

    async fn acquire(&self, source: &str) -> Result<SeedReadPermits, HarnessError> {
        let source_handle = self.source_handle(source);
        let source_permit = Arc::clone(&source_handle.sem)
            .acquire_owned()
            .await
            .map_err(|_| HarnessError::Protocol("rollout read limiter closed".to_owned()))?;
        let global_permit = Arc::clone(&self.global)
            .acquire_owned()
            .await
            .map_err(|_| HarnessError::Protocol("rollout read limiter closed".to_owned()))?;
        Ok(SeedReadPermits {
            _global: global_permit,
            _source_permit: source_permit,
            _source_handle: source_handle,
        })
    }

    #[cfg(test)]
    fn available_global_permits(&self) -> usize {
        self.global.available_permits()
    }

    #[cfg(test)]
    fn tracked_sources(&self) -> usize {
        self.per_source.lock().len()
    }
}

struct CancelOnDrop {
    flag: Arc<std::sync::atomic::AtomicBool>,
    armed: bool,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

fn run_seed_blocking<F>(
    permits: SeedReadPermits,
    cancelled: &std::sync::atomic::AtomicBool,
    deadline: tokio::time::Instant,
    task: F,
) -> Result<Seed, HarnessError>
where
    F: FnOnce() -> Result<Seed, HarnessError>,
{
    let _permits = permits;
    if cancelled.load(std::sync::atomic::Ordering::Acquire)
        || tokio::time::Instant::now() >= deadline
    {
        return Err(HarnessError::Protocol("history read timed out".to_owned()));
    }
    task()
}

async fn await_seed_task<F>(
    limiter: &SeedReadLimiter,
    source: &str,
    timeout: Duration,
    task: F,
) -> Result<Seed, HarnessError>
where
    F: FnOnce() -> Result<Seed, HarnessError> + Send + 'static,
{
    let deadline = tokio::time::Instant::now() + timeout;
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut cancel_guard = CancelOnDrop {
        flag: Arc::clone(&cancelled),
        armed: true,
    };
    let read = async {
        let permits = limiter.acquire(source).await?;
        if tokio::time::Instant::now() >= deadline {
            return Err(HarnessError::Protocol("history read timed out".to_owned()));
        }
        let task_cancelled = Arc::clone(&cancelled);
        tokio::task::spawn_blocking(move || {
            run_seed_blocking(permits, &task_cancelled, deadline, task)
        })
        .await
        .map_err(|e| HarnessError::Protocol(format!("history read task failed: {e}")))?
    };
    let outcome = tokio::time::timeout_at(deadline, read)
        .await
        .map_err(|_| HarnessError::Protocol("history read timed out".to_owned()))?;
    cancel_guard.armed = false;
    outcome
}

/// A freshly opened thread: the response, its inbox, and notices to emit.
struct OpenedThread {
    response: ThreadOpenResponse,
    inbox: crate::connection::ThreadInbox,
    notices: Vec<EventKind>,
}

impl OpenedThread {
    fn plain(response: ThreadOpenResponse, inbox: crate::connection::ThreadInbox) -> Self {
        Self {
            response,
            inbox,
            notices: Vec::new(),
        }
    }
}

/// Longest the cleanup requests of a transition wait.
const TRANSITION_CLEANUP: Duration = Duration::from_secs(2);
/// Longest the blocking rollout lookup and read wait before timing out.
const TRANSITION_SEED_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum number of blocking rollout reads running concurrently per driver.
const MAX_CONCURRENT_SEED_READS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OpenKind {
    Start,
    Resume {
        thread_id: String,
    },
    Fork {
        thread_id: String,
        last_turn_id: Option<String>,
    },
    /// A new thread with the plugin roots that carries `source`'s
    /// conversation (`thread/resume` cannot change a thread's roots).
    Transition {
        source: String,
        /// Unsubscribe the source afterwards (a resume replaces it; a fork's
        /// source is still in use by its own session).
        release_source: bool,
    },
}

impl OpenKind {
    /// The existing thread this open loads or reads, if any.
    fn loads_thread(&self) -> Option<&str> {
        match self {
            Self::Start => None,
            Self::Resume { thread_id } | Self::Fork { thread_id, .. } => Some(thread_id),
            Self::Transition { source, .. } => Some(source),
        }
    }
}

/// Everything derived from `(config, spec)` before touching a process.
pub(crate) struct OpenPlan {
    profile: SpawnProfile,
    /// The profile before the shim rewrites its program: the install check
    /// resolves the configured name and search path again.
    #[cfg(unix)]
    configured: SpawnProfile,
    build_check: Option<OpenCheck>,
    pub kind: OpenKind,
    pub model: Option<String>,
    pub cwd: String,
    pub policy: ModePolicy,
    pub developer_instructions: Option<String>,
    pub config: ThreadConfig,
    inherited_shell_path: bool,
    pub dynamic_tools: Option<Vec<DynamicToolSpec>>,
    pub host: Option<Arc<dyn ToolHost>>,
    pub fleet_tool_names: Vec<CompactString>,
    pub notices: Vec<EventKind>,
    pub reasoning_effort: Option<String>,
    /// Roots for `thread/start` (empty = none, also for a plain resume).
    pub plugin_roots: Vec<SelectedCapabilityRoot>,
    /// What the session's `NativeRef.extra` records after this open.
    pub native_extra: Value,
}

/// Plans the process, thread parameters, and tool projection.
pub(crate) fn plan_open(cfg: &CodexConfig, spec: &SessionSpec) -> Result<OpenPlan, HarnessError> {
    let mut overrides = Vec::new();
    let mut env = spec.env.clone();

    // Plugin roots for `thread/start`, and the fingerprint of plugins plus MCP.
    let desired_fingerprint = spec.plugin_fingerprint.clone().unwrap_or_default();
    let plugin_roots = capability_roots(&spec.plugin_roots)?;
    let wants_plugins = !plugin_roots.is_empty();

    let mut config = ThreadConfig::default();
    if cfg.disable_ambient_mcp {
        // Plugin- and app-provided MCP servers start per thread. A thread
        // with a plugin selection needs `features.plugins` for its roots to
        // load at all (they are ignored when it is off), which also lets the
        // user's own `~/.codex` plugins load in that thread; ambient *config*
        // MCP servers stay disabled below.
        config.set("features.plugins", wants_plugins);
        config.set("features.apps", false);
    } else if wants_plugins {
        config.set("features.plugins", true);
    }
    for (key, value) in &cfg.extra_thread_config {
        config.set(key.clone(), value.clone());
    }

    let mut model = spec.model.as_ref().map(ToString::to_string);

    // Endpoint routing.
    if let Some(endpoint) = &spec.endpoint {
        let routed = codex_config(endpoint);
        match cfg.endpoint_scope {
            EndpointScope::Process => {
                overrides.extend(routed.overrides);
                env.extend(routed.env);
            }
            EndpointScope::Thread => {
                let key_suffix = format!("model_providers.{CODEX_PROVIDER_ID}.env_key");
                for (key, literal) in routed.overrides {
                    if key == "model" {
                        // The endpoint remaps the model for this thread.
                        if let Value::String(m) = toml_literal_to_json(&literal) {
                            model = Some(m);
                        }
                    } else if key != key_suffix {
                        config.set(key, toml_literal_to_json(&literal));
                    }
                }
                let headers = format!("model_providers.{CODEX_PROVIDER_ID}.http_headers");
                for (name, value) in routed.env {
                    match (name.as_str(), value) {
                        // The process-level env var cannot differ per thread;
                        // send the credential as this thread's bearer header.
                        (CODEX_KEY_ENV, Some(secret)) => {
                            config.set(
                                format!("{headers}.Authorization"),
                                format!("Bearer {secret}"),
                            );
                        }
                        (_, value) => env.push((name, value)),
                    }
                }
                for (name, value) in affinity_headers(spec.session, spec.parent) {
                    let key = format!("{headers}.{name}");
                    if !config.0.contains_key(&key) {
                        config.set(key, value);
                    }
                }
            }
        }
    }

    let mut notices = Vec::new();
    // What the opened thread's roots are, for `NativeRef.extra`.
    let mut recorded = desired_fingerprint.clone();
    let mut recorded_has_roots = wants_plugins;
    let kind = match &spec.resume {
        None => OpenKind::Start,
        Some(native) => {
            let thread_id = native
                .id
                .clone()
                .ok_or_else(|| HarnessError::Protocol("resume ref has no thread id".to_owned()))?;
            let had = transition::recorded_fingerprint(&native.extra);
            match &spec.resume_mode {
                // A resumed thread keeps the roots it was started with, so a
                // different selection means a new thread.
                ResumeMode::Continue if had == desired_fingerprint => {
                    OpenKind::Resume { thread_id }
                }
                ResumeMode::Continue => OpenKind::Transition {
                    source: thread_id,
                    release_source: true,
                },
                // A native fork inherits the source's roots.
                ResumeMode::Fork { at } if had == desired_fingerprint => OpenKind::Fork {
                    thread_id,
                    last_turn_id: at.clone(),
                },
                // Forking from the latest point under other roots is a
                // transition whose source stays in use by its own session.
                ResumeMode::Fork { at: None } => OpenKind::Transition {
                    source: thread_id,
                    release_source: false,
                },
                ResumeMode::Fork { at } => {
                    // Cannot replay up to a turn: fork natively (roots stay
                    // the source's) and say so. The next resume sees the
                    // difference and rebuilds the thread.
                    had.clone_into(&mut recorded);
                    // Older refs only recorded the fingerprint, which then meant roots.
                    recorded_has_roots = native
                        .extra
                        .get("plugins_have_roots")
                        .and_then(Value::as_bool)
                        .unwrap_or(!had.is_empty());
                    notices.push(EventKind::Notice {
                        notice: Notice {
                            severity: Severity::Warning,
                            code: "plugins_deferred".into(),
                            message: "a fork at an earlier point keeps the plugins of the thread it \
                                      forks; the selected plugins apply when the session next restarts"
                                .to_owned(),
                                limit: None,
                                compaction: None,
                        },
                    });
                    OpenKind::Fork {
                        thread_id,
                        last_turn_id: at.clone(),
                    }
                }
            }
        }
    };
    // `thread/resume` / `thread/fork` take `features.plugins` from the config
    // we send; a thread that keeps no roots must not load any.
    if matches!(kind, OpenKind::Fork { .. }) && recorded_has_roots {
        config.set("features.plugins", true);
    }
    let previous_extra = spec.resume.as_ref().map_or(&Value::Null, |n| &n.extra);
    let mut native_extra = transition::extra_with_fingerprint(previous_extra, &recorded);
    // A fingerprint can now describe managed MCP alone. Preserve this distinction
    // when an historical fork retains its source thread's capability roots.
    if let Value::Object(extra) = &mut native_extra {
        if !recorded.is_empty() && !recorded_has_roots {
            extra.insert("plugins_have_roots".into(), Value::Bool(false));
        } else {
            extra.remove("plugins_have_roots");
        }
    }

    // Additional MCP servers (thread-scoped `mcp_servers.<name>`).
    for server in &spec.mcp_servers {
        let (key, value) = mcp_server_config(server)?;
        config.set(key, value);
    }

    // Fleet tools.
    //
    // `thread/start` declares them as dynamic tools. `thread/resume` and
    // `thread/fork` accept no `dynamicTools`, but Codex persists the
    // definitions a thread was started with and keeps offering them to the
    // model on resume, so a resumed thread still *calls* them. The host is
    // therefore attached whatever the kind, and a call for any of its current
    // tools is served; otherwise the call is answered as unavailable and the
    // agent silently does the work without fleet.
    let mut dynamic_tools = None;
    let mut host = None;
    let mut fleet_tool_names = Vec::new();
    // Names declared on this open (empty unless a new thread was started).
    let mut declared: Vec<CompactString> = Vec::new();
    if let Some(tools) = &spec.tools {
        let defs = tools.host.tools();
        host = Some(Arc::clone(&tools.host));
        fleet_tool_names = defs.iter().map(|d| d.name.clone()).collect();
        let can_declare = cfg.tool_injection == ToolInjection::Dynamic
            && matches!(kind, OpenKind::Start | OpenKind::Transition { .. });
        // A resumed thread that was started with dynamic fleet tools still
        // has them, and the HTTP route would offer the same tools a second
        // time. A fork is a new thread whose tools are not known, and a row
        // from before the record cannot say: both keep the route, so that no
        // thread is left without tools.
        let persisted = matches!(kind, OpenKind::Resume { .. })
            && transition::has_dynamic_tools(previous_extra);
        if can_declare && !defs.is_empty() {
            declared.clone_from(&fleet_tool_names);
            dynamic_tools = Some(
                defs.into_iter()
                    .map(|d| DynamicToolSpec::Function {
                        name: d.name.to_string(),
                        description: d.description,
                        input_schema: d.input_schema,
                    })
                    .collect(),
            );
        } else if persisted {
            // Served over the connection. Tools fleet gained since the thread
            // started are not visible to it until a new thread is started (a
            // plugin-driven rebuild, or a session started afresh).
        } else if let Some(route) = &tools.http {
            config.set(
                format!("mcp_servers.{FLEET_MCP_SERVER_NAME}"),
                json!({
                    "url": route.url,
                    "http_headers": { "Authorization": format!("Bearer {}", route.bearer) },
                    "enabled": true,
                    "required": false,
                }),
            );
            // Give the route time to come up before the first turn builds its
            // tool list.
            config.set("mcp_optional_startup_grace_ms", 10_000);
        } else if !defs.is_empty() {
            notices.push(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Warning,
                    code: "tools_unavailable".into(),
                    message:
                        "fleet tools cannot be added to this thread: codex cannot add dynamic \
                              tools to a resumed or forked thread and no HTTP MCP route was \
                              offered; tools the thread was started with are still served"
                            .to_owned(),
                    limit: None,
                    compaction: None,
                },
            });
        }
    }
    // A resume is the same thread, so its record stands; any other open is a
    // new thread whose record is exactly what was declared.
    if !matches!(kind, OpenKind::Resume { .. }) {
        native_extra = transition::extra_with_dynamic_tools(native_extra, &declared);
    }
    config.set(
        format!("shell_environment_policy.set.{SESSION_ID_ENV}"),
        spec.session.to_string(),
    );
    if let Some(credential) = &spec.credential {
        config.set(
            format!("shell_environment_policy.set.{SESSION_CREDENTIAL_ENV}"),
            credential.to_env_value(),
        );
    }
    if spec
        .env
        .iter()
        .any(|(name, value)| name == "FERRIC_HOME" && value.is_some())
    {
        config.set("allow_login_shell", false);
        for (name, value) in &spec.env {
            if matches!(
                name.as_str(),
                "PATH" | "FERRIC_HOME" | "CARGO_BUILD_JOBS" | "CARGO_INCREMENTAL"
            ) && let Some(value) = value
            {
                config.set(
                    format!("shell_environment_policy.set.{name}"),
                    value.clone(),
                );
            }
        }
    }

    let mode = spec.permission_mode;
    let scope = (&spec.env_inherit).into();
    let profile = cfg.app_server_profile(mode, overrides, env, scope);
    #[cfg(unix)]
    let configured = profile.clone();
    #[cfg(unix)]
    let (profile, inherited_shell_path) = {
        use fleet_proc::harness_path;
        use std::ffi::{OsStr, OsString};
        use std::{env, fs::Metadata, os::unix::fs::MetadataExt as _, path::Path};
        let mut profile = profile;
        let path = profile.env().iter().find(|(name, _)| name == "PATH");
        let path = path.map_or_else(
            || env::var_os("PATH").map(|path| harness_path(&path).unwrap_or(path)),
            |(_, path)| path.as_ref().map(OsString::from),
        );
        let shell_path = config
            .0
            .get(SHELL_PATH_KEY)
            .or_else(|| config.0.get("shell_environment_policy.set")?.get("PATH"))
            .or_else(|| {
                config
                    .0
                    .get("shell_environment_policy")?
                    .pointer("/set/PATH")
            })
            .and_then(Value::as_str);
        // An explicit policy can deliberately omit PATH.
        let custom_policy = |key: &str| {
            key == "shell_environment_policy" || key.starts_with("shell_environment_policy.")
        };
        let explicit_path = shell_path.is_some();
        let inherit = !cfg
            .extra_thread_config
            .iter()
            .any(|(key, _)| custom_policy(key))
            && !profile
                .config_overrides()
                .iter()
                .any(|(key, _)| custom_policy(key));
        let mut shell_path = shell_path.map(OsString::from);
        if let Some(dir) = &cfg.patch_bin {
            let search_path = path.as_deref().unwrap_or(OsStr::new("/usr/bin:/bin"));
            let name = Path::new(profile.binary());
            let bare = name.file_name() == Some(name.as_os_str());
            let empty = OsStr::new("");
            let search = if bare { search_path } else { empty };
            let display = name.display();
            let missing = || HarnessError::Unavailable(format!("cannot execute Codex: {display}"));
            let mut files = env::split_paths(search).map(|dir| dir.join(name));
            let executable = |meta: Metadata| meta.is_file() && meta.mode() & 0o111 != 0;
            let file = files.find(|file| file.metadata().is_ok_and(executable));
            let file = file.ok_or_else(|| HarnessError::MissingStartFile(display.to_string()))?;
            let binary = std::path::absolute(file).map_err(|_| missing())?;
            let target = binary.to_str().ok_or_else(missing)?;
            let shim = publish_patch_shim(dir, target)?;
            if let Some(base) = shell_path.as_deref().or(path.as_deref())
                && !base.is_empty()
            {
                let Ok(Ok(joined)) =
                    env::join_paths(std::iter::once(shim).chain(env::split_paths(base)))
                        .map(OsString::into_string)
                else {
                    return Err(HarnessError::Unavailable("invalid Codex PATH".into()));
                };
                if !explicit_path {
                    profile = profile.with_session_env(vec![(
                        "PATH".into(),
                        Some(shell_path_with_fallbacks(&joined)),
                    )]);
                }
                shell_path = Some(joined.into());
            }
            profile.binary = binary.into_os_string();
        }
        let shell_path = shell_path
            .or(path)
            .filter(|path| !path.is_empty())
            .and_then(|path| path.into_string().ok());
        let inherited_shell_path = inherit && !explicit_path && shell_path.is_some();
        if (explicit_path || inherited_shell_path)
            && let Some(path) = shell_path
        {
            config.set(SHELL_PATH_KEY, shell_path_with_fallbacks(&path));
        }
        (profile, inherited_shell_path)
    };
    #[cfg(not(unix))]
    let inherited_shell_path = false;
    Ok(OpenPlan {
        profile,
        #[cfg(unix)]
        configured,
        build_check: spec.launch_check(),
        kind,
        model,
        cwd: spec.cwd.to_string_lossy().into_owned(),
        policy: cfg.mode_policies.get(spec.permission_mode),
        developer_instructions: spec.system_prompt_append.clone(),
        config,
        inherited_shell_path,
        dynamic_tools,
        host,
        fleet_tool_names,
        notices,
        reasoning_effort: spec.reasoning_effort.as_ref().map(ToString::to_string),
        plugin_roots,
        native_extra,
    })
}

fn shell_path_with_fallbacks(path: &str) -> String {
    fleet_proc::harness_path(path.as_ref())
        .and_then(|path| path.into_string().ok())
        .unwrap_or_else(|| path.to_owned())
}

#[cfg(unix)]
fn publish_patch_shim(root: &std::path::Path, target: &str) -> Result<PathBuf, HarnessError> {
    use sha2::{Digest as _, Sha256};
    use std::{fs, io::Write as _, os::unix::fs::PermissionsExt as _};
    use std::{fs::DirBuilder, os::unix::fs::DirBuilderExt as _};
    let quoted = target.replace('\'', "'\\''");
    let script = format!(
        r#"#!/bin/sh
if [ "$#" -gt 1 ]; then
    echo 'Error: apply_patch accepts exactly one argument.' >&2
    exit 2
fi
if [ "$#" -eq 0 ]; then
    if [ -t 0 ]; then
        echo "Usage: apply_patch 'PATCH'
       echo 'PATCH' | apply_patch" >&2
        exit 2
    fi
    exec /bin/bash -p -c '
unset TMOUT
patch=
if ! {{ exec 3<&0; }} 2>/dev/null; then
    echo "Error: Failed to read PATCH from stdin." >&2
    exit 1
fi
exec 3<&-
if [ -d /dev/fd/0 ]; then
    echo "Error: Failed to read PATCH from stdin." >&2
    exit 1
fi
rc=0
LC_ALL=C IFS= read -r -d "" -n 131072 patch || rc=$?
if [ "$rc" -eq 0 ]; then
    echo "Error: PATCH exceeds 131071 bytes or contains NUL." >&2
    exit 1
fi
if [ "$rc" -ne 1 ]; then
    echo "Error: Failed to read PATCH from stdin." >&2
    exit 1
fi
if [ -z "$patch" ]; then
    echo "Usage: apply_patch '\''PATCH'\''
       echo '\''PATCH'\'' | apply_patch" >&2
    exit 2
fi
if ! (LC_ALL=C; case "$patch" in *$'\''\xf4'\''[$'\''\x90'\''-$'\''\xbf'\'']* | *[$'\''\xf5'\''-$'\''\xff'\'']*) exit 1 ;; esac); then
    echo "Error: Failed to read PATCH from stdin." >&2
    exit 1
fi
if ! printf "%s" "$patch" | /usr/bin/iconv -f UTF-8 -t UTF-8 >/dev/null 2>&1; then
    echo "Error: Failed to read PATCH from stdin." >&2
    exit 1
fi
exec "$1" --codex-run-as-apply-patch "$patch"
' _ '{quoted}'
fi
exec '{quoted}' --codex-run-as-apply-patch "$1"
"#
    );
    let dir = root.join(data_encoding::HEXLOWER.encode(&Sha256::digest(script.as_bytes())));
    let destination = dir.join("apply_patch");
    for path in [root, &dir] {
        DirBuilder::new().recursive(true).mode(0o700).create(path)?;
        if !fs::symlink_metadata(path)?.is_dir() {
            let message = format!("Not a real Codex shim directory: {}", path.display());
            return Err(HarnessError::Unavailable(message));
        }
    }
    fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
    if fs::symlink_metadata(&destination)
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o7777 == 0o700)
        && fs::read(&destination).is_ok_and(|bytes| bytes == script.as_bytes())
    {
        return Ok(dir);
    }
    let mut file = shim_tempfile::NamedTempFile::new_in(&dir)?;
    file.write_all(script.as_bytes())?;
    file.as_file()
        .set_permissions(fs::Permissions::from_mode(0o700))?;
    file.into_temp_path()
        .persist(destination)
        .map_err(|err| err.error)?;
    Ok(dir)
}

fn discovery_profile(
    cfg: &CodexConfig,
    build_env: &[(String, Option<String>)],
    inherited: &EnvInherit,
) -> SpawnProfile {
    cfg.app_server_profile(
        PermissionMode::default(),
        Vec::new(),
        build_env.to_vec(),
        EnvScope::from(inherited),
    )
}

fn has_old_slot_prefix(name: &str) -> bool {
    #[cfg(windows)]
    {
        name.get(..OLD_SLOT_PREFIX.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(OLD_SLOT_PREFIX))
    }
    #[cfg(not(windows))]
    {
        name.starts_with(OLD_SLOT_PREFIX)
    }
}

fn clear_old_slots(
    env: &mut Vec<(String, Option<String>)>,
    configured: &[(String, Option<String>)],
) {
    for (name, value) in env.iter_mut() {
        if has_old_slot_prefix(name) {
            *value = None;
        }
    }
    env.extend(
        configured
            .iter()
            .filter(|(name, _)| has_old_slot_prefix(name))
            .map(|(name, _)| (name.clone(), None)),
    );
}

#[cfg(windows)]
const MAX_NON_VERBATIM_DIR_UTF16: usize = 248;

#[cfg(windows)]
fn strip_verbatim_if_safe(path: &std::path::Path, path_raw: &str) -> Option<String> {
    let mut components = path.components();
    let Some(std::path::Component::Prefix(prefix)) = components.next() else {
        return None;
    };
    match prefix.kind() {
        std::path::Prefix::VerbatimDisk(_) => {}
        std::path::Prefix::VerbatimUNC(server, share) => {
            let server = server.to_str()?;
            let share = share.to_str()?;
            if server.contains('/')
                || share.contains('/')
                || server.ends_with(['.', ' '])
                || share.ends_with(['.', ' '])
                || fleet_core::win_fs::is_reserved_device_name(server)
                || fleet_core::win_fs::is_reserved_device_name(share)
            {
                return None;
            }
        }
        _ => return None,
    }
    let components_safe = components.all(|component| match component {
        std::path::Component::RootDir => true,
        std::path::Component::Normal(part) => part.to_str().is_some_and(|segment| {
            !segment.ends_with(['.', ' '])
                && !segment.contains('/')
                && !fleet_core::win_fs::is_reserved_device_name(segment)
        }),
        std::path::Component::Prefix(_)
        | std::path::Component::CurDir
        | std::path::Component::ParentDir => false,
    });
    if !components_safe {
        return None;
    }
    let stripped = fleet_core::win_fs::strip_verbatim(path_raw);
    (stripped.encode_utf16().count() < MAX_NON_VERBATIM_DIR_UTF16).then_some(stripped)
}

/// `selectedCapabilityRoots` entries for the session's plugin roots. The id
/// is the root directory's name (fleet names roots by content id).
fn capability_roots(roots: &[PathBuf]) -> Result<Vec<SelectedCapabilityRoot>, HarnessError> {
    roots
        .iter()
        .map(|root| {
            let absolute = std::path::absolute(root)?;
            let path_raw = absolute.to_str().ok_or_else(|| {
                HarnessError::Protocol(
                    "plugin root is not valid UTF-8, which the app-server protocol requires"
                        .to_owned(),
                )
            })?;
            #[cfg(windows)]
            let path =
                strip_verbatim_if_safe(&absolute, path_raw).unwrap_or_else(|| path_raw.to_owned());
            #[cfg(not(windows))]
            let path = path_raw;
            let id = absolute
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| HarnessError::Protocol("plugin root has no name".to_owned()))?;
            Ok(SelectedCapabilityRoot::local(id, path))
        })
        .collect()
}

/// The thread config entry for one extra MCP server.
///
/// Names become a TOML bare key inside the dotted config path, so only
/// `[A-Za-z0-9_-]` is accepted, and `fleet` is reserved for the injected
/// fleet tools.
fn mcp_server_config(server: &McpServerSpec) -> Result<(String, Value), HarnessError> {
    let name = server.name.as_str();
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(HarnessError::Protocol(format!(
            "mcp server name `{name}` must match [A-Za-z0-9_-]+"
        )));
    }
    if name == FLEET_MCP_SERVER_NAME {
        return Err(HarnessError::Protocol(format!(
            "mcp server name `{FLEET_MCP_SERVER_NAME}` is reserved for fleet tools"
        )));
    }
    let value = match &server.transport {
        McpTransport::Stdio { command, args, env } => {
            let mut v = json!({ "command": command, "args": args, "enabled": true });
            if !env.is_empty() {
                v["env"] = Value::Object(
                    env.iter()
                        .map(|(k, val)| (k.clone(), Value::String(val.clone())))
                        .collect(),
                );
            }
            v
        }
        McpTransport::Http { url, headers } => {
            let mut v = json!({ "url": url, "enabled": true });
            if !headers.is_empty() {
                v["http_headers"] = Value::Object(
                    headers
                        .iter()
                        .map(|(k, val)| (k.clone(), Value::String(val.clone())))
                        .collect(),
                );
            }
            v
        }
    };
    Ok((format!("mcp_servers.{name}"), value))
}

/// Converts the TOML literal produced by `endpoint::codex_config` (`"str"`,
/// `true`, `42`) into JSON for thread-scoped config. Anything that is not a
/// recognizable literal is kept as a string, which is also what Codex does
/// with an unparsable `-c` value.
pub(crate) fn toml_literal_to_json(literal: &str) -> Value {
    let literal = literal.trim();
    match literal {
        "true" => return Value::Bool(true),
        "false" => return Value::Bool(false),
        _ => {}
    }
    if let Some(inner) = literal.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        return Value::String(unescape_toml_basic(inner));
    }
    if let Ok(n) = literal.parse::<i64>() {
        return Value::from(n);
    }
    if let Ok(f) = literal.parse::<f64>()
        && let Some(n) = serde_json::Number::from_f64(f)
    {
        return Value::Number(n);
    }
    Value::String(literal.to_owned())
}

fn unescape_toml_basic(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some('"') => out.push('"'),
            // `\\` is one backslash; a dangling trailing backslash is kept.
            Some('\\') | None => out.push('\\'),
            Some(u @ ('u' | 'U')) => {
                let digits = if u == 'u' { 4 } else { 8 };
                let hex: String = chars.by_ref().take(digits).collect();
                match u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    Some(ch) => out.push(ch),
                    None => out.push('\u{fffd}'),
                }
            }
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests;
