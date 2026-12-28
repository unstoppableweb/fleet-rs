//! [`ClaudeDriver`]: spawns `claude` processes and wires them to the engine.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::Capabilities;
use fleet_core::capabilities::{ModelInfo, UsageReporting};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode};
use fleet_core::session_credential::cut_tail;
use fleet_harness::endpoint::{GatewayEnvBinding, GatewayEnvNames};
use fleet_harness::tools::FLEET_MCP_SERVER_NAME;
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessSession, ModelsSaved, SessionSpec,
};
use fleet_proc::{Child, ExitKind, ProcError, ShutdownLadder, SpawnSpec, Supervisor};
use parking_lot::Mutex;

use crate::catalog::ModelCache;
use crate::config::ClaudeConfig;
use crate::engine::{self, Limits, Params, ProcessControl, Reaped};
use crate::session::{ClaudeSession, LoadedPlugins};
use crate::shared::Shared;
use crate::{help, launch};

/// How long `reaped` waits for the leader to be reaped.
const REAP_WAIT: Duration = Duration::from_secs(10);
/// Longest stderr tail put into an error message.
const STDERR_TAIL_IN_ERROR: usize = 2000;

/// How soon a failed `claude --help` is tried again.
const HELP_RETRY: Duration = Duration::from_secs(60);

/// Maximum time `ClaudeDriver::shutdown` waits for Windows MCP spill cleanup barriers.
#[cfg(windows)]
const SPILL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

type Registry = Arc<Mutex<HashMap<u64, Weak<ClaudeSession>>>>;

/// Where the one `claude --help` read stands.
#[derive(Debug, Clone, Copy, Default)]
enum HelpProbe {
    #[default]
    Unread,
    Read,
    /// Failed at this time; tried again after [`HELP_RETRY`].
    Failed(Instant),
}

/// Runs Claude Code sessions: one `claude` process per session, driven over
/// the stream-json control protocol.
#[derive(Debug, Clone)]
pub struct ClaudeDriver {
    config: Arc<ClaudeConfig>,
    gateway_env: Arc<GatewayEnvBinding>,
    supervisor: Supervisor,
    live: Registry,
    next_id: Arc<AtomicU64>,
    /// The models the newest `initialize` answer listed.
    models: ModelCache,
    /// Whether the model aliases in `claude --help` are known yet.
    help: Arc<tokio::sync::Mutex<HelpProbe>>,
    /// Active Windows MCP config spill lifecycles tracked for shutdown.
    #[cfg(windows)]
    mcp_spills: Arc<Mutex<McpSpillRegistry>>,
    #[cfg(all(windows, test))]
    test_hooks: Arc<DriverTestHooks>,
}

impl ClaudeDriver {
    /// A driver spawning children through `supervisor`.
    #[must_use]
    pub fn new(config: ClaudeConfig, supervisor: Supervisor) -> Self {
        Self {
            config: Arc::new(config),
            gateway_env: Arc::default(),
            supervisor,
            live: Arc::new(Mutex::new(HashMap::new())),
            next_id: Arc::new(AtomicU64::new(0)),
            models: ModelCache::default(),
            help: Arc::default(),
            #[cfg(windows)]
            mcp_spills: Arc::new(Mutex::new(McpSpillRegistry::default())),
            #[cfg(all(windows, test))]
            test_hooks: Arc::default(),
        }
    }

    #[cfg(windows)]
    fn register_windows_mcp_spill(&self) -> Result<PendingWriteGuard, HarnessError> {
        let mut spills = self.mcp_spills.lock();
        if spills.shutting_down {
            return Err(HarnessError::Closed);
        }
        let spill_key = spills.next_key;
        spills.next_key = spills.next_key.wrapping_add(1);
        let mcp_spills = Arc::clone(&self.mcp_spills);
        let cleanup = TempMcpCleanup::new_pending(move || {
            mcp_spills.lock().active.remove(&spill_key);
        });
        #[cfg(test)]
        if let Some(hook) = self.test_hooks.before_delete.lock().take() {
            cleanup.set_before_delete(hook);
        }
        spills.active.insert(spill_key, cleanup.barrier());
        Ok(PendingWriteGuard::new(cleanup))
    }

    #[cfg(windows)]
    async fn drain_mcp_spills(&self, drain_timeout: Duration) {
        let drain = async {
            loop {
                let barriers: Vec<TempMcpCleanupBarrier> =
                    self.mcp_spills.lock().active.values().cloned().collect();
                if barriers.is_empty() {
                    return;
                }
                futures::future::join_all(barriers.iter().map(TempMcpCleanupBarrier::wait)).await;
            }
        };
        if tokio::time::timeout(drain_timeout, drain).await.is_err() {
            let remaining = self.mcp_spills.lock().active.len();
            tracing::warn!(
                remaining,
                "timed out waiting for temporary MCP config cleanup during shutdown"
            );
        }
    }

    async fn shutdown_with_spill_drain_timeout(&self, #[cfg(windows)] drain_timeout: Duration) {
        #[cfg(windows)]
        let initializing: Vec<InitializingSession> = {
            let mut spills = self.mcp_spills.lock();
            spills.shutting_down = true;
            spills
                .initializing
                .drain()
                .map(|(_, entry)| entry)
                .collect()
        };
        #[cfg(windows)]
        for entry in initializing {
            entry.cancel.cancel();
            let _ = entry.child.kill_tree();
        }
        let sessions: Vec<Arc<ClaudeSession>> = self
            .live
            .lock()
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        let closing = sessions.iter().map(|s| s.close(CloseMode::Stop));
        for result in futures::future::join_all(closing).await {
            if let Err(error) = result {
                tracing::warn!(%error, "closing a claude session failed during shutdown");
            }
        }
        // `close` only starts the stop; wait for the processes to be gone.
        futures::future::join_all(sessions.iter().map(|s| s.wait_closed())).await;
        #[cfg(windows)]
        self.drain_mcp_spills(drain_timeout).await;
    }

    #[cfg(all(windows, test))]
    fn active_spill_count(&self) -> usize {
        self.mcp_spills.lock().active.len()
    }

    /// The driver's configuration.
    #[must_use]
    pub fn config(&self) -> &ClaudeConfig {
        &self.config
    }

    /// Reads the model aliases `claude --help` documents, once (a failure is
    /// retried after a minute). Concurrent callers wait for the one read.
    async fn read_help(&self) {
        let mut state = self.help.lock().await;
        match *state {
            HelpProbe::Read => return,
            HelpProbe::Failed(at) if at.elapsed() < HELP_RETRY => return,
            HelpProbe::Unread | HelpProbe::Failed(_) => {}
        }
        let aliases =
            help::documented_aliases(&self.config.binary, help::TIMEOUT, self.gateway_env.get())
                .await;
        *state = if let Some(aliases) = aliases {
            self.models.set_documented(aliases);
            HelpProbe::Read
        } else {
            tracing::debug!(
                binary = %self.config.binary.display(),
                "could not read the model aliases from `claude --help`"
            );
            HelpProbe::Failed(Instant::now())
        };
    }

    /// Sessions currently open on this driver.
    #[must_use]
    pub fn open_sessions(&self) -> usize {
        self.live.lock().len()
    }
}

#[async_trait]
impl HarnessDriver for ClaudeDriver {
    fn set_gateway_env_names(&self, names: GatewayEnvNames) -> Result<(), HarnessError> {
        self.gateway_env.bind(&names)
    }

    fn preallocate_fork(&self, child: fleet_core::SessionId) -> Option<NativeRef> {
        Some(NativeRef {
            id: Some(child.as_uuid().to_string()),
            ..NativeRef::default()
        })
    }

    fn kind(&self) -> HarnessKind {
        HarnessKind::Claude
    }

    fn capabilities(&self, _agent: Option<&str>) -> Capabilities {
        Capabilities {
            // A user message written mid-turn is held by the CLI and folded
            // into the running turn at its next tool boundary; one with no
            // boundary left runs as the next turn (research, "Steering a
            // running turn").
            steer_mid_turn: true,
            interrupt: true,
            resume: true,
            fork: true,
            // `/compact [instructions]` as a user message (the CLI's own
            // slash command; see `ClaudeSession::compact`).
            compact: true,
            compact_instructions: true,
            native_subagents: true,
            in_band_tools: true,
            mcp_stdio: true,
            mcp_http: true,
            plan_updates: true,
            model_select: true,
            reasoning_effort: true,
            speed: false,
            plugins: true,
            endpoint_routing: true,
            // Images as base64 image blocks, other files as paths in the
            // prompt (`session.rs`, `read_attached`).
            attachments: true,
            image_input: true,
            system_prompt: true,
            usage: UsageReporting::PerTurn,
            permission_modes: vec![
                PermissionMode::Ask,
                PermissionMode::AcceptEdits,
                PermissionMode::Plan,
                PermissionMode::FullAccess,
            ],
            sessions_per_process: 1,
            account_plan: None,
        }
    }

    async fn models(&self, _agent: Option<&str>) -> Vec<ModelInfo> {
        self.read_help().await;
        self.models.get()
    }

    fn restore_models(&self, agent: Option<&str>, models: Vec<ModelInfo>) {
        // One list for every Claude agent: the family has none of its own.
        if agent.is_none() {
            self.models.restore(models);
        }
    }

    fn save_models_with(&self, saved: ModelsSaved) {
        self.models.save_with(saved);
    }

    fn effort_levels(&self, _agent: Option<&str>) -> &'static [&'static str] {
        crate::catalog::EFFORT_LEVELS
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let cfg = &*self.config;
        let launch = launch::plan(cfg, &spec)?;
        #[cfg(windows)]
        let (launch_args, mcp_file_guard) = {
            spec.ensure_can_open()?;
            if let Some(spilled) = launch.mcp_config_file {
                let pending = self.register_windows_mcp_spill()?;
                #[cfg(test)]
                let spill_hooks = self.test_hooks.spill_hooks.lock().take();
                materialize_windows_mcp_config_async(
                    cfg.binary.clone(),
                    cfg.runtime_dir.clone(),
                    launch.session_id.clone(),
                    launch.args,
                    Some(spilled),
                    pending,
                    #[cfg(test)]
                    spill_hooks,
                )
                .await?
            } else {
                if self.mcp_spills.lock().shutting_down {
                    return Err(HarnessError::Closed);
                }
                (launch.args, None)
            }
        };
        #[cfg(not(windows))]
        let launch_args = launch.args;
        let fork_discard = matches!(spec.resume_mode, fleet_harness::ResumeMode::Fork { .. })
            .then(|| (sink.clone(), launch.session_id.clone()));

        let key = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut retried = false;
        let spawned = loop {
            let mut policy = launch::env_policy(&spec.env_inherit);
            for (key, value) in &launch.env {
                policy = match value {
                    Some(value) => policy.set(key, value),
                    None => policy.remove(key),
                };
            }
            let mut process = SpawnSpec::new(&cfg.binary)
                .args(&launch_args)
                .cwd(&spec.cwd)
                .env(policy.with_harness_path())
                .label(format!("claude:{}", spec.session));
            process.stderr_probe = Some(recent_auth);
            if spec.system_prompt_append.is_some() {
                process = process.stderr(fleet_proc::StdioMode::Null);
            }
            #[cfg(windows)]
            if let Err(error) = spec.ensure_can_open() {
                cleanup_windows_mcp_file(mcp_file_guard).await;
                return Err(error);
            }
            #[cfg(not(windows))]
            spec.ensure_can_open()?;
            #[cfg(windows)]
            let outcome = {
                let mut spills = self.mcp_spills.lock();
                if spills.shutting_down {
                    Err(HarnessError::Closed)
                } else if let Err(error) = spec.ensure_can_open() {
                    Err(error)
                } else {
                    Ok(self
                        .gateway_env
                        .spawn_session(&self.supervisor, process, &[], &launch.env)
                        .map(|mut child| {
                            let pipes = child.take_stdin().zip(child.take_stdout());
                            let child = Arc::new(child);
                            let cancel = tokio_util::sync::CancellationToken::new();
                            let entry = InitializingSession {
                                child: Arc::clone(&child),
                                cancel: cancel.clone(),
                            };
                            spills.initializing.insert(key, entry);
                            let guard = InitializingGuard {
                                spills: Arc::clone(&self.mcp_spills),
                                key: Some(key),
                                child: Arc::clone(&child),
                                actor_abort: None,
                                fork_discard: None,
                            };
                            (child, pipes, guard, cancel)
                        }))
                }
            };
            #[cfg(windows)]
            let result = match outcome {
                Ok(result) => result,
                Err(error) => {
                    cleanup_windows_mcp_file(mcp_file_guard).await;
                    return Err(error);
                }
            };
            #[cfg(not(windows))]
            let result =
                self.gateway_env
                    .spawn_session(&self.supervisor, process, &[], &launch.env);
            let missing = matches!(&result, Err(ProcError::Spawn { source, .. }) if source.kind() == std::io::ErrorKind::NotFound);
            let retry = !retried && missing && {
                let metadata = tokio::fs::metadata(&spec.cwd).await;
                metadata.is_ok_and(|m| m.is_dir())
            };
            if !retry {
                #[cfg(windows)]
                match result {
                    Ok(child) => break child,
                    Err(error) => {
                        cleanup_windows_mcp_file(mcp_file_guard).await;
                        return Err(launch_error(cfg, &error));
                    }
                }
                #[cfg(not(windows))]
                break result.map_err(|error| launch_error(cfg, &error))?;
            }
            retried = true;
        };
        #[cfg(windows)]
        let (child, pipes, mut init_guard, init_cancel) = spawned;
        #[cfg(not(windows))]
        let mut child = spawned;
        if let Some(on_process) = &spec.on_process {
            on_process(child.pid());
        }
        #[cfg(not(windows))]
        let pipes = child.take_stdin().zip(child.take_stdout());
        #[cfg(not(windows))]
        let child = Arc::new(child);
        let Some((stdin, stdout)) = pipes else {
            #[cfg(windows)]
            init_guard.unregister_and_disarm();
            let _ = child.kill_tree();
            #[cfg(windows)]
            cleanup_windows_mcp_file(mcp_file_guard).await;
            confirm_failed_fork_reap(fork_discard, child);
            return Err(HarnessError::Protocol(
                "claude stdio was not piped".to_owned(),
            ));
        };

        let native = NativeRef {
            id: Some(launch.session_id.clone()),
            extra: {
                // A fork at an earlier message cannot use the source's latest
                // baseline. Its first cumulative-only report stays unknown.
                let extra = if matches!(
                    spec.resume_mode,
                    fleet_harness::ResumeMode::Fork { at: Some(_) }
                ) {
                    None
                } else {
                    spec.resume.as_ref().map(|native| &native.extra)
                };
                crate::usage::Tracker::new(launch.fresh, extra.unwrap_or(&serde_json::Value::Null))
                    .extra()
            },
        };
        let shared = Arc::new(Shared::new(
            spec.session,
            native,
            spec.permission_mode,
            launch.allow_full_access,
        ));
        let limits = Limits {
            max_line_bytes: cfg.max_line_bytes,
            startup_timeout: cfg.startup_timeout,
            control_timeout: cfg.control_timeout,
            interrupt_timeout: cfg.interrupt_timeout,
            shutdown_budget: cfg.shutdown_budget(),
        };
        let live = Arc::clone(&self.live);
        let sdk_tools = spec.tools.as_ref().map(|t| Arc::clone(&t.host));
        let proc: Arc<dyn ProcessControl> = Arc::new(ChildProc {
            child: Arc::clone(&child),
            ladder: cfg.shutdown,
        });
        #[cfg(windows)]
        let mcp_cleanup_barrier = mcp_file_guard.as_ref().map(TempMcpConfigFile::barrier);
        let link = engine::spawn(
            stdout,
            stdin,
            Params {
                delegate: spec.parent.is_some(),
                shared,
                sink,
                tools: sdk_tools.clone(),
                managed: spec.managed_mcp,
                proc,
                limits,
                fresh: launch.fresh,
                on_exit: Box::new(move || {
                    #[cfg(windows)]
                    drop(mcp_file_guard);
                    live.lock().remove(&key);
                }),
                models: self.models.clone(),
                build_check: spec.check_open,
            },
        );
        #[cfg(windows)]
        {
            init_guard.actor_abort = Some(link.abort_handle());
            init_guard.fork_discard = fork_discard.clone();
        }

        #[cfg(all(windows, test))]
        if !init_cancel.is_cancelled()
            && let Some(tx) = self.test_hooks.on_initializing.lock().take()
        {
            let _ = tx.send(());
        }

        // `initialize` proves the child is alive and speaks the protocol,
        // and registers the in-band fleet tool server when there is one.
        #[cfg(windows)]
        let init = tokio::select! {
            biased;
            () = init_cancel.cancelled() => Err(HarnessError::Closed),
            res = tokio::time::timeout(
                cfg.startup_timeout + Duration::from_secs(5),
                link.initialize(spec.system_prompt_append),
            ) => res.unwrap_or(Err(HarnessError::Timeout("initialize"))),
        };
        #[cfg(not(windows))]
        let init = tokio::time::timeout(
            cfg.startup_timeout + Duration::from_secs(5),
            link.initialize(spec.system_prompt_append),
        )
        .await
        .unwrap_or(Err(HarnessError::Timeout("initialize")));
        if let Err(error) = init {
            #[cfg(windows)]
            let canceled = init_cancel.is_cancelled();
            #[cfg(windows)]
            init_guard.unregister_and_disarm();
            let _ = child.kill_tree();
            link.abort_and_wait().await;
            #[cfg(windows)]
            if let Some(barrier) = mcp_cleanup_barrier {
                barrier.wait().await;
            }
            #[cfg(windows)]
            let error = if canceled {
                HarnessError::Closed
            } else {
                startup_error(error, &child)
            };
            #[cfg(not(windows))]
            let error = startup_error(error, &child);
            confirm_failed_fork_reap(fork_discard, child);
            return Err(error);
        }
        tracing::debug!(
            session = %spec.session,
            pid = child.pid(),
            tools = sdk_tools.is_some(),
            "claude session ready (mcp server `{FLEET_MCP_SERVER_NAME}`)"
        );

        let loaded = LoadedPlugins {
            dirs: spec.plugin_roots.iter().cloned().collect(),
            mcp: spec.mcp_servers.clone(),
        };
        let session = Arc::new(ClaudeSession::new(link, cfg.shutdown_budget(), loaded));
        #[cfg(all(windows, test))]
        {
            let hook = self.test_hooks.before_live_insert.lock().take();
            if let Some(hook) = hook {
                let _ = hook.arrived.send(());
                let _ = hook.proceed.await;
            }
        }
        #[cfg(windows)]
        let inserted = {
            let mut spills = self.mcp_spills.lock();
            if let Some(init_key) = init_guard.disarm() {
                spills.initializing.remove(&init_key);
            }
            if spills.shutting_down {
                false
            } else {
                self.live.lock().insert(key, Arc::downgrade(&session));
                true
            }
        };
        #[cfg(windows)]
        if !inserted {
            let _ = child.kill_tree();
            if let Ok(session) = Arc::try_unwrap(session) {
                session.abort_and_wait().await;
            }
            if let Some(barrier) = mcp_cleanup_barrier {
                barrier.wait().await;
            }
            confirm_failed_fork_reap(fork_discard, child);
            return Err(HarnessError::Closed);
        }
        #[cfg(not(windows))]
        self.live.lock().insert(key, Arc::downgrade(&session));
        Ok(session)
    }

    async fn shutdown(&self) {
        self.shutdown_with_spill_drain_timeout(
            #[cfg(windows)]
            SPILL_DRAIN_TIMEOUT,
        )
        .await;
    }
}

fn confirm_failed_fork_reap(discard: Option<(EventSink, String)>, child: Arc<Child>) {
    if let Some((sink, id)) = discard {
        tokio::spawn(async move {
            if matches!(
                tokio::time::timeout(REAP_WAIT, child.wait()).await,
                Ok(Ok(_))
            ) {
                let _ = sink
                    .confirm_fork_discard(NativeRef {
                        id: Some(id),
                        ..NativeRef::default()
                    })
                    .await;
            }
        });
    }
}

/// [`ProcessControl`] over a supervised child.
#[derive(Debug)]
struct ChildProc {
    child: Arc<Child>,
    ladder: ShutdownLadder,
}

#[async_trait]
impl ProcessControl for ChildProc {
    fn pid(&self) -> Option<u32> {
        Some(self.child.pid())
    }

    fn begin_shutdown(&self) {
        let child = Arc::clone(&self.child);
        let ladder = self.ladder;
        tokio::spawn(async move {
            if let Err(error) = child.shutdown(ladder).await {
                tracing::warn!(pid = child.pid(), %error, "claude stop ladder failed");
            }
        });
    }

    fn kill(&self) {
        let _ = self.child.kill_tree();
    }

    fn reap_confirmed(&self) -> bool {
        self.child.try_status().is_some()
    }

    async fn wait_for_reap(&self) -> bool {
        self.child.wait().await.is_ok()
    }

    async fn reaped(&self) -> Reaped {
        let (exit, exited) = match tokio::time::timeout(REAP_WAIT, self.child.wait()).await {
            Ok(Ok(status)) => (describe_exit(ExitKind::from_status(status)), true),
            Ok(Err(error)) => (format!("exit status unavailable ({error})"), false),
            Err(_) => {
                let _ = self.child.kill_tree();
                // The kill is only asked for: the exit counts once it is seen.
                match tokio::time::timeout(REAP_WAIT, self.child.wait()).await {
                    Ok(Ok(_)) => ("did not exit; killed".to_owned(), true),
                    Ok(Err(error)) => (
                        format!("did not exit; killed, exit status unavailable ({error})"),
                        false,
                    ),
                    Err(_) => (
                        "did not exit; kill asked for, exit not seen".to_owned(),
                        false,
                    ),
                }
            }
        };
        let stderr = self.child.stderr_tail();
        let lost = self.child.stderr_dropped_bytes() > 0;
        let tail = tail_of(&stderr, STDERR_TAIL_IN_ERROR, lost);
        let detail = if tail.is_empty() {
            exit
        } else {
            format!("{exit}; stderr: {tail}")
        };
        Reaped { detail, exited }
    }
}

fn describe_exit(kind: ExitKind) -> String {
    match kind {
        ExitKind::Success => "exit code 0".to_owned(),
        ExitKind::Code(code) => format!("exit code {code}"),
        ExitKind::Signal(signal) => format!("killed by signal {signal}"),
        ExitKind::Unknown => "exit status unknown".to_owned(),
    }
}

/// The last `max` bytes of `s`, marked when the start is missing.
fn tail_of(s: &str, max: usize, lost: bool) -> String {
    let (tail, cut) = cut_tail(s, max, lost);
    format!("{}{tail}", if cut { "..." } else { "" })
}

fn launch_error(cfg: &ClaudeConfig, error: &ProcError) -> HarnessError {
    HarnessError::Launch {
        program: cfg.binary.to_string_lossy().into_owned(),
        message: error.to_string(),
    }
}

#[cfg(windows)]
#[derive(Debug)]
struct InitializingSession {
    child: Arc<Child>,
    cancel: tokio_util::sync::CancellationToken,
}

#[cfg(windows)]
struct InitializingGuard {
    spills: Arc<Mutex<McpSpillRegistry>>,
    key: Option<u64>,
    child: Arc<Child>,
    actor_abort: Option<tokio::task::AbortHandle>,
    fork_discard: Option<(EventSink, String)>,
}

#[cfg(windows)]
impl InitializingGuard {
    fn disarm(&mut self) -> Option<u64> {
        self.actor_abort = None;
        self.fork_discard = None;
        self.key.take()
    }

    fn unregister_and_disarm(&mut self) {
        if let Some(key) = self.disarm() {
            self.spills.lock().initializing.remove(&key);
        }
    }
}

#[cfg(windows)]
impl Drop for InitializingGuard {
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        self.spills.lock().initializing.remove(&key);
        let _ = self.child.kill_tree();
        if let Some(abort) = self.actor_abort.take() {
            abort.abort();
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let child = Arc::clone(&self.child);
            let discard = self.fork_discard.take();
            handle.spawn(async move {
                if matches!(
                    tokio::time::timeout(REAP_WAIT, child.wait()).await,
                    Ok(Ok(_))
                ) && let Some((sink, id)) = discard
                {
                    let _ = sink
                        .confirm_fork_discard(NativeRef {
                            id: Some(id),
                            ..NativeRef::default()
                        })
                        .await;
                }
            });
        }
    }
}

#[cfg(windows)]
#[derive(Debug, Default)]
struct McpSpillRegistry {
    shutting_down: bool,
    next_key: u64,
    active: HashMap<u64, TempMcpCleanupBarrier>,
    initializing: HashMap<u64, InitializingSession>,
}

#[cfg(all(windows, test))]
struct BeforeLiveInsertHook {
    arrived: tokio::sync::oneshot::Sender<()>,
    proceed: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(all(windows, test))]
#[derive(Default)]
struct DriverTestHooks {
    spill_hooks: Mutex<Option<SpillTestHooks>>,
    before_delete: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    on_initializing: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    before_live_insert: Mutex<Option<BeforeLiveInsertHook>>,
}

#[cfg(all(windows, test))]
impl std::fmt::Debug for DriverTestHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DriverTestHooks").finish_non_exhaustive()
    }
}

#[cfg(windows)]
struct TempMcpCleanup {
    path: Mutex<Option<std::path::PathBuf>>,
    done: tokio::sync::watch::Sender<bool>,
    on_done: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_delete: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    delete_thread: Arc<Mutex<Option<std::thread::ThreadId>>>,
}

#[cfg(windows)]
impl TempMcpCleanup {
    fn new_pending(on_done: impl FnOnce() + Send + 'static) -> Arc<Self> {
        let (done, _) = tokio::sync::watch::channel(false);
        Arc::new(Self {
            path: Mutex::new(None),
            done,
            on_done: Mutex::new(Some(Box::new(on_done))),
            #[cfg(test)]
            before_delete: Mutex::new(None),
            #[cfg(test)]
            delete_thread: Arc::new(Mutex::new(None)),
        })
    }

    #[cfg(test)]
    fn new_unregistered() -> Arc<Self> {
        let (done, _) = tokio::sync::watch::channel(false);
        Arc::new(Self {
            path: Mutex::new(None),
            done,
            on_done: Mutex::new(None),
            before_delete: Mutex::new(None),
            delete_thread: Arc::new(Mutex::new(None)),
        })
    }

    fn set_path(&self, path: std::path::PathBuf) {
        *self.path.lock() = Some(path);
    }

    fn take_path(&self) -> Option<std::path::PathBuf> {
        self.path.lock().take()
    }

    #[cfg(test)]
    fn set_before_delete(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.before_delete.lock() = Some(hook);
    }

    fn barrier(&self) -> TempMcpCleanupBarrier {
        TempMcpCleanupBarrier {
            done: self.done.subscribe(),
            #[cfg(test)]
            delete_thread: Arc::clone(&self.delete_thread),
        }
    }

    #[cfg(test)]
    fn record_delete_thread(&self) {
        *self.delete_thread.lock() = Some(std::thread::current().id());
    }

    fn mark_done(&self) {
        if let Some(callback) = self.on_done.lock().take() {
            callback();
        }
        let _ = self.done.send(true);
    }
}

#[cfg(windows)]
#[derive(Debug, Clone)]
struct TempMcpCleanupBarrier {
    done: tokio::sync::watch::Receiver<bool>,
    #[cfg(test)]
    delete_thread: Arc<Mutex<Option<std::thread::ThreadId>>>,
}

#[cfg(windows)]
impl TempMcpCleanupBarrier {
    async fn wait(&self) {
        let mut rx = self.done.clone();
        let _ = rx.wait_for(|done| *done).await;
    }

    #[cfg(test)]
    fn delete_thread(&self) -> Option<std::thread::ThreadId> {
        *self.delete_thread.lock()
    }
}

#[cfg(windows)]
struct PendingWriteGuard {
    cleanup: Arc<TempMcpCleanup>,
    armed: bool,
}

#[cfg(windows)]
impl PendingWriteGuard {
    fn new(cleanup: Arc<TempMcpCleanup>) -> Self {
        Self {
            cleanup,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

#[cfg(windows)]
impl Drop for PendingWriteGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(path) = self.cleanup.take_path() {
            #[cfg(test)]
            if let Some(hook) = self.cleanup.before_delete.lock().take() {
                hook();
            }
            #[cfg(test)]
            self.cleanup.record_delete_thread();
            remove_temp_mcp_file(&path);
        }
        self.cleanup.mark_done();
    }
}

#[cfg(windows)]
struct BlockingDeleteGuard {
    cleanup: Arc<TempMcpCleanup>,
    path: Option<std::path::PathBuf>,
}

#[cfg(windows)]
impl BlockingDeleteGuard {
    fn run(mut self) {
        if let Some(path) = self.path.take() {
            #[cfg(test)]
            if let Some(hook) = self.cleanup.before_delete.lock().take() {
                hook();
            }
            #[cfg(test)]
            self.cleanup.record_delete_thread();
            remove_temp_mcp_file(&path);
        }
        self.cleanup.mark_done();
    }
}

#[cfg(windows)]
impl Drop for BlockingDeleteGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            #[cfg(test)]
            if let Some(hook) = self.cleanup.before_delete.lock().take() {
                hook();
            }
            #[cfg(test)]
            self.cleanup.record_delete_thread();
            remove_temp_mcp_file(&path);
        }
        self.cleanup.mark_done();
    }
}

#[cfg(windows)]
struct TempMcpConfigFile {
    cleanup: Arc<TempMcpCleanup>,
}

#[cfg(windows)]
impl TempMcpConfigFile {
    fn from_cleanup(cleanup: Arc<TempMcpCleanup>) -> Self {
        Self { cleanup }
    }

    fn barrier(&self) -> TempMcpCleanupBarrier {
        self.cleanup.barrier()
    }

    #[cfg(test)]
    fn path(&self) -> Option<std::path::PathBuf> {
        self.cleanup.path.lock().clone()
    }

    fn take_delete_guard(&self) -> Option<BlockingDeleteGuard> {
        self.cleanup.take_path().map(|path| BlockingDeleteGuard {
            cleanup: Arc::clone(&self.cleanup),
            path: Some(path),
        })
    }

    fn remove_blocking(self) {
        if let Some(delete) = self.take_delete_guard() {
            delete.run();
        } else {
            self.cleanup.mark_done();
        }
    }

    async fn cleanup(self) {
        let barrier = self.barrier();
        if let Some(delete) = self.take_delete_guard() {
            let _ = tokio::task::spawn_blocking(move || delete.run()).await;
        } else {
            barrier.wait().await;
        }
    }
}

#[cfg(windows)]
impl Drop for TempMcpConfigFile {
    fn drop(&mut self) {
        let Some(delete) = self.take_delete_guard() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || delete.run());
        } else {
            delete.run();
        }
    }
}

#[cfg(windows)]
async fn cleanup_windows_mcp_file(guard: Option<TempMcpConfigFile>) {
    if let Some(guard) = guard {
        guard.cleanup().await;
    }
}

#[cfg(windows)]
fn remove_temp_mcp_file(path: &std::path::Path) {
    const MAX_ATTEMPTS: usize = 5;
    const RETRY_DELAY: Duration = Duration::from_millis(20);
    const ERROR_ACCESS_DENIED: i32 = 5;
    const ERROR_SHARING_VIOLATION: i32 = 32;
    const ERROR_LOCK_VIOLATION: i32 = 33;

    for attempt in 0..MAX_ATTEMPTS {
        match std::fs::remove_file(path) {
            Ok(()) => return,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return,
            Err(err)
                if attempt + 1 < MAX_ATTEMPTS
                    && matches!(
                        err.raw_os_error(),
                        Some(ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION)
                    ) =>
            {
                std::thread::sleep(RETRY_DELAY);
            }
            Err(err) => {
                tracing::debug!(kind = ?err.kind(), "could not remove temporary MCP config file");
                return;
            }
        }
    }
}

#[cfg(all(windows, test))]
struct SpillTestHooks {
    after_write: Box<dyn FnOnce(std::thread::ThreadId, Option<TempMcpCleanupBarrier>) + Send>,
    after_send: Box<dyn FnOnce() + Send>,
}

/// Offloads Windows `--mcp-config` spill file materialization onto Tokio's
/// blocking pool with cancel-safe cleanup if the caller's future is dropped.
#[cfg(windows)]
async fn materialize_windows_mcp_config_async(
    binary: std::path::PathBuf,
    runtime_dir: Option<std::path::PathBuf>,
    session_id: String,
    args: Vec<std::ffi::OsString>,
    spilled: Option<launch::SpilledMcpConfig>,
    mut pending: PendingWriteGuard,
    #[cfg(test)] hooks: Option<SpillTestHooks>,
) -> Result<(Vec<std::ffi::OsString>, Option<TempMcpConfigFile>), HarnessError> {
    let Some(spilled) = spilled else {
        drop(pending);
        return Ok((args, None));
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let result = materialize_windows_mcp_config_parts(
            &binary,
            runtime_dir.as_deref(),
            &session_id,
            args,
            Some(spilled),
            Arc::clone(&pending.cleanup),
        );
        #[cfg(test)]
        let after_send = hooks.map(|hooks| {
            let barrier = Some(pending.cleanup.barrier());
            (hooks.after_write)(std::thread::current().id(), barrier);
            hooks.after_send
        });
        match result {
            Ok((args, guard)) => {
                let cleanup = Arc::clone(&pending.cleanup);
                pending.disarm();
                if let Err(Ok((_, guard))) = tx.send(Ok((args, guard))) {
                    if let Some(guard) = guard {
                        guard.remove_blocking();
                    } else {
                        cleanup.mark_done();
                    }
                }
            }
            Err(error) => {
                drop(pending);
                let _ = tx.send(Err(error));
            }
        }
        #[cfg(test)]
        if let Some(after_send) = after_send {
            after_send();
        }
    });
    rx.await.map_err(|_| {
        HarnessError::Protocol("MCP config file writer task exited unexpectedly".to_owned())
    })?
}

/// Writes an oversized Windows `--mcp-config` payload into a private
/// owner-only session-scoped file inside `runtime_dir` and inserts
/// `--mcp-config=<path>` at its planned argument slot, enforcing the
/// Windows UTF-16 command-line ceiling afterwards.
#[cfg(windows)]
fn materialize_windows_mcp_config_parts(
    binary: &std::path::Path,
    runtime_dir: Option<&std::path::Path>,
    session_id: &str,
    mut args: Vec<std::ffi::OsString>,
    spilled: Option<launch::SpilledMcpConfig>,
    cleanup: Arc<TempMcpCleanup>,
) -> Result<(Vec<std::ffi::OsString>, Option<TempMcpConfigFile>), HarnessError> {
    use std::io::Write as _;

    let Some(spilled) = spilled else {
        return Ok((args, None));
    };
    let Some(run_dir) = runtime_dir else {
        return Err(HarnessError::Protocol(
            "MCP server config exceeds the Windows inline command-line budget and no runtime directory is configured"
                .to_owned(),
        ));
    };
    let run_dir = std::path::absolute(run_dir).map_err(|error| {
        HarnessError::Protocol(format!(
            "cannot resolve runtime directory for MCP config: {error}"
        ))
    })?;
    fleet_core::win_ipc_acl::ensure_private_dir(&run_dir).map_err(|error| {
        HarnessError::Protocol(format!(
            "cannot prepare private runtime directory for MCP config: {error}"
        ))
    })?;
    let safe_id: String = session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(64)
        .collect();
    let nonce = uuid::Uuid::now_v7();
    let path = run_dir.join(format!("claude-mcp-{safe_id}-{nonce}.json"));
    let mut file = fleet_core::win_ipc_acl::create_private_file_new(&path).map_err(|error| {
        HarnessError::Protocol(format!("cannot create private MCP config file: {error}"))
    })?;
    cleanup.set_path(path.clone());
    let guard = TempMcpConfigFile::from_cleanup(cleanup);
    let write_result = file.write_all(spilled.json.as_bytes());
    drop(file);
    if let Err(error) = write_result {
        guard.remove_blocking();
        return Err(HarnessError::Protocol(format!(
            "cannot write private MCP config file: {error}"
        )));
    }

    let mut flag = std::ffi::OsString::from("--mcp-config=");
    flag.push(path.as_os_str());
    let insert_at = spilled.insert_at.min(args.len());
    args.insert(insert_at, flag);
    if let Err(error) = launch::check_windows_cmdline_limit(binary, &args) {
        guard.remove_blocking();
        return Err(error);
    }
    Ok((args, Some(guard)))
}

#[cfg(all(windows, test))]
fn materialize_windows_mcp_config(
    cfg: &ClaudeConfig,
    session_id: &str,
    args: Vec<std::ffi::OsString>,
    spilled: Option<launch::SpilledMcpConfig>,
) -> Result<(Vec<std::ffi::OsString>, Option<TempMcpConfigFile>), HarnessError> {
    materialize_windows_mcp_config_parts(
        &cfg.binary,
        cfg.runtime_dir.as_deref(),
        session_id,
        args,
        spilled,
        TempMcpCleanup::new_unregistered(),
    )
}

fn recent_auth(raw: &str) -> bool {
    let raw = raw.trim();
    let from = raw.len().saturating_sub(STDERR_TAIL_IN_ERROR);
    let recent = &raw[raw.ceil_char_boundary(from)..];
    let looks_like_auth = |s: &str| {
        let s = s.to_ascii_lowercase();
        [
            "not logged in",
            "login",
            "authenticat",
            "unauthorized",
            "invalid api key",
        ]
        .iter()
        .any(|needle| s.contains(needle))
    };
    looks_like_auth(recent)
}

fn startup_error(error: HarnessError, child: &Child) -> HarnessError {
    let (raw, auth) = child.stderr_tail_with_match();
    let tail = tail_of(&raw, STDERR_TAIL_IN_ERROR, child.stderr_dropped_bytes() > 0);
    match error {
        HarnessError::Launch { program, message }
            if auth || recent_auth(message.strip_suffix(&tail).unwrap_or(&message)) =>
        {
            HarnessError::Auth(format!("{program}: {message}"))
        }
        HarnessError::Launch { program, message }
            if !tail.is_empty() && !message.contains(&tail) =>
        {
            HarnessError::Launch {
                program,
                message: format!("{message}; stderr: {tail}"),
            }
        }
        HarnessError::Timeout(what) => {
            tracing::warn!(stderr = %tail, "claude did not answer {what} in time");
            HarnessError::Timeout(what)
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_level_lowered_during_the_build_check_starts_no_process() {
        let cwd = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new();
        let cfg = ClaudeConfig::with_binary("/usr/bin/false");
        let driver = ClaudeDriver::new(cfg, supervisor.clone());
        let id = fleet_core::SessionId::new();
        let mut spec = SessionSpec::new(id, HarnessKind::Claude, cwd.path().to_path_buf());
        let floor = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let epoch = fleet_harness::AuthorityEpoch::now(Arc::clone(&floor));
        spec.open_authority = Some((epoch, Arc::default()));
        spec.check_open = Some(Arc::new(move || {
            floor.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }));
        let (sink, _events) = fleet_harness::sink::channel(8);
        let opened = driver.open(spec, sink).await;
        assert!(matches!(opened, Err(HarnessError::AuthorityChanged)));
        assert_eq!(supervisor.spawned_total(), 0);
    }

    #[tokio::test]
    async fn fork_startup_failure_confirms_the_dedicated_child_reap() {
        let cwd = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let cfg = ClaudeConfig {
            binary: std::env::current_exe().unwrap(),
            extra_args: vec!["--definitely-unknown-flag".into()],
            ..ClaudeConfig::default()
        };
        #[cfg(not(windows))]
        let cfg = ClaudeConfig::with_binary("/usr/bin/false");
        let driver = ClaudeDriver::new(cfg, Supervisor::new());
        let id = fleet_core::SessionId::new();
        let mut spec = SessionSpec::new(id, HarnessKind::Claude, cwd.path().to_path_buf());
        spec.resume = Some(NativeRef {
            id: Some("synthetic-source".into()),
            ..NativeRef::default()
        });
        spec.resume_mode = fleet_harness::ResumeMode::Fork { at: None };
        let (mut sink, _events) = fleet_harness::sink::channel(8);
        let (confirmed, mut confirmation) = tokio::sync::mpsc::channel(1);
        sink.set_fork_discard_recorder(move |native| {
            let confirmed = confirmed.clone();
            async move {
                confirmed.send(native).await.unwrap();
                Ok(())
            }
        });
        assert!(driver.open(spec, sink).await.is_err());
        let native = tokio::time::timeout(Duration::from_secs(5), confirmation.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(native.id, Some(id.as_uuid().to_string()));
    }

    #[test]
    fn capabilities_match_the_researched_behaviour() {
        let caps = ClaudeDriver::new(ClaudeConfig::default(), Supervisor::new()).capabilities(None);
        assert!(caps.steer_mid_turn);
        assert!(caps.interrupt && caps.resume && caps.fork && caps.in_band_tools);
        assert!(caps.mcp_stdio && caps.mcp_http && caps.plugins && caps.endpoint_routing);
        assert!(caps.model_select && caps.native_subagents && caps.plan_updates);
        assert_eq!(caps.usage, UsageReporting::PerTurn);
        assert_eq!(caps.sessions_per_process, 1);
        assert_eq!(caps.permission_modes.len(), 4);
    }

    #[test]
    fn the_efforts_claude_accepts_are_a_fixed_list_the_daemon_can_check() {
        let driver = ClaudeDriver::new(ClaudeConfig::default(), Supervisor::new());
        let levels = driver.effort_levels(None);
        assert_eq!(levels, ["low", "medium", "high", "xhigh", "max"]);
        assert!(!levels.contains(&"ludicrous"));
    }

    #[test]
    fn tail_cuts_on_char_boundary() {
        assert_eq!(tail_of("  short \n", 100, false), "short");
        let t = tail_of(&"é".repeat(2000), 11, false);
        assert!(t.starts_with("..."));
        assert!(t.len() <= 3 + 11);
    }

    #[cfg(windows)]
    #[test]
    fn windows_mcp_config_file_materializes_privately_and_cleans_up_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");

        let spilled = |insert_at: usize, json: &str| launch::SpilledMcpConfig {
            insert_at,
            json: json.to_owned(),
        };

        // Missing runtime_dir fails closed when a spill payload is present.
        let no_dir = ClaudeConfig::default();
        assert!(matches!(
            materialize_windows_mcp_config(
                &no_dir,
                "sess-1",
                Vec::new(),
                Some(spilled(0, "{\"mcpServers\":{}}")),
            ),
            Err(HarnessError::Protocol(_))
        ));

        let cfg = ClaudeConfig {
            runtime_dir: Some(run_dir.clone()),
            extra_args: vec!["--effort".into(), "low".into()],
            ..ClaudeConfig::default()
        };
        let initial = vec![
            "--verbose".into(),
            "--plugin-dir".into(),
            r"C:\plugins\one".into(),
            "--effort".into(),
            "low".into(),
        ];
        let (args, guard) = materialize_windows_mcp_config(
            &cfg,
            "sess-1/..\\bad",
            initial,
            Some(spilled(1, "{\"mcpServers\":{\"a\":{}}}")),
        )
        .unwrap();
        let guard = guard.expect("file guard created");
        let path = guard.path().expect("guard holds spill file path");
        assert!(path.is_file());
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\"mcpServers\":{\"a\":{}}}"
        );
        // Inserted at planned slot before `--plugin-dir` and `extra_args`.
        assert_eq!(args[0], "--verbose");
        let flag = args[1].to_string_lossy();
        assert!(flag.starts_with("--mcp-config="), "{flag}");
        assert_eq!(args[2], "--plugin-dir");
        assert_eq!(&args[args.len() - 2..], ["--effort", "low"]);

        drop(guard);
        assert!(
            !path.exists(),
            "temp MCP config file must be removed on drop"
        );
        assert!(
            std::fs::read_dir(&run_dir).unwrap().next().is_none(),
            "runtime dir must have no leftover spill files"
        );

        // Relative runtime_dir resolves to an absolute `--mcp-config=<path>`.
        let rel_base = tempfile::tempdir_in(".").unwrap();
        let rel_run_dir =
            std::path::PathBuf::from(rel_base.path().file_name().unwrap()).join("run");
        assert!(!rel_run_dir.is_absolute());
        let rel_cfg = ClaudeConfig {
            runtime_dir: Some(rel_run_dir),
            ..ClaudeConfig::default()
        };
        let (rel_args, rel_guard) = materialize_windows_mcp_config(
            &rel_cfg,
            "sess-rel",
            Vec::new(),
            Some(spilled(0, "{\"mcpServers\":{}}")),
        )
        .unwrap();
        let rel_guard = rel_guard.expect("relative runtime_dir guard created");
        let rel_path = rel_guard.path().expect("relative guard holds path");
        assert!(rel_path.is_absolute());
        let rel_flag = rel_args[0].to_string_lossy();
        let rel_path_str = rel_flag
            .strip_prefix("--mcp-config=")
            .expect("relative runtime_dir produces --mcp-config flag");
        assert!(
            std::path::Path::new(rel_path_str).is_absolute(),
            "relative runtime_dir must emit an absolute --mcp-config path: {rel_flag}"
        );
        drop(rel_guard);
        assert!(!rel_path.exists());
    }

    #[cfg(windows)]
    fn compile_windows_claude_stub(dir: &std::path::Path) -> std::path::PathBuf {
        use std::os::windows::process::CommandExt as _;

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let (src, exe) = (dir.join("claude_stub.rs"), dir.join("claude_stub.exe"));
        std::fs::write(
            &src,
            r#"
use std::io::{BufRead as _, Write as _};
fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let Some(p) = args.iter().find_map(|a| a.strip_prefix("--spawn-marker=")) {
        let _ = std::fs::write(p, b"1");
    }
    let stdin = std::io::stdin();
    if args.iter().any(|a| a == "--block-sink") {
        let mut out = std::io::stdout().lock();
        let _ = out.write_all(b"{bad-1\n{bad-2\n{bad-3\n");
        let _ = out.flush();
        if let Some(p) = args.iter().find_map(|a| a.strip_prefix("--sent-marker=")) {
            let _ = std::fs::write(p, b"1");
        }
        for rest in stdin.lock().lines() { if rest.is_err() { break; } }
        return;
    }
    if args.iter().any(|a| a == "--hang-init") {
        for rest in stdin.lock().lines() { if rest.is_err() { break; } }
        return;
    }
    let mut line = String::new();
    let n = stdin.lock().read_line(&mut line).expect("read initialize");
    assert!(n > 0 && line.contains("\"subtype\":\"initialize\""));
    let key = "\"request_id\":\"";
    let start = line.find(key).expect("request_id") + key.len();
    let end = line[start..].find('"').expect("closing quote") + start;
    let req_id = &line[start..end];
    if let Some(marker) = args.iter().find_map(|a| a.strip_prefix("--check-spill=")) {
        let spill = args.iter().find_map(|a| a.strip_prefix("--mcp-config=").map(std::path::PathBuf::from)).unwrap();
        assert!(spill.is_file() && std::fs::read_to_string(&spill).unwrap().contains("server_000"));
        std::fs::write(marker, format!("spill={}\ninit={req_id}\n", spill.display())).unwrap();
    }
    let mut out = std::io::stdout().lock();
    if args.iter().any(|a| a == "--succeed-init") {
        writeln!(out, "{{\"type\":\"control_response\",\"response\":{{\"subtype\":\"success\",\"request_id\":\"{req_id}\",\"response\":{{\"claude_code_version\":\"2.1.248\"}}}}}}").unwrap();
        out.flush().unwrap();
        for rest in stdin.lock().lines() { if rest.is_err() { break; } }
    } else {
        writeln!(out, "{{\"type\":\"control_response\",\"response\":{{\"subtype\":\"error\",\"request_id\":\"{req_id}\",\"error\":\"stub initialize refused\"}}}}").unwrap();
        out.flush().unwrap();
    }
}
"#,
        )
        .unwrap();
        let output = std::process::Command::new("rustc")
            .creation_flags(CREATE_NO_WINDOW)
            .args(["--edition=2024"])
            .arg(&src)
            .arg("-o")
            .arg(&exe)
            .output()
            .expect("compile windows claude stub");
        assert!(
            output.status.success(),
            "rustc stub failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        exe
    }

    #[cfg(windows)]
    fn windows_test_driver(
        binary: std::path::PathBuf,
        run_dir: std::path::PathBuf,
        extra_args: Vec<std::ffi::OsString>,
        supervisor: Supervisor,
    ) -> ClaudeDriver {
        ClaudeDriver::new(
            ClaudeConfig {
                binary,
                runtime_dir: Some(run_dir),
                startup_timeout: Duration::from_secs(30),
                extra_args,
                ..ClaudeConfig::default()
            },
            supervisor,
        )
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_mcp_config_spill_cleans_up_on_spawn_and_init_failure() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir_spawn = dir.path().join("run-spawn");
        let run_dir_init = dir.path().join("run-init");
        let run_dir_shutdown = dir.path().join("run-shutdown");
        let cwd = dir.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();

        let make_spec = || make_oversized_mcp_spec(cwd.clone());

        // Case 1: spawn failure (missing binary) cleans up spill file immediately.
        let missing_driver = windows_test_driver(
            dir.path().join("missing-claude.exe"),
            run_dir_spawn.clone(),
            Vec::new(),
            Supervisor::new(),
        );
        let (sink, _events) = fleet_harness::sink::channel(8);
        assert!(matches!(
            missing_driver.open(make_spec(), sink).await,
            Err(HarnessError::Launch { .. })
        ));
        assert!(run_dir_spawn.is_dir());
        assert!(std::fs::read_dir(&run_dir_spawn).unwrap().next().is_none());

        // Case 2: real child observes the spill file on disk and receives the
        // `initialize` control request before refusing it; spill file is cleaned up.
        let marker = dir.path().join("init-marker.txt");
        let stub_exe = compile_windows_claude_stub(dir.path());
        let failing_driver = windows_test_driver(
            stub_exe.clone(),
            run_dir_init.clone(),
            vec![format!("--check-spill={}", marker.display()).into()],
            Supervisor::new(),
        );
        let (sink, _events) = fleet_harness::sink::channel(8);
        let err = failing_driver.open(make_spec(), sink).await.unwrap_err();
        match &err {
            HarnessError::Protocol(msg) => {
                assert!(msg.contains("stub initialize refused"), "{msg}");
            }
            other => panic!("expected Protocol initialize error, got {other:?}"),
        }
        let seen = std::fs::read_to_string(&marker).expect("stub recorded spill and init");
        assert!(seen.contains("spill=") && seen.contains("init="), "{seen}");
        assert!(run_dir_init.is_dir());
        assert!(std::fs::read_dir(&run_dir_init).unwrap().next().is_none());

        // Case 3: graceful shutdown awaits the blocking spill file deletion before returning.
        let shutdown_driver = windows_test_driver(
            stub_exe,
            run_dir_shutdown.clone(),
            vec!["--succeed-init".into()],
            Supervisor::new(),
        );
        let (sink, _events) = fleet_harness::sink::channel(8);
        let _session = shutdown_driver.open(make_spec(), sink).await.unwrap();
        assert_eq!(std::fs::read_dir(&run_dir_shutdown).unwrap().count(), 1);
        shutdown_driver.shutdown().await;
        assert!(
            std::fs::read_dir(&run_dir_shutdown)
                .unwrap()
                .next()
                .is_none()
        );
    }

    #[cfg(windows)]
    type SpillPauseHandles = (
        std::sync::mpsc::Receiver<(std::thread::ThreadId, Option<TempMcpCleanupBarrier>)>,
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    );

    #[cfg(windows)]
    fn make_spill_pause_hooks() -> (SpillTestHooks, SpillPauseHandles) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let (sent_tx, sent_rx) = std::sync::mpsc::sync_channel(1);
        let hooks = SpillTestHooks {
            after_write: Box::new(move |tid, barrier| {
                let _ = entered_tx.send((tid, barrier));
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            }),
            after_send: Box::new(move || {
                let _ = sent_tx.send(());
            }),
        };
        (hooks, (entered_rx, release_tx, sent_rx))
    }

    #[cfg(windows)]
    fn install_delete_pause(
        driver: &ClaudeDriver,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        *driver.test_hooks.before_delete.lock() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        }));
        (entered_rx, release_tx)
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_mcp_config_spill_runs_on_blocking_pool_and_cleans_up_on_cancel() {
        use std::future::Future as _;
        use std::task::{Context, Poll, Waker};

        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();
        let wait = Duration::from_secs(5);

        // 1. Failing open-authority check returns before creating the spill directory.
        let denied_run_dir = dir.path().join("run-denied");
        let mut denied_spec = make_oversized_mcp_spec(cwd);
        denied_spec.check_open = Some(Arc::new(|| Err(HarnessError::Closed)));
        let denied_driver = windows_test_driver(
            dir.path().join("missing-claude.exe"),
            denied_run_dir.clone(),
            Vec::new(),
            Supervisor::new(),
        );
        assert!(matches!(
            denied_driver
                .open(denied_spec, fleet_harness::sink::channel(8).0)
                .await,
            Err(HarnessError::Closed)
        ));
        assert!(!denied_run_dir.exists());

        let start_mat = |run_dir: std::path::PathBuf, sid: &str, hooks: SpillTestHooks| {
            Box::pin(materialize_windows_mcp_config_async(
                dir.path().join("claude.exe"),
                Some(run_dir),
                sid.to_owned(),
                Vec::new(),
                Some(launch::SpilledMcpConfig {
                    insert_at: 0,
                    json: "{\"mcpServers\":{}}".to_owned(),
                }),
                PendingWriteGuard::new(TempMcpCleanup::new_unregistered()),
                Some(hooks),
            ))
        };

        // 2. Cancellation while `spawn_blocking` is in flight runs on a blocking thread.
        let caller_tid = std::thread::current().id();
        let inflight_run_dir = dir.path().join("run-inflight");
        let (hooks, (entered_rx, release_tx, done_rx)) = make_spill_pause_hooks();
        let mut fut = start_mat(inflight_run_dir.clone(), "sess-cancel-inflight", hooks);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        let (worker_tid, _) = entered_rx.recv_timeout(wait).unwrap();
        assert_ne!(worker_tid, caller_tid);
        assert_eq!(std::fs::read_dir(&inflight_run_dir).unwrap().count(), 1);
        drop(fut);
        release_tx.send(()).unwrap();
        done_rx.recv_timeout(wait).unwrap();
        assert!(
            std::fs::read_dir(&inflight_run_dir)
                .unwrap()
                .next()
                .is_none()
        );

        // 3. Cancellation after `tx.send` completed offloads deletion onto the blocking pool.
        let buffered_run_dir = dir.path().join("run-buffered");
        let (hooks2, (entered2_rx, allow_send_tx, sent_rx)) = make_spill_pause_hooks();
        let mut fut2 = start_mat(buffered_run_dir.clone(), "sess-cancel-buffered", hooks2);
        assert!(matches!(fut2.as_mut().poll(&mut cx), Poll::Pending));
        let (worker2_tid, cleanup_barrier) = entered2_rx.recv_timeout(wait).unwrap();
        assert_ne!(worker2_tid, caller_tid);
        let cleanup_barrier = cleanup_barrier.unwrap();
        assert_eq!(std::fs::read_dir(&buffered_run_dir).unwrap().count(), 1);
        allow_send_tx.send(()).unwrap();
        sent_rx.recv_timeout(wait).unwrap();
        assert_eq!(std::fs::read_dir(&buffered_run_dir).unwrap().count(), 1);
        drop(fut2);
        tokio::time::timeout(wait, cleanup_barrier.wait())
            .await
            .unwrap();
        assert_ne!(cleanup_barrier.delete_thread().unwrap(), caller_tid);
        assert!(
            std::fs::read_dir(&buffered_run_dir)
                .unwrap()
                .next()
                .is_none()
        );
    }

    #[cfg(windows)]
    fn make_oversized_mcp_spec(cwd: std::path::PathBuf) -> SessionSpec {
        use fleet_harness::{McpServerSpec, McpTransport};

        let mut spec = SessionSpec::new(fleet_core::SessionId::new(), HarnessKind::Claude, cwd);
        for i in 0..220 {
            spec.mcp_servers.push(McpServerSpec {
                name: format!("server_{i:03}").into(),
                transport: McpTransport::Stdio {
                    command: "node".into(),
                    args: vec![
                        "--experimental-flag".into(),
                        format!("mcp-server-script-{i:03}.mjs"),
                    ],
                    env: vec![("API_TOKEN".into(), format!("token-{i}"))],
                },
            });
        }
        spec
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_shutdown_waits_for_cancelled_open_paused_spill_writer() {
        let dir = tempfile::tempdir().unwrap();
        let (run_dir, cwd, wait) = (
            dir.path().join("run-t1"),
            dir.path().join("work"),
            Duration::from_secs(5),
        );
        std::fs::create_dir_all(&cwd).unwrap();
        let driver = windows_test_driver(
            dir.path().join("missing-claude.exe"),
            run_dir.clone(),
            Vec::new(),
            Supervisor::new(),
        );
        let (hooks, (entered_rx, allow_send_tx, done_rx)) = make_spill_pause_hooks();
        *driver.test_hooks.spill_hooks.lock() = Some(hooks);

        let mut open_fut = Box::pin(driver.open(
            make_oversized_mcp_spec(cwd),
            fleet_harness::sink::channel(8).0,
        ));
        assert!(futures::poll!(&mut open_fut).is_pending());
        let _ = entered_rx.recv_timeout(wait).unwrap();
        assert_eq!(std::fs::read_dir(&run_dir).unwrap().count(), 1);
        assert_eq!(driver.active_spill_count(), 1);

        // Cancel open while the blocking writer is paused, then start shutdown.
        drop(open_fut);
        let mut sd = Box::pin(driver.shutdown());
        assert!(futures::poll!(&mut sd).is_pending());
        allow_send_tx.send(()).unwrap();
        done_rx.recv_timeout(wait).unwrap();
        tokio::time::timeout(wait, sd).await.unwrap();
        assert_eq!(driver.active_spill_count(), 0);
        assert!(std::fs::read_dir(&run_dir).unwrap().next().is_none());
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_shutdown_waits_for_buffered_cancel_blocking_delete() {
        let dir = tempfile::tempdir().unwrap();
        let (run_dir, cwd, wait) = (
            dir.path().join("run-t2a"),
            dir.path().join("work"),
            Duration::from_secs(5),
        );
        std::fs::create_dir_all(&cwd).unwrap();
        let driver = windows_test_driver(
            dir.path().join("missing-claude.exe"),
            run_dir.clone(),
            Vec::new(),
            Supervisor::new(),
        );
        let (hooks, (entered_rx, allow_send_tx, sent_rx)) = make_spill_pause_hooks();
        *driver.test_hooks.spill_hooks.lock() = Some(hooks);
        let (delete_entered_rx, allow_delete_tx) = install_delete_pause(&driver);

        let mut open_fut = Box::pin(driver.open(
            make_oversized_mcp_spec(cwd),
            fleet_harness::sink::channel(8).0,
        ));
        assert!(futures::poll!(&mut open_fut).is_pending());
        let _ = entered_rx.recv_timeout(wait).unwrap();
        allow_send_tx.send(()).unwrap();
        sent_rx.recv_timeout(wait).unwrap();
        assert_eq!(std::fs::read_dir(&run_dir).unwrap().count(), 1);

        // Drop open after send completed so BlockingDeleteGuard runs and pauses.
        drop(open_fut);
        delete_entered_rx.recv_timeout(wait).unwrap();
        assert_eq!(std::fs::read_dir(&run_dir).unwrap().count(), 1);
        let mut sd = Box::pin(driver.shutdown());
        assert!(futures::poll!(&mut sd).is_pending());
        allow_delete_tx.send(()).unwrap();
        tokio::time::timeout(wait, sd).await.unwrap();
        assert_eq!(driver.active_spill_count(), 0);
        assert!(std::fs::read_dir(&run_dir).unwrap().next().is_none());
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn windows_late_shutdown_before_live_insert_aborts_open_without_deadlock() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run-t2b");
        let cwd = dir.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();
        let stub_exe = compile_windows_claude_stub(dir.path());
        let make_drv = |run: &std::path::Path, extra: Vec<std::ffi::OsString>, sup: Supervisor| {
            windows_test_driver(stub_exe.clone(), run.to_path_buf(), extra, sup)
        };
        let driver = make_drv(&run_dir, vec!["--succeed-init".into()], Supervisor::new());
        let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
        let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel();
        *driver.test_hooks.before_live_insert.lock() = Some(BeforeLiveInsertHook {
            arrived: arrived_tx,
            proceed: proceed_rx,
        });

        let open_driver = driver.clone();
        let (sink, _events) = fleet_harness::sink::channel(8);
        let open_task = tokio::spawn(async move {
            open_driver
                .open(make_oversized_mcp_spec(cwd), sink)
                .await
                .map(|_| ())
        });
        let wait = Duration::from_secs(5);
        tokio::time::timeout(Duration::from_secs(10), arrived_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(std::fs::read_dir(&run_dir).unwrap().count(), 1);
        assert_eq!(
            (driver.open_sessions(), driver.active_spill_count()),
            (0, 1)
        );

        let mut sd = Box::pin(driver.shutdown());
        assert!(futures::poll!(&mut sd).is_pending());
        proceed_tx.send(()).unwrap();
        let open_res = tokio::time::timeout(wait, open_task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(open_res, Err(HarnessError::Closed)));
        tokio::time::timeout(wait, sd).await.unwrap();
        assert_eq!(
            (driver.open_sessions(), driver.active_spill_count()),
            (0, 0)
        );
        assert!(std::fs::read_dir(&run_dir).unwrap().next().is_none());

        // New opens after shutdown are refused immediately before creating spill files.
        let (sink2, _events2) = fleet_harness::sink::channel(8);
        assert!(matches!(
            driver
                .open(make_oversized_mcp_spec(dir.path().join("work")), sink2)
                .await,
            Err(HarnessError::Closed)
        ));
        assert!(std::fs::read_dir(&run_dir).unwrap().next().is_none());

        // Shutdown while a spawned child is blocked inside initialize cancels and cleans up promptly.
        let hang_run_dir = dir.path().join("run-init-hang");
        let hang_driver = make_drv(&hang_run_dir, vec!["--hang-init".into()], Supervisor::new());
        let (init_tx, init_rx) = tokio::sync::oneshot::channel();
        *hang_driver.test_hooks.on_initializing.lock() = Some(init_tx);
        let hang_open_driver = hang_driver.clone();
        let hang_work = dir.path().join("work");
        let (sink3, _events3) = fleet_harness::sink::channel(8);
        let hang_open = tokio::spawn(async move {
            hang_open_driver
                .open(make_oversized_mcp_spec(hang_work), sink3)
                .await
                .map(|_| ())
        });
        tokio::time::timeout(Duration::from_secs(10), init_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(std::fs::read_dir(&hang_run_dir).unwrap().count(), 1);
        let budget = Duration::from_secs(2);
        tokio::time::timeout(
            budget,
            hang_driver.shutdown_with_spill_drain_timeout(budget),
        )
        .await
        .unwrap();
        assert_eq!(hang_driver.active_spill_count(), 0);
        assert!(std::fs::read_dir(&hang_run_dir).unwrap().next().is_none());
        assert!(matches!(
            tokio::time::timeout(budget, hang_open).await,
            Ok(Ok(Err(HarnessError::Closed)))
        ));

        // Shutdown during MCP spill materialization returns Closed without starting a child.
        let (spill_dir, marker) = (dir.path().join("run-spill"), dir.path().join("spawn.txt"));
        let spill_drv = make_drv(
            &spill_dir,
            vec![format!("--spawn-marker={}", marker.display()).into()],
            Supervisor::new(),
        );
        let (hooks, (entered_rx, release_tx, _sent_rx)) = make_spill_pause_hooks();
        *spill_drv.test_hooks.spill_hooks.lock() = Some(hooks);
        let hook_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut spill_spec = make_oversized_mcp_spec(dir.path().join("work"));
        let flag = Arc::clone(&hook_ran);
        spill_spec.on_process = Some(Arc::new(move |_| flag.store(true, Ordering::SeqCst)));
        let mut spill_open =
            Box::pin(spill_drv.open(spill_spec, fleet_harness::sink::channel(8).0));
        assert!(futures::poll!(&mut spill_open).is_pending());
        let _ = entered_rx.recv_timeout(wait).unwrap();
        let mut spill_sd = Box::pin(spill_drv.shutdown());
        assert!(futures::poll!(&mut spill_sd).is_pending());
        release_tx.send(()).unwrap();
        assert!(matches!(
            tokio::time::timeout(wait, spill_open).await,
            Ok(Err(HarnessError::Closed))
        ));
        tokio::time::timeout(wait, spill_sd).await.unwrap();
        assert!(!hook_ran.load(Ordering::SeqCst) && !marker.exists());
        assert_eq!(spill_drv.active_spill_count(), 0);
        assert!(std::fs::read_dir(&spill_dir).unwrap().next().is_none());

        // Revoked caller authority while waiting on the spill lock blocks spawn and cleans up.
        let (auth_dir, auth_marker) = (dir.path().join("run-auth"), dir.path().join("auth.txt"));
        let auth_drv = make_drv(
            &auth_dir,
            vec![
                "--succeed-init".into(),
                format!("--spawn-marker={}", auth_marker.display()).into(),
            ],
            Supervisor::new(),
        );
        let (auth_pre_tx, auth_pre_rx) = std::sync::mpsc::sync_channel(1);
        let auth_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let auth_ok = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let auth_hook = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut auth_spec = make_oversized_mcp_spec(dir.path().join("work"));
        let (c_calls, c_ok) = (Arc::clone(&auth_calls), Arc::clone(&auth_ok));
        auth_spec.check_open = Some(Arc::new(move || {
            if c_calls.fetch_add(1, Ordering::SeqCst) == 1 {
                let _ = auth_pre_tx.send(());
            }
            if c_ok.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(HarnessError::Unavailable("authority revoked".into()))
            }
        }));
        let h_flag = Arc::clone(&auth_hook);
        auth_spec.on_process = Some(Arc::new(move |_| h_flag.store(true, Ordering::SeqCst)));
        let (auth_hooks, (w_rx, r_tx, _)) = make_spill_pause_hooks();
        *auth_drv.test_hooks.spill_hooks.lock() = Some(auth_hooks);
        let auth_open_drv = auth_drv.clone();
        let auth_task = tokio::spawn(async move {
            auth_open_drv
                .open(auth_spec, fleet_harness::sink::channel(8).0)
                .await
                .map(|_| ())
        });
        let _ = w_rx.recv_timeout(wait).unwrap();
        let hold = auth_drv.mcp_spills.lock();
        r_tx.send(()).unwrap();
        auth_pre_rx.recv_timeout(wait).unwrap();
        auth_ok.store(false, Ordering::SeqCst);
        drop(hold);
        let auth_res = tokio::time::timeout(wait, auth_task)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(auth_res, Err(HarnessError::Unavailable(ref m)) if m == "authority revoked"),
            "unexpected result: {auth_res:?}"
        );
        assert!(!auth_hook.load(Ordering::SeqCst) && !auth_marker.exists());
        assert_eq!(auth_drv.active_spill_count(), 0);
        assert!(std::fs::read_dir(&auth_dir).unwrap().next().is_none());

        // Dropping an initializing open with a full sink kills the child, aborts the actor, and cleans up.
        let (cancel_dir, sent_marker) =
            (dir.path().join("run-cancel"), dir.path().join("sent.txt"));
        let cancel_sup = Supervisor::new();
        let cancel_drv = make_drv(
            &cancel_dir,
            vec![
                "--block-sink".into(),
                format!("--sent-marker={}", sent_marker.display()).into(),
            ],
            cancel_sup.clone(),
        );
        let (c_init_tx, c_init_rx) = tokio::sync::oneshot::channel();
        *cancel_drv.test_hooks.on_initializing.lock() = Some(c_init_tx);
        let (full_sink, _rx_held) = fleet_harness::sink::channel(1);
        let cancel_open_drv = cancel_drv.clone();
        let cancel_work = dir.path().join("work");
        let cancel_task = tokio::spawn(async move {
            cancel_open_drv
                .open(make_oversized_mcp_spec(cancel_work), full_sink)
                .await
                .map(|_| ())
        });
        tokio::time::timeout(Duration::from_secs(10), c_init_rx)
            .await
            .unwrap()
            .unwrap();
        let deadline = Instant::now() + wait;
        while !sent_marker.exists() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(sent_marker.exists() && cancel_sup.live_count() == 1);
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel_task.abort();
        let _ = cancel_task.await;
        tokio::time::timeout(budget, cancel_drv.shutdown_with_spill_drain_timeout(budget))
            .await
            .unwrap();
        let reap_deadline = Instant::now() + budget;
        while cancel_sup.live_count() > 0 && Instant::now() < reap_deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(cancel_sup.live_count(), 0);
        assert_eq!(cancel_drv.active_spill_count(), 0);
        assert!(std::fs::read_dir(&cancel_dir).unwrap().next().is_none());
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_shutdown_spill_drain_timeout_returns_bounded_with_path_free_warn() {
        use std::fmt::Write as _;

        struct CaptureWarn(Arc<Mutex<Vec<String>>>);

        impl tracing::Subscriber for CaptureWarn {
            fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
                *meta.level() <= tracing::Level::WARN
            }

            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }

            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

            fn event(&self, event: &tracing::Event<'_>) {
                struct Visitor(String);
                impl tracing::field::Visit for Visitor {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        if !self.0.is_empty() {
                            self.0.push(' ');
                        }
                        let _ = write!(self.0, "{}={value:?}", field.name());
                    }
                }
                let mut visitor = Visitor(String::new());
                event.record(&mut visitor);
                self.0.lock().push(visitor.0);
            }

            fn enter(&self, _: &tracing::span::Id) {}

            fn exit(&self, _: &tracing::span::Id) {}
        }

        let dir = tempfile::tempdir().unwrap();
        let (run_dir, cwd, wait) = (
            dir.path().join("run-t2c-unique-marker"),
            dir.path().join("work"),
            Duration::from_secs(5),
        );
        std::fs::create_dir_all(&cwd).unwrap();
        let driver = windows_test_driver(
            dir.path().join("missing-claude.exe"),
            run_dir.clone(),
            Vec::new(),
            Supervisor::new(),
        );
        let (hooks, (entered_rx, allow_send_tx, sent_rx)) = make_spill_pause_hooks();
        *driver.test_hooks.spill_hooks.lock() = Some(hooks);
        let (delete_entered_rx, allow_delete_tx) = install_delete_pause(&driver);

        let mut open_fut = Box::pin(driver.open(
            make_oversized_mcp_spec(cwd),
            fleet_harness::sink::channel(8).0,
        ));
        assert!(futures::poll!(&mut open_fut).is_pending());
        let (_, barrier) = entered_rx.recv_timeout(wait).unwrap();
        let barrier = barrier.unwrap();
        allow_send_tx.send(()).unwrap();
        sent_rx.recv_timeout(wait).unwrap();
        drop(open_fut);
        delete_entered_rx.recv_timeout(wait).unwrap();

        let logs = Arc::new(Mutex::new(Vec::new()));
        let _guard = tracing::subscriber::set_default(CaptureWarn(Arc::clone(&logs)));
        tokio::time::timeout(
            Duration::from_millis(500),
            driver.shutdown_with_spill_drain_timeout(Duration::from_millis(50)),
        )
        .await
        .unwrap();

        let captured = logs.lock().clone();
        assert!(captured.iter().any(|line| {
            line.contains("timed out waiting for temporary MCP config cleanup during shutdown")
                && line.contains("remaining=1")
        }));
        for line in &captured {
            assert!(!line.contains("run-t2c-unique-marker") && !line.contains("claude-mcp-"));
        }

        // Release paused delete so background cleanup finishes cleanly before tempdir drops.
        allow_delete_tx.send(()).unwrap();
        tokio::time::timeout(wait, barrier.wait()).await.unwrap();
        assert_eq!(driver.active_spill_count(), 0);
        assert!(std::fs::read_dir(&run_dir).unwrap().next().is_none());
    }
}
