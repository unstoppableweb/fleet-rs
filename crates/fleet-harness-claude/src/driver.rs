//! [`ClaudeDriver`]: spawns `claude` processes and wires them to the engine.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::Capabilities;
use fleet_core::capabilities::{ModelInfo, UsageReporting};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode};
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
        }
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
        let (launch_args, mcp_file_guard) = materialize_windows_mcp_config(
            cfg,
            &launch.session_id,
            launch.args,
            launch.mcp_config_file,
        )?;
        #[cfg(not(windows))]
        let launch_args = launch.args;
        let fork_discard = matches!(spec.resume_mode, fleet_harness::ResumeMode::Fork { .. })
            .then(|| (sink.clone(), launch.session_id.clone()));

        let mut policy = launch::env_policy(&spec.env_inherit);
        for (key, value) in &launch.env {
            policy = match value {
                Some(value) => policy.set(key, value),
                None => policy.remove(key),
            };
        }
        let process = SpawnSpec::new(&cfg.binary)
            .args(&launch_args)
            .cwd(&spec.cwd)
            .env(policy)
            .label(format!("claude:{}", spec.session));
        spec.ensure_can_open()?;
        let mut child = self
            .gateway_env
            .spawn_session(&self.supervisor, process, &[], &launch.env)
            .map_err(|e| launch_error(cfg, &e))?;
        if let Some(on_process) = &spec.on_process {
            on_process(child.pid());
        }
        let (Some(stdin), Some(stdout)) = (child.take_stdin(), child.take_stdout()) else {
            let _ = child.kill_tree();
            confirm_failed_fork_reap(fork_discard, Arc::new(child));
            return Err(HarnessError::Protocol(
                "claude stdio was not piped".to_owned(),
            ));
        };
        let child = Arc::new(child);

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
        let key = self.next_id.fetch_add(1, Ordering::Relaxed);
        let live = Arc::clone(&self.live);
        let sdk_tools = spec.tools.as_ref().map(|t| Arc::clone(&t.host));
        let proc: Arc<dyn ProcessControl> = Arc::new(ChildProc {
            child: Arc::clone(&child),
            ladder: cfg.shutdown,
        });
        let link = engine::spawn(
            stdout,
            stdin,
            Params {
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

        // `initialize` proves the child is alive and speaks the protocol,
        // and registers the in-band fleet tool server when there is one.
        let init = tokio::time::timeout(
            cfg.startup_timeout + Duration::from_secs(5),
            link.initialize(sdk_tools.is_some()),
        )
        .await
        .unwrap_or(Err(HarnessError::Timeout("initialize")));
        if let Err(error) = init {
            let _ = child.kill_tree();
            link.abort();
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
        self.live.lock().insert(key, Arc::downgrade(&session));
        Ok(session)
    }

    async fn shutdown(&self) {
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
        let tail = tail_of(&self.child.stderr_tail(), STDERR_TAIL_IN_ERROR);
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

/// The last `max` bytes of `s`, cut on a char boundary, trimmed.
fn tail_of(s: &str, max: usize) -> String {
    let s = s.trim();
    if s.len() <= max {
        return s.to_owned();
    }
    let mut start = s.len() - max;
    while !s.is_char_boundary(start) {
        start += 1;
    }
    format!("...{}", s[start..].trim_start())
}

#[cfg(windows)]
struct TempMcpConfigFile(std::path::PathBuf);

#[cfg(windows)]
impl Drop for TempMcpConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// On Windows, when `--mcp-config` exceeded the inline argv budget, writes the
/// JSON payload to a private owner-only session-scoped file inside
/// `cfg.runtime_dir` and passes `--mcp-config=<path>` (inserted before
/// `cfg.extra_args`), enforcing the conservative Windows UTF-16 command-line
/// ceiling afterwards.
#[cfg(windows)]
fn materialize_windows_mcp_config(
    cfg: &ClaudeConfig,
    session_id: &str,
    mut args: Vec<std::ffi::OsString>,
    payload: Option<String>,
) -> Result<(Vec<std::ffi::OsString>, Option<TempMcpConfigFile>), HarnessError> {
    use std::io::Write as _;

    let Some(json) = payload else {
        return Ok((args, None));
    };
    let Some(run_dir) = &cfg.runtime_dir else {
        return Err(HarnessError::Protocol(
            "MCP server config exceeds the Windows inline command-line budget and no runtime directory is configured"
                .to_owned(),
        ));
    };
    fleet_core::win_fs::create_private_dir(run_dir).map_err(|error| {
        HarnessError::Protocol(format!(
            "cannot create private runtime directory for MCP config: {error}"
        ))
    })?;
    let safe_id: String = session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    let nonce = uuid::Uuid::now_v7();
    let path = run_dir.join(format!("claude-mcp-{safe_id}-{nonce}.json"));
    let mut file = fleet_core::win_fs::create_private_file_new(&path).map_err(|error| {
        HarnessError::Protocol(format!("cannot create private MCP config file: {error}"))
    })?;
    let guard = TempMcpConfigFile(path.clone());
    file.write_all(json.as_bytes()).map_err(|error| {
        HarnessError::Protocol(format!("cannot write private MCP config file: {error}"))
    })?;
    drop(file);

    let mut flag = std::ffi::OsString::from("--mcp-config=");
    flag.push(path.as_os_str());
    let insert_at = args.len().saturating_sub(cfg.extra_args.len());
    args.insert(insert_at, flag);
    launch::check_windows_cmdline_limit(&cfg.binary, &args)?;
    Ok((args, Some(guard)))
}

fn launch_error(cfg: &ClaudeConfig, error: &ProcError) -> HarnessError {
    HarnessError::Launch {
        program: cfg.binary.to_string_lossy().into_owned(),
        message: error.to_string(),
    }
}

/// Enriches a handshake failure with what the process said on stderr.
fn startup_error(error: HarnessError, child: &Child) -> HarnessError {
    let tail = tail_of(&child.stderr_tail(), STDERR_TAIL_IN_ERROR);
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
    match error {
        HarnessError::Launch { program, message }
            if looks_like_auth(&format!("{message} {tail}")) =>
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
    async fn fork_startup_failure_confirms_the_dedicated_child_reap() {
        let cwd = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let cfg = ClaudeConfig {
            binary: "cmd.exe".into(),
            extra_args: vec!["/c".into(), "exit".into(), "1".into()],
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
        assert_eq!(tail_of("  short \n", 100), "short");
        let t = tail_of(&"é".repeat(2000), 11);
        assert!(t.starts_with("..."));
        assert!(t.len() <= 3 + 11);
    }

    #[cfg(windows)]
    #[test]
    fn windows_mcp_config_file_materializes_privately_and_cleans_up_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");

        // Missing runtime_dir fails closed when a spill payload is present.
        let no_dir = ClaudeConfig::default();
        assert!(matches!(
            materialize_windows_mcp_config(
                &no_dir,
                "sess-1",
                Vec::new(),
                Some("{\"mcpServers\":{}}".to_owned()),
            ),
            Err(HarnessError::Protocol(_))
        ));

        let cfg = ClaudeConfig {
            runtime_dir: Some(run_dir),
            extra_args: vec!["--effort".into(), "low".into()],
            ..ClaudeConfig::default()
        };
        let initial = vec!["--verbose".into(), "--effort".into(), "low".into()];
        let (args, guard) = materialize_windows_mcp_config(
            &cfg,
            "sess-1",
            initial,
            Some("{\"mcpServers\":{\"a\":{}}}".to_owned()),
        )
        .unwrap();
        let guard = guard.expect("file guard created");
        assert!(guard.0.is_file());
        assert_eq!(
            std::fs::read_to_string(&guard.0).unwrap(),
            "{\"mcpServers\":{\"a\":{}}}"
        );
        // Inserted before `extra_args`.
        assert_eq!(&args[args.len() - 2..], ["--effort", "low"]);
        let flag = args[args.len() - 3].to_string_lossy();
        assert!(flag.starts_with("--mcp-config="), "{flag}");

        let path = guard.0.clone();
        drop(guard);
        assert!(
            !path.exists(),
            "temp MCP config file must be removed on drop"
        );
    }
}
