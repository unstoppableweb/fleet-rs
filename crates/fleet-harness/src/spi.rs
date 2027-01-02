//! The harness service-provider interface.
//!
//! A [`HarnessDriver`] knows how to run one harness family (Claude Code,
//! Codex, ACP agents, the fake harness). It may pool processes internally —
//! one `codex app-server` hosting many threads, an ACP adapter hosting K
//! sessions — so the daemon never assumes "one process per session".
//!
//! [`HarnessDriver::open`] returns a [`HarnessSession`], a cheap handle whose
//! methods enqueue commands to the adapter's own tasks. All progress is
//! reported asynchronously through the session's [`EventSink`]; methods return
//! as soon as the harness accepted the command.
//!
//! The daemon owns ids and the authoritative session state machine: it mints
//! [`TurnId`]s before calling [`HarnessSession::start_turn`], adapters mint
//! [`ItemId`](fleet_core::ItemId)s and [`RequestId`]s for what they emit.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::capabilities::{ModelInfo, SelectOptionInfo, SelectValueInfo};
use fleet_core::commands::CommandSyntax;
use fleet_core::endpoint::EndpointApi;
use fleet_core::event::{Decision, ItemBody, Notice, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, PermissionMode, Session};
use fleet_core::setting_sources::SettingSources;
use fleet_core::{Capabilities, EndpointId, RequestId, SessionId, TurnId};
use parking_lot::{Mutex, MutexGuard};
use tokio_util::sync::CancellationToken;

use crate::endpoint::{GatewayEnvNames, ResolvedEndpoint};
use crate::sink::EventSink;
use crate::tools::{InjectedTools, McpServerSpec};

/// Callback a driver calls with the model list it just learned (for the agent
/// it names, `None` = the family default); see
/// [`HarnessDriver::save_models_with`].
pub type ModelsSaved = Arc<dyn Fn(Option<&str>, &[ModelInfo]) + Send + Sync>;

/// Called with the OS pid of the process that will serve this session as soon
/// as it is known — the per-session process right after spawn, or the pooled
/// process the session is assigned to — before the session's own startup work
/// runs. May be called more than once (a restart within one open); never
/// blocks.
pub type ProcessHook = Arc<dyn Fn(u32) + Send + Sync>;

/// Checks a daemon prerequisite at an adapter's launch or request boundary.
/// The callback runs synchronously and must not call back into the driver.
pub type OpenCheck = Arc<dyn Fn() -> Result<(), HarnessError> + Send + Sync>;

/// Process settings for recovery of a native fork child.
pub struct ForkLaunch<'a> {
    /// The route of the child to discard.
    pub endpoint: Option<&'a ResolvedEndpoint>,
    /// Edits for a provider process.
    pub env: &'a [(String, Option<String>)],
    /// Environment inheritance for the provider process.
    pub env_inherit: &'a EnvInherit,
    /// Check this before starting a new provider process, not before reuse.
    pub check_open: Option<OpenCheck>,
}

impl std::fmt::Debug for ForkLaunch<'_> {
    /// Prints names and presence only: environment values may carry secrets.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForkLaunch")
            .field("endpoint", &self.endpoint.is_some())
            .field(
                "env",
                &self.env.iter().map(|(name, _)| name).collect::<Vec<_>>(),
            )
            .field("env_inherit", &self.env_inherit)
            .field("check_open", &self.check_open.is_some())
            .finish()
    }
}

/// Runs the configured prerequisite, if any, at the admission point.
pub fn check_admission(check: Option<&OpenCheck>) -> Result<(), HarnessError> {
    match check {
        Some(check) => check(),
        None => Ok(()),
    }
}

/// A guarded adapter's synchronous handoff of its confirmed prompt model.
#[derive(Debug, Clone, Copy)]
pub enum TurnModelEvent<'a> {
    Confirmed(Option<&'a str>),
    DispatchFailed,
}

/// Observe the confirmed setting before publication. The callback may return
/// a notice to emit with the turn. It must not block on I/O.
pub type TurnModelHook<'a> = dyn Fn(TurnModelEvent<'_>) -> Option<Notice> + Send + Sync + 'a;

/// Callback a driver calls when what it reports for `list_harnesses` (its
/// agents' capabilities, models or efforts) changed; see
/// [`HarnessDriver::on_list_changed`].
pub type ListChanged = Arc<dyn Fn() + Send + Sync>;

/// When to confirm an explicitly requested effort as part of a standalone create.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StartupEffortCheck {
    /// This open is not responsible for checking an explicitly requested effort.
    #[default]
    None,
    /// The create has no initial prompt. Confirm before the open returns.
    Open,
    /// Confirm in place of the usual guard check for this create's prompt.
    FirstPrompt(TurnId),
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum NativeSubagents {
    #[default]
    Disabled,
    HarnessDefault,
    Unrestricted,
}

impl NativeSubagents {
    #[must_use]
    pub fn disabled(self, harness_default: bool) -> bool {
        match self {
            Self::Disabled => true,
            Self::HarnessDefault => harness_default,
            Self::Unrestricted => false,
        }
    }
}

/// Everything a driver needs to open (or resume) a session.
///
/// `Debug` redacts environment values (they may carry credentials).
#[derive(Clone)]
pub struct SessionSpec {
    /// Fleet session id (for logs, affinity headers, tool identity).
    pub session: SessionId,
    /// Delegating parent session, if any (for affinity headers).
    pub parent: Option<SessionId>,
    /// Working directory for the agent.
    pub cwd: PathBuf,
    /// Harness selection.
    pub harness: HarnessRef,
    /// Requested model id, `None` = harness default.
    pub model: Option<CompactString>,
    /// Autonomy level.
    pub permission_mode: PermissionMode,
    /// Resume an existing conversation instead of starting a new one.
    pub resume: Option<NativeRef>,
    /// Extra system prompt appended to the harness default.
    pub system_prompt_append: Option<String>,
    /// Endpoint routing, already resolved by the daemon (gateway route or
    /// direct credentials).
    pub endpoint: Option<ResolvedEndpoint>,
    /// Stable endpoint profile id for route-specific catalogs, never a route token.
    pub endpoint_id: Option<EndpointId>,
    /// Cancelled when the daemon changes its endpoint profiles.
    pub endpoint_catalog: Option<CancellationToken>,
    /// Fleet tools to expose to the agent (delegation, messaging).
    pub tools: Option<InjectedTools>,
    /// Plugin roots to load, already in the layout this harness reads
    /// (Claude and Codex: content-addressed roots whose directory name is the
    /// root id; the test agent: stable symlinks that the daemon re-points on
    /// a selection change). Adapters must not canonicalize them: Claude
    /// writes these paths into its chat. Plugin MCP servers are not inside
    /// them: the daemon strips them and passes them through
    /// [`SessionSpec::mcp_servers`].
    pub plugin_roots: Vec<PathBuf>,
    /// Identity of the plugin selection `plugin_roots` realises (the daemon's
    /// snapshot fingerprint); `None` when the session has no plugin
    /// selection at all. A harness that cannot change a conversation's
    /// plugins in place (Codex) records it in its [`NativeRef`] and, when it
    /// resumes with a different one, rebuilds the conversation under the new
    /// roots.
    pub plugin_fingerprint: Option<String>,
    /// Extra environment for spawned processes (`None` value = remove var).
    pub env: Vec<(String, Option<String>)>,
    /// The session's credential, for the harness to put in the environment of
    /// the processes that act for this session only (never a pooled process's
    /// spawn environment). `None` in tests and for drivers that cannot scope it.
    pub credential: Option<fleet_core::session_credential::SessionCredential>,
    /// Called when the process serving this session is known.
    pub on_process: Option<ProcessHook>,
    /// Rechecks a daemon prerequisite after an adapter waits to open or send.
    pub check_open: Option<OpenCheck>,
    /// Authority for the open in progress.
    pub open_authority: Option<(AuthorityEpoch, Arc<AtomicBool>)>,
    /// How much of the daemon's own environment the harness process inherits.
    pub env_inherit: EnvInherit,
    /// How `resume` is applied (continue the conversation or fork it).
    pub resume_mode: ResumeMode,
    /// Reasoning effort hint (harness-specific value, e.g. `low`/`high`).
    pub reasoning_effort: Option<CompactString>,
    pub select: Option<Box<fleet_core::capabilities::SelectChoice>>,
    /// Confirmation that belongs to the standalone create, not later turns.
    pub startup_effort_check: StartupEffortCheck,
    /// Per-session speed, applied on every turn including resume.
    pub speed: fleet_core::SessionSpeed,
    /// Additional MCP servers to expose to the agent (beyond fleet tools).
    pub mcp_servers: Vec<McpServerSpec>,
    /// Dispatch handle for managed MCP servers in this admission.
    pub managed_mcp: Option<Arc<crate::managed_mcp::ManagedMcp>>,
    /// Environment variable names to omit from the Claude launch environment.
    pub managed_mcp_env_names: Option<Vec<String>>,
    /// Where Claude Code reads settings, memory and skills from
    /// (`--setting-sources`), already resolved by the daemon for this launch;
    /// `None` = the driver's configured default. Read only by the Claude
    /// driver: Codex and ACP agents have no such choice.
    pub setting_sources: Option<SettingSources>,
    pub native_subagents: NativeSubagents,
    /// The session's model fault, from its row: a harness that confirms the
    /// model and effort before every prompt keeps refusing prompts. If
    /// `chosen` is set, this open owns one confirmation attempt for the
    /// person's parked choice; the daemon has already consumed it in the store.
    pub model_hold: Option<fleet_core::model::ModelHold>,
    /// Durable lifecycle operations for the daemon's ACP adapter.
    pub acp_journal: Option<Arc<dyn crate::acp::AcpJournal>>,
}

/// Environment inheritance policy for harness processes.
///
/// The default is a minimal allowlist: the agent's shell must not see other
/// providers' keys or fleet's own secrets. Each adapter adds the variables
/// its harness needs (e.g. `ANTHROPIC_*`/`CLAUDE_*` for Claude, `OPENAI_*`/
/// `CODEX_*` for Codex) on top of the generic safe set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum EnvInherit {
    /// Generic safe variables (PATH, HOME, USER, LANG, TERM, TMPDIR, SHELL…)
    /// plus the adapter's harness-specific set plus `extra` names.
    #[default]
    Minimal,
    /// Like `Minimal`, plus these additional variable names.
    MinimalPlus(Vec<String>),
    /// The daemon's full environment (opt-in, e.g. for local debugging).
    All,
}

/// How [`SessionSpec::resume`] is applied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ResumeMode {
    /// Continue the existing conversation in place.
    #[default]
    Continue,
    /// Start a new conversation that shares the existing history.
    Fork {
        /// Provider-specific point to fork at (Claude message uuid, Codex
        /// turn id); `None` = the latest point.
        at: Option<String>,
    },
}

impl std::fmt::Debug for SessionSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let env: Vec<&str> = self.env.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("SessionSpec")
            .field("session", &self.session)
            .field("parent", &self.parent)
            .field("cwd", &self.cwd)
            .field("harness", &self.harness)
            .field("model", &self.model)
            .field("permission_mode", &self.permission_mode)
            .field("resume", &self.resume)
            .field("endpoint", &self.endpoint)
            .field("endpoint_id", &self.endpoint_id)
            .field("tools", &self.tools)
            .field("plugin_roots", &self.plugin_roots)
            .field("plugin_fingerprint", &self.plugin_fingerprint)
            .field("env_keys", &env)
            .field("credential_set", &self.credential.is_some())
            .field("on_process_set", &self.on_process.is_some())
            .field("check_open_set", &self.check_open.is_some())
            .field("env_inherit", &self.env_inherit)
            .field("resume_mode", &self.resume_mode)
            .field("reasoning_effort", &self.reasoning_effort)
            .field("mcp_servers", &self.mcp_servers)
            .field("setting_sources", &self.setting_sources)
            .field("native_subagents", &self.native_subagents)
            .finish_non_exhaustive()
    }
}

impl SessionSpec {
    /// Rechecks the daemon prerequisite immediately before a launch or open request.
    pub fn ensure_can_open(&self) -> Result<(), HarnessError> {
        // The build check reads files, so the authority check comes last.
        check_admission(self.check_open.as_ref())?;
        AuthorityEpoch::check(self.open_authority.as_ref().map(|(epoch, _)| epoch))
    }

    /// The check for a spawn or native open that may wait for admission.
    pub fn launch_check(&self) -> Option<OpenCheck> {
        let build = self.check_open.clone();
        let Some((epoch, committed)) = self.open_authority.clone() else {
            return build;
        };
        Some(Arc::new(move || {
            check_admission(build.as_ref())?;
            AuthorityEpoch::commit(Some(&epoch), || committed.store(true, Ordering::Relaxed))
        }))
    }

    /// A minimal spec for tests: new session in `cwd`.
    #[must_use]
    pub fn new(session: SessionId, kind: HarnessKind, cwd: PathBuf) -> Self {
        Self {
            session,
            parent: None,
            cwd,
            harness: HarnessRef::new(kind),
            model: None,
            permission_mode: PermissionMode::default(),
            resume: None,
            system_prompt_append: None,
            endpoint: None,
            endpoint_id: None,
            endpoint_catalog: None,
            tools: None,
            plugin_roots: Vec::new(),
            plugin_fingerprint: None,
            env: Vec::new(),
            credential: None,
            on_process: None,
            check_open: None,
            open_authority: None,
            env_inherit: EnvInherit::default(),
            resume_mode: ResumeMode::default(),
            reasoning_effort: None,
            select: None,
            startup_effort_check: StartupEffortCheck::None,
            speed: fleet_core::SessionSpeed::Normal,
            mcp_servers: Vec::new(),
            managed_mcp: None,
            managed_mcp_env_names: Some(Vec::new()),
            setting_sources: None,
            native_subagents: NativeSubagents::Disabled,
            model_hold: None,
            acp_journal: None,
        }
    }
}

/// The plugin set a live session should switch to (see
/// [`HarnessSession::apply_plugins`]).
#[derive(Clone, PartialEq, Eq)]
pub struct PluginSet {
    /// The daemon's snapshot fingerprint of this set.
    pub fingerprint: String,
    /// Roots in the harness's layout (same conventions as
    /// [`SessionSpec::plugin_roots`]). The full set, not a delta.
    pub roots: Vec<PathBuf>,
    /// Plugin MCP servers the session should run. A harness that cannot
    /// change its MCP servers live refuses a set whose servers differ from
    /// the ones it was opened with.
    pub mcp_servers: Vec<McpServerSpec>,
}

impl std::fmt::Debug for PluginSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginSet")
            .field("fingerprint", &self.fingerprint)
            .field("roots", &self.roots)
            .field("mcp_servers", &self.mcp_servers)
            .finish()
    }
}

/// Upper bound the daemon allows a [`HarnessSession`] method to take before it
/// drops the future (see the trait contract).
pub const HANDLE_CALL_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// How a session is being closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseMode {
    /// Release the process but keep the conversation resumable.
    Park,
    /// End the conversation.
    Stop,
}

/// One setting after a person's explicit choice
/// ([`HarnessSession::choose_settings`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SettingNow {
    /// Not changed by this choice.
    #[default]
    Unchanged,
    /// None applies (for example, the model has no effort selector).
    NotApplicable,
    /// This value is in place.
    Set(CompactString),
}

/// What a person's explicit choice put in place.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChosenSettings {
    /// The model.
    pub model: SettingNow,
    /// The reasoning effort.
    pub effort: SettingNow,
}

impl ChosenSettings {
    /// What a harness that reports nothing more puts in place: the values
    /// asked for, the others unchanged.
    #[must_use]
    pub fn asked(model: Option<CompactString>, effort: Option<CompactString>) -> Self {
        let now =
            |value: Option<CompactString>| value.map_or(SettingNow::Unchanged, SettingNow::Set);
        Self {
            model: now(model),
            effort: now(effort),
        }
    }
}

/// Errors surfaced by drivers and sessions.
#[derive(Debug, thiserror::Error)]
pub enum HarnessError {
    /// The OS could not start the child because a file was missing.
    #[error("a file needed to start {0} was missing")]
    MissingStartFile(String),
    /// The harness binary could not be found or launched.
    #[error("failed to launch {program}: {message}")]
    Launch {
        /// Program that failed.
        program: String,
        /// Cause.
        message: String,
    },
    /// The harness spoke something we could not understand, or broke protocol.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// History could not be loaded before opening. Only Fleet-authored, public text.
    #[error("{0}")]
    HistoryUnavailable(String),
    /// The agent refused a request of an open, or its reply was unreadable.
    #[error("protocol error: {0}")]
    AgentRefused(String),
    /// The adapter refused the input before submitting it to the harness.
    #[error(transparent)]
    NotDispatched(Box<Self>),
    /// The harness rejected authentication.
    #[error("authentication failed: {0}")]
    Auth(String),
    /// The operation is not supported by this harness (see capabilities).
    #[error("unsupported: {0}")]
    Unsupported(&'static str),
    /// The agent did not offer or accept a requested setting.
    #[error("{0}")]
    InvalidSetting(String),
    /// The adapter could not confirm the effort requested at create. No prompt was sent.
    #[error(transparent)]
    StartupEffortRefused(Box<Self>),
    /// No turn was sent: a restore was refused before native dispatch or
    /// after the native restore was confirmed but before attachment.
    #[error(transparent)]
    RestoreRefused(Box<HarnessError>),
    /// A turn is already running and the harness cannot accept another.
    #[error("session busy")]
    Busy,
    /// The request id is unknown or already resolved.
    #[error("unknown request {0}")]
    UnknownRequest(RequestId),
    /// The session's process or connection is gone.
    #[error("session closed")]
    Closed,
    /// Timed out waiting for the harness.
    #[error("timed out: {0}")]
    Timeout(&'static str),
    /// Something the request needs is busy for now (for example an earlier
    /// process still releasing the conversation). Nothing was changed: retry
    /// later.
    #[error("unavailable: {0}")]
    Unavailable(String),
    /// I/O error talking to the harness.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The input's authority changed after its last check (see
    /// [`AuthorityEpoch`]): nothing was sent.
    #[error("the authority changed after the last check; nothing was sent")]
    AuthorityChanged,
    /// The delegate was stopped before the adapter published its task.
    #[error("stopped before the start; no message was sent")]
    LaunchCancelled,
    /// This request may not be answered automatically, for the reason given
    /// (shown to the person); nothing was sent and it stays open for a
    /// person's answer.
    #[error("not answered automatically: {0}")]
    NeedsPerson(&'static str),
}

impl HarnessError {
    /// Attaches proof that this failure occurred before dispatch.
    #[must_use]
    pub fn not_dispatched(self) -> Self {
        Self::NotDispatched(Box::new(self))
    }

    /// Whether the agent itself said that it does not have the conversation to
    /// resume. ACP is not listed: Fleet never drops a saved ACP conversation.
    #[must_use]
    pub fn conversation_gone(&self) -> bool {
        // Claude Code, then Codex. A sign-in error (`Auth`) never counts.
        matches!(self, Self::Launch { message, .. } | Self::Protocol(message)
            if message.contains("No conversation found with session ID")
                || message.contains("no rollout found for thread id"))
    }
}

/// Orders a broker stop with publication of a delegate's first prompt.
#[derive(Debug, Clone)]
pub struct LaunchCancellation(Arc<LaunchStop>);

#[derive(Debug)]
struct LaunchStop {
    token: CancellationToken,
    dispatch: Mutex<()>,
}

impl LaunchCancellation {
    #[must_use]
    pub fn new(token: CancellationToken) -> Self {
        Self(Arc::new(LaunchStop {
            token,
            dispatch: Mutex::new(()),
        }))
    }

    /// The token used for asynchronous waits. Use [`Self::cancel`] to stop
    /// a launch, so the stop is ordered with dispatch.
    #[must_use]
    pub fn token(&self) -> &CancellationToken {
        &self.0.token
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.token().is_cancelled()
    }

    pub fn cancel(&self) {
        let _dispatch = self.0.dispatch.lock();
        self.token().cancel();
    }

    /// Hold through synchronous prompt publication, not across an await.
    pub fn enter_dispatch(&self) -> Result<MutexGuard<'_, ()>, HarnessError> {
        let dispatch = self.0.dispatch.lock();
        if self.is_cancelled() {
            return Err(HarnessError::LaunchCancelled);
        }
        Ok(dispatch)
    }
}

/// Tools the daemon routes by its own policy (`AskUserQuestion` to the
/// person, a delegate's `ExitPlanMode` to its parent's rule). A harness that
/// answers permission requests itself never allows them automatically: they
/// go to the daemon.
pub const DAEMON_ROUTED_TOOLS: [&str; 2] = ["AskUserQuestion", "ExitPlanMode"];

/// A permission mode edit registered with
/// [`HarnessSession::begin_mode_edit`]; also the generation its completion
/// carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ModeEditId(pub u64);

pub type CommitGate = Arc<dyn Fn(&mut dyn FnMut()) -> bool + Send + Sync>;

/// The authority a guarded input was last checked under: a
/// daemon-wide counter that every lowering of an autonomy floor advances,
/// and the value it had before that check. An adapter asks
/// [`AuthorityEpoch::is_current`] at the synchronous point where it commits
/// the input to its agent (no `.await` between the question and the
/// commit), and refuses with [`HarnessError::AuthorityChanged`] if the
/// counter moved, sending nothing. A lowering that does not concern this
/// input refuses it too, in that short window: fail closed.
#[derive(Clone)]
pub struct AuthorityEpoch {
    counter: Arc<AtomicU64>,
    seen: u64,
    extra: Option<CommitGate>,
}

impl std::fmt::Debug for AuthorityEpoch {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("AuthorityEpoch")
            .field("seen", &self.seen)
            .finish_non_exhaustive()
    }
}

impl AuthorityEpoch {
    /// The epoch `counter` has now.
    #[must_use]
    pub fn now(counter: Arc<AtomicU64>) -> Self {
        let seen = counter.load(Ordering::SeqCst);
        Self::at(counter, seen)
    }

    /// The epoch at value `seen` of `counter` (a snapshot the caller checked
    /// its input under).
    #[must_use]
    pub fn at(counter: Arc<AtomicU64>, seen: u64) -> Self {
        Self {
            counter,
            seen,
            extra: None,
        }
    }

    #[must_use]
    pub fn with_check(mut self, check: CommitGate) -> Self {
        self.extra = Some(check);
        self
    }

    /// Whether no floor was lowered since this epoch was taken.
    #[must_use]
    pub fn is_current(&self) -> bool {
        Self::check(Some(self)).is_ok()
    }

    /// `Err(AuthorityChanged)` unless [`AuthorityEpoch::is_current`]; `Ok`
    /// for no epoch (an input with no guard).
    pub fn check(epoch: Option<&Self>) -> Result<(), HarnessError> {
        Self::commit(epoch, || {})
    }

    pub fn commit(epoch: Option<&Self>, action: impl FnOnce()) -> Result<(), HarnessError> {
        let mut pending = Some(action);
        let mut submit = || {
            if epoch.is_none_or(|auth| auth.counter.load(Ordering::SeqCst) == auth.seen)
                && let Some(run) = pending.take()
            {
                run();
            }
        };
        if let Some(check) = epoch.and_then(|auth| auth.extra.as_ref()) {
            check(&mut submit);
        } else {
            submit();
        }
        pending.map_or(Ok(()), |_| Err(HarnessError::AuthorityChanged))
    }
}

/// An agent a [`HarnessDriver`] can run (see [`HarnessDriver::agents`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentInfo {
    /// Id sessions select with `HarnessRef::agent`.
    pub id: String,
    /// Name for pickers.
    pub display_name: String,
    /// A known reason the agent cannot run, separate from its display name.
    pub unavailable_reason: Option<String>,
    pub antigravity_preset: Option<fleet_core::endpoint::AntigravityPreset>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectTemplate {
    pub id: String,
    pub name: String,
    pub current_value: Option<String>,
    pub source: SelectTemplateSource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectTemplateSource {
    Static(Vec<SelectValueInfo>),
    RouteModels,
}

/// Runs one harness family.
#[async_trait]
pub trait HarnessDriver: Send + Sync + 'static {
    fn required_account_proxy(&self, _agent: Option<&str>) -> Option<(EndpointApi, Option<&str>)> {
        None
    }

    /// Whether this driver uses a durable native-session journal.
    fn uses_acp_journal(&self) -> bool {
        false
    }

    /// Why this driver refuses to load each earlier thread for the whole run:
    /// its list of the threads that an earlier run may still hold is damaged.
    fn thread_problem(&self) -> Option<String> {
        None
    }

    /// Retries a settled native close without attaching or restoring a session.
    async fn retry_acp_close(
        &self,
        _spec: SessionSpec,
        _key: fleet_core::acp_lifecycle::NativeKey,
        _previous: fleet_core::OperationId,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP native close recovery"))
    }

    /// Read a complete ordered conversation from the exact saved native
    /// identity, only if the adapter can prove it is quiet and the projection
    /// is comparable to Fleet's messages, reasoning, tools and plans. Never
    /// open, resume or write the conversation to obtain this snapshot.
    async fn read_quiet_history(&self, _source: &Session, _limit: u32) -> Option<Vec<ItemBody>> {
        None
    }

    /// Family this driver runs.
    fn kind(&self) -> HarnessKind;

    /// Capabilities for an agent of this family (`None` = family default).
    fn capabilities(&self, agent: Option<&str>) -> Capabilities;

    /// Capabilities for a session on a specific endpoint, or native sign-in.
    fn capabilities_for_route(
        &self,
        agent: Option<&str>,
        _endpoint: Option<EndpointId>,
    ) -> Capabilities {
        self.capabilities(agent)
    }

    /// The agents this driver can run, for pickers (families with a single
    /// implicit agent return none). Ordered by id.
    fn agents(&self) -> Vec<AgentInfo> {
        Vec::new()
    }

    /// The agent a session gets when it names none.
    fn default_agent(&self) -> Option<String> {
        None
    }

    /// Attaches the daemon's gateway environment policy before the first launch.
    ///
    /// # Errors
    ///
    /// The driver may refuse to bind a different policy after it has one.
    fn set_gateway_env_names(&self, _names: GatewayEnvNames) -> Result<(), HarnessError> {
        Ok(())
    }

    /// The models `agent` (`None` = the family default) offers, for pickers.
    ///
    /// Called whenever a client lists harnesses, so it must be cheap: answer
    /// from a cache, or from a short list the driver knows, and refresh
    /// anything slower (a process to ask, a file to read) in the background
    /// or at most once per several minutes. An empty list means "unknown";
    /// pickers then offer a free-text model id. The first model the driver
    /// marks `is_default` is the one a session without a model runs.
    async fn models(&self, agent: Option<&str>) -> Vec<ModelInfo> {
        let _ = agent;
        Vec::new()
    }

    /// Models for a session's endpoint, or native sign-in.
    async fn models_for_route(
        &self,
        agent: Option<&str>,
        _endpoint: Option<EndpointId>,
    ) -> Vec<ModelInfo> {
        self.models(agent).await
    }

    /// Requests nonblocking catalog discovery. Call within a Tokio runtime;
    /// outside a runtime the request is a no-op.
    fn warm_select_catalog(&self, _agent: &str) {}

    fn select_templates(&self, _agent: &str) -> Vec<SelectTemplate> {
        Vec::new()
    }

    fn observed_select_options(
        &self,
        _agent: Option<&str>,
        _endpoint: Option<EndpointId>,
    ) -> Option<Vec<SelectOptionInfo>> {
        None
    }

    /// Advertised selects for this exact route. An unknown route has no offers.
    fn select_options_for_route(
        &self,
        agent: Option<&str>,
        endpoint: Option<EndpointId>,
    ) -> Vec<SelectOptionInfo> {
        self.observed_select_options(agent, endpoint)
            .unwrap_or_default()
    }

    /// Learned endpoint catalogs for `agent`. `None` means all routes use
    /// the native catalog. `Some` with no ids means no catalog is known yet.
    fn catalog_routes(&self, _agent: &str) -> Option<Vec<EndpointId>> {
        None
    }

    /// Whether an unlearned endpoint uses the native model and effort lists.
    fn shares_route_models(&self, _agent: &str) -> bool {
        false
    }

    /// Account model facts used to admit a speed selection. Unlike picker
    /// reads, a driver may wait for an expired catalog to refresh (bounded).
    async fn models_for_speed(&self, agent: Option<&str>) -> Vec<ModelInfo> {
        self.models(agent).await
    }

    /// Hands the driver the model list a previous daemon run saved for
    /// `agent`, called once at boot before any picker lists. A driver whose
    /// list only becomes known by running the harness (Claude Code answers
    /// from a live session) keeps it as the list until a live answer replaces
    /// it; the others ignore it.
    fn restore_models(&self, agent: Option<&str>, models: Vec<ModelInfo>) {
        let _ = (agent, models);
    }

    /// Registers the daemon's callback for a model list the driver just
    /// learned from the harness itself, so it can be saved for the next run.
    /// Called once at boot. The driver calls `saved` only when the list
    /// changed, from whatever task learned it, and `saved` never blocks.
    fn save_models_with(&self, saved: ModelsSaved) {
        let _ = saved;
    }

    /// Registers the daemon's callback for "what this driver reports to
    /// `list_harnesses` changed" (an agent's capabilities or models learned
    /// from a process, a refreshed model list), so clients showing the list
    /// re-read it. Called once at boot. The driver calls `changed` only when
    /// the answer really differs, from whatever task noticed, and `changed`
    /// never blocks. A list reported through `save_models_with` needs no
    /// second call.
    fn on_list_changed(&self, changed: ListChanged) {
        let _ = changed;
    }

    /// Reasoning-effort levels this family accepts whatever the model, when
    /// the set is fixed (Claude Code's `--effort`). Empty when the harness
    /// does not say (Codex and ACP agents list levels per model, see
    /// [`models`](Self::models)). The daemon refuses a level outside a
    /// non-empty list instead of storing a value the harness would drop.
    fn effort_levels(&self, agent: Option<&str>) -> &'static [&'static str] {
        let _ = agent;
        &[]
    }

    /// Whether resuming a session without naming a model or effort may bring
    /// back the ones the conversation last ran with (Codex's `thread/resume`
    /// reports the thread's saved model and effort; an ACP `session/load`
    /// restores the agent's saved selectors). The daemon then selects the
    /// catalog defaults explicitly when a restart is meant to reset a setting.
    fn resume_keeps_settings(&self, agent: Option<&str>) -> bool {
        let _ = agent;
        false
    }

    /// Whether sessions of `agent` confirm their model and effort before
    /// every prompt ([`HarnessSession::confirms_settings`]): the daemon then
    /// never fills a missing wanted model from the catalog default.
    fn confirms_settings(&self, agent: Option<&str>) -> bool {
        let _ = agent;
        false
    }

    /// How this family spells a skill or command (`/name`, or Codex's
    /// `$name`). Used for a session whose harness has not reported its
    /// commands yet; once it has, the report's own syntax is used.
    fn command_syntax(&self, agent: Option<&str>) -> CommandSyntax {
        let _ = agent;
        CommandSyntax::Slash
    }

    /// Opens a session (new or resumed). Returns once the harness is ready to
    /// accept a turn; progress and lifecycle flow through `sink`.
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError>;

    /// Identifies a fork child whose id the driver can choose before opening it.
    fn preallocate_fork(&self, _child: SessionId) -> Option<NativeRef> {
        None
    }

    /// Discards a known unpublished child from a previous daemon instance.
    /// Does not resume or modify the source conversation.
    /// Uses the resolved endpoint and launch environment when the child requires routing.
    /// Daemon ACP recovery uses `discard_acp_fork` instead, with a checked receipt.
    async fn discard_fork(
        &self,
        _source: &fleet_core::model::Session,
        _native: &NativeRef,
        _launch: ForkLaunch<'_>,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("recovering a native fork child"))
    }

    /// Discards a checked ACP Fork child under an exact durable Close intent.
    async fn discard_acp_fork(
        &self,
        source: &fleet_core::model::Session,
        native: &NativeRef,
        launch: ForkLaunch<'_>,
        discard: crate::acp::ForkDiscard<'_>,
    ) -> Result<(), HarnessError> {
        use crate::acp::ForkDiscardProof;
        discard.begin().await?;
        let result = self.discard_fork(source, native, launch).await;
        match &result {
            Ok(()) => discard.remember(ForkDiscardProof::Confirmed),
            Err(HarnessError::Unsupported(_)) => discard.remember(ForkDiscardProof::Unsupported),
            Err(_) => (),
        }
        result
    }

    /// Stop admitting new work before the daemon's first close pass, while
    /// existing sessions can still use their remaining close budget.
    fn begin_shutdown(&self, _cutoff: tokio::time::Instant) {}

    /// Shuts down pooled processes. Sessions still open are stopped.
    async fn shutdown(&self) {}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartVerdict {
    Taken,
    Refused,
    Unknown,
}

/// A live session handle.
///
/// # Contract
///
/// - **Enqueue and return.** Every method hands its command to the adapter's
///   own task and returns once that task accepted it, within
///   [`HANDLE_CALL_BUDGET`]. Long protocol round trips happen in the
///   adapter's task, and their outcome is reported through the sink. The
///   checked methods ([`HarnessSession::start_turn_checked`],
///   [`HarnessSession::steer_checked`]) return once the adapter decided to
///   commit or refuse the input, so they may wait for that decision (a
///   Codex steer waits for the Codex turn id), but never longer than
///   [`HANDLE_CALL_BUDGET`]; past it they return a timeout and the input
///   is never sent. A checked ACP steer can time out after enqueue while it
///   waits for the peer receipt. Then delivery is unknown; do not replay it.
/// - **Claimed approvals.** An adapter with its own approval deadline may
///   wait beyond the admission budget to report the outcome of a claimed
///   response. See [`HarnessSession::approval_has_own_deadline`].
/// - **Cancel-safe.** The daemon may drop any returned future (it applies a
///   timeout). Dropping must never leave the adapter in a state that refuses
///   later commands (no reserved-but-unreleased turn slots, no taken-but-
///   unanswered approvals).
/// - **Decisions.** [`HarnessSession::respond`] must look the chosen option id
///   up in the options the adapter itself offered and act on *that* option's
///   effect; the `effect` inside a [`Decision`] is advisory and untrusted.
/// - **Lifecycle.** Exactly one end per `TurnStarted`. Send
///   `HarnessEvent::LocalTurnEnd` instead of `TurnEnded` when it closes only
///   the transcript. A normal `TurnEnded` has the standard meaning. Send exactly
///   one terminal event, `HarnessEvent::Exited` or `HarnessEvent::UnconfirmedExit`,
///   last. `UnconfirmedExit` does not establish that the provider turn stopped.
/// - **Escalation.** A session that was not created in
///   [`PermissionMode::FullAccess`] must refuse to switch to it.
#[async_trait]
pub trait HarnessSession: Send + Sync + std::fmt::Debug {
    /// Ends an ACP open before an actor is available to settle teardown.
    fn abandon_acp_open(&self) {}

    /// Detaches an unpublished ACP fork locally so receipt-gated cleanup can use the wire.
    async fn detach_unpublished_acp_fork(&self) {}

    /// Takes the ACP close outcome that goes in the terminal row transaction.
    fn take_acp_exit(&self) -> Option<crate::acp::AcpExit> {
        None
    }

    /// Current resume handle (may change after the first turn, e.g. when the
    /// provider assigns its session id).
    fn native_ref(&self) -> NativeRef;

    /// Whether the corresponding start event confirms dispatch acceptance.
    fn history_turn_started(&self, _turn: TurnId) -> bool {
        true
    }

    /// Whether the corresponding end event confirms native closure, rather
    /// than merely ending the local observation of this turn.
    fn history_turn_closed(&self, _turn: TurnId) -> bool {
        true
    }

    /// Whether the adapter definitely refused to start the reported turn.
    fn start_was_refused(&self, _turn: TurnId) -> bool {
        false
    }

    /// At turn end or exit, after a successful start call. Claude and the fake
    /// driver commit on success; Codex supplies refusal and native start proof.
    fn start_verdict(&self, turn: TurnId) -> StartVerdict {
        if self.start_was_refused(turn) {
            StartVerdict::Refused
        } else if self.history_turn_started(turn) {
            StartVerdict::Taken
        } else {
            StartVerdict::Unknown
        }
    }

    /// Provider-specific boundary recorded with a native turn end.
    fn history_fork_point(&self, _turn: TurnId) -> Option<String> {
        None
    }

    /// Whether a latest-only fork can copy this settled boundary.
    fn latest_fork_is_at(&self, _turn: TurnId, _point: &str) -> bool {
        false
    }

    /// Waits for positive evidence that the process that owned this session
    /// exited. A closed thread, transport or event stream is not evidence.
    async fn wait_history_process_exit(&self) -> bool {
        false
    }

    /// The model the agent reported when it accepted this turn, if known.
    /// This is not the session's requested model or its current selection.
    fn applied_turn_model(&self, _turn: TurnId) -> Option<CompactString> {
        None
    }

    /// The name usage reports give the model that a session set to `model` runs.
    fn resolved_model(&self, model: Option<&str>) -> Option<CompactString> {
        model.map(Into::into)
    }

    /// The OS pid of the process serving this session: the session's own
    /// process, or the pooled process (a Codex app-server, an ACP adapter) it
    /// runs in. `None` when there is none or it is unknown.
    fn os_pid(&self) -> Option<u32> {
        None
    }

    /// Whether execution lives entirely inside this daemon instance. A
    /// missing OS PID does not imply this (remote providers can lack one).
    fn executes_in_process(&self) -> bool {
        false
    }

    /// Checks a raw compaction command before a steer capability refusal.
    /// This must not send a prompt or change agent state. Other input checks
    /// belong in [`Self::preflight_turn`].
    fn preflight_compact_command(&self, _input: &TurnInput) -> Result<(), HarnessError> {
        Ok(())
    }

    /// Checks a turn for local refusals before the daemon applies deferred
    /// plugins or settings that may reopen the session. This must not send a
    /// prompt or change agent state. Adapters can reject input here when the
    /// same refusal would otherwise happen at the start of `start_turn`.
    fn preflight_turn(&self, _input: &TurnInput) -> Result<(), HarnessError> {
        Ok(())
    }

    /// Starts a turn. The adapter emits `TurnStarted { turn }` (with the
    /// given id) and eventually exactly one `TurnEnded { turn }`.
    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError>;

    /// [`HarnessSession::start_turn`] for an input checked under `epoch`
    ///: refused with [`HarnessError::AuthorityChanged`], with
    /// nothing sent, if the epoch moved before the adapter commits the turn.
    /// The commit point is the adapter's outbound byte queue: the input is
    /// committed when its bytes go on the queue to the agent's writer (for
    /// an adapter built on an SDK, such as ACP, the hand-off to the SDK's
    /// send call).
    /// Writers never drop queued bytes, so bytes queued before a lowering
    /// are still written while the writer is back-pressured; the epoch
    /// guards only the window up to the commit.
    /// An adapter that awaits anything inside `start_turn` (reading
    /// attachments, waiting for queue room) overrides this and checks at its
    /// synchronous commit point. The default checks before it starts.
    async fn start_turn_checked(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        AuthorityEpoch::check(epoch.as_ref())?;
        self.start_turn(turn, input).await
    }

    /// Like [`HarnessSession::start_turn_checked`], with a hook for adapters
    /// that confirm the model under a settings lock before dispatch. The
    /// adapter still checks `epoch` at its final commit point.
    async fn start_turn_with_model(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
        _model_hook: Option<&TurnModelHook<'_>>,
    ) -> Result<(), HarnessError> {
        self.start_turn_checked(turn, input, epoch).await
    }

    /// Starts a delegate's first task with the broker's stop boundary.
    async fn start_launch_turn(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
        model_hook: Option<&TurnModelHook<'_>>,
        cancel: &LaunchCancellation,
    ) -> Result<(), HarnessError> {
        if cancel.is_cancelled() {
            return Err(HarnessError::LaunchCancelled);
        }
        if model_hook.is_some() {
            self.start_turn_with_model(turn, input, epoch, model_hook)
                .await
        } else {
            self.start_turn_checked(turn, input, epoch).await
        }
    }

    /// Confirms that this session supports Fleet-composed file mentions.
    async fn confirm_file_mention_support(&self) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("composed file mentions").not_dispatched())
    }

    /// Compacts the conversation (requires `compact`): the harness summarizes
    /// its history in place, keeping the same native session. It runs as a
    /// turn: the adapter emits `TurnStarted { turn }`, a compaction
    /// [`Notice`](fleet_core::event::Notice) that carries
    /// [`compaction`](fleet_core::event::Notice::compaction), and exactly one
    /// `TurnEnded { turn }`. `instructions` steer the summary (requires
    /// `compact_instructions`). The daemon calls it only between turns.
    async fn compact(
        &self,
        turn: TurnId,
        instructions: Option<String>,
    ) -> Result<(), HarnessError> {
        let _ = (turn, instructions);
        Err(HarnessError::Unsupported("compact"))
    }

    /// [`HarnessSession::compact`] for a request checked under `epoch`, as
    /// [`HarnessSession::start_turn_checked`] is: refused with
    /// [`HarnessError::AuthorityChanged`], with nothing sent, if the epoch
    /// moved before the adapter commits the compaction. An adapter that
    /// awaits inside `compact` overrides this and checks at its commit point;
    /// the default checks before it starts.
    async fn compact_checked(
        &self,
        turn: TurnId,
        instructions: Option<String>,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        AuthorityEpoch::check(epoch.as_ref())?;
        self.compact(turn, instructions).await
    }

    /// Submits a thread-level compaction, independent of the turn lifecycle.
    /// An error means no compaction request was enqueued. After enqueue, an
    /// unconfirmed outcome is returned as data, not as an error.
    async fn compact_thread(
        &self,
        observe: bool,
        admit: crate::compaction::ThreadCompactionAdmission,
    ) -> Result<crate::compaction::ThreadCompaction, HarnessError> {
        let _ = (observe, admit);
        Err(HarnessError::Unsupported("thread compaction"))
    }

    /// Like `compact_thread`, but stops waiting for observation when the caller leaves.
    async fn compact_thread_cancellable(
        &self,
        observe: bool,
        _cancel: &tokio_util::sync::CancellationToken,
        admit: crate::compaction::ThreadCompactionAdmission,
    ) -> Result<crate::compaction::ThreadCompaction, HarnessError> {
        self.compact_thread(observe, admit).await
    }

    /// Whether the provider writer for a submitted thread operation is gone.
    fn thread_compaction_writer_gone(&self) -> bool {
        false
    }

    /// Tracks notification coverage while the daemon holds a compaction marker.
    fn set_thread_compaction_marker(&self, _held: bool) {}

    /// Waits for an advisory transcript gap independently of writer closure.
    fn thread_compaction_gap(&self) -> Option<crate::compaction::ThreadCompactionGap> {
        None
    }

    /// Observes release of the original writer without holding its lease.
    fn thread_compaction_release(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<crate::compaction::ThreadCompactionRelease>>>
    {
        None
    }

    /// Best-effort native transcript candidates for gap recovery, not a release proof.
    async fn refresh_transcript(&self) -> Result<Vec<fleet_core::event::Item>, HarnessError> {
        Ok(Vec::new())
    }

    /// Injects input into the running turn (requires `steer_mid_turn`).
    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        let _ = input;
        Err(HarnessError::Unsupported("steer"))
    }

    /// [`HarnessSession::steer`] for an input checked under `epoch`, as
    /// [`HarnessSession::start_turn_checked`] is.
    async fn steer_checked(
        &self,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        AuthorityEpoch::check(epoch.as_ref())?;
        self.steer(input).await
    }

    /// Submits a broker report steer to an exact turn. An error from this
    /// method proves it was not submitted. Dropping the future is not proof,
    /// and success is not acceptance; only an exact `SteerEcho` is.
    async fn steer_report(
        &self,
        _turn: TurnId,
        _steer: RequestId,
        _input: TurnInput,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("report steer"))
    }

    /// Interrupts the running turn; the adapter still emits `TurnEnded`
    /// (outcome `Interrupted`) and cancels pending approvals.
    async fn interrupt(&self) -> Result<(), HarnessError>;

    /// Answers an approval the adapter emitted.
    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError>;

    /// [`HarnessSession::respond`] for an answer decided under `epoch` (the
    /// daemon's automatic allow): refused with
    /// [`HarnessError::AuthorityChanged`], sending nothing and keeping the
    /// request pending, if the epoch moved before the answer is committed.
    /// An adapter that awaits inside `respond` (queue room) overrides this
    /// and checks at its synchronous commit point; the default checks before
    /// it starts.
    async fn respond_checked(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        AuthorityEpoch::check(epoch.as_ref())?;
        self.respond(request, decision).await
    }

    /// Whether approval calls enforce their own admission deadline and return
    /// the outcome once claimed. Do not apply an outer timeout to these calls.
    fn approval_has_own_deadline(&self) -> bool {
        false
    }

    /// Answers an approval and returns the decision the adapter actually
    /// sent. `epoch` guards an automatic allow as for
    /// [`HarnessSession::respond_checked`]. Adapters that can substitute a
    /// decision override this method and check `epoch` at their commit point.
    async fn respond_with_outcome(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<Decision, HarnessError> {
        self.respond_checked(request, decision.clone(), epoch)
            .await?;
        Ok(decision)
    }

    /// Changes the permission mode for subsequent tool calls.
    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        let _ = mode;
        Err(HarnessError::Unsupported("set_permission_mode"))
    }

    /// Registers a permission mode edit to `mode` the daemon received,
    /// before it queues the edit. While an edit is registered, a harness that
    /// answers permission requests itself
    /// ([`HarnessSession::answers_automatically`]) answers none
    /// automatically, and an edit below full access withdraws its automatic
    /// authority at once. Full access can also mean "only hold the automatic
    /// answers", for an edit that can still be refused. `None`: the harness
    /// keeps no record.
    fn begin_mode_edit(&self, mode: PermissionMode) -> Option<ModeEditId> {
        let _ = mode;
        None
    }

    fn held_settings(&self) -> Option<fleet_core::handoff::HeldSettings> {
        None
    }

    /// `Some(at_open)` once a harness that answers permission requests
    /// itself withdrew its automatic authority for this connection (the
    /// same fact as `HarnessEvent::AutomaticWithdrawn`, read now: the daemon
    /// checks it before a turn starts, ahead of events still queued).
    fn automatic_withdrawal(&self) -> Option<bool> {
        None
    }

    /// The daemon no longer holds `edit`. An edit never sent is dropped; one
    /// sent stays registered until the harness applied its completion.
    fn end_mode_edit(&self, edit: ModeEditId) {
        let _ = edit;
    }

    /// [`HarnessSession::set_permission_mode`] for the registered `edit`:
    /// only the completion of this edit settles it.
    async fn set_permission_mode_for(
        &self,
        mode: PermissionMode,
        edit: Option<ModeEditId>,
    ) -> Result<(), HarnessError> {
        let _ = edit;
        self.set_permission_mode(mode).await
    }

    /// Changes the model for subsequent turns.
    async fn set_model(&self, model: CompactString) -> Result<(), HarnessError> {
        let _ = model;
        Err(HarnessError::Unsupported("set_model"))
    }

    /// A person's explicit choice: the session's whole wanted model and
    /// reasoning effort (the daemon fills a setting the person did not
    /// choose from the session row; `None`: none wanted). Unlike
    /// [`Self::set_model`] (the daemon bringing the harness to the session
    /// row), it can end a model fault the harness reported
    /// ([`crate::sink::HarnessEvent::ModelFault`]).
    /// Returns what the session now runs, as far as the harness knows: a
    /// harness without a model fault returns what was asked.
    async fn choose_settings(
        &self,
        model: Option<CompactString>,
        effort: Option<CompactString>,
    ) -> Result<ChosenSettings, HarnessError> {
        if let Some(model) = model.clone() {
            self.set_model(model).await?;
        }
        if effort.is_some() {
            self.set_reasoning_effort(effort.clone()).await?;
        }
        Ok(ChosenSettings::asked(model, effort))
    }

    /// Whether this session applies and confirms its model and effort before
    /// every prompt (a compaction too), refusing what it cannot confirm.
    fn confirms_settings(&self) -> bool {
        false
    }

    /// A guarded open's `ModelFault` report, if any. The daemon records it
    /// before accepting edits or sending the first prompt.
    fn take_open_model_report(&self) -> Option<crate::sink::HarnessEvent> {
        None
    }

    /// Releases the hold after the daemon commits the choice confirmed at open.
    fn acknowledge_open_model_choice(&self) {}

    /// Tells a guarded adapter not to release its hold on the next choice
    /// until the daemon acknowledges the store commit.
    fn defer_model_choice_release(&self) {}

    /// Releases the adapter's hold after a live choice commits.
    fn acknowledge_live_model_choice(&self) {}

    /// Whether the open confirmation reached its deadline.
    fn open_model_choice_timed_out(&self) -> bool {
        false
    }

    /// Whether the open confirmation ended without a definitive reply.
    fn open_model_choice_unknown(&self) -> bool {
        false
    }

    /// Whether an earlier setting request can still change the running pair.
    fn model_choice_unsettled(&self) -> bool {
        false
    }

    /// Latest running pair on a rejected choice, before another request.
    fn model_choice_fault(&self) -> Option<fleet_core::model::ModelHold> {
        None
    }

    /// Stages the row's complete choice for the next guarded dispatch.
    /// This does not send a configuration request or clear a model hold.
    async fn stage_guarded_settings(
        &self,
        _model: Option<CompactString>,
        _effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        Ok(())
    }

    /// Whether a model fault stands now (see
    /// [`crate::sink::HarnessEvent::ModelFault`]), asked when it matters
    /// rather than read from an event that may not have arrived yet.
    async fn model_fault(&self) -> Result<bool, HarnessError> {
        Ok(false)
    }

    /// Selects the speed for the next turn; never changes an in-flight turn.
    async fn set_speed(&self, _speed: fleet_core::SessionSpeed) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("set_speed"))
    }

    /// Changes the reasoning effort for subsequent turns; `None` goes back to
    /// the model's default. Like [`HarnessSession::apply_plugins`] the daemon
    /// calls it between turns only, and a harness that cannot do it in place
    /// returns [`HarnessError::Unsupported`], upon which the daemon parks the
    /// session and resumes it with the new value in its [`SessionSpec`].
    async fn set_reasoning_effort(
        &self,
        effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        let _ = effort;
        Err(HarnessError::Unsupported("set_reasoning_effort"))
    }

    /// Switches the live session to `set`, so the **next** turn runs with it.
    ///
    /// The daemon calls this between turns only (right before it starts one),
    /// never while a turn is running. Unlike the other methods it returns once
    /// the harness has actually applied the set (within
    /// [`HANDLE_CALL_BUDGET`]), because the turn that follows must see it.
    ///
    /// A harness that cannot do this in place returns
    /// [`HarnessError::Unsupported`]; the daemon then parks the session and
    /// resumes it with the new set in its [`SessionSpec`] (restart + resume).
    async fn apply_plugins(&self, set: PluginSet) -> Result<(), HarnessError> {
        let _ = set;
        Err(HarnessError::Unsupported("apply_plugins"))
    }

    /// Whether the harness answers permission requests automatically by
    /// itself, from the mode it holds (see [`HarnessSession::begin_mode_edit`]).
    /// The daemon then proposes no automatic answers: a request it is shown
    /// is for the person.
    fn answers_automatically(&self) -> bool {
        false
    }

    /// Whether the session can be parked now without losing work (no
    /// background tasks, pending approvals, or scheduled wake-ups the harness
    /// knows about). The daemon only parks idle sessions that return true.
    fn parkable(&self) -> bool {
        true
    }

    /// Whether the configured program now resolves to another install than
    /// the process this session runs on. Asked before a person's plain send;
    /// the daemon only warns once per live generation and never parks.
    async fn install_changed(&self) -> bool {
        false
    }

    /// Whether a compaction whose turn the adapter ended itself (a start
    /// that timed out, a deadline, the interrupt watchdog) may still run in
    /// the harness. The conversation may then still be rewritten, so the
    /// daemon forks no copy of it until this is false again: the harness
    /// confirmed the compaction over, or the session closed.
    fn compaction_unresolved(&self) -> bool {
        false
    }

    /// Whether this process may still emit output for a turn the adapter
    /// ended itself (the interrupt watchdog, a defensive end), with nothing
    /// in its stream to tell which turn a later frame belongs to. A
    /// compaction or a fork then needs a fresh process: the daemon parks the
    /// session first (and resumes it, for a compaction), so no old frame can
    /// end the compaction or be copied by the fork. Ordinary turns are not
    /// affected.
    fn needs_fresh_process(&self) -> bool {
        false
    }

    /// Whether the current attachment can satisfy a reuse without reopening.
    fn ready_for_reuse(&self) -> bool {
        true
    }

    fn begin_tree_stop(&self, _started: tokio::time::Instant) {}

    /// Closes the session. `Park` keeps it resumable via the returned ref.
    ///
    /// Enqueue-only: it returns once the close is accepted, before the
    /// process/thread is gone. `HarnessEvent::Exited` is the completion
    /// signal — anything that reuses the native ref (park then resume, fork)
    /// must wait for `Exited` first. `UnconfirmedExit` ends the stream, but
    /// does not provide that confirmation.
    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError>;
}

#[cfg(test)]
mod tests {
    use fleet_core::model::HarnessKind;
    use fleet_core::session_credential::SessionCredential;

    use super::SessionSpec;
    use fleet_core::SessionId;

    #[test]
    fn session_spec_debug_only_shows_whether_credential_is_set() {
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Claude, "/work".into());
        let credential = SessionCredential::new(spec.session, [0xab; 32]);
        let value = credential.to_env_value();
        spec.credential = Some(credential);

        let debug = format!("{spec:?}");
        assert!(debug.contains("credential_set: true"));
        assert!(!debug.contains(&value));
    }
}
