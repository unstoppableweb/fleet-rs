//! One agent process and the ACP client connection to it.
//!
//! [`Connection::spawn`] starts the agent through `fleet-proc` (own process
//! group, stderr ring) and a task that runs the SDK's client side on tokio:
//!
//! * stdio uses a Fleet writer and one SDK `Channel` over bounded-length
//!   newline-delimited JSON-RPC;
//! * handlers only enqueue into the [`Router`] (the SDK has one dispatch loop
//!   per connection and a handler awaiting a request would deadlock it);
//! * `initialize` advertises protocol v1 and **no** `fs`/`terminal`
//!   capabilities, then the agent's capabilities are recorded;
//! * when the process exits, a fatal transport error occurs, or a stop is
//!   requested, every session on the connection is told via the `lost`
//!   channel, then the child is reaped with the shutdown ladder.
//!
//! The connection is created *before* `initialize` finishes so concurrent
//! `open`s can reserve slots on a process that is still starting instead of
//! each spawning their own.

use std::fmt::Write as _;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    AuthMethod, ClientCapabilities, ElicitationCapabilities, ElicitationFormCapabilities,
    Implementation, InitializeRequest,
};
use agent_client_protocol::{Agent, Channel, Client};
use fleet_core::model::PermissionMode;
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_ID_ENV, SessionCredential};
use fleet_harness::HarnessError;
use fleet_harness::agent_build::OLD_SLOT_PREFIX;
use fleet_harness::endpoint::{GatewayEnvBinding, Secret};
use fleet_proc::{Child, ExitKind, ShutdownLadder, SpawnSpec, Supervisor};
use futures::StreamExt as _;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec, LinesCodecError};

use crate::agents::{ANTIGRAVITY_ID, AcpAgentConfig};
use crate::env::{CanonicalEnvEdits, InheritedEnv};
use crate::guard::ProcessPrompts;
use crate::pool::PoolKey;
use crate::router::{FatalForm, FormIngress, PermissionResponder, RawSessionUpdate, Router};

mod wire;

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn admits_shared_window(
    slots: usize,
    requests: usize,
    bytes_per_request: usize,
) -> bool {
    wire::admits_shared_window(slots, requests, bytes_per_request)
}

pub(crate) use wire::Claims as WireClaims;
pub(crate) use wire::PermissionReply as WirePermissionReply;
pub(crate) use wire::{CancelTicket, PromptTicket};

use wire::Publications;

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn spawn_spec(
    agent: &AcpAgentConfig,
    command: &std::path::Path,
    inherited: &InheritedEnv,
    env: &[(String, Option<String>)],
) -> SpawnSpec {
    let canonical = CanonicalEnvEdits::from_edits(&agent.env, env);
    spawn_spec_canonical(agent, command, inherited, &canonical)
}

pub(crate) fn spawn_spec_canonical(
    agent: &AcpAgentConfig,
    command: &std::path::Path,
    inherited: &InheritedEnv,
    canonical: &CanonicalEnvEdits,
) -> SpawnSpec {
    let policy = canonical.apply_to(inherited.policy());
    let mut spec = SpawnSpec::new(command)
        .args(&agent.args)
        .env(policy.with_harness_path())
        .label(format!("acp:{}", agent.id));
    // Each name once, unless the canonical edits already remove it.
    #[cfg(windows)]
    let retired: Vec<std::ffi::OsString> = std::env::vars_os()
        .map(|(name, _)| name)
        .chain(canonical.keys().map(std::ffi::OsString::from))
        .filter(|name| crate::env::env_key_starts_with(name, OLD_SLOT_PREFIX))
        .filter(|name| !canonical.is_removed_os(name))
        .map(|name| (fleet_proc::WinEnvKey::from_os(&name), name))
        .collect::<std::collections::BTreeMap<_, _>>()
        .into_values()
        .collect();
    #[cfg(not(windows))]
    let retired: std::collections::BTreeSet<std::ffi::OsString> = std::env::vars_os()
        .map(|(name, _)| name)
        .chain(canonical.keys().map(std::ffi::OsString::from))
        .filter(|name| crate::env::env_key_starts_with(name, OLD_SLOT_PREFIX))
        .filter(|name| !canonical.is_removed_os(name))
        .collect();
    for name in retired {
        spec = spec.remove_env(name);
    }
    spec
}

/// Longest accepted protocol line. Tool output can be large; beyond this the
/// agent is considered broken and the connection fails (a silently dropped
/// line would hang whichever request it answered).
pub(crate) const MAX_LINE_BYTES: usize = 64 * 1024 * 1024;
/// How long to wait for the exit status of a process whose pipe just closed.
/// The pipe closes during the child's exit, before its status can be reaped,
/// and a loaded host can take longer than 250 ms (Zed's value) to bridge that.
const EXIT_DRAIN: Duration = Duration::from_secs(2);
/// Stderr bytes included in launch/crash messages.
const STDERR_IN_MESSAGE: usize = 1024;

pub(crate) fn agent_message(text: &str) -> &str {
    if text.len() > 4096 {
        "[agent message too long]"
    } else {
        text
    }
}

/// Callback run once when a connection is dead (the pool drops it).
pub(crate) type OnDead = Arc<dyn Fn(&PoolKey, u64) + Send + Sync>;

/// Client-side connection handle (protocol v1, peer = agent).
pub(crate) type Cx = ConnectionTo<Agent>;

/// An authentication method an agent listed in `initialize`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthMethodInfo {
    /// Method id to pass to `authenticate`.
    pub id: String,
    /// Display name.
    pub name: String,
}

/// What an agent advertised in `initialize`, with local connection policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct AgentCaps {
    pub(crate) routed: bool,
    /// `session/load` is supported.
    pub load_session: bool,
    /// `session/resume` is supported.
    pub resume: bool,
    /// `session/close` is supported.
    pub close: bool,
    pub(crate) steer: bool,
    /// `session/fork` is supported (unstable ACP).
    pub fork: bool,
    /// `session/list` is supported.
    pub list: bool,
    /// `additionalDirectories` on session requests is supported.
    pub additional_directories: bool,
    /// HTTP MCP servers are accepted.
    pub mcp_http: bool,
    /// SSE MCP servers are accepted.
    pub mcp_sse: bool,
    /// Image prompt content is accepted.
    pub image: bool,
    /// Audio prompt content is accepted.
    pub audio: bool,
    /// Embedded resources are accepted in prompts.
    pub embedded_context: bool,
    /// Authentication methods on offer.
    pub auth_methods: Vec<AuthMethodInfo>,
    /// Agent-reported name.
    pub agent_name: Option<String>,
    /// Agent-reported version.
    pub agent_version: Option<String>,
    /// What the person runs to sign in (from the agent config, not the wire).
    pub login_hint: Option<String>,
    /// The `_meta` key under which the agent takes a system-prompt append
    /// (`_meta.<key>.systemPrompt.append` advertised as `true`; `agy` uses
    /// `antigravity`). Fleet sends it back, so it is kept as it came.
    pub system_prompt_meta: Option<String>,
}

impl AgentCaps {
    /// Whether a conversation can be restored (`session/load` or `resume`).
    #[must_use]
    pub fn can_resume(&self) -> bool {
        self.load_session || self.resume
    }
}

/// Why a connection stopped serving its sessions.
#[derive(Debug, Clone)]
pub(crate) enum Lost {
    /// Requested stop (driver shutdown, idle reaping).
    Shutdown,
    /// The agent died or the transport broke.
    Crashed(String),
}

/// A launch/initialize failure, clonable so every waiter gets it.
#[derive(Debug, Clone)]
pub(crate) enum ConnectError {
    Launch { program: String, message: String },
    Protocol(String),
    Refused(String),
    Timeout(&'static str),
    Closed,
}

impl From<&ConnectError> for HarnessError {
    fn from(err: &ConnectError) -> Self {
        match err {
            ConnectError::Launch { program, message } => Self::Launch {
                program: program.clone(),
                message: message.clone(),
            },
            ConnectError::Protocol(msg) => Self::Protocol(msg.clone()),
            ConnectError::Refused(msg) => Self::AgentRefused(msg.clone()),
            ConnectError::Timeout(what) => Self::Timeout(what),
            ConnectError::Closed => Self::Closed,
        }
    }
}

/// An initialized connection.
pub(crate) struct Up {
    pub(crate) cx: Cx,
    pub(crate) caps: AgentCaps,
}

#[derive(Clone)]
enum ConnState {
    Starting,
    Ready(Arc<Up>),
    Failed(ConnectError),
}

/// Everything needed to start a connection.
pub(crate) struct ConnParams {
    pub(crate) id: u64,
    pub(crate) key: PoolKey,
    pub(crate) agent: Arc<AcpAgentConfig>,
    #[cfg(windows)]
    pub(crate) launch_command: Option<crate::agents::VerifiedLaunch>,
    /// Final canonicalized environment edits (`None` = remove), already merged
    /// with `agent.env`.
    pub(crate) env: CanonicalEnvEdits,
    /// Daemon variables the process inherits (the base of its environment).
    pub(crate) inherited: InheritedEnv,
    pub(crate) supervisor: Supervisor,
    pub(crate) ladder: ShutdownLadder,
    pub(crate) init_timeout: Duration,
    /// How long a session's full inbox may block the dispatch loop.
    pub(crate) stall_timeout: Duration,
    /// Called once when the connection is dead (pool removes it).
    pub(crate) on_dead: OnDead,
}

/// One agent process plus its client connection.
pub(crate) struct Connection {
    pub(crate) id: u64,
    pub(crate) cleanup_runtime: Option<tokio::runtime::Handle>,
    pub(crate) key: PoolKey,
    pub(crate) removal_generation: usize,
    pub(crate) agent: Arc<AcpAgentConfig>,
    pid: u32,
    pub(crate) router: Arc<Router>,
    pub(crate) prompts: Arc<ProcessPrompts>,
    pub(crate) publications: Option<Arc<Publications>>,
    pub(crate) permission_claims: Arc<WireClaims>,
    state: watch::Receiver<ConnState>,
    lost: watch::Sender<Option<Lost>>,
    stop: watch::Sender<bool>,
    done: watch::Receiver<bool>,
    dead: AtomicBool,
    approval_gate: parking_lot::Mutex<()>,
    seal: watch::Sender<Option<Instant>>,
    watchdog_drain: OnceLock<Instant>,
    pub(crate) pool_cutoff: OnceLock<Arc<parking_lot::Mutex<Option<Instant>>>>,
    #[cfg(test)]
    shutdown_cutoff_without_bridge: parking_lot::Mutex<Option<Instant>>,
    sessions: AtomicU32,
    epoch: AtomicU64,
    /// The lowest mode any session on this process has run in; never rises.
    /// Changed only under the pool lock (`pool::Slot::lower_floor`).
    floor: parking_lot::Mutex<PermissionMode>,
    /// The floor fell below the key's mode: no new sessions, and stopped once
    /// the last one leaves.
    draining: AtomicBool,
    fresh_excluded: AtomicBool,
    retiring: tokio::sync::Notify,
    /// Model and effort requests of guarded sessions on this process that
    /// the agent has not answered yet (see [`SettingsFence`]).
    pub(crate) settings_fence: Arc<SettingsFence>,
}

/// Model and effort requests of guarded sessions that the agent has not
/// answered, by session id. A request holds its session's fence until the
/// agent answers or the process exits (the request then fails), whichever
/// instance of the session asks: a reopen on the same process sees it too.
#[derive(Default)]
pub(crate) struct SettingsFence {
    work: parking_lot::Mutex<SettingsWork>,
    answered: tokio::sync::Notify,
    process_exited: AtomicBool,
}

#[derive(Default)]
struct SettingsWork {
    open: std::collections::HashMap<String, usize>,
    unknown: std::collections::HashSet<String>,
    transport_closed: bool,
}

impl SettingsFence {
    pub(crate) fn enter(&self, session: &str) {
        let mut work = self.work.lock();
        *work.open.entry(session.to_owned()).or_default() += 1;
        if work.transport_closed {
            work.unknown.insert(session.to_owned());
        }
    }

    pub(crate) fn leave(&self, session: &str) {
        {
            let mut work = self.work.lock();
            let open = &mut work.open;
            if let Some(count) = open.get_mut(session) {
                *count -= 1;
                if *count == 0 {
                    open.remove(session);
                }
            }
        }
        self.answered.notify_waiters();
    }

    pub(crate) fn unanswered(&self, session: &str) -> bool {
        self.work.lock().open.contains_key(session)
    }

    pub(crate) fn transport_closed(&self) {
        let mut work = self.work.lock();
        let SettingsWork {
            open,
            unknown,
            transport_closed,
        } = &mut *work;
        *transport_closed = true;
        unknown.extend(open.keys().cloned());
    }

    pub(crate) fn unsettled(&self, session: &str) -> bool {
        let work = self.work.lock();
        !self.process_exited.load(Ordering::Acquire)
            && (work.open.contains_key(session) || work.unknown.contains(session))
    }

    pub(crate) async fn wait_for_proof(&self, session: &str) {
        loop {
            let answered = self.answered.notified();
            tokio::pin!(answered);
            answered.as_mut().enable();
            if !self.unsettled(session) {
                return;
            }
            answered.await;
        }
    }

    fn confirm_exit(&self) {
        self.process_exited.store(true, Ordering::Release);
        self.answered.notify_waiters();
    }

    /// Waits until `session` has no unanswered request.
    pub(crate) async fn settled(&self, session: &str) {
        loop {
            let answered = self.answered.notified();
            tokio::pin!(answered);
            answered.as_mut().enable();
            if !self.unanswered(session) {
                return;
            }
            answered.await;
        }
    }

    pub(crate) async fn drain(&self) {
        loop {
            let answered = self.answered.notified();
            tokio::pin!(answered);
            answered.as_mut().enable();
            if self.work.lock().open.is_empty() {
                return;
            }
            answered.await;
        }
    }
}

/// One guarded request's place in its process's [`SettingsFence`]: it leaves
/// the fence when dropped, so a reply that is applied, or a message that is
/// lost with a closed inbox, never leaves it shut.
pub(crate) struct FenceTicket {
    conn: Arc<Connection>,
    session: String,
}

impl FenceTicket {
    pub(crate) fn enter(conn: &Arc<Connection>, session: &str) -> Self {
        conn.settings_fence.enter(session);
        Self {
            conn: Arc::clone(conn),
            session: session.to_owned(),
        }
    }
}

impl Drop for FenceTicket {
    fn drop(&mut self) {
        self.conn.settings_fence.leave(&self.session);
    }
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("id", &self.id)
            .field("agent", &self.agent.id)
            .field("sessions", &self.sessions.load(Ordering::Relaxed))
            .field("dead", &self.dead.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Connection {
    #[cfg(test)]
    pub(crate) fn in_memory(stall_timeout: Duration) -> Arc<Self> {
        Self::in_memory_with_config(
            stall_timeout,
            AcpAgentConfig::new("synthetic-agent", "unused"),
        )
    }

    #[cfg(test)]
    pub(crate) fn in_memory_pooled(stall_timeout: Duration) -> Arc<Self> {
        Self::in_memory_with_config(
            stall_timeout,
            AcpAgentConfig::new("synthetic-agent", "unused")
                .max_sessions_per_process(2)
                .with_test_request_window(1, 1024),
        )
    }

    #[cfg(test)]
    pub(crate) fn in_memory_with_config(
        stall_timeout: Duration,
        agent: AcpAgentConfig,
    ) -> Arc<Self> {
        let slots = agent.effective_sessions_per_process() as usize;
        let track_permission_owners = agent.id == ANTIGRAVITY_ID;
        let agent = Arc::new(agent);
        let mode = PermissionMode::Ask;
        let permission_claims = Arc::new(WireClaims::for_slots(slots));
        Arc::new(Self {
            id: 0,
            cleanup_runtime: None,
            key: PoolKey::new(&agent, mode, &[], &InheritedEnv::Vars(Vec::new())),
            removal_generation: 0,
            agent,
            pid: 0,
            router: Arc::new(
                Router::with_claims(stall_timeout, Arc::clone(&permission_claims))
                    .track_permission_owners(track_permission_owners),
            ),
            prompts: ProcessPrompts::new(false),
            publications: None,
            permission_claims,
            state: watch::channel(ConnState::Starting).1,
            lost: watch::channel(None).0,
            stop: watch::channel(false).0,
            done: watch::channel(false).1,
            dead: AtomicBool::new(false),
            approval_gate: parking_lot::Mutex::new(()),
            seal: watch::channel(None).0,
            watchdog_drain: OnceLock::new(),
            pool_cutoff: OnceLock::new(),
            shutdown_cutoff_without_bridge: parking_lot::Mutex::default(),
            sessions: AtomicU32::new(0),
            epoch: AtomicU64::new(0),
            floor: parking_lot::Mutex::new(mode),
            draining: AtomicBool::new(false),
            fresh_excluded: AtomicBool::new(false),
            retiring: tokio::sync::Notify::new(),
            settings_fence: Arc::default(),
        })
    }

    /// The OS pid of the pooled ACP adapter process.
    pub(crate) fn pid(&self) -> u32 {
        self.pid
    }

    /// Spawns the agent process and the task that serves its connection.
    pub(crate) fn spawn(
        params: ConnParams,
        gateway_env: &GatewayEnvBinding,
        credential: Option<&SessionCredential>,
    ) -> Result<Arc<Self>, HarnessError> {
        let ConnParams {
            id,
            key,
            agent,
            #[cfg(windows)]
            launch_command,
            mut env,
            inherited,
            supervisor,
            ladder,
            init_timeout,
            stall_timeout,
            on_dead,
        } = params;

        env.remove(SESSION_ID_ENV.into());
        env.remove(SESSION_CREDENTIAL_ENV.into());
        let secret = credential.map(|credential| {
            let value = credential.to_env_value();
            env.set(SESSION_ID_ENV.into(), credential.session().to_string());
            env.set(SESSION_CREDENTIAL_ENV.into(), value.clone());
            Secret::new(value)
        });
        #[cfg(windows)]
        let launch = match launch_command {
            Some(launch) => launch,
            None => agent.launch_command()?,
        };
        #[cfg(windows)]
        let spec = spawn_spec_canonical(&agent, &launch.path, &inherited, &env);
        #[cfg(not(windows))]
        let spec = spawn_spec_canonical(&agent, agent.launch_command()?, &inherited, &env);
        let spec = if key.routed {
            spec.stderr(fleet_proc::StdioMode::Null)
        } else if secret.is_some() {
            spec.capture_only_stderr()
        } else {
            spec
        };
        let canonical_edits = env.to_edits();
        let mut child = gateway_env
            .spawn_session(&supervisor, spec, &[], &canonical_edits)
            .map_err(|e| {
                let program = agent.command.display().to_string();
                let message = e.to_string();
                #[cfg(windows)]
                let (program, message) = {
                    let redact = |text: String| {
                        let text = agent_message(&text);
                        let masked = if launch.home_forms.is_empty() {
                            text.to_owned()
                        } else {
                            let via_home =
                                crate::plugin_dir::hide_home_forms(text, &launch.home_forms);
                            fleet_core::private_paths::hide_with(
                                &via_home,
                                &launch.home_forms,
                                None,
                            )
                        };
                        fleet_core::private_paths::hide(&masked)
                    };
                    (redact(program), redact(message))
                };
                HarnessError::Launch { program, message }
            })?;
        #[cfg(windows)]
        drop(launch);
        let (stdin, stdout) = (child.take_stdin(), child.take_stdout());
        let pid = child.pid();

        let permission_claims = Arc::new(WireClaims::for_slots(
            agent.effective_sessions_per_process() as usize,
        ));
        let router = Arc::new(
            Router::with_claims(stall_timeout, Arc::clone(&permission_claims))
                .track_permission_owners(agent.id == ANTIGRAVITY_ID),
        );
        let (state_tx, state_rx) = watch::channel(ConnState::Starting);
        let (lost_tx, _) = watch::channel(None);
        let (stop_tx, stop_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);
        let conn = Arc::new(Self {
            id,
            cleanup_runtime: credential.map(|_| tokio::runtime::Handle::current()),
            key: key.clone(),
            removal_generation: child.removal_generation(),
            agent: Arc::clone(&agent),
            pid,
            router: Arc::clone(&router),
            prompts: ProcessPrompts::new(agent.steer_by_prompt || agent.compact_by_command),
            publications: Some(Arc::new(Publications::with_credential(secret))),
            permission_claims,
            state: state_rx,
            lost: lost_tx,
            stop: stop_tx,
            done: done_rx,
            dead: AtomicBool::new(false),
            approval_gate: parking_lot::Mutex::new(()),
            seal: watch::channel(None).0,
            watchdog_drain: OnceLock::new(),
            pool_cutoff: OnceLock::new(),
            #[cfg(test)]
            shutdown_cutoff_without_bridge: parking_lot::Mutex::default(),
            sessions: AtomicU32::new(0),
            epoch: AtomicU64::new(0),
            floor: parking_lot::Mutex::new(key.mode()),
            draining: AtomicBool::new(false),
            fresh_excluded: AtomicBool::new(false),
            retiring: tokio::sync::Notify::new(),
            settings_fence: Arc::default(),
        });

        let task = Task {
            conn: Arc::clone(&conn),
            state: state_tx,
            stop: stop_rx,
            done: done_tx,
            ladder,
            init_timeout,
            drain_timeout: if credential.is_some() {
                stall_timeout.min(EXIT_DRAIN)
            } else {
                stall_timeout
            },
            on_dead,
        };
        tokio::spawn(task.run(child, stdin, stdout));
        Ok(conn)
    }

    /// Whether the connection has ended (or is ending). Dead connections
    /// accept no new sessions.
    pub(crate) fn is_dead(&self) -> bool {
        self.dead.load(Ordering::Acquire)
    }

    pub(crate) async fn wait_history_process_exit(&self) -> bool {
        if self.is_dead() {
            let mut done = self.done.clone();
            let _ = done.wait_for(|done| *done).await;
        }
        self.settings_fence.process_exited.load(Ordering::Acquire)
    }

    pub(crate) fn while_alive<R>(&self, commit: impl FnOnce() -> R) -> Option<R> {
        let _gate = self.approval_gate.lock();
        (!self.is_dead()).then(commit)
    }

    fn poll_shutdown<T>(
        &self,
        poll: impl FnOnce() -> Poll<T>,
        ended: impl FnOnce(&T) -> bool,
    ) -> Poll<T> {
        let _gate = self.approval_gate.lock();
        let result = poll();
        if let Poll::Ready(value) = &result
            && ended(value)
        {
            self.seal_locked();
        }
        result
    }

    pub(crate) fn watch_agent_output(
        self: Arc<Self>,
        mut incoming: impl futures::Stream<Item = io::Result<String>> + Unpin,
    ) -> impl futures::Stream<Item = io::Result<String>> {
        futures::stream::poll_fn(move |cx| {
            self.poll_shutdown(
                || incoming.poll_next_unpin(cx),
                |line| line.as_ref().is_none_or(Result::is_err),
            )
        })
    }

    async fn watch_agent_exit(&self, exit: impl Future) {
        tokio::pin!(exit);
        std::future::poll_fn(|cx| self.poll_shutdown(|| exit.as_mut().poll(cx), |_| true)).await;
    }

    /// Waits for `initialize` and returns the connected handle.
    pub(crate) async fn wait_ready(&self) -> Result<Arc<Up>, HarnessError> {
        let mut rx = self.state.clone();
        let state = rx
            .wait_for(|s| !matches!(s, ConnState::Starting))
            .await
            .map_err(|_| HarnessError::Closed)?
            .clone();
        match state {
            ConnState::Ready(up) => Ok(up),
            ConnState::Failed(err) => Err((&err).into()),
            ConnState::Starting => Err(HarnessError::Closed),
        }
    }

    /// Capabilities, if the connection has finished initializing.
    pub(crate) fn caps_now(&self) -> Option<AgentCaps> {
        match &*self.state.borrow() {
            ConnState::Ready(up) => Some(up.caps.clone()),
            _ => None,
        }
    }

    /// Subscribes to the loss notification (sees an earlier loss immediately).
    pub(crate) fn subscribe_lost(&self) -> watch::Receiver<Option<Lost>> {
        self.lost.subscribe()
    }

    /// The lowest mode any session on this process has run in.
    pub(crate) fn floor(&self) -> PermissionMode {
        *self.floor.lock()
    }

    /// Whether the process is retiring and takes no new sessions.
    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire) || self.permission_claims.placement_retired()
    }

    pub(crate) fn retire(&self) -> bool {
        if self.draining.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.retiring.notify_waiters();
        true
    }

    pub(crate) async fn wait_retiring(&self) {
        let retired = self.retiring.notified();
        tokio::pin!(retired);
        retired.as_mut().enable();
        if !self.is_draining() {
            tokio::select! {
                () = retired => {},
                () = self.permission_claims.wait_placement_retired() => {},
            }
        }
    }

    /// Lowers the floor to `mode` if that is lower; returns whether the
    /// process just started draining. Callers hold the pool lock.
    pub(crate) fn lower_floor(&self, mode: PermissionMode) -> bool {
        let mut floor = self.floor.lock();
        if mode.within(*floor) {
            *floor = mode;
        }
        *floor != self.key.mode() && self.retire()
    }

    /// Reserves a session slot if the connection is alive, not draining and
    /// below `max`.
    pub(crate) fn try_reserve(&self, max: u32, native: Option<&str>) -> bool {
        if self.is_dead()
            || self.is_draining()
            || (native.is_none() && self.fresh_excluded.load(Ordering::Acquire))
        {
            return false;
        }
        let reserved = self.permission_claims.with_placement(native, || {
            self.sessions
                .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    (count < max).then_some(count + 1)
                })
                .is_ok()
        });
        if reserved {
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
        reserved
    }

    pub(crate) fn exclude_fresh_placement(&self) {
        self.fresh_excluded.store(true, Ordering::Release);
    }

    /// Reserves a slot unconditionally (a fresh connection's first session).
    pub(crate) fn reserve_unchecked(&self) {
        self.sessions.fetch_add(1, Ordering::AcqRel);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// Releases a slot. Returns the idle epoch when the connection just
    /// became empty.
    pub(crate) fn release(&self) -> Option<u64> {
        let prev = self.sessions.fetch_sub(1, Ordering::AcqRel);
        let epoch = self.epoch.fetch_add(1, Ordering::AcqRel) + 1;
        (prev == 1).then_some(epoch)
    }

    /// Whether the connection is empty and unchanged since `epoch`.
    pub(crate) fn idle_since(&self, epoch: u64) -> bool {
        self.is_empty() && self.epoch.load(Ordering::Acquire) == epoch
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.sessions.load(Ordering::Acquire) == 0
    }

    /// Marks the connection unusable for new sessions.
    pub(crate) fn mark_dead(&self) {
        let _gate = self.approval_gate.lock();
        self.seal_locked();
    }

    pub(crate) fn set_shutdown_cutoff(&self, cutoff: Instant) {
        #[cfg(test)]
        if self.publications.is_none() {
            let mut current = self.shutdown_cutoff_without_bridge.lock();
            *current = Some(current.map_or(cutoff, |old| old.min(cutoff)));
            return;
        }
        if let Some(publications) = &self.publications {
            publications.set_shutdown_cutoff(cutoff);
        }
    }

    fn shutdown_cutoff(&self) -> Option<Instant> {
        let local = self.local_shutdown_cutoff();
        let pool = self.pool_cutoff.get().and_then(|cutoff| *cutoff.lock());
        local.into_iter().chain(pool).min()
    }

    fn local_shutdown_cutoff(&self) -> Option<Instant> {
        #[cfg(test)]
        if self.publications.is_none() {
            return *self.shutdown_cutoff_without_bridge.lock();
        }
        self.publications
            .as_deref()
            .and_then(Publications::shutdown_cutoff)
    }

    pub(crate) fn control_deadline(&self, deadline: Instant) -> Instant {
        self.shutdown_cutoff()
            .map_or(deadline, |cutoff| deadline.min(cutoff))
    }

    pub(crate) fn limit_watchdog_drain(&self, deadline: Instant) {
        if self.sessions.load(Ordering::Acquire) == 1 && self.is_draining() {
            let _ = self.watchdog_drain.set(deadline);
        }
    }

    pub(crate) fn drain_deadline(&self, deadline: Instant) -> Instant {
        self.watchdog_drain.get().map_or(deadline, |&limit| {
            self.control_deadline(deadline.min(limit))
        })
    }

    pub(crate) fn controls_open(&self) -> bool {
        !self.is_dead()
            && self
                .shutdown_cutoff()
                .is_none_or(|cutoff| Instant::now() < cutoff)
    }

    fn seal_locked(&self) {
        if !self.dead.swap(true, Ordering::AcqRel) {
            let started = Instant::now();
            self.permission_claims.seal();
            self.seal.send_replace(Some(started));
        }
    }

    async fn shutdown_started(&self) -> Instant {
        tokio::select! {
            biased;
            started = self.permission_claims.overload_started() => started,
            started = self.connection_sealed() => started,
        }
    }

    async fn connection_sealed(&self) -> Instant {
        let mut seal = self.seal.subscribe();
        loop {
            if let Some(start) = *seal.borrow_and_update() {
                return start;
            }
            if seal.changed().await.is_err() {
                return Instant::now();
            }
        }
    }

    fn record_loss(&self, lost: Lost) {
        self.mark_dead();
        self.router.clear(|| {
            self.lost.send_if_modified(|current| {
                if current.is_some() {
                    return false;
                }
                *current = Some(lost);
                true
            });
        });
    }

    #[cfg(test)]
    pub(crate) fn lose_in_memory(&self, lost: Lost) {
        self.record_loss(lost);
    }

    pub(crate) fn retire_provisional(&self) {
        self.record_loss(Lost::Crashed(
            "ACP provisional session ingress was interrupted".into(),
        ));
        let _ = self.stop.send(true);
    }

    /// Stops the connection and waits for the bounded child shutdown attempt.
    pub(crate) async fn stop(&self) {
        {
            let _gate = self.approval_gate.lock();
            self.permission_claims.seal_for_stop();
            self.seal_locked();
        }
        let _ = self.stop.send(true);
        let mut done = self.done.clone();
        let _ = done.wait_for(|d| *d).await;
    }
}

struct Task {
    conn: Arc<Connection>,
    state: watch::Sender<ConnState>,
    stop: watch::Receiver<bool>,
    done: watch::Sender<bool>,
    ladder: ShutdownLadder,
    init_timeout: Duration,
    drain_timeout: Duration,
    on_dead: OnDead,
}

struct SealOnDrop(Arc<Connection>);

impl Drop for SealOnDrop {
    fn drop(&mut self) {
        self.0.mark_dead();
    }
}

impl Task {
    async fn run(self, child: Child, stdin: Option<ChildStdin>, stdout: Option<ChildStdout>) {
        let result = match (stdin, stdout) {
            (Some(stdin), Some(stdout)) => self.serve(stdin, stdout, child.wait()).await,
            _ => Err(agent_client_protocol::Error::new(
                -32000,
                "child stdio was not piped",
            )),
        };
        self.finish(child, result.err()).await;
    }

    async fn serve(
        &self,
        stdin: impl AsyncWrite + Unpin + Send + 'static,
        stdout: impl AsyncRead + Unpin + Send + 'static,
        exit: impl Future + Send,
    ) -> Result<(), agent_client_protocol::Error> {
        let conn = Arc::clone(&self.conn);
        let router_u = Arc::clone(&conn.router);
        let router_overflow = Arc::clone(&conn.router);
        let router_replay = Arc::clone(&conn.router);
        let router_p = Arc::clone(&conn.router);
        let state = self.state.clone();
        let mut stop = self.stop.clone();
        let mut stop_init = self.stop.clone();
        let init_timeout = self.init_timeout;
        let agent_id = conn.agent.id.clone();
        let agent = Arc::clone(&conn.agent);
        let elicitation_form = agent.elicitation_form;
        let (incoming, outgoing) = stdio_streams(
            Arc::clone(&conn),
            stdin,
            stdout,
            #[cfg(feature = "live")]
            agent.live_session_methods.clone(),
        );
        let (transport, peer) = Channel::duplex();
        let claims = Arc::clone(&conn.permission_claims);
        let permission_claims = Arc::clone(&claims);
        let (ingress, mut forms) =
            FormIngress::channel(Arc::clone(&conn.router), Some(Arc::clone(&claims)));
        let work = &mut forms;
        let mut unreplyable = None;
        let retained = &mut unreplyable;
        let foreground = SealOnDrop(Arc::clone(&conn));
        let sdk = Client
            .v1()
            .name("fleet")
            .on_receive_notification(
                async move |n: RawSessionUpdate, _cx| {
                    router_u.route_update(&n.session_id, n.update).await;
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .on_receive_notification(
                async move |overflow: wire::RouteOverflow, _cx| {
                    router_overflow.overflowed_updates(&overflow.session, overflow.route);
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .on_receive_notification(
                async move |marker: wire::ReplayTruncated, _cx| {
                    router_replay
                        .route_replay_truncated(&marker.session, marker.route, marker.dropped)
                        .await;
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .on_receive_notification(
                async move |message: wire::PermissionDispatch, _cx| {
                    if let Some((request, reply)) =
                        message.dispatch_with_notice(&permission_claims, |request, route| {
                            router_p.report_interrupted_permission(request, route);
                        })
                    {
                        router_p
                            .route_permission(&request, PermissionResponder::Fleet(reply))
                            .await;
                    }
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .with_handler(ingress)
            .connect_with(transport, async move |cx: Cx| {
                let _foreground = foreground;
                let form_work = Router::run_forms(work, elicitation_form);
                tokio::pin!(form_work);
                let mut reject_connection = |fatal: Option<FatalForm>| {
                    if let Some(fatal) = fatal {
                        conn.record_loss(Lost::Crashed(format!(
                            "ACP agent `{agent_id}` connection closed: {}",
                            fatal.reason
                        )));
                        *retained = Some(fatal);
                    }
                };
                let init = tokio::select! {
                    init = initialize(&cx, init_timeout, elicitation_form, &conn) => init,
                    _ = stop_init.wait_for(|s| *s) => Err(ConnectError::Closed),
                    fatal = &mut form_work => {
                        reject_connection(fatal);
                        return Ok(());
                    }
                };
                match init.and_then(|caps| admit(&agent, caps, conn.key.routed)) {
                    Ok(caps) => {
                        if caps.steer && !agent.require_model {
                            conn.prompts.enable_reattach();
                        }
                        tracing::debug!(agent = %agent_id, caps = %shown_caps(&conn, &caps), "ACP agent initialized");
                        let _ = state.send(ConnState::Ready(Arc::new(Up {
                            cx: cx.clone(),
                            caps,
                        })));
                    }
                    Err(err) => {
                        let _ = state.send(ConnState::Failed(err));
                        return Ok(());
                    }
                }
                tokio::select! {
                    _ = stop.wait_for(|s| *s) => conn.record_loss(Lost::Shutdown),
                    () = cx.incoming_closed() => {}
                    () = conn.watch_agent_exit(exit) => {}
                    fatal = &mut form_work => reject_connection(fatal),
                }
                Ok(())
            });
        let drain = Box::pin(wire::drive(
            peer,
            claims,
            self.conn.publications.as_deref(),
            incoming,
            outgoing,
            sdk,
        ));
        let result = finish_sdk_connection(drain, &self.conn, self.drain_timeout).await;
        drop(unreplyable);

        result
    }

    /// Everything after the SDK connection ended.
    async fn finish(self, child: Child, transport_error: Option<agent_client_protocol::Error>) {
        let conn = &self.conn;
        conn.mark_dead();
        conn.settings_fence.transport_closed();
        let stop_requested = *self.stop.borrow();

        // Short bounded wait for the exit status (descendants can hold the
        // pipes open past the leader's exit).
        let exit = if stop_requested {
            None
        } else {
            tokio::time::timeout(EXIT_DRAIN, child.wait())
                .await
                .ok()
                .and_then(Result::ok)
                .map(fleet_proc::ExitKind::from_status)
        };
        record_process_exit(&conn.prompts, exit);
        if exit.is_some() {
            conn.settings_fence.confirm_exit();
        }

        let lost = if stop_requested {
            Lost::Shutdown
        } else {
            Lost::Crashed(crash_message(conn, exit, transport_error.as_ref(), &child))
        };

        // A connection that never finished initializing fails its waiters
        // with a launch error instead of a bare "closed".
        if matches!(*self.state.borrow(), ConnState::Starting) {
            let err = match &lost {
                Lost::Crashed(message) => ConnectError::Launch {
                    program: conn.agent.command.display().to_string(),
                    message: message.clone(),
                },
                Lost::Shutdown => ConnectError::Closed,
            };
            let _ = self.state.send(ConnState::Failed(err));
        }

        // Tell every session first, reap second: sessions must not wait for
        // the shutdown ladder to learn their process is gone.
        conn.record_loss(lost);
        let reaped = match child.shutdown(self.ladder).await {
            Ok(outcome) => {
                record_process_exit(&conn.prompts, Some(outcome.kind()));
                conn.settings_fence.confirm_exit();
                tracing::debug!(agent = %conn.agent.id, stage = ?outcome.stage, "ACP agent process reaped");
                true
            }
            Err(error) => {
                tracing::warn!(agent = %conn.agent.id, %error, "ACP agent shutdown failed");
                if let Ok(Ok(status)) = tokio::time::timeout(self.drain_timeout, child.wait()).await
                {
                    record_process_exit(&conn.prompts, Some(ExitKind::from_status(status)));
                    conn.settings_fence.confirm_exit();
                    true
                } else {
                    exit.is_some()
                }
            }
        };
        let late = child.reap_notification();
        drop(child);
        self.finish_reap(reaped, late).await;
    }

    async fn finish_reap(&self, reaped: bool, late: impl Future<Output = Option<ExitKind>>) {
        if reaped {
            (self.on_dead)(&self.conn.key, self.conn.id);
        }
        let _ = self.done.send(true);
        if !reaped && let Some(kind) = late.await {
            record_process_exit(&self.conn.prompts, Some(kind));
            self.conn.settings_fence.confirm_exit();
            (self.on_dead)(&self.conn.key, self.conn.id);
        }
    }
}

async fn finish_sdk_connection(
    sdk: impl Future<Output = Result<(), agent_client_protocol::Error>>,
    conn: &Connection,
    timeout: Duration,
) -> Result<(), agent_client_protocol::Error> {
    tokio::pin!(sdk);
    tokio::select! {
        biased;
        result = &mut sdk => result,
        started = conn.shutdown_started() => {
            let deadline = conn.drain_deadline(started + timeout);
            tokio::time::timeout_at(deadline, &mut sdk)
                .await
                .map_err(|_| agent_client_protocol::Error::new(-32000, "ACP shutdown drain timed out"))?
        }
    }
}

fn record_process_exit(prompts: &ProcessPrompts, exit: Option<ExitKind>) {
    if exit.is_some() {
        prompts.exited();
    }
}

fn shown_caps(conn: &Connection, caps: &AgentCaps) -> String {
    let mut shown = format!("{:?}", (!conn.key.routed).then_some(caps));
    if let Some(publications) = &conn.publications {
        publications.redact(&mut shown);
    }
    shown
}

fn crash_message(
    conn: &Connection,
    exit: Option<ExitKind>,
    error: Option<&agent_client_protocol::Error>,
    child: &Child,
) -> String {
    let mut msg = format!("ACP agent `{}` ", conn.agent.id);
    match exit {
        Some(ExitKind::Success) => msg.push_str("exited (status 0)"),
        Some(ExitKind::Code(code)) => {
            let _ = write!(msg, "exited with code {code}");
        }
        Some(ExitKind::Signal(sig)) => {
            let _ = write!(msg, "was killed by signal {sig}");
        }
        Some(ExitKind::Unknown) => msg.push_str("exited (unknown status)"),
        None => msg.push_str("connection closed"),
    }
    if conn.key.routed {
        return fleet_core::private_paths::hide(&msg);
    }
    if let Some(error) = error {
        let _ = write!(msg, "; transport error: {}", agent_message(&error.message));
    }
    let mut tail = child.stderr_tail();
    let lost = child.stderr_dropped_bytes() > 0;
    if let Some(publications) = &conn.publications {
        publications.redact(&mut msg);
        publications.redact(&mut tail);
    }
    let (tail, cut) = fleet_core::session_credential::cut_tail(&tail, STDERR_IN_MESSAGE, lost);
    if cut || !tail.is_empty() {
        msg.push_str("; stderr: ");
        msg.push_str(if tail.is_empty() { "…" } else { tail });
    }
    // The exit text and the stderr tail reach failure events.
    fleet_core::private_paths::hide(&msg)
}

/// Longest `_meta` vendor key fleet keeps from an agent's `initialize`.
const MAX_META_KEY_BYTES: usize = 64;

pub(crate) fn routed_rpc_error(method: &str, code: i32) -> String {
    format!("{method} failed (code {code})")
}

/// Whether a request failed because the connection ended.
pub(crate) fn connection_closed(error: &agent_client_protocol::Error) -> bool {
    agent_client_protocol::is_connection_terminated(error)
        || agent_client_protocol::is_incoming_transport_closed(error)
}

/// Sends `initialize` (protocol v1, no fs, no terminal) and records what the
/// agent advertises.
async fn initialize(
    cx: &Cx,
    timeout: Duration,
    elicitation_form: bool,
    conn: &Connection,
) -> Result<AgentCaps, ConnectError> {
    let routed = conn.key.routed;
    let mut capabilities = ClientCapabilities::default();
    if elicitation_form {
        capabilities = capabilities
            .elicitation(ElicitationCapabilities::new().form(ElicitationFormCapabilities::new()));
    }
    let request = InitializeRequest::new(ProtocolVersion::V1)
        .client_capabilities(capabilities)
        .client_info(Implementation::new("fleet", env!("CARGO_PKG_VERSION")));
    let response = match tokio::time::timeout(timeout, cx.send_request(request).block_task()).await
    {
        Err(_) => return Err(ConnectError::Timeout("initialize")),
        Ok(Err(error)) if connection_closed(&error) => {
            let message = "ACP connection closed before the agent answered";
            return Err(ConnectError::Protocol(message.into()));
        }
        Ok(Err(error)) if routed => {
            return Err(ConnectError::Refused(routed_rpc_error(
                "initialize",
                error.code.into(),
            )));
        }
        Ok(Err(mut error)) => {
            if let Some(publications) = &conn.publications {
                publications.redact(&mut error.message);
            }
            return Err(ConnectError::Refused(format!(
                "initialize failed: {}",
                agent_message(&error.message)
            )));
        }
        Ok(Ok(response)) => response,
    };
    if response.protocol_version != ProtocolVersion::V1 {
        return Err(ConnectError::Protocol(format!(
            "agent speaks ACP version {} but fleet requires 1",
            response.protocol_version
        )));
    }
    let caps = &response.agent_capabilities;
    let mut advertised = AgentCaps {
        routed,
        load_session: caps.load_session,
        resume: caps.session_capabilities.resume.is_some(),
        close: caps.session_capabilities.close.is_some(),
        steer: caps
            .meta
            .as_ref()
            .and_then(|meta| meta.get("fleet"))
            .is_some_and(|fleet| fleet["steer"] == true),
        fork: caps.session_capabilities.fork.is_some(),
        list: caps.session_capabilities.list.is_some(),
        additional_directories: caps.session_capabilities.additional_directories.is_some(),
        mcp_http: caps.mcp_capabilities.http,
        mcp_sse: caps.mcp_capabilities.sse,
        image: caps.prompt_capabilities.image,
        audio: caps.prompt_capabilities.audio,
        embedded_context: caps.prompt_capabilities.embedded_context,
        auth_methods: response.auth_methods.iter().filter_map(auth_info).collect(),
        agent_name: response.agent_info.as_ref().map(|i| i.name.clone()),
        agent_version: response.agent_info.as_ref().map(|i| i.version.clone()),
        login_hint: None,
        // The key is copied into every session: a vendor name, not a blob.
        system_prompt_meta: caps.meta.iter().flatten().find_map(|(key, value)| {
            (key.len() <= MAX_META_KEY_BYTES
                && value.pointer("/systemPrompt/append") == Some(&serde_json::Value::Bool(true)))
            .then(|| key.clone())
        }),
    };
    if let Some(publications) = &conn.publications {
        for text in advertised
            .agent_name
            .iter_mut()
            .chain(&mut advertised.agent_version)
        {
            publications.redact(text);
        }
        for method in &mut advertised.auth_methods {
            publications.redact(&mut method.id);
            publications.redact(&mut method.name);
        }
    }
    Ok(advertised)
}

/// Applies the agent config to what the agent advertised: the version gate,
/// the forced HTTP MCP support and the sign-in hint.
fn admit(agent: &AcpAgentConfig, caps: AgentCaps, routed: bool) -> Result<AgentCaps, ConnectError> {
    if let Some((major, minor)) = agent.min_version {
        let found = caps.agent_version.as_deref().and_then(major_minor);
        if found.is_none_or(|v| v < (major, minor)) {
            let reported = caps.agent_version.as_deref().filter(|_| !routed);
            return Err(ConnectError::Launch {
                program: agent.command.display().to_string(),
                message: format!(
                    "agent version {} is not supported; fleet needs {major}.{minor} or later",
                    reported.unwrap_or("(not reported)")
                ),
            });
        }
    }
    let mut caps = caps;
    caps.mcp_http |= agent.force_mcp_http;
    caps.login_hint.clone_from(&agent.login_hint);
    Ok(caps)
}

/// `major.minor` of a version string such as `1.5.13`.
fn major_minor(version: &str) -> Option<(u64, u64)> {
    let mut parts = version.trim().trim_start_matches('v').split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts
        .next()?
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()?;
    Some((major, minor))
}

fn auth_info(method: &AuthMethod) -> Option<AuthMethodInfo> {
    match method {
        AuthMethod::Agent(m) => Some(AuthMethodInfo {
            id: m.id.to_string(),
            name: m.name.clone(),
        }),
        AuthMethod::Terminal(m) => Some(AuthMethodInfo {
            id: m.id.to_string(),
            name: m.name.clone(),
        }),
        _ => None,
    }
}

struct GuardedWriter<W> {
    conn: Arc<Connection>,
    inner: W,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for GuardedWriter<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let writer = self.get_mut();
        writer.conn.poll_shutdown(
            || Pin::new(&mut writer.inner).poll_write(cx, bytes),
            |result| result.is_err() || (!bytes.is_empty() && matches!(result, Ok(0))),
        )
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let writer = self.get_mut();
        writer.conn.poll_shutdown(
            || Pin::new(&mut writer.inner).poll_flush(cx),
            Result::is_err,
        )
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let writer = self.get_mut();
        writer.conn.poll_shutdown(
            || Pin::new(&mut writer.inner).poll_shutdown(cx),
            Result::is_err,
        )
    }
}

fn stdio_streams(
    conn: Arc<Connection>,
    stdin: impl AsyncWrite + Unpin + Send + 'static,
    stdout: impl AsyncRead + Unpin + Send + 'static,
    #[cfg(feature = "live")] methods: Option<Arc<parking_lot::Mutex<Vec<&'static str>>>>,
) -> (
    impl futures::Stream<Item = io::Result<String>> + Send + 'static,
    impl futures::Sink<String, Error = io::Error> + Send + 'static,
) {
    let incoming = Arc::clone(&conn).watch_agent_output(
        FramedRead::new(stdout, LinesCodec::new_with_max_length(MAX_LINE_BYTES))
            .map(|line| line.map_err(codec_error)),
    );
    let outgoing = futures::SinkExt::<String>::sink_map_err(
        FramedWrite::new(GuardedWriter { conn, inner: stdin }, LinesCodec::new()),
        codec_error,
    );
    #[cfg(feature = "live")]
    let outgoing = futures::SinkExt::with(outgoing, move |line: String| {
        if let Some(methods) = &methods
            && let Some(method) = session_open_method(&line)
        {
            methods.lock().push(method);
        }
        std::future::ready(Ok::<_, io::Error>(line))
    });
    (incoming, outgoing)
}

#[cfg(feature = "live")]
fn session_open_method(line: &str) -> Option<&'static str> {
    #[derive(serde::Deserialize)]
    struct Request<'line> {
        method: &'line str,
    }

    let request: Request<'_> = serde_json::from_str(line).ok()?;
    [
        "session/new",
        "session/list",
        "session/resume",
        "session/load",
    ]
    .into_iter()
    .find(|method| *method == request.method)
}

fn codec_error(error: LinesCodecError) -> io::Error {
    match error {
        LinesCodecError::Io(e) => e,
        LinesCodecError::MaxLineLengthExceeded => io::Error::new(
            io::ErrorKind::InvalidData,
            format!("agent sent a line longer than {MAX_LINE_BYTES} bytes"),
        ),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::guard::{PromptGuard, PromptKey};
    use crate::router::Inbound;
    use crate::session::send_tracked_prompt;
    use agent_client_protocol::v1::schema::{ContentBlock, SessionId};
    use fleet_core::model::NativeRef;
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadBuf};
    use tokio::sync::{mpsc, oneshot};

    #[test]
    fn shown_capabilities_hold_no_credential() {
        let key = "synthetic-key";
        let mut conn = Connection::in_memory(Duration::from_secs(1));
        let fixture = Arc::get_mut(&mut conn).unwrap();
        let credential = Some(Secret::new(key));
        fixture.publications = Some(Arc::new(Publications::with_credential(credential)));
        let mut caps = AgentCaps {
            system_prompt_meta: Some(key.into()),
            ..AgentCaps::default()
        };
        let shown = shown_caps(&conn, &caps);
        caps.system_prompt_meta = Some("[redacted]".into());
        assert_eq!(shown, format!("{:?}", Some(&caps)));
        Arc::get_mut(&mut conn).unwrap().key.routed = true;
        assert_eq!(shown_caps(&conn, &caps), "None");
    }

    #[derive(Clone, Copy, Debug)]
    enum AgentEnd {
        Eof,
        Exit,
        ReadError,
        WriteError,
    }

    struct AgentOutput {
        pipe: DuplexStream,
        conn: Arc<Connection>,
        fail_at_eof: bool,
    }

    impl AsyncRead for AgentOutput {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let before = buf.filled().len();
            let read = Pin::new(&mut self.pipe).poll_read(cx, buf);
            if matches!(read, Poll::Ready(Ok(()))) && before == buf.filled().len() {
                assert!(
                    self.conn.approval_gate.try_lock().is_none(),
                    "read termination must share the approval gate"
                );
                if self.fail_at_eof {
                    return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
                }
            }
            read
        }
    }

    struct AgentInput {
        pipe: DuplexStream,
        conn: Arc<Connection>,
        closed_at_drop: Option<oneshot::Sender<bool>>,
    }

    impl AsyncWrite for AgentInput {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            let written = Pin::new(&mut self.pipe).poll_write(cx, bytes);
            if matches!(written, Poll::Ready(Err(_))) {
                assert!(
                    self.conn.approval_gate.try_lock().is_none(),
                    "write termination must share the approval gate"
                );
            }
            written
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.pipe).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            assert!(
                self.conn.is_dead(),
                "the approval gate must close before SDK drain"
            );
            Pin::new(&mut self.pipe).poll_shutdown(cx)
        }
    }

    impl Drop for AgentInput {
        fn drop(&mut self) {
            if let Some(reply) = self.closed_at_drop.take() {
                let _ = reply.send(self.conn.is_dead());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn gate_sdk_eof_orders_with_allow_enqueue() {
        assert_shutdown_orders_with_allow(AgentEnd::Eof).await;
    }

    #[tokio::test(start_paused = true)]
    async fn gate_sdk_process_exit_orders_with_allow_enqueue() {
        assert_shutdown_orders_with_allow(AgentEnd::Exit).await;
    }

    #[tokio::test(start_paused = true)]
    async fn gate_sdk_transport_read_error_orders_with_allow_enqueue() {
        assert_shutdown_orders_with_allow(AgentEnd::ReadError).await;
    }

    #[tokio::test(start_paused = true)]
    async fn gate_sdk_transport_write_error_orders_with_allow_enqueue() {
        assert_shutdown_orders_with_allow(AgentEnd::WriteError).await;
    }

    async fn assert_shutdown_orders_with_allow(end: AgentEnd) {
        for allow_first in [false, true] {
            let budget = Duration::from_secs(1);
            let mut conn = Connection::in_memory(budget);
            let (state, state_rx) = watch::channel(ConnState::Starting);
            Arc::get_mut(&mut conn).unwrap().state = state_rx;
            let (_stop, stop) = watch::channel(false);
            let task = Task {
                conn: Arc::clone(&conn),
                state,
                stop,
                done: watch::channel(false).0,
                ladder: ShutdownLadder::default(),
                init_timeout: budget,
                drain_timeout: budget,
                on_dead: Arc::new(|_, _| {}),
            };
            let (to_agent, agent_in) = tokio::io::duplex(4096);
            let (from_agent, mut agent_out) = tokio::io::duplex(4096);
            let (close_tx, close_rx) = oneshot::channel();
            let (exit_tx, exit_rx) = oneshot::channel();
            let serve = Box::pin(task.serve(
                AgentInput {
                    pipe: to_agent,
                    conn: Arc::clone(&conn),
                    closed_at_drop: Some(close_tx),
                },
                AgentOutput {
                    pipe: from_agent,
                    conn: Arc::clone(&conn),
                    fail_at_eof: matches!(end, AgentEnd::ReadError),
                },
                async {
                    exit_rx.await.unwrap();
                    assert!(
                        conn.approval_gate.try_lock().is_none(),
                        "observing the process exit must share the approval gate"
                    );
                },
            ));
            let mut replies = Vec::new();
            let (result, ()) = tokio::time::timeout(budget, async {
                tokio::join!(serve, async {
                    let mut agent_in = BufReader::new(agent_in);
                    let mut line = String::new();
                    agent_in.read_line(&mut line).await.unwrap();
                    let request: Value = serde_json::from_str(&line).unwrap();
                    assert_eq!(request["method"], "initialize");
                    let reply = json!({"jsonrpc":"2.0", "id":request["id"], "result":{"protocolVersion":1}});
                    agent_out.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
                    let up = conn.wait_ready().await.unwrap();
                    if allow_first {
                        assert_eq!(conn.while_alive(|| replies.push("allow")), Some(()));
                    }
                    match end {
                        AgentEnd::Eof | AgentEnd::ReadError => agent_out.shutdown().await.unwrap(),
                        AgentEnd::Exit => exit_tx.send(()).unwrap(),
                        AgentEnd::WriteError => {
                            drop(agent_in);
                            up.cx.send_notification(agent_client_protocol::v1::schema::CancelNotification::new(SessionId::new("synthetic-session"))).unwrap();
                        }
                    }
                    assert!(close_rx.await.unwrap(), "{end:?}: the gate must close before transport teardown");
                    assert_eq!(conn.while_alive(|| replies.push("late allow")), None);
                })
            }).await.unwrap();
            assert_eq!(
                result.is_err(),
                matches!(end, AgentEnd::ReadError | AgentEnd::WriteError)
            );
            assert_eq!(replies.len(), usize::from(allow_first));
        }
    }

    fn in_memory_task(budget: Duration) -> (Arc<Connection>, Task) {
        task_for_connection(Connection::in_memory(budget), budget)
    }

    pub(crate) fn serve_in_memory(
        budget: Duration,
        output: DuplexStream,
        input: DuplexStream,
    ) -> (
        Arc<Connection>,
        impl Future<Output = Result<(), agent_client_protocol::Error>>,
    ) {
        serve_in_memory_on(Connection::in_memory(budget), budget, output, input)
    }

    pub(crate) fn serve_in_memory_on(
        conn: Arc<Connection>,
        budget: Duration,
        output: DuplexStream,
        input: DuplexStream,
    ) -> (
        Arc<Connection>,
        impl Future<Output = Result<(), agent_client_protocol::Error>>,
    ) {
        let (conn, task) = task_for_connection(conn, budget);
        (conn, async move {
            task.serve(output, input, std::future::pending::<()>())
                .await
        })
    }

    fn task_for_connection(mut conn: Arc<Connection>, budget: Duration) -> (Arc<Connection>, Task) {
        let (state, state_rx) = watch::channel(ConnState::Starting);
        let fixture = Arc::get_mut(&mut conn).unwrap();
        fixture.state = state_rx;
        fixture.publications = Some(Arc::default());
        let task = Task {
            conn: Arc::clone(&conn),
            state,
            stop: conn.stop.subscribe(),
            done: watch::channel(false).0,
            ladder: ShutdownLadder::default(),
            init_timeout: budget,
            drain_timeout: budget,
            on_dead: Arc::new(|_, _| {}),
        };
        (conn, task)
    }

    #[cfg(windows)]
    #[test]
    fn wait_stdin_line_helper() {
        if std::env::var_os("FLEET_ACP_WAIT_STDIN_LINE").is_none() {
            return;
        }
        let mut line = String::new();
        let _ = std::io::stdin().read_line(&mut line);
        std::process::exit(0);
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn late_supervisor_reap_releases_the_connection_permit() {
        use crate::pool::{Placement, Pool};

        let budget = Duration::from_secs(2);
        let (conn, mut task) = in_memory_task(budget);
        let pool = Pool::with_test_connection(Arc::clone(&conn));
        let native = "synthetic-session";
        conn.permission_claims
            .register_route(native.into(), 1)
            .unwrap();
        conn.permission_claims.release_route(native, 1);
        let (on_reap, mut reaped) = mpsc::channel(1);
        task.on_dead = Arc::new(move |key, id| on_reap.try_send((key.clone(), id)).unwrap());
        let mut done = task.done.subscribe();
        let supervisor = Supervisor::new();
        #[cfg(unix)]
        let spec = SpawnSpec::new("/bin/sh").args(["-c", "read -r line"]);
        #[cfg(windows)]
        let spec = SpawnSpec::new(std::env::current_exe().unwrap())
            .args(["--exact", "connection::tests::wait_stdin_line_helper"])
            .set_env("FLEET_ACP_WAIT_STDIN_LINE", "1");
        let mut child = supervisor.spawn(spec).unwrap();
        let mut input = child.take_stdin().unwrap();
        conn.mark_dead();
        tokio::time::timeout(budget, async {
            let completion = task.finish_reap(false, child.reap_notification());
            let observed = async {
                done.wait_for(|done| *done).await.unwrap();
                assert!(
                    reaped.try_recv().is_err(),
                    "permit released without reap proof"
                );
                let held = pool.acquire(Placement {
                    agent: &conn.agent,
                    routed: false,
                    mode: PermissionMode::Ask,
                    env: Vec::new(),
                    inherited: InheritedEnv::Vars(Vec::new()),
                    plugins: None,
                    native: Some(native),
                    deadline: Instant::now() + Duration::from_millis(25),
                    model_choice: None,
                }).await;
                assert!(matches!(held, Err(HarnessError::Unavailable(reason)) if reason.contains("reap is pending")));
                input.write_all(b"finish\n").await.unwrap();
                let (key, id) = reaped.recv().await.unwrap();
                assert_eq!((key, id), (conn.key.clone(), conn.id));
            };
            tokio::join!(completion, observed);
        })
        .await
        .expect("supervisor proof did not release the permit after the bounded pass");
    }

    #[tokio::test(start_paused = true)]
    async fn light_gate_close_precedes_a_queued_pattern_error() {
        use fleet_core::TurnId;
        use fleet_core::event::TurnInput;
        use fleet_harness::{CloseMode, HarnessEvent, HarnessSession};

        let budget = Duration::from_secs(2);
        let mut conn = Connection::in_memory(budget);
        Arc::get_mut(&mut Arc::get_mut(&mut conn).unwrap().agent)
            .unwrap()
            .elicitation_form = true;
        let (conn, task) = task_for_connection(conn, budget);
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(4096);
        let mut lines = BufReader::new(agent_in).lines();
        let serve = task.serve(to_agent, from_agent, std::future::pending::<()>());
        let peer = async {
            let mut next = async || -> Option<Value> {
                lines
                    .next_line()
                    .await
                    .unwrap()
                    .map(|line| serde_json::from_str(&line).unwrap())
            };
            let mut send = async |frame: Value| {
                agent_out
                    .write_all(format!("{frame}\n").as_bytes())
                    .await
                    .unwrap();
            };
            let init = next().await.unwrap();
            send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})).await;
            let up = conn.wait_ready().await.unwrap();
            let (session, mut events) = crate::session::attach_for_test(
                up.cx.clone(),
                Arc::clone(&conn),
                false,
                PermissionMode::Ask,
            );
            session
                .start_turn(TurnId::new(), TurnInput::text("synthetic prompt"))
                .await
                .unwrap();
            assert_eq!(next().await.unwrap()["method"], "session/prompt");

            for (id, field) in [
                (70, json!({"type":"string","pattern":"["})),
                (71, json!({"type":"string","format":"hostname"})),
            ] {
                send(json!({"jsonrpc":"2.0","id":id,"method":"elicitation/create","params":{
                    "sessionId":"synthetic-session", "mode":"form", "message":"Synthetic question",
                    "requestedSchema":{"type":"object","properties":{"text":field}}
                }})).await;
            }
            let barrier = next().await.unwrap();
            assert_eq!(barrier["id"], 71);
            assert_eq!(barrier["error"]["code"], -32602);
            session.close(CloseMode::Park).await.unwrap();
            while !matches!(
                events.recv().await.unwrap(),
                HarnessEvent::UnconfirmedExit { error: None }
            ) {}
            let reply = next().await.unwrap();
            assert_eq!(reply["id"], 70);
            assert_eq!(reply["result"]["action"], "cancel");
            assert_eq!(next().await.unwrap()["method"], "session/cancel");
            assert!(!conn.is_dead(), "park leaves the pooled process available");
            agent_out.shutdown().await.unwrap();
            assert!(next().await.is_none());
        };
        let (result, ()) = tokio::time::timeout(budget * 2, async { tokio::join!(serve, peer) })
            .await
            .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn writer_publishes_reply_cancel_close_then_waits_for_peer_eof() {
        check_native_close_order(None, false, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_route_reserves_native_id_through_ordered_close() {
        check_native_close_order(Some(false), false, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn overflowing_route_reserves_native_id_through_ordered_close() {
        check_native_close_order(Some(true), false, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_publication_timeout_releases_the_route_but_keeps_the_stream_seal() {
        check_native_close_order(None, true, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn closing_route_refuses_forms_until_native_close_settles() {
        check_native_close_order(None, false, true).await;
    }

    async fn check_native_close_order(
        overflow: Option<bool>,
        cancel_timeout: bool,
        check_seal: bool,
    ) {
        use fleet_core::TurnId;
        use fleet_core::event::{EventKind, TurnInput};
        use fleet_harness::{CloseMode, HarnessEvent, HarnessSession};

        let budget = Duration::from_secs(2);
        let (conn, task) = in_memory_task(budget);
        let bridge = conn.publications.as_ref().unwrap();
        let (cancel_started, cancel_waiting) = oneshot::channel();
        let (release_cancel, cancel_release) = oneshot::channel();
        *bridge.cancel_gate.lock() = Some((cancel_started, cancel_release));
        let (close_started, close_waiting) = oneshot::channel();
        *bridge.close_started.lock() = Some(close_started);
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(4096);
        let (wire_done, mut drained) = oneshot::channel();
        let mut lines = BufReader::new(agent_in).lines();
        let agent = async {
            let mut read = async || -> Value {
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap()
            };
            let mut send = async |frame: Value| {
                agent_out
                    .write_all(format!("{frame}\n").as_bytes())
                    .await
                    .unwrap();
            };
            let init = read().await;
            send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})).await;
            let up = conn.wait_ready().await.unwrap();
            let (session, mut events) = crate::session::attach_for_test(
                up.cx.clone(),
                Arc::clone(&conn),
                true,
                PermissionMode::Ask,
            );
            session
                .start_turn(TurnId::new(), TurnInput::text("synthetic prompt"))
                .await
                .unwrap();
            let prompt = read().await;
            assert_eq!(prompt["method"], "session/prompt");
            send(json!({"jsonrpc":"2.0","id":"synthetic-check","method":"session/request_permission","params":{
                "sessionId":"synthetic-session", "toolCall":{"toolCallId":"synthetic-tool","title":"Read"},
                "options":[{"optionId":"synthetic-allow","name":"Allow","kind":"allow_once"}]
            }})).await;
            loop {
                if matches!(
                    events.recv().await.unwrap(),
                    HarnessEvent::Event(EventKind::ApprovalRequested { .. })
                ) {
                    break;
                }
            }
            match overflow {
                Some(overflow) => session.stall_route_for_test(overflow).await,
                None => {
                    session.close(CloseMode::Stop).await.unwrap();
                }
            }
            cancel_waiting.await.unwrap();
            let mut close_waiting = std::pin::pin!(close_waiting);
            let mut was_exited = false;
            loop {
                tokio::select! {
                    started = &mut close_waiting => { started.unwrap(); break; }
                    event = events.recv() => {
                        was_exited |= matches!(event.unwrap(), HarnessEvent::Exited { .. });
                    }
                }
            }
            assert!(
                !bridge.close_submitted.load(Ordering::Acquire),
                "native close submitted before cancel publication"
            );
            let (replacement, _replacement_inbox) = mpsc::channel(1);
            let register = || {
                conn.router.register(
                    "synthetic-session",
                    replacement.clone(),
                    Arc::new(|| {}),
                    Arc::new(|| {}),
                )
            };
            assert!(
                register().is_err(),
                "cancel publication still holds the route"
            );
            assert!(conn.permission_claims.attached("synthetic-session"));
            if cancel_timeout {
                loop {
                    if matches!(
                        events.recv().await.unwrap(),
                        HarnessEvent::UnconfirmedExit { .. }
                    ) {
                        break;
                    }
                }
                assert!(!bridge.close_submitted.load(Ordering::Acquire));
                assert!(
                    register().is_err(),
                    "the old stream cannot register the same native ID again"
                );
                assert!(!conn.permission_claims.attached("synthetic-session"));
                release_cancel.send(()).unwrap();
                agent_out.shutdown().await.unwrap();
                return;
            }
            release_cancel.send(()).unwrap();
            let wire = async {
                let reply = tokio::time::timeout(budget, read())
                    .await
                    .expect("permission reply was not written");
                assert_eq!(reply["id"], "synthetic-check");
                assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
                let cancel = tokio::time::timeout(budget, read())
                    .await
                    .expect("cancel was not written");
                assert_eq!(cancel["method"], "session/cancel");
                assert_eq!(cancel["params"], json!({"sessionId":"synthetic-session"}));
                let close = tokio::time::timeout(budget, read())
                    .await
                    .expect("native close was not written");
                assert_eq!(close["method"], "session/close");
                assert!(register().is_err(), "the native close is still outstanding");
                assert!(conn.permission_claims.attached("synthetic-session"));
                if check_seal {
                    let (peer, mut peer_inbox) = mpsc::channel(1);
                    let _peer = conn
                        .router
                        .register("synthetic-peer", peer, Arc::new(|| {}), Arc::new(|| {}))
                        .unwrap();
                    send(json!({"jsonrpc":"2.0","id":"synthetic-late-form","method":"elicitation/create","params":{
                        "sessionId":"synthetic-session", "mode":"form", "message":"Synthetic question",
                        "requestedSchema":{"type":"object","properties":{}}
                    }})).await;
                    let reply = read().await;
                    assert_eq!(reply["id"], "synthetic-late-form");
                    assert_eq!(
                        reply["error"]["code"],
                        json!(agent_client_protocol::ErrorCode::REQUEST_CANCELLED)
                    );
                    send(json!({"jsonrpc":"2.0","method":"session/update","params":{
                        "sessionId":"synthetic-peer", "update":{"healthy":true}
                    }}))
                    .await;
                    assert!(
                        matches!(peer_inbox.recv().await, Some(Inbound::Update(update)) if update["healthy"] == true)
                    );
                }
                send(json!({"jsonrpc":"2.0","id":close["id"],"result":{}})).await;
                send(
                    json!({"jsonrpc":"2.0","id":prompt["id"],"result":{"stopReason":"cancelled"}}),
                )
                .await;
            };
            if overflow.is_none() {
                let exited = async {
                    while !was_exited {
                        was_exited =
                            matches!(events.recv().await.unwrap(), HarnessEvent::Exited { .. });
                    }
                };
                tokio::join!(wire, exited);
                assert!(!conn.permission_claims.attached("synthetic-session"));
                assert!(register().is_err(), "the bound ID remains unavailable");
                conn.stop().await;
                assert!(lines.next_line().await.unwrap().is_none());
                assert!(
                    tokio::time::timeout(Duration::from_millis(1), &mut drained)
                        .await
                        .is_err(),
                    "wire drain finished before the peer closed its output"
                );
            } else {
                wire.await;
            }
            agent_out.shutdown().await.unwrap();
            drained.await.unwrap();
        };
        let serve = async {
            let result = task
                .serve(to_agent, from_agent, std::future::pending::<()>())
                .await;
            let _ = wire_done.send(());
            result
        };
        let (result, ()) = tokio::time::timeout(budget * 4, async { tokio::join!(serve, agent) })
            .await
            .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_native_close_keeps_placement_reserved_until_wire_proof() {
        use agent_client_protocol::v1::schema::CancelNotification;
        use fleet_harness::{CloseMode, HarnessEvent, HarnessSession};

        enum Proof {
            Suppressed,
            Response,
            TransportClosed,
        }

        for proof in [Proof::Suppressed, Proof::Response, Proof::TransportClosed] {
            let budget = Duration::from_secs(2);
            let (conn, task) = in_memory_task(budget);
            let (to_agent, agent_in) = tokio::io::duplex(4096);
            let (from_agent, mut agent_out) = tokio::io::duplex(4096);
            let mut lines = BufReader::new(agent_in).lines();
            let (entered, at_writer) = oneshot::channel();
            let (unblock, blocked) = oneshot::channel();
            *conn
                .publications
                .as_ref()
                .unwrap()
                .control_writer_gate
                .lock() = Some((entered, blocked));

            let peer = async {
                let init: Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                let reply = json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}});
                agent_out
                    .write_all(format!("{reply}\n").as_bytes())
                    .await
                    .unwrap();
                let up = conn.wait_ready().await.unwrap();
                let (session, mut events) = crate::session::attach_for_test(
                    up.cx.clone(),
                    Arc::clone(&conn),
                    true,
                    PermissionMode::Ask,
                );
                session.close(CloseMode::Stop).await.unwrap();
                let mut at_writer = std::pin::pin!(at_writer);
                loop {
                    tokio::select! {
                        entered = &mut at_writer => { entered.unwrap(); break; }
                        event = events.recv() => assert!(event.is_some()),
                    }
                }
                let mut unblock = Some(unblock);
                let close = if matches!(proof, Proof::Suppressed) {
                    None
                } else {
                    unblock.take().unwrap().send(()).unwrap();
                    let close: Value =
                        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    assert_eq!(close["method"], "session/close");
                    Some(close)
                };
                loop {
                    match events.recv().await.unwrap() {
                        HarnessEvent::UnconfirmedExit { .. } => break,
                        HarnessEvent::Exited { .. } => panic!("timed-out close was confirmed"),
                        _ => {}
                    }
                }
                let attached = || conn.permission_claims.attached("synthetic-session");
                assert!(attached(), "the caller timeout must not release placement");

                if let Some(close) = close {
                    if matches!(proof, Proof::Response) {
                        let reply = json!({"jsonrpc":"2.0","id":close["id"],"result":{}});
                        agent_out
                            .write_all(format!("{reply}\n").as_bytes())
                            .await
                            .unwrap();
                    } else {
                        agent_out.shutdown().await.unwrap();
                    }
                    while attached() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                } else {
                    up.cx
                        .send_notification(CancelNotification::new(SessionId::new(
                            "synthetic-probe",
                        )))
                        .unwrap();
                    unblock.take().unwrap().send(()).unwrap();
                    loop {
                        let frame: Value =
                            serde_json::from_str(&lines.next_line().await.unwrap().unwrap())
                                .unwrap();
                        assert_ne!(frame["method"], "session/close");
                        if frame["params"]["sessionId"] == "synthetic-probe" {
                            break;
                        }
                    }
                    assert!(!attached(), "writer suppression must release placement");
                }
                agent_out.shutdown().await.unwrap();
            };
            let (result, ()) = tokio::time::timeout(budget * 3, async {
                tokio::join!(
                    task.serve(to_agent, from_agent, std::future::pending::<()>()),
                    peer
                )
            })
            .await
            .unwrap();
            result.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queued_native_close_checks_a_new_shutdown_cutoff() {
        check_native_close_suppression(true, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn suppressed_native_close_settles_the_pending_sdk_request() {
        check_native_close_suppression(false, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn r1_earlier_shutdown_cutoff_suppresses_and_settles_queued_close() {
        check_native_close_suppression(true, true).await;
    }

    async fn check_native_close_suppression(install_cutoff: bool, tighten: bool) {
        use agent_client_protocol::v1::schema::{CancelNotification, CloseSessionRequest};

        let budget = Duration::from_secs(2);
        let (conn, task) = in_memory_task(budget);
        let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(4096);
        let (entered, at_writer) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        let publications = conn.publications.as_ref().unwrap();
        *publications.control_writer_gate.lock() = Some((entered, blocked));
        let peer = async {
            let mut lines = BufReader::new(agent_in).lines();
            let init: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            let reply = json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}});
            agent_out
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
            let up = conn.wait_ready().await.unwrap();
            let (inbox, _held) = mpsc::channel(1);
            let session_id = "synthetic-session";
            let route = conn
                .router
                .register(session_id, inbox, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap();
            let close = up
                .cx
                .prepare_request(CloseSessionRequest::new(SessionId::new(session_id)));
            let deadline = Instant::now() + budget;
            let _handoff = publications
                .track_close(
                    close.raw_id(),
                    conn.router.reserve_close(session_id, route.token).unwrap(),
                    deadline,
                )
                .unwrap();
            let cancellation = close.cancellation_handle();
            let reply = close.block_task();
            at_writer.await.unwrap();
            if install_cutoff {
                if tighten {
                    pool.begin_shutdown(Instant::now() + budget * 2);
                }
                pool.begin_shutdown(Instant::now() + budget / 2);
                if tighten {
                    pool.begin_shutdown(Instant::now() + budget * 3);
                }
                tokio::time::advance(budget / 2).await;
                assert!(Instant::now() < deadline);
            } else {
                tokio::time::advance(budget).await;
            }
            release.send(()).unwrap();
            if !install_cutoff || tighten {
                let error = tokio::time::timeout(budget / 2, reply)
                    .await
                    .expect("suppressed close left the SDK request pending")
                    .unwrap_err();
                assert_eq!(
                    error.code,
                    agent_client_protocol::Error::request_cancelled().code
                );
                cancellation.cancel().unwrap();
            }
            up.cx
                .send_notification(CancelNotification::new(SessionId::new("synthetic-probe")))
                .unwrap();
            let next: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(next["params"]["sessionId"], "synthetic-probe", "{next}");
            assert!(!conn.permission_claims.attached(session_id));
            agent_out.shutdown().await.unwrap();
        };
        let (result, ()) = tokio::time::timeout(budget * 3, async {
            tokio::join!(
                task.serve(to_agent, from_agent, std::future::pending::<()>()),
                peer
            )
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_route_ingress_overflow_keeps_a_pooled_peer_live() {
        let budget = Duration::from_secs(1);
        let fixture = Connection::in_memory_pooled(budget);
        let (conn, task) = task_for_connection(fixture, budget);
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(1024 * 1024);
        let mut lines = BufReader::new(agent_in).lines();
        let (stalled, mut stalled_events) = mpsc::channel(1);
        let (overflowed, overflow) = oneshot::channel();
        let overflowed = parking_lot::Mutex::new(Some(overflowed));
        conn.router
            .register(
                "synthetic-stalled",
                stalled,
                Arc::new(move || {
                    if let Some(overflowed) = overflowed.lock().take() {
                        overflowed.send(()).unwrap();
                    }
                }),
                Arc::new(|| {}),
            )
            .unwrap();
        let (healthy, mut healthy_events) = mpsc::channel(1);
        conn.router
            .register(
                "synthetic-healthy",
                healthy,
                Arc::new(|| {}),
                Arc::new(|| {}),
            )
            .unwrap();
        conn.router
            .route_update("synthetic-stalled", json!({"full":true}))
            .await;
        let peer = async {
            let init: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            agent_out
                .write_all(
                    format!(
                        "{}\n",
                        json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            conn.wait_ready().await.unwrap();
            let stalled = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-stalled","update":{"synthetic":true}}}"#;
            let healthy = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-healthy","update":{"healthy":true}}}"#;
            let trip = r#"{"jsonrpc":"2.0","id":"quota-boundary","method":"session/request_permission","params":{"sessionId":"synthetic-stalled","toolCall":{"toolCallId":"quota-tool"},"options":[]}}"#;
            let (quota, _) = wire::route_limits(Some(2));
            let burst = format!(
                "{}{trip}\n{healthy}\n",
                format!("{stalled}\n").repeat(quota)
            );
            let publications = conn.publications.as_ref().unwrap();
            publications
                .pause_sdk_until_response
                .store(true, Ordering::Release);
            let stall_deadline = Instant::now() + budget;
            agent_out.write_all(burst.as_bytes()).await.unwrap();
            let refusal = tokio::time::timeout_at(stall_deadline, lines.next_line())
                .await
                .expect("the quota must refuse its trigger before the inbox stall timeout")
                .unwrap()
                .expect("correlated quota refusal");
            let refusal: Value = serde_json::from_str(&refusal).unwrap();
            assert_eq!(refusal["id"], "quota-boundary");
            assert_eq!(refusal["error"]["code"], -32000);
            publications.resume_sdk_dispatch();
            assert!(
                matches!(healthy_events.recv().await, Some(Inbound::Update(update)) if update["healthy"] == true)
            );
            overflow.await.unwrap();
            assert!(!conn.is_dead());
            assert!(
                matches!(stalled_events.try_recv(), Ok(Inbound::Update(update)) if update["full"] == true)
            );
            agent_out.shutdown().await.unwrap();
        };
        let (result, ()) = tokio::time::timeout(budget * 3, async {
            tokio::join!(
                task.serve(to_agent, from_agent, std::future::pending::<()>()),
                peer
            )
        })
        .await
        .expect("pooled peer did not receive its update");
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn transport_dispatches_permission_cancellation_between_session_updates() {
        let budget = Duration::from_secs(1);
        let (conn, task) = in_memory_task(budget);
        let (tx, mut received) = mpsc::channel(4);
        conn.router
            .register("synthetic-session", tx, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(4096);
        let mut lines = BufReader::new(agent_in).lines();
        let update = |number| {
            json!({"jsonrpc":"2.0","method":"session/update","params":{
                "sessionId":"synthetic-session", "update":{"number":number}
            }})
        };
        let agent = async {
            let init: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            let frames = [
                json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}}),
                update(1),
                json!({"jsonrpc":"2.0","id":"synthetic-permission","method":"session/request_permission","params":{
                    "sessionId":"synthetic-session", "toolCall":{"toolCallId":"synthetic-tool"},
                    "options":[{"optionId":"synthetic-allow","name":"Allow","kind":"allow_once"}]
                }}),
            ];
            for frame in frames {
                agent_out
                    .write_all(format!("{frame}\n").as_bytes())
                    .await
                    .unwrap();
            }
            assert!(
                matches!(received.recv().await, Some(Inbound::Update(update)) if update["number"] == 1)
            );
            let Some(Inbound::Permission(_, PermissionResponder::Fleet(reply), _charge)) =
                received.recv().await
            else {
                panic!("expected the Fleet-owned permission in wire order");
            };
            assert!(!reply.is_cancelled());
            for frame in [
                json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"synthetic-permission"}}),
                update(2),
            ] {
                agent_out
                    .write_all(format!("{frame}\n").as_bytes())
                    .await
                    .unwrap();
            }
            assert!(
                matches!(received.recv().await, Some(Inbound::Update(update)) if update["number"] == 2)
            );
            assert!(reply.is_cancelled());
            drop(reply);
            let response: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(response["id"], "synthetic-permission");
            assert_eq!(response["result"]["outcome"]["outcome"], "cancelled");
            agent_out.shutdown().await.unwrap();
            assert!(lines.next_line().await.unwrap().is_none());
        };
        let (result, ()) = tokio::time::timeout(2 * budget, async {
            tokio::join!(
                task.serve(to_agent, from_agent, std::future::pending::<()>()),
                agent
            )
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn clean_eof_settles_a_permission_still_in_ordered_ingress() {
        let budget = Duration::from_secs(1);
        let (conn, task) = in_memory_task(budget);
        let (tx, mut inbox) = mpsc::channel(1);
        assert!(tx.try_send(Inbound::Update(json!({"seed":true}))).is_ok());
        conn.router
            .register("synthetic-session", tx, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(4096);
        let mut lines = BufReader::new(agent_in).lines();
        let agent = async {
            let init: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            agent_out
                .write_all(
                    format!(
                        "{}\n",
                        json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            assert!(conn.wait_ready().await.is_ok());
            for frame in [
                json!({"jsonrpc":"2.0","method":"session/update","params":{
                    "sessionId":"synthetic-session", "update":{"blocked":true}
                }}),
                json!({"jsonrpc":"2.0","id":"synthetic-ingress","method":"session/request_permission","params":{
                    "sessionId":"synthetic-session", "toolCall":{"toolCallId":"synthetic-tool"},
                    "options":[{"optionId":"synthetic-allow","name":"Allow","kind":"allow_once"}]
                }}),
            ] {
                agent_out
                    .write_all(format!("{frame}\n").as_bytes())
                    .await
                    .unwrap();
            }
            agent_out.shutdown().await.unwrap();
            let sealed = conn.shutdown_started().await;
            let reply = tokio::time::timeout_at(sealed + budget / 2, lines.next_line())
                .await
                .expect("the check must settle while dispatch is blocked")
                .unwrap()
                .expect("the check reply must precede EOF");
            let reply: Value = serde_json::from_str(&reply).unwrap();
            assert_eq!(reply["id"], "synthetic-ingress");
            assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
            assert!(
                matches!(inbox.recv().await, Some(Inbound::Update(update)) if update["seed"] == true)
            );
            assert!(lines.next_line().await.unwrap().is_none());
            assert!(!matches!(inbox.try_recv(), Ok(Inbound::Permission(..))));
        };
        let (result, ()) = tokio::time::timeout(2 * budget, async {
            tokio::join!(
                task.serve(to_agent, from_agent, std::future::pending::<()>()),
                agent
            )
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn sealed_route_refuses_form_and_keeps_pooled_peer_live() {
        sealed_route_refuses_form(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_route_refuses_form_and_keeps_pooled_peer_live() {
        sealed_route_refuses_form(true).await;
    }

    async fn sealed_route_refuses_form(interrupt: bool) {
        let budget = Duration::from_secs(1);
        let (to_agent, agent_in) = tokio::io::duplex(4096);
        let (from_agent, mut agent_out) = tokio::io::duplex(4096);
        let (conn, serve) = serve_in_memory_on(
            Connection::in_memory_pooled(budget),
            budget,
            to_agent,
            from_agent,
        );
        let (closed, mut closed_inbox) = mpsc::channel(1);
        let (peer, mut peer_inbox) = mpsc::channel(1);
        let register = |id, tx| {
            conn.router
                .register(id, tx, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap()
        };
        let closed = register("synthetic-closed", closed);
        let _peer = register("synthetic-peer", peer);
        let mut lines = BufReader::new(agent_in).lines();
        let agent = async {
            let init: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            let send = |frame: Value| format!("{frame}\n").into_bytes();
            agent_out
                .write_all(&send(
                    json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}}),
                ))
                .await
                .unwrap();
            conn.wait_ready().await.unwrap();
            if interrupt {
                conn.permission_claims
                    .interrupt_route("synthetic-closed", closed.token);
            } else {
                conn.permission_claims
                    .seal_route("synthetic-closed", closed.token);
            }
            let id = "synthetic-form-".repeat(32);
            agent_out.write_all(&send(json!({"jsonrpc":"2.0","id":id,"method":"elicitation/create","params":{
                "sessionId":"synthetic-closed", "mode":"form", "message":"Synthetic question",
                "requestedSchema":{"type":"object","properties":{}}
            }}))).await.unwrap();
            let line = tokio::time::timeout(budget, lines.next_line())
                .await
                .expect("sealed form must receive a correlated error");
            let reply: Value = serde_json::from_str(&line.unwrap().unwrap()).unwrap();
            assert_eq!(reply["id"], id);
            assert_eq!(
                reply["error"]["code"],
                json!(agent_client_protocol::ErrorCode::REQUEST_CANCELLED)
            );
            agent_out
                .write_all(&send(
                    json!({"jsonrpc":"2.0","method":"session/update","params":{
                        "sessionId":"synthetic-peer", "update":{"healthy":true}
                    }}),
                ))
                .await
                .unwrap();
            assert!(
                matches!(peer_inbox.recv().await, Some(Inbound::Update(update)) if update["healthy"] == true)
            );
            assert!(closed_inbox.try_recv().is_err());
            agent_out.shutdown().await.unwrap();
        };
        let (result, ()) = tokio::time::timeout(budget * 2, async { tokio::join!(serve, agent) })
            .await
            .unwrap();
        result.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_does_not_hold_the_approval_gate_while_notifying_the_receiver() {
        let budget = Duration::from_secs(2);
        let conn = Connection::in_memory(budget);
        let (reading, ready) = oneshot::channel();
        let (check, checking) = oneshot::channel();
        let receiving = Arc::clone(&conn);
        let receive = tokio::task::spawn_blocking(move || {
            let stop = receiving.stop.subscribe();
            let received = stop.borrow();
            reading.send(()).unwrap();
            checking.blocking_recv().unwrap();
            let permits_loss = receiving.approval_gate.try_lock_for(budget).is_some();
            drop(received);
            permits_loss
        });
        ready.await.unwrap();
        let stopping = Arc::clone(&conn);
        let stop = tokio::spawn(async move { stopping.stop().await });
        conn.connection_sealed().await;
        check.send(()).unwrap();
        let permits_loss = receive.await.unwrap();
        stop.await.unwrap();
        assert!(
            permits_loss,
            "the stop receiver must be able to record loss"
        );
    }

    #[test]
    fn model_choice_fence_waits_for_exit_after_transport_loss() {
        let fence = SettingsFence::default();
        fence.enter("synthetic");
        fence.transport_closed();
        fence.leave("synthetic");
        assert!(fence.unsettled("synthetic"));
        fence.process_exited.store(true, Ordering::Release);
        assert!(!fence.unsettled("synthetic"));
    }

    #[test]
    fn antigravity_refuses_versions_before_1_5() {
        let agent = AcpAgentConfig::antigravity(
            "agy",
            std::path::Path::new("fleet-home"),
            "fleet-home/acp/antigravity",
            None,
            false,
        );
        let caps = |version: &str| AgentCaps {
            agent_version: Some(version.to_owned()),
            ..AgentCaps::default()
        };

        let error = admit(&agent, caps("1.4.99"), false).expect_err("agy 1.4 must not be admitted");
        assert!(matches!(error, ConnectError::Launch { program, message }
            if program == "agy" && message == "agent version 1.4.99 is not supported; fleet needs 1.5 or later"));
        for version in ["1.5.0", "1.5.13"] {
            assert!(
                admit(&agent, caps(version), false).is_ok(),
                "refused agy {version}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn gate_3_fatal_close_bounds_a_blocked_sdk_writer() {
        use agent_client_protocol::v1::schema::CancelNotification;

        let writing = Arc::new(AtomicBool::new(false));
        let writer =
            futures::sink::unfold(Arc::clone(&writing), |writing, _line: String| async move {
                writing.store(true, Ordering::Release);
                std::future::pending::<io::Result<Arc<AtomicBool>>>().await
            });
        let fatal = futures::stream::iter([Ok(serde_json::json!({
            "jsonrpc":"2.0", "method":"elicitation/create", "id":"x".repeat(257),
            "params":{"sessionId":"synthetic-session"}
        })
        .to_string())])
        .chain(futures::stream::pending());
        let claims = Arc::new(WireClaims::new());
        let router = Arc::new(Router::with_claims(
            Duration::from_secs(1),
            Arc::clone(&claims),
        ));
        let (session, _inbox) = mpsc::channel(1);
        router
            .register(
                "synthetic-session",
                session,
                Arc::new(|| {}),
                Arc::new(|| {}),
            )
            .unwrap();
        let (ingress, mut work) = FormIngress::channel(router, Some(Arc::clone(&claims)));
        let connection = Connection::in_memory(Duration::from_secs(1));
        let foreground = SealOnDrop(Arc::clone(&connection));
        let mut unreplyable = None;
        let retained = &mut unreplyable;
        let (channel, peer) = Channel::duplex();
        let sdk = Client
            .v1()
            .with_handler(ingress)
            .connect_with(channel, async move |cx: Cx| {
                let _foreground = foreground;
                cx.send_notification(CancelNotification::new(SessionId::new("synthetic-session")))?;
                *retained = Router::run_forms(&mut work, true).await;
                Ok(())
            });
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            finish_sdk_connection(
                Box::pin(wire::drive(peer, claims, None, fatal, writer, sdk)),
                &connection,
                Duration::from_millis(30),
            ),
        )
        .await
        .expect("connection did not return for process cleanup");
        assert!(unreplyable.is_some());
        assert!(writing.load(Ordering::Acquire), "SDK writer was not polled");
        assert!(result.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn connection_drain_deadline_counts_time_before_drain_is_polled() {
        let connection = Connection::in_memory(Duration::from_secs(1));
        let budget = Duration::from_secs(2);
        let sealed = tokio::time::Instant::now();
        connection.mark_dead();
        let sdk = async {
            tokio::time::sleep_until(sealed + budget + Duration::from_secs(1)).await;
            Ok(())
        };
        tokio::time::advance(budget).await;
        assert!(
            finish_sdk_connection(sdk, &connection, budget)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn transport_loss_keeps_the_reattach_barrier_until_wait_confirms_exit() {
        let old = ProcessPrompts::new(true);
        let new = ProcessPrompts::new(true);
        let session: Arc<str> = Arc::from("synthetic-session");
        let old_key = PromptKey {
            route: 1,
            turn: 1,
            sequence: 1,
        };
        let new_key = PromptKey {
            route: 2,
            turn: 1,
            sequence: 1,
        };
        let router = Arc::new(Router::new(Duration::from_secs(1)));
        let (tx, mut rx) = mpsc::channel(1);
        let route = router
            .register(&session, tx, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        assert_eq!(route.token, old_key.route);
        let id = SessionId::new(Arc::clone(&session));
        let (transport, mut peer) = Channel::duplex();
        let owner = Arc::clone(&old);
        let connection = Client.v1().connect_with(transport, |cx: Cx| async move {
            let content = vec![ContentBlock::from("synthetic prompt")];
            let prepared = cx.prepare_request(
                agent_client_protocol::v1::schema::PromptRequest::new(id.clone(), content),
            );
            send_tracked_prompt(prepared, router, &owner, &id, old_key, None).unwrap();
            assert!(peer.rx.next().await.is_some(), "prompt was published");
            drop(peer);
            let done = rx.recv().await.expect("SDK delivered the pending result");
            assert!(matches!(
                &done,
                Inbound::PromptDone { result: Err(error), .. }
                    if agent_client_protocol::is_incoming_transport_closed(error)
            ));
            drop(done);
            Ok(())
        });
        tokio::time::timeout(Duration::from_secs(2), connection)
            .await
            .expect("in-process transport completed")
            .unwrap();
        let mut native = NativeRef {
            id: Some(session.to_string()),
            extra: serde_json::json!({}),
        };
        PromptGuard::new(&old, None).snapshot(&session, &mut native);

        let reattached = PromptGuard::new(&new, Some(&native));
        assert!(reattached.pending(&session));
        new.sent(&session, new_key);
        assert!(reattached.sole_prompt(&session, 2, 1).is_none());

        record_process_exit(&old, Some(ExitKind::Success));
        assert!(reattached.sole_prompt(&session, 2, 1) == Some(new_key));
        assert!(PromptGuard::new(&new, Some(&native)).sole_prompt(&session, 2, 1) == Some(new_key));
        old.sent(&session, old_key);
        assert!(reattached.sole_prompt(&session, 2, 1) == Some(new_key));
        new.exited();
    }

    #[test]
    fn exit_evidence_requires_close_or_reap_regardless_of_prompt_settlement() {
        use crate::guard::PromptSettlement;
        use fleet_harness::HarnessEvent;

        let process = ProcessPrompts::new(false);
        let session = Arc::from("synthetic-session");
        let key = PromptKey {
            route: 1,
            turn: 1,
            sequence: 1,
        };
        assert_eq!(
            process.exit_event(false, None),
            HarnessEvent::UnconfirmedExit { error: None }
        );
        process.sent(&session, key);
        record_process_exit(&process, None);
        let without_reply = process.exit_event(false, None);
        drop(PromptSettlement {
            process: Arc::clone(&process),
            session: Arc::clone(&session),
            key,
        });
        assert_eq!(
            process.exit_event(false, None),
            HarnessEvent::UnconfirmedExit { error: None }
        );

        process.sent(&session, key);
        record_process_exit(&process, Some(ExitKind::Success));
        assert_eq!(
            process.exit_event(false, None),
            HarnessEvent::Exited { error: None }
        );
        assert_eq!(without_reply, HarnessEvent::UnconfirmedExit { error: None });
    }
}
