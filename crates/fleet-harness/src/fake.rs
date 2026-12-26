//! A deterministic, in-process harness for tests and benchmarks.
//!
//! Each turn echoes the input back as an assistant message streamed in
//! chunks, optionally preceded by tool calls and an approval. Behaviour is
//! configured per driver with [`FakeConfig`] and can be overridden per session
//! through the agent name: `fake:chunks=8,interval_ms=5,tools=1,approval=1`.
//!
//! # Benchmark options
//!
//! - `live=1`: every chunk also emits a *durable* full-item upsert of the
//!   reply so far (what the Claude and ACP adapters do while streaming), so
//!   `chunks` and `interval_ms` set a durable events/s rate per session.
//! - `stamp=1`: with `live`, the upsert text is `@<unix micros> <n>`, so a
//!   client can measure emit-to-receipt latency end to end. The final upsert
//!   still carries the full reply. The stamp is the chunk's **scheduled**
//!   emit time, not the moment the emit happened: with an `interval_ms`, chunk
//!   `n` is due `(n + 1) * interval` after the turn began, and a chunk that
//!   could not be emitted on time (the session stalled behind a full queue)
//!   is emitted as soon as possible, still carrying its due time. A stall
//!   therefore counts against every event it delayed, not once
//!   (coordinated-omission correction); stamping at the emit would record a
//!   400 ms stall as one slow event and let the delayed ones start fresh.
//!   Without an interval everything is due at once, so the stamp is taken at
//!   the emit.
//! - `proc=1`: the session holds a real long-lived child process (`cat`,
//!   stdin/stdout/stderr piped like a real adapter; like one, it exits on
//!   the EOF of its stdin, so a crashed daemon leaves it running for no
//!   longer than that) from `open` until it is closed, supervised through
//!   [`FakeDriver::with_supervisor`]. If the child dies on its own the
//!   session reports `Exited` with an error, which is how a crashed harness
//!   process looks to the daemon. Without a supervisor the option is ignored.
//!
//! - `commands=1`: the session reports a small fixed set of skills and
//!   commands ([`fake_commands`]) as soon as it opens, in `/` syntax (`dollar=1`
//!   for Codex's `$`), so the command-set path can be tested without a real
//!   harness.
//!
//! - `plan=1`: the harness offers plan mode (and accept-edits) too (see
//!   "Plan directives"); `refuse_implement=1` fails a turn whose input is
//!   fleet's implement prompt before it does anything (a refused turn), after
//!   `interval_ms`; `refuse_implement=2` fails it as retryable (a `turn/start`
//!   that timed out).
//!
//! - `resume=0`: the harness reports no resume support (like an ACP agent
//!   without `loadSession`), so the daemon can only stop its sessions, never
//!   park them.
//!
//! - `fork=0`: the harness reports no fork support. Otherwise a
//!   [`ResumeMode::Fork`](crate::ResumeMode::Fork) open gets a native id of
//!   its own, with the forked id in `extra.forked_from`.
//!
//! - `compact=0`: the harness reports no compaction support. Otherwise
//!   [`HarnessSession::compact`] runs as a turn: `TurnStarted`, a
//!   `compact_boundary` notice whose [`Compaction`] says 12000 tokens before
//!   and 1500 after (plus the instructions' length in bytes, so a test can see
//!   they arrived), then `TurnEnded` completed. It takes instructions.
//!   `compact_ms=N` makes it run N ms before the boundary.
//!   `compact_unresolved=1` ends it `Failed` without a boundary and reports
//!   it unresolved for the rest of the session
//!   ([`HarnessSession::compaction_unresolved`]).
//!
//! - A turn whose input contains `!abandon` makes the process report
//!   [`HarnessSession::needs_fresh_process`] from the turn's end on (set
//!   before its `TurnEnded`), as if its adapter had ended it itself, and
//!   refuse a compaction (`Unavailable`); a new process (a resume) does not.
//!
//! A fake session is only [`parkable`](HarnessSession::parkable) while no turn
//! runs and no approval is pending, like the real adapters.
//!
//! In an in-process session, a line `!unconfirmed-exit` emits a local turn
//! end and closes the stream with `UnconfirmedExit`.
//!
//! # Fleet tool directives
//!
//! A line of the input of the form `!tool <name> <json-args>` makes the turn
//! call the session's injected fleet tools (`SessionSpec::tools`): the fake
//! emits a [`ToolKind::Fleet`] tool call item (running, then completed or
//! failed with the tool's output), in input order, before the reply. The
//! reply is `echo: <input>` followed by one `[tool <name> -> <output>]` line
//! per directive, so a test can read the tool results from the transcript.
//! Without injected tools the call fails with a fixed message. Lines whose
//! arguments are not valid JSON object text fail the same way, without
//! calling anything. Deterministic: directives run sequentially, in order.
//!
//! # Question directives
//!
//! A line `!ask <json>` asks the person the questions in `<json>` (a list of
//! `fleet_core::question::Question`) and blocks the turn until they are
//! answered, like Claude's `AskUserQuestion`; the reply then carries one
//! `[answers -> <question: answer; ...>]` line, and a withdrawal ends the
//! turn interrupted. `!ask-async <json>` asks them in passing (an async
//! question, like a Codex agent message with questions): the turn goes on
//! and the answer arrives as an ordinary message. Unreadable JSON asks
//! nothing.
//!
//! # Plan directives
//!
//! A line `!plan <json string>` ends the turn with a proposed plan, like a
//! Codex plan-mode turn: after the reply, a plan item carrying the Markdown
//! and, right before the turn ends, an [`ApprovalSubject::Plan`] request on
//! it (gating nothing; the daemon answers it and publishes it after the end). Several lines propose several plans, in order (a real
//! harness proposes one per turn; the daemon keeps the latest). Unreadable
//! JSON proposes nothing.
//!
//! A line `!exit-plan` asks to leave plan mode like Claude's `ExitPlanMode`:
//! a blocking [`ApprovalSubject::Tool`] request named `ExitPlanMode` (in any
//! mode), offering allow and deny; the reply then carries one
//! `[exit-plan -> <option>[: <message>]]` line, and a withdrawal ends the
//! turn interrupted.
//!
//! # Wait directives
//!
//! A line `!wait` (after any `!tool` directives, and after `!sleep <ms>`
//! if there is one) sits in a native wait tool call named
//! [`NATIVE_WAIT_TOOL`](fleet_core::event::NATIVE_WAIT_TOOL) (running) until
//! the turn is steered (`steer=1` lets the daemon steer it), like a Codex
//! agent in `collab_wait`; the call then completes, each steered message is
//! echoed as a user message (as Codex does once the agent reads it), and the
//! reply carries one `[steered -> <text>]` line. `!wait-drop` is the same
//! without the echo, like a steer Codex drops when the turn ends first.
//! Steering messages that arrive outside a wait are kept for the next one.
//!
//! # Turn ending directives
//!
//! A line `!notice <error|warning|info> <code> <message>` emits a notice, a
//! line `!limit <percent> [resets_at]` emits the `rate_limited` notice a
//! harness sends for a usage limit (severity `Error` at 100 percent, else
//! `Warning`; `resets_at` in Unix seconds), a line `!limit-allowed <window>`
//! an allowed usage event for `window` with no usage or reset (`Debug`), and
//! a line `!fail <message>` ends the turn `Failed` (not retryable) right after
//! the notices, with no reply, as a provider error does; `!fail-retry` is the
//! retryable kind. A line `!interrupt` ends the turn `Interrupted` the same
//! way. The first of these lines decides the end; the notices all go out.
//! `!fail-retry <status>` also sends [`HarnessEvent::RetryHint`].
//!
//! # Background work directives
//!
//! A line `!background <shell|agent|workflow|other> <description>` adds one
//! background task to the session's set (`!background-norun ...` adds one
//! that reports no run identity) and `!background clear` empties it;
//! after the turn's tool calls the fake reports the set with
//! [`HarnessEvent::BackgroundWork`] (only when a directive changed it), so a
//! session can be idle with work still running. The set outlives the turn
//! until cleared, as a real harness's does.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::background::{BackgroundKind, BackgroundTask};
use fleet_core::capabilities::{ModelInfo, UsageReporting};
use fleet_core::commands::{CommandInfo, CommandKind, CommandReport, CommandSyntax};
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, ContentBlock, Decision, DecisionEffect,
    Delta, EventKind, Item, ItemBody, Notice, Provenance, Role, Severity, ToolCall, ToolKind,
    ToolStatus, TurnInput, TurnOutcome, Usage, UsageScope,
};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode};
use fleet_core::question::{Question, QuestionDelivery};
use fleet_core::{Capabilities, ItemId, RequestId, SessionId, TurnId};
use fleet_proc::{EnvPolicy, ShutdownLadder, SpawnSpec, Supervisor};
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot};

use crate::sink::{EventSink, HarnessEvent, TurnEnqueueFence};
use crate::spi::{
    AuthorityEpoch, CloseMode, HarnessDriver, HarnessError, HarnessSession, SessionSpec,
};
use crate::tools::{ToolCallCtx, ToolHost, ToolOutput};

/// Fake harness behaviour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FakeConfig {
    /// Number of delta chunks the reply is split into (at least 1), but never
    /// more than the reply has characters (`echo: ` plus the input): a turn
    /// lasts `chunks * interval` only for a prompt long enough to fill them,
    /// so a test that needs a turn to run for a long time pads its prompt.
    pub chunks: u32,
    /// Delay between chunks.
    pub interval: Duration,
    /// Tool calls emitted before the reply.
    pub tools: u32,
    /// Whether the first tool call asks for approval.
    pub approval: bool,
    /// Emit a durable full-item upsert with every chunk (see the module docs).
    pub live: bool,
    /// Stamp those upserts with their scheduled emit time (see the module docs).
    pub stamp: bool,
    /// Hold a real child process while the session is open.
    pub proc: bool,
    /// Refuse to switch the model or reasoning effort in place (like a
    /// harness that has to be restarted for it), so the daemon's
    /// restart-and-resume path can be exercised.
    pub restart_settings: bool,
    /// Report a small fixed set of skills and commands when opened (see the
    /// module docs).
    pub commands: bool,
    /// With `commands`, report them in Codex's `$` syntax.
    pub dollar: bool,
    /// Whether the harness can resume a session from its native id.
    pub resume: bool,
    /// Whether the harness can fork a session's conversation (`fork=0` turns
    /// it off).
    pub fork: bool,
    /// Whether the harness can compact a session's conversation (`compact=0`
    /// turns it off).
    pub compact: bool,
    /// How long a compaction runs before its boundary (`compact_ms=N`; none
    /// by default), so a test can act while it runs.
    pub compact_delay: Duration,
    /// Act like an adapter that ended a compaction's turn itself while the
    /// harness may still run it (`compact_unresolved=1`): the compaction
    /// ends `Failed` without a boundary, and
    /// [`HarnessSession::compaction_unresolved`] stays true for the rest of
    /// the session.
    pub compact_unresolved: bool,
    /// Refuse raw `/compact` input in `preflight_turn` (`preflight_compact=1`)
    /// so callers can test a harness-local refusal.
    pub preflight_compact: bool,
    /// Whether the harness offers plan mode (`plan=1`, for the proposed-plan
    /// path; off by default, like an agent without it).
    pub plan: bool,
    /// Refuse a turn whose input is fleet's implement prompt before doing
    /// anything, as a harness that rejects a queued turn does
    /// (`refuse_implement=1`; `2` fails it as retryable, like a timeout).
    pub refuse_implement: u8,
    /// Whether a running turn can be steered (`steer=1`; see "Wait
    /// directives").
    pub steer: bool,
    /// Act like a session on a pooled process held to the lowest mode it
    /// has run in (`sticky_mode=1`): a raise above that is `Unsupported`, so
    /// the daemon restarts the session for it.
    pub sticky_mode: bool,
    /// Answer `start_turn` of fleet's implement prompt with a timeout, as a
    /// harness whose `turn/start` may or may not have been taken does:
    /// `ambiguous_implement=1` before it takes the turn, `2` after it took
    /// it (the turn runs; only the reply was lost).
    pub ambiguous_implement: u8,
    /// Refuse `start_turn` of fleet's implement prompt, a definite refusal
    /// before anything starts: as busy (`busy_implement=1`), or as
    /// unavailable for now (`busy_implement=2`, the way the Codex adapter
    /// refuses while its pool or an earlier compaction holds the thread).
    pub busy_implement: u8,
    /// Refuse the first `stale_steers=N` steers that carry an authority
    /// epoch with [`HarnessError::AuthorityChanged`], as if a floor was
    /// lowered between the daemon's last check and the steer's commit.
    pub stale_steers: u8,
    /// Report that the harness confirms the model and effort before every
    /// prompt ([`HarnessSession::confirms_settings`], the ACP model guard).
    pub confirms_settings: bool,
    /// Report that a resume may bring back the old model and effort
    /// ([`HarnessDriver::resume_keeps_settings`], as the ACP driver does).
    pub keeps_settings: bool,
    /// Name the user item of a prompt itself (not by fleet's echo id) and
    /// prove which item it is only after the turn ended (`late_proof=1`), as
    /// a Codex session without a client message id can. A prompt line
    /// `!hold-proof` keeps its proof back until a later prompt's turn ends
    /// without one (at most 64 are held; the oldest is dropped first);
    /// `!drop-proof` proves that its prompt was not taken.
    pub late_proof: bool,
}

impl Default for FakeConfig {
    fn default() -> Self {
        Self {
            chunks: 4,
            interval: Duration::ZERO,
            tools: 0,
            approval: false,
            live: false,
            stamp: false,
            proc: false,
            restart_settings: false,
            commands: false,
            dollar: false,
            resume: true,
            fork: true,
            compact: true,
            compact_delay: Duration::ZERO,
            compact_unresolved: false,
            preflight_compact: false,
            plan: false,
            refuse_implement: 0,
            steer: false,
            sticky_mode: false,
            ambiguous_implement: 0,
            busy_implement: 0,
            stale_steers: 0,
            confirms_settings: false,
            keeps_settings: false,
            late_proof: false,
        }
    }
}

impl FakeConfig {
    /// Applies overrides from an agent name like `fake:chunks=8,tools=1`.
    #[must_use]
    pub fn with_agent_overrides(mut self, agent: Option<&str>) -> Self {
        let Some(spec) = agent.and_then(|a| a.strip_prefix("fake:")) else {
            return self;
        };
        for pair in spec.split(',') {
            let Some((key, value)) = pair.split_once('=') else {
                continue;
            };
            let Ok(n) = value.trim().parse::<u64>() else {
                continue;
            };
            match key.trim() {
                "chunks" => self.chunks = u32::try_from(n).unwrap_or(u32::MAX).max(1),
                "interval_ms" => self.interval = Duration::from_millis(n),
                "tools" => self.tools = u32::try_from(n).unwrap_or(u32::MAX),
                "approval" => self.approval = n != 0,
                "live" => self.live = n != 0,
                "stamp" => self.stamp = n != 0,
                "proc" => self.proc = n != 0,
                "restart_settings" => self.restart_settings = n != 0,
                "commands" => self.commands = n != 0,
                "dollar" => self.dollar = n != 0,
                "resume" => self.resume = n != 0,
                "fork" => self.fork = n != 0,
                "compact" => self.compact = n != 0,
                "compact_ms" => self.compact_delay = Duration::from_millis(n),
                "compact_unresolved" => self.compact_unresolved = n != 0,
                "preflight_compact" => self.preflight_compact = n != 0,
                "plan" => self.plan = n != 0,
                "refuse_implement" => self.refuse_implement = u8::try_from(n).unwrap_or(1),
                "steer" => self.steer = n != 0,
                "sticky_mode" => self.sticky_mode = n != 0,
                "ambiguous_implement" => {
                    self.ambiguous_implement = u8::try_from(n).unwrap_or(1);
                }
                "busy_implement" => self.busy_implement = u8::try_from(n).unwrap_or(1),
                "stale_steers" => self.stale_steers = u8::try_from(n).unwrap_or(u8::MAX),
                "confirms_settings" => self.confirms_settings = n != 0,
                "keeps_settings" => self.keeps_settings = n != 0,
                "late_proof" => self.late_proof = n != 0,
                _ => {}
            }
        }
        self
    }
}

/// The skills and commands a `commands=1` fake session reports.
#[must_use]
pub fn fake_commands(syntax: CommandSyntax) -> CommandReport {
    CommandReport::new(
        syntax,
        [
            CommandInfo::new("review", CommandKind::Skill).described("Review the current diff"),
            CommandInfo::new("init", CommandKind::Command)
                .described("Set up project instructions")
                .hinted("[path]"),
            CommandInfo::new("compact", CommandKind::Command)
                .described("Summarize the conversation to free up context"),
        ],
    )
}

/// Driver for the fake harness.
#[derive(Debug, Clone, Default)]
pub struct FakeDriver {
    config: FakeConfig,
    supervisor: Option<Supervisor>,
    /// Every open so far, when the driver records them (a test rig asks
    /// for it with [`FakeDriver::recording`]; `fleetd` does not). Clones
    /// share it.
    opens: Option<Arc<Mutex<Vec<Open>>>>,
}

/// One open of a recording [`FakeDriver`]: the session, the native ref it
/// resumed (`None` for a fresh start), and that process's state (for its
/// [`HarnessSession::needs_fresh_process`]; not kept alive by the record).
#[derive(Debug)]
struct Open {
    session: SessionId,
    resume: Option<NativeRef>,
    shared: std::sync::Weak<Shared>,
}

impl FakeDriver {
    /// A driver with the given default behaviour.
    #[must_use]
    pub const fn new(config: FakeConfig) -> Self {
        Self {
            config,
            supervisor: None,
            opens: None,
        }
    }

    /// Records every open from now on, for a test to read back with
    /// [`FakeDriver::resume_refs`] and [`FakeDriver::needs_fresh`].
    #[must_use]
    pub fn recording(mut self) -> Self {
        self.opens = Some(Arc::default());
        self
    }

    /// The native ref each open of `session` resumed, oldest first (`None`
    /// for a fresh start): a test checks what an open really passed. Empty
    /// unless the driver is [`recording`](FakeDriver::recording).
    #[must_use]
    pub fn resume_refs(&self, session: SessionId) -> Vec<Option<NativeRef>> {
        self.opens.as_ref().map_or_else(Vec::new, |opens| {
            opens
                .lock()
                .iter()
                .filter(|open| open.session == session)
                .map(|open| open.resume.clone())
                .collect()
        })
    }

    /// Whether the latest process opened for `session` reports
    /// [`HarnessSession::needs_fresh_process`]; `None` when the driver is
    /// not recording, never opened it, or that session is gone.
    #[must_use]
    pub fn needs_fresh(&self, session: SessionId) -> Option<bool> {
        let opens = self.opens.as_ref()?.lock();
        let shared = opens
            .iter()
            .rev()
            .find(|open| open.session == session)?
            .shared
            .upgrade()?;
        Some(shared.needs_fresh.load(Ordering::Acquire))
    }

    /// The model and effort the latest process opened for `session` runs;
    /// `None` when the driver is not recording, never opened it, or that
    /// session is gone.
    #[must_use]
    pub fn settings_of(
        &self,
        session: SessionId,
    ) -> Option<(Option<CompactString>, Option<CompactString>)> {
        let opens = self.opens.as_ref()?.lock();
        let shared = opens
            .iter()
            .rev()
            .find(|open| open.session == session)?
            .shared
            .upgrade()?;
        let settings = shared.settings.lock().clone();
        Some(settings)
    }

    /// Lets sessions opened with `proc=1` spawn their child through
    /// `supervisor` (the daemon's own, so the children are counted, killed
    /// at shutdown and recorded for a restart like any harness process).
    #[must_use]
    pub fn with_supervisor(mut self, supervisor: Supervisor) -> Self {
        self.supervisor = Some(supervisor);
        self
    }
}

#[async_trait]
impl HarnessDriver for FakeDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn command_syntax(&self, agent: Option<&str>) -> CommandSyntax {
        if self.config.with_agent_overrides(agent).dollar {
            CommandSyntax::Dollar
        } else {
            CommandSyntax::Slash
        }
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        let config = self.config.with_agent_overrides(agent);
        let mut permission_modes = vec![PermissionMode::Ask, PermissionMode::FullAccess];
        if config.plan {
            permission_modes.insert(1, PermissionMode::AcceptEdits);
            permission_modes.insert(1, PermissionMode::Plan);
        }
        Capabilities {
            steer_mid_turn: config.steer,
            interrupt: true,
            resume: config.resume,
            fork: config.fork,
            compact: config.compact,
            compact_instructions: config.compact,
            in_band_tools: true,
            plugins: true,
            // The fake echoes attached blocks into the transcript as given.
            attachments: true,
            image_input: true,
            plan_updates: false,
            model_select: true,
            reasoning_effort: true,
            usage: UsageReporting::PerTurn,
            permission_modes,
            sessions_per_process: u32::MAX,
            ..Capabilities::default()
        }
    }

    fn confirms_settings(&self, agent: Option<&str>) -> bool {
        self.config.with_agent_overrides(agent).confirms_settings
    }

    fn resume_keeps_settings(&self, agent: Option<&str>) -> bool {
        self.config.with_agent_overrides(agent).keeps_settings
    }

    async fn models(&self, _agent: Option<&str>) -> Vec<ModelInfo> {
        let levels = ["low", "medium", "high"];
        vec![
            ModelInfo::new("fake-fast", "Fake fast")
                .describe("Answers at once")
                .default_model(),
            ModelInfo::new("fake-deep", "Fake deep")
                .describe("Thinks about it")
                .with_efforts(levels),
        ]
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let config = self
            .config
            .with_agent_overrides(spec.harness.agent.as_deref());
        let resume = self.opens.as_ref().map(|_| spec.resume.clone());
        let fresh = || NativeRef {
            id: Some(format!("fake-{}", spec.session)),
            extra: serde_json::Value::Null,
        };
        let native = match (&spec.resume, &spec.resume_mode) {
            (None, _) => fresh(),
            (Some(native), crate::ResumeMode::Continue) => native.clone(),
            (Some(source), crate::ResumeMode::Fork { .. }) => NativeRef {
                extra: serde_json::json!({ "forked_from": source.id }),
                ..fresh()
            },
        };
        let child = match (&self.supervisor, config.proc) {
            (Some(supervisor), true) => {
                #[cfg(windows)]
                let base = EnvPolicy::allowlist(
                    fleet_proc::SAFE_ENV_ALLOWLIST
                        .iter()
                        .copied()
                        .chain(["SYSTEMROOT", "WINDIR"]),
                );
                #[cfg(not(windows))]
                let base = EnvPolicy::safe_defaults();
                let policy = spec
                    .env
                    .iter()
                    .fold(base, |policy, (name, value)| match value {
                        Some(value) => policy.set(name, value),
                        None => policy.remove(name),
                    });
                spec.ensure_can_open()?;
                #[cfg(target_os = "macos")]
                let (spawn_spec, program_name) = (
                    SpawnSpec::new(fake_cat(&spec.env)?)
                        .env(policy)
                        .label(format!("fake-{}", spec.session)),
                    "cat",
                );
                #[cfg(windows)]
                let (spawn_spec, program_name) = windows_fake_child_spec(spec.session, policy)?;
                #[cfg(not(any(target_os = "macos", windows)))]
                let (spawn_spec, program_name) = (
                    SpawnSpec::new("cat")
                        .env(policy)
                        .label(format!("fake-{}", spec.session)),
                    "cat",
                );
                Some(
                    supervisor
                        .spawn(spawn_spec)
                        .map_err(|e| HarnessError::Launch {
                            program: program_name.into(),
                            message: e.to_string(),
                        })?,
                )
            }
            _ => None,
        };
        if config.commands {
            let syntax = if config.dollar {
                CommandSyntax::Dollar
            } else {
                CommandSyntax::Slash
            };
            sink.send(HarnessEvent::Commands(fake_commands(syntax)))
                .await
                .map_err(|_| HarnessError::Closed)?;
        }
        let (tx, rx) = mpsc::channel(16);
        let shared = Arc::new(Shared {
            native: Mutex::new(native),
            pending: Mutex::new(None),
            mode: Mutex::new(spec.permission_mode),
            full_access: spec.permission_mode == PermissionMode::FullAccess,
            tools: spec.tools.map(|t| t.host),
            plugins: Mutex::new(None),
            settings: Mutex::new((spec.model.clone(), spec.reasoning_effort.clone())),
            restart_settings: config.restart_settings,
            confirms_settings: config.confirms_settings,
            mode_floor: config.sticky_mode.then(|| Mutex::new(spec.permission_mode)),
            ambiguous_implement: config.ambiguous_implement,
            busy_implement: config.busy_implement,
            compact: config.compact,
            compact_unresolved: AtomicBool::new(false),
            preflight_compact: config.preflight_compact,
            needs_fresh: AtomicBool::new(false),
            stale_steers: std::sync::atomic::AtomicU8::new(config.stale_steers),
            background: Mutex::new(Vec::new()),
            offers: Mutex::new(Vec::new()),
            late_proof: Mutex::new(Vec::new()),
            busy: AtomicBool::new(false),
            history_process_exited: AtomicBool::new(false),
            steered: Mutex::new(Vec::new()),
            steer_arrived: tokio::sync::Notify::new(),
        });
        // Only a recording driver keeps anything per open (the tests).
        if let (Some(opens), Some(resume)) = (&self.opens, resume) {
            opens.lock().push(Open {
                session: spec.session,
                resume,
                shared: Arc::downgrade(&shared),
            });
        }
        let enqueue = sink.turn_enqueue_fence();
        tokio::spawn(run(config, Arc::clone(&shared), rx, sink, child));
        Ok(Arc::new(FakeSession {
            tx,
            shared,
            enqueue,
        }))
    }
}

#[cfg(windows)]
fn windows_fake_child_spec(
    session: SessionId,
    policy: EnvPolicy,
) -> Result<(SpawnSpec, &'static str), HarnessError> {
    let findstr =
        fleet_core::win_fs::system_executable("findstr.exe").map_err(|e| HarnessError::Launch {
            program: "findstr.exe".into(),
            message: e.to_string(),
        })?;
    // `findstr.exe $^` waits quietly on piped stdin without spawning a
    // console and exits as soon as stdin closes.
    Ok((
        SpawnSpec::new(findstr)
            .arg("$^")
            .env(policy)
            .label(format!("fake-{session}")),
        "findstr.exe",
    ))
}

#[cfg(target_os = "macos")]
fn fake_cat(edits: &[(String, Option<String>)]) -> Result<std::path::PathBuf, HarnessError> {
    use std::os::unix::fs::PermissionsExt as _;
    let path = match edits.iter().rfind(|(name, _)| name == "PATH") {
        Some((_, value)) => value.as_ref().map(std::ffi::OsString::from),
        None => std::env::var_os("PATH"),
    };
    path.iter()
        .flat_map(std::env::split_paths)
        .filter_map(|dir| std::path::absolute(dir.join("cat")).ok())
        .find(|path| {
            path.metadata()
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
        .ok_or_else(|| HarnessError::Launch {
            program: "cat".into(),
            message: "not found in the child PATH".into(),
        })
}

struct Shared {
    native: Mutex<NativeRef>,
    history_process_exited: AtomicBool,
    /// The approval the running turn is blocked on.
    pending: Mutex<Option<(RequestId, oneshot::Sender<Decision>)>>,
    mode: Mutex<PermissionMode>,
    /// Created in full access: the only way it may be in it (SPI contract).
    full_access: bool,
    /// The session's injected fleet tools, for `!tool` directives.
    tools: Option<Arc<dyn ToolHost>>,
    /// The plugin set last switched to (see [`FakeSession::applied_plugins`]).
    plugins: Mutex<Option<crate::spi::PluginSet>>,
    /// The model and reasoning effort the session runs (see
    /// [`FakeSession::settings`]).
    settings: Mutex<(Option<CompactString>, Option<CompactString>)>,
    /// Refuse to switch them in place.
    restart_settings: bool,
    /// See [`FakeConfig::confirms_settings`].
    confirms_settings: bool,
    /// With `sticky_mode`, the lowest mode the session has run in.
    mode_floor: Option<Mutex<PermissionMode>>,
    /// See [`FakeConfig::ambiguous_implement`].
    ambiguous_implement: u8,
    /// See [`FakeConfig::busy_implement`].
    busy_implement: u8,
    /// See [`FakeConfig::compact`].
    compact: bool,
    /// A `compact_unresolved` compaction ended (see
    /// [`FakeConfig::compact_unresolved`]).
    compact_unresolved: AtomicBool,
    /// See [`FakeConfig::preflight_compact`].
    preflight_compact: bool,
    /// A turn with `!abandon` ran on this process (see
    /// [`HarnessSession::needs_fresh_process`]).
    needs_fresh: AtomicBool,
    /// See [`FakeConfig::stale_steers`]: how many are left.
    stale_steers: std::sync::atomic::AtomicU8,
    /// The background tasks `!background` directives started.
    background: Mutex<Vec<BackgroundTask>>,
    /// Plans the running turn proposed, offered once it has ended.
    offers: Mutex<Vec<ApprovalRequest>>,
    /// Prompt proofs not sent yet (each echo and the fake's own user item),
    /// oldest first: the running turn's, after any held ones (see
    /// [`FakeConfig::late_proof`]).
    late_proof: Mutex<Vec<(ItemId, ItemId)>>,
    /// A turn is running.
    busy: AtomicBool,
    /// Steering messages a `!wait` directive has not taken yet.
    steered: Mutex<Vec<FakeSteer>>,
    /// Wakes a `!wait` directive when one arrives.
    steer_arrived: tokio::sync::Notify,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared")
            .field("native", &self.native)
            .field("mode", &self.mode)
            .field("tools", &self.tools.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum Command {
    Turn(TurnId, TurnInput),
    Compact(TurnId, Option<String>),
    Interrupt,
    Close(CloseMode, oneshot::Sender<NativeRef>),
}

/// Handle to a fake session.
#[derive(Debug)]
pub struct FakeSession {
    tx: mpsc::Sender<Command>,
    shared: Arc<Shared>,
    enqueue: TurnEnqueueFence,
}

struct FakeSteer {
    text: String,
    echo: Option<ItemId>,
    report: Option<(TurnId, RequestId)>,
}

impl FakeSession {
    /// The plugin set the session was last switched to with
    /// `apply_plugins`, if any.
    #[must_use]
    pub fn applied_plugins(&self) -> Option<crate::spi::PluginSet> {
        self.shared.plugins.lock().clone()
    }

    /// The model and reasoning effort the session runs: what it was opened
    /// with, then whatever `set_model` / `set_reasoning_effort` switched.
    #[must_use]
    pub fn settings(&self) -> (Option<CompactString>, Option<CompactString>) {
        self.shared.settings.lock().clone()
    }
}

#[async_trait]
impl HarnessSession for FakeSession {
    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        Some(turn.to_string())
    }

    fn latest_fork_is_at(&self, turn: TurnId, point: &str) -> bool {
        self.parkable() && point == turn.to_string()
    }

    fn native_ref(&self) -> NativeRef {
        self.shared.native.lock().clone()
    }

    fn executes_in_process(&self) -> bool {
        true
    }

    async fn wait_history_process_exit(&self) -> bool {
        self.shared.history_process_exited.load(Ordering::Acquire)
    }

    fn parkable(&self) -> bool {
        !self.shared.busy.load(Ordering::Acquire) && self.shared.pending.lock().is_none()
    }

    fn compaction_unresolved(&self) -> bool {
        self.shared.compact_unresolved.load(Ordering::Acquire)
    }

    fn needs_fresh_process(&self) -> bool {
        self.shared.needs_fresh.load(Ordering::Acquire)
    }

    fn preflight_compact_command(&self, input: &TurnInput) -> Result<(), HarnessError> {
        let refused = self.shared.preflight_compact
            && input.content.iter().any(
                |block| matches!(block, ContentBlock::Text { text } if is_compact_command(text)),
            );
        if refused {
            Err(HarnessError::Unsupported(
                "use compaction instead of sending /compact as prompt text",
            ))
        } else {
            Ok(())
        }
    }

    fn preflight_turn(&self, input: &TurnInput) -> Result<(), HarnessError> {
        self.preflight_compact_command(input)
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.start_turn_checked(turn, input, None).await
    }

    async fn start_turn_checked(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        let implement = input_text(&input) == fleet_core::plan::IMPLEMENT_PROMPT;
        if implement {
            if self.shared.ambiguous_implement == 1 {
                return Err(HarnessError::Timeout("turn/start"));
            }
            match self.shared.busy_implement {
                0 => {}
                1 => return Err(HarnessError::Busy),
                _ => {
                    return Err(HarnessError::Unavailable(
                        "the thread is held for now; nothing was sent".to_owned(),
                    ));
                }
            }
        }
        // Room first; from the epoch check to the commit there is no await.
        let permit = self.tx.reserve().await.map_err(|_| HarnessError::Closed)?;
        self.enqueue.commit(turn, || {
            AuthorityEpoch::check(epoch.as_ref())?;
            // Set here, not when the task picks the turn up, so a daemon that asks
            // right after the call returned already sees the turn.
            self.shared.busy.store(true, Ordering::Release);
            permit.send(Command::Turn(turn, input));
            Ok(())
        })?;
        if implement && self.shared.ambiguous_implement == 2 {
            return Err(HarnessError::Timeout("turn/start"));
        }
        Ok(())
    }

    async fn compact(
        &self,
        turn: TurnId,
        instructions: Option<String>,
    ) -> Result<(), HarnessError> {
        if !self.shared.compact {
            return Err(HarnessError::Unsupported("compact"));
        }
        // As the Claude adapter's last guard: no compaction on a process
        // that may still emit output for an abandoned turn.
        if self.shared.needs_fresh.load(Ordering::Acquire) {
            return Err(HarnessError::Unavailable(
                "this process may still emit output for an abandoned turn".to_owned(),
            ));
        }
        if self.shared.busy.swap(true, Ordering::AcqRel) {
            return Err(HarnessError::Busy);
        }
        self.tx
            .send(Command::Compact(turn, instructions))
            .await
            .map_err(|_| HarnessError::Closed)
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.steer_checked(input, None).await
    }

    async fn steer_checked(
        &self,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        if !self.shared.busy.load(Ordering::Acquire) {
            return Err(HarnessError::Protocol("no running turn to steer".into()));
        }
        AuthorityEpoch::check(epoch.as_ref())?;
        if epoch.is_some()
            && self
                .shared
                .stale_steers
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(HarnessError::AuthorityChanged);
        }
        self.shared.steered.lock().push(FakeSteer {
            text: input_text(&input),
            echo: input.meta.echo(),
            report: None,
        });
        self.shared.steer_arrived.notify_one();
        Ok(())
    }

    async fn steer_report(
        &self,
        turn: TurnId,
        steer: RequestId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        AuthorityEpoch::check(epoch.as_ref())?;
        if !self.shared.busy.load(Ordering::Acquire) {
            return Err(HarnessError::Protocol("no running turn to steer".into()));
        }
        self.shared.steered.lock().push(FakeSteer {
            text: input_text(&input),
            echo: input.meta.echo(),
            report: Some((turn, steer)),
        });
        self.shared.steer_arrived.notify_one();
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        // Resolve a pending approval first so the turn task is not stuck.
        if let Some((_, tx)) = self.shared.pending.lock().take() {
            let _ = tx.send(Decision::Cancelled);
        }
        self.tx
            .send(Command::Interrupt)
            .await
            .map_err(|_| HarnessError::Closed)
    }

    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError> {
        let mut pending = self.shared.pending.lock();
        match pending.take() {
            Some((id, tx)) if id == request => {
                let _ = tx.send(decision);
                Ok(())
            }
            other => {
                *pending = other;
                Err(HarnessError::UnknownRequest(request))
            }
        }
    }

    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        if mode == PermissionMode::FullAccess && !self.shared.full_access {
            return Err(HarnessError::Unsupported(
                "full access can only be chosen when the session is created",
            ));
        }
        if let Some(floor) = &self.shared.mode_floor {
            let mut floor = floor.lock();
            if !mode.within(*floor) {
                return Err(HarnessError::Unsupported(
                    "a raise above the lowest mode this process has run in",
                ));
            }
            *floor = mode;
        }
        *self.shared.mode.lock() = mode;
        Ok(())
    }

    /// The fake switches plugins in place and remembers the last set (the
    /// replies do not depend on it; tests that need to observe a switch wrap
    /// the driver).
    async fn apply_plugins(&self, set: crate::spi::PluginSet) -> Result<(), HarnessError> {
        *self.shared.plugins.lock() = Some(set);
        Ok(())
    }

    fn confirms_settings(&self) -> bool {
        self.shared.confirms_settings
    }

    async fn set_model(&self, model: CompactString) -> Result<(), HarnessError> {
        if self.shared.restart_settings {
            return Err(HarnessError::Unsupported("set_model"));
        }
        self.shared.settings.lock().0 = Some(model);
        Ok(())
    }

    async fn set_reasoning_effort(
        &self,
        effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        if self.shared.restart_settings {
            return Err(HarnessError::Unsupported("set_reasoning_effort"));
        }
        self.shared.settings.lock().1 = effort;
        Ok(())
    }

    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Close(mode, tx))
            .await
            .map_err(|_| HarnessError::Closed)?;
        rx.await.map_err(|_| HarnessError::Closed)
    }
}

async fn run(
    config: FakeConfig,
    shared: Arc<Shared>,
    mut rx: mpsc::Receiver<Command>,
    sink: EventSink,
    child: Option<fleet_proc::Child>,
) {
    let mut exit_error = None;
    loop {
        let cmd = tokio::select! {
            biased;
            died = child_exit(child.as_ref(), &shared.history_process_exited) => {
                finish(&sink, child.as_ref(), Some(died)).await;
                return;
            }
            cmd = rx.recv() => cmd,
        };
        let Some(cmd) = cmd else { break };
        match cmd {
            Command::Turn(turn, input) => {
                let outcome = tokio::select! {
                    biased;
                    // The harness process died mid-turn: nothing more will
                    // happen in this session, and the daemon sees why.
                    died = child_exit(child.as_ref(), &shared.history_process_exited) => {
                        finish(&sink, child.as_ref(), Some(died)).await;
                        return;
                    }
                    // An interrupt arriving mid-turn ends it.
                    Some(next) = rx.recv() => match next {
                        Command::Interrupt => Ok(TurnOutcome::Interrupted),
                        Command::Close(_mode, reply) => {
                            let _ = reply.send(shared.native.lock().clone());
                            let _ = sink.emit(EventKind::TurnEnded {
                                turn, outcome: TurnOutcome::Interrupted, usage: None,
                            }).await;
                            finish(&sink, child.as_ref(), None).await;
                            return;
                        }
                        Command::Turn(..) | Command::Compact(..) => Err(()),
                    },
                    result = play_turn(config, &shared, &sink, turn, &input) => result,
                };
                shared.busy.store(false, Ordering::Release);
                let Ok(outcome) = outcome else {
                    exit_error = Some("protocol violation: turn started while busy".into());
                    break;
                };
                let usage = Usage {
                    scope: UsageScope::Turn,
                    input_tokens: u64::from(config.chunks),
                    output_tokens: u64::from(config.chunks),
                    ..Usage::default()
                };
                // Proposed plans come right before the turn's end, as Codex's
                // do (the daemon publishes them after it).
                let offers = std::mem::take(&mut *shared.offers.lock());
                if outcome == TurnOutcome::Completed {
                    for request in offers {
                        let _ = sink.emit(EventKind::ApprovalRequested { request }).await;
                    }
                }
                // As if the adapter ended this turn itself: from its end on,
                // the process may still emit output for it.
                let text = input_text(&input);
                let abandoned = text.contains("!abandon");
                let unconfirmed_exit =
                    child.is_none() && text.lines().any(|line| line.trim() == "!unconfirmed-exit");
                if abandoned {
                    shared.needs_fresh.store(true, Ordering::Release);
                }
                if sink
                    .emit_turn_end(turn, outcome, Some(usage), abandoned || unconfirmed_exit)
                    .await
                    .is_err()
                {
                    return;
                }
                let lines = || text.lines().map(str::trim);
                let late_proof: Vec<_> = {
                    let mut held = shared.late_proof.lock();
                    if lines().any(|l| l == "!hold-proof") {
                        Vec::new()
                    } else if lines().any(|l| l == "!drop-proof") {
                        held.pop().into_iter().collect()
                    } else {
                        std::mem::take(&mut *held)
                    }
                };
                if !late_proof.is_empty() {
                    let taken = !lines().any(|l| l == "!drop-proof");
                    let sink = sink.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(LATE_PROOF_DELAY).await;
                        for (echo, item) in late_proof {
                            let _ = sink
                                .send(HarnessEvent::InputSettled {
                                    echo,
                                    item: taken.then_some(item),
                                })
                                .await;
                        }
                    });
                }
                if unconfirmed_exit {
                    let _ = sink
                        .send(HarnessEvent::UnconfirmedExit { error: None })
                        .await;
                    return;
                }
            }
            Command::Compact(turn, instructions) => {
                let played = if config.compact_unresolved {
                    play_unresolved_compaction(&shared, &sink, turn).await
                } else {
                    play_compaction(&sink, turn, instructions.as_deref(), config.compact_delay)
                        .await
                };
                shared.busy.store(false, Ordering::Release);
                if played.is_err() {
                    return;
                }
            }
            Command::Interrupt => {}
            Command::Close(_mode, reply) => {
                let _ = reply.send(shared.native.lock().clone());
                finish(&sink, child.as_ref(), None).await;
                return;
            }
        }
    }
    finish(&sink, child.as_ref(), exit_error).await;
}

/// Resolves when the session's child process (if it has one) is gone, with
/// the failure the daemon is told about. Pending forever without a child.
async fn child_exit(child: Option<&fleet_proc::Child>, confirmed: &AtomicBool) -> String {
    let Some(child) = child else {
        return std::future::pending().await;
    };
    match child.wait().await {
        Ok(status) => {
            confirmed.store(true, Ordering::Release);
            format!("harness process exited unexpectedly ({status})")
        }
        Err(error) => format!("harness process lost: {error}"),
    }
}

/// Stops the child (if any), then reports the end of the session.
async fn finish(sink: &EventSink, child: Option<&fleet_proc::Child>, error: Option<String>) {
    let result = if let Some(child) = child {
        let ladder = ShutdownLadder::default()
            .grace_stdin(Duration::ZERO)
            .grace_term(Duration::from_secs(2));
        child.shutdown(ladder).await.map(|_| ())
    } else {
        Ok(())
    };
    report_shutdown(sink, result, error).await;
}

async fn report_shutdown(sink: &EventSink, result: fleet_proc::Result<()>, error: Option<String>) {
    let confirmed = if let Err(error) = result {
        tracing::debug!(%error, "fake harness child did not stop cleanly");
        false
    } else {
        true
    };
    report_exit(sink, confirmed, error).await;
}

async fn report_exit(sink: &EventSink, confirmed: bool, error: Option<String>) {
    let terminal = if confirmed {
        HarnessEvent::Exited { error }
    } else {
        HarnessEvent::UnconfirmedExit { error }
    };
    let _ = sink.send(terminal).await;
}

/// Plays one turn. Returns the outcome; cancellation (dropping the future)
/// is how interrupts stop it.
/// A compaction whose turn the adapter ends itself while the harness may
/// still run it (see [`FakeConfig::compact_unresolved`]). The flag is set
/// before the turn ends, as the Codex adapter does.
async fn play_unresolved_compaction(
    shared: &Shared,
    sink: &EventSink,
    turn: TurnId,
) -> Result<(), crate::sink::SinkClosed> {
    sink.emit(EventKind::TurnStarted {
        turn,
        provenance: Provenance::Human,
    })
    .await?;
    shared.compact_unresolved.store(true, Ordering::Release);
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Failed {
            message: "the harness did not confirm the compaction".to_owned(),
            retryable: false,
        },
        usage: None,
    })
    .await
}

/// A compaction as a turn (see the module docs, `compact`).
async fn play_compaction(
    sink: &EventSink,
    turn: TurnId,
    instructions: Option<&str>,
    delay: Duration,
) -> Result<(), crate::sink::SinkClosed> {
    sink.emit(EventKind::TurnStarted {
        turn,
        provenance: Provenance::Human,
    })
    .await?;
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    let extra = instructions.map_or(0, |text| u64::try_from(text.len()).unwrap_or(u64::MAX));
    sink.emit(EventKind::Notice {
        notice: fleet_core::event::Notice {
            severity: fleet_core::event::Severity::Info,
            code: "compact_boundary".into(),
            message: "conversation history was compacted".into(),
            limit: None,
            compaction: Some(fleet_core::event::Compaction {
                trigger: fleet_core::event::CompactTrigger::Manual,
                tokens_before: Some(12_000),
                tokens_after: Some(1_500 + extra),
            }),
        },
    })
    .await?;
    sink.emit(EventKind::TurnEnded {
        turn,
        outcome: TurnOutcome::Completed,
        usage: None,
    })
    .await
}

/// Most proofs a `late_proof` fake holds back (see `!hold-proof`).
const MAX_HELD_PROOFS: usize = 64;

/// How long after a prompt's turn end a `late_proof` fake proves its user item.
const LATE_PROOF_DELAY: Duration = Duration::from_millis(200);

async fn play_turn(
    config: FakeConfig,
    shared: &Shared,
    sink: &EventSink,
    turn: TurnId,
    input: &TurnInput,
) -> Result<TurnOutcome, ()> {
    let emit = |kind| sink.emit(kind);
    if emit(EventKind::TurnStarted {
        turn,
        provenance: Provenance::Human,
    })
    .await
    .is_err()
    {
        return Ok(TurnOutcome::Interrupted);
    }
    if config.refuse_implement > 0 && input_text(input) == fleet_core::plan::IMPLEMENT_PROMPT {
        if !config.interval.is_zero() {
            tokio::time::sleep(config.interval).await;
        }
        let retryable = config.refuse_implement > 1;
        return Ok(TurnOutcome::Failed {
            message: if retryable { "timed out" } else { "refused" }.into(),
            retryable,
        });
    }
    let user = if config.late_proof {
        ItemId::new()
    } else {
        input.echo_id()
    };
    let _ = emit(EventKind::ItemUpserted {
        item: Item {
            id: user,
            turn: Some(turn),
            native_id: None,
            parent: None,
            body: ItemBody::Message {
                role: Role::User,
                content: input.content.clone(),
            },
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
    })
    .await;
    // The fake takes every prompt it starts.
    if input.meta.echo().is_some() {
        if config.late_proof {
            // The proof comes after the turn ended (see `late_proof`).
            let mut held = shared.late_proof.lock();
            // fleetd registers this fake, so held proofs stay bounded: the
            // oldest is dropped (never proved) first.
            if held.len() >= MAX_HELD_PROOFS {
                held.remove(0);
            }
            held.push((input.echo_id(), user));
        } else {
            let _ = sink
                .send(HarnessEvent::InputSettled {
                    echo: user,
                    item: Some(user),
                })
                .await;
        }
    }

    for n in 0..config.tools {
        let tool = ItemId::new();
        let mut call = ToolCall {
            name: "Bash".into(),
            kind: ToolKind::Execute,
            title: format!("echo step {n}"),
            input: serde_json::json!({ "command": format!("echo step {n}") }),
            status: ToolStatus::Running,
            output: None,
            output_blob: None,
        };
        let needs_approval =
            config.approval && n == 0 && *shared.mode.lock() == PermissionMode::Ask;
        if needs_approval {
            call.status = ToolStatus::AwaitingApproval;
            let _ = emit(tool_item(tool, turn, &call)).await;
            let request = RequestId::new();
            let (tx, rx) = oneshot::channel();
            *shared.pending.lock() = Some((request, tx));
            let _ = emit(EventKind::ApprovalRequested {
                request: ApprovalRequest {
                    id: request,
                    turn,
                    item: Some(tool),
                    subject: ApprovalSubject::Tool {
                        name: call.name.clone(),
                        tool_kind: call.kind,
                        title: call.title.clone(),
                        input: call.input.clone(),
                    },
                    options: vec![
                        ApprovalOption {
                            id: "allow".into(),
                            label: "Allow".into(),
                            effect: DecisionEffect::AllowOnce,
                        },
                        ApprovalOption {
                            id: "deny".into(),
                            label: "Deny".into(),
                            effect: DecisionEffect::DenyOnce,
                        },
                    ],
                },
            })
            .await;
            let decision = rx.await.unwrap_or(Decision::Cancelled);
            let _ = emit(EventKind::ApprovalResolved {
                request,
                decision: decision.clone(),
            })
            .await;
            let allowed = matches!(&decision, Decision::Selected { effect, .. } if effect.allows());
            if matches!(decision, Decision::Cancelled) {
                return Ok(TurnOutcome::Interrupted);
            }
            if !allowed {
                call.status = ToolStatus::Denied;
                let _ = emit(tool_item(tool, turn, &call)).await;
                continue;
            }
            call.status = ToolStatus::Running;
        }
        let _ = emit(tool_item(tool, turn, &call)).await;
        call.status = ToolStatus::Completed;
        call.output = Some(format!("step {n}"));
        let _ = emit(tool_item(tool, turn, &call)).await;
    }

    let text = input_text(input);
    let mut reply_text = format!("echo: {text}");
    for (delivery, questions) in question_directives(&text) {
        if delivery.is_blocking() {
            match ask(shared, sink, turn, questions).await {
                Some(line) => {
                    let _ = write!(reply_text, "\n[answers -> {line}]");
                }
                None => return Ok(TurnOutcome::Interrupted),
            }
        } else {
            let _ = emit(EventKind::ApprovalRequested {
                request: ApprovalRequest {
                    id: RequestId::new(),
                    turn,
                    item: None,
                    subject: ApprovalSubject::Questions {
                        delivery,
                        questions,
                    },
                    options: Vec::new(),
                },
            })
            .await;
        }
    }
    if text.lines().any(|l| l.trim() == "!exit-plan") {
        match exit_plan(shared, sink, turn).await {
            Some(line) => {
                let _ = write!(reply_text, "\n[exit-plan -> {line}]");
            }
            None => return Ok(TurnOutcome::Interrupted),
        }
    }
    for (n, directive) in tool_directives(&text).into_iter().enumerate() {
        let (name, output) = run_directive(shared, sink, turn, n, directive).await;
        let _ = write!(reply_text, "\n[tool {name} -> {output}]");
    }
    let wait = text.lines().find_map(|l| match l.trim() {
        "!wait" => Some(true),
        "!wait-drop" => Some(false),
        _ => None,
    });
    if let Some(echo) = wait {
        if let Some(ms) = text
            .lines()
            .find_map(|l| l.trim().strip_prefix("!sleep ")?.parse().ok())
        {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        let steered = native_wait(shared, sink, turn, echo).await;
        let _ = write!(reply_text, "\n[steered -> {steered}]");
    }
    if let Some(tasks) = background_directives(&text, &shared.background) {
        // Unbounded: the daemon bounds it, and finds a truncation itself.
        let _ = sink
            .send(HarnessEvent::BackgroundWork {
                tasks,
                truncated: false,
            })
            .await;
    }
    for notice in notice_directives(&text) {
        let _ = emit(EventKind::Notice { notice }).await;
    }
    if let Some(outcome) = ending_directive(&text) {
        if let TurnOutcome::Failed { message, retryable } = &outcome
            && *retryable
            && let Ok(status) = message.parse()
        {
            let _ = sink.send(HarnessEvent::RetryHint { status }).await;
        }
        return Ok(outcome);
    }
    // `!silent`: the turn ends with no assistant reply (after its tools).
    if text.lines().any(|line| line.trim() == "!silent") {
        return Ok(TurnOutcome::Completed);
    }
    let reply = ItemId::new();
    let _ = emit(message_item(reply, turn, String::new())).await;
    let chunks = split_chunks(&reply_text, config.chunks);
    let mut so_far = String::new();
    let schedule = Schedule::start(config.interval);
    for (n, chunk) in chunks.into_iter().enumerate() {
        if config.stamp {
            // Paced on a fixed schedule: a stall does not push later chunks
            // back, they come due at once (see the module docs).
            schedule.sleep_until_due(n).await;
        } else if !config.interval.is_zero() {
            tokio::time::sleep(config.interval).await;
        }
        if config.live {
            // Durable and full-item, like a real adapter's streaming upsert.
            so_far.push_str(&chunk);
            let text = if config.stamp {
                format!("@{} {n}", schedule.stamp(n))
            } else {
                so_far.clone()
            };
            let _ = emit(message_item(reply, turn, text)).await;
        }
        let _ = emit(EventKind::ItemDelta {
            item: reply,
            delta: Delta::Text { text: chunk },
        })
        .await;
    }
    let _ = emit(message_item(reply, turn, reply_text)).await;
    for plan in plan_directives(&text) {
        let item = ItemId::new();
        let _ = emit(EventKind::ItemUpserted {
            item: Item {
                id: item,
                turn: Some(turn),
                body: ItemBody::Plan {
                    entries: Vec::new(),
                    markdown: Some(plan.clone()),
                    explanation: None,
                },
                native_id: None,
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        })
        .await;
        shared.offers.lock().push(ApprovalRequest {
            id: RequestId::new(),
            turn,
            item: Some(item),
            subject: ApprovalSubject::Plan { plan },
            options: fleet_core::plan::options(),
        });
    }
    Ok(TurnOutcome::Completed)
}

/// The plans of the `!plan <json string>` lines of the input, in order.
fn plan_directives(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|line| {
            let json = line.trim().strip_prefix("!plan ")?;
            serde_json::from_str::<String>(json.trim()).ok()
        })
        .filter(|plan| !plan.trim().is_empty())
        .collect()
}

/// The notices the `!notice` lines of `text` ask for. A line whose severity
/// is not one of `error`, `warning` and `info`, or that has no code, says
/// nothing.
fn notice_directives(text: &str) -> Vec<Notice> {
    text.lines()
        .filter_map(|line| {
            if let Some(window) = line.trim().strip_prefix("!limit-allowed ") {
                return Some(allowed_directive(window.trim()));
            }
            if let Some(rest) = line.trim().strip_prefix("!limit ") {
                return limit_directive(rest);
            }
            let rest = line.trim().strip_prefix("!notice ")?;
            let mut words = rest.splitn(3, char::is_whitespace);
            let severity = match words.next()? {
                "error" => Severity::Error,
                "warning" => Severity::Warning,
                "info" => Severity::Info,
                _ => return None,
            };
            let code = words.next().filter(|c| !c.is_empty())?;
            Some(Notice {
                severity,
                code: code.into(),
                message: words.next().unwrap_or_default().trim().to_owned(),
                limit: None,
                compaction: None,
            })
        })
        .collect()
}

/// The notice of a `!limit-allowed <window>` line: an allowed usage event
/// with no usage or reset, as Claude sends when nothing changed.
fn allowed_directive(window: &str) -> Notice {
    Notice {
        severity: Severity::Debug,
        code: "rate_limited".into(),
        message: String::new(),
        limit: Some(fleet_core::event::LimitNotice {
            window: window.into(),
            percent: None,
            resets_at: None,
            change: None,
            kind: None,
        }),
        compaction: None,
    }
}

/// The notice of a `!limit <percent> [resets_at]` line.
fn limit_directive(rest: &str) -> Option<Notice> {
    let mut words = rest.split_whitespace();
    let percent: u8 = words.next()?.parse().ok()?;
    let resets_at = words.next().and_then(|w| w.parse().ok());
    let full = percent >= 100;
    Some(Notice {
        severity: if full {
            Severity::Error
        } else {
            Severity::Warning
        },
        code: "rate_limited".into(),
        message: if full {
            "You have reached your usage limit".to_owned()
        } else {
            format!("Approaching your usage limit ({percent}% used)")
        },
        limit: Some(fleet_core::event::LimitNotice {
            window: "five_hour".into(),
            percent: Some(percent.min(100)),
            resets_at,
            change: None,
            kind: None,
        }),
        compaction: None,
    })
}

/// The outcome the first `!fail`, `!fail-retry` or `!interrupt` line of
/// `text` asks for.
fn ending_directive(text: &str) -> Option<TurnOutcome> {
    text.lines().find_map(|line| {
        let line = line.trim();
        if line == "!interrupt" {
            return Some(TurnOutcome::Interrupted);
        }
        let (retryable, message) = match line.strip_prefix("!fail-retry") {
            Some(rest) => (true, rest),
            None => (false, line.strip_prefix("!fail")?),
        };
        // `!failure` is not a directive.
        if !(message.is_empty() || message.starts_with(char::is_whitespace)) {
            return None;
        }
        Some(TurnOutcome::Failed {
            message: message.trim().to_owned(),
            retryable,
        })
    })
}

/// Applies the `!background` lines of `text` to `set`; the new set when any
/// line changed it.
fn background_directives(
    text: &str,
    set: &Mutex<Vec<BackgroundTask>>,
) -> Option<Vec<BackgroundTask>> {
    let mut set = set.lock();
    let mut changed = false;
    for (rest, anonymous) in text.lines().filter_map(|l| {
        let l = l.trim();
        l.strip_prefix("!background-norun ")
            .map(|rest| (rest, true))
            .or_else(|| l.strip_prefix("!background ").map(|rest| (rest, false)))
    }) {
        let rest = rest.trim();
        if rest == "clear" {
            changed |= !set.is_empty();
            set.clear();
            continue;
        }
        let (kind, description) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
        let kind = match kind {
            "shell" => BackgroundKind::Shell,
            "agent" => BackgroundKind::Agent,
            "workflow" => BackgroundKind::Workflow,
            _ => BackgroundKind::Other,
        };
        // Ids repeat once the set clears (as a harness may reuse them);
        // each task is a run of its own.
        let id = format!("bg-{}", set.len() + 1);
        let mut task = BackgroundTask::new(id, kind, description);
        // `!background-norun` reports no run identity (as a harness that
        // gives none).
        if !anonymous {
            task.run = Some(fleet_core::ItemId::new().to_string().into());
        }
        set.push(task);
        changed = true;
    }
    changed.then(|| set.clone())
}

/// The `!ask` and `!ask-async` lines of the input, in order.
fn question_directives(text: &str) -> Vec<(QuestionDelivery, Vec<Question>)> {
    text.lines()
        .filter_map(|line| {
            let line = line.trim();
            let (delivery, json) = match line.strip_prefix("!ask-async ") {
                Some(json) => (QuestionDelivery::Async, json),
                None => (QuestionDelivery::Blocking, line.strip_prefix("!ask ")?),
            };
            let questions: Vec<Question> = serde_json::from_str(json.trim()).ok()?;
            (!questions.is_empty()).then_some((delivery, questions))
        })
        .collect()
}

/// Asks `questions` and waits for the answer: `answers_line` of what was
/// answered, or `None` when the request was withdrawn.
async fn ask(
    shared: &Shared,
    sink: &EventSink,
    turn: TurnId,
    questions: Vec<Question>,
) -> Option<String> {
    let subject = ApprovalSubject::Questions {
        delivery: QuestionDelivery::Blocking,
        questions,
    };
    match request_blocking(shared, sink, turn, subject, Vec::new()).await {
        Decision::Answers { answers } => Some(fleet_core::question::answers_line(&answers)),
        Decision::Answered { text } => Some(text),
        Decision::Selected { option, .. } => Some(option.to_string()),
        Decision::Cancelled => None,
    }
}

/// Asks for `subject` and waits for the decision (`Cancelled` when withdrawn).
async fn request_blocking(
    shared: &Shared,
    sink: &EventSink,
    turn: TurnId,
    subject: ApprovalSubject,
    options: Vec<ApprovalOption>,
) -> Decision {
    let request = RequestId::new();
    let (tx, rx) = oneshot::channel();
    *shared.pending.lock() = Some((request, tx));
    let _ = sink
        .emit(EventKind::ApprovalRequested {
            request: ApprovalRequest {
                id: request,
                turn,
                item: None,
                subject,
                options,
            },
        })
        .await;
    let decision = rx.await.unwrap_or(Decision::Cancelled);
    let _ = sink
        .emit(EventKind::ApprovalResolved {
            request,
            decision: decision.clone(),
        })
        .await;
    decision
}

/// Asks to leave plan mode the way Claude's `ExitPlanMode` does (a blocking
/// tool permission, whatever the mode): `<option>[: <message>]` of the
/// answer, or `None` when the request was withdrawn.
async fn exit_plan(shared: &Shared, sink: &EventSink, turn: TurnId) -> Option<String> {
    let subject = ApprovalSubject::Tool {
        name: "ExitPlanMode".into(),
        tool_kind: ToolKind::Other,
        title: "ExitPlanMode".into(),
        input: serde_json::json!({ "plan": "the plan" }),
    };
    let options = vec![
        ApprovalOption {
            id: "allow".into(),
            label: "Allow".into(),
            effect: DecisionEffect::AllowOnce,
        },
        ApprovalOption {
            id: "deny".into(),
            label: "Deny".into(),
            effect: DecisionEffect::DenyOnce,
        },
    ];
    match request_blocking(shared, sink, turn, subject, options).await {
        Decision::Selected {
            option,
            message: Some(m),
            ..
        } => Some(format!("{option}: {m}")),
        Decision::Selected { option, .. } => Some(option.to_string()),
        Decision::Cancelled => None,
        other => Some(format!("{other:?}")),
    }
}

/// Sits in a native wait tool call (like Codex's `collab_wait`) until the turn
/// is steered, then echoes each steered message as a user message (as Codex
/// does once the agent reads it): the steered text, one message per line.
async fn native_wait(shared: &Shared, sink: &EventSink, turn: TurnId, echo: bool) -> String {
    let id = ItemId::new();
    let mut call = ToolCall {
        name: fleet_core::event::NATIVE_WAIT_TOOL.into(),
        kind: ToolKind::Other,
        title: "wait".into(),
        input: serde_json::json!({ "tool": "wait" }),
        status: ToolStatus::Running,
        output: None,
        output_blob: None,
    };
    let _ = sink.emit(tool_item(id, turn, &call)).await;
    let steered = loop {
        let mut taken = std::mem::take(&mut *shared.steered.lock());
        taken.retain(|steer| steer.report.is_none_or(|(owner, _)| owner == turn));
        if !taken.is_empty() {
            break taken;
        }
        shared.steer_arrived.notified().await;
    };
    call.status = ToolStatus::Completed;
    call.output = Some("wait over".into());
    let _ = sink.emit(tool_item(id, turn, &call)).await;
    // Codex echoes a steer as a user message once the agent reads it.
    for input in &steered {
        let id = input.echo.unwrap_or_default();
        if !echo {
            // Read but never echoed: no item stands for it.
            if let Some(echo) = input.echo {
                let _ = sink
                    .send(HarnessEvent::InputSettled { echo, item: None })
                    .await;
            }
            continue;
        }
        if let Some((turn, steer)) = input.report {
            let _ = sink.send(HarnessEvent::SteerEcho { turn, steer }).await;
        }
        let _ = sink
            .emit(EventKind::ItemUpserted {
                item: Item {
                    id,
                    turn: Some(turn),
                    native_id: None,
                    parent: None,
                    body: ItemBody::Message {
                        role: Role::User,
                        content: vec![ContentBlock::Text {
                            text: input.text.clone(),
                        }],
                    },
                    order: None,
                    created_at: None,
                    source: None,
                    hosted_message_id: None,
                },
            })
            .await;
        if let Some(echo) = input.echo {
            let _ = sink
                .send(HarnessEvent::InputSettled {
                    echo,
                    item: Some(id),
                })
                .await;
        }
    }
    steered
        .into_iter()
        .map(|input| input.text)
        .collect::<Vec<_>>()
        .join("\n")
}

/// One `!tool <name> <json>` line of the input.
struct Directive<'a> {
    name: &'a str,
    /// The argument text; parsed when the directive runs.
    args: &'a str,
}

/// The `!tool` directives of `text`, in order.
fn tool_directives(text: &str) -> Vec<Directive<'_>> {
    text.lines()
        .filter_map(|line| {
            let rest = line.trim().strip_prefix("!tool ")?.trim_start();
            let (name, args) = rest
                .split_once(char::is_whitespace)
                .map_or((rest, "{}"), |(n, a)| (n, a.trim()));
            (!name.is_empty()).then_some(Directive { name, args })
        })
        .collect()
}

/// Runs one directive: emits its tool call item (running, then final) and
/// returns `(tool name, output text)`.
async fn run_directive(
    shared: &Shared,
    sink: &EventSink,
    turn: TurnId,
    n: usize,
    directive: Directive<'_>,
) -> (String, String) {
    let args: Result<serde_json::Value, _> = serde_json::from_str(directive.args);
    let item = ItemId::new();
    let mut call = ToolCall {
        name: directive.name.into(),
        kind: ToolKind::Fleet,
        title: directive.name.to_owned(),
        input: args.as_ref().cloned().unwrap_or(serde_json::Value::Null),
        status: ToolStatus::Running,
        output: None,
        output_blob: None,
    };
    let _ = sink.emit(tool_item(item, turn, &call)).await;
    let out = match (&shared.tools, args) {
        (_, Err(e)) => ToolOutput::error(format!("invalid tool arguments: {e}")),
        (None, _) => ToolOutput::error("fleet tools are not available in this session"),
        (Some(host), Ok(args)) => {
            let ctx = ToolCallCtx {
                turn: Some(turn),
                item: Some(item),
                native_call_id: Some(format!("fake-call-{n}").into()),
            };
            host.call(ctx, directive.name, args).await
        }
    };
    call.status = if out.is_error {
        ToolStatus::Failed
    } else {
        ToolStatus::Completed
    };
    call.output = Some(out.text.clone());
    let _ = sink.emit(tool_item(item, turn, &call)).await;
    (directive.name.to_owned(), out.text)
}

fn tool_item(id: ItemId, turn: TurnId, call: &ToolCall) -> EventKind {
    EventKind::ItemUpserted {
        item: Item {
            id,
            turn: Some(turn),
            native_id: None,
            parent: None,
            body: ItemBody::ToolCall(call.clone()),
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
    }
}

fn message_item(id: ItemId, turn: TurnId, text: String) -> EventKind {
    EventKind::ItemUpserted {
        item: Item {
            id,
            turn: Some(turn),
            native_id: None,
            parent: None,
            body: ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text { text }],
            },
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        },
    }
}

/// When each chunk of a stamped turn is due: chunk `n` at `(n + 1) *
/// interval` after the schedule started, in both monotonic time (for pacing)
/// and wall-clock microseconds (for the stamp).
struct Schedule {
    origin: tokio::time::Instant,
    origin_micros: u128,
    interval: Duration,
}

impl Schedule {
    fn start(interval: Duration) -> Self {
        Self {
            origin: tokio::time::Instant::now(),
            origin_micros: unix_micros(),
            interval,
        }
    }

    fn due_after(&self, n: usize) -> Duration {
        self.interval
            .saturating_mul(u32::try_from(n + 1).unwrap_or(u32::MAX))
    }

    /// Returns at once if chunk `n` is already due.
    async fn sleep_until_due(&self, n: usize) {
        if !self.interval.is_zero() {
            tokio::time::sleep_until(self.origin + self.due_after(n)).await;
        }
    }

    /// The wall-clock microsecond chunk `n` was due. With no interval nothing
    /// is scheduled, so it is "now".
    fn stamp(&self, n: usize) -> u128 {
        if self.interval.is_zero() {
            unix_micros()
        } else {
            self.origin_micros + self.due_after(n).as_micros()
        }
    }
}

/// Microseconds since the Unix epoch (wall clock, comparable across
/// processes on one machine).
fn unix_micros() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros())
}

fn input_text(input: &TurnInput) -> String {
    input
        .content
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn is_compact_command(text: &str) -> bool {
    text.split_whitespace()
        .next()
        .is_some_and(|command| command.eq_ignore_ascii_case("/compact"))
}

/// Splits `text` into `n` roughly equal chunks on char boundaries.
fn split_chunks(text: &str, n: u32) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let n = usize::try_from(n.max(1))
        .unwrap_or(1)
        .min(chars.len().max(1));
    let size = chars.len().div_ceil(n).max(1);
    chars.chunks(size).map(|c| c.iter().collect()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::{EventStream, channel};
    use fleet_core::SessionId;
    #[cfg(unix)]
    use fleet_proc::Supervisor;

    async fn open(agent: &str) -> (Arc<dyn HarnessSession>, EventStream) {
        let (sink, stream) = channel(256);
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Fake, "/tmp".into());
        spec.harness.agent = Some(agent.into());
        let session = FakeDriver::default().open(spec, sink).await.unwrap();
        (session, stream)
    }

    async fn collect_until_turn_end(stream: &mut EventStream) -> Vec<EventKind> {
        let mut out = Vec::new();
        while let Some(ev) = stream.recv().await {
            if let HarnessEvent::Event(kind) = ev {
                let done = matches!(kind, EventKind::TurnEnded { .. });
                out.push(kind);
                if done {
                    break;
                }
            }
        }
        out
    }

    /// An input whose authority epoch moved is refused at the commit point,
    /// with nothing started or emitted; a current epoch goes through
    ///.
    #[tokio::test]
    async fn a_moved_authority_epoch_refuses_a_turn_and_a_steer() {
        use std::sync::atomic::AtomicU64;
        let (session, mut stream) = open("fake:steer=1,tools=1,approval=1").await;
        let counter = Arc::new(AtomicU64::new(0));
        let stale = AuthorityEpoch::now(Arc::clone(&counter));
        counter.fetch_add(1, Ordering::SeqCst);
        let refused = session
            .start_turn_checked(
                TurnId::new(),
                TurnInput::text("refused"),
                Some(stale.clone()),
            )
            .await;
        assert!(
            matches!(refused, Err(HarnessError::AuthorityChanged)),
            "{refused:?}"
        );
        assert!(session.parkable(), "no turn started");
        let mut nothing = Vec::new();
        assert_eq!(stream.drain_into(&mut nothing, 16), 0, "nothing emitted");

        // A current epoch starts the turn (held at its approval).
        let turn = TurnId::new();
        session
            .start_turn_checked(
                turn,
                TurnInput::text("allowed"),
                Some(AuthorityEpoch::now(Arc::clone(&counter))),
            )
            .await
            .unwrap();
        while let Some(ev) = stream.recv().await {
            if matches!(ev, HarnessEvent::Event(EventKind::ApprovalRequested { .. })) {
                break;
            }
        }
        let refused = session
            .steer_checked(TurnInput::text("refused steer"), Some(stale))
            .await;
        assert!(
            matches!(refused, Err(HarnessError::AuthorityChanged)),
            "{refused:?}"
        );
        session
            .steer_checked(
                TurnInput::text("allowed steer"),
                Some(AuthorityEpoch::now(Arc::clone(&counter))),
            )
            .await
            .unwrap();
        session.interrupt().await.unwrap();
    }

    #[tokio::test]
    async fn turn_streams_reply_and_ends_once() {
        let (session, mut stream) = open("fake:chunks=3").await;
        let turn = TurnId::new();
        session
            .start_turn(turn, TurnInput::text("hi there"))
            .await
            .unwrap();
        let events = collect_until_turn_end(&mut stream).await;
        assert!(matches!(events[0], EventKind::TurnStarted { turn: t, .. } if t == turn));
        // Deltas may be coalesced or superseded by the final upsert; the
        // last assistant message carries the full reply.
        let reply = events.iter().rev().find_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    Item {
                        body:
                            ItemBody::Message {
                                role: Role::Assistant,
                                content,
                            },
                        ..
                    },
            } => Some(content.clone()),
            _ => None,
        });
        assert_eq!(
            reply,
            Some(vec![ContentBlock::Text {
                text: "echo: hi there".into()
            }])
        );
        assert!(matches!(
            events.last(),
            Some(EventKind::TurnEnded {
                outcome: TurnOutcome::Completed,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn approval_round_trip() {
        let (session, mut stream) = open("fake:tools=1,approval=1").await;
        session
            .start_turn(TurnId::new(), TurnInput::text("x"))
            .await
            .unwrap();
        let request = loop {
            if let Some(HarnessEvent::Event(EventKind::ApprovalRequested { request })) =
                stream.recv().await
            {
                break request;
            }
        };
        session
            .respond(
                request.id,
                Decision::Selected {
                    option: "allow".into(),
                    effect: DecisionEffect::AllowOnce,
                    message: None,
                },
            )
            .await
            .unwrap();
        let events = collect_until_turn_end(&mut stream).await;
        assert!(
            events
                .iter()
                .any(|e| matches!(e, EventKind::ApprovalResolved { .. }))
        );
        assert!(events.iter().any(|e| matches!(
            e,
            EventKind::ItemUpserted {
                item: Item {
                    body: ItemBody::ToolCall(ToolCall {
                        status: ToolStatus::Completed,
                        ..
                    }),
                    ..
                }
            }
        )));
    }

    #[tokio::test]
    async fn interrupt_during_approval_ends_turn_interrupted() {
        let (session, mut stream) = open("fake:tools=1,approval=1").await;
        session
            .start_turn(TurnId::new(), TurnInput::text("x"))
            .await
            .unwrap();
        loop {
            if let Some(HarnessEvent::Event(EventKind::ApprovalRequested { .. })) =
                stream.recv().await
            {
                break;
            }
        }
        session.interrupt().await.unwrap();
        let events = collect_until_turn_end(&mut stream).await;
        assert!(matches!(
            events.last(),
            Some(EventKind::TurnEnded {
                outcome: TurnOutcome::Interrupted,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn in_process_turn_can_report_a_local_end_and_unconfirmed_exit() {
        let (session, mut stream) = open("fake:").await;
        let turn = TurnId::new();
        session
            .start_turn(turn, TurnInput::text("!unconfirmed-exit"))
            .await
            .unwrap();
        loop {
            match stream.recv().await.unwrap() {
                HarnessEvent::LocalTurnEnd { turn: ended, .. } => {
                    assert_eq!(ended, turn);
                    break;
                }
                HarnessEvent::Event(EventKind::TurnEnded { .. }) => panic!("expected a local end"),
                _ => {}
            }
        }
        assert_eq!(
            stream.recv().await,
            Some(HarnessEvent::UnconfirmedExit { error: None })
        );
        assert_eq!(stream.recv().await, None);
    }

    #[tokio::test]
    async fn a_failed_shutdown_is_an_unconfirmed_exit() {
        let (sink, mut stream) = crate::sink::channel(1);
        report_shutdown(
            &sink,
            Err(fleet_proc::ProcError::Unsupported("synthetic stop")),
            Some("synthetic stop error".to_owned()),
        )
        .await;
        assert_eq!(
            stream.recv().await,
            Some(HarnessEvent::UnconfirmedExit {
                error: Some("synthetic stop error".to_owned())
            })
        );
    }

    #[tokio::test]
    async fn close_emits_exited_and_returns_native_ref() {
        let (session, mut stream) = open("fake:").await;
        let native = session.close(CloseMode::Park).await.unwrap();
        assert!(native.id.unwrap().starts_with("fake-"));
        assert_eq!(
            stream.recv().await,
            Some(HarnessEvent::Exited { error: None })
        );
    }

    /// A host that answers `ping` and records every call.
    #[derive(Debug, Default)]
    struct EchoHost {
        calls: Mutex<Vec<(ToolCallCtx, String, serde_json::Value)>>,
    }

    #[async_trait]
    impl ToolHost for EchoHost {
        fn tools(&self) -> Vec<crate::tools::ToolDef> {
            Vec::new()
        }

        async fn call(&self, ctx: ToolCallCtx, name: &str, args: serde_json::Value) -> ToolOutput {
            self.calls.lock().push((ctx, name.to_owned(), args));
            if name == "boom" {
                ToolOutput::error("exploded")
            } else {
                ToolOutput::ok(format!("pong {name}"))
            }
        }
    }

    async fn open_with_tools(host: Arc<EchoHost>) -> (Arc<dyn HarnessSession>, EventStream) {
        let (sink, stream) = channel(256);
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Fake, "/tmp".into());
        spec.tools = Some(crate::tools::InjectedTools { host, http: None });
        let session = FakeDriver::default().open(spec, sink).await.unwrap();
        (session, stream)
    }

    #[tokio::test]
    async fn tool_directives_call_the_host_in_order_and_report_outputs() {
        let host = Arc::new(EchoHost::default());
        let (session, mut stream) = open_with_tools(Arc::clone(&host)).await;
        let turn = TurnId::new();
        let input = "hello\n!tool a {\"x\":1}\n  !tool boom\n!tool b not-json\nbye";
        session
            .start_turn(turn, TurnInput::text(input))
            .await
            .unwrap();
        let events = collect_until_turn_end(&mut stream).await;

        let calls = host.calls.lock();
        let names: Vec<_> = calls.iter().map(|(_, n, _)| n.as_str()).collect();
        assert_eq!(names, ["a", "boom"], "invalid JSON is not called");
        assert_eq!(calls[0].2, serde_json::json!({"x": 1}));
        assert_eq!(calls[1].2, serde_json::json!({}), "no arguments = {{}}");
        assert_eq!(calls[0].0.turn, Some(turn));
        assert!(calls[0].0.item.is_some());
        assert_eq!(calls[0].0.native_call_id.as_deref(), Some("fake-call-0"));

        // Each directive: a running item then a final one, same item id.
        let finals: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                EventKind::ItemUpserted {
                    item:
                        Item {
                            id,
                            body: ItemBody::ToolCall(c),
                            ..
                        },
                } if c.kind == ToolKind::Fleet && c.status.is_terminal() => {
                    Some((*id, c.name.to_string(), c.status, c.output.clone()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(finals.len(), 3);
        assert_eq!(finals[0].2, ToolStatus::Completed);
        assert_eq!(finals[1].2, ToolStatus::Failed);
        assert_eq!(finals[1].3.as_deref(), Some("exploded"));
        assert_eq!(finals[2].2, ToolStatus::Failed);
        assert!(
            finals[2]
                .3
                .as_deref()
                .unwrap()
                .starts_with("invalid tool arguments")
        );
        assert_eq!(calls[0].0.item, Some(finals[0].0));

        let reply = events
            .iter()
            .rev()
            .find_map(|e| match e {
                EventKind::ItemUpserted {
                    item:
                        Item {
                            body:
                                ItemBody::Message {
                                    role: Role::Assistant,
                                    content,
                                },
                            ..
                        },
                } => Some(content.clone()),
                _ => None,
            })
            .unwrap();
        let ContentBlock::Text { text } = &reply[0] else {
            panic!("text reply")
        };
        assert!(text.starts_with("echo: hello\n"), "{text}");
        assert!(text.contains("[tool a -> pong a]"), "{text}");
        assert!(text.contains("[tool boom -> exploded]"), "{text}");
    }

    #[tokio::test]
    async fn tool_directives_without_injected_tools_fail_cleanly() {
        let (session, mut stream) = open("fake:").await;
        session
            .start_turn(TurnId::new(), TurnInput::text("!tool anything {}"))
            .await
            .unwrap();
        let events = collect_until_turn_end(&mut stream).await;
        assert!(events.iter().any(|e| matches!(
            e,
            EventKind::ItemUpserted {
                item: Item {
                    body: ItemBody::ToolCall(ToolCall {
                        status: ToolStatus::Failed,
                        ..
                    }),
                    ..
                }
            }
        )));
        assert!(matches!(
            events.last(),
            Some(EventKind::TurnEnded {
                outcome: TurnOutcome::Completed,
                ..
            })
        ));
    }

    /// The stamps of the durable assistant upserts in `events`.
    fn stamps_of(events: &[EventKind]) -> Vec<u128> {
        events
            .iter()
            .filter_map(|e| match e {
                EventKind::ItemUpserted {
                    item:
                        Item {
                            body:
                                ItemBody::Message {
                                    role: Role::Assistant,
                                    content,
                                },
                            ..
                        },
                } => match content.first() {
                    Some(ContentBlock::Text { text }) => text
                        .strip_prefix('@')
                        .and_then(|t| t.split(' ').next())
                        .and_then(|t| t.parse().ok()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn live_stamped_chunks_emit_durable_timestamped_upserts() {
        let (session, mut stream) = open("fake:chunks=4,live=1,stamp=1").await;
        let before = unix_micros();
        session
            .start_turn(TurnId::new(), TurnInput::text("some prompt text"))
            .await
            .unwrap();
        let events = collect_until_turn_end(&mut stream).await;
        let stamps = stamps_of(&events);
        assert_eq!(stamps.len(), 4, "one durable stamped upsert per chunk");
        assert!(stamps.iter().all(|t| *t >= before && *t <= unix_micros()));
        assert!(stamps.is_sorted());
    }

    #[tokio::test]
    async fn stamps_are_the_scheduled_times_so_a_stall_counts_against_every_delayed_event() {
        // A sink that nobody reads for longer than the whole turn should
        // take. Its four slots take the turn's opening events and the first
        // chunk, so the session stalls inside the chunk loop.
        let (sink, mut stream) = channel(4);
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Fake, "/tmp".into());
        spec.harness.agent = Some("fake:chunks=4,interval_ms=50,live=1,stamp=1".into());
        let session = FakeDriver::default().open(spec, sink).await.unwrap();
        let before = unix_micros();
        session
            .start_turn(TurnId::new(), TurnInput::text("some prompt text"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        let received_at = unix_micros();
        let events = collect_until_turn_end(&mut stream).await;
        let stamps = stamps_of(&events);
        assert_eq!(stamps.len(), 4);
        // Due 50, 100, 150, 200 ms after the turn began, whatever the stall:
        // exact steps, and all of them long before they were received.
        assert!(
            stamps.windows(2).all(|w| w[1] - w[0] == 50_000),
            "{stamps:?}"
        );
        assert!(stamps[0] >= before + 50_000, "{stamps:?}");
        assert!(
            received_at - stamps[3] >= 100_000,
            "the stall shows as latency on the last event: {stamps:?}"
        );
    }

    #[cfg(any(unix, windows))]
    async fn open_proc(agent: &str, sup: &Supervisor) -> (Arc<dyn HarnessSession>, EventStream) {
        let (sink, stream) = channel(256);
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Fake, std::env::temp_dir());
        spec.harness.agent = Some(agent.into());
        let driver = FakeDriver::default().with_supervisor(sup.clone());
        let session = driver.open(spec, sink).await.unwrap();
        (session, stream)
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn proc_sessions_hold_a_supervised_child_until_closed() {
        let sup = Supervisor::new();
        let (session, mut stream) = open_proc("fake:proc=1", &sup).await;
        assert_eq!(sup.live_count(), 1, "one child per live session");
        // A turn works as usual with a child attached.
        session
            .start_turn(TurnId::new(), TurnInput::text("hi"))
            .await
            .unwrap();
        collect_until_turn_end(&mut stream).await;
        session.close(CloseMode::Stop).await.unwrap();
        loop {
            match stream.recv().await {
                Some(HarnessEvent::Exited { error }) => {
                    assert_eq!(error, None);
                    break;
                }
                Some(_) => {}
                None => panic!("stream ended without Exited"),
            }
        }
        assert_eq!(sup.live_count(), 0, "the child is gone after close");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_proc_child_exits_when_stdin_closes() {
        let sup = Supervisor::new();
        let policy = EnvPolicy::allowlist(
            fleet_proc::SAFE_ENV_ALLOWLIST
                .iter()
                .copied()
                .chain(["SYSTEMROOT", "WINDIR"]),
        )
        .remove("PATH");
        let (spawn_spec, program) = windows_fake_child_spec(SessionId::new(), policy).unwrap();
        assert_eq!(program, "findstr.exe");
        let mut child = sup.spawn(spawn_spec).unwrap();
        assert_eq!(sup.live_count(), 1);
        let stdin = child.take_stdin().expect("piped stdin");
        assert_eq!(sup.live_count(), 1);
        drop(stdin);
        let exit = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("child exits promptly after stdin closes")
            .expect("reap child");
        let _ = exit;
        drop(child);
        assert_eq!(sup.live_count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn history_exit_proof_requires_a_successful_wait() {
        let supervisor = Supervisor::new();
        let child = supervisor.spawn(SpawnSpec::new("true")).unwrap();
        let confirmed = AtomicBool::new(false);
        let outcome =
            tokio::time::timeout(Duration::from_secs(5), child_exit(Some(&child), &confirmed))
                .await
                .unwrap();
        assert!(outcome.contains("exited unexpectedly"));
        assert!(confirmed.load(Ordering::Acquire));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_dying_child_ends_the_session_with_an_error() {
        let sup = Supervisor::new();
        let (_session, mut stream) = open_proc("fake:proc=1", &sup).await;
        let pid = sup.children()[0].pid;
        let killed = std::process::Command::new("kill")
            .args(["-9", &pid.to_string()])
            .status()
            .unwrap();
        assert!(killed.success());
        let error = loop {
            match tokio::time::timeout(Duration::from_secs(10), stream.recv())
                .await
                .expect("exit reported")
            {
                Some(HarnessEvent::Exited { error }) => break error,
                Some(_) => {}
                None => panic!("stream ended without Exited"),
            }
        };
        assert!(
            error.is_some_and(|e| e.contains("exited unexpectedly")),
            "crash is reported as an error"
        );
        assert_eq!(sup.live_count(), 0);
    }

    #[test]
    fn agent_overrides_parse() {
        let c = FakeConfig::default().with_agent_overrides(Some(
            "fake:chunks=9,interval_ms=7,tools=2,approval=1,live=1,stamp=1,proc=1,restart_settings=1,commands=1,dollar=1,resume=0,plan=1,steer=1,sticky_mode=1,preflight_compact=1,x=1",
        ));
        assert_eq!(
            c,
            FakeConfig {
                chunks: 9,
                interval: Duration::from_millis(7),
                tools: 2,
                approval: true,
                live: true,
                stamp: true,
                proc: true,
                restart_settings: true,
                commands: true,
                dollar: true,
                resume: false,
                fork: true,
                compact: true,
                compact_delay: Duration::ZERO,
                compact_unresolved: false,
                preflight_compact: true,
                plan: true,
                refuse_implement: 0,
                steer: true,
                sticky_mode: true,
                ambiguous_implement: 0,
                busy_implement: 0,
                stale_steers: 0,
                confirms_settings: false,
                keeps_settings: false,
                late_proof: false,
            }
        );
        assert_eq!(split_chunks("abcdef", 4), vec!["ab", "cd", "ef"]);
        assert_eq!(split_chunks("", 3), vec![] as Vec<String>);
    }

    /// `chunks` is an upper bound: a short reply is a short turn however many
    /// chunks were asked for, and only a reply of at least that many
    /// characters fills them. Tests that need a long turn (the kill drills)
    /// rely on this and pad their prompts; it does not depend on timing.
    #[test]
    fn chunks_are_capped_by_the_reply_length() {
        assert_eq!(split_chunks("echo: short", 4000).len(), "echo: short".len());
        let padded = "x".repeat(4000);
        assert_eq!(split_chunks(&padded, 4000).len(), 4000);
        assert_eq!(split_chunks(&padded, 40).len(), 40);
    }
}
