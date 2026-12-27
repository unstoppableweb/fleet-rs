//! Daemon configuration and on-disk layout under `$FLEET_HOME`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Environment variable overriding the data root.
pub const FLEET_HOME_ENV: &str = "FLEET_HOME";

/// The validated Canopy web origin accepted by fleetd's `[canopy]` section.
pub type CanopyOrigin = fleet_canopy::Origin;

/// Every path the daemon owns, derived from the data root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Paths {
    /// Data root (`$FLEET_HOME`, default `~/.fleet`).
    pub home: PathBuf,
    /// Runtime dir (0700): socket, discovery file, token, child registry.
    pub run_dir: PathBuf,
    /// Unix socket the daemon listens on.
    #[cfg(not(windows))]
    pub socket: PathBuf,
    /// Persisted Windows named-pipe path file (`run/pipe-name`).
    #[cfg(windows)]
    pub pipe_name: PathBuf,
    /// Discovery descriptor (`daemon.json`).
    pub discovery: PathBuf,
    /// Auth token file (0600).
    pub token: PathBuf,
    /// Bearer token of the opt-in HTTP MCP endpoint (0600, fresh per run).
    pub mcp_token: PathBuf,
    /// SQLite database.
    pub db: PathBuf,
    /// Bare mirrors, one per project.
    pub repos: PathBuf,
    /// Worktree checkouts (`worktrees/<project-slug>/<worktree-slug>`).
    pub worktrees: PathBuf,
    /// Quarantine for removed checkouts awaiting deletion.
    pub trash: PathBuf,
    /// Content-addressed blobs.
    pub blobs: PathBuf,
    /// Files attached to messages, one folder per session
    /// (`crate::attachments`).
    pub attachments: PathBuf,
    /// Plugin roots.
    pub plugins: PathBuf,
    /// Fleet-owned credential vault (checked separately; never follows symlinks).
    pub secrets: PathBuf,
    /// Logs.
    pub logs: PathBuf,
}

impl Paths {
    /// Layout under `home`.
    #[must_use]
    pub fn new(home: impl Into<PathBuf>) -> Self {
        let home = home.into();
        let run_dir = home.join("run");
        #[cfg(windows)]
        let pipe_name = run_dir.join(crate::server::win_pipe::PIPE_NAME_FILE);
        #[cfg(not(windows))]
        let socket = run_dir.join("fleetd.sock");
        Self {
            #[cfg(not(windows))]
            socket,
            #[cfg(windows)]
            pipe_name,
            discovery: run_dir.join("daemon.json"),
            token: run_dir.join("token"),
            mcp_token: run_dir.join("mcp.token"),
            run_dir,
            db: home.join("fleet.db"),
            repos: home.join("repos"),
            worktrees: home.join("worktrees"),
            trash: home.join("trash"),
            blobs: home.join("blobs"),
            attachments: home.join("attachments"),
            plugins: home.join("plugins"),
            secrets: home.join("secrets"),
            logs: home.join("logs"),
            home,
        }
    }

    /// Resolves the data root: `$FLEET_HOME`, else `~/.fleet`.
    #[must_use]
    pub fn resolve(explicit: Option<&Path>) -> Self {
        if let Some(home) = explicit {
            return Self::new(home);
        }
        if let Some(home) = std::env::var_os(FLEET_HOME_ENV).filter(|v| !v.is_empty()) {
            return Self::new(PathBuf::from(home));
        }
        let base = directories::BaseDirs::new()
            .map_or_else(|| PathBuf::from("."), |d| d.home_dir().to_path_buf());
        Self::new(base.join(".fleet"))
    }

    /// Base directories created before services start, parents first.
    /// The vault creates and checks `secrets` separately, refusing symlinks
    /// rather than following them to tighten permissions.
    #[must_use]
    pub fn private_dirs(&self) -> [&Path; 9] {
        [
            &self.home,
            &self.run_dir,
            &self.repos,
            &self.worktrees,
            &self.trash,
            &self.blobs,
            &self.attachments,
            &self.plugins,
            &self.logs,
        ]
    }

    /// Creates the data root and its base directories with mode `0700`
    /// (the database, logs, mirrors and checkouts must not be readable by
    /// other users), and tightens any that already exist with looser bits.
    ///
    /// Call this before anything else writes under the root (logging, the
    /// store). Idempotent.
    ///
    /// # Errors
    ///
    /// The first directory that cannot be created or chmod-ed.
    pub fn create_private_dirs(&self) -> std::io::Result<()> {
        for dir in self.private_dirs() {
            #[cfg(windows)]
            if dir == self.attachments {
                continue;
            }
            create_private_dir(dir)?;
        }
        crate::attachments::Directory::prepare_root(&self.home)?;
        Ok(())
    }

    /// Mirror path for a project.
    #[must_use]
    pub fn mirror(&self, project: fleet_core::ProjectId) -> PathBuf {
        self.repos.join(format!("{project}.git"))
    }
}

/// Creates `dir` (and missing parents) with mode `0700`; an existing
/// directory is tightened to `0700`.
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        let mode = std::fs::metadata(dir)?.permissions().mode() & 0o777;
        if mode != 0o700 {
            tracing::warn!(dir = %dir.display(), mode = format_args!("{mode:o}"), "tightening data directory to 0700");
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        let abs = std::path::absolute(dir)?;
        crate::win_fs::create_private_dir(&abs).map(|_| ())
    }
    #[cfg(not(any(unix, windows)))]
    {
        std::fs::create_dir_all(dir)
    }
}

/// Hard ceiling of [`Limits::max_delegation_depth`].
pub const MAX_DELEGATION_DEPTH_CEILING: u16 = fleet_core::limits::MAX_DELEGATION_DEPTH;
/// Hard ceiling of [`Limits::max_tree_concurrency`].
pub const MAX_TREE_CONCURRENCY_CEILING: u32 = fleet_core::limits::MAX_TREE_CONCURRENCY;

/// Session admission and lifecycle limits: the `[daemon.limits]` table.
///
/// Most of them are agent limits ([`fleet_core::limits::LimitKey`], same
/// names): a value stored through `set_limits` wins over this table, and the
/// daemon reads the values in force from [`crate::limits::LimitsService`],
/// never from here. The rest (`item_flush_interval`, the blob collector, the
/// catalog window) are internal tuning read once at start. The defaults here
/// are the ones `LimitKey::spec` states (a test keeps them equal).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Max sessions holding a live harness process/connection at once.
    pub max_live_sessions: u32,
    /// Max sessions in `Starting` at once (spawn storms).
    pub max_starting: u32,
    /// Idle sessions are parked after this long (if resumable and parkable).
    #[serde(with = "secs")]
    pub idle_park_after: Duration,
    /// Max delegation depth (0 = no delegation). Values above
    /// [`MAX_DELEGATION_DEPTH_CEILING`] behave as the ceiling.
    pub max_delegation_depth: u16,
    /// Max delegates running at once in one root session tree (spawns over
    /// the limit wait in the tree's FIFO queue). Clamped to
    /// `1..=`[`MAX_TREE_CONCURRENCY_CEILING`].
    pub max_tree_concurrency: u32,
    /// Max delegations one root session tree may ever create.
    pub max_tree_delegations: u32,
    /// Max delegations one tree may keep waiting in its FIFO queue; more are
    /// refused with a retryable `capacity_exceeded`.
    pub max_tree_queue: u32,
    /// Longest prompt or message an agent may pass to `fleet_delegate`,
    /// `fleet_delegate_message` or `fleet_send_message`, in bytes.
    pub max_prompt_bytes: u32,
    /// Agent messages (`fleet_send_message`) one session may send in a
    /// burst...
    pub send_message_burst: u32,
    /// ...then one more per this long (milliseconds in the config file).
    #[serde(with = "millis")]
    pub send_message_interval: Duration,
    /// Agent messages held for one busy or parked recipient.
    pub max_queued_messages: u32,
    /// Completion notices to one parent are batched until this long after
    /// the latest one (milliseconds in the config file)...
    #[serde(with = "millis")]
    pub notice_quiet: Duration,
    /// ...but never held longer than this after the first one.
    #[serde(with = "millis")]
    pub notice_cap: Duration,
    /// How long a session actor holds back a transcript item write so that
    /// further updates of the same item replace it (milliseconds in the
    /// config file). Flushes also happen when a tool call reaches a final
    /// status, when a turn ends, and when the session closes. `0` writes
    /// every update through (the pre-coalescing behaviour).
    #[serde(with = "millis")]
    pub item_flush_interval: Duration,
    /// Daemon-wide budget, in bytes, for the prompts and messages the
    /// delegation broker holds in queues: spawns and follow-ups waiting for a
    /// slot, follow-ups held behind a run, agent messages waiting for a busy
    /// or parked recipient. Work that would exceed it is refused with a
    /// retryable `capacity_exceeded`.
    pub max_queued_bytes: u64,
    /// How often unreferenced tool-output blobs are removed (seconds in the
    /// config file; `0` turns collection off).
    #[serde(with = "secs")]
    pub blob_gc_interval: Duration,
    /// A blob is only removed this long after it was last written, so one
    /// that is about to be referenced is never lost (seconds in the config
    /// file).
    #[serde(with = "secs")]
    pub blob_gc_min_age: Duration,
    /// Catalog changes (`catalog_changed`) are announced once announcements
    /// have been quiet this long (milliseconds in the config file; at most
    /// 60 s). 250 ms is longer than the gap between two requests of a client
    /// that works step by step quickly (an import's next small plugin, a
    /// script's next `fleet plugin add`: tens of milliseconds), so such a run
    /// is one event, and short enough that a list on screen follows a change
    /// in about a quarter of a second. Steps further apart than this are
    /// announced one by one: steps 300-900 ms apart can give up to about
    /// four events a second.
    #[serde(with = "millis")]
    pub catalog_quiet: Duration,
    /// ...but never held longer than this after the first (milliseconds in
    /// the config file; between `catalog_quiet` and 600 s), so a run of quick
    /// steps still shows progress at least once a second. It only flushes
    /// earlier; it does not limit how often catalog changes are announced.
    #[serde(with = "millis")]
    pub catalog_cap: Duration,
    /// Most bytes of handoff context a new harness receives in front of its
    /// first turn after a harness handoff (the selected history; see
    /// `sessions::replay`). Clamped to 4 KiB..=256 KiB when used.
    pub handoff_context_bytes: u32,
}

/// The agent limits in force ([`fleet_core::limits::LimitKey`], same
/// names). Only [`crate::limits::LimitsService`] hands these out (the
/// configured values of [`Limits`] are behind [`LimitsTable`]), so daemon code
/// always reads what is in force, never what `config.toml` said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    missing_docs,
    reason = "each field is the `Limits` field of the same name"
)]
pub struct AgentLimits {
    pub max_live_sessions: u32,
    pub max_starting: u32,
    pub idle_park_after: Duration,
    pub max_delegation_depth: u16,
    pub max_tree_concurrency: u32,
    pub max_tree_delegations: u32,
    pub max_tree_queue: u32,
    pub max_prompt_bytes: u32,
    pub send_message_burst: u32,
    pub send_message_interval: Duration,
    pub max_queued_messages: u32,
    pub notice_quiet: Duration,
    pub notice_cap: Duration,
    pub max_queued_bytes: u64,
}

impl AgentLimits {
    /// The delegation depth in force: the value under the hard ceiling.
    #[must_use]
    pub fn delegation_depth_cap(&self) -> u16 {
        self.max_delegation_depth.min(MAX_DELEGATION_DEPTH_CEILING)
    }

    /// Delegates allowed to run at once in one tree: the value clamped to
    /// `1..=`[`MAX_TREE_CONCURRENCY_CEILING`].
    #[must_use]
    pub fn tree_concurrency_cap(&self) -> u32 {
        self.max_tree_concurrency
            .clamp(1, MAX_TREE_CONCURRENCY_CEILING)
    }
}

impl From<&Limits> for AgentLimits {
    fn from(l: &Limits) -> Self {
        Self {
            max_live_sessions: l.max_live_sessions,
            max_starting: l.max_starting,
            idle_park_after: l.idle_park_after,
            max_delegation_depth: l.max_delegation_depth,
            max_tree_concurrency: l.max_tree_concurrency,
            max_tree_delegations: l.max_tree_delegations,
            max_tree_queue: l.max_tree_queue,
            max_prompt_bytes: l.max_prompt_bytes,
            send_message_burst: l.send_message_burst,
            send_message_interval: l.send_message_interval,
            max_queued_messages: l.max_queued_messages,
            notice_quiet: l.notice_quiet,
            notice_cap: l.notice_cap,
            max_queued_bytes: l.max_queued_bytes,
        }
    }
}

impl Default for AgentLimits {
    fn default() -> Self {
        Self::from(&Limits::default())
    }
}

/// The internal tuning of `[daemon.limits]`, read once at start (not agent
/// limits: nobody reasons about them, and they change nothing an agent can
/// do).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    missing_docs,
    reason = "each field is the `Limits` field of the same name"
)]
pub struct Tuning {
    pub item_flush_interval: Duration,
    pub blob_gc_interval: Duration,
    pub blob_gc_min_age: Duration,
    pub catalog_quiet: Duration,
    pub catalog_cap: Duration,
    pub handoff_context_bytes: u32,
}

/// `[daemon.limits]` as [`DaemonConfig`] carries it: opaque, so no daemon
/// code reads a configured agent limit by mistake. The agent part goes to
/// [`crate::limits::LimitsService`] (which resolves what is in force), the
/// tuning part to whoever is tuned ([`LimitsTable::tuning`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LimitsTable(Limits);

impl From<Limits> for LimitsTable {
    fn from(limits: Limits) -> Self {
        Self(limits)
    }
}

impl LimitsTable {
    /// The internal tuning.
    #[must_use]
    pub const fn tuning(&self) -> Tuning {
        let l = &self.0;
        Tuning {
            item_flush_interval: l.item_flush_interval,
            blob_gc_interval: l.blob_gc_interval,
            blob_gc_min_age: l.blob_gc_min_age,
            catalog_quiet: l.catalog_quiet,
            catalog_cap: l.catalog_cap,
            handoff_context_bytes: l.handoff_context_bytes,
        }
    }

    /// What the table says for `key`, in the limit's unit (for messages and
    /// checks; what is in force is [`crate::limits::LimitsService::current`]).
    #[must_use]
    pub fn configured(&self, key: fleet_core::limits::LimitKey) -> u64 {
        crate::limits::read(&self.agent(), key)
    }

    /// Brings every agent limit outside its bounds back to the nearest bound
    /// and says what changed. fleetd does this to `config.toml`'s values, so
    /// no value a person wrote there disables a limit or overflows a timer.
    pub fn clamp_to_bounds(&mut self) -> Vec<crate::limits::Clamped> {
        let mut agent = self.agent();
        let clamped = crate::limits::clamp_to_bounds(&mut agent);
        let l = &mut self.0;
        l.max_live_sessions = agent.max_live_sessions;
        l.max_starting = agent.max_starting;
        l.idle_park_after = agent.idle_park_after;
        l.max_delegation_depth = agent.max_delegation_depth;
        l.max_tree_concurrency = agent.max_tree_concurrency;
        l.max_tree_delegations = agent.max_tree_delegations;
        l.max_tree_queue = agent.max_tree_queue;
        l.max_prompt_bytes = agent.max_prompt_bytes;
        l.send_message_burst = agent.send_message_burst;
        l.send_message_interval = agent.send_message_interval;
        l.max_queued_messages = agent.max_queued_messages;
        l.notice_quiet = agent.notice_quiet;
        l.notice_cap = agent.notice_cap;
        l.max_queued_bytes = agent.max_queued_bytes;
        clamped
    }

    /// The configured agent limits, for the service that resolves them.
    pub(crate) fn agent(&self) -> AgentLimits {
        AgentLimits::from(&self.0)
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_live_sessions: 256,
            max_starting: 16,
            idle_park_after: Duration::from_mins(15),
            max_delegation_depth: 10,
            max_tree_concurrency: 64,
            max_tree_delegations: 4096,
            max_tree_queue: 512,
            max_prompt_bytes: 64 * 1024,
            send_message_burst: 10,
            send_message_interval: Duration::from_secs(3),
            max_queued_messages: 16,
            notice_quiet: Duration::from_millis(750),
            notice_cap: Duration::from_millis(2500),
            item_flush_interval: Duration::from_millis(250),
            max_queued_bytes: 64 * 1024 * 1024,
            blob_gc_interval: Duration::from_hours(1),
            blob_gc_min_age: Duration::from_hours(1),
            catalog_quiet: Duration::from_millis(250),
            catalog_cap: Duration::from_secs(1),
            handoff_context_bytes: 64 * 1024,
        }
    }
}

/// Kernel configuration (the `[daemon]` table of `config.toml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DaemonConfig {
    /// Identity supplied by the daemon entrypoint, never read from config.toml.
    #[serde(skip, default = "unknown_build_id")]
    pub build_id: String,
    /// Concurrent git processes.
    pub git_budget: usize,
    /// The git executable (default: `git` from `PATH`). Tests point it at a
    /// wrapper that records the subcommands, to prove what the daemon does
    /// and does not run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_bin: Option<std::path::PathBuf>,
    /// `[daemon.limits]`: the agent limits as configured (resolved by
    /// [`crate::limits::LimitsService`]) and the internal tuning.
    pub limits: LimitsTable,
    /// Exit after this long with no connected clients, no in-flight requests
    /// and no live (or starting) sessions (`None` = never; agents are
    /// long-lived by default). Enforced by [`crate::server::Server::run`].
    #[serde(with = "opt_secs")]
    pub idle_exit_after: Option<Duration>,
    /// Interval between mirror fetches.
    #[serde(with = "secs")]
    pub fetch_interval: Duration,
    /// Local time of the daily copy of the store (`"03:00"`). `None` (the
    /// default): no copy. No request starts one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daily_copy: Option<jiff::civil::Time>,
    /// Canopy data directories whose worktree labels are carried over when
    /// a checkout Canopy knows is attached (ARCHITECTURE section 9). `None`
    /// (the default) looks in Canopy's standard places (`$HOME/.canopy*`,
    /// `$CANOPY_DATA_DIR`); a list replaces them (for an install elsewhere,
    /// and for tests), and an empty one turns the lookup off. Read-only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub canopy_roots: Option<Vec<std::path::PathBuf>>,
    /// Canopy web origin, configured in the top-level `[canopy]` table.
    #[serde(skip, default = "fleet_canopy::Origin::production")]
    pub canopy_origin: fleet_canopy::Origin,
    /// Inject the fleet tool family (delegation, cross-session messaging)
    /// into sessions whose harness can serve in-band tools. Off: agents get
    /// no fleet tools and the broker records nothing.
    pub delegation: bool,
    /// Allow automatic retries for delegate turns with an HTTP retry hint.
    pub delegate_retries: bool,
    /// Retry Codex delegate turns when the provider reports model capacity.
    pub delegate_capacity_retries: bool,
    /// Whether an agent may launch Antigravity.
    #[serde(skip)]
    pub antigravity_delegates: bool,
    /// Person-only methods the person lets local agent sessions call (not a
    /// `[daemon]` key: fleetd fills it in from `[mcp_servers] agent_sign_in`).
    /// Read at start only; no method changes it.
    #[serde(skip)]
    pub agent_grants: crate::policy::AgentGrants,
    /// Allow automatic startup continuations and usage-limit retries for Antigravity (default true).
    #[serde(skip)]
    pub antigravity_auto_resume: bool,
    /// The opt-in HTTP MCP endpoint (`[daemon.mcp_http]`).
    pub mcp_http: McpHttpConfig,
    /// Plugin root garbage collection (`[daemon.plugins]`).
    pub plugins: PluginsConfig,
    /// `[claude] setting_sources` (not a `[daemon]` key: fleetd fills it in
    /// from that table). The fallback for the choice stored in the daemon;
    /// `None` when the key is absent. See [`crate::setting_sources`].
    #[serde(skip)]
    pub claude_setting_sources: Option<fleet_core::setting_sources::SettingSources>,
    /// Where the key sealing stored MCP sign-ins lives (not a config key:
    /// fleetd sets it from `FLEET_VAULT_KEYS`; daemon tests use memory).
    #[serde(skip)]
    pub vault_keys: crate::secrets::sealed::VaultKeys,
    /// Environment edits for every harness process a session starts (not a
    /// `[daemon]` key: fleetd builds them from `[agents.build]`). The same
    /// for every session, so pooled harness processes stay shared.
    #[serde(skip)]
    pub agent_env: Vec<(String, Option<String>)>,
    /// Build tool readiness for harness opens. Only fleetd configures it.
    #[serde(skip)]
    pub agent_build: AgentBuild,
}

/// Startup state for the agent build tool.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum AgentBuild {
    /// The caller did not enable build environment edits.
    #[default]
    Disabled,
    /// The startup checks passed. Check these files again at admission.
    Ferric(FerricInstall),
    /// Startup could not prepare the build environment.
    Unavailable(String),
}

/// The executable identities that fleetd approves at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FerricInstall {
    home: PathBuf,
    ferric: ExecutableIdentity,
    cargo: ExecutableIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExecutableIdentity {
    path: PathBuf,
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl FerricInstall {
    /// Read the installation's executable files before running the startup checks.
    pub fn inspect(home: &Path) -> std::io::Result<Self> {
        Ok(Self {
            home: home.to_owned(),
            ferric: ExecutableIdentity::read(home, "bin/ferric")?,
            cargo: ExecutableIdentity::read(home, "bin/cargo")?,
        })
    }

    /// Check that both executable files still match their startup identities.
    pub fn verify(&self) -> std::io::Result<()> {
        for (name, approved) in [("bin/ferric", &self.ferric), ("bin/cargo", &self.cargo)] {
            let observed = ExecutableIdentity::read(&self.home, name).map_err(|error| {
                std::io::Error::other(format!("the build tools changed: {error}"))
            })?;
            if &observed != approved {
                return Err(std::io::Error::other(format!(
                    "the build tools changed: {name} no longer matches its startup identity"
                )));
            }
        }
        Ok(())
    }
}

impl ExecutableIdentity {
    #[cfg(unix)]
    fn read(home: &Path, name: &str) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt as _;

        use rustix::fs::{Access, access};

        let unusable = || std::io::Error::other(format!("{name} is missing or not executable"));
        let path = std::fs::canonicalize(home.join(name)).map_err(|_| unusable())?;
        let metadata = std::fs::metadata(&path).map_err(|_| unusable())?;
        if !metadata.is_file() || access(path.as_path(), Access::EXEC_OK).is_err() {
            return Err(unusable());
        }
        Ok(Self {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.size(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }

    #[cfg(not(unix))]
    fn read(_home: &Path, _name: &str) -> std::io::Result<Self> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "ferric build guard is not implemented on this platform",
        ))
    }
}

impl AgentBuild {
    /// Format an actionable, one-line error without quoting command output.
    pub fn refusal(reason: &str) -> String {
        format!(
            "Ferric is not usable: {reason}. Check `[agents.build] ferric_home` or `FERRIC_HOME`. Run `ferric setup` and restart fleetd, or set `[agents.build] enabled = false` and restart fleetd to stop Fleet from adding ferric to the agent environment. Remove ferric from the inherited PATH to use plain cargo."
        )
    }

    pub(crate) fn check_open(&self) -> Result<(), fleet_harness::HarnessError> {
        use fleet_harness::HarnessError;

        match self {
            Self::Disabled => Ok(()),
            Self::Ferric(install) => install
                .verify()
                .map_err(|error| HarnessError::Unavailable(Self::refusal(&error.to_string()))),
            Self::Unavailable(error) => Err(HarnessError::Unavailable(error.clone())),
        }
    }

    /// Builds the prerequisite for driver process and request admission.
    #[must_use]
    pub fn open_check(&self) -> Option<fleet_harness::spi::OpenCheck> {
        if matches!(self, Self::Disabled) {
            return None;
        }
        let state = self.clone();
        Some(std::sync::Arc::new(move || state.check_open()))
    }

    /// Environment inheritance for agent and discovery processes.
    #[must_use]
    pub fn env_inherit(&self) -> fleet_harness::EnvInherit {
        if matches!(self, Self::Ferric(_)) {
            fleet_harness::EnvInherit::MinimalPlus(
                fleet_harness::agent_build::OWNER_VARS
                    .iter()
                    .map(|&name| name.to_owned())
                    .collect(),
            )
        } else {
            fleet_harness::EnvInherit::default()
        }
    }
}

/// `[daemon.plugins]`: when unpinned plugin roots are collected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluginsConfig {
    /// How often the collector runs (seconds in the config file).
    #[serde(with = "secs")]
    pub gc_interval: Duration,
    /// A root is only collected once it has been unpinned and unused for at
    /// least this long (seconds in the config file), so a session that is
    /// parked and resumed does not rebuild its roots.
    #[serde(with = "secs")]
    pub gc_min_age: Duration,
}

impl Default for PluginsConfig {
    fn default() -> Self {
        Self {
            gc_interval: Duration::from_mins(10),
            gc_min_age: Duration::from_hours(24),
        }
    }
}

/// `[daemon.mcp_http]`: serve the fleet MCP tool surface over streamable HTTP
/// on a loopback listener of its own, authenticated with a bearer token the
/// daemon generates per run into `run/mcp.token` (mode 0600).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct McpHttpConfig {
    /// Serve the endpoint. Off by default.
    pub enabled: bool,
    /// Address to bind; must be a loopback address. Port `0` picks a free
    /// one (the actual URL is in `daemon.json` and `fleet status`).
    pub addr: std::net::SocketAddr,
}

impl Default for McpHttpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            addr: std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
        }
    }
}

fn unknown_build_id() -> String {
    fleet_core::build_id::UNKNOWN.to_owned()
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            build_id: unknown_build_id(),
            git_budget: std::thread::available_parallelism().map_or(4, |n| n.get().min(8)),
            git_bin: None,
            canopy_roots: None,
            canopy_origin: fleet_canopy::Origin::production(),
            limits: LimitsTable::default(),
            idle_exit_after: None,
            fetch_interval: Duration::from_mins(10),
            daily_copy: None,
            delegation: true,
            delegate_retries: false,
            delegate_capacity_retries: true,
            antigravity_delegates: true,
            antigravity_auto_resume: true,
            agent_grants: crate::policy::AgentGrants::default(),
            mcp_http: McpHttpConfig::default(),
            plugins: PluginsConfig::default(),
            claude_setting_sources: None,
            vault_keys: crate::secrets::sealed::VaultKeys::default(),
            agent_env: Vec::new(),
            agent_build: AgentBuild::Disabled,
        }
    }
}

mod secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(d.as_secs())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        u64::deserialize(d).map(Duration::from_secs)
    }
}

mod millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        u64::deserialize(d).map(Duration::from_millis)
    }
}

mod opt_secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    #[expect(clippy::ref_option, reason = "signature required by serde(with)")]
    pub(super) fn serialize<S: Serializer>(d: &Option<Duration>, s: S) -> Result<S::Ok, S::Error> {
        match d {
            Some(d) => s.serialize_some(&d.as_secs()),
            None => s.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<Duration>, D::Error> {
        Option::<u64>::deserialize(d).map(|o| o.map(Duration::from_secs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_keys_are_rejected_at_both_levels() {
        let err = toml::from_str::<DaemonConfig>("idle_exit_adter = 5").unwrap_err();
        assert!(err.to_string().contains("idle_exit_adter"), "{err}");
        let err = toml::from_str::<DaemonConfig>("[limits]\nmax_live_session = 5").unwrap_err();
        assert!(err.to_string().contains("max_live_session"), "{err}");
        let ok: DaemonConfig =
            toml::from_str("idle_exit_after = 90\n[limits]\nmax_live_sessions = 7").unwrap();
        assert_eq!(ok.idle_exit_after, Some(Duration::from_secs(90)));
        assert_eq!(ok.limits.agent().max_live_sessions, 7);
    }

    #[test]
    fn mcp_http_is_off_by_default_and_parses() {
        let cfg = DaemonConfig::default();
        assert!(!cfg.mcp_http.enabled);
        assert_eq!(cfg.mcp_http.addr, "127.0.0.1:0".parse().unwrap());
        let on: DaemonConfig =
            toml::from_str("[mcp_http]\nenabled = true\naddr = \"127.0.0.1:7777\"").unwrap();
        assert!(on.mcp_http.enabled);
        assert_eq!(on.mcp_http.addr.port(), 7777);
        assert!(toml::from_str::<DaemonConfig>("[mcp_http]\nenable = true").is_err());
    }

    #[test]
    fn delegation_defaults_and_ceilings() {
        let cfg = DaemonConfig::default();
        assert!(cfg.delegation);
        assert!(!cfg.delegate_retries);
        let limits = cfg.limits.agent();
        assert_eq!(limits.max_delegation_depth, 10);
        assert_eq!(limits.max_tree_concurrency, 64);
        assert_eq!(limits.max_tree_delegations, 4096);
        assert_eq!(limits.notice_quiet, Duration::from_millis(750));
        assert_eq!(limits.notice_cap, Duration::from_millis(2500));

        let parsed: DaemonConfig = toml::from_str(
            "delegation = false\n[limits]\nmax_delegation_depth = 99\nmax_tree_concurrency = 9999\nnotice_quiet = 20",
        )
        .unwrap();
        assert!(!parsed.delegation);
        let agent = parsed.limits.agent();
        assert_eq!(agent.delegation_depth_cap(), 32);
        assert_eq!(agent.tree_concurrency_cap(), 1024);
        assert_eq!(agent.notice_quiet, Duration::from_millis(20));
        let zero = AgentLimits {
            max_tree_concurrency: 0,
            ..AgentLimits::default()
        };
        assert_eq!(zero.tree_concurrency_cap(), 1);

        // Clamping brings each value to its nearest bound and names it.
        let mut table = parsed.limits;
        let said: Vec<String> = table
            .clamp_to_bounds()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            said,
            [
                "max_delegation_depth 99 is above its bounds; using 32",
                "max_tree_concurrency 9999 is above its bounds; using 1024",
            ]
        );
        assert_eq!(table.agent().max_tree_concurrency, 1024);
        let mut silly: LimitsTable = Limits {
            send_message_interval: Duration::ZERO,
            notice_cap: Duration::MAX,
            max_prompt_bytes: u32::MAX,
            ..Limits::default()
        }
        .into();
        assert_eq!(silly.clamp_to_bounds().len(), 3);
        let agent = silly.agent();
        assert_eq!(agent.send_message_interval, Duration::from_millis(100));
        assert_eq!(agent.notice_cap, Duration::from_mins(10));
        assert_eq!(agent.max_prompt_bytes, 1024 * 1024);
    }

    #[cfg(windows)]
    #[test]
    fn windows_create_private_dirs_refuses_weak_attachments_root_without_tightening() {
        let fresh = tempfile::tempdir().unwrap();
        let fresh_paths = Paths::new(fresh.path());
        fresh_paths.create_private_dirs().unwrap();
        assert!(fresh_paths.attachments.is_dir());

        let owner = fleet_core::win_ipc_acl::current_user_sid_string().unwrap();
        let weak_ro = format!("D:P(A;OICI;FA;;;{owner})(A;OICI;FR;;;WD)");

        // Control: generic create_private_dir tightens an empty owner+Everyone-read directory.
        let control_root = tempfile::tempdir().unwrap();
        let control_dir = control_root.path().join("control");
        std::fs::create_dir(&control_dir).unwrap();
        crate::win_fs::test_apply_sddl(&control_dir, &weak_ro, true);
        let control_before = {
            let h = fleet_core::win_fs::open_dir_walk_no_follow(
                &std::path::absolute(&control_dir).unwrap(),
            )
            .unwrap();
            crate::win_fs::test_sd_snapshot(&h)
        };
        create_private_dir(&control_dir).unwrap();
        let control_after = {
            let h = fleet_core::win_fs::open_dir_walk_no_follow(
                &std::path::absolute(&control_dir).unwrap(),
            )
            .unwrap();
            crate::win_fs::verify_private_handle(&h, true, true).unwrap();
            crate::win_fs::test_sd_snapshot(&h)
        };
        assert_ne!(control_after, control_before);

        // Target: Paths::create_private_dirs refuses the same weak DACL on attachments without tightening.
        let base = tempfile::tempdir().unwrap();
        let paths = Paths::new(base.path());
        std::fs::create_dir(&paths.attachments).unwrap();
        crate::win_fs::test_apply_sddl(&paths.attachments, &weak_ro, true);
        let dir_handle = fleet_core::win_fs::open_dir_walk_no_follow(
            &std::path::absolute(&paths.attachments).unwrap(),
        )
        .unwrap();
        let before = crate::win_fs::test_sd_snapshot(&dir_handle);
        drop(dir_handle);

        let err = paths.create_private_dirs().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        let after_handle = fleet_core::win_fs::open_dir_walk_no_follow(
            &std::path::absolute(&paths.attachments).unwrap(),
        )
        .unwrap();
        assert_eq!(crate::win_fs::test_sd_snapshot(&after_handle), before);
    }
}
