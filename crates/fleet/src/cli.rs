//! Command-line grammar.

#![allow(
    clippy::doc_markdown,
    reason = "doc comments here are clap help text (user-facing prose), not rustdoc"
)]

use std::path::PathBuf;

use clap::{ArgGroup, Args, Parser, Subcommand, ValueEnum};
use fleet_core::capabilities::SelectChoice;
use fleet_core::limits::{LimitKey, LimitSetting};
use fleet_core::model::{HarnessKind, InterruptionCause, OnRestart, PermissionMode};
use fleet_core::plugins::{ExtensionConsent, ExtensionMode, SkillRef};
use fleet_core::remote::MessagingChannel;
use fleet_core::setting_sources::SettingSources;
use fleet_protocol::SessionStateKind;

/// Drive the fleet daemon: projects, worktrees and coding-agent sessions.
#[derive(Debug, Parser)]
#[command(
    name = "fleet",
    version,
    propagate_version = true,
    max_term_width = 100
)]
pub(crate) struct Cli {
    /// Data root (default: $FLEET_HOME, else ~/.fleet).
    #[arg(long, global = true, value_name = "DIR", env = "FLEET_HOME")]
    pub(crate) home: Option<PathBuf>,
    /// Machine-readable output: JSON (JSON lines for streams).
    #[arg(long, global = true, num_args = 0, default_missing_value = "true")]
    pub(crate) json: Option<String>,
    /// Never start fleetd (env: FLEET_NO_START=1). If fleetd is down, most commands exit 3. `fleet run gh` exits 70.
    #[arg(
        long,
        global = true,
        env = "FLEET_NO_START",
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    pub(crate) no_start: bool,
    /// The fleetd binary to start when no daemon runs (default: $FLEETD_BIN,
    /// next to this executable, then PATH).
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        env = "FLEETD_BIN",
        hide = true
    )]
    pub(crate) fleetd: Option<PathBuf>,
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Show daemon status (starts the daemon if needed).
    Status,
    /// Start a daemon job, list jobs or read a result in a full-access session.
    ///
    /// Under Fleet's worktree root or in an attached checkout, use a session
    /// bound to that worktree. Other directories need no checkout.
    /// A delegate, and a chat with input from outside this computer, cannot
    /// start one.
    /// Model calls that require Fleet credentials are unavailable in the job.
    /// The job takes argv, not a shell. Use `-- env FOO=1 make test`, not
    /// `-- FOO=1 make test`. A shell profile, hook or earlier export in the
    /// same call does not supply variables to `fleet bg`.
    /// If Fleet says the job may have started, do not retry. Keep the job ID
    /// and inspect the worktree. A result may not be available.
    Bg {
        session: String,
        /// Read the status and, after the job ends, its output.
        #[arg(long, value_name = "ID", conflicts_with = "argv")]
        get: Option<String>,
        /// List IDs and states for all running jobs and the newest results.
        /// It adds results, newest first, up to a total of 20 rows.
        /// For a local person, a missing session gives “no such session” and exit 1.
        /// If Fleet says “Try again”, repeat only the list request.
        /// Results expire after 15 minutes.
        /// A missing ID does not mean that the command did not run.
        /// The list is empty after a restart of Fleet, so an empty list does
        /// not prove that a command never ran.
        #[arg(long, conflicts_with_all = ["get", "argv"])]
        list: bool,
        #[arg(last = true, required_unless_present_any = ["get", "list"], num_args = 1..)]
        argv: Vec<String>,
    },
    /// Start, stop and inspect the daemon.
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
    /// Manage projects (repositories fleet creates worktrees from).
    Project {
        #[command(subcommand)]
        command: ProjectCommand,
    },
    /// Manage git worktrees.
    #[command(name = "wt", visible_alias = "worktree")]
    Worktree {
        #[command(subcommand)]
        command: WorktreeCommand,
    },
    /// Manage per-project worktree groups.
    Group {
        #[command(subcommand)]
        command: GroupCommand,
    },
    /// Run and talk to agent sessions.
    Session {
        #[command(subcommand)]
        command: SessionCommand,
    },
    /// Run a local Fleet operation through a running daemon.
    Run {
        #[command(subcommand)]
        command: RunCommand,
    },
    /// List and arrange the tabs (top-level agents) of a worktree.
    #[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
    Tabs {
        /// Worktree (id, slug, or `<project>/<slug>`).
        #[arg(required = true, value_name = "WORKTREE")]
        worktree: Option<String>,
        /// Also list closed tabs.
        #[arg(long)]
        closed: bool,
        #[command(subcommand)]
        command: Option<TabsCommand>,
    },
    /// Pin sessions and worktrees to the top of the GUI sidebar; `fleet pin
    /// list` lists the pins. Pins are daemon state, shared by every client.
    #[command(
        args_conflicts_with_subcommands = true,
        subcommand_negates_reqs = true,
        disable_help_subcommand = true
    )]
    Pin {
        /// Sessions (a session id) and worktrees (id, slug or
        /// `<project>/<slug>`) to pin. Give a worktree named `list` as
        /// `<project>/list`.
        #[arg(required = true, value_name = "TARGET")]
        targets: Vec<String>,
        #[command(subcommand)]
        command: Option<PinCommand>,
    },
    /// Unpin sessions and worktrees (same targets as `fleet pin`).
    Unpin {
        /// Sessions (a session id) and worktrees (id, slug or
        /// `<project>/<slug>`) to unpin.
        #[arg(required = true, value_name = "TARGET")]
        targets: Vec<String>,
    },
    /// Manage endpoint profiles (account proxy, gateways) harnesses are routed through.
    Endpoint {
        #[command(subcommand)]
        command: EndpointCommand,
    },
    /// Connect fleet to an account proxy (CLIProxyAPI): its URL and client-key reference.
    /// With no subcommand, `show`.
    Proxy {
        #[command(subcommand)]
        command: Option<ProxyCommand>,
    },
    /// Manage fleet's MCP server catalog.
    #[command(name = "mcp-server")]
    McpServer {
        #[command(subcommand)]
        command: McpServerCommand,
    },
    /// Open Canopy web with the account fleetd holds, or manage that account.
    Canopy {
        #[command(subcommand)]
        command: CanopyCommand,
    },
    /// Manage Remote Control. With no subcommand, show status.
    Remote {
        #[command(subcommand)]
        command: Option<RemoteCommand>,
    },
    /// List catalog plugins, including built-in skills (same as `plugin list`).
    Plugins,
    /// Manage the plugin catalog (skills, commands, agents, MCP servers).
    Plugin {
        #[command(subcommand)]
        command: PluginCommand,
    },
    /// Bring projects, skills, plugins and MCP servers over from another tool.
    Import {
        #[command(subcommand)]
        command: ImportCommand,
    },
    /// List, show, update and cancel scheduled sends (`fleet session
    /// schedule` creates them). With no subcommand, `list`.
    Scheduled {
        #[command(subcommand)]
        command: Option<ScheduledCommand>,
    },
    /// Stream daemon events.
    Watch(WatchArgs),
    /// List the harnesses (and ACP agents) the daemon can run.
    Harnesses {
        #[command(subcommand)]
        command: Option<HarnessesCommand>,
    },
    /// Start a fleet server.
    Serve {
        #[command(subcommand)]
        command: ServeCommand,
    },
    /// Scale benchmarks: drive a real `fleetd` (in a temporary data root)
    /// with the fake harness and report latency, throughput and resource use
    /// against the SLO targets in docs/ARCHITECTURE.md section 12.
    Bench(BenchArgs),
}

#[derive(Debug, Args)]
pub(crate) struct BenchArgs {
    /// Write the JSON report to this file as well.
    #[arg(long, global = true, value_name = "FILE")]
    pub(crate) report: Option<PathBuf>,
    /// Put the daemon's data root here instead of a fresh temporary
    /// directory (use a path on the volume you want to measure).
    #[arg(long, global = true, value_name = "DIR")]
    pub(crate) dir: Option<PathBuf>,
    /// Exit with status 1 if an SLO that applies at this scale fails.
    #[arg(long, global = true)]
    pub(crate) strict: bool,
    #[command(subcommand)]
    pub(crate) command: BenchCommand,
}

#[derive(Debug, Subcommand)]
pub(crate) enum BenchCommand {
    /// N fake sessions x T turns: create throughput, turn and event latency,
    /// daemon CPU/RSS, store writes, admission and eviction.
    Sessions(SessionsArgs),
    /// Many subscribers, including a stalled one and a slow one: the others
    /// must not notice.
    Subscribers(SubscribersArgs),
    /// Wide, deep and bushy delegation trees through the broker.
    Delegation(DelegationArgs),
    /// M git worktrees: attach, status storm, list, cold start.
    Worktrees(WorktreesArgs),
    /// A daemon holding many parked and live sessions, left idle.
    Idle(IdleArgs),
    /// Supervising hundreds of real child processes (fleet-proc only), per
    /// reaper: spawn/kill rates, reaping cost under churn, fds per child.
    Procs(ProcsArgs),
}

/// Which reaper `fleet-proc` uses (see `FLEET_PROC_REAPER`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum ReaperArg {
    /// Both, one after the other (`procs` only; on macOS: tokio, then kqueue; on Windows: windows job once).
    Both,
    /// The platform's best (kqueue on macOS, pidfd on Linux, windows job on Windows).
    Auto,
    /// Force tokio's reaper (SIGCHLD-driven on macOS; uses windows job on Windows).
    Tokio,
}

#[cfg(any(unix, windows))]
impl ReaperArg {
    pub(crate) const fn as_str(self) -> &'static str {
        #[cfg(windows)]
        {
            let _ = self;
            "windows job"
        }
        #[cfg(not(windows))]
        match self {
            Self::Both | Self::Auto => "auto",
            Self::Tokio => "tokio",
        }
    }
}

#[derive(Debug, Args)]
pub(crate) struct SessionsArgs {
    /// Sessions to create.
    #[arg(long, default_value_t = 1000)]
    pub(crate) sessions: usize,
    /// Turns each session runs.
    #[arg(long, default_value_t = 3)]
    pub(crate) turns: u32,
    /// Chunks per turn: with `live` upserts, durable events per turn.
    #[arg(long, default_value_t = 50)]
    pub(crate) chunks: u32,
    /// Milliseconds between chunks (100 = 10 durable events/s per session).
    #[arg(long = "interval-ms", default_value_t = 100)]
    pub(crate) interval_ms: u64,
    /// Size of each turn's prompt in bytes. The fake echoes it back split
    /// into `--chunks` pieces; 294 (+ "echo: ") makes exactly 50 pieces.
    #[arg(long, default_value_t = 294)]
    pub(crate) prompt_bytes: usize,
    /// Each live session holds a real child process (`sleep`).
    #[arg(long)]
    pub(crate) procs: bool,
    /// Daemon `max_live_sessions` (default: as many as sessions, so none is
    /// evicted; lower it to exercise admission and eviction).
    #[arg(long)]
    pub(crate) max_live: Option<u32>,
    /// Daemon `max_starting`.
    #[arg(long, default_value_t = 16)]
    pub(crate) max_starting: u32,
    /// Client connections the load is spread over.
    #[arg(long, default_value_t = 8)]
    pub(crate) connections: usize,
    /// Subscribers measuring event latency.
    #[arg(long, default_value_t = 1)]
    pub(crate) subscribers: usize,
    /// Subscribe with streaming deltas too.
    #[arg(long)]
    pub(crate) deltas: bool,
    /// Concurrent `create_session` requests.
    #[arg(long, default_value_t = 64)]
    pub(crate) create_concurrency: usize,
    /// Turns running at once (default: `max_live` - 8).
    #[arg(long)]
    pub(crate) turn_concurrency: Option<usize>,
    /// Each session starts its first turn at a random moment within this
    /// many ms (default: one nominal turn), so that neither events nor turn
    /// ends are synchronized across sessions the way no real fleet is.
    #[arg(long = "spread-ms")]
    pub(crate) spread_ms: Option<u64>,
    /// Seconds to sample the idle daemon after the turns.
    #[arg(long, default_value_t = 10)]
    pub(crate) idle_secs: u64,
    /// ListSessions requests per page-latency case.
    #[arg(long, default_value_t = 200)]
    pub(crate) list_rounds: usize,
    /// After the turns: this many create+stop cycles of short-lived sessions
    /// (with `--procs`, short-lived child processes) while the rest live.
    #[arg(long, default_value_t = 0)]
    pub(crate) churn: usize,
    /// Cycles in flight at once.
    #[arg(long, default_value_t = 16)]
    pub(crate) churn_concurrency: usize,
    /// Run the daemon with this reaper (`FLEET_PROC_REAPER`).
    #[arg(long, value_enum)]
    pub(crate) reaper: Option<ReaperArg>,
    /// Extra `[daemon.limits]` setting for the daemon under test, as
    /// `key=value` (repeatable), for example `--limit item_flush_interval=500`.
    #[arg(long = "limit", value_name = "KEY=VALUE")]
    pub(crate) limits: Vec<String>,
}

#[derive(Debug, Args)]
pub(crate) struct SubscribersArgs {
    /// Sessions streaming.
    #[arg(long, default_value_t = 200)]
    pub(crate) sessions: usize,
    /// Well-behaved subscribers (a stalled one and a slow one are added in
    /// the second phase).
    #[arg(long, default_value_t = 16)]
    pub(crate) subscribers: usize,
    /// Turns per session per phase.
    #[arg(long, default_value_t = 2)]
    pub(crate) turns: u32,
    /// Chunks per turn.
    #[arg(long, default_value_t = 50)]
    pub(crate) chunks: u32,
    /// Milliseconds between chunks.
    #[arg(long = "interval-ms", default_value_t = 50)]
    pub(crate) interval_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum DelegationShape {
    /// Wide, deep and bushy, one after the other.
    All,
    /// One root delegating to `--fan` leaves.
    Wide,
    /// A chain of `--depth` delegates.
    Deep,
    /// `--tree-fan` ^ `--tree-levels`.
    Tree,
}

#[derive(Debug, Args)]
pub(crate) struct DelegationArgs {
    /// Which tree(s) to build.
    #[arg(long, value_enum, default_value = "all")]
    pub(crate) shape: DelegationShape,
    /// Leaves in the wide tree.
    #[arg(long, default_value_t = 50)]
    pub(crate) fan: usize,
    /// Levels in the deep chain.
    #[arg(long, default_value_t = 10)]
    pub(crate) depth: usize,
    /// Fan-out of the bushy tree.
    #[arg(long, default_value_t = 8)]
    pub(crate) tree_fan: usize,
    /// Levels of the bushy tree.
    #[arg(long, default_value_t = 3)]
    pub(crate) tree_levels: usize,
    /// Daemon `max_live_sessions`.
    #[arg(long, default_value_t = 256)]
    pub(crate) max_live: u32,
    /// Daemon `max_tree_concurrency` (delegates running at once per tree).
    #[arg(long, default_value_t = 8)]
    pub(crate) tree_concurrency: u32,
    /// Chunks in each delegate's turn.
    #[arg(long, default_value_t = 4)]
    pub(crate) chunks: u32,
    /// Milliseconds between chunks in a delegate's turn.
    #[arg(long = "interval-ms", default_value_t = 20)]
    pub(crate) interval_ms: u64,
    /// Give up on a tree after this long.
    #[arg(long, default_value_t = 600)]
    pub(crate) timeout_secs: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum WorktreeMode {
    /// Linked worktrees of your own repository, made with `git worktree add`
    /// and attached (the realistic case; fast to set up).
    Attached,
    /// Worktrees the daemon creates (slow: git is O(worktrees) per add).
    Owned,
}

#[derive(Debug, Args)]
pub(crate) struct WorktreesArgs {
    /// Worktrees (keep at or below 1,000).
    #[arg(long, default_value_t = 1000)]
    pub(crate) worktrees: usize,
    /// How they come to exist.
    #[arg(long, value_enum, default_value = "attached")]
    pub(crate) mode: WorktreeMode,
    /// Files in the repository.
    #[arg(long, default_value_t = 100)]
    pub(crate) files: usize,
    /// Status storms to run.
    #[arg(long, default_value_t = 2)]
    pub(crate) storm_rounds: usize,
    /// `git worktree add` calls in flight while building the fixture.
    #[arg(long, default_value_t = 8)]
    pub(crate) setup_concurrency: usize,
    /// Give up on any wait after this long.
    #[arg(long, default_value_t = 900)]
    pub(crate) timeout_secs: u64,
}

#[derive(Debug, Args)]
pub(crate) struct IdleArgs {
    /// Sessions that end up parked.
    #[arg(long, default_value_t = 1000)]
    pub(crate) parked: usize,
    /// Sessions that stay live (and idle).
    #[arg(long, default_value_t = 256)]
    pub(crate) live: usize,
    /// Seconds to sample the daemon.
    #[arg(long, default_value_t = 60)]
    pub(crate) secs: u64,
}

#[derive(Debug, Args)]
pub(crate) struct ProcsArgs {
    /// Long-lived children (`sleep`) to hold.
    #[arg(long, default_value_t = 500)]
    pub(crate) long: usize,
    /// Short-lived children (`true`) per churn phase.
    #[arg(long, default_value_t = 2000)]
    pub(crate) churn: usize,
    /// Short-lived children in flight at once.
    #[arg(long, default_value_t = 16)]
    pub(crate) concurrency: usize,
    /// Reaper(s) to measure.
    #[arg(long, value_enum, default_value = "both")]
    pub(crate) reaper: ReaperArg,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ImportCommand {
    /// Import from Canopy (`~/.canopy` and its variants): code projects, standalone
    /// skills, MCP servers, plugin marketplaces and the plugins you selected.
    ///
    /// Without a selection flag the plan is shown (what Canopy holds and what fleet
    /// already has). Nothing in Canopy is changed. Secret values (MCP environment
    /// variables, headers, tokens) are never copied: the imported server refers to
    /// `${FLEET_MCP_...}` variables, and the output names the ones to set.
    Canopy(ImportCanopyArgs),
}

#[derive(Debug, Args)]
pub(crate) struct ImportCanopyArgs {
    /// The Canopy data directory to read (default: look in the standard places).
    /// Not the same as the global `--home`, which is fleet's own data root.
    #[arg(long = "from", visible_alias = "canopy-home", value_name = "DIR")]
    pub(crate) from: Option<PathBuf>,
    /// Show the plan and stop (the default when nothing is selected).
    #[arg(long)]
    pub(crate) list: bool,
    /// Import projects: all that are new, or those named (name or id).
    #[arg(long, num_args = 0.., value_name = "NAME")]
    pub(crate) projects: Option<Vec<String>>,
    /// Import plugins you selected in Canopy: all that are new, or those named.
    #[arg(long, num_args = 0.., value_name = "NAME")]
    pub(crate) plugins: Option<Vec<String>>,
    /// Import plugin marketplaces (adds every plugin of the repository): the
    /// ones named; with no name, all new ones.
    #[arg(long, num_args = 0.., value_name = "NAME")]
    pub(crate) marketplaces: Option<Vec<String>>,
    /// Import standalone skills: all that are new, or those named.
    #[arg(long, num_args = 0.., value_name = "NAME")]
    pub(crate) skills: Option<Vec<String>>,
    /// Import managed MCP servers or migrate old wrappers: all new items, or those named.
    #[arg(long, num_args = 0.., value_name = "NAME")]
    pub(crate) mcp: Option<Vec<String>>,
    /// Import everything the app would pre-select (new projects, skills, MCP
    /// servers and selected plugins; not marketplaces or wrapper migrations).
    #[arg(long)]
    pub(crate) all: bool,
    /// After importing a project, attach its existing worktrees (also for projects
    /// that are already in fleet).
    #[arg(long)]
    pub(crate) attach_worktrees: bool,
    /// Show what would be imported and change nothing.
    #[arg(long)]
    pub(crate) dry_run: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum PluginCommand {
    /// Add a plugin (any layout: Claude, Codex or agent-plugins source) from a
    /// directory or a git URL. Adding a name again replaces it.
    Add(PluginSourceArgs),
    /// Add every plugin of a marketplace repository (agent-plugins `plugins/*`,
    /// a Claude marketplace, or a directory of plugins), or only the ones
    /// named with `--only`. `--preview` lists what would be added instead.
    AddMarketplace(MarketplaceArgs),
    /// Re-read plugins from the source they were added from (a directory is
    /// read again, a git repository is cloned again).
    Update(PluginUpdateArgs),
    /// List current project and session extension approvals without marking them seen.
    Approvals,
    /// Show which projects and sessions select plugins.
    Usage {
        /// Plugin name; omit to list every plugin that is selected somewhere.
        name: Option<String>,
    },
    /// List the catalog.
    #[command(visible_alias = "ls")]
    List,
    /// Remove a plugin from the catalog and from every selection.
    #[command(visible_alias = "remove")]
    Rm {
        /// Plugin name.
        name: String,
        /// Also delete all saved lists for this plugin in every session.
        #[arg(long)]
        delete_lists: bool,
    },
    /// Show a plugin's skills, commands, agents, MCP servers and extension.
    Skills {
        /// Plugin name.
        plugin: String,
    },
}

/// `fleet mcp-server`.
#[derive(Debug, Subcommand)]
pub(crate) enum McpServerCommand {
    /// List managed servers and plugin-declared servers (read-only).
    List,
    /// Show one managed server's configuration and secret-slot states.
    Show {
        /// Managed MCP server name.
        name: String,
    },
    /// Sign in to an OAuth MCP server.
    Login {
        /// Managed MCP server name.
        name: String,
        /// Print the authorization URL without opening a browser.
        #[arg(long)]
        no_browser: bool,
    },
    /// Sign out of an OAuth MCP server.
    Logout {
        /// Managed MCP server name.
        name: String,
    },
    /// Show OAuth authentication and readiness for managed servers.
    Status {
        /// Show only this managed MCP server.
        name: Option<String>,
    },
    /// Add a managed server.
    #[command(group(ArgGroup::new("transport").required(true).args(["command", "url"])))]
    #[command(group(ArgGroup::new("authentication").multiple(false).args(["bearer_ref", "bearer", "bearer_stdin", "oauth"])))]
    Add(McpServerAddArgs),
    /// Patch a managed server using its current revision.
    #[command(group(ArgGroup::new("transport").multiple(false).args(["command", "url"])))]
    #[command(group(ArgGroup::new("authentication").multiple(false).args(["bearer_ref", "bearer", "oauth", "no_auth"])))]
    #[command(group(ArgGroup::new("patch").required(true).multiple(true).args([
        "command", "args", "env", "url", "headers", "description", "bearer_ref", "bearer",
        "oauth", "scopes", "client_id", "callback", "clear_env", "clear_header", "no_auth",
    ])))]
    Edit(McpServerEditArgs),
    /// Remove a managed server and its stored secret values.
    Rm {
        /// Managed MCP server name.
        name: String,
    },
    /// Set or clear a server's secret slot.
    Secret {
        #[command(subcommand)]
        command: McpServerSecretCommand,
    },
}

pub(crate) const MESSAGING_NOTE: &str = "\
Master kill switch: ON by default, enables nothing by itself, stops every channel at once when OFF.\n\
Turning it ON again resumes channels whose own switch is ON and that have a worktree.\n\
Fleet does not deliver messages yet.";

/// `fleet remote`.
#[derive(Debug, Subcommand)]
pub(crate) enum RemoteCommand {
    /// Show the state, paired devices, live sessions and pending code requests.
    Status,
    /// Show or change messaging settings. Only the person can run this command.
    ///
    /// Starting limits: text 4,000 characters, 3 sessions per channel, 1 message per 2 seconds per channel.
    /// Fleet does not store or enforce these limits.
    #[command(after_help = MESSAGING_NOTE)]
    Messaging {
        #[command(subcommand)]
        command: Option<MessagingCommand>,
    },
    /// Enable Remote Control. Only the person can run this command.
    Enable {
        /// The computer name that controllers see.
        #[arg(long, value_name = "NAME")]
        name: Option<String>,
    },
    /// Disable Remote Control and end its sessions. Only the person can run this command.
    Disable,
    /// List paired devices and their kinds.
    Devices,
    /// Remove a paired device and end its sessions. Only the person can run this command.
    Remove {
        /// The paired device ID from status or devices.
        device: String,
    },
    /// End one live session. Keep its device paired. Only the person can run this command.
    Disconnect {
        /// The live session ID from status.
        session: String,
    },
    /// Open a pairing link, then approve code requests until EOF or Ctrl-C.
    ///
    /// Only the person can run this command. Open the link in a browser that is
    /// signed in to Canopy web. Compare each code with the controller.
    /// Stdin must be a terminal unless --json is set. Answers still come from stdin.
    /// EOF and Ctrl-C close the link and leave pending requests unchanged.
    Pair,
}

#[derive(Debug, Subcommand)]
pub(crate) enum MessagingCommand {
    /// Show the master switch and all channel settings (default).
    Show,
    /// Set the master kill switch without changing channel settings.
    #[command(after_help = MESSAGING_NOTE)]
    Master {
        #[arg(value_enum)]
        enabled: MessagingSwitch,
    },
    /// Change one channel. Omitted options keep their values.
    #[command(group(ArgGroup::new("change").required(true).multiple(true).args([
        "enabled", "worktree", "clear_worktree", "model", "clear_model"
    ])))]
    Channel {
        #[arg(value_parser = messaging_channel, value_name = "slack|telegram|discord")]
        channel: MessagingChannel,
        #[arg(long, value_enum)]
        enabled: Option<MessagingSwitch>,
        #[arg(long, value_name = "ID")]
        worktree: Option<fleet_core::WorktreeId>,
        /// Remove the worktree without changing the channel switch.
        #[arg(long, conflicts_with = "worktree")]
        clear_worktree: bool,
        #[arg(long)]
        model: Option<String>,
        /// Remove the model choice.
        #[arg(long, conflicts_with = "model")]
        clear_model: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum MessagingSwitch {
    On,
    Off,
}

fn messaging_channel(name: &str) -> Result<MessagingChannel, &'static str> {
    match name {
        "slack" => Ok(MessagingChannel::Slack),
        "telegram" => Ok(MessagingChannel::Telegram),
        "discord" => Ok(MessagingChannel::Discord),
        _ => Err("Choose slack, telegram or discord."),
    }
}

/// `fleet canopy`.
#[derive(Debug, Subcommand)]
pub(crate) enum CanopyCommand {
    /// Show the Canopy account: origin, sign-in state, organizations.
    Status {
        /// Fetch current account facts and entitlements from Canopy first.
        #[arg(long)]
        refresh: bool,
    },
    /// Open Canopy web in the browser using a single-use signed-in link.
    Open {
        /// Canopy path to open.
        #[arg(value_name = "PATH", default_value = "/")]
        path: String,
    },
    /// Sign in to Canopy through your browser (fleetd keeps the key in the OS keychain).
    Login {
        /// Print the authorization URL without opening a browser.
        #[arg(long)]
        no_browser: bool,
        /// Replace the account already signed in without asking.
        #[arg(long)]
        replace: bool,
    },
    /// Sign out of Canopy and revoke fleet's key.
    Logout {
        /// Sign out even when the OS keychain is locked and fleet cannot
        /// revoke the stored key; revoke it in Canopy web yourself.
        #[arg(long)]
        force: bool,
    },
    /// Show or change the member's turn-signal preference.
    Telemetry {
        #[command(subcommand)]
        command: Option<CanopyTelemetryCommand>,
    },
    /// Show or change per-turn metadata sharing with Canopy.
    Ingest {
        #[command(subcommand)]
        command: Option<CanopyIngestCommand>,
    },
}

/// `fleet session focus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum FocusState {
    /// Turn Focus Mode on.
    On,
    /// Turn Focus Mode off.
    Off,
}

/// `fleet canopy telemetry`.
#[derive(Debug, Subcommand)]
pub(crate) enum CanopyTelemetryCommand {
    /// Show the current preference (the default).
    Show,
    /// Turn the Canopy turn signal on.
    On,
    /// Turn the Canopy turn signal off.
    Off,
}

/// `fleet canopy ingest`.
#[derive(Debug, Subcommand)]
pub(crate) enum CanopyIngestCommand {
    /// Show the current preference (the default).
    Show,
    /// Turn Canopy telemetry ingest on.
    On,
    /// Turn Canopy telemetry ingest off.
    Off,
}

/// Transport, slot and authentication options shared by add and edit.
#[derive(Debug, Args)]
pub(crate) struct McpServerOptions {
    /// Stdio executable.
    #[arg(long, value_name = "CMD")]
    pub(crate) command: Option<String>,
    /// Stdio argument (repeatable; on edit, replaces the argument list).
    #[arg(long = "arg", value_name = "ARG")]
    pub(crate) args: Vec<String>,
    /// Stdio environment slot as KEY or KEY=env:NAME, KEY=file:PATH, or KEY=keychain:SERVICE/ACCOUNT.
    #[arg(long = "env", value_name = "KEY[=<ref>]")]
    pub(crate) env: Vec<String>,
    /// Streamable HTTP URL.
    #[arg(long, value_name = "URL")]
    pub(crate) url: Option<String>,
    /// HTTP header slot as Name or Name=env:NAME, Name=file:PATH, or Name=keychain:SERVICE/ACCOUNT.
    #[arg(long = "header", value_name = "NAME[=<ref>]")]
    pub(crate) headers: Vec<String>,
    /// Optional server description.
    #[arg(long, value_name = "TEXT")]
    pub(crate) description: Option<String>,
    /// Use this person-managed reference for the bearer credential.
    #[arg(long, value_name = "REF")]
    pub(crate) bearer_ref: Option<String>,
    /// Create an unset bearer slot to fill with `secret set`.
    #[arg(long)]
    pub(crate) bearer: bool,
    /// Configure OAuth; sign in with `fleet mcp-server login NAME`.
    #[arg(long)]
    pub(crate) oauth: bool,
    /// OAuth scope (repeatable; replaces the scope list on edit).
    #[arg(long = "scope", value_name = "SCOPE", requires = "oauth")]
    pub(crate) scopes: Vec<String>,
    /// OAuth public client id.
    #[arg(long = "client-id", value_name = "ID", requires = "oauth")]
    pub(crate) client_id: Option<String>,
    /// OAuth redirect as HOST:PORT/PATH (localhost or 127.0.0.1).
    #[arg(long, value_name = "HOST:PORT/PATH", requires = "oauth")]
    pub(crate) callback: Option<String>,
}

/// `fleet mcp-server add`.
#[derive(Debug, Args)]
pub(crate) struct McpServerAddArgs {
    /// Lower-case server slug (up to 64 characters).
    pub(crate) name: String,
    #[command(flatten)]
    pub(crate) options: McpServerOptions,
    /// Read the bearer credential from one stdin line and store it in fleet's
    /// vault (never from argv).
    #[arg(long)]
    pub(crate) bearer_stdin: bool,
}

/// `fleet mcp-server edit`.
#[derive(Debug, Args)]
pub(crate) struct McpServerEditArgs {
    /// Managed MCP server name.
    pub(crate) name: String,
    #[command(flatten)]
    pub(crate) options: McpServerOptions,
    /// Remove this stdio environment slot (repeatable).
    #[arg(long = "clear-env", value_name = "KEY")]
    pub(crate) clear_env: Vec<String>,
    /// Remove this HTTP header slot (repeatable, case-insensitive).
    #[arg(long = "clear-header", value_name = "NAME")]
    pub(crate) clear_header: Vec<String>,
    /// Clear bearer or OAuth authentication settings.
    #[arg(long = "no-auth")]
    pub(crate) no_auth: bool,
}

/// `fleet mcp-server secret`.
#[derive(Debug, Subcommand)]
pub(crate) enum McpServerSecretCommand {
    /// Read one line from stdin and store it in the selected slot.
    Set(McpServerSecretArgs),
    /// Clear the selected slot and its stored value.
    Rm(McpServerSecretArgs),
}

/// A secret operation target. Values are never accepted as arguments.
#[derive(Debug, Args)]
#[command(group(ArgGroup::new("slot").required(true).multiple(false).args([
    "env", "header", "bearer", "client_secret",
])))]
pub(crate) struct McpServerSecretArgs {
    /// Managed MCP server name.
    pub(crate) name: String,
    /// Environment slot key.
    #[arg(long, value_name = "KEY")]
    pub(crate) env: Option<String>,
    /// HTTP header slot name.
    #[arg(long, value_name = "NAME")]
    pub(crate) header: Option<String>,
    /// Bearer credential slot.
    #[arg(long)]
    pub(crate) bearer: bool,
    /// OAuth client secret slot.
    #[arg(long = "client-secret")]
    pub(crate) client_secret: bool,
}

/// `fleet plugin add-marketplace`.
#[derive(Debug, Args)]
pub(crate) struct MarketplaceArgs {
    #[command(flatten)]
    pub(crate) source: PluginSourceArgs,
    /// Add only this plugin, by manifest name (repeatable). Nothing is added
    /// unless every named plugin is found.
    #[arg(long = "only", value_name = "NAME")]
    pub(crate) only: Vec<String>,
    /// List the plugins the marketplace holds and what adding each would do
    /// (new, unchanged, replaces), without adding anything.
    #[arg(long, conflicts_with = "only")]
    pub(crate) preview: bool,
}

/// `fleet plugin update`.
#[derive(Debug, Args)]
pub(crate) struct PluginUpdateArgs {
    /// Plugins to update (see `fleet plugin list`).
    #[arg(
        value_name = "NAME",
        required_unless_present = "all",
        conflicts_with = "all"
    )]
    pub(crate) names: Vec<String>,
    /// Update every plugin in the catalog.
    #[arg(long)]
    pub(crate) all: bool,
}

/// Where a plugin (or marketplace) is read from.
#[derive(Debug, Args)]
pub(crate) struct PluginSourceArgs {
    /// A directory, or a git URL (`https://...`, `git@host:...`, `*.git`).
    pub(crate) source: String,
    /// Branch or tag to clone (git sources only).
    #[arg(long, value_name = "REV")]
    pub(crate) rev: Option<String>,
    /// Plugin directory inside the repository (git sources only).
    #[arg(long, value_name = "DIR")]
    pub(crate) subdir: Option<String>,
}

/// Parses `PLUGIN:SKILL` for clap, with a pointed error.
fn parse_skill_ref(text: &str) -> Result<SkillRef, String> {
    text.parse::<SkillRef>().map_err(|_| {
        format!("`{text}` is not PLUGIN:SKILL (for example ud-perf:memory-audit; see `fleet plugin skills <plugin>`)")
    })
}

fn parse_extension_review(text: &str) -> Result<ExtensionConsent, String> {
    let mut fields = text.split(':');
    let (Some(id), Some(digest), Some(grants), Some(mode), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return Err("use ID:DIGEST:GRANTS:MODE from `fleet plugin skills <plugin>`".into());
    };
    if id.is_empty() || digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("supply the extension ID and the full root SHA-256".into());
    }
    let grants = if grants == "-" {
        Vec::new()
    } else {
        grants.split('+').map(str::to_owned).collect()
    };
    let mode = match mode {
        "declared" => ExtensionMode::Declared,
        "tools_only" => ExtensionMode::ToolsOnly,
        "panel_only" => ExtensionMode::PanelOnly,
        _ => return Err("use declared, tools_only or panel_only".into()),
    };
    Ok(ExtensionConsent {
        id: id.into(),
        digest: digest.to_ascii_lowercase(),
        grants,
        mode,
        stale: false,
        stamp: fleet_core::plugins::ApprovalStamp::default(),
        extra: serde_json::Map::new(),
    })
}

/// How to change a plugin selection (a session's or a project's default).
/// Without any flag the selection is shown.
#[derive(Debug, Args)]
pub(crate) struct PluginToggles {
    /// Person only: approve an extension. Use + between grants or - for none.
    /// Modes: declared, tools_only, panel_only. Select the plugin separately.
    #[arg(long, value_name = "ID:DIGEST:GRANTS:MODE", value_parser = parse_extension_review, conflicts_with_all = ["none", "only"])]
    pub(crate) enable_extension: Vec<ExtensionConsent>,
    /// Person only: change the mode of a current approval. Keep the full grant list.
    #[arg(long, value_name = "ID:DIGEST:GRANTS:MODE", value_parser = parse_extension_review, conflicts_with_all = ["none", "only"])]
    pub(crate) extension_mode: Vec<ExtensionConsent>,
    /// Person only: remove the approval without disabling the plugin.
    #[arg(long, value_name = "ID", conflicts_with_all = ["none", "only"])]
    pub(crate) disable_extension: Vec<String>,
    /// Switch a plugin on (repeatable).
    #[arg(long = "enable", value_name = "PLUGIN")]
    pub(crate) enable: Vec<String>,
    /// Switch a plugin off (repeatable).
    #[arg(long = "disable", value_name = "PLUGIN")]
    pub(crate) disable: Vec<String>,
    /// Switch a managed MCP server on (repeatable).
    #[arg(long = "enable-mcp", value_name = "NAME")]
    pub(crate) enable_mcp: Vec<String>,
    /// Switch a managed MCP server off (repeatable).
    #[arg(long = "disable-mcp", value_name = "NAME")]
    pub(crate) disable_mcp: Vec<String>,
    /// Switch a skill (back) on (repeatable).
    #[arg(long = "enable-skill", value_name = "PLUGIN:SKILL", value_parser = parse_skill_ref)]
    pub(crate) enable_skill: Vec<SkillRef>,
    /// Switch a skill, command or agent off (repeatable).
    #[arg(long = "disable-skill", value_name = "PLUGIN:SKILL", value_parser = parse_skill_ref)]
    pub(crate) disable_skill: Vec<SkillRef>,
    /// Replace the selection with no plugins.
    #[arg(
        long,
        conflicts_with_all = ["enable", "disable", "enable_mcp", "disable_mcp", "enable_skill", "disable_skill", "only"]
    )]
    pub(crate) none: bool,
    /// Replace the selection with exactly these plugins (all their skills on).
    #[arg(
        long,
        value_name = "PLUGIN[,PLUGIN...]",
        value_delimiter = ',',
        conflicts_with_all = ["enable", "disable", "enable_mcp", "disable_mcp", "enable_skill", "disable_skill", "none"]
    )]
    pub(crate) only: Vec<String>,
}

pub(crate) const EXT_WARNING: &str = "Extension data is temporary. A store can reopen empty.";
pub(crate) const EXT_USAGE: &str = fleet_protocol::response::ExtensionOutcome::USAGE;

#[derive(Subcommand)]
pub(crate) enum RunCommand {
    #[command(
        about = "List approved extensions, list tools or call one tool through a running daemon.",
        after_help = EXT_WARNING
    )]
    Ext {
        #[arg(
            long,
            help = "Target session for a person. An agent must omit this option."
        )]
        session: Option<String>,
        extension: Option<String>,
        tool: Option<String>,
        #[arg(help = "One JSON object or - for stdin (at most 1 MiB)")]
        arguments: Option<String>,
    },
    /// Read live GitHub data through Fleet's broker.
    Gh {
        #[command(subcommand)]
        command: GhCommand,
    },
    #[command(
        about = "List permitted managed stdio servers for this Claude session or call a permitted tool. Returns JSON."
    )]
    Mcp {
        #[arg(requires = "tool")]
        server: Option<String>,
        tool: Option<String>,
        #[arg(help = "JSON object (default: {}), or - to read it from stdin")]
        arguments: Option<String>,
    },
    /// Start a command that goes on after your turn, read its result, or stop it.
    ///
    /// For a local top-level session with full access, on Linux and macOS. The command runs in
    /// this folder, which must be in the checkout of the session. Fleet keeps only the absolute
    /// entries of a supplied PATH. The command takes argv, not a shell: use
    /// `-- env FOO=1 make test`, not `-- FOO=1 make test`.
    /// At its end the session gets one message without the output. Read the output with --get.
    /// If a restart of Fleet stops it, no end message comes: your next turn names the lost job.
    /// If Fleet says that the job may have started, do not retry. Inspect the worktree.
    BackgroundCmd {
        /// Read the status and, after the end, the output.
        #[arg(long, value_name = "ID", conflicts_with_all = ["argv", "timeout"])]
        get: Option<String>,
        /// Ask Fleet to stop the command and report the request if the command still runs.
        #[arg(long, value_name = "ID", conflicts_with_all = ["get", "argv", "timeout"])]
        stop: Option<String>,
        /// Stop the command after this time (at most 4h).
        #[arg(long, value_name = "DURATION", default_value = "30m", value_parser = job_timeout)]
        timeout: std::time::Duration,
        #[arg(last = true, required_unless_present_any = ["get", "stop"])]
        argv: Vec<String>,
    },
    /// Call a read-only Fleet tool.
    Tool {
        /// Fleet tool name.
        name: String,
        /// JSON object, or `-` to read it from stdin.
        #[arg(default_value = "{}")]
        arguments: String,
    },
}

fn job_timeout(text: &str) -> Result<std::time::Duration, String> {
    let end = fleet_client::when::after(text, fleet_core::Timestamp(0))?;
    let limit = std::time::Duration::from_millis(end.as_millis().unsigned_abs());
    if limit > std::time::Duration::from_hours(4) {
        return Err("the longest time is 4h".into());
    }
    Ok(limit)
}

impl std::fmt::Debug for RunCommand {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Ext { .. } => "Ext(<redacted>)",
            Self::Gh { .. } => "Gh(<redacted>)",
            Self::Mcp { .. } => "Mcp(<redacted>)",
            Self::Tool { .. } => "Tool(<redacted>)",
            Self::BackgroundCmd { .. } => "BackgroundCmd(<redacted>)",
        })
    }
}

#[derive(Subcommand)]
pub(crate) enum GhCommand {
    /// Read a pull request.
    Pr {
        #[command(subcommand)]
        command: GhPrCommand,
    },
}

#[derive(Subcommand)]
pub(crate) enum GhPrCommand {
    /// Read a live pull request. Always includes headRefOid.
    #[command(
        after_help = "Requires a running daemon and a local person or verified local session with full access.\nFor session callers: This works only in Claude sessions now. Support for Codex and ACP sessions comes later.\nReads any repository the daemon GitHub account can read. Prints its login on stderr.\nWindows sessions are refused. A local person can still read on Windows.\nFleet refuses sessions with input from outside this computer (such as Slack or web messages), their delegates and their forks, not independent local sessions. Fleet checks this mark again before the first reply byte.\n\nOne read = one token. The token is taken once at the start and used for all pages and retries. If Fleet sees that the token changed, the read stops (exit 70). A change that happens while a request is under way may not be seen; one answer always comes wholly from one token. In that case, a quota stop (75) can report the old account's quota.\n\nExit codes: 0 success, 1 reserved for a failed check, 2 usage or unknown field, 70 access, authority, detected token change, network or other error, 75 quota stop (reset time on stderr), 76 changed or mixed heads."
    )]
    View {
        #[arg(value_parser = clap::value_parser!(i32).range(1..))]
        number: i32,
        #[arg(short = 'R', long, value_name = "OWNER/REPO")]
        repo: String,
        #[arg(long, value_name = "FIELDS", help = format!("Comma-separated fields: {}", fleet_core::pull_request::PR_VIEW_FIELDS.join(", ")))]
        json: String,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum EndpointCommand {
    /// List endpoint profiles (stored and from config.toml).
    #[command(visible_alias = "ls")]
    List,
    /// Create or update a stored endpoint profile (same name = update).
    Add(EndpointAdd),
    /// Delete a stored endpoint profile.
    Rm {
        /// Profile name or id.
        endpoint: String,
    },
    /// Send one cheap request (GET /v1/models) through the profile's route.
    Test {
        /// Profile name or id.
        endpoint: String,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum ProxyCommand {
    /// Show the connection: URL, key reference, routes, the last check and
    /// the models the proxy serves.
    Show,
    /// Check the proxy (GET <url>/v1/models with the key) and save the
    /// connection only if the check is ok; a failed check changes nothing.
    /// A rejected key is not retried: after 5 wrong keys the proxy blocks
    /// this address for 30 minutes.
    Set(ProxySet),
    /// Re-check the saved connection and refresh its models (nothing checks
    /// it automatically).
    Test,
    /// Forget the saved connection.
    Rm,
}

#[derive(Debug, Args)]
pub(crate) struct ProxySet {
    /// The proxy's address (for example https://proxy.example.com; plain
    /// http:// only for this machine).
    #[arg(long)]
    pub(crate) url: String,
    /// Where the daemon reads the client key: env:NAME, file:PATH (mode 600)
    /// or keychain:SERVICE/ACCOUNT. Never the key itself. Omit for a proxy
    /// that wants no key.
    #[arg(long, value_name = "REF")]
    pub(crate) key_ref: Option<String>,
}

#[derive(Debug, Args)]
pub(crate) struct EndpointAdd {
    /// Profile name (letters, digits, `.`, `_`, `-`).
    pub(crate) name: String,
    /// Wire API of the endpoint.
    #[arg(long, value_enum)]
    pub(crate) api: EndpointApiArg,
    /// Base URL (for example http://127.0.0.1:8317).
    #[arg(long)]
    pub(crate) url: String,
    /// How the endpoint authenticates the harness.
    #[arg(long, value_enum, default_value = "none")]
    pub(crate) auth: EndpointAuthArg,
    /// Where the daemon reads the credential: env:NAME, file:PATH (mode 600) or
    /// keychain:SERVICE/ACCOUNT. The value itself is never sent to or stored by fleet.
    #[arg(long, value_name = "REF")]
    pub(crate) secret: Option<String>,
    /// Route through the loopback gateway (default) or hand the harness the real URL and key.
    #[arg(long, value_enum, default_value = "gateway")]
    pub(crate) via: EndpointViaArg,
    /// Extra static request header `Name=Value` (repeatable).
    #[arg(long = "header", value_name = "NAME=VALUE")]
    pub(crate) headers: Vec<String>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum EndpointApiArg {
    Anthropic,
    OpenaiResponses,
    OpenaiChat,
    Gemini,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum EndpointAuthArg {
    None,
    Bearer,
    ApiKey,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum EndpointViaArg {
    Gateway,
    Direct,
}

#[derive(Debug, Subcommand)]
pub(crate) enum HarnessesCommand {
    /// Show one harness: what it can do, its models and their efforts, its
    /// agents, and its daemon-wide settings (for Claude, the setting sources
    /// in force and where they come from).
    Show {
        /// The harness.
        #[arg(value_enum)]
        harness: HarnessArg,
    },
    /// Change a harness's daemon-wide settings. They apply to sessions
    /// started or resumed afterwards, never to an agent already running.
    #[command(group(ArgGroup::new("setting").required(true).args(["setting_sources"])))]
    Set {
        /// The harness.
        #[arg(value_enum)]
        harness: HarnessArg,
        /// Claude only: where its sessions read settings, CLAUDE.md and
        /// skills from (Claude's --setting-sources), comma-separated. `user`
        /// is your own ~/.claude (settings, hooks, permission rules, global
        /// CLAUDE.md, skills); `project` is the repository's CLAUDE.md,
        /// .claude/skills and .claude/settings.json; `local` is
        /// .claude/settings.local.json and CLAUDE.local.md. `none` loads
        /// nothing (what fleetd does when nothing is chosen). The choice is
        /// stored in fleetd and wins over config.toml's `[claude]
        /// setting_sources`; `default` forgets it, so config.toml applies
        /// again (else none).
        #[arg(long, value_name = "SOURCES|none|default", value_parser = parse_setting_sources)]
        setting_sources: Option<SettingSourcesArg>,
    },
}

/// A `--setting-sources` value: a choice to store, or `default` to forget it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SettingSourcesArg {
    /// Store these sources (possibly none).
    Set(SettingSources),
    /// Forget the stored choice.
    Default,
}

impl SettingSourcesArg {
    /// What the daemon is asked to store: `None` forgets the choice.
    pub(crate) const fn stored(self) -> Option<SettingSources> {
        match self {
            Self::Set(sources) => Some(sources),
            Self::Default => None,
        }
    }
}

fn parse_setting_sources(s: &str) -> Result<SettingSourcesArg, String> {
    if s.trim() == "default" {
        return Ok(SettingSourcesArg::Default);
    }
    s.parse().map(SettingSourcesArg::Set).map_err(|_| {
        format!("`{s}`: use user, project and/or local (comma-separated), none, or default")
    })
}

#[derive(Debug, Subcommand)]
pub(crate) enum PinCommand {
    /// List the pinned worktrees, then the pinned sessions (closed ones
    /// too, marked closed).
    List,
}

#[derive(Debug, Subcommand)]
pub(crate) enum TabsCommand {
    /// Move a tab to a position (1 = first).
    Move {
        /// Worktree (id, slug, or `<project>/<slug>`).
        worktree: String,
        /// The tab's session id.
        session: String,
        /// Target position, counting from 1 as `fleet tabs` shows it.
        index: usize,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum DaemonCommand {
    /// Start the daemon (a no-op if one is running).
    Start {
        /// Run `fleetd` in this terminal instead of detaching it.
        #[arg(long)]
        foreground: bool,
    },
    /// Ask the daemon to shut down and wait for it to exit.
    Stop {
        /// How long to wait for the process to exit, in seconds.
        #[arg(long, value_name = "SECS", default_value_t = 30)]
        timeout: u64,
    },
    /// Show daemon status without starting it (exit 3 if it is not running;
    /// on Windows, exit 1 if leftover discovery exists without a live daemon
    /// or verified startup marker).
    Status,
    /// Stop the daemon gracefully, wait for it to exit, and start it again
    /// from the `fleetd` next to `fleet` (e.g. after rebuilding).
    Restart {
        /// How long to wait for the old process to exit, in seconds.
        #[arg(long, value_name = "SECS", default_value_t = fleet_client::DAEMON_EXIT_WAIT_SECS)]
        timeout: u64,
    },
    /// Copy fleet's database to `copies/fleet.db` in the data folder, while
    /// fleetd works on. Returns when the copy runs. Only for the person.
    CopyStore,
    /// Show or change the daemon's agent limits: delegation depth and
    /// concurrency, prompt sizes, agent messaging, session caps. With no
    /// subcommand, `show`.
    Limits {
        #[command(subcommand)]
        command: Option<LimitsCommand>,
    },
    /// Show or change what the next fleetd start does with interrupted sessions.
    /// With no subcommand, `show`.
    Settings {
        #[command(subcommand)]
        command: Option<SettingsCommand>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum SettingsCommand {
    /// Show the settings and whether each is stored or the default.
    Show,
    /// Change one or both settings.
    Set(SettingsSet),
}

#[derive(Debug, Args)]
#[command(group = clap::ArgGroup::new("setting").required(true).multiple(true))]
pub(crate) struct SettingsSet {
    /// What the next fleetd start does with interrupted sessions.
    #[arg(long, value_enum, group = "setting")]
    pub(crate) on_restart: Option<OnRestartArg>,
    /// Whether a turn that fails on a usage or rate limit gets a "continue"
    /// scheduled for when the limit resets (applies at once).
    #[arg(long, value_enum, group = "setting")]
    pub(crate) auto_resume_usage_limit: Option<SwitchArg>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum SwitchArg {
    /// On (the default).
    On,
    /// Off.
    Off,
    /// Forget the stored choice and use the default.
    Default,
}

impl SwitchArg {
    pub(crate) const fn stored(self) -> Option<bool> {
        match self {
            Self::On => Some(true),
            Self::Off => Some(false),
            Self::Default => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum OnRestartArg {
    /// Resume interrupted sessions automatically (the default).
    AutoResume,
    /// Leave interrupted sessions for you to resume or dismiss.
    Manual,
    /// Forget the stored choice and use the default.
    Default,
}

impl OnRestartArg {
    pub(crate) const fn stored(self) -> Option<OnRestart> {
        match self {
            Self::AutoResume => Some(OnRestart::AutoResume),
            Self::Manual => Some(OnRestart::Manual),
            Self::Default => None,
        }
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum LimitsCommand {
    /// Every limit: its value, where it comes from (stored in fleetd,
    /// config.toml, or the default), its bounds, and when a change applies.
    Show,
    /// Change limits, stored in fleetd (they win over config.toml's
    /// `[daemon.limits]`; fleetd never writes config.toml). All or nothing: a
    /// value outside a limit's bounds (fleetd checks them and names them)
    /// changes nothing. Each takes a whole number in the limit's unit, or with
    /// a unit suffix (`64KiB`, `750ms`, `15min`); `reset` (alias `default`)
    /// forgets the stored value, so config.toml, else the default, applies
    /// again. Every limit applies at once except
    /// --max-live-sessions and --max-starting, which apply when fleetd next
    /// starts. Lowering a limit stops nothing that runs.
    Set(Box<LimitsSet>),
}

/// `fleet daemon limits set`: one flag per limit, named as in config.toml.
#[derive(Debug, Args)]
#[command(group(ArgGroup::new("limit").required(true).multiple(true).args([
    "max_delegation_depth", "max_tree_concurrency", "max_tree_delegations", "max_tree_queue",
    "max_prompt_bytes", "max_queued_bytes", "send_message_burst", "send_message_interval",
    "max_queued_messages", "notice_quiet", "notice_cap", "max_live_sessions", "max_starting",
    "idle_park_after",
])))]
pub(crate) struct LimitsSet {
    /// How deep delegates may nest, 0-32 (0: agents cannot delegate).
    /// Default 10.
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::MaxDelegationDepth))]
    pub(crate) max_delegation_depth: Option<LimitSetting>,
    /// Delegates running at once in one root session's tree, 1-1024; more
    /// wait in the tree's queue. Default 64. Running delegates hold live
    /// sessions, so near --max-live-sessions a few busy trees can use them
    /// all (allowed; nothing refuses it).
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::MaxTreeConcurrency))]
    pub(crate) max_tree_concurrency: Option<LimitSetting>,
    /// Delegations one tree may create over its life, 1-1000000. Default
    /// 4096.
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::MaxTreeDelegations))]
    pub(crate) max_tree_delegations: Option<LimitSetting>,
    /// Delegations one tree may keep waiting for a slot, 1-65536. Default
    /// 512.
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::MaxTreeQueue))]
    pub(crate) max_tree_queue: Option<LimitSetting>,
    /// Longest prompt or message an agent may pass to a delegate or a peer,
    /// 1KiB-1MiB. Default 64KiB.
    #[arg(long, value_name = "BYTES|reset", value_parser = limit(LimitKey::MaxPromptBytes))]
    pub(crate) max_prompt_bytes: Option<LimitSetting>,
    /// Prompts and messages held in queues, daemon-wide, 1MiB-1GiB. Default
    /// 64MiB.
    #[arg(long, value_name = "BYTES|reset", value_parser = limit(LimitKey::MaxQueuedBytes))]
    pub(crate) max_queued_bytes: Option<LimitSetting>,
    /// Agent messages (fleet_send_message) one session may send in a burst,
    /// 1-1000. Default 10.
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::SendMessageBurst))]
    pub(crate) send_message_burst: Option<LimitSetting>,
    /// After a burst, one more agent message per this long, 100ms-10min.
    /// Default 3s.
    #[arg(long, value_name = "MS|reset", value_parser = limit(LimitKey::SendMessageInterval))]
    pub(crate) send_message_interval: Option<LimitSetting>,
    /// Agent messages held for one busy or parked recipient, 1-1024.
    /// Default 16.
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::MaxQueuedMessages))]
    pub(crate) max_queued_messages: Option<LimitSetting>,
    /// Completion notices to a parent are batched until this long after the
    /// latest, 0-1min. Default 750ms.
    #[arg(long, value_name = "MS|reset", value_parser = limit(LimitKey::NoticeQuiet))]
    pub(crate) notice_quiet: Option<LimitSetting>,
    /// ...but never held longer than this after the first, 0-10min. Default
    /// 2500ms.
    #[arg(long, value_name = "MS|reset", value_parser = limit(LimitKey::NoticeCap))]
    pub(crate) notice_cap: Option<LimitSetting>,
    /// Sessions holding a live agent process at once, 1-8192; idle ones are
    /// parked to make room. Delegations that find none wait queued (people's
    /// own sessions go first). Applies at once: a raise starts waiting work,
    /// a lower value stops nothing. Default 256.
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::MaxLiveSessions))]
    pub(crate) max_live_sessions: Option<LimitSetting>,
    /// Sessions starting at once, 1-1024. Applies when fleetd next starts.
    /// Default 16.
    #[arg(long, value_name = "N|reset", value_parser = limit(LimitKey::MaxStarting))]
    pub(crate) max_starting: Option<LimitSetting>,
    /// Idle sessions are parked after this long, 10s-7d. Default 15min.
    #[arg(long, value_name = "SECS|reset", value_parser = limit(LimitKey::IdleParkAfter))]
    pub(crate) idle_park_after: Option<LimitSetting>,
}

impl LimitsSet {
    /// The changes asked for, in the order limits are listed.
    pub(crate) fn settings(&self) -> Vec<LimitSetting> {
        [
            self.max_delegation_depth,
            self.max_tree_concurrency,
            self.max_tree_delegations,
            self.max_tree_queue,
            self.max_prompt_bytes,
            self.max_queued_bytes,
            self.send_message_burst,
            self.send_message_interval,
            self.max_queued_messages,
            self.notice_quiet,
            self.notice_cap,
            self.max_live_sessions,
            self.max_starting,
            self.idle_park_after,
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

/// The value parser of one limit's flag: `reset` (or its alias `default`),
/// or a number in the limit's unit. The bounds are fleetd's to check: it
/// refuses a value outside them and names them, so this build never refuses
/// what a newer fleetd accepts.
fn limit(key: LimitKey) -> impl Fn(&str) -> Result<LimitSetting, String> + Clone {
    move |text: &str| {
        if matches!(text.trim(), "reset" | "default") {
            return Ok(LimitSetting::Reset(key));
        }
        key.parse_number(text)
            .map(|value| LimitSetting::Set(key, value))
            .map_err(|e| e.to_string())
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum ProjectCommand {
    /// Register a repository (a local path or a git URL).
    Add {
        /// Local path or remote Git URL. Fleet mirrors a local repository directly.
        /// The mirror's origin is the local path, not the checkout's own origin.
        source: String,
        /// Display name (default: derived from the source).
        #[arg(long)]
        name: Option<String>,
        /// Default branch (default: detected).
        #[arg(long)]
        branch: Option<String>,
        /// Return as soon as the project is registered and let the daemon
        /// create the mirror afterwards (`fleet project list` shows its
        /// state). Without it the command waits for the mirror.
        #[arg(long)]
        background: bool,
        /// Git URLs only (including file://): build the mirror from a local clone
        /// instead of downloading it. The URL remains the mirror's origin. Fleet
        /// hard-links the clone's objects and uses its upstream branches. The first
        /// fetch brings the mirror up to date. The clone is only read, and becomes
        /// the project's local repository. If it cannot be used (another
        /// repository, shallow, missing) the mirror is cloned from the URL
        /// and the command says so.
        #[arg(long, value_name = "PATH")]
        seed_from: Option<std::path::PathBuf>,
    },
    /// Try again to prepare a project whose mirror could not be created
    /// (state `failed` in `fleet project list`), or one that stays `preparing`
    /// although nothing prepares it.
    Retry {
        /// Project id or slug.
        project: String,
        /// Use this default branch instead of the one the project was added
        /// with (for a project that failed because that branch does not
        /// exist). An empty value detects it from the repository.
        #[arg(long)]
        branch: Option<String>,
    },
    /// List projects.
    #[command(visible_alias = "ls")]
    List,
    /// Move a project before or after another project in the list.
    #[command(
        group(ArgGroup::new("position").required(true).multiple(false).args(["before", "after"]))
    )]
    Move {
        /// Project id or slug.
        project: String,
        /// Place it before this project (id or slug).
        #[arg(long, value_name = "PROJECT")]
        before: Option<String>,
        /// Place it after this project (id or slug).
        #[arg(long, value_name = "PROJECT")]
        after: Option<String>,
    },
    /// Remove a project and Fleet's mirror of its repository.
    #[command(visible_alias = "remove")]
    Rm {
        /// Project id or slug.
        project: String,
        /// Remove even with commits that no remote has (person only).
        #[arg(long)]
        force: bool,
    },
    /// Change a project's source or worktree-reuse policy.
    #[command(
        group(
            ArgGroup::new("project_update")
                .required(true)
                .multiple(true)
                .args(["source", "warm_pool", "reuse_keep", "reuse_keep_clear"])
        )
    )]
    Set {
        /// Project id or slug.
        project: String,
        /// Git URL that shares history with the current source by default.
        #[arg(long, value_name = "URL")]
        source: Option<String>,
        /// Allow a source with no shared history (person only). Fleet does not
        /// rebase or merge existing worktrees. Do not push old worktree
        /// branches to the new source. Reapply their commits as patches on a
        /// new worktree.
        #[arg(long, requires = "source")]
        allow_unrelated_history: bool,
        /// Maximum recyclable worktrees to keep warm, or `none` for no cap.
        #[arg(long, value_name = "N|none")]
        warm_pool: Option<String>,
        /// Keep this top-level path across reuse; repeat to replace the list.
        #[arg(long, value_name = "PATH", conflicts_with = "reuse_keep_clear")]
        reuse_keep: Vec<String>,
        /// Clear the extra paths kept across reuse.
        #[arg(long, conflicts_with = "reuse_keep")]
        reuse_keep_clear: bool,
    },
    /// Set the project's local repository (your own checkout), so its
    /// existing worktrees can be discovered and attached.
    SetRepo {
        /// Project id or slug.
        project: String,
        /// Path to your checkout of the project's repository.
        path: std::path::PathBuf,
    },
    /// Show or change the project's default plugins (what new sessions start
    /// with). Existing sessions are not touched.
    Plugins {
        /// Project id or slug.
        project: String,
        #[command(flatten)]
        toggles: PluginToggles,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum WorktreeCommand {
    /// Create a worktree and wait for the checkout to finish.
    New {
        /// Project id or slug.
        project: String,
        /// Worktree slug (default: generated; unavailable when reusing).
        #[arg(long, conflicts_with = "reuse")]
        slug: Option<String>,
        /// Ref to branch from (default: the project's default branch).
        #[arg(long, value_name = "REF")]
        base: Option<String>,
        /// Branch name (default: derived from the slug).
        #[arg(long)]
        branch: Option<String>,
        /// Reuse a finished worktree, or create one if none is available. A reused checkout keeps its slug and waits for reset.
        #[arg(long, value_name = "WORKTREE", num_args = 0..=1)]
        #[expect(
            clippy::option_option,
            reason = "distinguishes absent --reuse, bare --reuse, and a named checkout"
        )]
        reuse: Option<Option<String>>,
        /// Stop sessions and discard uncommitted work in a named checkout.
        #[arg(long, requires = "reuse")]
        force: bool,
        /// Return as soon as the worktree is registered.
        #[arg(long, conflicts_with = "reuse")]
        no_wait: bool,
        /// Put the worktree in this group (creates it when missing).
        #[arg(long, value_name = "LABEL")]
        group: Option<String>,
    },
    /// List worktrees with git status.
    #[command(visible_alias = "ls")]
    List {
        /// Only this project (id or slug).
        #[arg(long)]
        project: Option<String>,
        /// Only worktrees in this group (id or case-insensitive label).
        #[arg(long, value_name = "LABEL_OR_ID")]
        group: Option<String>,
    },
    /// Show a worktree's identity, path, status and split diff.
    Show {
        /// Worktree id, slug, exact label, or `<project>/<slug or label>`.
        worktree: String,
    },
    /// Move a worktree before or after another worktree in its project.
    #[command(
        group(ArgGroup::new("position").required(true).multiple(false).args(["before", "after"]))
    )]
    Move {
        /// Worktree id, slug, exact label, or `<project>/<slug or label>`.
        worktree: String,
        /// Place it before this worktree (id, slug, exact label, or project/slug).
        #[arg(long, value_name = "WORKTREE")]
        before: Option<String>,
        /// Place it after this worktree (id, slug, exact label, or project/slug).
        #[arg(long, value_name = "WORKTREE")]
        after: Option<String>,
    },
    /// Remove a worktree.
    ///
    /// Without --force, a file that Git ignores directly in the main folder
    /// refuses. Ignored files in folders, and paths that a reuse keeps
    /// (`fleet project set --reuse-keep`), are deleted with the worktree.
    /// A program that Fleet started before its last restart and that still
    /// works in the folder refuses, too.
    #[command(visible_alias = "remove")]
    Rm {
        /// Worktree id, slug, or `<project>/<slug>`.
        worktree: String,
        /// Remove even with uncommitted changes or live sessions.
        /// Local submodule data requires --force even after git submodule deinit.
        #[arg(long)]
        force: bool,
    },
    /// Mark a finished worktree recyclable, or undo that mark.
    ///
    /// Without --force, a file that Git ignores directly in the main folder
    /// refuses, except a path that a reuse keeps.
    Recycle {
        /// Worktree id, slug, or `<project>/<slug>`.
        worktree: String,
        /// Clear the recyclable mark.
        #[arg(long)]
        undo: bool,
        /// Stop sessions and allow uncommitted work to be discarded.
        #[arg(long)]
        force: bool,
    },
    /// Show advisory worktree paths and reuse state for an external build cache pruner.
    Hints {
        /// Only this project (id or slug).
        #[arg(long)]
        project: Option<String>,
    },
    /// Give a worktree a label, or take it off again (`--clear`). The label
    /// is a name for people (shown in `wt list` and the app instead of the
    /// branch, which stays visible); it is fleet metadata only, never written
    /// to the repository or the checkout, so it works for attached worktrees
    /// too. Every command that takes a worktree then also accepts the exact
    /// label where it takes a slug.
    Label {
        /// Worktree id, slug, exact label, or `<project>/<slug>`.
        worktree: String,
        /// The label (trimmed, at most 120 characters, no control
        /// characters); several words are joined with spaces.
        #[arg(required_unless_present = "clear", conflicts_with = "clear")]
        text: Vec<String>,
        /// Remove the label; the branch is the title again.
        #[arg(long)]
        clear: bool,
    },
    /// Put a worktree in a group, or remove it from its group (`--clear`).
    Group {
        /// Worktree id, slug, exact label, or `<project>/<slug>`.
        worktree: String,
        /// Group label; several words are joined with spaces.
        #[arg(required_unless_present = "clear", conflicts_with = "clear")]
        text: Vec<String>,
        /// Remove the worktree from its group.
        #[arg(long)]
        clear: bool,
    },
    /// Read, set or clear the tracked base branch used for worktree diffs.
    Base {
        /// Worktree id, slug, exact label, or `<project>/<slug>`.
        worktree: String,
        /// Existing ref to track (omit to read the tracked and effective base).
        #[arg(conflicts_with = "clear")]
        branch: Option<String>,
        /// Remove the override and use the project default.
        #[arg(long)]
        clear: bool,
    },
    /// Re-scan git status now.
    Refresh {
        /// Worktrees (id, slug, or `<project>/<slug>`).
        #[arg(required = true)]
        worktrees: Vec<String>,
    },
    /// Scan a project's own repository for existing worktrees (`git worktree
    /// list`), marking those already tracked. Nothing is tracked until you
    /// attach it.
    #[command(visible_alias = "discover")]
    Scan {
        /// Project id or slug.
        project: String,
    },
    /// Track existing worktrees of your own repository (never moved, copied
    /// or deleted by fleet). Name the paths, or take everything a fresh scan
    /// finds that is not tracked yet with `--all` (or both).
    Attach {
        /// Project id or slug.
        project: String,
        /// Root directories of the worktrees.
        #[arg(required_unless_present = "all")]
        paths: Vec<std::path::PathBuf>,
        /// Worktree slug (default: derived from the directory name); only
        /// with a single path.
        #[arg(long, requires = "paths")]
        slug: Option<String>,
        /// Also attach every worktree a fresh scan finds that is not tracked
        /// yet.
        #[arg(long)]
        all: bool,
    },
    /// Stop tracking an attached worktree (its files stay untouched).
    Detach {
        /// Worktree id, slug, or `<project>/<slug>`.
        worktree: String,
        /// Stop live sessions in it instead of refusing.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum GroupCommand {
    /// List worktree groups and their member counts.
    List {
        /// Only this project (id or slug); otherwise infer from the current
        /// worktree or list every project.
        #[arg(long)]
        project: Option<String>,
    },
    /// Create a group or update its color, retention, or label.
    #[command(group(
        ArgGroup::new("retention")
            .multiple(false)
            .args(["retain", "no_retain"])
    ))]
    Set {
        /// Group label (case-insensitive within the project).
        label: String,
        /// Only this project (id or slug).
        #[arg(long)]
        project: Option<String>,
        /// Set the group color (neutral or categorical_1 through categorical_6).
        #[arg(long, value_name = "COLOR")]
        color: Option<String>,
        /// Keep the group when it has no worktrees.
        #[arg(long)]
        retain: bool,
        /// Delete the group when its last worktree leaves.
        #[arg(long = "no-retain")]
        no_retain: bool,
        /// Rename an existing group; the group must already exist.
        #[arg(long, value_name = "NEW")]
        rename: Option<String>,
    },
    /// Remove a group, optionally ungrouping its worktrees first.
    Rm {
        /// Group label or id.
        label: String,
        /// Only this project (id or slug).
        #[arg(long)]
        project: Option<String>,
        /// Remove the group and leave its worktrees ungrouped.
        #[arg(long)]
        ungroup: bool,
    },
    /// Move a group before or after another group or an ungrouped worktree.
    #[command(group(
        ArgGroup::new("position")
            .required(true)
            .multiple(false)
            .args(["before", "after"])
    ))]
    Move {
        /// Group label or id.
        label: String,
        /// Place it before this group or ungrouped worktree.
        #[arg(long, value_name = "GROUP_OR_WORKTREE")]
        before: Option<String>,
        /// Place it after this group or ungrouped worktree.
        #[arg(long, value_name = "GROUP_OR_WORKTREE")]
        after: Option<String>,
        /// Only this project (id or slug).
        #[arg(long)]
        project: Option<String>,
    },
}

/// Harness families.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum HarnessArg {
    Claude,
    Codex,
    Acp,
    Fake,
}

impl From<HarnessArg> for HarnessKind {
    fn from(arg: HarnessArg) -> Self {
        match arg {
            HarnessArg::Claude => Self::Claude,
            HarnessArg::Codex => Self::Codex,
            HarnessArg::Acp => Self::Acp,
            HarnessArg::Fake => Self::Fake,
        }
    }
}

/// Codex inference speeds, separate from reasoning effort.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum SpeedArg {
    Normal,
    Fast,
    Ultrafast,
}

impl From<SpeedArg> for fleet_core::SessionSpeed {
    fn from(arg: SpeedArg) -> Self {
        match arg {
            SpeedArg::Normal => Self::Normal,
            SpeedArg::Fast => Self::Fast,
            SpeedArg::Ultrafast => Self::Ultrafast,
        }
    }
}

/// Autonomy levels.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum ModeArg {
    Ask,
    AcceptEdits,
    Plan,
    FullAccess,
}

impl From<ModeArg> for PermissionMode {
    fn from(arg: ModeArg) -> Self {
        match arg {
            ModeArg::Ask => Self::Ask,
            ModeArg::AcceptEdits => Self::AcceptEdits,
            ModeArg::Plan => Self::Plan,
            ModeArg::FullAccess => Self::FullAccess,
        }
    }
}

/// `fleet session schedule`.
#[derive(Debug, Args)]
#[command(group(ArgGroup::new("when").required(true).multiple(false).args(["at", "in_"])))]
pub(crate) struct ScheduleArgs {
    /// Session id.
    pub(crate) session: String,
    /// The message (`-` reads it from stdin).
    pub(crate) text: String,
    /// When to send it: a local `HH:MM` (today, or tomorrow once that has
    /// passed) or an RFC 3339 time (`2026-11-10T09:00:00-05:00`).
    #[arg(long, value_name = "TIME")]
    pub(crate) at: Option<String>,
    /// How long from now: a number and s, m, h or d (`90s`, `15m`, `2h`, `1d`).
    #[arg(long = "in", value_name = "DURATION")]
    pub(crate) in_: Option<String>,
    /// Repeat at a fixed interval, from 60 seconds to 366 days (for example, 24h).
    #[arg(long, value_name = "DURATION")]
    pub(crate) every: Option<String>,
    /// Attach a file from disk (repeatable, up to 10); it is read when the
    /// message is sent. Pasted uploads cannot be scheduled.
    #[arg(long = "attach", value_name = "PATH")]
    pub(crate) attach: Vec<PathBuf>,
    /// Only send in these states, checked when it is sent. Running and
    /// awaiting-approval require --steer.
    #[arg(long, value_enum, value_delimiter = ',', num_args = 1)]
    pub(crate) if_state: Option<Vec<StateArg>>,
    /// Steer an active turn when supported, or wait to start a new turn.
    #[arg(long)]
    pub(crate) steer: bool,
}

/// `fleet scheduled ...`.
#[derive(Debug, Subcommand)]
pub(crate) enum ScheduledCommand {
    /// Scheduled sends, soonest due first: pending and sending ones, or with
    /// `--all` the sent, failed, outcome-unknown and cancelled ones too.
    List {
        /// Only this session's.
        #[arg(long, value_name = "SESSION")]
        session: Option<String>,
        /// Also list sent, failed, outcome-unknown and cancelled sends.
        #[arg(long)]
        all: bool,
    },
    /// Show one scheduled send.
    Show {
        /// Scheduled send id (`sch_...`).
        id: String,
    },
    /// Cancel a pending scheduled send.
    Cancel {
        /// Scheduled send id (`sch_...`).
        id: String,
    },
    /// Move a pending scheduled send and/or replace its text.
    #[command(group(ArgGroup::new("change").required(true).multiple(true).args(["at", "in_", "text"])))]
    #[command(group(ArgGroup::new("when").multiple(false).args(["at", "in_"])))]
    Update {
        /// Scheduled send id (`sch_...`).
        id: String,
        /// The new time: a local `HH:MM` or an RFC 3339 time.
        #[arg(long, value_name = "TIME")]
        at: Option<String>,
        /// The new time, from now: `90s`, `15m`, `2h`, `1d`.
        #[arg(long = "in", value_name = "DURATION")]
        in_: Option<String>,
        /// The new text (`-` reads it from stdin).
        #[arg(long)]
        text: Option<String>,
    },
}

/// Session states, for filtering.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum StateArg {
    Starting,
    Idle,
    Running,
    AwaitingApproval,
    Parked,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum SendTurnIfBusyArg {
    Queue,
    Reject,
}

impl From<SendTurnIfBusyArg> for fleet_protocol::request::SendTurnIfBusy {
    fn from(value: SendTurnIfBusyArg) -> Self {
        match value {
            SendTurnIfBusyArg::Queue => Self::Queue,
            SendTurnIfBusyArg::Reject => Self::Reject,
        }
    }
}

/// Interruption causes, for filtering interrupted sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum InterruptionCauseArg {
    Shutdown,
    Crash,
    UsageLimit,
}

impl From<InterruptionCauseArg> for InterruptionCause {
    fn from(arg: InterruptionCauseArg) -> Self {
        match arg {
            InterruptionCauseArg::Shutdown => Self::Shutdown,
            InterruptionCauseArg::Crash => Self::Crash,
            InterruptionCauseArg::UsageLimit => Self::UsageLimit,
        }
    }
}

impl From<StateArg> for SessionStateKind {
    fn from(arg: StateArg) -> Self {
        match arg {
            StateArg::Starting => Self::Starting,
            StateArg::Idle => Self::Idle,
            StateArg::Running => Self::Running,
            StateArg::AwaitingApproval => Self::AwaitingApproval,
            StateArg::Parked => Self::Parked,
            StateArg::Stopped => Self::Stopped,
            StateArg::Failed => Self::Failed,
        }
    }
}

fn parse_select(text: &str) -> Result<Box<SelectChoice>, &'static str> {
    let (id, value) = text
        .split_once('=')
        .filter(|(id, value)| !id.is_empty() && !value.is_empty())
        .ok_or("Use ID=VALUE.")?;
    Ok(Box::new(SelectChoice {
        id: id.into(),
        value: value.into(),
    }))
}

#[derive(Debug, Args)]
#[command(group(ArgGroup::new("target").required(true).args(["worktree", "cwd"])))]
pub(crate) struct SessionNew {
    /// Harness family to run.
    #[arg(long, value_enum)]
    pub(crate) harness: HarnessArg,
    /// Agent within the family (for example an ACP agent id).
    #[arg(long)]
    pub(crate) agent: Option<String>,
    /// Work in this worktree (id, slug, or `<project>/<slug>`).
    #[arg(long, value_name = "WORKTREE")]
    pub(crate) worktree: Option<String>,
    /// Work in this directory.
    #[arg(long, value_name = "DIR")]
    pub(crate) cwd: Option<PathBuf>,
    /// Model id (default: the harness default).
    #[arg(long)]
    pub(crate) model: Option<String>,
    /// Reasoning effort, for example `low`, `medium`, `high` (default: the
    /// model's own). `fleet harnesses` lists what each model accepts.
    #[arg(long, value_name = "LEVEL")]
    pub(crate) effort: Option<String>,
    /// Set one extra select option that the ACP route offers.
    #[arg(long, value_name = "ID=VALUE", value_parser = parse_select)]
    pub(crate) select: Option<Box<SelectChoice>>,
    /// Codex inference speed (default: normal). Ultrafast requires account support.
    #[arg(long, value_enum)]
    pub(crate) speed: Option<SpeedArg>,
    #[arg(
        long,
        value_name = "true|false",
        conflicts_with = "select",
        help = "Override the Codex or Claude native subagent restriction at launch"
    )]
    pub(crate) disable_native_subagents: Option<bool>,
    /// Autonomy level.
    #[arg(long, value_enum)]
    pub(crate) mode: Option<ModeArg>,
    /// Session title (default: derived from the prompt).
    #[arg(long)]
    pub(crate) title: Option<String>,
    /// First prompt to run.
    #[arg(long)]
    pub(crate) prompt: Option<String>,
    /// Stream the first turn's output and exit when it ends.
    #[arg(long, requires = "prompt")]
    pub(crate) wait: bool,
    /// Route through this endpoint profile (name or id), for example the
    /// account proxy's `cpa-claude` / `cpa-codex`.
    #[arg(long, value_name = "PROFILE")]
    pub(crate) endpoint: Option<String>,
    /// Do not use the harness's default endpoint / account proxy.
    #[arg(long, conflicts_with = "endpoint")]
    pub(crate) no_endpoint: bool,
    /// Enable this plugin for the session (repeatable or comma-separated).
    /// Without --plugin the project's default plugins apply.
    #[arg(
        long = "plugin",
        value_name = "PLUGIN",
        value_delimiter = ',',
        conflicts_with = "no_plugins"
    )]
    pub(crate) plugin: Vec<String>,
    /// Enable this managed MCP server for the session (repeatable). Without
    /// --mcp-server, the project's managed MCP defaults apply.
    #[arg(long = "mcp-server", value_name = "NAME")]
    pub(crate) mcp_server: Vec<String>,
    /// Start without any plugin, ignoring the project's default.
    #[arg(long)]
    pub(crate) no_plugins: bool,
    /// Switch a skill, command or agent off (repeatable).
    #[arg(long = "disable-skill", value_name = "PLUGIN:SKILL", value_parser = parse_skill_ref)]
    pub(crate) disable_skill: Vec<SkillRef>,
}

#[derive(Debug, Args)]
pub(crate) struct SessionPage {
    /// Return one page in ID order (1 to 500 sessions). JSON has items and an optional next cursor.
    /// Tab moves do not change ID order. Changes to filter matches can add or remove sessions ahead of the cursor.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=500))]
    pub(crate) limit: Option<u32>,
    /// Continue after the ID in the previous page's next cursor. Each page uses the filters you specify.
    #[arg(long, requires = "limit")]
    pub(crate) cursor: Option<String>,
}

#[derive(Debug, Subcommand)]
pub(crate) enum SessionCommand {
    /// Create a session, optionally running a first prompt.
    New(SessionNew),
    /// List sessions.
    #[command(visible_alias = "ls")]
    List {
        /// Only sessions of this project (id or slug).
        #[arg(long)]
        project: Option<String>,
        /// Only sessions in this worktree (id, slug, or `<project>/<slug>`).
        #[arg(long)]
        worktree: Option<String>,
        /// Only sessions in this state (repeatable).
        #[arg(long, value_enum)]
        state: Vec<StateArg>,
        /// Also list closed (hidden) sessions.
        #[arg(long)]
        hidden: bool,
        #[command(flatten)]
        page: SessionPage,
    },
    /// List, resume or dismiss sessions interrupted by a daemon shutdown or crash, or a usage limit.
    #[command(args_conflicts_with_subcommands = true)]
    Interrupted {
        #[command(flatten)]
        command: InterruptedArgs,
    },
    /// Move a session before or after a sibling session.
    #[command(
        group(ArgGroup::new("position").required(true).multiple(false).args(["before", "after"]))
    )]
    Move {
        /// Session id.
        session: String,
        /// Place it before this sibling session (id).
        #[arg(long, value_name = "SESSION")]
        before: Option<String>,
        /// Place it after this sibling session (id).
        #[arg(long, value_name = "SESSION")]
        after: Option<String>,
    },
    /// Show one session.
    Show {
        /// Session id.
        session: String,
    },
    /// Confirm a saved ACP binding. Only the daemon owner can do this.
    RepairAcpBinding {
        /// Session id.
        session: String,
    },
    /// List ACP lifecycle fences or retry an eligible attempt as the daemon owner.
    AcpFences {
        /// Continue from the cursor on the previous page.
        #[arg(long, conflicts_with = "retry")]
        after: Option<fleet_core::OperationId>,
        /// Retry an eligible rowless close or a provably unsent fork discard.
        #[arg(long)]
        retry: Option<fleet_core::OperationId>,
    },
    /// Show durable token totals and one page of turn reports.
    Usage {
        /// Session id.
        session: String,
        /// Cursor from the preceding usage page.
        #[arg(long)]
        cursor: Option<String>,
        /// Maximum turns to return (default 100, maximum 500).
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Change a session's model, reasoning effort, speed, permission mode or auth. A
    /// model, effort or speed applies before the next turn; a running turn is never
    /// touched. `default` resets model or effort. A permission mode reaches a live
    /// agent at once, even mid-turn; `full-access` on a session not created
    /// in it restarts the agent before its next turn. An auth change must be
    /// used alone on a settled, resumable session; it parks a live idle agent
    /// and the next message resumes the same conversation with the chosen auth.
    /// Start a new Antigravity session to change between native and Gemini auth.
    /// `--harness` queues a harness handoff instead: the next message (not a
    /// scheduled message, a report, or a message from a phone or Slack) parks
    /// this agent, opens the new harness (a new conversation, or the one it
    /// had when the session left it) and sends it selected recent history in
    /// front of the message. A conditional message (`--if-state`) applies the
    /// change when nothing stands in its way; otherwise it runs on the present
    /// agent and the change waits. `--model` and `--effort` given with it are the
    /// new harness's. Background work refuses it unless `--force` with a
    /// `--stop <token>` for each running task, which stops that work and
    /// lists it. `--cancel-handoff` drops a pending handoff.
    #[command(group(ArgGroup::new("what").required(true).multiple(true).args(["model", "effort", "speed", "mode", "endpoint", "no_endpoint", "harness", "cancel_handoff", "reaffirm_model_choice"])))]
    Set {
        /// Session id.
        session: String,
        /// New model id, or `default` for the harness default.
        #[arg(long)]
        model: Option<String>,
        /// New reasoning effort (`low`, `high`, ...), or `default` for the
        /// model's own.
        #[arg(long, value_name = "LEVEL")]
        effort: Option<String>,
        /// Codex inference speed. Ultrafast requires account/model catalog support.
        #[arg(long, value_enum)]
        speed: Option<SpeedArg>,
        /// New autonomy level.
        #[arg(long, value_enum)]
        mode: Option<ModeArg>,
        /// Route through this endpoint profile (name or id). Use alone.
        #[arg(long, value_name = "PROFILE", conflicts_with_all = ["no_endpoint", "model", "effort", "speed", "mode"])]
        endpoint: Option<String>,
        /// Use the harness's native sign-in, bypassing default endpoints.
        /// Use alone.
        #[arg(long, conflicts_with_all = ["endpoint", "model", "effort", "speed", "mode"])]
        no_endpoint: bool,
        /// Hand the session to another harness with its next message, but not
        /// with a scheduled message, a report, or a message from a phone or
        /// Slack (`--model`/`--effort` are for that harness). Picking the current
        /// harness cancels a pending handoff.
        #[arg(long, value_enum, conflicts_with_all = ["endpoint", "no_endpoint", "speed", "mode", "cancel_handoff", "reaffirm_model_choice"])]
        harness: Option<HarnessArg>,
        /// The ACP agent of `--harness acp` (e.g. `antigravity`); the
        /// development `fake` harness takes its test agents too.
        #[arg(long, requires = "harness")]
        agent: Option<String>,
        /// With `--harness`: stop the background work named with `--stop`
        /// (listed in the answer). Work it does not name refuses the
        /// handoff; the refusal lists each task's token.
        #[arg(long, requires = "harness")]
        force: bool,
        /// With `--force`: the token of a running task to stop, as `session
        /// show` or the refusal lists it. Repeat for each task.
        #[arg(long, value_name = "TOKEN", requires = "force")]
        stop: Vec<fleet_core::ItemId>,
        /// Drop a pending harness handoff. Use alone.
        #[arg(long, conflicts_with_all = ["model", "effort", "speed", "mode", "endpoint", "no_endpoint", "reaffirm_model_choice"])]
        cancel_handoff: bool,
        /// Save the exact model choice revision shown by resume. Use alone.
        #[arg(long, value_name = "REVISION", conflicts_with_all = ["model", "effort", "speed", "mode", "endpoint", "no_endpoint"])]
        reaffirm_model_choice: Option<fleet_core::RequestId>,
    },
    /// Show or change a session's plugins and skills. A change applies at the
    /// next turn; a running turn is never touched.
    Plugins {
        /// Session id.
        session: String,
        #[command(flatten)]
        toggles: PluginToggles,
    },
    /// List the skills and commands a session offers: what its composer's
    /// `/` menu shows (`$` skills on Codex). It is the agent's own list with
    /// the session's plugins laid over it, so a plugin switched on or off
    /// shows at once, before the agent applies it at the next turn.
    Commands {
        /// Session id.
        session: String,
    },
    /// Show a session's gateway route: requests, rejections and, for an
    /// account proxy, the accounts that served it.
    Route {
        /// Session id.
        session: String,
    },
    /// Send a prompt to a session. A parked session is resumed by it, and so
    /// is a stopped one that can resume (it runs the prompt as its turn, with
    /// any delegate reports it missed in front). A busy session refuses the
    /// prompt unless you use --steer, --next-turn or the send qualifies for holding.
    /// Without --wait, Fleet can hold a person's plain-text send to a busy
    /// top-level Antigravity session.
    /// Fleet skips a held message if its sender loses permission. A refused
    /// or unconfirmed start cancels later holds with a notice for each.
    Send {
        /// Session id.
        session: String,
        /// The prompt (`-` reads it from stdin).
        text: String,
        /// Attach a file (repeatable, up to 10). The daemon copies it into
        /// the session's attachment folder; images reach agents that take
        /// them as images, other files as paths they read. Folders are refused.
        #[arg(long = "attach", value_name = "PATH")]
        attach: Vec<PathBuf>,
        /// Only send in these states, checked atomically by the daemon.
        /// Exactly idle,parked permits holding until idle on a running
        /// top-level Antigravity session. Use --if-busy reject to check now.
        /// Running and awaiting-approval require --steer.
        #[arg(long, value_enum, value_delimiter = ',', num_args = 1)]
        if_state: Option<Vec<StateArg>>,
        /// Steer an active turn; otherwise start a turn (opt-in).
        #[arg(long)]
        steer: bool,
        /// Start now if idle; on a busy top-level session hold nonempty text for
        /// the next turn instead of steering. A held receipt returns even with --wait.
        /// A Claude session that still has a late steer can lose the held text.
        #[arg(long, conflicts_with_all = ["steer", "attach", "idempotency_key"])]
        next_turn: bool,
        /// Retry a start or queued send, not a steer. A key prevents holding.
        /// Fleet generates a key for delegate queueing if you omit it.
        #[arg(long)]
        idempotency_key: Option<String>,
        /// Queue when a waiting delegate needs a slot, or reject without queueing.
        #[arg(long, value_enum, default_value = "queue")]
        if_busy: SendTurnIfBusyArg,
        /// Stream an immediate turn until it ends. For held or queued sends, print the receipt and exit.
        #[arg(long)]
        wait: bool,
        /// A short name for the program that sends this (for example
        /// `fleet board`). Fleet records it as the message's source label, and
        /// a desktop app that shows sources shows "Sent from <name>" above
        /// the message. Display text only: fleet cleans it and cuts it to 40
        /// characters, and drops an agent's label.
        #[arg(long, value_name = "NAME", env = "FLEET_SEND_SOURCE")]
        source: Option<String>,
    },
    /// Send a message to a session later, through the same path as `send`:
    /// at a time (`--at 09:00`, local, or RFC 3339) or after a while
    /// (`--in 15m`). Attached files are read when it is sent; `--if-state`
    /// and `--steer` are checked then too.
    Schedule(ScheduleArgs),
    /// Add guidance to a running turn. Claude and Codex support it. An ACP agent that
    /// advertises steering takes one steer per running turn. Other ACP agents, and the
    /// Antigravity preset, return `Unsupported` (exit 5): wait for the turn to end or
    /// interrupt it, then use `fleet session send`. A raw `/compact` steer to
    /// Antigravity ACP is refused with exit 1.
    Steer {
        /// Session id.
        session: String,
        /// Guidance (`-` reads stdin).
        text: String,
        /// Attach a file (repeatable, up to 10).
        #[arg(long = "attach", value_name = "PATH")]
        attach: Vec<PathBuf>,
    },
    /// Interrupt the running turn.
    Interrupt {
        /// Session id.
        session: String,
        /// Also interrupt every descendant's running turn.
        #[arg(long)]
        tree: bool,
    },
    /// Approve a pending request.
    Approve(Respond),
    /// Deny a pending request.
    Deny(Respond),
    /// Answer an agent's questions (a pending request that lists questions,
    /// as `fleet session show` prints it). Name a question
    /// by its number (1, 2, ...) or its id, an option by its label or
    /// number; with a single question the question can be left out. A
    /// question you do not answer is skipped. An agent that asked while it
    /// keeps working gets the answers as a message from you.
    Answer(AnswerArgs),
    /// Release the session's agent process but keep it resumable.
    Park {
        /// Session id.
        session: String,
    },
    /// Bring a stopped (or parked) session back: its agent starts on the
    /// native conversation and the session ends idle, without a turn. This
    /// clears any interruption record without a continuation; use
    /// `session interrupted resume` to continue a mid-turn session. Refused,
    /// with the reason, when the session cannot be resumed. A running session
    /// is left as it is. (Sending a message to a stopped session does this too
    /// and runs the message as the turn.)
    /// A person can also resume a failed session. --tree opens no failed session below it.
    Resume {
        /// Session id.
        session: String,
        /// Also reopen every stopped descendant, as parked (each starts on
        /// its first message).
        #[arg(long)]
        tree: bool,
    },
    /// Fork a session: a new session in the same worktree, right after it,
    /// with the same harness and settings. Copies its conversation and its
    /// transcript through the recorded native point. Titled "<title> (fork)";
    /// ends idle, without a turn; the source is left as it is. Refused, with
    /// the reason, when the harness cannot fork at the point, no point is
    /// recorded, a turn is running, or it is a delegate.
    Fork {
        /// Session id.
        session: String,
        /// Start a new native conversation without history (local person only,
        /// for a repaired session whose history remains fenced).
        #[arg(long)]
        fresh_history: bool,
    },
    /// Preview and confirm retirement of a permanently blocked dispatch.
    RepairDispatchBlocked {
        /// Session id.
        session: String,
    },
    /// Look up the exact outcome of a dispatch repair without retrying it.
    DispatchRepairOutcome {
        session: String,
        turn: fleet_core::TurnId,
        attempt: fleet_core::RequestId,
    },
    /// Compact a session's conversation in place: the agent summarizes its
    /// history and the session keeps its id, worktree, delegates and pending
    /// approvals. Claude, Codex, and ACP agents with compaction support can
    /// compact. The `antigravity` preset requires the agent to advertise
    /// `/compact`. Codex requires an idle session and can interrupt a turn
    /// that races the idle check. Other supported agents compact as a turn
    /// and can queue it behind the running turn.
    /// Refused, with the reason, for a delegate, a
    /// parked, stopped or failed session, a harness that cannot compact, or a
    /// pending approval, question or proposed plan without `--confirm`.
    Compact {
        /// Session id.
        session: String,
        /// What the summary should keep (Claude only; up to 2,000
        /// characters).
        #[arg(long)]
        instructions: Option<String>,
        /// Compact even with a pending approval, question or proposed plan
        /// (it stays pending).
        #[arg(long)]
        confirm: bool,
        /// Follow the compaction turn, or on Codex wait for a thread compaction
        /// observation (which can be automatic).
        #[arg(long)]
        wait: bool,
    },
    /// Inspect or explicitly repair a stranded Codex compaction marker (person only).
    RepairCompactionMarker {
        /// Exact session UUID. Aliases and prefixes are not accepted.
        session: String,
        /// Apply the one-use confirmation from a dry run.
        #[arg(long)]
        apply: Option<String>,
    },
    /// End a session (its children keep running unless `--tree`).
    Stop {
        /// Session id.
        session: String,
        /// Also stop every descendant.
        #[arg(long)]
        tree: bool,
    },
    /// Discard unsent uploads for one session (person only).
    DiscardStagedUploads { session: String },
    /// Rename a session (its tab).
    Rename {
        /// Session id.
        session: String,
        /// The new title.
        title: String,
    },
    /// Turn Focus Mode on or off. In Focus Mode the person's app shows only
    /// their own messages and the agent's focused responses
    /// (`fleet_send_focused_response`). The daemon refuses `on` for a session
    /// whose agent cannot use that tool.
    Focus {
        /// Session id.
        session: String,
        /// `on` or `off`.
        state: FocusState,
    },
    /// Close a session's tab: hides it and stops its agent. History is kept.
    Close {
        /// Session id.
        session: String,
    },
    /// Reopen a closed tab. The agent is not restarted.
    Reopen {
        /// Session id.
        session: String,
    },
    /// Print a session's transcript: the newest items, or all with `--all`.
    Transcript {
        /// Session id.
        session: String,
        /// Every item, paging backward through the whole history (default:
        /// the newest 100, or fewer if they are very large).
        #[arg(long)]
        all: bool,
    },
    /// List the delegates a session started: status, phase, generation and
    /// whether their completion notice reached the session.
    Delegates {
        /// Session id (the delegating parent).
        session: String,
        /// Show the whole delegation tree below it, not just its direct
        /// delegates.
        #[arg(long)]
        tree: bool,
        /// Inspect delivery outcomes by child and generation.
        #[arg(long, conflicts_with = "tree")]
        delivery: bool,
    },
    /// Show a session's delegation tree: its delegates, theirs, and so on.
    Tree {
        /// Session id (the root of the view).
        session: String,
    },
    /// Show a session's recent transcript and follow it live.
    Attach {
        /// Session id.
        session: String,
        /// Recent items to show first (1-500); fewer if they are very large.
        #[arg(long, default_value_t = 50, value_name = "N")]
        tail: u32,
        /// Exit when the session parks, stops, or fails.
        #[arg(long)]
        until_settled: bool,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum SessionInterruptedCommand {
    /// List interrupted sessions (the default).
    List(InterruptedListArgs),
    /// Resume selected interrupted sessions, sending a continuation for mid-turn sessions.
    Resume(InterruptedResumeArgs),
    /// Dismiss selected interruption records without resuming those sessions.
    Dismiss(InterruptedDismissArgs),
}

#[derive(Debug, Args)]
#[command(args_conflicts_with_subcommands = true)]
pub(crate) struct InterruptedArgs {
    /// Filter the default list by interruption cause.
    #[arg(long, value_enum, value_name = "CAUSE")]
    pub(crate) cause: Option<InterruptionCauseArg>,
    #[command(subcommand)]
    pub(crate) command: Option<SessionInterruptedCommand>,
}

#[derive(Debug, Args)]
#[command(group(ArgGroup::new("target").required(true).multiple(false).args(["sessions", "all"])))]
pub(crate) struct InterruptedResumeArgs {
    /// One or more full session ids.
    #[arg(value_name = "ID", num_args = 1..)]
    pub(crate) sessions: Vec<String>,
    /// Resume every interrupted session.
    #[arg(long)]
    pub(crate) all: bool,
    /// Resume mid-turn sessions without sending a continuation turn.
    #[arg(long)]
    pub(crate) no_continue: bool,
    /// Only resume sessions whose interruption has this cause.
    #[arg(long, value_enum, value_name = "CAUSE")]
    pub(crate) cause: Option<InterruptionCauseArg>,
}

#[derive(Debug, Args)]
pub(crate) struct InterruptedListArgs {
    /// Only list sessions whose interruption has this cause.
    #[arg(long, value_enum, value_name = "CAUSE")]
    pub(crate) cause: Option<InterruptionCauseArg>,
}

#[derive(Debug, Args)]
#[command(group(ArgGroup::new("target").required(true).multiple(false).args(["sessions", "all"])))]
pub(crate) struct InterruptedDismissArgs {
    /// One or more full session ids.
    #[arg(value_name = "ID", num_args = 1..)]
    pub(crate) sessions: Vec<String>,
    /// Dismiss every interrupted session.
    #[arg(long)]
    pub(crate) all: bool,
    /// Only dismiss sessions whose interruption has this cause.
    #[arg(long, value_enum, value_name = "CAUSE")]
    pub(crate) cause: Option<InterruptionCauseArg>,
}

/// Arguments of `session approve` / `session deny`.
#[derive(Debug, Args)]
pub(crate) struct Respond {
    /// Session id.
    pub(crate) session: String,
    /// Request id (from the approval notice).
    pub(crate) request: String,
    /// Option to choose (default: the first allowing / denying option).
    pub(crate) option: Option<String>,
    /// Note for the agent, or the answer to a question.
    #[arg(long, short)]
    pub(crate) message: Option<String>,
    /// What the option does, when the daemon's journal no longer has the
    /// request to look it up from.
    #[arg(long, value_enum)]
    pub(crate) effect: Option<EffectArg>,
}

/// Arguments of `session answer`.
#[derive(Debug, Args)]
pub(crate) struct AnswerArgs {
    /// Session id.
    pub(crate) session: String,
    /// Request id (from the questions notice).
    pub(crate) request: String,
    /// Pick an option: `[QUESTION=]OPTION`, e.g. `--choice 1=Mercury` or
    /// `--choice 2=3`. Repeat it to pick several where the question allows.
    #[arg(long = "choice", short = 'c', value_name = "[QUESTION=]OPTION")]
    pub(crate) choices: Vec<String>,
    /// Type an answer: `[QUESTION=]TEXT` (a question that takes its options
    /// only refuses it). `-` as the text reads it from standard input (once),
    /// for a secret that should not sit in argv or the shell history.
    #[arg(long = "text", short = 't', value_name = "[QUESTION=]TEXT")]
    pub(crate) texts: Vec<String>,
    /// Add a note to a pick: `[QUESTION=]TEXT`.
    #[arg(long = "notes", value_name = "[QUESTION=]TEXT")]
    pub(crate) notes: Vec<String>,
    /// Skip a question (its number or id); repeatable. A question not
    /// answered at all is skipped too.
    #[arg(long, value_name = "QUESTION")]
    pub(crate) skip: Vec<String>,
    /// Close the questions without answering any (an agent that is not
    /// waiting is sent nothing).
    #[arg(long, conflicts_with_all = ["choices", "texts", "notes", "skip"])]
    pub(crate) dismiss: bool,
}

/// Decision effects.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum EffectArg {
    AllowOnce,
    AllowAlways,
    DenyOnce,
    DenyAlways,
}

#[derive(Debug, Args)]
pub(crate) struct WatchArgs {
    /// Only events of this project (id or slug).
    #[arg(long)]
    pub(crate) project: Option<String>,
    /// Only events of this session.
    #[arg(long)]
    pub(crate) session: Option<String>,
    /// Include streaming text deltas.
    #[arg(long)]
    pub(crate) deltas: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ServeCommand {
    /// Serve the fleet tools as an MCP server (stdio, or HTTP with --http).
    #[command(after_long_help = MCP_HELP)]
    Mcp(McpArgs),
}

/// How to register `fleet serve mcp` with MCP hosts (shown by `fleet serve mcp --help`).
const MCP_HELP: &str = "\
REGISTERING WITH AN MCP HOST

stdio (the host starts `fleet serve mcp`; the daemon starts on demand):

  Claude Code:     claude mcp add fleet -- fleet serve mcp
  Claude Desktop:  claude_desktop_config.json
                     { \"mcpServers\": { \"fleet\": { \"command\": \"fleet\", \"args\": [\"serve\", \"mcp\"] } } }
  Codex:           ~/.codex/config.toml
                     [mcp_servers.fleet]
                     command = \"fleet\"
                     args = [\"serve\", \"mcp\"]

A non-default data root: add `--home DIR` before `serve` in the args (or set
FLEET_HOME in the host's server environment).

HTTP (loopback only, bearer token). Either let the daemon serve it — set
`[daemon.mcp_http] enabled = true` in $FLEET_HOME/config.toml; the URL is shown
by `fleet status` and the token is $FLEET_HOME/run/mcp.token — or run it
standalone with `fleet serve mcp --http`, which prints the URL and the token file:

  Claude Code:     claude mcp add --transport http fleet URL \\
                     --header \"Authorization: Bearer $(cat TOKEN_FILE)\"
  Codex:           [mcp_servers.fleet]
                     url = \"URL\"
                     bearer_token_env_var = \"FLEET_MCP_TOKEN\"
                   (export FLEET_MCP_TOKEN=$(cat TOKEN_FILE) before starting codex)

In stdio mode nothing but the protocol is written to stdout; diagnostics go to
stderr.";

#[derive(Debug, Args)]
pub(crate) struct McpArgs {
    /// Serve streamable HTTP on a loopback address instead of stdio. Prints
    /// the URL and the token file, then runs until interrupted.
    #[arg(long)]
    pub(crate) http: bool,
    /// Address to bind with --http (loopback only; port 0 picks a free one).
    #[arg(
        long,
        requires = "http",
        value_name = "ADDR",
        default_value = "127.0.0.1:0"
    )]
    pub(crate) addr: std::net::SocketAddr,
    /// Where --http writes its bearer token (default:
    /// $FLEET_HOME/run/mcp-cli-<pid>.token, removed when the server exits).
    /// On Unix, writes with mode 0600 and replaces an existing file on
    /// startup. On Windows, restricts the file to the current user and
    /// refuses to replace an existing file on startup; remove any leftover
    /// file before restarting with the same path.
    #[arg(long, requires = "http", value_name = "FILE")]
    pub(crate) token_file: Option<PathBuf>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ext_debug_hides_the_target_and_arguments() {
        let cli = Cli::try_parse_from([
            "fleet",
            "run",
            "ext",
            "--session",
            "private-target",
            "private-id",
            "private-tool",
            r#"{"private":true}"#,
        ])
        .unwrap();
        assert!(!format!("{cli:?}").contains("private"));
    }

    #[test]
    fn session_new_accepts_explicit_native_subagent_choices() {
        let args = "fleet session new --harness codex --cwd . --disable-native-subagents"
            .split_whitespace();
        for (choice, value) in [(false, "false"), (true, "true")] {
            let cli = Cli::try_parse_from(args.clone().chain([value])).unwrap();
            let Command::Session {
                command: SessionCommand::New(args),
            } = cli.command
            else {
                panic!("expected session new");
            };
            assert_eq!(args.disable_native_subagents, Some(choice));
        }
        assert!(Cli::try_parse_from(args.chain(["false", "--select", "other=tiny"])).is_err());
    }

    #[test]
    fn acp_select_cli_argument() {
        let args = "fleet session new --harness acp --cwd . --select".split_whitespace();
        assert!(Cli::try_parse_from(args.clone().chain(["other=tiny"])).is_ok());
        assert!(Cli::try_parse_from(args.chain(["other"])).is_err());
    }

    #[test]
    fn session_auth_flags_are_standalone_and_mutually_exclusive() {
        for flag in ["--endpoint", "--no-endpoint"] {
            let mut args = vec!["fleet", "session", "set", "ses_example", flag];
            if flag == "--endpoint" {
                args.push("proxy");
            }
            assert!(Cli::try_parse_from(&args).is_ok(), "{args:?}");
            for (other, value) in [("--model", "m"), ("--effort", "high"), ("--mode", "ask")] {
                let mut combined = args.clone();
                combined.extend([other, value]);
                let err = Cli::try_parse_from(&combined).unwrap_err();
                assert_eq!(
                    err.kind(),
                    clap::error::ErrorKind::ArgumentConflict,
                    "{combined:?}"
                );
            }
        }
        let err = Cli::try_parse_from([
            "fleet",
            "session",
            "set",
            "ses_example",
            "--endpoint",
            "proxy",
            "--no-endpoint",
        ])
        .unwrap_err();
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
    }
}
