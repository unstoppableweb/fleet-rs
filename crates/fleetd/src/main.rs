//! The fleet daemon.
//!
//! Startup order matters and is deliberate (on Windows, `fleetd` creates its
//! named agents Job Object before step 1):
//!
//! 1. raise `RLIMIT_NOFILE`, create the data root (mode 0700, with every
//!    directory under it), set up logging, read `config.toml`;
//! 2. take the single-instance lock — **before** anything destructive, so a
//!    second `fleetd` cannot sweep the running daemon's children;
//! 3. report process groups the previous run left behind (`OrphanRegistry`;
//!    it signals nothing: they are not this process's children);
//! 4. build the shared `Supervisor`, the drivers, the kernel;
//! 5. bind the loopback HTTP MCP listeners (the per-session tool route, and
//!    the opt-in `[daemon.mcp_http]` endpoint), then the socket, and serve until SIGTERM/SIGINT/SIGHUP, a `Shutdown`
//!    request, or `idle_exit_after`.

mod build_guard;
mod config;
mod limits;
mod logging;
mod mcp;
mod remote;
mod signals;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Context as _;
use clap::Parser;
use fleet_core::endpoint::GOOGLE_ACCOUNT_RISK_NOTICE;
use fleet_daemon::server::{self, InstanceHold, InstanceLock, Server};
use fleet_daemon::{Kernel, Paths};
use fleet_proc::{OrphanRegistry, ShutdownLadder, Supervisor, SupervisorConfig};

use crate::config::FileConfig;

/// Command line.
#[derive(Debug, Parser)]
#[command(name = "fleetd", version, about = "The fleet daemon")]
struct Args {
    /// Data root (default: `$FLEET_HOME`, else `~/.fleet`).
    #[arg(long, value_name = "DIR")]
    home: Option<PathBuf>,
    /// Log filter directives (overrides `FLEET_LOG`; default `info`).
    #[arg(long, value_name = "FILTER")]
    log_level: Option<String>,
    /// Emit logs as JSON lines.
    #[arg(long)]
    log_json: bool,
    /// Lead a new Unix session (what fleet clients pass when they start the
    /// daemon in the background; ignored inside an agent session).
    #[arg(long, hide = true)]
    detach: bool,
}

fn main() -> ExitCode {
    lead_own_session();
    daemon_main()
}

/// With `--detach` (what a fleet client passes when it starts the daemon in
/// the background), makes the daemon the leader of its own Unix session and
/// process group: a Ctrl-C or hang-up in the terminal that started it never
/// reaches it, and every process it spawns shares one session id that tells
/// agents apart from the person's processes (ARCHITECTURE §4, "Callers").
///
/// Never inside an agent session (`FLEET_SESSION_CREDENTIAL` or
/// `FLEET_SESSION_HOME` set): a daemon an agent starts stays in the agent's
/// session, so the agent's own daemon keeps seeing its whole subtree as an
/// agent. Without `--detach` (`cargo run`, a test spawning `fleetd`, `fleetd
/// --foreground`), the daemon keeps its caller's session and terminal
/// signals; the caller check then treats that shared session's other members
/// as unverified.
#[cfg(unix)]
fn lead_own_session() {
    let detach = std::env::args_os().skip(1).any(|arg| arg == "--detach");
    let in_agent_session = [
        fleet_core::session_credential::SESSION_CREDENTIAL_ENV,
        fleet_core::session_credential::SESSION_HOME_ENV,
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
    if detach && !in_agent_session {
        let _ = rustix::process::setsid();
    }
}

#[cfg(not(unix))]
fn lead_own_session() {}

/// The limit of the last steps after the server: two MCP listeners, then the
/// agents that outlived their sessions, also ones that just start.
const LAST_AGENTS_LIMIT: Duration = Duration::from_secs(20);
/// The limit for the work that is cancelled at the end, and for file work.
const LAST_WORK_LIMIT: Duration = Duration::from_secs(5);
/// `fleet daemon restart` waits longer than the sum of all fixed limits.
const _: () = assert!(
    server::STOP_LIMIT
        .saturating_add(LAST_AGENTS_LIMIT)
        .saturating_add(LAST_WORK_LIMIT)
        .as_secs()
        < fleet_client::DAEMON_EXIT_WAIT_SECS
);

fn daemon_main() -> ExitCode {
    let args = Args::parse();
    #[cfg(windows)]
    if std::env::var_os("FLEET_WINDOWS_DAEMON_PREVIEW").as_deref()
        != Some(std::ffi::OsStr::new("1"))
    {
        #[expect(clippy::print_stderr, reason = "Windows daemon preview gate notice")]
        {
            eprintln!("Fleet's daemon isn't ready for Windows yet.");
        }
        return ExitCode::FAILURE;
    }
    let stopped = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("start the runtime")
        .and_then(|runtime| {
            let held = runtime.block_on(run(args));
            // Cancels the requests that still run, and ends their git.
            runtime.shutdown_timeout(LAST_WORK_LIMIT);
            held
        });
    // Now nothing of this daemon works any more: the next one can start.
    match stopped.map(drop) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // Logging may not be up (or may have failed); stderr always works.
            #[expect(clippy::print_stderr, reason = "fatal startup error for the operator")]
            {
                eprintln!("fleetd: {error:#}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> anyhow::Result<InstanceHold> {
    #[cfg(windows)]
    let agents_job = fleet_proc::create_agents_job().context("create daemon agents Job Object")?;
    let paths = Paths::resolve(args.home.as_deref());
    // Before anything writes under the root (logs, database, mirrors): the
    // root and its subdirectories are private to this user.
    #[cfg(windows)]
    paths.create_private_dirs().with_context(|| {
        format!(
            "create {} (Windows daemon startup requires Windows attachment-root and file-vault support)",
            paths.home.display()
        )
    })?;
    #[cfg(not(windows))]
    paths
        .create_private_dirs()
        .with_context(|| format!("create {}", paths.home.display()))?;
    // Texts that reach events and replies show this home as `$FLEET_HOME`.
    fleet_core::private_paths::set_fleet_home(&paths.home);
    let nofile = limits::raise_nofile(limits::NOFILE_CAP);
    let log_file = logging::init(args.log_level.as_deref(), args.log_json, &paths.logs)
        .context("initialise logging")?;
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        pid = std::process::id(),
        home = %paths.home.display(),
        log_file = ?log_file,
        nofile_before = ?nofile.before,
        nofile_after = ?nofile.after,
        leads_session = fleet_proc::session_id(std::process::id()) == Some(std::process::id()),
        "fleetd starting"
    );

    // Before any child: an inherited SIGCHLD = SIG_IGN would let the kernel
    // reap fleet's children behind their signal gates. Fail closed.
    fleet_proc::claim_sigchld().context("install the SIGCHLD handler")?;

    let file_config = FileConfig::load(&paths.home.join("config.toml"))?;

    let mut lock = InstanceLock::acquire(&paths).await?;
    if file_config.antigravity.account_proxy.is_some()
        || file_config.antigravity.quota_account_proxy.is_some()
    {
        tracing::warn!("{GOOGLE_ACCOUNT_RISK_NOTICE}");
    }
    if file_config.mcp_servers.agent_sign_in {
        tracing::info!(
            target: "fleet::audit",
            "[mcp_servers] agent_sign_in is on: local agent sessions may start MCP OAuth sign-in"
        );
    }

    let orphans = OrphanRegistry::in_run_dir(&paths.run_dir).context("open orphan registry")?;
    lock.children = Some(orphans.clone());
    let sweeper = orphans.clone();
    let report = tokio::task::spawn_blocking(move || {
        sweeper.in_boot(fleet_daemon::boot_id());
        sweeper.sweep()
    })
    .await
    .context("orphan sweep panicked")?;
    if report.may_be_alive() || report.stale > 0 {
        tracing::info!(
            survivors = report.survivors.len(),
            unknown = report.incomplete.len(),
            stale = report.stale,
            "checked previous run's children (none signalled)"
        );
    }

    let sup_cfg = SupervisorConfig {
        orphans: Some(orphans.clone()),
        ..SupervisorConfig::default()
    };
    #[cfg(not(windows))]
    let supervisor = Supervisor::with_config(sup_cfg);
    #[cfg(windows)]
    let supervisor = Supervisor::with_outer_job(sup_cfg, agents_job);
    // Codex app-servers of the previous run may still be exiting (on their
    // stdin EOF; the sweep signals nothing): Codex thread loads wait for
    // them, and for any the sweep could not prove gone.
    let server_options = file_config.server_options();
    // A config.toml value outside its limit's bounds is brought to the
    // nearest bound (a single-value bound, as set_limits checks), so no value
    // a person wrote disables a limit or overflows a timer.
    let mut daemon_config = file_config.daemon_config();
    env!("FLEET_BUILD_ID_RESOLVED").clone_into(&mut daemon_config.build_id);
    let mut routing = file_config.routing();
    (daemon_config.agent_build, daemon_config.agent_env) =
        build_guard::prepare(&paths, &file_config.agents.build, &routing).await?;
    let drivers = config::build_drivers(
        &file_config,
        &paths.home,
        &supervisor,
        &report,
        &daemon_config,
    )?;
    tracing::info!(drivers = ?drivers.names, "harness drivers registered");
    if !drivers.antigravity_routing {
        routing.antigravity_account_proxy = None;
    }
    // Tests run real daemons; they must never touch the person's keychain.
    if std::env::var_os("FLEET_VAULT_KEYS").is_some_and(|keys| keys == "ephemeral") {
        daemon_config.vault_keys = fleet_daemon::secrets::sealed::VaultKeys::Ephemeral;
        tracing::warn!(
            "FLEET_VAULT_KEYS=ephemeral: every stored secret (MCP sign-ins and values, the Canopy key) is sealed with an in-memory key and does not survive a restart"
        );
    }
    for clamped in daemon_config.limits.clamp_to_bounds() {
        tracing::warn!(%clamped, "config.toml [daemon.limits] value outside its bounds");
    }
    // The Remote Control host connects back to this daemon (D1).
    let home = paths.home.clone();
    let kernel = Kernel::open_after_sweep(
        paths,
        daemon_config,
        drivers.registry,
        supervisor.clone(),
        routing,
        &report,
        &lock,
    )
    .await
    .context("open kernel")?;
    // While processes of the earlier run may be alive, no caller outside
    // fleetd's own tree and session is the person (ARCHITECTURE §4,
    // "Callers"). Set before the server binds; a read-only recheck lifts it.
    kernel.set_leftovers(&report);
    if report.may_be_alive() || !report.gone.is_empty() {
        tokio::spawn(recheck_leftovers(std::sync::Arc::clone(&kernel), orphans));
    }
    // Before the server binds: the discovery file carries the MCP endpoint.
    let listeners = mcp::start(&kernel, &lock).await?;
    let remote_service = kernel.remote_control();
    let remote_connector = remote::connector(&home, kernel.remote_secret());
    #[cfg(windows)]
    let server = Server::bind_locked(std::sync::Arc::clone(&kernel), server_options, lock).await?;
    #[cfg(not(windows))]
    let server = Server::bind_locked(std::sync::Arc::clone(&kernel), server_options, lock)?;
    signals::spawn(server.stop_token(), supervisor.clone())?;
    // First, so that the release waits for the end of this recovery.
    kernel.start_restart_recovery();
    tokio::spawn(async move { kernel.release_startup_wakes().await });
    let remote = remote::start(remote_service, remote_connector);

    let served = server.run_with_pre_shutdown(remote.stop()).await;
    // Safety net: drivers stop their own children during `Kernel::shutdown`;
    // anything still alive (a driver bug, a straggler) is stopped here so the
    // daemon never exits leaving agents running.
    let last = async {
        listeners.stop().await;
        let leftover = supervisor.shutdown_all(ShutdownLadder::default()).await;
        if leftover.total > 0 {
            tracing::warn!(?leftover, "stopped children that outlived their sessions");
        }
    };
    if tokio::time::timeout(LAST_AGENTS_LIMIT, last).await.is_err() {
        let running = supervisor.children();
        tracing::warn!(?running, "children still run at exit");
    }
    let held = served?;
    tracing::info!("fleetd stopped");
    Ok(held)
}

/// How often the earlier run's leftovers are looked at again.
const LEFTOVER_RECHECK: Duration = Duration::from_secs(10);

/// Looks again, read only, at what the earlier fleetd run left, until every
/// recorded identity (pid and start time) is proven gone and its recovery
/// has committed. Report process status separately from recovery. Signals nothing.
async fn recheck_leftovers(
    kernel: std::sync::Arc<fleet_daemon::kernel::Kernel>,
    orphans: OrphanRegistry,
) {
    loop {
        tokio::time::sleep(LEFTOVER_RECHECK).await;
        let registry = orphans.clone();
        match tokio::task::spawn_blocking(move || registry.recheck()).await {
            Ok(report) => {
                kernel.set_leftovers(&report);
                if let Err(error) = kernel.reconcile_leftover_owners(&report).await {
                    tracing::warn!(reason = %error.message, "orphan recovery will retry");
                    continue;
                }
                let may_be_alive = report.may_be_alive();
                if !report.gone.is_empty() {
                    let registry = orphans.clone();
                    if let Err(error) = tokio::task::spawn_blocking(move || {
                        registry.acknowledge_gone(&report.gone);
                    })
                    .await
                    {
                        tracing::warn!(%error, "orphan proof acknowledgement will retry");
                        continue;
                    }
                }
                if !may_be_alive {
                    return;
                }
            }
            Err(error) => tracing::warn!(%error, "the leftover recheck failed; trying again"),
        }
    }
}

#[cfg(test)]
use ::fleet_test_tempdir as test_tempdir;

#[cfg(test)]
mod tests {
    #[test]
    fn ingest_acp_ids_match_the_harness_presets() {
        assert_eq!(
            fleet_daemon::sessions::INGEST_CLAUDE_ACP_ID,
            fleet_harness_acp::CLAUDE_ACP_ID
        );
        assert_eq!(
            fleet_daemon::sessions::INGEST_CODEX_ACP_ID,
            fleet_harness_acp::CODEX_ACP_ID
        );
    }
}
