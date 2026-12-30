//! `fleet status` and `fleet daemon ...`.

use std::io::IsTerminal as _;
#[cfg(unix)]
use std::os::unix::process::CommandExt as _;
#[cfg(unix)]
use std::process::Command;
use std::process::ExitCode;
use std::time::Duration;

use crate::BUILD_ID;
use anyhow::{Context as _, Result, bail};
#[cfg(any(unix, windows))]
use fleet_client::resolve_fleetd;
use fleet_client::{BuildMatch, Client};
use fleet_protocol::{
    CallerKind, DaemonStatus, GithubAuth, GithubStatus, LeftoverReason, RateLimit, RequestBody,
};
use serde::Serialize;

use crate::cli::DaemonCommand;
use crate::ctx::Ctx;
use crate::out::{self, ago, json, line};

pub(crate) async fn run(ctx: &Ctx, command: DaemonCommand) -> Result<ExitCode> {
    if ctx.spawn.no_start
        && matches!(
            command,
            DaemonCommand::Start { foreground: true } | DaemonCommand::Restart { .. }
        )
    {
        ctx.client().await?;
        bail!("this command requires starting fleetd, which is disabled");
    }
    match command {
        DaemonCommand::Start { foreground } => start(ctx, foreground).await,
        DaemonCommand::Stop { timeout } => stop(ctx, Duration::from_secs(timeout)).await,
        DaemonCommand::Status => status(ctx, false).await,
        DaemonCommand::Restart { timeout } => restart(ctx, Duration::from_secs(timeout))
            .await
            .map_err(|error| restart_error(error, &ctx.paths.home)),
        DaemonCommand::CopyStore => {
            ctx.client().await?.request(RequestBody::CopyStore).await?;
            if ctx.json {
                json(&serde_json::json!({ "status": "started" }))?;
            } else {
                line("started; `fleet daemon status` shows the result")?;
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCommand::Limits { command } => super::limits::run(ctx, command).await,
        DaemonCommand::Settings { command } => super::settings::run(ctx, command).await,
    }
}

#[derive(Serialize)]
struct Started {
    running: bool,
    already_running: bool,
    pid: u32,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    in_job: bool,
}

fn start_notice(msg: &str, in_job: Option<bool>) -> String {
    let n = "fleetd runs in this window's job; it can end when you close this window.";
    match in_job {
        None => format!("{msg}; started, no answer yet."),
        Some(true) => format!("{msg}\n{n}"),
        Some(false) => msg.into(),
    }
}

async fn started_in_job<F: Future<Output = std::result::Result<bool, E>>, E>(
    skip: bool,
    query: bool,
    limit: Duration,
    f: impl FnOnce() -> F,
) -> Option<bool> {
    if !query || skip {
        return Some(false);
    }
    let r = tokio::time::timeout(limit, f()).await;
    r.ok().and_then(Result::ok)
}

/// Refuses, inside an agent session, to start (or restart) a daemon above it:
/// that is the person's to do.
fn refuse_if_session_home(ctx: &Ctx, what: &str) -> Result<()> {
    if fleet_client::targets_session_home(&Ctx::connect_options(), &ctx.paths.home) {
        bail!(
            "this is the fleet daemon of the agent session you run in ({}): \
             {what} it is the person's to do, and agents must not; ask the person \
             (use another --home for a daemon of your own)",
            ctx.paths.home.display()
        );
    }
    Ok(())
}

#[cfg(windows)]
mod win_ctrl {
    #![expect(unsafe_code, reason = "scoped foreground Ctrl+C console handler")]
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn SetConsoleCtrlHandler(h: Option<unsafe extern "system" fn(u32) -> i32>, add: i32)
        -> i32;
    }
    unsafe extern "system" fn ignore(ctrl_type: u32) -> i32 {
        i32::from(matches!(ctrl_type, 0 | 1))
    }
    pub(super) struct ConsoleCtrlGuard(bool);
    impl ConsoleCtrlGuard {
        pub(super) fn install() -> Self {
            // SAFETY: Registers a valid `extern "system"` callback for the guard lifetime.
            Self(unsafe { SetConsoleCtrlHandler(Some(ignore), 1) } != 0)
        }
    }
    impl Drop for ConsoleCtrlGuard {
        fn drop(&mut self) {
            if self.0 {
                // SAFETY: Unregisters the callback installed in `Self::install`.
                unsafe { SetConsoleCtrlHandler(Some(ignore), 0) };
            }
        }
    }
}

async fn start(ctx: &Ctx, foreground: bool) -> Result<ExitCode> {
    // Inside an agent session, the daemon that issued the session's
    // credential is the person's to start, in the foreground or not (the
    // background path is refused by the client).
    if foreground {
        refuse_if_session_home(ctx, "starting")?;
    }
    if foreground {
        #[cfg(unix)]
        {
            let bin = resolve_fleetd(ctx.spawn.fleetd_bin.as_deref())?;
            // Replaces this process: the daemon owns the terminal and signals.
            let error = Command::new(&bin).arg("--home").arg(&ctx.paths.home).exec();
            bail!("failed to exec {}: {error}", bin.display());
        }
        #[cfg(windows)]
        {
            let bin = resolve_fleetd(ctx.spawn.fleetd_bin.as_deref())?;
            let _ctrl = win_ctrl::ConsoleCtrlGuard::install();
            let mut cmd = tokio::process::Command::new(&bin);
            cmd.arg("--home").arg(&ctx.paths.home);
            let status = cmd
                .status()
                .await
                .with_context(|| format!("failed to start {}", bin.display()))?;
            let fallback = u8::from(!status.success());
            let code = status
                .code()
                .and_then(|c| u8::try_from(c).ok())
                .unwrap_or(fallback);
            return Ok(ExitCode::from(code));
        }
        #[cfg(not(any(unix, windows)))]
        {
            bail!("--foreground is not implemented on this platform");
        }
    }
    let running = if ctx.spawn.no_start {
        Ok(Some(ctx.client().await?))
    } else {
        ctx.running_client().await
    };
    let (client, already_running) = match Ctx::classify_running(running)? {
        crate::ctx::RunningState::Running(client) => (client, true),
        crate::ctx::RunningState::NotRunning => {
            let (client, status) = ctx.client_with_spawn_status().await?;
            (client, !status.connected_to_spawned())
        }
        #[cfg(windows)]
        crate::ctx::RunningState::Starting => {
            let (client, status) = ctx.client_with_spawn_status().await?;
            (client, !status.connected_to_spawned())
        }
    };
    let pid = client.daemon().pid;
    let lim = Duration::from_secs(2);
    let in_job = started_in_job(already_running, cfg!(windows), lim, || async {
        client.daemon_status().await.map(|s| s.in_job)
    })
    .await;
    if ctx.json {
        json(&Started {
            running: true,
            already_running,
            pid,
            in_job: in_job.unwrap_or(false),
        })?;
    } else if already_running {
        line(&format!("fleetd already running (pid {pid})"))?;
    } else {
        let m = format!("fleetd started (pid {pid})");
        line(&start_notice(&m, in_job))?;
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Serialize)]
struct StopReport {
    stopped: bool,
    running: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pid: Option<u32>,
}

#[cfg(windows)]
async fn stop_connect(ctx: &Ctx) -> Result<Option<Client>> {
    stop_connect_with_clock(ctx, &crate::ctx::RealClock, Ctx::RUNNING_CONNECT_BUDGET).await
}

#[cfg(windows)]
async fn stop_connect_with_clock<C: crate::ctx::ProbeClock>(
    ctx: &Ctx,
    clock: &C,
    budget: Duration,
) -> Result<Option<Client>> {
    let res = ctx
        .running_client_with_clock_for(clock, &Ctx::connect_options(), budget)
        .await;
    stop_connect_result(ctx, res, Ctx::fallback_classify_deadline()).await
}

#[cfg(all(test, windows))]
async fn stop_connect_with_virtual_clock(ctx: &Ctx, budget: Duration) -> Result<Option<Client>> {
    let clock = crate::ctx::VirtualClock::with_io_timeout(Duration::from_secs(3));
    stop_connect_with_clock(ctx, &clock, budget).await
}

#[cfg(all(test, windows))]
async fn stop_connect_with_hook(
    ctx: &Ctx,
    budget: Duration,
    on_retryable: impl FnMut(&fleet_client::ClientError),
) -> Result<Option<Client>> {
    let res = ctx
        .running_client_with_hook(&Ctx::connect_options(), budget, on_retryable)
        .await;
    stop_connect_result(ctx, res, Ctx::fallback_classify_deadline()).await
}

#[cfg(windows)]
async fn stop_connect_result(
    ctx: &Ctx,
    running: Result<Option<Client>>,
    fallback_deadline: tokio::time::Instant,
) -> Result<Option<Client>> {
    match running {
        Ok(client) => Ok(client),
        Err(err) if Ctx::is_outdated_discovery_error(&err) => {
            ctx.classify_starting_fallback("fleet daemon stop", fallback_deadline)
                .await
        }
        Err(err) => Err(err),
    }
}

#[cfg(not(windows))]
async fn stop_connect(ctx: &Ctx) -> Result<Option<Client>> {
    ctx.running_client().await
}

async fn stop(ctx: &Ctx, timeout: Duration) -> Result<ExitCode> {
    let Some(client) = stop_connect(ctx).await? else {
        if ctx.json {
            json(&StopReport {
                stopped: false,
                running: false,
                pid: None,
            })?;
        } else {
            line("fleetd is not running")?;
        }
        return Ok(ExitCode::SUCCESS);
    };
    let pid = client.daemon().pid;
    client
        .with_timeout(Some(timeout.max(Ctx::REQUEST_TIMEOUT)))
        .shutdown_and_wait(timeout)
        .await
        .with_context(|| format!("stopping fleetd (pid {pid})"))?;
    if ctx.json {
        json(&StopReport {
            stopped: true,
            running: false,
            pid: Some(pid),
        })?;
    } else {
        line(&format!("fleetd stopped (pid {pid})"))?;
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(not(windows))]
async fn status_connect(
    ctx: &Ctx,
    running: Result<Option<Client>>,
) -> Result<(Option<Client>, Option<u32>)> {
    match running {
        Ok(Some(c)) => Ok((Some(c), None)),
        Ok(None) => Ok((None, ctx.starting_pid_async().await)),
        Err(e) => Err(e),
    }
}

/// `fleet status` starts the daemon if needed; `fleet daemon status` only
/// reports.
pub(crate) async fn status(ctx: &Ctx, spawn: bool) -> Result<ExitCode> {
    status_with_budget(ctx, spawn, Duration::from_secs(3)).await
}

async fn status_with_budget(ctx: &Ctx, spawn: bool, budget: Duration) -> Result<ExitCode> {
    let (client, starting) = if spawn {
        (Some(ctx.client_with_spawn_status().await?.0), None)
    } else {
        #[cfg(windows)]
        {
            match ctx
                .probe_status_with(&Ctx::connect_options(), budget)
                .await?
            {
                crate::ctx::StatusOutcome::Connected(c) => (Some(c), None),
                crate::ctx::StatusOutcome::Starting(pid) => (None, Some(pid)),
                crate::ctx::StatusOutcome::NotRunning => (None, None),
            }
        }
        #[cfg(not(windows))]
        {
            let _ = budget;
            status_connect(ctx, ctx.running_client().await).await?
        }
    };
    finish_status(ctx, client, starting).await
}

#[cfg(all(test, windows))]
async fn status_with_virtual_clock(ctx: &Ctx, budget: Duration) -> Result<ExitCode> {
    let (client, starting) = match ctx
        .probe_status_with_virtual_clock(&Ctx::connect_options(), budget)
        .await?
    {
        crate::ctx::StatusOutcome::Connected(c) => (Some(c), None),
        crate::ctx::StatusOutcome::Starting(pid) => (None, Some(pid)),
        crate::ctx::StatusOutcome::NotRunning => (None, None),
    };
    finish_status(ctx, client, starting).await
}

async fn finish_status(
    ctx: &Ctx,
    client: Option<Client>,
    starting: Option<u32>,
) -> Result<ExitCode> {
    let Some(client) = client else {
        if let Some(pid) = starting {
            if ctx.json {
                json(&serde_json::json!({ "running": false, "state": "starting", "pid": pid }))?;
            } else {
                line(&format!(
                    "fleetd is starting (opening/migrating the database, pid {pid})…"
                ))?;
            }
            return Ok(ExitCode::SUCCESS);
        }
        if ctx.json {
            json(&serde_json::json!({ "running": false }))?;
        } else {
            line("fleetd is not running")?;
        }
        return Ok(ExitCode::from(crate::DAEMON_NOT_RUNNING));
    };
    warn_if_stale(&client);
    let status = client.daemon_status().await?;
    if ctx.json {
        json(&status)?;
    } else {
        print_status(&status, &ctx.paths.home.display().to_string())?;
    }
    Ok(ExitCode::SUCCESS)
}

/// One line on stderr when the daemon is not the build this `fleet` came with
/// (stdout, and `--json`, are untouched).
fn warn_if_stale(client: &Client) {
    if let Some(warning) = stale_warning(
        client.build_match(),
        client.daemon().pid,
        client.daemon().build.as_deref(),
    ) {
        out::note(&warning);
    }
}

fn stale_warning(found: BuildMatch, pid: u32, daemon_build: Option<&str>) -> Option<String> {
    let what = match (found, daemon_build) {
        (BuildMatch::Differs, Some(theirs)) => {
            format!("a different build ({theirs}, this fleet is {BUILD_ID})")
        }
        (BuildMatch::DaemonPredates, _) => {
            format!("an older build (it predates build ids, this fleet is {BUILD_ID})")
        }
        _ => return None,
    };
    Some(format!(
        "warning: fleetd (pid {pid}) is running {what}; this version's features work after the person restarts Fleet"
    ))
}

#[derive(Serialize)]
struct RestartReport {
    stopped_pid: Option<u32>,
    pid: u32,
}

#[cfg(windows)]
async fn restart_from_starting<F1, F2, Fut1, Fut2>(
    timeout: Duration,
    observed: Option<fleet_client::WindowsDaemonIdentity>,
    first: F1,
    second: F2,
) -> Result<(Option<u32>, Client, bool)>
where
    F1: FnOnce() -> Fut1,
    F2: FnOnce() -> Fut2,
    Fut1: std::future::Future<Output = Result<(Client, fleet_client::ConnectSpawnStatus)>>,
    Fut2: std::future::Future<Output = Result<(Client, fleet_client::ConnectSpawnStatus)>>,
{
    let (client, status) = first().await?;
    if status.launched() {
        return Ok((None, client, status.connected_to_spawned()));
    }
    let matches_observed =
        observed.is_some_and(|obs| client.windows_daemon_identity() == Some(obs));
    if !matches_observed {
        return Ok((None, client, false));
    }
    let old = client.daemon().pid;
    client
        .with_timeout(None)
        .shutdown_and_wait(timeout)
        .await
        .with_context(|| format!("stopping fleetd (pid {old})"))?;
    let (new_client, new_status) = second().await?;
    Ok((Some(old), new_client, new_status.connected_to_spawned()))
}

/// After a wait that ran out, adds the state and the command that starts Fleet.
fn restart_error(error: anyhow::Error, home: &std::path::Path) -> anyhow::Error {
    match error.downcast_ref::<fleet_client::ClientError>() {
        Some(fleet_client::ClientError::Timeout {
            method: "daemon exit" | "shutdown",
            ..
        }) => anyhow::anyhow!(
            "{error:#}; it is still stopping, and this command started no new fleetd. Run \
             `fleet --home \"{}\" daemon start`: it waits for the old one, then starts Fleet",
            home.display()
        ),
        _ => error,
    }
}

/// Stops the running daemon (a graceful shutdown: sessions that can resume
/// are parked and continue on their next message, the others are stopped),
/// waits for it to exit, and starts one again.
async fn restart(ctx: &Ctx, timeout: Duration) -> Result<ExitCode> {
    // Before stopping anything: an agent could stop the person's daemon but
    // not start it again.
    refuse_if_session_home(ctx, "restarting")?;
    #[cfg(windows)]
    let (stopped_pid, client, spawned) = match ctx.running_state_for_restart().await? {
        crate::ctx::RestartRunningState::Running(client) => {
            let pid = client.daemon().pid;
            client
                .with_timeout(None)
                .shutdown_and_wait(timeout)
                .await
                .with_context(|| format!("stopping fleetd (pid {pid})"))?;
            let (new_client, status) = ctx.client_with_spawn_status().await?;
            (Some(pid), new_client, status.connected_to_spawned())
        }
        crate::ctx::RestartRunningState::NotRunning => {
            let (client, status) = ctx.client_with_spawn_status().await?;
            (None, client, status.connected_to_spawned())
        }
        crate::ctx::RestartRunningState::Starting(observed) => {
            restart_from_starting(
                timeout,
                observed,
                || ctx.client_with_spawn_status(),
                || ctx.client_with_spawn_status(),
            )
            .await?
        }
        crate::ctx::RestartRunningState::Replaced(client) => (None, client, false),
    };
    #[cfg(not(windows))]
    let (stopped_pid, client, spawned) = match Ctx::classify_running(ctx.running_client().await)? {
        crate::ctx::RunningState::Running(client) => {
            let pid = client.daemon().pid;
            client
                .with_timeout(Some(timeout.max(Ctx::REQUEST_TIMEOUT)))
                .shutdown_and_wait(timeout)
                .await
                .with_context(|| format!("stopping fleetd (pid {pid})"))?;
            let (new_client, status) = ctx.client_with_spawn_status().await?;
            (Some(pid), new_client, status.connected_to_spawned())
        }
        crate::ctx::RunningState::NotRunning => {
            let (client, status) = ctx.client_with_spawn_status().await?;
            (None, client, status.connected_to_spawned())
        }
    };
    let pid = client.daemon().pid;
    if ctx.json {
        json(&RestartReport { stopped_pid, pid })?;
    } else if let Some(old) = stopped_pid {
        line(&format!("fleetd restarted (pid {old} -> {pid})"))?;
    } else if spawned {
        line(&format!("fleetd was not running; started (pid {pid})"))?;
    } else {
        line(&format!("fleetd already running (pid {pid})"))?;
    }
    Ok(ExitCode::SUCCESS)
}

fn print_status(status: &DaemonStatus, home: &str) -> std::io::Result<()> {
    let c = &status.counters;
    let rows = [
        ("pid", status.daemon.pid.to_string()),
        ("version", status.daemon.version.to_string()),
        (
            "build",
            status.daemon.build.as_deref().unwrap_or("-").to_owned(),
        ),
        ("started", ago(status.daemon.started_at)),
        ("uptime", duration(status.uptime_ms / 1000)),
        (
            "memory",
            status
                .rss_bytes
                .map_or_else(|| "-".into(), |b| format!("{:.1} MiB", mib(b))),
        ),
        ("epoch", status.epoch.0.to_string()),
        ("connections", c.connections.to_string()),
        ("subscriptions", c.subscriptions.to_string()),
        ("worktrees", c.worktrees.to_string()),
        (
            "sessions",
            format!(
                "{} ({} live, {} running)",
                c.sessions, c.sessions_live, c.sessions_running
            ),
        ),
        ("child processes", c.child_processes.to_string()),
        ("events published", c.events_published.to_string()),
        ("deltas coalesced", c.deltas_coalesced.to_string()),
        ("subscriber resets", c.subscriber_resets.to_string()),
        ("git spawns", c.git_spawns.to_string()),
    ];
    let width = rows.iter().map(|(k, _)| k.len()).max().unwrap_or(0);
    for (key, value) in rows {
        out::line(&format!("{key:<width$}  {value}"))?;
    }
    out::line(&format!("connected as: {}", caller_summary(status)))?;
    if status.in_job {
        let m = "fleetd runs in a caller's job; it can end when the window that started it closes.";
        out::line(m)?;
    }
    if let Some(shared) = &status.shared_sessions
        && !shared.leads_own_session
    {
        out::line(
            "warning: fleetd shares the Unix session it was started in (run directly or with \
             --foreground, not started by fleet in the background): other processes in that \
             session that it did not start are treated as unverified",
        )?;
    }
    if let Some(shared) = &status.shared_sessions
        && (shared.unknown || shared.recorded > 0)
    {
        let sessions = match shared.recorded {
            0 => "terminal sessions".to_owned(),
            1 => "1 terminal session recorded from an earlier daemon".to_owned(),
            count => format!("{count} terminal sessions recorded from earlier daemons"),
        };
        let warning = if shared.unknown {
            let home = crate::render::terminal_safe(home.trim_end_matches('/'));
            let marker = if cfg!(unix) {
                format!(
                    "warning: Check for the separate marker at {home}/run/shared-session.unknown.\n"
                )
            } else {
                String::new()
            };
            format!(
                "warning: The shared-session state is unknown. Fleetd treats every caller that would qualify as outside as unverified.\n\
                 warning: The shared-session record is at {home}/run/shared-session.\n\
                 {marker}warning: Recovery steps are for the person: see \"Callers\" in section 4 of docs/ARCHITECTURE.md."
            )
        } else {
            format!("warning: callers sharing {sessions} are treated as unverified")
        };
        out::line(&warning)?;
    }
    // An agent can run this too: the way out is for the terminal of the person.
    let agent = std::env::var_os(fleet_core::session_credential::SESSION_CREDENTIAL_ENV).is_some();
    let home = for_person(std::io::stdout().is_terminal(), agent, std::env::var_os).then_some(home);
    for line in leftover_lines(status, home, &jiff::tz::TimeZone::system()) {
        out::line(&line)?;
    }
    if let Some(mcp) = &status.mcp_http {
        let shown = match &mcp.error {
            Some(error) => format!("unavailable: {error}"),
            None => mcp.url.clone(),
        };
        out::line(&format!("{:<width$}  {shown}", "mcp http"))?;
    }
    if let Some(github) = &status.github {
        out::line(&format!("{:<width$}  {}", "github", github_summary(github)))?;
    }
    if let Some(error) = &status.agent_build_error {
        out::line(&format!("{:<width$}  {error}", "agent builds"))?;
    }
    if let Some(copy) = &status.store_copy {
        let utc = fleet_core::Timestamp::utc;
        if let Some(path) = &copy.path {
            let at = copy.taken_at.map(utc).unwrap_or_default();
            let size = mib(copy.bytes.unwrap_or_default());
            let shown = format!("{path} (store of {at}, {size:.1} MiB)");
            out::line(&format!("{:<width$}  {shown}", "store copy"))?;
        }
        if let Some(reason) = &copy.failed {
            let at = copy.failed_at.map(utc).unwrap_or_default();
            out::line(&format!("{:<width$}  {at}: {reason}", "no new copy"))?;
        }
    }
    Ok(())
}

/// Whether the reader can be the person: a `terminal`, and no agent. A shared
/// agent process has no session credential, only the home of its Fleet.
fn for_person<T>(terminal: bool, agent: bool, var: fn(&'static str) -> Option<T>) -> bool {
    terminal && !agent && var(fleet_core::SESSION_HOME_ENV).is_none()
}

/// The `fleet daemon status` lines about an earlier fleetd run's leftovers:
/// the limit, each listed process with its reason, the rows not shown, a
/// damaged registry, and a damaged list of Codex threads. Names come from the earlier run's registry file: no
/// control character reaches the terminal. Start times are shown in `tz` as
/// `ps -o lstart=` shows them. Empty when nothing is left. What to do
/// needs `home` and a caller that is no known agent; every other reader can be
/// one. The Codex steps stand last: until its restart the damaged list still
/// refuses each load, so the steps before it never leave both guards away.
fn leftover_lines(
    status: &DaemonStatus,
    home: Option<&str>,
    tz: &jiff::tz::TimeZone,
) -> Vec<String> {
    let kind = status.caller.as_ref().map(|caller| caller.kind);
    let home = home.filter(|_| matches!(kind, Some(CallerKind::Person | CallerKind::Unverified)));
    let safe = |text: &str| crate::render::terminal_safe(text).into_owned();
    let mut lines = Vec::new();
    if status.outside_callers_limited {
        lines.push(
            "warning: processes left by an earlier fleetd run may still be running, so no caller \
             outside fleetd's own processes is treated as the person until every one is gone."
                .to_owned(),
        );
    }
    for child in &status.earlier_children {
        let program = if child.program.is_empty() {
            &child.label
        } else {
            &child.program
        };
        // The start second as `ps -o lstart=` prints it, in the same zone.
        let started = child
            .started_unix_secs
            .and_then(|secs| jiff::Timestamp::from_second(secs).ok())
            .map(|at| {
                at.to_zoned(tz.clone())
                    .strftime("%a %b %e %H:%M:%S %Y")
                    .to_string()
            });
        lines.push(match (child.reason, started, &child.why) {
            // Confirmed at the last check: this pid with this start time.
            (LeftoverReason::Survivor, Some(started), _) => format!(
                "warning: still running: pid {}, program {}, started {started}",
                safe(&child.pid),
                safe(program),
            ),
            (LeftoverReason::Survivor, None, _) => format!(
                "warning: cannot be confirmed: pid {}, program {}: its start time cannot be shown \
                 (do not stop anything by this pid: it may belong to another process now)",
                safe(&child.pid),
                safe(program),
            ),
            (LeftoverReason::Unknown, _, why) => format!(
                "warning: cannot be confirmed: a record of pid {}, program {}{} (do not stop \
                 anything by this pid: it may belong to another process now)",
                safe(&child.pid),
                safe(program),
                why.as_deref()
                    .map(|why| format!(": {}", safe(why)))
                    .unwrap_or_default(),
            ),
        });
    }
    let unshown = status
        .earlier_children_total
        .saturating_sub(u64::try_from(status.earlier_children.len()).unwrap_or(u64::MAX));
    if unshown > 0 {
        lines.push(format!(
            "warning: {unshown} more earlier fleetd processes not shown"
        ));
    }
    if let Some(problem) = &status.earlier_registry_problem {
        lines.push(format!(
            "warning: the earlier run's child registry is damaged ({}): what it left is unknown",
            safe(problem)
        ));
    }
    if status.outside_callers_limited {
        let way = match (home, &status.earlier_registry_problem) {
            (None, _) => fleet_protocol::response::LEFTOVER_ASK.to_owned(),
            (_, None) => "Fleet looks about every 10 seconds; this ends when it confirms that all \
                          ended. You can stop a `still running` program yourself, but only if `ps \
                          -o lstart=,command= -p <pid>` shows exactly its start time and its \
                          program. Never stop one that cannot be confirmed. A restart of the \
                          computer ends all of them, and it ends running work."
                .into(),
            (Some(home), _) => format!(
                "Three steps end this: (1) Restart the computer. This ends running work. (2) Move \
                 {}/run/children.json to the Trash or to another folder. (3) Restart the computer \
                 again at once. Keep the file (do not empty the Trash) and tell the developers of \
                 Fleet: they want to see it.",
                safe(home.trim_end_matches('/'))
            ),
        };
        lines.push(format!("warning: {way} Then repeat what was refused."));
    }
    if let Some(problem) = &status.codex_threads_problem {
        let limit = status.earlier_registry_problem.as_ref();
        let first = limit.map_or("", |_| "First finish the steps above. ");
        let way = match home {
            None => fleet_protocol::response::LEFTOVER_ASK.to_owned(),
            Some(home) => format!(
                "{first}Two steps end this: (1) Move {}/run/codex-quarantine.json to the Trash or \
                 to another folder. Fleet still refuses until step 2 is done. (2) Restart the \
                 computer at once. This ends running work. Keep the file (do not empty the Trash) \
                 and tell the developers of Fleet: they want to see it.",
                safe(home.trim_end_matches('/'))
            ),
        };
        lines.push(format!(
            "warning: the list of the Codex threads that an earlier run may still hold is damaged \
             ({}): Fleet refuses each resume and fork of a Codex thread. {way}",
            safe(problem)
        ));
    }
    lines
}

fn caller_summary(status: &DaemonStatus) -> String {
    match status.caller.as_ref() {
        Some(caller) => match caller.kind {
            CallerKind::Person => "the person".into(),
            CallerKind::Session => caller.session.as_ref().map_or_else(
                || "an agent (session unknown)".into(),
                |session| format!("agent session {session}"),
            ),
            CallerKind::Unverified => "unverified (the daemon could not verify this caller)".into(),
            CallerKind::Internal => "the daemon".into(),
            CallerKind::Remote => "a Remote Control controller".into(),
            CallerKind::Unknown => "unverified (unknown caller kind)".into(),
        },
        None => "unknown (daemon did not report caller)".into(),
    }
}

fn github_summary(status: &GithubStatus) -> String {
    match status.auth {
        GithubAuth::Ready => {
            let branch = if status.tracked == 1 {
                "branch"
            } else {
                "branches"
            };
            let paused = if status.paused_until.is_some() {
                " · polling paused"
            } else {
                ""
            };
            format!(
                "ready · tracking {} {branch} · REST {} · GraphQL {}{paused}",
                crate::render::grouped_count(status.tracked),
                rate_limit_summary(status.core),
                rate_limit_summary(status.graphql)
            )
        }
        GithubAuth::NoToken => "off — no token (run gh auth login)".to_owned(),
        GithubAuth::Rejected => "token rejected — run gh auth login".to_owned(),
    }
}

fn rate_limit_summary(rate: Option<RateLimit>) -> String {
    rate.map_or_else(
        || "—".to_owned(),
        |rate| {
            format!(
                "{}/{}",
                crate::render::grouped_count(rate.remaining),
                crate::render::grouped_count(rate.limit)
            )
        },
    )
}

#[allow(clippy::cast_precision_loss, reason = "display only")]
fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn duration(secs: u64) -> String {
    match secs {
        0..=59 => format!("{secs}s"),
        60..=3599 => format!("{}m {}s", secs / 60, secs % 60),
        3600..=86_399 => format!("{}h {}m", secs / 3600, secs % 3600 / 60),
        _ => format!("{}d {}h", secs / 86_400, secs % 86_400 / 3600),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shutdown_timeout_keeps_the_restart_instructions() {
        let timeout = fleet_client::ClientError::Timeout {
            method: "shutdown",
            after: Duration::from_mins(15),
        };
        let error = restart_error(timeout.into(), std::path::Path::new("home"));
        let (code, text) = crate::report(&error, false, false);
        assert_eq!(code, 1);
        let text = text.unwrap();
        assert!(text.contains("still stopping") && text.contains("daemon start"));
    }

    /// A status as the daemon sends it (the JSON wire names), with two
    /// leftovers and a damaged registry. No daemon, no process.
    fn limited_status() -> DaemonStatus {
        serde_json::from_value(serde_json::json!({
            "daemon": { "pid": 1, "version": "0.1.0", "started_at": 0 },
            "epoch": 1,
            "uptime_ms": 0,
            "counters": {},
            "caller": { "kind": "unverified" },
            "outside_callers_limited": true,
            "earlier_children": [
                { "pid": "500", "program": "agy", "label": "agent", "start_time": 7,
                  "spawned_at_ms": 3, "started_unix_secs": 1_763_710_205_i64,
                  "reason": "survivor" },
                { "pid": "501", "program": "agy", "label": "agent", "start_time": 8,
                  "spawned_at_ms": 3, "reason": "survivor" },
                { "pid": "600", "program": "", "label": "codex app-server",
                  "spawned_at_ms": 3, "reason": "unknown",
                  "why": "the leader's state cannot be read" }
            ],
            "earlier_children_total": 4,
            "earlier_registry_problem": "it cannot be parsed"
        }))
        .expect("the wire shape")
    }

    #[test]
    fn only_a_terminal_outside_of_each_agent_gets_the_way_out() {
        let none = |_: &'static str| None::<()>;
        let home = |name: &'static str| (name == "FLEET_SESSION_HOME").then_some(());
        assert!(for_person(true, false, none));
        assert!(!for_person(false, false, none), "no terminal");
        assert!(!for_person(true, true, none), "an agent session");
        assert!(!for_person(true, false, home), "a shared agent process");
    }

    #[test]
    fn the_status_lists_each_leftover_with_its_reason_and_the_recovery() {
        let utc = jiff::tz::TimeZone::UTC;
        let lines = leftover_lines(&limited_status(), Some("/srv/fleet-b/"), &utc);
        assert_eq!(lines.len(), 7, "{lines:#?}");
        assert!(
            lines[0].contains("no caller outside fleetd's own processes is treated as the person")
        );
        // The member's own start second, as `ps -o lstart=` prints it.
        assert_eq!(
            lines[1],
            "warning: still running: pid 500, program agy, started Fri Nov 21 07:30:05 2025"
        );
        // A survivor whose start time cannot be shown is not actionable.
        assert!(
            lines[2].starts_with(
                "warning: cannot be confirmed: pid 501, program agy: its start time cannot be \
                 shown (do not stop anything by this pid"
            ),
            "{}",
            lines[2]
        );
        let lines = [&lines[..2], &lines[3..]].concat();
        assert!(lines[2].starts_with(
            "warning: cannot be confirmed: a record of pid 600, program codex app-server: the \
             leader's state cannot be read"
        ));
        assert!(
            lines[2].contains("do not stop anything by this pid"),
            "{}",
            lines[2]
        );
        assert_eq!(
            lines[3],
            "warning: 1 more earlier fleetd processes not shown"
        );
        assert!(
            lines[4].contains("child registry is damaged"),
            "{}",
            lines[4]
        );
        // The person in a terminal gets the three steps, in the one right order.
        let mut at = 0;
        for step in [
            "(1) Restart the computer. This ends running work.",
            "(2) Move /srv/fleet-b/run/children.json to the Trash or to another folder.",
            "(3) Restart the computer again at once.",
            "do not empty the Trash",
        ] {
            let found = lines[5][at..].find(step);
            at += found.unwrap_or_else(|| panic!("{step} (in order): {}", lines[5])) + step.len();
        }
        // Without damage the limit ends with the programs, and no file moves.
        let mut good = limited_status();
        good.earlier_registry_problem = None;
        let last = |status: &DaemonStatus, home| leftover_lines(status, home, &utc).pop().unwrap();
        let home = Some("/srv/fleet-b");
        assert!(last(&good, home).contains("this ends when it confirms that all ended."));
        assert!(last(&good, home).contains("only if `ps -o lstart=,command= -p <pid>` shows"));
        assert!(!last(&good, home).contains("children.json"));
        // A caller of the kind "person" reads the same steps during the limit.
        let mut person = limited_status();
        person.caller.as_mut().unwrap().kind = CallerKind::Person;
        assert_eq!(last(&person, home), last(&limited_status(), home));
        assert!(last(&person, home).contains("(1) Restart the computer."));
        // No terminal, or an agent session in one: whom to ask, and no way.
        let mut agent = limited_status();
        agent.caller.as_mut().unwrap().kind = CallerKind::Session;
        for text in [
            last(&limited_status(), None),
            last(&agent, home),
            last(&good, None),
        ] {
            assert!(
                text.contains(fleet_protocol::response::LEFTOVER_ASK),
                "{text}"
            );
            for way in ["children.json", "(1)", "lstart"] {
                assert!(!text.contains(way), "{way}: {text}");
            }
        }
        // Nothing left: nothing printed.
        let mut clear = limited_status();
        clear.outside_callers_limited = false;
        clear.earlier_children.clear();
        clear.earlier_children_total = 0;
        clear.earlier_registry_problem = None;
        assert_eq!(leftover_lines(&clear, home, &utc), Vec::<String>::new());
    }

    /// A damaged list of Codex threads, with and without the limit: who gets
    /// the two steps, and in which order they and the two texts stand.
    #[test]
    fn a_damaged_codex_list_gives_two_steps_to_the_person_only() {
        let utc = jiff::tz::TimeZone::UTC;
        let mut status = limited_status();
        status.outside_callers_limited = false;
        status.earlier_children.clear();
        status.earlier_children_total = 0;
        status.earlier_registry_problem = None;
        status.codex_threads_problem = Some("EOF at line 1".into());
        let home = Some("/srv/fleet-b/");
        let mut shown = |kind, home| {
            status.caller.as_mut().unwrap().kind = kind;
            let lines = leftover_lines(&status, home, &utc);
            assert_eq!(lines.len(), 1, "{lines:#?}");
            assert!(lines[0].contains("is damaged (EOF at line 1): Fleet refuses each resume"));
            assert!(!lines[0].contains("steps above"), "{}", lines[0]);
            lines[0].clone()
        };
        let in_order = |text: &str, steps: &[&str]| {
            let mut at = 0;
            for step in steps {
                let found = text[at..].find(step);
                at += found.unwrap_or_else(|| panic!("{step} (in order): {text}")) + step.len();
            }
        };
        for kind in [CallerKind::Person, CallerKind::Unverified] {
            in_order(
                &shown(kind, home),
                &[
                    "(1) Move /srv/fleet-b/run/codex-quarantine.json to the Trash",
                    "Fleet still refuses until step 2 is done.",
                    "(2) Restart the computer at once. This ends running work.",
                    "do not empty the Trash",
                ],
            );
        }
        // An agent that Fleet knows, also in a terminal; no terminal at all.
        for text in [
            shown(CallerKind::Session, home),
            shown(CallerKind::Unknown, home),
            shown(CallerKind::Person, None),
            shown(CallerKind::Unverified, None),
        ] {
            assert!(
                text.contains(fleet_protocol::response::LEFTOVER_ASK),
                "{text}"
            );
            for way in ["codex-quarantine", "(1)", "Restart"] {
                assert!(!text.contains(way), "{way}: {text}");
            }
        }
        // Both lists damaged: the steps of the limit first, then these.
        let mut both = limited_status();
        both.codex_threads_problem = Some("EOF at line 1".into());
        in_order(
            &leftover_lines(&both, home, &utc).concat(),
            &[
                "(2) Move /srv/fleet-b/run/children.json",
                "(3) Restart the computer again at once.",
                "First finish the steps above.",
                "(1) Move /srv/fleet-b/run/codex-quarantine.json",
                "(2) Restart the computer at once.",
            ],
        );
    }

    /// `fleet daemon status --json` prints the status as the daemon sent it:
    /// the leftover fields keep their names and values.
    #[test]
    fn the_status_json_keeps_the_leftover_fields() {
        let json = serde_json::to_value(limited_status()).expect("serialize");
        assert_eq!(json["outside_callers_limited"], true);
        assert_eq!(json["earlier_children_total"], 4);
        assert_eq!(json["earlier_registry_problem"], "it cannot be parsed");
        assert_eq!(json["earlier_children"][0]["reason"], "survivor");
        assert_eq!(
            json["earlier_children"][0]["started_unix_secs"],
            1_763_710_205
        );
        assert!(json["earlier_children"][0].get("why").is_none());
        assert!(
            json["earlier_children"][1]
                .get("started_unix_secs")
                .is_none()
        );
        assert_eq!(json["earlier_children"][2]["reason"], "unknown");
        assert_eq!(
            json["earlier_children"][2]["why"],
            "the leader's state cannot be read"
        );
        let none = serde_json::to_value({
            let mut s = limited_status();
            s.outside_callers_limited = false;
            s.earlier_registry_problem = None;
            s
        })
        .expect("serialize");
        assert!(
            none.get("outside_callers_limited").is_none(),
            "absent when false"
        );
        assert!(none.get("earlier_registry_problem").is_none());
    }

    #[test]
    fn a_stale_daemon_gets_one_line_naming_the_fix_and_a_current_one_none() {
        let older = stale_warning(BuildMatch::DaemonPredates, 7, None).unwrap();
        assert!(
            older.contains("pid 7") && older.contains("predates build ids"),
            "{older}"
        );
        assert!(older.contains("after the person restarts Fleet") && !older.contains('\n'));
        let other = stale_warning(BuildMatch::Differs, 7, Some("abc")).unwrap();
        assert!(other.contains("(abc,"), "{other}");
        assert_eq!(stale_warning(BuildMatch::Same, 7, Some("x")), None);
        // A build that does not know itself says nothing.
        assert_eq!(stale_warning(BuildMatch::Unknown, 7, Some("x")), None);
    }

    #[test]
    fn github_summary_reports_quotas_auth_and_pause_state() {
        let ready = GithubStatus {
            auth: GithubAuth::Ready,
            tracked: 1_234,
            core: Some(RateLimit {
                limit: 5_000,
                remaining: 4_876,
                reset_at: fleet_core::Timestamp(0),
            }),
            graphql: Some(RateLimit {
                limit: 5_000,
                remaining: 4_321,
                reset_at: fleet_core::Timestamp(0),
            }),
            paused_until: None,
        };
        assert_eq!(
            github_summary(&ready),
            "ready · tracking 1,234 branches · REST 4,876/5,000 · GraphQL 4,321/5,000"
        );

        let no_token = GithubStatus {
            auth: GithubAuth::NoToken,
            tracked: 0,
            core: None,
            graphql: None,
            paused_until: None,
        };
        assert_eq!(
            github_summary(&no_token),
            "off — no token (run gh auth login)"
        );

        let rejected = GithubStatus {
            auth: GithubAuth::Rejected,
            ..no_token
        };
        assert_eq!(
            github_summary(&rejected),
            "token rejected — run gh auth login"
        );

        let paused = GithubStatus {
            paused_until: Some(fleet_core::Timestamp(1)),
            ..ready
        };
        assert!(github_summary(&paused).ends_with(" · polling paused"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_status_live_child_helper() {
        use std::io::Read as _;
        if std::env::var_os("FLEET_STATUS_LIVE_CHILD").is_none() {
            return;
        }
        let mut buf = [0u8; 1];
        let _ = std::io::stdin().read(&mut buf);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_status_reports_live_starting_pid_with_mismatched_discovery() {
        use fleet_client::{ClientError, ConnectOptions, Paths, SpawnOptions};
        use std::io::Write as _;
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let child = ChildGuard(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "cmd::daemon::tests::windows_status_live_child_helper",
                    "--exact",
                    "--nocapture",
                ])
                .env("FLEET_STATUS_LIVE_CHILD", "1")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(0x0800_0000)
                .spawn()
                .unwrap(),
        );
        let (cur, other) = (std::process::id(), child.0.id());
        assert_ne!(cur, other);
        assert!(
            fleet_core::win_ipc_acl::verify_process_same_user_access(other, 0x0010_0000).is_ok()
        );

        let home = fleet_test_tempdir::tempdir().unwrap();
        let dp = fleet_daemon::config::Paths::new(home.path());
        let lock = fleet_daemon::server::InstanceLock::acquire(&dp)
            .await
            .unwrap();
        let ctx = Ctx {
            paths: Paths::new(home.path()),
            json: false,
            spawn: SpawnOptions::default(),
        };
        let wr = |p: &std::path::Path, b: &[u8]| {
            let _ = std::fs::remove_file(p);
            let mut f = fleet_core::win_ipc_acl::create_private_file_new(p).unwrap();
            f.write_all(b).unwrap();
        };
        let disc = serde_json::json!({"pid": other, "started_at": 0, "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT, "socket": r"\\.\pipe\fleetd-000000000000cafe"});
        wr(&ctx.paths.discovery, disc.to_string().as_bytes());
        let (opts, dt) = (ConnectOptions::default(), Duration::from_millis(200));
        let e = ctx
            .running_client_with_virtual_clock(&opts, dt)
            .await
            .unwrap_err();
        assert!(
            e.downcast_ref::<ClientError>()
                .unwrap()
                .is_outdated_discovery()
        );
        assert!(matches!(
            ctx.probe_status_with_virtual_clock(&opts, dt).await.unwrap(),
            crate::ctx::StatusOutcome::Starting(p) if p == cur
        ));
        let m = ctx.paths.run_dir.join("starting.json");
        let bad = format!(r#"{{"pid":{other},"state":"starting"}}"#);
        wr(&m, bad.as_bytes());
        assert!(
            ctx.probe_status_with_virtual_clock(&opts, dt)
                .await
                .is_err()
        );
        std::fs::remove_file(&m).unwrap();
        assert!(
            ctx.probe_status_with_virtual_clock(&opts, dt)
                .await
                .is_err()
        );
        drop(lock);

        // Missing discovery with a live whole-file lock surfaces UnsupportedFormat in status.
        std::fs::remove_file(&ctx.paths.discovery).unwrap();
        let lp = ctx.paths.run_dir.join("fleetd.lock");
        let whole = fleet_core::win_ipc_acl::open_private_file(&lp, true).unwrap();
        whole.try_lock().unwrap();
        let err = ctx
            .probe_status_with_virtual_clock(&opts, dt)
            .await
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<ClientError>(),
            Some(ClientError::ServerIdentity(msg)) if msg.contains("unsupported lock format")
        ));
        drop((whole, child));
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_daemon_status_exit_code_matrix() {
        use fleet_client::{ClientError, Paths, SpawnOptions};
        use fleet_core::win_ipc_acl as acl;
        use std::io::Write as _;
        use std::os::windows::fs::OpenOptionsExt as _;

        let home = fleet_test_tempdir::tempdir().unwrap();
        let dp = fleet_daemon::config::Paths::new(home.path());
        acl::ensure_private_dir(&dp.home).unwrap();
        acl::ensure_private_dir(&dp.run_dir).unwrap();
        let ctx = Ctx {
            paths: Paths::new(home.path()),
            json: true,
            spawn: SpawnOptions::default(),
        };
        let wr = |p: &std::path::Path, b: &[u8]| {
            let _ = std::fs::remove_file(p);
            let mut f = acl::create_private_file_new(p).unwrap();
            f.write_all(b).unwrap();
        };
        let live_budget = Duration::from_secs(3);
        let virtual_budget = Duration::from_millis(200);
        let cur = std::process::id();
        let other = u32::from(cur == 1) + 1;
        let marker_path = ctx.paths.run_dir.join("starting.json");
        let lock_path = ctx.paths.run_dir.join("fleetd.lock");

        // 1. Missing discovery with no holder and no marker -> exit 3.
        assert_eq!(
            status_with_budget(&ctx, false, live_budget).await.unwrap(),
            ExitCode::from(crate::DAEMON_NOT_RUNNING)
        );

        // 2. Missing discovery with a Starting holder (4097 only) and no marker -> exit 3.
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&dp.run_dir).unwrap();
        let start_lock = acl::open_exclusive_lock_file_in_dir(
            &dir_h,
            std::ffi::OsStr::new("fleetd.lock"),
            std::time::Instant::now() + acl::SHARING_RETRY_BUDGET,
        )
        .unwrap();
        assert!(acl::try_lock_range(&start_lock, acl::INSTANCE_MARKER_OFFSET, 1, true).unwrap());
        assert_eq!(
            status_with_budget(&ctx, false, live_budget).await.unwrap(),
            ExitCode::from(crate::DAEMON_NOT_RUNNING)
        );
        drop((start_lock, dir_h));

        // 3. Leftover well-formed daemon.json with no live lock holder and no marker -> exit 1.
        let disc = serde_json::json!({
            "pid": other,
            "started_at": 0,
            "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT,
            "socket": r"\\.\pipe\fleetd-000000000000beef"
        });
        wr(&ctx.paths.discovery, disc.to_string().as_bytes());
        let err = status_with_budget(&ctx, false, live_budget)
            .await
            .unwrap_err();
        assert_eq!(crate::report(&err, false, false).0, 1);
        std::fs::remove_file(&ctx.paths.discovery).unwrap();

        // 4. Missing discovery with a live Bound holder and verified starting.json -> exit 0.
        let lock = fleet_daemon::server::InstanceLock::acquire(&dp)
            .await
            .unwrap();
        assert_eq!(
            status_with_budget(&ctx, false, live_budget).await.unwrap(),
            ExitCode::SUCCESS
        );

        // 5. Missing discovery with a marker sharing conflict past deadline -> exit 1 (not 3).
        let held_marker = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&marker_path)
            .unwrap();
        let share_err = status_with_budget(&ctx, false, Duration::from_millis(250))
            .await
            .unwrap_err();
        drop(held_marker);
        assert_eq!(crate::report(&share_err, false, false).0, 1);
        assert!(
            matches!(
                share_err.downcast_ref::<ClientError>(),
                Some(ClientError::Timeout { .. })
            ),
            "{share_err:?}"
        );

        // 6. Malformed daemon.json with a matching marker -> exit 1 with Protocol error.
        wr(&ctx.paths.discovery, b"{bad");
        let proto_err = status_with_budget(&ctx, false, live_budget)
            .await
            .unwrap_err();
        assert_eq!(crate::report(&proto_err, false, false).0, 1);
        assert!(
            matches!(
                proto_err.downcast_ref::<ClientError>(),
                Some(ClientError::Protocol(_))
            ),
            "{proto_err:?}"
        );

        // 7. Outdated daemon.json with a live holder and no marker -> exit 1.
        wr(&ctx.paths.discovery, disc.to_string().as_bytes());
        std::fs::remove_file(&marker_path).unwrap();
        let outdated_err = status_with_virtual_clock(&ctx, virtual_budget)
            .await
            .unwrap_err();
        assert_eq!(crate::report(&outdated_err, false, false).0, 1);
        assert!(Ctx::is_outdated_discovery_error(&outdated_err));

        // 8. Missing discovery with a non-private marker -> exit 1 (not 3).
        std::fs::remove_file(&ctx.paths.discovery).unwrap();
        std::fs::write(
            &marker_path,
            format!(r#"{{"pid":{cur},"state":"starting"}}"#),
        )
        .unwrap();
        let perm_err = status_with_budget(&ctx, false, live_budget)
            .await
            .unwrap_err();
        assert_eq!(crate::report(&perm_err, false, false).0, 1);
        assert!(
            matches!(
                perm_err.downcast_ref::<ClientError>(),
                Some(ClientError::Io { source, .. })
                    if source.kind() == std::io::ErrorKind::PermissionDenied
            ),
            "{perm_err:?}"
        );
        std::fs::remove_file(&marker_path).unwrap();
        drop(lock);

        // 9. Malformed daemon.json with a live whole-file unsupported lock -> exit 1 Protocol.
        let whole = acl::open_private_file(&lock_path, true).unwrap();
        whole.try_lock().unwrap();
        wr(&ctx.paths.discovery, b"{bad");
        let whole_proto = status_with_budget(&ctx, false, live_budget)
            .await
            .unwrap_err();
        assert_eq!(crate::report(&whole_proto, false, false).0, 1);
        assert!(
            matches!(
                whole_proto.downcast_ref::<ClientError>(),
                Some(ClientError::Protocol(_))
            ),
            "{whole_proto:?}"
        );
        drop(whole);
        std::fs::remove_file(&ctx.paths.discovery).unwrap();

        // 10. Zero-budget timeout -> exit 1.
        let zero_err = status_with_budget(&ctx, false, Duration::ZERO)
            .await
            .unwrap_err();
        assert_eq!(crate::report(&zero_err, false, false).0, 1);
        assert!(
            matches!(
                zero_err.downcast_ref::<ClientError>(),
                Some(ClientError::Timeout { .. })
            ),
            "{zero_err:?}"
        );
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_start_restart_and_stop_handle_outdated_discovery() {
        use crate::ctx::tests::{accept_one_mock_pipe, setup_bound_mock_home, write_private};
        use fleet_client::{ClientError, ConnectOptions, Paths, SpawnOptions};
        use fleet_core::win_ipc_acl::{
            INSTANCE_MARKER_LEN as IL, INSTANCE_MARKER_OFFSET as IO, SHARING_RETRY_BUDGET,
            open_exclusive_lock_file_in_dir, try_lock_range as lock_r,
        };

        let home = fleet_test_tempdir::tempdir().unwrap();
        let dp = fleet_daemon::config::Paths::new(home.path());
        let lock = fleet_daemon::server::InstanceLock::acquire(&dp)
            .await
            .unwrap();
        let ctx = Ctx {
            paths: Paths::new(home.path()),
            json: true,
            spawn: SpawnOptions::default(),
        };
        let (cur, old) = (std::process::id(), u32::from(std::process::id() == 1) + 1);
        let disc = serde_json::json!({"pid": old, "started_at": 0, "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT, "socket": r"\\.\pipe\fleetd-000000000000cafe"});
        write_private(&ctx.paths.discovery, disc.to_string().as_bytes()).unwrap();
        let (opts, dt) = (ConnectOptions::default(), Duration::from_millis(200));
        let outdated = ctx.running_client_with_virtual_clock(&opts, dt).await;
        assert!(
            outdated
                .as_ref()
                .is_err_and(Ctx::is_outdated_discovery_error)
        );
        assert!(matches!(
            Ctx::classify_running(outdated).unwrap(),
            crate::ctx::RunningState::Starting
        ));
        let id_err: Result<Option<Client>> =
            Err(anyhow::Error::new(ClientError::ServerIdentity("id".into())));
        assert!(matches!(
            Ctx::classify_running(id_err)
                .unwrap_err()
                .downcast_ref::<ClientError>(),
            Some(ClientError::ServerIdentity(_))
        ));
        // Bound lock reports verified starting PID even when starting.json is absent or mismatched.
        std::fs::remove_file(ctx.paths.run_dir.join("starting.json")).unwrap();
        let stop_no_marker = stop_connect_with_virtual_clock(&ctx, dt).await.unwrap_err();
        let msg = stop_no_marker.to_string();
        assert!(
            msg.contains("still starting") && msg.contains(&cur.to_string()),
            "{msg}"
        );
        write_private(
            &ctx.paths.run_dir.join("starting.json"),
            format!(r#"{{"pid":{old},"state":"starting"}}"#).as_bytes(),
        )
        .unwrap();
        let stop_bad_marker = stop_connect_with_virtual_clock(&ctx, dt).await.unwrap_err();
        assert!(
            stop_bad_marker.to_string().contains(&format!("pid {cur})"))
                && !stop_bad_marker.to_string().contains(&format!("pid {old})")),
            "{stop_bad_marker}"
        );
        let expired_fb = ctx
            .classify_starting_fallback("fleet daemon stop", tokio::time::Instant::now())
            .await
            .unwrap_err();
        assert!(matches!(
            expired_fb.downcast_ref::<ClientError>(),
            Some(ClientError::Timeout { .. })
        ));
        drop(lock);

        // Unlocked daemon before fallback reports Ok(None) (not running) instead of outdated error.
        let stop_exited = stop_connect_result(
            &ctx,
            Err(anyhow::Error::new(ClientError::Io {
                context: "verify discovery pid".into(),
                source: fleet_core::win_ipc_acl::outdated_pipe_server_pid(old, cur),
            })),
            tokio::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert!(stop_exited.is_none());
        assert_eq!(stop(&ctx, Duration::ZERO).await.unwrap(), ExitCode::SUCCESS);

        // Starting (byte 4097 without readiness 4096) with mismatched starting.json prints no PID.
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&ctx.paths.run_dir).unwrap();
        let dl = std::time::Instant::now() + SHARING_RETRY_BUDGET;
        let lf = open_exclusive_lock_file_in_dir(&dir_h, std::ffi::OsStr::new("fleetd.lock"), dl)
            .unwrap();
        assert!(lock_r(&lf, IO, IL, true).unwrap());
        let starting_msg = stop_connect_with_virtual_clock(&ctx, dt)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            starting_msg.contains("still starting") && !starting_msg.contains("pid "),
            "{starting_msg}"
        );
        drop((lf, dir_h));

        // Real stop on a ready daemon sends Shutdown and bounds exit wait by timeout.
        let home2 = fleet_test_tempdir::tempdir().unwrap();
        let pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}57090001"));
        let inst = fleet_protocol::Nonce([0x33; 32]);
        let (ctx2, lf2, dir_h2) =
            setup_bound_mock_home(home2.path(), &pipe, b"tok-stop", inst, cur, &pipe).unwrap();
        let srv_stop = tokio::spawn(accept_one_mock_pipe(
            pipe.clone(),
            b"tok-stop".to_vec(),
            inst,
            true,
        ));
        let stop_res = stop(&ctx2, Duration::from_millis(150)).await;
        assert!(srv_stop.await.unwrap().unwrap(), "stop must send Shutdown");
        assert!(
            stop_res
                .unwrap_err()
                .to_string()
                .contains("stopping fleetd"),
            "exit wait runs after Shutdown"
        );

        let good_disc = serde_json::json!({"pid": cur, "started_at": 0, "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT, "socket": pipe});
        write_private(&ctx2.paths.discovery, disc.to_string().as_bytes()).unwrap();
        let srv_catchup = tokio::spawn(accept_one_mock_pipe(
            pipe.clone(),
            b"tok-stop".to_vec(),
            inst,
            false,
        ));
        let disc_path = ctx2.paths.discovery.clone();
        let good_bytes = good_disc.to_string().into_bytes();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let mut seen_tx = Some(seen_tx);
        let updater = tokio::spawn(async move {
            seen_rx.await.unwrap();
            write_private(&disc_path, &good_bytes).unwrap();
        });
        let caught = stop_connect_with_hook(&ctx2, Duration::from_secs(2), |err| {
            if err.is_outdated_discovery()
                && let Some(tx) = seen_tx.take()
            {
                let _ = tx.send(());
            }
        })
        .await
        .unwrap()
        .expect("discovery catch-up must connect");
        assert!(
            seen_tx.is_none(),
            "retry branch must observe outdated discovery before catch-up"
        );
        drop(caught);
        updater.await.unwrap();
        srv_catchup.await.unwrap().unwrap();

        let srv_handoff = tokio::spawn(accept_one_mock_pipe(
            pipe,
            b"tok-stop".to_vec(),
            inst,
            false,
        ));
        let (c_handoff, status) = ctx2.client_with_spawn_status().await.unwrap();
        assert_eq!(status, fleet_client::ConnectSpawnStatus::Existing);
        drop(c_handoff);
        srv_handoff.await.unwrap().unwrap();
        drop((lf2, dir_h2));
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_restart_from_starting_never_launches_twice_after_handoff() {
        use crate::ctx::tests::{accept_one_mock_pipe, setup_bound_mock_home};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let cur = std::process::id();
        let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();
        let home = fleet_test_tempdir::tempdir().unwrap();
        let pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}57090003"));
        let inst = fleet_protocol::Nonce([0x36; 32]);
        let observed = fleet_client::WindowsDaemonIdentity {
            pid: cur,
            creation_time: ct,
            instance_id: inst.0,
        };
        let (ctx, lf, dir_h) =
            setup_bound_mock_home(home.path(), &pipe, b"tok-restart", inst, cur, &pipe).unwrap();

        // HandedOffAfterSpawn already spent the single launch allowance: restart must not
        // shut down the concurrent daemon or run a second launch call.
        let srv = tokio::spawn(accept_one_mock_pipe(
            pipe.clone(),
            b"tok-restart".to_vec(),
            inst,
            true,
        ));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let second_calls_c = Arc::clone(&second_calls);
        let (stopped, client, spawned) = restart_from_starting(
            Duration::from_millis(150),
            Some(observed),
            || async {
                let c = ctx.running_client().await?.expect("mock daemon");
                Ok((c, fleet_client::ConnectSpawnStatus::HandedOffAfterSpawn))
            },
            || async move {
                second_calls_c.fetch_add(1, Ordering::AcqRel);
                anyhow::bail!("unexpected second launch after handoff")
            },
        )
        .await
        .unwrap();
        assert_eq!(stopped, None);
        assert!(!spawned);
        assert_eq!(second_calls.load(Ordering::Acquire), 0);
        drop(client);
        assert!(
            !srv.await.unwrap().unwrap(),
            "restart must not shut down the concurrent daemon after spending its launch"
        );

        // Existing matching the observed starting holder sends Shutdown before calling second.
        let srv2 = tokio::spawn(accept_one_mock_pipe(
            pipe,
            b"tok-restart".to_vec(),
            inst,
            true,
        ));
        let existing_res = restart_from_starting(
            Duration::from_millis(150),
            Some(observed),
            || async {
                let c = ctx.running_client().await?.expect("mock daemon");
                Ok((c, fleet_client::ConnectSpawnStatus::Existing))
            },
            || async { anyhow::bail!("second called after shutdown") },
        )
        .await;
        assert!(
            srv2.await.unwrap().unwrap(),
            "Existing matching observed identity must send Shutdown before replacement"
        );
        assert!(
            existing_res
                .unwrap_err()
                .to_string()
                .contains("stopping fleetd")
        );
        drop((lf, dir_h));
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_restart_from_starting_preserves_concurrent_successor_on_identity_change() {
        use crate::ctx::tests::{accept_one_mock_pipe, setup_bound_mock_home};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let cur = std::process::id();
        let old_pid = u32::from(cur == 1) + 1;
        let home = fleet_test_tempdir::tempdir().unwrap();
        let old_pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}57090005"));
        let old_inst = fleet_protocol::Nonce([0x41; 32]);
        let (ctx_old, lf_old, dir_h_old) = setup_bound_mock_home(
            home.path(),
            &old_pipe,
            b"tok-succ",
            old_inst,
            old_pid,
            std::path::Path::new(r"\\.\pipe\fleetd-000000000000beef"),
        )
        .unwrap();

        // Observe the starting holder identity during the non-spawning connect window.
        let state = ctx_old
            .running_state_for_restart_with(&Ctx::connect_options(), Duration::from_millis(400))
            .await
            .unwrap();
        let observed = match state {
            crate::ctx::RestartRunningState::Starting(obs) => obs.expect("observed bound holder"),
            other => panic!("expected Starting(Some(observed)), got {other:?}"),
        };
        assert_eq!(observed.pid, cur);
        assert_eq!(observed.instance_id, old_inst.0);

        // Observed starting holder exits and a concurrent successor binds the home with a new
        // instance identity and pipe before the startup wait connects as Existing.
        drop((lf_old, dir_h_old));
        let new_pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}57090006"));
        let new_inst = fleet_protocol::Nonce([0x42; 32]);
        let (ctx_new, lf_new, dir_h_new) = setup_bound_mock_home(
            home.path(),
            &new_pipe,
            b"tok-succ",
            new_inst,
            cur,
            &new_pipe,
        )
        .unwrap();
        let srv_succ = tokio::spawn(accept_one_mock_pipe(
            new_pipe.clone(),
            b"tok-succ".to_vec(),
            new_inst,
            true,
        ));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let second_calls_c = Arc::clone(&second_calls);
        let (stopped, client, spawned) = restart_from_starting(
            Duration::from_millis(150),
            Some(observed),
            || async {
                let c = ctx_new.running_client().await?.expect("successor daemon");
                Ok((c, fleet_client::ConnectSpawnStatus::Existing))
            },
            || async move {
                second_calls_c.fetch_add(1, Ordering::AcqRel);
                anyhow::bail!("unexpected second launch for concurrent successor")
            },
        )
        .await
        .unwrap();
        assert_eq!(stopped, None);
        assert!(!spawned);
        assert_eq!(second_calls.load(Ordering::Acquire), 0);
        assert_eq!(
            client.windows_daemon_identity().unwrap().instance_id,
            new_inst.0
        );
        drop(client);
        assert!(
            !srv_succ.await.unwrap().unwrap(),
            "restart must preserve a concurrent successor without sending Shutdown"
        );

        // Case (a): Holder replaced before identity capture; later probe sees successor B,
        // yet restart keeps Starting(None) and sends no Shutdown to B.
        let succ_id = fleet_client::WindowsDaemonIdentity {
            pid: cur,
            creation_time: observed.creation_time,
            instance_id: new_inst.0,
        };
        let outdated = || fleet_client::ClientError::Io {
            context: "daemon instance lock is updating".into(),
            source: fleet_core::win_ipc_acl::outdated_pipe_server_publishing(),
        };
        let probes_a = AtomicUsize::new(0);
        let state_a = ctx_new
            .running_state_for_restart_with_op(Duration::from_millis(400), |_| {
                let n = probes_a.fetch_add(1, Ordering::AcqRel);
                let err = outdated();
                async move { (Err(err), (n > 0).then_some(succ_id)) }
            })
            .await
            .unwrap();
        assert!(probes_a.load(Ordering::Acquire) >= 2);
        let crate::ctx::RestartRunningState::Starting(obs_a) = state_a else {
            panic!("expected Starting(None) after unidentified first probe, got {state_a:?}");
        };
        assert_eq!(obs_a, None);
        let srv_a = tokio::spawn(accept_one_mock_pipe(
            new_pipe.clone(),
            b"tok-succ".to_vec(),
            new_inst,
            true,
        ));
        let (stopped_a, client_a, spawned_a) = restart_from_starting(
            Duration::from_millis(150),
            obs_a,
            || async {
                Ok((
                    ctx_new.running_client().await?.unwrap(),
                    fleet_client::ConnectSpawnStatus::Existing,
                ))
            },
            || async { anyhow::bail!("unexpected second launch") },
        )
        .await
        .unwrap();
        assert!(stopped_a.is_none() && !spawned_a);
        drop(client_a);
        assert!(!srv_a.await.unwrap().unwrap());

        // Cases (b)-(d): Connect after unidentified starting transition, same-call replacement
        // (first_holder Some(A) or None), and sharing violation after observing A all return
        // Replaced with zero Shutdown sent to successor B.
        let io32 = || fleet_client::ClientError::Io {
            context: "read".into(),
            source: std::io::Error::from_raw_os_error(32),
        };
        let cases = [
            (Some((outdated(), None)), None),
            (None, Some(Some(observed))),
            (None, Some(None)),
            (Some((io32(), Some(observed))), None),
        ];
        for (first_err, override_obs) in cases {
            let srv_x = tokio::spawn(accept_one_mock_pipe(
                new_pipe.clone(),
                b"tok-succ".to_vec(),
                new_inst,
                true,
            ));
            let first = std::cell::RefCell::new(first_err);
            let state_x = ctx_new
                .running_state_for_restart_with_op(Duration::from_secs(2), |dl| {
                    let (f, paths) = (first.borrow_mut().take(), ctx_new.paths.clone());
                    async move {
                        if let Some(pair) = f {
                            return (Err(pair.0), pair.1);
                        }
                        let (res, obs) =
                            fleet_client::Connector::new(paths, Ctx::connect_options())
                                .connect_until_observing_holder(dl)
                                .await;
                        (res, override_obs.unwrap_or(obs))
                    }
                })
                .await
                .unwrap();
            let crate::ctx::RestartRunningState::Replaced(c) = state_x else {
                panic!("expected Replaced, got {state_x:?}");
            };
            drop(c);
            assert!(!srv_x.await.unwrap().unwrap());
        }
        drop((lf_new, dir_h_new));
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_classify_starting_fallback_does_not_report_ready_daemon_as_starting() {
        use crate::ctx::tests::{setup_bound_mock_home, write_private};

        let cur = std::process::id();
        let old = u32::from(cur == 1) + 1;
        let home = fleet_test_tempdir::tempdir().unwrap();
        let pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}57090004"));
        let inst = fleet_protocol::Nonce([0x37; 32]);
        let (ctx, lf, dir_h) =
            setup_bound_mock_home(home.path(), &pipe, b"tok-ready-fb", inst, cur, &pipe).unwrap();

        // Matching current run/daemon.json + run/pipe-name is Ready, never "still starting".
        let ready_err = ctx
            .classify_starting_fallback(
                "fleet daemon stop",
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            !ready_err.contains("still starting")
                && ready_err.contains("could not connect")
                && ready_err.contains(&cur.to_string()),
            "{ready_err}"
        );

        // Outdated discovery still reports "still starting" with verified PID.
        let old_disc = serde_json::json!({
            "pid": old,
            "started_at": 0,
            "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT,
            "socket": r"\\.\pipe\fleetd-000000000000cafe",
        });
        write_private(&ctx.paths.discovery, old_disc.to_string().as_bytes()).unwrap();
        let starting_err = ctx
            .classify_starting_fallback(
                "fleet daemon stop",
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            starting_err.contains("still starting") && starting_err.contains(&cur.to_string()),
            "{starting_err}"
        );
        drop((lf, dir_h));
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_stop_connects_within_final_500ms_of_budget() {
        use crate::ctx::tests::{accept_one_mock_pipe, setup_bound_mock_home, write_private};

        let home = fleet_test_tempdir::tempdir().unwrap();
        let (cur, old) = (std::process::id(), u32::from(std::process::id() == 1) + 1);
        let pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}57090002"));
        let inst = fleet_protocol::Nonce([0x35; 32]);
        let (ctx, lf, dir_h) = setup_bound_mock_home(
            home.path(),
            &pipe,
            b"tok-stop-late",
            inst,
            old,
            std::path::Path::new(r"\\.\pipe\fleetd-000000000000cafe"),
        )
        .unwrap();
        let good_disc = serde_json::json!({
            "pid": cur,
            "started_at": 0,
            "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT,
            "socket": pipe,
        });
        let srv = tokio::spawn(accept_one_mock_pipe(
            pipe,
            b"tok-stop-late".to_vec(),
            inst,
            true,
        ));
        let disc_path = ctx.paths.discovery.clone();
        let good_bytes = good_disc.to_string().into_bytes();
        let budget = Duration::from_secs(2);
        let started = tokio::time::Instant::now();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let mut seen_tx = Some(seen_tx);
        let updater = tokio::spawn(async move {
            seen_rx.await.unwrap();
            tokio::time::sleep_until(started + Duration::from_millis(1600)).await;
            write_private(&disc_path, &good_bytes).unwrap();
        });
        let client = stop_connect_with_hook(&ctx, budget, |err| {
            if err.is_outdated_discovery()
                && let Some(tx) = seen_tx.take()
            {
                let _ = tx.send(());
            }
        })
        .await
        .unwrap()
        .expect("late readiness inside final 500ms must connect");
        assert!(
            seen_tx.is_none(),
            "retry branch must observe outdated discovery before late readiness"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(1500),
            "connection completed before final 500ms interval: {:?}",
            started.elapsed()
        );
        assert_eq!(client.daemon().pid, cur);
        let resp = client
            .request(fleet_protocol::RequestBody::Shutdown)
            .await
            .unwrap();
        assert!(matches!(resp, fleet_protocol::ResponseBody::Ok));
        drop(client);
        updater.await.unwrap();
        assert!(srv.await.unwrap().unwrap(), "stop must send Shutdown");
        drop((lf, dir_h));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn start_in_job_probe_ignores_status_error_and_skips_when_unneeded() {
        let (mut n, lim) = (0usize, Duration::from_millis(20));
        let run = |r| started_in_job(false, true, lim, move || async move { r });
        assert_eq!(run(Err::<bool, _>(())).await, None);
        let p = std::future::pending::<Result<bool, ()>>;
        assert_eq!(started_in_job(false, true, lim, p).await, None);
        assert_eq!(run(Ok::<_, ()>(true)).await, Some(true));
        for (a, q) in [(true, true), (false, false)] {
            let f = || {
                n += 1;
                async { Ok::<_, ()>(true) }
            };
            assert_eq!(started_in_job(a, q, lim, f).await, Some(false));
        }
        assert_eq!(n, 0);
        let (b, ok) = ("fleetd started (pid 7)", Some(true));
        assert!(start_notice(b, ok).contains("close this window."));
        assert_eq!(
            start_notice(b, None),
            format!("{b}; started, no answer yet.")
        );
        let (running, already_running, pid) = (true, false, 7);
        let js = |in_job| {
            let s = Started {
                running,
                already_running,
                pid,
                in_job,
            };
            serde_json::to_value(s).unwrap()
        };
        assert_eq!(js(true).get("in_job"), Some(&serde_json::Value::Bool(true)));
        assert_eq!(js(false).get("in_job"), None);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_status_errors_on_blocked_starting_marker_when_unlocked_or_publishing() {
        use std::os::windows::fs::OpenOptionsExt as _;

        let home = fleet_test_tempdir::tempdir().unwrap();
        let ctx = Ctx {
            paths: fleet_client::Paths::new(home.path()),
            json: true,
            spawn: fleet_client::SpawnOptions::default(),
        };
        fleet_core::win_ipc_acl::ensure_private_dir(&ctx.paths.home).unwrap();
        fleet_core::win_ipc_acl::ensure_private_dir(&ctx.paths.run_dir).unwrap();
        let marker = ctx.paths.run_dir.join("starting.json");
        crate::ctx::tests::write_private(&marker, br#"{"pid":1,"state":"starting"}"#).unwrap();
        let _block = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&marker)
            .unwrap();
        let check = |res: Result<ExitCode>, label: &str| {
            let err = res.expect_err(label);
            assert!(
                err.downcast_ref::<fleet_client::ClientError>().is_some(),
                "{err:?}"
            );
        };
        check(
            status_with_budget(&ctx, false, Duration::from_millis(500)).await,
            "unlocked home must fail on blocked starting.json instead of exit 3",
        );
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&ctx.paths.run_dir).unwrap();
        let dl = std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;
        let _pub_lock = fleet_core::win_ipc_acl::open_exclusive_lock_file_in_dir(
            &dir_h,
            std::ffi::OsStr::new("fleetd.lock"),
            dl,
        )
        .unwrap();
        check(
            status_with_budget(&ctx, false, Duration::from_millis(500)).await,
            "publishing lock must fail on blocked starting.json instead of exit 3",
        );
    }
}
