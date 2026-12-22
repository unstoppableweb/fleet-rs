//! A real `fleetd` in a temporary data root, driven from outside.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail};
use fleet_client::{
    Client, ClientError, ConnectOptions, Paths, detach_spawned_daemon, resolve_fleetd,
};
use fleet_proc::OrphanRegistry;
use fleet_protocol::{ClientKind, DaemonStatus};
#[cfg(unix)]
use rustix::process::{Pid, Signal, kill_process};
#[allow(
    clippy::disallowed_types,
    reason = "standalone fleet bench is not a test fixture"
)]
use tempfile::TempDir;
use tokio::process::{Child, Command};

#[cfg(windows)]
pub(super) const CREATE_NO_WINDOW: u32 = 0x0800_0000;

use super::sample::{self, ProcSample};
use crate::out::note;

/// How long [`BenchDaemon`]'s `Drop` lets the daemon shut down after SIGTERM
/// before it kills it. Generous: a daemon with thousands of children takes
/// tens of seconds to stop them.
const DROP_GRACE: Duration = Duration::from_secs(30);

/// How long benchmark scenarios wait for fleetd to exit after SIGTERM. The
/// child wait observes the real exit signal; this is only a hang guard, so it
/// leaves busy hosts time to flush shutdown work before killing the daemon.
pub(super) const BENCH_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(120);

#[cfg(windows)]
pub(super) const SHUTDOWN_SECTION: &str = "graceful shutdown (RPC shutdown)";
#[cfg(not(windows))]
pub(super) const SHUTDOWN_SECTION: &str = "graceful shutdown (SIGTERM)";

#[cfg(windows)]
pub(super) const LIVE_AT_SHUTDOWN_LABEL: &str = "live sessions at RPC shutdown";
#[cfg(not(windows))]
pub(super) const LIVE_AT_SHUTDOWN_LABEL: &str = "live sessions at SIGTERM";

#[cfg(windows)]
pub(super) const SHUTDOWN_TO_EXIT_LABEL: &str = "RPC shutdown to exit";
#[cfg(not(windows))]
pub(super) const SHUTDOWN_TO_EXIT_LABEL: &str = "SIGTERM to exit";

#[cfg(windows)]
pub(super) const SHUTDOWN_TO_EXIT_PARKS_LABEL: &str = "RPC shutdown to exit (parks the live ones)";
#[cfg(not(windows))]
pub(super) const SHUTDOWN_TO_EXIT_PARKS_LABEL: &str = "SIGTERM to exit (parks the live ones)";

#[cfg(windows)]
pub(super) const SHUTDOWN_TO_EXIT_FLUSH_LABEL: &str =
    "RPC shutdown to exit (flushes the status snapshot)";
#[cfg(not(windows))]
pub(super) const SHUTDOWN_TO_EXIT_FLUSH_LABEL: &str =
    "SIGTERM to exit (flushes the status snapshot)";

#[cfg(windows)]
fn ensure_expected_pid(connected_pid: u32, expected_pid: u32) -> Result<()> {
    if expected_pid == 0 {
        bail!("invalid expected benchmark fleetd pid 0");
    }
    if connected_pid != expected_pid {
        bail!(
            "refusing to shut down fleetd pid {connected_pid}: expected benchmark daemon pid {expected_pid}"
        );
    }
    Ok(())
}

#[cfg(windows)]
fn ensure_windows_shutdown_authorized(status: &DaemonStatus) -> Result<()> {
    match status.caller.as_ref().map(|caller| caller.kind) {
        Some(fleet_protocol::CallerKind::Person) => Ok(()),
        Some(fleet_protocol::CallerKind::Session) => bail!(
            "fleet bench on Windows requires person-level daemon authority for Shutdown RPC; \
             this connection was classified as a session caller (unset FLEET_SESSION_CREDENTIAL \
             and run outside an agent session)"
        ),
        _ => bail!(
            "fleet bench on Windows requires person-level daemon authority for Shutdown RPC; \
             this connection was not verified as a person caller (run from a direct user shell \
             outside an agent session)"
        ),
    }
}

#[cfg(windows)]
const SHUTDOWN_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

#[cfg(windows)]
const KILL_CONFIRM_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(windows)]
fn accept_shutdown_completion(
    rpc_start: tokio::time::Instant,
    deadline: tokio::time::Instant,
    completed_at: tokio::time::Instant,
    shutdown_limit: Duration,
) -> Result<Duration> {
    if completed_at > deadline {
        bail!("fleetd did not exit within {shutdown_limit:?} of shutdown request");
    }
    Ok(completed_at.saturating_duration_since(rpc_start))
}

#[cfg(windows)]
trait TerminateTarget {
    fn try_reap(&mut self) -> std::io::Result<Option<std::process::ExitStatus>>;
    fn request_kill(&mut self) -> std::io::Result<()>;
    fn wait_after_kill(
        &mut self,
    ) -> impl std::future::Future<Output = std::io::Result<std::process::ExitStatus>>;
}

#[cfg(windows)]
impl TerminateTarget for Child {
    fn try_reap(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.try_wait()
    }

    fn request_kill(&mut self) -> std::io::Result<()> {
        self.start_kill()
    }

    async fn wait_after_kill(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.wait().await
    }
}

#[cfg(windows)]
async fn terminate_and_confirm<T: TerminateTarget>(
    target: &mut T,
    confirm_limit: Duration,
) -> Option<String> {
    if matches!(target.try_reap(), Ok(Some(_))) {
        return None;
    }
    let kill_err = target.request_kill().err();
    match tokio::time::timeout(confirm_limit, target.wait_after_kill()).await {
        Ok(Ok(_)) => None,
        Ok(Err(wait_err)) => Some(match kill_err {
            Some(ke) => format!("termination failed ({ke}); exit wait failed ({wait_err})"),
            None => format!("exit wait failed after termination ({wait_err})"),
        }),
        Err(_) => Some(match kill_err {
            Some(ke) => format!(
                "termination failed ({ke}); child exit not confirmed within {confirm_limit:?}"
            ),
            None => format!("child exit not confirmed within {confirm_limit:?} after termination"),
        }),
    }
}

#[cfg(windows)]
fn with_unconfirmed_exit(err: anyhow::Error, unconfirmed: Option<String>) -> anyhow::Error {
    match unconfirmed {
        Some(detail) => {
            note(&format!("fleet bench: {detail}"));
            anyhow::anyhow!("{err} ({detail})")
        }
        None => err,
    }
}

#[cfg(windows)]
trait ShutdownTarget {
    fn wait_exit(
        &mut self,
    ) -> impl std::future::Future<Output = std::io::Result<std::process::ExitStatus>>;

    fn reap_or_kill(&mut self) -> impl std::future::Future<Output = Option<String>>;
}

#[cfg(windows)]
impl ShutdownTarget for Child {
    async fn wait_exit(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.wait().await
    }

    async fn reap_or_kill(&mut self) -> Option<String> {
        terminate_and_confirm(self, KILL_CONFIRM_TIMEOUT).await
    }
}

#[cfg(windows)]
async fn shutdown_windows_daemon<C, T, F, Fut, G, GFut>(
    expected_pid: u32,
    connect_limit: Duration,
    shutdown_limit: Duration,
    target: &mut T,
    connect: F,
    connected_pid: impl FnOnce(&C) -> u32,
    send_shutdown: G,
) -> Result<(Duration, std::process::ExitStatus)>
where
    T: ShutdownTarget,
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<C>>,
    G: FnOnce(C) -> GFut,
    GFut: std::future::Future<Output = Result<()>>,
{
    let client = match tokio::time::timeout(connect_limit, connect()).await {
        Ok(Ok(client)) => client,
        Ok(Err(err)) => {
            let unconfirmed = target.reap_or_kill().await;
            return Err(with_unconfirmed_exit(err, unconfirmed));
        }
        Err(_) => {
            let unconfirmed = target.reap_or_kill().await;
            return Err(with_unconfirmed_exit(
                anyhow::anyhow!(
                    "timed out after {connect_limit:?} connecting to fleetd for shutdown"
                ),
                unconfirmed,
            ));
        }
    };
    if let Err(err) = ensure_expected_pid(connected_pid(&client), expected_pid) {
        let unconfirmed = target.reap_or_kill().await;
        return Err(with_unconfirmed_exit(err, unconfirmed));
    }
    let rpc_start = tokio::time::Instant::now();
    let deadline = rpc_start + shutdown_limit;
    match tokio::time::timeout_at(deadline, send_shutdown(client)).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            let unconfirmed = target.reap_or_kill().await;
            return Err(with_unconfirmed_exit(err, unconfirmed));
        }
        Err(_) => {
            let unconfirmed = target.reap_or_kill().await;
            return Err(with_unconfirmed_exit(
                anyhow::anyhow!(
                    "fleetd did not exit within {shutdown_limit:?} of shutdown request"
                ),
                unconfirmed,
            ));
        }
    }
    if tokio::time::Instant::now() >= deadline {
        let unconfirmed = target.reap_or_kill().await;
        return Err(with_unconfirmed_exit(
            anyhow::anyhow!("fleetd did not exit within {shutdown_limit:?} of shutdown request"),
            unconfirmed,
        ));
    }
    match tokio::time::timeout_at(deadline, target.wait_exit()).await {
        Ok(Ok(status)) => {
            let completed_at = tokio::time::Instant::now();
            let took =
                accept_shutdown_completion(rpc_start, deadline, completed_at, shutdown_limit)?;
            Ok((took, status))
        }
        Ok(Err(err)) => {
            let unconfirmed = target.reap_or_kill().await;
            Err(with_unconfirmed_exit(err.into(), unconfirmed))
        }
        Err(_) => {
            let unconfirmed = target.reap_or_kill().await;
            Err(with_unconfirmed_exit(
                anyhow::anyhow!(
                    "fleetd did not exit within {shutdown_limit:?} of shutdown request"
                ),
                unconfirmed,
            ))
        }
    }
}

/// How the daemon under test is configured.
#[derive(Debug, Clone)]
pub(super) struct DaemonOpts {
    /// `max_live_sessions`.
    pub(super) max_live: u32,
    /// `max_starting`.
    pub(super) max_starting: u32,
    /// `idle_park_after`, seconds.
    pub(super) idle_park_after_secs: u64,
    /// Extra `[daemon.limits]` lines.
    pub(super) extra_limits: Vec<String>,
    /// Environment for the daemon (for example `FLEET_PROC_REAPER`).
    pub(super) env: Vec<(String, String)>,
    /// Put the data root here instead of in a fresh temp directory.
    pub(super) dir: Option<PathBuf>,
    /// The `fleetd` binary (default: next to this executable).
    pub(super) fleetd: Option<PathBuf>,
}

impl Default for DaemonOpts {
    fn default() -> Self {
        Self {
            max_live: 256,
            max_starting: 16,
            idle_park_after_secs: 24 * 3600,
            extra_limits: Vec::new(),
            env: Vec::new(),
            dir: None,
            fleetd: None,
        }
    }
}

impl DaemonOpts {
    fn config_toml(&self) -> String {
        let mut toml = format!(
            "[daemon.limits]\nmax_live_sessions = {}\nmax_starting = {}\nidle_park_after = {}\n",
            self.max_live, self.max_starting, self.idle_park_after_secs
        );
        for line in &self.extra_limits {
            toml.push_str(line);
            toml.push('\n');
        }
        // No real harnesses: the bench never launches them, and a missing
        // binary would only add startup warnings.
        toml.push_str("\n[agents.build]\nenabled = false\n\n[claude]\nenabled = false\n\n[codex]\nenabled = false\n");
        toml
    }
}

/// A running (or stopped) daemon and its data root.
///
/// Dropping a daemon that is still running (a scenario returned early with
/// an error) stops it and kills whatever children it left: its `sleep`
/// children each lead a process group of their own and would otherwise
/// outlive it, and the data root that records them is about to be deleted.
#[derive(Debug)]
pub(super) struct BenchDaemon {
    opts: DaemonOpts,
    fleetd: PathBuf,
    /// Keeps a temporary data root alive.
    #[allow(
        clippy::disallowed_types,
        reason = "standalone fleet bench is not a test fixture"
    )]
    _tmp: Option<TempDir>,
    pub(super) paths: Paths,
    child: Option<Child>,
    pid: u32,
}

/// Connection options for bench clients.
pub(super) fn connect_options(name: &str) -> ConnectOptions {
    ConnectOptions::new(ClientKind::Other, name)
        .build_id(crate::BUILD_ID)
        .request_timeout(Some(Duration::from_secs(120)))
}

#[cfg(windows)]
#[allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "standalone fleet bench is not a test fixture"
)]
fn create_windows_temp_bench_dir(temp_parent: &Path) -> Result<(TempDir, PathBuf)> {
    fleet_core::win_ipc_acl::ensure_local_existing_dir(temp_parent).with_context(|| {
        format!(
            "verify local benchmark temporary parent {}",
            temp_parent.display()
        )
    })?;
    let tmp = tempfile::Builder::new()
        .prefix("flb")
        .tempdir_in(temp_parent)?;
    let home = tmp.path().to_owned();
    fleet_core::win_ipc_acl::ensure_private_empty_dir(&home)
        .with_context(|| format!("prepare private benchmark directory {}", home.display()))?;
    Ok((tmp, home))
}

/// Prepares a new or empty benchmark data root and writes `config.toml`.
#[allow(
    clippy::disallowed_types,
    reason = "standalone fleet bench is not a test fixture"
)]
fn prepare_bench_home(opts: &DaemonOpts) -> Result<(Option<TempDir>, PathBuf)> {
    let (tmp, home) = if let Some(dir) = &opts.dir {
        // The bench writes `config.toml` and its run files here: never
        // into a directory that already holds something (a real
        // `$FLEET_HOME`, say).
        #[cfg(windows)]
        match fleet_core::win_ipc_acl::ensure_private_empty_dir(dir) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::DirectoryNotEmpty => {
                bail!(
                    "--dir {} is not empty; pass an empty or new directory",
                    dir.display()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("prepare private benchmark directory {}", dir.display())
                });
            }
        }
        #[cfg(not(windows))]
        {
            if std::fs::read_dir(dir).is_ok_and(|mut entries| entries.next().is_some()) {
                bail!(
                    "--dir {} is not empty; pass an empty or new directory",
                    dir.display()
                );
            }
            std::fs::create_dir_all(dir)?;
        }
        (None, dir.clone())
    } else {
        #[cfg(windows)]
        {
            let (tmp, home) = create_windows_temp_bench_dir(&std::env::temp_dir())?;
            (Some(tmp), home)
        }
        #[cfg(not(windows))]
        {
            #[allow(
                clippy::disallowed_methods,
                reason = "standalone fleet bench is not a test fixture"
            )]
            let tmp = tempfile::Builder::new().prefix("flb").tempdir()?;
            let home = tmp.path().to_owned();
            (Some(tmp), home)
        }
    };
    #[cfg(windows)]
    {
        use std::io::Write as _;

        let mut cfg = fleet_core::win_ipc_acl::create_private_file_new(&home.join("config.toml"))
            .context("create benchmark config.toml")?;
        cfg.write_all(opts.config_toml().as_bytes())
            .context("write benchmark config.toml")?;
    }
    #[cfg(not(windows))]
    std::fs::write(home.join("config.toml"), opts.config_toml())?;
    Ok((tmp, home))
}

fn create_daemon_stderr(home: &Path) -> Result<std::fs::File> {
    #[cfg(windows)]
    {
        let file = fleet_core::win_ipc_acl::open_private_file(&home.join("fleetd.stderr"), true)
            .context("create the daemon's stderr file")?;
        file.set_len(0)
            .context("truncate the daemon's stderr file")?;
        Ok(file)
    }
    #[cfg(not(windows))]
    {
        std::fs::File::create(home.join("fleetd.stderr")).context("create the daemon's stderr file")
    }
}

impl BenchDaemon {
    /// Writes the config, starts `fleetd` and waits until it answers.
    /// Returns the daemon and how long the start took (spawn to first ping).
    pub(super) async fn start(opts: DaemonOpts) -> Result<(Self, Duration)> {
        let (tmp, home) = prepare_bench_home(&opts)?;
        let fleetd = resolve_fleetd(opts.fleetd.as_deref())?;
        // macOS verifies a binary the first time it runs (about a second for
        // a fresh build); that is not the daemon's startup time.
        let mut warmup = Command::new(&fleetd);
        warmup
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[cfg(windows)]
        warmup.creation_flags(CREATE_NO_WINDOW);
        let _ = warmup.status().await;
        let paths = Paths::new(&home);
        let mut daemon = Self {
            opts,
            fleetd,
            _tmp: tmp,
            paths,
            child: None,
            pid: 0,
        };
        let took = daemon.spawn().await?;
        Ok((daemon, took))
    }

    async fn spawn(&mut self) -> Result<Duration> {
        let stderr = create_daemon_stderr(&self.paths.home)?;
        let mut cmd = Command::new(&self.fleetd);
        cmd.arg("--home")
            .arg(&self.paths.home)
            .args(["--log-level", "warn"])
            .env_remove("FLEET_LOG")
            .env_remove("FLEET_HOME")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .kill_on_drop(true);
        #[cfg(windows)]
        cmd.creation_flags(CREATE_NO_WINDOW);
        for (k, v) in &self.opts.env {
            cmd.env(k, v);
        }
        // Started outside every agent session, the daemon leads its own Unix
        // session (as `fleet` starts it), so it takes the bench for the person
        // and person-only calls (`set_on_restart`) go through. Inside an agent
        // session it stays there, and the inherited credential makes the
        // bench its person instead (ARCHITECTURE §4, "Callers").
        if detach_spawned_daemon(&connect_options("fleet-bench")) {
            cmd.arg("--detach");
        }
        let started = Instant::now();
        let child = cmd
            .spawn()
            .with_context(|| format!("spawn {}", self.fleetd.display()))?;
        self.pid = child.id().context("fleetd has no pid")?;
        self.child = Some(child);
        let deadline = started + Duration::from_secs(60);
        loop {
            if let Some(child) = self.child.as_mut()
                && let Some(status) = child.try_wait()?
            {
                bail!(
                    "fleetd exited during startup ({status}): {}",
                    self.stderr_tail()
                );
            }
            if self.paths.discovery.exists()
                && let Ok(client) =
                    Client::connect_with(&self.paths, &connect_options("fleet-bench")).await
                && client.ping().await.is_ok()
            {
                let took = started.elapsed();
                #[cfg(windows)]
                {
                    ensure_expected_pid(client.daemon().pid, self.pid)?;
                    let status = client
                        .daemon_status()
                        .await
                        .context("query fleetd status for Windows shutdown preflight")?;
                    ensure_windows_shutdown_authorized(&status)?;
                }
                return Ok(took);
            }
            if Instant::now() > deadline {
                bail!("fleetd did not start within 60 s: {}", self.stderr_tail());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The last of the daemon's stderr, for error messages.
    pub(super) fn stderr_tail(&self) -> String {
        let text =
            std::fs::read_to_string(self.paths.home.join("fleetd.stderr")).unwrap_or_default();
        let tail: Vec<&str> = text.lines().rev().take(10).collect();
        tail.into_iter().rev().collect::<Vec<_>>().join(" | ")
    }

    pub(super) fn pid(&self) -> u32 {
        self.pid
    }

    pub(super) async fn client(&self, name: &str) -> Result<Client> {
        Client::connect_with(&self.paths, &connect_options(name))
            .await
            .map_err(|e: ClientError| anyhow::anyhow!("connect to fleetd: {e}"))
    }

    pub(super) async fn status(&self, client: &Client) -> Result<DaemonStatus> {
        client.daemon_status().await.map_err(Into::into)
    }

    /// One reading of the daemon process.
    pub(super) async fn sample(&self) -> Option<ProcSample> {
        sample::sample(self.pid).await
    }

    /// Stops the daemon gracefully (`SIGTERM` on Unix, `Shutdown` RPC on
    /// Windows), then waits for the process to exit. Returns how long it took.
    ///
    /// Whatever happens, the daemon's children are swept afterwards. If this
    /// returns early with an error before the daemon was reaped, `Drop`
    /// finishes the job.
    pub(super) async fn terminate(&mut self, limit: Duration) -> Result<Duration> {
        #[cfg(unix)]
        let outcome: Result<(Duration, std::process::ExitStatus)> = {
            let Some(child) = self.child.as_mut() else {
                bail!("the daemon is not running");
            };
            let pid = child
                .id()
                .and_then(|id| i32::try_from(id).ok())
                .and_then(Pid::from_raw)
                .context("the daemon was already reaped")?;
            let started = Instant::now();
            kill_process(pid, Signal::TERM).context("send SIGTERM to fleetd")?;
            let waited = tokio::time::timeout(limit, child.wait()).await;
            if let Ok(status) = waited {
                status
                    .map(|s| (started.elapsed(), s))
                    .map_err(anyhow::Error::from)
            } else {
                let _ = child.kill().await;
                Err(anyhow::anyhow!(
                    "fleetd did not exit within {limit:?} of shutdown request"
                ))
            }
        };
        #[cfg(windows)]
        let outcome: Result<(Duration, std::process::ExitStatus)> = {
            let paths = self.paths.clone();
            let Some(child) = self.child.as_mut() else {
                bail!("the daemon is not running");
            };
            let Some(expected_pid) = child.id() else {
                bail!("the daemon was already reaped");
            };
            shutdown_windows_daemon(
                expected_pid,
                SHUTDOWN_CONNECT_TIMEOUT,
                limit,
                child,
                || async move {
                    Client::connect_with(&paths, &connect_options("fleet-bench-shutdown"))
                        .await
                        .map_err(|e: ClientError| anyhow::anyhow!("connect to fleetd: {e}"))
                        .context("connect to fleetd for shutdown")
                },
                |client| client.daemon().pid,
                |client| async move {
                    client
                        .shutdown()
                        .await
                        .context("send shutdown request to fleetd")
                },
            )
            .await
        };
        // `id()` is `None` once the child was reaped (it exited, or the kill
        // above landed): nothing is left for `Drop` to stop. After a failed
        // `wait` the child stays put for `Drop`.
        if self.child.as_ref().is_some_and(|c| c.id().is_none()) {
            self.child = None;
        }
        let run_dir = self.paths.run_dir.clone();
        tokio::task::spawn_blocking(move || sweep_leftovers(&run_dir))
            .await
            .context("sweep the daemon's leftover children")?;
        let (took, status) = outcome?;
        if !status.success() {
            bail!("fleetd exited with {status} after shutdown request");
        }
        Ok(took)
    }

    /// Starts the daemon again on the same data root; returns time to ready.
    pub(super) async fn restart(&mut self) -> Result<Duration> {
        if self.child.is_some() {
            bail!("the daemon is still running");
        }
        self.spawn().await
    }
}

impl Drop for BenchDaemon {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        stop_blocking(&mut child, DROP_GRACE);
        sweep_leftovers(&self.paths.run_dir);
    }
}

/// Stops a daemon from a context that cannot await: on Unix sends SIGTERM,
/// waits at most `grace` for its own shutdown (which stops its children), then
/// sends SIGKILL; on Windows terminates the owned child handle and waits for
/// it to be reaped.
fn stop_blocking(child: &mut Child, grace: Duration) {
    let poll = Duration::from_millis(20);
    // `id()` is `None` once the child was reaped: its pid may be someone
    // else's by now, so signal nothing.
    #[cfg(unix)]
    {
        if let Some(pid) = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(Pid::from_raw)
        {
            let _ = kill_process(pid, Signal::TERM);
        }
        let deadline = Instant::now() + grace;
        while Instant::now() < deadline {
            if !matches!(child.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(poll);
        }
    }
    #[cfg(windows)]
    {
        let _ = grace;
        if child.id().is_none() {
            return;
        }
    }
    let _ = child.start_kill();
    for _ in 0..250 {
        if !matches!(child.try_wait(), Ok(None)) {
            return;
        }
        std::thread::sleep(poll);
    }
}

/// Reports the process groups the (stopped) daemon recorded in its orphan
/// registry that are still running. `kill_on_drop` only reaches `fleetd`
/// itself; its children are group leaders that outlive it until they read the
/// EOF of their stdin, exactly as after a crash, so this is the daemon's own
/// crash-recovery sweep run by hand. Like that sweep it signals nothing: a
/// saved pid is not a child of this process. A child spawned within the
/// registry's 50 ms write window before a SIGKILL is not in the file.
fn sweep_leftovers(run_dir: &Path) {
    match OrphanRegistry::in_run_dir(run_dir) {
        Ok(registry) => {
            let report = registry.sweep();
            if !report.survivors.is_empty() {
                note(&format!(
                    "fleet bench: {} process group(s) the daemon left behind still run (not signalled)",
                    report.survivors.len()
                ));
            }
        }
        Err(error) => note(&format!(
            "fleet bench: could not sweep leftover children in {}: {error}",
            run_dir.display()
        )),
    }
}

/// Polls `status` until `done` holds or `limit` passes.
pub(super) async fn wait_status(
    daemon: &BenchDaemon,
    client: &Client,
    limit: Duration,
    what: &str,
    mut done: impl FnMut(&DaemonStatus) -> bool,
) -> Result<(DaemonStatus, Duration)> {
    let started = Instant::now();
    loop {
        let status = daemon.status(client).await?;
        if done(&status) {
            return Ok((status, started.elapsed()));
        }
        if started.elapsed() > limit {
            bail!("timed out after {limit:?} waiting for {what}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    #[cfg(unix)]
    use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
    #[cfg(windows)]
    use std::os::windows::process::CommandExt as _;

    use fleet_proc::OrphanRecord;
    #[cfg(unix)]
    use tokio::io::{AsyncBufReadExt as _, BufReader};

    use super::*;

    #[cfg(unix)]
    fn shell(script: &str) -> Child {
        shell_with_stdout(script, Stdio::null())
    }

    #[cfg(unix)]
    fn shell_with_stdout(script: &str, stdout: Stdio) -> Child {
        Command::new("/bin/sh")
            .args(["-c", script])
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn sh")
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_daemon_that_obeys_sigterm_is_stopped_without_a_kill() {
        let mut child = shell("exec sleep 30");
        let started = Instant::now();
        stop_blocking(&mut child, Duration::from_secs(10));
        assert!(started.elapsed() < Duration::from_secs(5));
        let status = child.try_wait().expect("wait").expect("it exited");
        assert_eq!(status.signal(), Some(15), "SIGTERM, not SIGKILL");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_daemon_that_ignores_sigterm_is_killed_after_the_grace() {
        // Deliberately slow setup models the scheduling delay seen on CI.
        let mut child = shell_with_stdout(
            "sleep 0.4; trap '' TERM; printf 'ready\\n'; while :; do sleep 0.05; done",
            Stdio::piped(),
        );
        let mut ready = BufReader::new(child.stdout.take().expect("readiness pipe"));
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), ready.read_line(&mut line))
            .await
            .expect("shell installs its SIGTERM trap")
            .expect("read trap readiness");
        assert_eq!(line, "ready\n");
        let started = Instant::now();
        stop_blocking(&mut child, Duration::from_millis(300));
        assert!(
            started.elapsed() >= Duration::from_millis(300),
            "waited the grace"
        );
        let status = child.try_wait().expect("wait").expect("it was killed");
        assert_eq!(status.signal(), Some(9), "SIGKILL after the grace");
    }

    #[tokio::test]
    async fn a_daemon_that_was_already_reaped_is_not_signalled() {
        #[cfg(unix)]
        let mut child = shell("exit 0");
        #[cfg(windows)]
        let mut child = Command::new(std::env::current_exe().expect("current exe"))
            .arg("--help")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .kill_on_drop(true)
            .spawn()
            .expect("spawn short-lived helper");
        child.wait().await.expect("reaped");
        assert_eq!(child.id(), None);
        let started = Instant::now();
        stop_blocking(&mut child, Duration::from_secs(10));
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn stop_blocking_terminates_a_running_child() {
        let findstr =
            fleet_core::win_fs::system_executable("findstr.exe").expect("resolve findstr.exe");
        let mut child = Command::new(findstr)
            .arg("$^")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .kill_on_drop(true)
            .spawn()
            .expect("spawn findstr");
        let started = Instant::now();
        stop_blocking(&mut child, Duration::from_secs(10));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(child.try_wait().expect("try_wait").is_some());
        assert_eq!(child.id(), None);
    }

    #[test]
    fn the_sweep_leaves_the_process_groups_the_registry_lists_alone() {
        let run_dir = tempfile::tempdir().expect("tempdir");
        // A child that outlives its "daemon": a group leader of its own.
        #[cfg(unix)]
        let mut orphan = std::process::Command::new("sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .expect("spawn sleep");
        #[cfg(windows)]
        let mut orphan = std::process::Command::new(
            fleet_core::win_fs::system_executable("findstr.exe").expect("resolve findstr.exe"),
        )
        .arg("$^")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .spawn()
        .expect("spawn findstr");
        let pid = orphan.id();
        let registry = OrphanRegistry::in_run_dir(run_dir.path()).expect("registry");
        registry.record(OrphanRecord::for_pid(pid, pid, "bench-test"));
        registry.flush_now();
        drop(registry);

        sweep_leftovers(run_dir.path());

        // A SIGKILL from the sweep would have landed long before this.
        std::thread::sleep(Duration::from_millis(500));
        assert!(
            orphan.try_wait().expect("try_wait").is_none(),
            "the sweep signals nothing"
        );
        // Stopped through the test's own handle to its own child.
        orphan.kill().expect("kill own child");
        orphan.wait().expect("wait");
    }

    #[cfg(windows)]
    fn sample_status_with_caller(kind: Option<fleet_protocol::CallerKind>) -> DaemonStatus {
        let mut status: DaemonStatus = serde_json::from_value(serde_json::json!({
            "daemon": {
                "pid": 4242,
                "started_at": 0,
                "version": "0.1.0",
                "protocol": { "min": 1, "max": 1 }
            },
            "epoch": 1,
            "uptime_ms": 10,
            "counters": {
                "projects": 0,
                "worktrees": 0,
                "sessions": 0,
                "sessions_live": 0,
                "sessions_peak_live": 0,
                "connections": 1,
                "subscriptions": 0,
                "child_processes": 0,
                "children_spawned": 0,
                "evictions": 0,
                "resumes": 0,
                "idle_parks": 0,
                "git_spawns": 0,
                "events_published": 0,
                "deltas_coalesced": 0,
                "subscriber_resets": 0,
                "item_upserts": 0,
                "item_writes": 0,
                "item_flush_deferrals": 0,
                "store_ops": 0,
                "store_batches": 0,
                "store_busy_us": 0,
                "store_queue_depth": 0
            }
        }))
        .expect("deserialize sample DaemonStatus");
        status.caller = kind.map(|kind| fleet_protocol::CallerView {
            kind,
            session: None,
        });
        status
    }

    #[cfg(windows)]
    #[test]
    fn windows_shutdown_preflight_requires_person_caller() {
        let person = sample_status_with_caller(Some(fleet_protocol::CallerKind::Person));
        ensure_windows_shutdown_authorized(&person).expect("person caller is authorized");

        let session = sample_status_with_caller(Some(fleet_protocol::CallerKind::Session));
        let err = ensure_windows_shutdown_authorized(&session)
            .expect_err("session caller must fail preflight");
        assert!(
            err.to_string().contains("FLEET_SESSION_CREDENTIAL"),
            "{err}"
        );

        let unverified = sample_status_with_caller(Some(fleet_protocol::CallerKind::Unverified));
        let err = ensure_windows_shutdown_authorized(&unverified)
            .expect_err("unverified caller must fail preflight");
        assert!(err.to_string().contains("person-level"), "{err}");

        let absent = sample_status_with_caller(None);
        ensure_windows_shutdown_authorized(&absent)
            .expect_err("missing caller must fail preflight");
    }

    #[cfg(windows)]
    struct FakeShutdownTarget {
        exit_delay: Duration,
        sync_delay: Duration,
        reaped: bool,
        unconfirmed: Option<String>,
    }

    #[cfg(windows)]
    impl FakeShutdownTarget {
        fn new(exit_delay: Duration) -> Self {
            Self {
                exit_delay,
                sync_delay: Duration::ZERO,
                reaped: false,
                unconfirmed: None,
            }
        }
    }

    #[cfg(windows)]
    impl ShutdownTarget for FakeShutdownTarget {
        async fn wait_exit(&mut self) -> std::io::Result<std::process::ExitStatus> {
            use std::os::windows::process::ExitStatusExt as _;

            if !self.sync_delay.is_zero() {
                std::thread::sleep(self.sync_delay);
            }
            if !self.exit_delay.is_zero() {
                tokio::time::sleep(self.exit_delay).await;
            }
            Ok(std::process::ExitStatus::from_raw(0))
        }

        fn reap_or_kill(&mut self) -> impl std::future::Future<Output = Option<String>> {
            self.reaped = true;
            std::future::ready(self.unconfirmed.clone())
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shutdown_binds_pid_and_enforces_separate_connect_and_single_rpc_deadline() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let shutdown_sent = AtomicBool::new(false);
        let mut target = FakeShutdownTarget::new(Duration::ZERO);
        let mismatch = shutdown_windows_daemon(
            4242,
            Duration::from_secs(1),
            Duration::from_secs(1),
            &mut target,
            || async { Ok(9999u32) },
            |pid| *pid,
            |_pid| async {
                shutdown_sent.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .expect_err("mismatched daemon pid must fail before Shutdown RPC");
        assert!(mismatch.to_string().contains("9999"), "{mismatch}");
        assert!(mismatch.to_string().contains("4242"), "{mismatch}");
        assert!(
            !shutdown_sent.load(Ordering::SeqCst),
            "Shutdown RPC must not run when pid does not match"
        );
        assert!(target.reaped, "target must be reaped on pid mismatch");

        let zero_err = ensure_expected_pid(4242, 0).expect_err("zero pid must fail");
        assert!(zero_err.to_string().contains("pid 0"), "{zero_err}");

        // Slow connect longer than shutdown_limit still succeeds under its own connect budget,
        // and the reported duration excludes connect setup.
        let mut slow_connect_target = FakeShutdownTarget::new(Duration::from_millis(15));
        let (took, status) = shutdown_windows_daemon(
            4242,
            Duration::from_millis(400),
            Duration::from_millis(120),
            &mut slow_connect_target,
            || async {
                tokio::time::sleep(Duration::from_millis(160)).await;
                Ok(4242u32)
            },
            |pid| *pid,
            |pid| async move {
                assert_eq!(pid, 4242);
                tokio::time::sleep(Duration::from_millis(15)).await;
                Ok(())
            },
        )
        .await
        .expect("connect budget must not steal from RPC + exit budget");
        assert!(status.success());
        assert!(
            took < Duration::from_millis(120),
            "reported shutdown time must exclude connect delay, got {took:?}"
        );
        assert!(!slow_connect_target.reaped);

        // Post-ack exit wait shares the single absolute deadline with RPC ack.
        let mut shared_deadline_target = FakeShutdownTarget::new(Duration::from_millis(100));
        let err = shutdown_windows_daemon(
            4242,
            Duration::from_millis(400),
            Duration::from_millis(120),
            &mut shared_deadline_target,
            || async { Ok(4242u32) },
            |pid| *pid,
            |_pid| async {
                tokio::time::sleep(Duration::from_millis(70)).await;
                Ok(())
            },
        )
        .await
        .expect_err("combined ack + exit exceeding single deadline must time out");
        assert!(err.to_string().contains("did not exit within"), "{err}");
        assert!(
            shared_deadline_target.reaped,
            "timed-out target must be killed and reaped"
        );

        assert!(SHUTDOWN_SECTION.contains("RPC shutdown"));
        assert!(!SHUTDOWN_SECTION.contains("SIGTERM"));
        assert!(LIVE_AT_SHUTDOWN_LABEL.contains("RPC shutdown"));
        assert!(!LIVE_AT_SHUTDOWN_LABEL.contains("SIGTERM"));
        assert_eq!(SHUTDOWN_TO_EXIT_LABEL, "RPC shutdown to exit");
        assert!(SHUTDOWN_TO_EXIT_PARKS_LABEL.starts_with("RPC shutdown to exit"));
        assert!(SHUTDOWN_TO_EXIT_FLUSH_LABEL.starts_with("RPC shutdown to exit"));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shutdown_rejects_completion_past_deadline_and_uses_single_timestamp() {
        let start = tokio::time::Instant::now();
        let limit = Duration::from_millis(100);
        let deadline = start + limit;
        let at_35ms = start + Duration::from_millis(35);
        assert_eq!(
            accept_shutdown_completion(start, deadline, at_35ms, limit).expect("within deadline"),
            Duration::from_millis(35)
        );
        assert_eq!(
            accept_shutdown_completion(start, deadline, deadline, limit).expect("at deadline"),
            limit
        );
        let past = deadline + Duration::from_nanos(1);
        let err = accept_shutdown_completion(start, deadline, past, limit)
            .expect_err("completion past deadline must be rejected");
        assert!(err.to_string().contains("did not exit within"), "{err}");

        // A synchronous wait_exit completing past deadline inside its first poll must still fail.
        let mut overrun_target = FakeShutdownTarget {
            exit_delay: Duration::ZERO,
            sync_delay: Duration::from_millis(60),
            reaped: false,
            unconfirmed: None,
        };
        let err = shutdown_windows_daemon(
            4242,
            Duration::from_secs(1),
            Duration::from_millis(20),
            &mut overrun_target,
            || async { Ok(4242u32) },
            |pid| *pid,
            |_pid| async { Ok(()) },
        )
        .await
        .expect_err("synchronous completion past deadline must be rejected");
        assert!(err.to_string().contains("did not exit within"), "{err}");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shutdown_bounds_termination_confirm_wait_and_reports_unconfirmed() {
        struct StuckTerminateTarget {
            killed: bool,
        }

        impl TerminateTarget for StuckTerminateTarget {
            fn try_reap(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
                Ok(None)
            }

            fn request_kill(&mut self) -> std::io::Result<()> {
                self.killed = true;
                Ok(())
            }

            async fn wait_after_kill(&mut self) -> std::io::Result<std::process::ExitStatus> {
                std::future::pending().await
            }
        }

        let mut stuck = StuckTerminateTarget { killed: false };
        let unconfirmed = tokio::time::timeout(
            Duration::from_millis(500),
            terminate_and_confirm(&mut stuck, Duration::from_millis(40)),
        )
        .await
        .expect("terminate_and_confirm must bound exit wait")
        .expect("unconfirmed exit must be reported");
        assert!(stuck.killed, "termination must be requested");
        assert!(
            unconfirmed.contains("not confirmed"),
            "unexpected detail: {unconfirmed}"
        );

        let mut target = FakeShutdownTarget {
            exit_delay: Duration::ZERO,
            sync_delay: Duration::ZERO,
            reaped: false,
            unconfirmed: Some(unconfirmed.clone()),
        };
        let err = shutdown_windows_daemon(
            4242,
            Duration::from_secs(1),
            Duration::from_secs(1),
            &mut target,
            || async { Err::<u32, _>(anyhow::anyhow!("connect refused")) },
            |p| *p,
            |_p| async { Ok(()) },
        )
        .await
        .expect_err("shutdown must fail and report unconfirmed exit");
        assert!(err.to_string().contains("connect refused"), "{err}");
        assert!(err.to_string().contains("not confirmed"), "{err}");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shutdown_returns_connect_error_and_reaps_exited_child() {
        use std::os::windows::io::AsHandle as _;

        let sort = fleet_core::win_fs::system_executable("sort.exe").expect("resolve sort.exe");
        let mut child = Command::new(sort)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .kill_on_drop(true)
            .spawn()
            .expect("spawn short-lived child");
        let pid = child.id().expect("child pid before reap");
        // Wait on the OS process handle with a deadline while leaving Tokio's Child unreaped.
        let proc_handle =
            fleet_core::win_ipc_acl::verify_process_same_user_access(pid, 0x0010_0000)
                .expect("open child process handle for exit wait");
        let exited = tokio::task::spawn_blocking(move || {
            fleet_core::win_ipc_acl::wait_process_handle_exit(
                proc_handle.as_handle(),
                Duration::from_secs(5),
            )
        })
        .await
        .expect("join process handle wait")
        .expect("wait on child process handle");
        assert!(exited, "short-lived child handle did not signal exit");
        assert_eq!(child.id(), Some(pid));

        let err = shutdown_windows_daemon(
            pid,
            Duration::from_secs(1),
            Duration::from_secs(1),
            &mut child,
            || async { Err::<u32, _>(anyhow::anyhow!("connect refused")) },
            |p| *p,
            |_p| async { Ok(()) },
        )
        .await
        .expect_err("connect error must not become a successful shutdown sample");
        assert!(err.to_string().contains("connect refused"), "{err}");
        assert_eq!(
            child.id(),
            None,
            "already-exited child must still be reaped on connect failure"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_bench_root_and_temp_parent_refuse_non_local_paths() {
        for unc in [
            PathBuf::from(r"\\127.0.0.1\nonexistent_fleet_share\bench"),
            PathBuf::from(r"\\?\UNC\127.0.0.1\nonexistent_fleet_share\bench"),
        ] {
            let root_err = prepare_bench_home(&DaemonOpts {
                dir: Some(unc.clone()),
                ..DaemonOpts::default()
            })
            .expect_err("non-local --dir must be refused");
            let root_io = root_err
                .chain()
                .find_map(|cause| cause.downcast_ref::<std::io::Error>())
                .expect("expected io::Error cause");
            assert_eq!(
                root_io.kind(),
                std::io::ErrorKind::PermissionDenied,
                "case {unc:?}: {root_err}"
            );

            let temp_err = create_windows_temp_bench_dir(&unc)
                .expect_err("non-local temp parent must be refused");
            let temp_io = temp_err
                .chain()
                .find_map(|cause| cause.downcast_ref::<std::io::Error>())
                .expect("expected io::Error cause");
            assert_eq!(
                temp_io.kind(),
                std::io::ErrorKind::PermissionDenied,
                "case {unc:?}: {temp_err}"
            );
        }

        // Default local temp parent succeeds and produces a private data root.
        let (tmp, home) =
            prepare_bench_home(&DaemonOpts::default()).expect("local temp parent succeeds");
        assert!(tmp.is_some());
        assert!(home.join("config.toml").is_file());
        fleet_daemon::config::Paths::new(&home)
            .create_private_dirs()
            .expect("fleetd accepts prepared temp bench root");
    }

    #[cfg(windows)]
    #[test]
    fn windows_bench_dir_prepares_private_root_before_writing_files() {
        let base = tempfile::tempdir().expect("tempdir");
        let shared_parent = base.path().join("shared_parent");
        std::fs::create_dir(&shared_parent).expect("create shared parent");
        let owner_sid =
            fleet_core::win_ipc_acl::current_user_sid_string().expect("current user sid");
        let icacls =
            fleet_core::win_fs::system_executable("icacls.exe").expect("resolve icacls.exe");
        let grant_owner = format!("*{owner_sid}:(OI)(CI)F");
        let out = std::process::Command::new(&icacls)
            .arg(&shared_parent)
            .args([
                "/inheritance:r",
                "/grant:r",
                &grant_owner,
                "*S-1-1-0:(OI)(CI)R",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            .expect("run icacls");
        assert!(
            out.status.success(),
            "icacls failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );

        // Control: writing files before securing the inherited foreign-read dir causes
        // fleetd's private data-root check to refuse it.
        let unsecured = shared_parent.join("unsecured");
        std::fs::create_dir(&unsecured).expect("create unsecured dir");
        std::fs::write(unsecured.join("config.toml"), "[claude]\nenabled = false\n")
            .expect("write unsecured config");
        let control_err = fleet_daemon::config::Paths::new(&unsecured)
            .create_private_dirs()
            .expect_err("unsecured non-empty dir with foreign read must be refused by fleetd");
        assert_eq!(control_err.kind(), std::io::ErrorKind::PermissionDenied);

        // Target: preparing the empty inherited dir first secures it before config.toml
        // and fleetd.stderr are created, so fleetd's private data-root setup succeeds.
        let bench_dir = shared_parent.join("bench_home");
        std::fs::create_dir(&bench_dir).expect("create empty bench dir");
        let opts = DaemonOpts {
            dir: Some(bench_dir.clone()),
            ..DaemonOpts::default()
        };
        let (tmp, home) = prepare_bench_home(&opts).expect("prepare bench home");
        assert!(tmp.is_none());
        assert_eq!(home, bench_dir);
        let stderr = create_daemon_stderr(&home).expect("create daemon stderr");
        drop(stderr);
        assert!(home.join("config.toml").is_file());
        assert!(home.join("fleetd.stderr").is_file());

        fleet_daemon::config::Paths::new(&home)
            .create_private_dirs()
            .expect("fleetd accepts prepared bench data root");
    }

    #[cfg(windows)]
    #[test]
    fn windows_bench_dir_rejects_junction_before_enumeration() {
        let base = tempfile::tempdir().expect("tempdir");
        let nonempty_target = base.path().join("nonempty_target");
        std::fs::create_dir(&nonempty_target).expect("create target dir");
        std::fs::write(nonempty_target.join("sentinel.txt"), b"keep").expect("write sentinel");

        let junction = base.path().join("bench_junction");
        let cmd = fleet_core::win_fs::system_executable("cmd.exe").expect("resolve cmd.exe");
        let out = std::process::Command::new(cmd)
            .args(["/d", "/c", "mklink", "/J"])
            .arg(&junction)
            .arg(&nonempty_target)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            .expect("create NTFS junction");
        assert!(
            out.status.success(),
            "mklink /J failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );

        let opts = DaemonOpts {
            dir: Some(junction.clone()),
            ..DaemonOpts::default()
        };
        let err = prepare_bench_home(&opts).expect_err("junction --dir must be rejected");
        let msg = err.to_string();
        assert!(
            !msg.contains("is not empty"),
            "junction must fail no-follow check before enumeration, got: {msg}"
        );
        let io_err = err
            .chain()
            .find_map(|cause| cause.downcast_ref::<std::io::Error>())
            .expect("expected io::Error cause");
        assert_eq!(io_err.kind(), std::io::ErrorKind::PermissionDenied);
        assert!(!nonempty_target.join("config.toml").exists());
        std::fs::remove_dir(&junction).expect("remove junction");

        // Regular non-empty directory still reports the --dir non-empty error.
        let nonempty_err = prepare_bench_home(&DaemonOpts {
            dir: Some(nonempty_target),
            ..DaemonOpts::default()
        })
        .expect_err("non-empty regular --dir must be rejected");
        assert!(
            nonempty_err.to_string().contains("is not empty"),
            "{nonempty_err}"
        );
    }
}
