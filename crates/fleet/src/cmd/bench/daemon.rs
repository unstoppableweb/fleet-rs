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

impl BenchDaemon {
    /// Writes the config, starts `fleetd` and waits until it answers.
    /// Returns the daemon and how long the start took (spawn to first ping).
    pub(super) async fn start(opts: DaemonOpts) -> Result<(Self, Duration)> {
        let (tmp, home) = if let Some(dir) = &opts.dir {
            // The bench writes `config.toml` and its run files here: never
            // into a directory that already holds something (a real
            // `$FLEET_HOME`, say).
            if std::fs::read_dir(dir).is_ok_and(|mut entries| entries.next().is_some()) {
                bail!(
                    "--dir {} is not empty; pass an empty or new directory",
                    dir.display()
                );
            }
            std::fs::create_dir_all(dir)?;
            (None, dir.clone())
        } else {
            #[allow(
                clippy::disallowed_methods,
                reason = "standalone fleet bench is not a test fixture"
            )]
            let tmp = tempfile::Builder::new().prefix("flb").tempdir()?;
            let home = tmp.path().to_owned();
            (Some(tmp), home)
        };
        std::fs::write(home.join("config.toml"), opts.config_toml())?;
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
        let stderr = std::fs::File::create(self.paths.home.join("fleetd.stderr"))
            .context("create the daemon's stderr file")?;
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
                return Ok(started.elapsed());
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
        let (started, outcome) = {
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
            let outcome = if let Ok(status) = waited {
                status.map_err(anyhow::Error::from)
            } else {
                let _ = child.kill().await;
                Err(anyhow::anyhow!(
                    "fleetd did not exit within {limit:?} of shutdown request"
                ))
            };
            (started, outcome)
        };
        #[cfg(windows)]
        let (started, outcome) = {
            let Some(child) = self.child.as_ref() else {
                bail!("the daemon is not running");
            };
            if child.id().is_none() {
                bail!("the daemon was already reaped");
            }
            let started = Instant::now();
            let shutdown_res = tokio::time::timeout(limit, async {
                let client = self
                    .client("fleet-bench-shutdown")
                    .await
                    .context("connect to fleetd for shutdown")?;
                client
                    .shutdown()
                    .await
                    .context("send shutdown request to fleetd")?;
                Ok::<(), anyhow::Error>(())
            })
            .await;
            let Some(child) = self.child.as_mut() else {
                bail!("the daemon is not running");
            };
            let outcome = match shutdown_res {
                Ok(Ok(())) => {
                    let rem = limit.saturating_sub(started.elapsed());
                    if let Ok(status) = tokio::time::timeout(rem, child.wait()).await {
                        status.map_err(anyhow::Error::from)
                    } else {
                        let _ = child.kill().await;
                        Err(anyhow::anyhow!(
                            "fleetd did not exit within {limit:?} of shutdown request"
                        ))
                    }
                }
                Ok(Err(err)) => {
                    if let Ok(Some(status)) = child.try_wait() {
                        Ok(status)
                    } else {
                        let _ = child.kill().await;
                        Err(err)
                    }
                }
                Err(_) => {
                    let _ = child.kill().await;
                    Err(anyhow::anyhow!(
                        "fleetd did not exit within {limit:?} of shutdown request"
                    ))
                }
            };
            (started, outcome)
        };
        let took = started.elapsed();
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
        let status = outcome?;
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
        let mut child = Command::new("findstr.exe")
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
        let mut orphan = std::process::Command::new("findstr.exe")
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
}
