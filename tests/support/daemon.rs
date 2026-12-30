//! Process ownership for integration tests, including panic and timeout paths.
#![allow(dead_code, reason = "test binaries use different parts of this module")]

use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_client::{Client, ConnectOptions};
use rustix::process::{WaitOptions, test_kill_process, waitpid};

/// The common `config.toml` of a test home. When a kill of the test program
/// skips the guards, the idle exit ends the daemon after 10 minutes without a
/// client, a live session or a scheduled send.
pub(crate) const TEST_CONFIG: &str =
    "[daemon]\nidle_exit_after = 600\n[agents.build]\nenabled = false\n";

/// A child that is killed and synchronously reaped even if the runtime unwinds.
pub(crate) struct ChildGuard(pub(crate) Child);

impl ChildGuard {
    pub(crate) async fn wait_with_timeout(&mut self, limit: Duration) -> io::Result<ExitStatus> {
        tokio::time::timeout(limit, async {
            loop {
                if let Some(status) = self.0.try_wait()? {
                    return Ok(status);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "child did not exit"))?
    }
}

impl std::ops::Deref for ChildGuard {
    type Target = Child;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ChildGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// A pipe-serving test child, reaped synchronously before its home is removed.
pub(crate) struct AsyncChildGuard(pub(crate) tokio::process::Child);

impl std::ops::Deref for AsyncChildGuard {
    type Target = tokio::process::Child;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for AsyncChildGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for AsyncChildGuard {
    fn drop(&mut self) {
        // On an error the child is not ours any more: send nothing.
        if !matches!(self.0.try_wait(), Ok(None)) {
            return;
        }
        let _ = self.0.start_kill();
        loop {
            match self.0.try_wait() {
                Ok(Some(_)) | Err(_) => return,
                Ok(None) => std::thread::sleep(Duration::from_millis(5)),
            }
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        // Retain the handle until wait returns; taking it before a timed wait
        // would lose ownership on panic. std::process::Child never reaps on drop.
        // On an error something else reaped the child: its number can be free.
        if !matches!(self.0.try_wait(), Ok(None)) {
            return;
        }
        // A failed drill can still have agents alive. Let fleetd reap them
        // before escalating, rather than orphaning them with an immediate kill.
        if let Some(pid) = i32::try_from(self.0.id())
            .ok()
            .and_then(rustix::process::Pid::from_raw)
        {
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match self.0.try_wait() {
                Ok(Some(_)) | Err(_) => return,
                Ok(None) => {}
            }
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Daemons started indirectly by CLI/MCP/client calls have their own process
/// group and their Child is owned by the client's reaper. Keep their home alive
/// until they are gone, including a startup that never wrote discovery.
/// The second field is the temporary directory; it stays if the daemon stays.
pub(crate) struct HomeGuard(pub(crate) PathBuf, Arc<dyn Send + Sync>);

impl HomeGuard {
    pub(crate) fn new(home: &Path, dir: Arc<dyn Send + Sync>) -> Self {
        Self(home.to_owned(), dir)
    }
}

/// Only fleetd processes whose --home argument is this test's unique directory.
pub(crate) fn pids_for_home(home: &Path) -> Vec<rustix::process::Pid> {
    let Ok(out) = Command::new("ps")
        .args(["-axww", "-o", "pid=,args="])
        .output()
    else {
        return Vec::new();
    };
    let arg = format!(" --home {}", home.display());
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            let (pid, args) = line.trim().split_once(char::is_whitespace)?;
            let args = args.trim();
            let (program, _) = args.split_once(" --home ")?;
            if Path::new(program).file_name()? != "fleetd" {
                return None;
            }
            let after = args.strip_prefix(&format!("{program}{arg}"))?;
            if !after.is_empty() && !after.starts_with(' ') {
                return None;
            }
            rustix::process::Pid::from_raw(pid.parse().ok()?)
        })
        .collect()
}

/// Asks the daemon of `home` to stop and waits for its end. Sends no signal and
/// starts no daemon. The error names the daemon and the folder that stay.
#[tokio::main(flavor = "current_thread")]
pub(crate) async fn stop_daemon(home: &Path, limit: Duration) -> Result<(), String> {
    let pids = pids_for_home(home);
    let deadline = tokio::time::Instant::now() + limit;
    let mut asked: Result<(), Box<dyn std::error::Error>> = Err("not sent".into());
    // Usually the client's reaper owns this wait; if it does not, reap here.
    // ECHILD also covers a daemon reparented by the CLI.
    while !pids.iter().all(|&pid| {
        let _ = waitpid(Some(pid), WaitOptions::NOHANG);
        test_kill_process(pid).is_err()
    }) {
        if tokio::time::Instant::now() >= deadline {
            // Nothing left here: a zombie, or a later process with that number.
            return pids_for_home(home).first().map_or(Ok(()), |pid| {
                let home = home.display();
                Err(format!(
                    "{pid:?} stays ({asked:?}); try: fleet --home {home} daemon stop"
                ))
            });
        }
        if asked.is_err() {
            let ask = tokio::time::timeout_at(deadline, Box::pin(ask_to_stop(home)));
            asked = ask.await.map_err(Into::into).flatten();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

/// Only the socket and token in `home`: another home's daemon fails the token proof.
async fn ask_to_stop(home: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let paths = fleet_client::Paths::new(home);
    let (token, options) = (std::fs::read(&paths.token)?, ConnectOptions::default());
    let stream = tokio::net::UnixStream::connect(&paths.socket).await?;
    let client = Client::handshake_over(stream, token.trim_ascii(), &options).await?;
    client.shutdown().await.map_err(Into::into)
}

impl Drop for HomeGuard {
    fn drop(&mut self) {
        // A thread of its own: `Drop` can run inside the runtime of the test.
        let stop = || stop_daemon(&self.0, Duration::from_secs(30));
        let stopped = std::thread::scope(|s| s.spawn(stop).join());
        if !matches!(stopped, Ok(Ok(()))) {
            // Keep the folder: without it nobody can ask the daemon later.
            std::mem::forget(self.1.clone());
            // Not `eprintln!`: the harness hides that when the test passes.
            let _ = writeln!(io::stderr(), "{}: {stopped:?}", self.0.display());
        }
    }
}
