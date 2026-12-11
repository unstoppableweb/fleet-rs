//! Process ownership for integration tests, including panic and timeout paths.
#![allow(dead_code, reason = "test binaries use different parts of this module")]

use std::io;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Command;
use std::process::{Child, ExitStatus};
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;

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
        if let Ok(Some(_)) = self.0.try_wait() {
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

#[cfg(unix)]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        // Retain the handle until wait returns; taking it before a timed wait
        // would lose ownership on panic. std::process::Child never reaps on drop.
        if let Ok(Some(_)) = self.0.try_wait() {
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
                Ok(Some(_)) => return,
                Err(_) => break,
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

#[cfg(not(unix))]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

/// Daemons started indirectly by CLI/MCP/client calls have their own process
/// group and their Child is owned by the client's reaper. Keep their home alive
/// until they are gone, including a startup that never wrote discovery.
pub(crate) struct HomeGuard {
    home: PathBuf,
    #[cfg(windows)]
    created_at: u64,
}

impl HomeGuard {
    pub(crate) fn new(home: &Path) -> Self {
        Self {
            home: home.to_owned(),
            #[cfg(windows)]
            created_at: fleet_core::win_fs::current_filetime(),
        }
    }
}

/// Only fleetd processes whose --home argument is this test's unique directory.
#[cfg(unix)]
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

#[cfg(unix)]
impl Drop for HomeGuard {
    fn drop(&mut self) {
        use rustix::process::{Signal, WaitOptions, kill_process, test_kill_process, waitpid};
        let pids = pids_for_home(&self.home);
        // A normal teardown lets fleetd reap its agents; a stuck daemon
        // still gets SIGKILL. No CLI subprocess can wedge this Drop.
        for &pid in &pids {
            let _ = kill_process(pid, Signal::TERM);
        }
        let kill_at = Instant::now() + Duration::from_secs(5);
        let deadline = kill_at + Duration::from_secs(25);
        for pid in pids {
            let mut killed = false;
            loop {
                // Usually the client's reaper owns this wait; if it does not,
                // reap here. ECHILD also covers a daemon reparented by the CLI.
                let _ = waitpid(Some(pid), WaitOptions::NOHANG);
                if test_kill_process(pid).is_err() {
                    break;
                }
                if !killed && Instant::now() >= kill_at {
                    // The original process can have exited and its PID been
                    // reused during the grace period. Never kill its successor.
                    if !pids_for_home(&self.home).contains(&pid) {
                        break;
                    }
                    let _ = kill_process(pid, Signal::KILL);
                    killed = true;
                }
                if Instant::now() >= deadline {
                    eprintln!("test daemon {pid} for {} did not exit", self.home.display());
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

#[cfg(windows)]
impl Drop for HomeGuard {
    fn drop(&mut self) {
        let mut pids = Vec::new();
        for name in ["daemon.json", "starting.json"] {
            let Ok(text) = std::fs::read_to_string(self.home.join("run").join(name)) else {
                continue;
            };
            let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
                continue;
            };
            pids.extend(v["pid"].as_u64().and_then(|n| u32::try_from(n).ok()));
            pids.extend(
                v["socket"]
                    .as_str()
                    .and_then(|s| fleet_core::win_fs::named_pipe_server_pid(Path::new(s))),
            );
        }
        pids.extend(fleet_core::win_fs::home_pipe_server_pid(&self.home));
        pids.sort_unstable();
        pids.dedup();
        for pid in pids {
            let _ = fleet_core::win_fs::terminate_matching_process_and_wait(
                pid,
                "fleetd.exe",
                self.created_at,
                Duration::from_secs(5),
            );
        }
    }
}
