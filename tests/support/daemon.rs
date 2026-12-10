//! Process ownership for integration tests, including panic and timeout paths.
#![allow(dead_code, reason = "test binaries use different parts of this module")]

use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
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

impl Drop for ChildGuard {
    fn drop(&mut self) {
        // Retain the handle until wait returns; taking it before a timed wait
        // would lose ownership on panic. std::process::Child never reaps on drop.
        if let Ok(Some(_)) = self.0.try_wait() {
            return;
        }
        // A failed drill can still have agents alive. Let fleetd reap them
        // before escalating, rather than orphaning them with an immediate kill.
        #[cfg(unix)]
        {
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
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Daemons started indirectly by CLI/MCP/client calls have their own process
/// group and their Child is owned by the client's reaper. Keep their home alive
/// until they are gone, including a startup that never wrote discovery.
pub(crate) struct HomeGuard(pub(crate) PathBuf);

impl HomeGuard {
    pub(crate) fn new(home: &Path) -> Self {
        Self(home.to_owned())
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
        let pids = pids_for_home(&self.0);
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
                    if !pids_for_home(&self.0).contains(&pid) {
                        break;
                    }
                    let _ = kill_process(pid, Signal::KILL);
                    killed = true;
                }
                if Instant::now() >= deadline {
                    eprintln!("test daemon {pid} for {} did not exit", self.0.display());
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
        use std::os::windows::process::CommandExt as _;
        use std::process::Stdio;

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let run_dir = self.0.join("run");
        let mut pids = Vec::new();
        for name in ["daemon.json", "starting.json"] {
            if let Ok(text) = std::fs::read_to_string(run_dir.join(name))
                && let Some(pos) = text.find("\"pid\"")
                && let Some(colon) = text[pos..].find(':')
            {
                let digits: String = text[pos + colon + 1..]
                    .trim_start()
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                if let Ok(pid) = digits.parse::<u32>()
                    && pid > 0
                    && !pids.contains(&pid)
                {
                    pids.push(pid);
                }
            }
        }
        for pid in pids {
            let _ = Command::new("taskkill")
                .args(["/PID", &pid.to_string(), "/F", "/T"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status();
        }
    }
}
