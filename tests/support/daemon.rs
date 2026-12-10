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
fn fallback_file_pids(home: &Path) -> Vec<u32> {
    let mut pids = Vec::new();
    let run_dir = home.join("run");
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
    pids
}

#[cfg(windows)]
pub(crate) fn pids_for_home(home: &Path) -> Vec<u32> {
    let mut pids = Vec::new();
    if let Some(pid) = fleet_core::win_fs::pipe_server_pid(&win_pipe_name_for_home(home)) {
        pids.push(pid);
    }
    for pid in fallback_file_pids(home) {
        if !pids.contains(&pid) && fleet_core::win_fs::process_is_alive(pid) {
            pids.push(pid);
        }
    }
    pids
}

#[cfg(windows)]
fn win_pipe_name_for_home(home: &Path) -> String {
    let sid = fleet_core::win_fs::current_user_sid_string().unwrap_or("unknown");
    let resolved = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    let text = resolved.to_string_lossy();
    let stripped = text.strip_prefix(r"\\?\UNC\").map_or_else(
        || text.strip_prefix(r"\\?\").unwrap_or(&text).to_owned(),
        |rest| format!(r"\\{rest}"),
    );
    let normalized = stripped.to_ascii_lowercase();
    let mut input = Vec::with_capacity(sid.len() + 1 + normalized.len());
    input.extend_from_slice(sid.as_bytes());
    input.push(0);
    input.extend_from_slice(normalized.as_bytes());
    let digest = sha256(&input);
    let prefix = u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    format!(r"\\.\pipe\fleetd-{prefix:016x}")
}

#[cfg(windows)]
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];
    let mut state: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    let (blocks, _) = msg.as_chunks::<64>();
    for chunk in blocks {
        let mut schedule = [0u32; 64];
        for i in 0..16 {
            schedule[i] = u32::from_be_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = schedule[i - 15].rotate_right(7)
                ^ schedule[i - 15].rotate_right(18)
                ^ (schedule[i - 15] >> 3);
            let s1 = schedule[i - 2].rotate_right(17)
                ^ schedule[i - 2].rotate_right(19)
                ^ (schedule[i - 2] >> 10);
            schedule[i] = schedule[i - 16]
                .wrapping_add(s0)
                .wrapping_add(schedule[i - 7])
                .wrapping_add(s1);
        }
        let [
            mut v0,
            mut v1,
            mut v2,
            mut v3,
            mut v4,
            mut v5,
            mut v6,
            mut v7,
        ] = state;
        for i in 0..64 {
            let s1 = v4.rotate_right(6) ^ v4.rotate_right(11) ^ v4.rotate_right(25);
            let ch = (v4 & v5) ^ ((!v4) & v6);
            let t1 = v7
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(schedule[i]);
            let s0 = v0.rotate_right(2) ^ v0.rotate_right(13) ^ v0.rotate_right(22);
            let maj = (v0 & v1) ^ (v0 & v2) ^ (v1 & v2);
            let t2 = s0.wrapping_add(maj);
            v7 = v6;
            v6 = v5;
            v5 = v4;
            v4 = v3.wrapping_add(t1);
            v3 = v2;
            v2 = v1;
            v1 = v0;
            v0 = t1.wrapping_add(t2);
        }
        for (dst, add) in state.iter_mut().zip([v0, v1, v2, v3, v4, v5, v6, v7]) {
            *dst = dst.wrapping_add(add);
        }
    }
    let mut out = [0u8; 32];
    let (out_words, _) = out.as_chunks_mut::<4>();
    for (dst, word) in out_words.iter_mut().zip(state) {
        *dst = word.to_be_bytes();
    }
    out
}

#[cfg(windows)]
impl Drop for HomeGuard {
    fn drop(&mut self) {
        let pipe_pid = fleet_core::win_fs::pipe_server_pid(&win_pipe_name_for_home(&self.home));
        if let Some(pid) = pipe_pid {
            let _ = fleet_core::win_fs::terminate_and_wait(pid, Duration::from_secs(10));
        }
        for pid in fallback_file_pids(&self.home) {
            if Some(pid) == pipe_pid {
                continue;
            }
            let _ = fleet_core::win_fs::terminate_matching_process_and_wait(
                pid,
                "fleetd.exe",
                self.created_at,
                Duration::from_secs(10),
            );
        }
    }
}
