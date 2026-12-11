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
            created_at: win_guard::current_filetime(),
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
pub(crate) use win_guard::process_is_alive;

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "test teardown verifies Windows process identity and same-user SID before terminating"
)]
mod win_guard {
    use std::ffi::{OsStr, OsString, c_void};
    use std::mem::{size_of, size_of_val};
    use std::os::windows::ffi::OsStringExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::path::{Path, PathBuf};
    use std::ptr::null_mut;

    type H = *mut c_void;
    type Ft = [u32; 2];

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> H;
        fn GetLastError() -> u32;
        fn GetProcessTimes(p: H, c: *mut Ft, e: *mut Ft, k: *mut Ft, u: *mut Ft) -> i32;
        fn GetSystemTimeAsFileTime(ft: *mut Ft);
        fn OpenProcess(a: u32, inh: i32, pid: u32) -> H;
        fn QueryFullProcessImageNameW(p: H, fl: u32, buf: *mut u16, sz: *mut u32) -> i32;
        fn TerminateProcess(p: H, code: u32) -> i32;
        fn WaitForSingleObject(h: H, ms: u32) -> u32;
    }
    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn OpenProcessToken(p: H, a: u32, o: *mut H) -> i32;
        fn GetTokenInformation(t: H, c: u32, b: H, l: u32, r: *mut u32) -> i32;
        fn EqualSid(a: H, b: H) -> i32;
    }

    const fn ft_u64([lo, hi]: Ft) -> u64 {
        ((hi as u64) << 32) | (lo as u64)
    }

    pub(crate) fn current_filetime() -> u64 {
        let mut ft: Ft = [0; 2];
        // SAFETY: `ft` is writable storage for `GetSystemTimeAsFileTime`.
        unsafe { GetSystemTimeAsFileTime(&raw mut ft) };
        ft_u64(ft)
    }

    pub(crate) fn process_is_alive(pid: u32) -> bool {
        if pid == 0 {
            return false;
        }
        // SAFETY: `OpenProcess` returns null or an owned handle; `WaitForSingleObject` checks exit.
        unsafe {
            let raw = OpenProcess(0x0010_1000, 0, pid);
            if raw.is_null() {
                return GetLastError() != 87;
            }
            let h = OwnedHandle::from_raw_handle(raw);
            WaitForSingleObject(h.as_raw_handle(), 0) != 0
        }
    }

    fn same_user_sid(proc_handle: H) -> bool {
        const W: usize = 128usize.div_ceil(size_of::<usize>());
        let user_buf = |p: H| -> Option<[usize; W]> {
            let (mut raw, mut buf, mut need) = (null_mut(), [0usize; W], 0u32);
            let cap = u32::try_from(size_of_val(&buf)).unwrap_or(0);
            // SAFETY: `p` is a valid process handle; `buf` holds `TOKEN_USER` + trailing SID.
            unsafe {
                if OpenProcessToken(p, 0x0008, &raw mut raw) == 0 {
                    return None;
                }
                let t = OwnedHandle::from_raw_handle(raw);
                let bp = buf.as_mut_ptr().cast();
                let ok = GetTokenInformation(t.as_raw_handle(), 1, bp, cap, &raw mut need);
                let valid = ok != 0
                    && usize::try_from(need).unwrap_or(0) >= size_of::<usize>()
                    && buf[0] != 0;
                valid.then_some(buf)
            }
        };
        // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle.
        let (Some(a), Some(b)) = (
            user_buf(unsafe { GetCurrentProcess() }),
            user_buf(proc_handle),
        ) else {
            return false;
        };
        // SAFETY: Both `buf[0]` pointers stay valid inside `a`/`b` across `EqualSid`.
        unsafe { EqualSid(a[0] as H, b[0] as H) != 0 }
    }

    fn is_fleetd_handle(h: H) -> bool {
        for cap in [512usize, 32_768] {
            let (mut buf, mut len) = (vec![0u16; cap], u32::try_from(cap).unwrap_or(u32::MAX));
            // SAFETY: `h` has `PROCESS_QUERY_LIMITED_INFORMATION`; `buf` holds `len` UTF-16 units.
            if unsafe { QueryFullProcessImageNameW(h, 0, buf.as_mut_ptr(), &raw mut len) } != 0 {
                let n = usize::try_from(len).unwrap_or(0).min(buf.len());
                let p = PathBuf::from(OsString::from_wide(&buf[..n]));
                return p
                    .file_name()
                    .and_then(OsStr::to_str)
                    .is_some_and(|s| s.eq_ignore_ascii_case("fleetd.exe"));
            }
            // SAFETY: Reads thread-local Win32 error from the failed call above.
            if unsafe { GetLastError() } != 122 {
                break;
            }
        }
        false
    }

    pub(crate) fn drop_home(home: &Path, created_at: u64) {
        use fleet_core::win_fs as wfs;
        let exp = wfs::home_pipe_path(home);
        let mut pids: Vec<u32> = wfs::home_pipe_server_pid(home).into_iter().collect();
        for name in ["daemon.json", "starting.json"] {
            if let Ok(text) = std::fs::read_to_string(home.join("run").join(name))
                && let Ok(v) = serde_json::from_str::<serde_json::Value>(&text)
                && exp.as_deref().is_some_and(|e| {
                    v["socket"]
                        .as_str()
                        .is_some_and(|s| wfs::path_eq_ci(Path::new(s), e))
                })
            {
                pids.extend(v["pid"].as_u64().and_then(|n| u32::try_from(n).ok()));
            }
        }
        pids.sort_unstable();
        pids.dedup();
        let min_ft = created_at.saturating_sub(1_000_000);
        for pid in pids {
            // SAFETY: Verifies image basename, creation time, and same-user SID on one pinned handle.
            unsafe {
                let raw = OpenProcess(0x0010_1001, 0, pid);
                if raw.is_null() {
                    continue;
                }
                let h = OwnedHandle::from_raw_handle(raw);
                let mut ft: [Ft; 4] = [[0; 2]; 4];
                let p = ft.as_mut_ptr();
                if is_fleetd_handle(h.as_raw_handle())
                    && GetProcessTimes(h.as_raw_handle(), p, p.add(1), p.add(2), p.add(3)) != 0
                    && ft_u64(ft[0]) >= min_ft
                    && same_user_sid(h.as_raw_handle())
                {
                    let _ = TerminateProcess(h.as_raw_handle(), 1);
                    let _ = WaitForSingleObject(h.as_raw_handle(), 5_000);
                }
            }
        }
    }
}

#[cfg(windows)]
impl Drop for HomeGuard {
    fn drop(&mut self) {
        win_guard::drop_home(&self.home, self.created_at);
    }
}
