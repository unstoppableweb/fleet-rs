//! Sampling a process from outside: resident memory, CPU time, open files.
//!
//! macOS has no `/proc`, so this shells out to `ps` and `lsof` (both ship
//! with the OS); on Linux it reads `/proc`. Sampling from outside is the
//! point: the daemon's own counters cannot see its own RSS honestly.

use std::time::{Duration, Instant};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// One observation of a process.
#[derive(Debug, Clone, Copy)]
pub(super) struct ProcSample {
    pub(super) at: Instant,
    pub(super) rss_kib: u64,
    /// User plus system CPU seconds since the process started.
    pub(super) cpu_secs: f64,
}

/// Reads `pid`'s RSS and cumulative CPU time. `None` if it is gone.
#[cfg_attr(
    any(target_os = "linux", windows),
    allow(
        clippy::unused_async,
        reason = "one signature for all platforms: only the `ps` path awaits"
    )
)]
pub(super) async fn sample(pid: u32) -> Option<ProcSample> {
    #[cfg(target_os = "linux")]
    {
        linux_sample(pid)
    }
    #[cfg(windows)]
    {
        win_sample::sample(pid)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        ps_sample(pid).await
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
async fn ps_sample(pid: u32) -> Option<ProcSample> {
    let out = tokio::process::Command::new("ps")
        .args(["-o", "rss=,time=", "-p", &pid.to_string()])
        .output()
        .await
        .ok()?;
    let at = Instant::now();
    let text = String::from_utf8_lossy(&out.stdout);
    let mut fields = text.split_whitespace();
    let rss_kib = fields.next()?.parse().ok()?;
    let cpu_secs = parse_cpu_time(fields.next()?)?;
    Some(ProcSample {
        at,
        rss_kib,
        cpu_secs,
    })
}

/// `[[h:]m:]s[.cc]` as seconds (ps's `time` column).
#[cfg_attr(
    any(target_os = "linux", windows),
    allow(
        dead_code,
        reason = "Linux reads /proc and Windows queries Win32 directly"
    )
)]
pub(super) fn parse_cpu_time(text: &str) -> Option<f64> {
    let mut total = 0.0;
    for part in text.split(':') {
        total = total * 60.0 + part.parse::<f64>().ok()?;
    }
    Some(total)
}

#[cfg(target_os = "linux")]
fn linux_sample(pid: u32) -> Option<ProcSample> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = &stat[stat.rfind(')')? + 1..];
    let mut f = rest.split_ascii_whitespace();
    // After the comm field: state is index 0; utime/stime are fields 14/15
    // overall, i.e. indices 11 and 12 here.
    let utime: f64 = f.clone().nth(11)?.parse().ok()?;
    let stime: f64 = f.nth(12)?.parse().ok()?;
    let ticks = 100.0; // sysconf(_SC_CLK_TCK) is 100 on every Linux we run on
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
    let pages: u64 = statm.split_ascii_whitespace().nth(1)?.parse().ok()?;
    Some(ProcSample {
        at: Instant::now(),
        rss_kib: pages * 4,
        cpu_secs: (utime + stime) / ticks,
    })
}

#[cfg(windows)]
pub(super) const OPEN_RESOURCES_LABEL: &str = "open handles";
#[cfg(not(windows))]
pub(super) const OPEN_RESOURCES_LABEL: &str = "open fds";

#[cfg(windows)]
pub(super) const OPEN_RESOURCES_UNIT: &str = "handles";
#[cfg(not(windows))]
pub(super) const OPEN_RESOURCES_UNIT: &str = "";

#[cfg(windows)]
pub(super) const PER_CHILD_RESOURCES_LABEL: &str =
    "handles per child (stdin, stdout, stderr pipes + reaper)";
#[cfg(not(windows))]
pub(super) const PER_CHILD_RESOURCES_LABEL: &str =
    "fds per child (stdin, stdout, stderr pipes + reaper)";

#[cfg(windows)]
pub(super) const WHOLE_DAEMON_PER_CHILD_RESOURCES_LABEL: &str =
    "handles per child (whole daemon / children)";
#[cfg(not(windows))]
pub(super) const WHOLE_DAEMON_PER_CHILD_RESOURCES_LABEL: &str =
    "fds per child (whole daemon / children)";

#[cfg(windows)]
pub(super) const RESOURCES_UNIT: &str = "handles";
#[cfg(not(windows))]
pub(super) const RESOURCES_UNIT: &str = "fds";

/// Open file descriptors of `pid` (`lsof` lines on macOS, `/proc/<pid>/fd`
/// entries on Linux, process handle count on Windows). Slow with thousands of
/// descriptors on Unix: call sparingly.
#[cfg_attr(
    any(target_os = "linux", windows),
    allow(
        clippy::unused_async,
        reason = "one signature for all platforms: only the `lsof` path awaits"
    )
)]
pub(super) async fn open_fds(pid: u32) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let n = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count();
        Some(n as u64)
    }
    #[cfg(windows)]
    {
        win_sample::handle_count(pid)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let out = tokio::process::Command::new("lsof")
            .args(["-nP", "-p", &pid.to_string()])
            .output()
            .await
            .ok()?;
        // lsof also lists cwd, txt and mapped libraries, which are not
        // descriptors: keep only the rows with a numeric FD column.
        let text = String::from_utf8_lossy(&out.stdout);
        let fds = text
            .lines()
            .skip(1)
            .filter(|l| {
                l.split_whitespace()
                    .nth(3)
                    .is_some_and(|fd| fd.trim_end_matches(['r', 'w', 'u']).parse::<u32>().is_ok())
            })
            .count();
        Some(fds as u64)
    }
}

#[cfg(windows)]
mod win_sample {
    #![expect(
        unsafe_code,
        reason = "isolated Win32 kernel32 FFI for process RSS, CPU time, and handle count"
    )]

    use std::ffi::c_void;
    use std::mem::size_of;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::time::Instant;

    use super::ProcSample;

    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct FileTime {
        low_date_time: u32,
        high_date_time: u32,
    }

    #[repr(C)]
    #[derive(Default)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn OpenProcess(desired_access: u32, inherit_handle: i32, process_id: u32) -> *mut c_void;
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
        fn GetProcessTimes(
            process: *mut c_void,
            creation_time: *mut FileTime,
            exit_time: *mut FileTime,
            kernel_time: *mut FileTime,
            user_time: *mut FileTime,
        ) -> i32;
        fn GetProcessHandleCount(process: *mut c_void, handle_count: *mut u32) -> i32;
    }

    fn open_query_limited(pid: u32) -> Option<OwnedHandle> {
        if pid == 0 {
            return None;
        }
        // SAFETY: `OpenProcess` takes integer arguments and returns null or an
        // owned process handle with `PROCESS_QUERY_LIMITED_INFORMATION`.
        let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if raw.is_null() {
            return None;
        }
        // SAFETY: `OpenProcess` succeeded and returned an owned kernel handle.
        Some(unsafe { OwnedHandle::from_raw_handle(raw) })
    }

    const fn filetime_to_u64(ft: FileTime) -> u64 {
        ((ft.high_date_time as u64) << 32) | (ft.low_date_time as u64)
    }

    pub(super) fn sample(pid: u32) -> Option<ProcSample> {
        let handle = open_query_limited(pid)?;
        let cb = u32::try_from(size_of::<ProcessMemoryCounters>()).ok()?;
        let mut counters = ProcessMemoryCounters {
            cb,
            ..ProcessMemoryCounters::default()
        };
        // SAFETY: `handle` has `PROCESS_QUERY_LIMITED_INFORMATION` and
        // `counters` is valid writable storage of size `cb`.
        let mem_ok =
            unsafe { K32GetProcessMemoryInfo(handle.as_raw_handle(), &raw mut counters, cb) };
        if mem_ok == 0 {
            return None;
        }

        let mut creation = FileTime::default();
        let mut exit = FileTime::default();
        let mut kernel = FileTime::default();
        let mut user = FileTime::default();
        // SAFETY: `handle` has `PROCESS_QUERY_LIMITED_INFORMATION` and all four
        // output pointers reference valid writable `FileTime` values.
        let times_ok = unsafe {
            GetProcessTimes(
                handle.as_raw_handle(),
                &raw mut creation,
                &raw mut exit,
                &raw mut kernel,
                &raw mut user,
            )
        };
        if times_ok == 0 {
            return None;
        }
        let at = Instant::now();
        let rss_kib = u64::try_from(counters.working_set_size).ok()? / 1024;
        let cpu_100ns = filetime_to_u64(kernel).saturating_add(filetime_to_u64(user));
        let cpu_secs = (cpu_100ns as f64) / 10_000_000.0;
        Some(ProcSample {
            at,
            rss_kib,
            cpu_secs,
        })
    }

    pub(super) fn handle_count(pid: u32) -> Option<u64> {
        let handle = open_query_limited(pid)?;
        let mut count: u32 = 0;
        // SAFETY: `handle` has `PROCESS_QUERY_LIMITED_INFORMATION` and `count`
        // is valid writable storage.
        let ok = unsafe { GetProcessHandleCount(handle.as_raw_handle(), &raw mut count) };
        (ok != 0).then_some(u64::from(count))
    }
}

/// What a sampling window saw.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Window {
    pub(super) samples: usize,
    pub(super) wall: Duration,
    pub(super) rss_start_kib: u64,
    pub(super) rss_end_kib: u64,
    pub(super) rss_peak_kib: u64,
    /// CPU seconds used over the window.
    pub(super) cpu_secs: f64,
}

impl Window {
    /// CPU use as a percentage of one core over the window.
    pub(super) fn cpu_percent(&self) -> f64 {
        let wall = self.wall.as_secs_f64();
        if wall <= 0.0 {
            0.0
        } else {
            100.0 * self.cpu_secs / wall
        }
    }

    #[allow(clippy::cast_precision_loss, reason = "KiB counts far below 2^52")]
    pub(super) fn rss_peak_mib(&self) -> f64 {
        self.rss_peak_kib as f64 / 1024.0
    }

    #[allow(clippy::cast_precision_loss, reason = "KiB counts far below 2^52")]
    pub(super) fn rss_end_mib(&self) -> f64 {
        self.rss_end_kib as f64 / 1024.0
    }
}

/// Samples a process in the background until [`Sampler::stop`].
#[derive(Debug)]
pub(super) struct Sampler {
    stop: CancellationToken,
    task: JoinHandle<Window>,
}

impl Sampler {
    pub(super) fn start(pid: u32, period: Duration) -> Self {
        let stop = CancellationToken::new();
        let token = stop.clone();
        let task = tokio::spawn(async move {
            let mut window = Window::default();
            let mut first: Option<ProcSample> = None;
            let mut last: Option<ProcSample> = None;
            loop {
                if let Some(s) = sample(pid).await {
                    window.samples += 1;
                    window.rss_peak_kib = window.rss_peak_kib.max(s.rss_kib);
                    first.get_or_insert(s);
                    last = Some(s);
                }
                tokio::select! {
                    () = token.cancelled() => break,
                    () = tokio::time::sleep(period) => {}
                }
            }
            // One final reading so short windows still have two ends.
            if let Some(s) = sample(pid).await {
                window.samples += 1;
                window.rss_peak_kib = window.rss_peak_kib.max(s.rss_kib);
                first.get_or_insert(s);
                last = Some(s);
            }
            if let (Some(a), Some(b)) = (first, last) {
                window.wall = b.at.saturating_duration_since(a.at);
                window.rss_start_kib = a.rss_kib;
                window.rss_end_kib = b.rss_kib;
                window.cpu_secs = (b.cpu_secs - a.cpu_secs).max(0.0);
            }
            window
        });
        Self { stop, task }
    }

    pub(super) async fn stop(self) -> Window {
        self.stop.cancel();
        self.task.await.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::parse_cpu_time;

    #[test]
    fn ps_cpu_times_parse() {
        assert_eq!(parse_cpu_time("0:00.50"), Some(0.5));
        assert_eq!(parse_cpu_time("1:30.25"), Some(90.25));
        assert_eq!(parse_cpu_time("2:01:00.00"), Some(7260.0));
        assert_eq!(parse_cpu_time("junk"), None);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_sample_and_handle_count_read_current_process() {
        let pid = std::process::id();
        let s = super::sample(pid).await.expect("sample current process");
        assert!(s.rss_kib > 0, "expected positive RSS KiB");
        assert!(s.cpu_secs >= 0.0, "expected non-negative CPU seconds");
        let handles = super::open_fds(pid)
            .await
            .expect("query current process handle count");
        assert!(handles > 0, "expected positive handle count");

        let sampler = super::Sampler::start(pid, std::time::Duration::from_millis(10));
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        let summary = sampler.stop().await;
        assert!(summary.samples >= 2, "expected multiple process samples");
        assert!(summary.rss_peak_kib > 0, "expected positive peak RSS KiB");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_sample_and_handle_count_return_none_for_invalid_pid() {
        assert!(super::sample(0).await.is_none());
        assert!(super::open_fds(0).await.is_none());
        assert!(super::sample(u32::MAX).await.is_none());
        assert!(super::open_fds(u32::MAX).await.is_none());
    }
}
