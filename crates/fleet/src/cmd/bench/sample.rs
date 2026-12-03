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
    target_os = "linux",
    allow(
        clippy::unused_async,
        reason = "one signature for both platforms: only the `ps` path awaits"
    )
)]
pub(super) async fn sample(pid: u32) -> Option<ProcSample> {
    #[cfg(target_os = "linux")]
    {
        linux_sample(pid)
    }
    #[cfg(not(target_os = "linux"))]
    {
        ps_sample(pid).await
    }
}

#[cfg(not(target_os = "linux"))]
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
    target_os = "linux",
    allow(dead_code, reason = "Linux reads /proc instead of parsing ps output")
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

/// Open file descriptors of `pid` (`lsof` lines on macOS, `/proc/<pid>/fd`
/// entries on Linux). Slow with thousands of descriptors: call sparingly.
#[cfg_attr(
    target_os = "linux",
    allow(
        clippy::unused_async,
        reason = "one signature for both platforms: only the `lsof` path awaits"
    )
)]
pub(super) async fn open_fds(pid: u32) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let n = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count();
        Some(n as u64)
    }
    #[cfg(not(target_os = "linux"))]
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
}
