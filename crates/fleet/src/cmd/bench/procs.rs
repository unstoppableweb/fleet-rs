//! `fleet bench procs`: supervision of many real children, in this process,
//! with each reaper. No daemon: this isolates `fleet-proc`.
//!
//! Phases per reaper (tokio, and kqueue on macOS):
//!
//! 1. **churn baseline**: short-lived `true` children (git-like) with no
//!    long-lived ones around;
//! 2. **spawn** `--long` long-lived `sleep` children (stdin/stdout/stderr
//!    piped, like an agent's);
//! 3. **churn with them alive**: the same churn again. The difference
//!    between 1 and 3 is the cost of having `--long` children supervised;
//! 4. **kill** them all and wait for every reap.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use fleet_proc::{
    Child, ReaperKind, ShutdownLadder, SpawnSpec, StdioMode, Supervisor, SupervisorConfig,
};
use futures::StreamExt as _;
use serde_json::json;

use super::report::{Report, Section};
use super::sample::{self, Sampler};
use super::sessions::ms;
use super::stats::{Summary, per_sec};
use crate::cli::ProcsArgs;
use crate::out::note;

pub(super) async fn run(args: ProcsArgs) -> Result<Report> {
    let mut report = Report::new(
        "procs",
        json!({ "long": args.long, "churn": args.churn, "concurrency": args.concurrency }),
    );
    // Each long-lived child costs three descriptors here.
    let want = u64::try_from(args.long)? * 4 + 256;
    raise_nofile(want);
    let kinds: Vec<(&str, ReaperKind)> = match args.reaper {
        crate::cli::ReaperArg::Both => {
            let mut v = vec![("tokio", ReaperKind::Tokio)];
            if cfg!(target_os = "macos") {
                v.push(("kqueue", ReaperKind::Auto));
            }
            v
        }
        crate::cli::ReaperArg::Tokio => vec![("tokio", ReaperKind::Tokio)],
        crate::cli::ReaperArg::Auto => vec![(
            if cfg!(target_os = "macos") {
                "kqueue"
            } else if cfg!(windows) {
                "windows job"
            } else {
                "tokio (pidfd)"
            },
            ReaperKind::Auto,
        )],
    };
    for (name, kind) in kinds {
        report.sections.extend(one(&args, name, kind).await?);
    }
    if cfg!(target_os = "macos") {
        report.note("kqueue = EVFILT_PROC reaper (default on macOS); tokio = SIGCHLD-driven, O(children) per exit");
    }
    Ok(report)
}

#[cfg(unix)]
fn raise_nofile(want: u64) {
    let mut lim = rustix::process::getrlimit(rustix::process::Resource::Nofile);
    let max = lim.maximum.unwrap_or(want);
    lim.current = Some(want.min(max).max(lim.current.unwrap_or(0)));
    let _ = rustix::process::setrlimit(rustix::process::Resource::Nofile, lim);
}

#[cfg(not(unix))]
const fn raise_nofile(_want: u64) {}

fn short_lived_spec() -> SpawnSpec {
    #[cfg(windows)]
    {
        let exe = std::env::current_exe().unwrap_or_else(|_| "fleet.exe".into());
        SpawnSpec::new(exe)
            .arg("--version")
            .stdin(StdioMode::Null)
            .stdout(StdioMode::Null)
    }
    #[cfg(not(windows))]
    {
        SpawnSpec::new("true")
            .stdin(StdioMode::Null)
            .stdout(StdioMode::Null)
    }
}

fn long_lived_spec() -> SpawnSpec {
    #[cfg(windows)]
    {
        // `findstr.exe` blocks quietly reading piped stdin and exits on EOF or
        // Job Object termination without spawning a console.
        SpawnSpec::new("findstr.exe").arg("$^")
    }
    #[cfg(not(windows))]
    {
        SpawnSpec::new("sleep").arg("1000000")
    }
}

async fn churn(
    sup: &Supervisor,
    count: usize,
    concurrency: usize,
) -> (Duration, Vec<Duration>, f64) {
    let pid = std::process::id();
    let sampler = Sampler::start(pid, Duration::from_millis(250));
    let started = Instant::now();
    let lat: Vec<Duration> = futures::stream::iter(0..count)
        .map(|_| {
            let sup = sup.clone();
            async move {
                let t = Instant::now();
                let child = sup.spawn(short_lived_spec()).ok()?;
                child.wait().await.ok()?;
                Some(t.elapsed())
            }
        })
        .buffer_unordered(concurrency.max(1))
        .filter_map(std::future::ready)
        .collect()
        .await;
    let wall = started.elapsed();
    let window = sampler.stop().await;
    (wall, lat, window.cpu_percent())
}

async fn one(args: &ProcsArgs, name: &str, kind: ReaperKind) -> Result<Vec<Section>> {
    note(&format!("reaper: {name}"));
    let sup = Supervisor::with_config(SupervisorConfig {
        reaper: kind,
        ..SupervisorConfig::default()
    });
    let mut out = Vec::new();

    // 1. churn alone.
    let (wall, lat, cpu) = churn(&sup, args.churn, args.concurrency).await;
    let mut sec = Section::new(format!(
        "[{name}] churn: short-lived children, none else alive"
    ));
    sec.int("children", lat.len() as u64, "")
        .num("rate", per_sec(lat.len() as u64, wall), "children/s")
        .latency("spawn to reaped", &Summary::of_durations(&lat))
        .num("cpu of this process", cpu, "% of one core");
    out.push(sec);
    let churn_alone = per_sec(lat.len() as u64, wall);
    let cpu_alone = cpu;

    // 2. long-lived children.
    let fds_before = sample::open_fds(std::process::id()).await.unwrap_or(0);
    let started = Instant::now();
    let mut longs: Vec<Child> = Vec::with_capacity(args.long);
    let mut spawn_lat = Vec::with_capacity(args.long);
    for _ in 0..args.long {
        let t = Instant::now();
        match sup.spawn(long_lived_spec()) {
            Ok(child) => {
                spawn_lat.push(t.elapsed());
                longs.push(child);
            }
            Err(error) => bail!("spawn failed after {} children: {error}", longs.len()),
        }
    }
    let spawn_wall = started.elapsed();
    let fds_after = sample::open_fds(std::process::id()).await.unwrap_or(0);
    let mut sec = Section::new(format!("[{name}] long-lived children"));
    sec.int("children", longs.len() as u64, "")
        .num(
            "spawn rate (sequential)",
            per_sec(longs.len() as u64, spawn_wall),
            "children/s",
        )
        .latency("spawn call", &Summary::of_durations(&spawn_lat))
        .num(
            "fds per child (stdin, stdout, stderr pipes + reaper)",
            fds_after.saturating_sub(fds_before) as f64 / longs.len().max(1) as f64,
            "fds",
        )
        .int("supervisor live count", sup.live_count() as u64, "");
    out.push(sec);

    // 3. churn with them alive.
    let (wall, lat, cpu) = churn(&sup, args.churn, args.concurrency).await;
    let rate = per_sec(lat.len() as u64, wall);
    let mut sec = Section::new(format!(
        "[{name}] churn: short-lived children with {} long-lived ones alive",
        longs.len()
    ));
    sec.int("children", lat.len() as u64, "")
        .num("rate", rate, "children/s")
        .latency("spawn to reaped", &Summary::of_durations(&lat))
        .num("cpu of this process", cpu, "% of one core")
        .num(
            "rate vs none alive",
            rate / churn_alone.max(f64::MIN_POSITIVE),
            "x",
        )
        .num("cpu vs none alive", cpu - cpu_alone, "percentage points");
    out.push(sec);

    // 4. kill them all.
    let sampler = Sampler::start(std::process::id(), Duration::from_millis(250));
    let started = Instant::now();
    let longs = Arc::new(longs);
    let kill_lat: Vec<Duration> = futures::stream::iter(0..longs.len())
        .map(|i| {
            let longs = Arc::clone(&longs);
            async move {
                let t = Instant::now();
                longs[i]
                    .shutdown(ShutdownLadder::default().grace_stdin(Duration::ZERO))
                    .await
                    .ok()?;
                Some(t.elapsed())
            }
        })
        .buffer_unordered(args.concurrency.max(1) * 4)
        .filter_map(std::future::ready)
        .collect()
        .await;
    let wall = started.elapsed();
    let window = sampler.stop().await;
    let mut sec = Section::new(format!("[{name}] kill"));
    sec.int("children stopped", kill_lat.len() as u64, "")
        .num(
            "kill+reap rate",
            per_sec(kill_lat.len() as u64, wall),
            "children/s",
        )
        .latency("SIGTERM to reaped", &Summary::of_durations(&kill_lat))
        .num("cpu of this process", window.cpu_percent(), "% of one core")
        .num("wall", ms(wall), "ms")
        .int("supervisor live count after", sup.live_count() as u64, "");
    out.push(sec);
    drop(longs);
    Ok(out)
}

#[cfg(all(test, windows))]
mod tests {
    use std::time::Duration;

    use fleet_proc::{ShutdownLadder, Supervisor, SupervisorConfig};

    use super::{long_lived_spec, short_lived_spec};

    #[tokio::test]
    async fn windows_proc_specs_spawn_and_reap() {
        let sup = Supervisor::with_config(SupervisorConfig::default());
        let short = sup.spawn(short_lived_spec()).expect("spawn short-lived");
        short.wait().await.expect("reap short-lived");

        let long = sup.spawn(long_lived_spec()).expect("spawn long-lived");
        assert_eq!(sup.live_count(), 1);
        long.shutdown(ShutdownLadder::default().grace_stdin(Duration::ZERO))
            .await
            .expect("shutdown long-lived");
        drop(long);
        assert_eq!(sup.live_count(), 0);
    }
}
