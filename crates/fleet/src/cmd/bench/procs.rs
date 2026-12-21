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

#[cfg(windows)]
use anyhow::Context as _;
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

fn resolve_reapers(reaper: crate::cli::ReaperArg) -> Vec<(&'static str, ReaperKind)> {
    #[cfg(windows)]
    {
        let _ = reaper;
        vec![("windows job", ReaperKind::Auto)]
    }
    #[cfg(not(windows))]
    match reaper {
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
            } else {
                "tokio (pidfd)"
            },
            ReaperKind::Auto,
        )],
    }
}

#[cfg(windows)]
const KILL_TO_REAPED_LABEL: &str = "job kill to reaped";
#[cfg(not(windows))]
const KILL_TO_REAPED_LABEL: &str = "SIGTERM to reaped";

pub(super) async fn run(args: ProcsArgs) -> Result<Report> {
    let mut report = Report::new(
        "procs",
        json!({ "long": args.long, "churn": args.churn, "concurrency": args.concurrency }),
    );
    // Each long-lived child costs three descriptors here.
    let want = u64::try_from(args.long)? * 4 + 256;
    raise_nofile(want);
    for (name, kind) in resolve_reapers(args.reaper) {
        report.sections.extend(one(&args, name, kind).await?);
    }
    if cfg!(target_os = "macos") {
        report.note("kqueue = EVFILT_PROC reaper (default on macOS); tokio = SIGCHLD-driven, O(children) per exit");
    } else if cfg!(windows) {
        report.note("windows job = Windows Job Object reaper (single backend on Windows)");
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

#[cfg(windows)]
fn short_lived_program() -> Result<std::path::PathBuf> {
    fleet_core::win_fs::system_executable("sort.exe").context("resolve Windows short-lived helper")
}

#[cfg(windows)]
fn long_lived_program() -> Result<std::path::PathBuf> {
    fleet_core::win_fs::system_executable("findstr.exe")
        .context("resolve Windows long-lived helper")
}

#[cfg_attr(
    not(windows),
    allow(
        clippy::unnecessary_wraps,
        reason = "Windows resolves absolute helper paths fallibly"
    )
)]
fn short_lived_spec() -> Result<SpawnSpec> {
    #[cfg(windows)]
    {
        Ok(SpawnSpec::new(short_lived_program()?)
            .stdin(StdioMode::Null)
            .stdout(StdioMode::Null))
    }
    #[cfg(not(windows))]
    {
        Ok(SpawnSpec::new("true")
            .stdin(StdioMode::Null)
            .stdout(StdioMode::Null))
    }
}

#[cfg_attr(
    not(windows),
    allow(
        clippy::unnecessary_wraps,
        reason = "Windows resolves absolute helper paths fallibly"
    )
)]
fn long_lived_spec() -> Result<SpawnSpec> {
    #[cfg(windows)]
    {
        // `findstr.exe` blocks quietly reading piped stdin until stdin closes
        // or Job Object termination runs, without creating a console.
        Ok(SpawnSpec::new(long_lived_program()?).arg("$^"))
    }
    #[cfg(not(windows))]
    {
        Ok(SpawnSpec::new("sleep").arg("1000000"))
    }
}

fn kill_ladder() -> ShutdownLadder {
    #[cfg(windows)]
    {
        ShutdownLadder::default()
            .grace_stdin(Duration::ZERO)
            .grace_term(Duration::ZERO)
    }
    #[cfg(not(windows))]
    {
        ShutdownLadder::default().grace_stdin(Duration::ZERO)
    }
}

#[cfg(windows)]
fn hold_stdins_for_job_kill(children: &mut [Child]) -> Vec<Option<tokio::process::ChildStdin>> {
    children.iter_mut().map(Child::take_stdin).collect()
}

async fn churn(
    sup: &Supervisor,
    spec: &SpawnSpec,
    count: usize,
    concurrency: usize,
) -> (Duration, Vec<Duration>, f64) {
    let pid = std::process::id();
    let sampler = Sampler::start(pid, Duration::from_millis(250));
    let started = Instant::now();
    let lat: Vec<Duration> = futures::stream::iter(0..count)
        .map(|_| {
            let sup = sup.clone();
            let spec = spec.clone();
            async move {
                let t = Instant::now();
                let child = sup.spawn(spec).ok()?;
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
    let short_spec = short_lived_spec()?;
    let long_spec = long_lived_spec()?;
    let sup = Supervisor::with_config(SupervisorConfig {
        reaper: kind,
        ..SupervisorConfig::default()
    });
    let mut out = Vec::new();

    // 1. churn alone.
    let (wall, lat, cpu) = churn(&sup, &short_spec, args.churn, args.concurrency).await;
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
        match sup.spawn(long_spec.clone()) {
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
            sample::PER_CHILD_RESOURCES_LABEL,
            fds_after.saturating_sub(fds_before) as f64 / longs.len().max(1) as f64,
            sample::RESOURCES_UNIT,
        )
        .int("supervisor live count", sup.live_count() as u64, "");
    out.push(sec);

    // 3. churn with them alive.
    let (wall, lat, cpu) = churn(&sup, &short_spec, args.churn, args.concurrency).await;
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
    #[cfg(windows)]
    let held_stdins = hold_stdins_for_job_kill(&mut longs);
    let sampler = Sampler::start(std::process::id(), Duration::from_millis(250));
    let started = Instant::now();
    let longs = Arc::new(longs);
    let ladder = kill_ladder();
    let kill_lat: Vec<Duration> = futures::stream::iter(0..longs.len())
        .map(|i| {
            let longs = Arc::clone(&longs);
            async move {
                let t = Instant::now();
                longs[i].shutdown(ladder).await.ok()?;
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
        .latency(KILL_TO_REAPED_LABEL, &Summary::of_durations(&kill_lat))
        .num("cpu of this process", window.cpu_percent(), "% of one core")
        .num("wall", ms(wall), "ms")
        .int("supervisor live count after", sup.live_count() as u64, "");
    out.push(sec);
    drop(longs);
    #[cfg(windows)]
    drop(held_stdins);
    Ok(out)
}

#[cfg(all(test, windows))]
mod tests {
    use std::ffi::OsStr;
    use std::time::{Duration, Instant};

    use fleet_proc::{ReaperKind, ShutdownLadder, ShutdownStage, Supervisor, SupervisorConfig};

    use super::{
        KILL_TO_REAPED_LABEL, hold_stdins_for_job_kill, kill_ladder, long_lived_program,
        long_lived_spec, resolve_reapers, short_lived_program, short_lived_spec,
    };
    use crate::cli::ReaperArg;

    #[test]
    fn windows_reaper_selection_deduplicates_to_windows_job() {
        for arg in [ReaperArg::Both, ReaperArg::Auto, ReaperArg::Tokio] {
            assert_eq!(
                resolve_reapers(arg),
                vec![("windows job", ReaperKind::Auto)]
            );
            assert_eq!(arg.as_str(), "windows job");
        }
        assert_eq!(KILL_TO_REAPED_LABEL, "job kill to reaped");
    }

    #[test]
    fn windows_helper_specs_resolve_absolute_system_executables() {
        let sys_dir = fleet_core::win_fs::system_directory().expect("resolve system directory");
        let short_exe = short_lived_program().expect("resolve short-lived helper");
        let long_exe = long_lived_program().expect("resolve long-lived helper");

        assert!(short_exe.is_absolute());
        assert_eq!(short_exe.parent(), Some(sys_dir.as_path()));
        assert_eq!(short_exe.file_name(), Some(OsStr::new("sort.exe")));
        assert!(short_exe.is_file());
        assert_ne!(
            short_exe,
            std::env::current_exe().expect("current executable")
        );

        assert!(long_exe.is_absolute());
        assert_eq!(long_exe.parent(), Some(sys_dir.as_path()));
        assert_eq!(long_exe.file_name(), Some(OsStr::new("findstr.exe")));
        assert!(long_exe.is_file());
    }

    #[tokio::test]
    async fn windows_proc_specs_spawn_and_reap() {
        let sup = Supervisor::with_config(SupervisorConfig::default());
        let short = sup
            .spawn(short_lived_spec().expect("short-lived spec"))
            .expect("spawn short-lived");
        let short_status = short.wait().await.expect("reap short-lived");
        assert!(
            short_status.success(),
            "short-lived helper must exit 0, got {short_status}"
        );

        // Hold stdin open so the long-lived child stays alive through the grace period
        // and exits only when Job Object termination runs.
        let mut long_grace = vec![
            sup.spawn(long_lived_spec().expect("long-lived spec"))
                .expect("spawn long-lived"),
        ];
        assert_eq!(sup.live_count(), 1);
        let held_grace = hold_stdins_for_job_kill(&mut long_grace);
        let started = Instant::now();
        let outcome = long_grace[0]
            .shutdown(
                ShutdownLadder::default()
                    .grace_stdin(Duration::from_millis(150))
                    .grace_term(Duration::from_millis(150)),
            )
            .await
            .expect("shutdown long-lived with grace");
        assert!(
            started.elapsed() >= Duration::from_millis(100),
            "long-lived helper must stay alive past grace before Job Object termination"
        );
        assert_eq!(outcome.stage, ShutdownStage::Killed);
        drop(long_grace);
        drop(held_grace);
        assert_eq!(sup.live_count(), 0);

        // Zero-grace kill ladder triggers Job Object termination immediately.
        let mut long_kill = vec![
            sup.spawn(long_lived_spec().expect("long-lived spec"))
                .expect("spawn long-lived"),
        ];
        assert_eq!(sup.live_count(), 1);
        let held_kill = hold_stdins_for_job_kill(&mut long_kill);
        let outcome = long_kill[0]
            .shutdown(kill_ladder())
            .await
            .expect("shutdown long-lived via kill ladder");
        assert_eq!(outcome.stage, ShutdownStage::Killed);
        drop(long_kill);
        drop(held_kill);
        assert_eq!(sup.live_count(), 0);
    }
}
