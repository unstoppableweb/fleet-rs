//! What it costs to create a project's bare mirror, before and after the
//! clone was trimmed (`docs/perf/worktrees.md`, "Adding a project").
//!
//! ```text
//! cargo test -p fleet-git --features perf --test mirror_cost --release -- --ignored --nocapture
//! FLEET_BENCH_REPO=/path/to/a/repository cargo test ... (your own repository)
//! ```
//!
//! `legacy_clone` is the previous implementation, step for step, so the two
//! run on the same machine, the same repository and the same git: seven git
//! processes (clone, `symbolic-ref`, two `config`s, `fetch --prune`,
//! `for-each-ref`, `update-ref`) against three.

#![expect(
    clippy::unwrap_used,
    clippy::print_stdout,
    reason = "a benchmark: a failed step should panic with its message, the numbers are the output"
)]

mod common;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::Result;
use common::{git, make_source, test_runner};
use fleet_git::runner::{GitCall, GitRunner, Priority};
use fleet_git::{GitError, mirror};

const RUNS: usize = 7;

/// The implementation this change replaced.
async fn legacy_clone(runner: &GitRunner, source: &str, mirror: &Path) -> Result<(), GitError> {
    let p = Priority::Interactive;
    let guard = runner.lock_repo(mirror).await;
    if let Some(parent) = mirror.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    guard
        .run(
            GitCall::new(["clone", "--bare", "--quiet", "--"])
                .arg(source)
                .arg(mirror)
                .priority(p),
        )
        .await?;
    runner
        .run(
            GitCall::new(["symbolic-ref", "--short", "HEAD"])
                .git_dir(mirror)
                .priority(p),
        )
        .await?;
    for (key, value) in [
        ("remote.origin.fetch", mirror::MIRROR_REFSPEC),
        ("core.logAllRefUpdates", "true"),
    ] {
        guard
            .run(
                GitCall::new(["config", key, value])
                    .git_dir(mirror)
                    .priority(p),
            )
            .await?;
    }
    guard
        .run(
            GitCall::new([
                "-c",
                "gc.auto=0",
                "-c",
                "maintenance.auto=false",
                "fetch",
                "--prune",
                "--quiet",
                "--no-write-fetch-head",
                "origin",
            ])
            .git_dir(mirror)
            .priority(p),
        )
        .await?;
    let heads = guard
        .run(
            GitCall::new(["for-each-ref", "--format=delete %(refname)", "refs/heads"])
                .git_dir(mirror)
                .priority(p),
        )
        .await?;
    if !heads.stdout.is_empty() {
        guard
            .run(
                GitCall::new(["update-ref", "--stdin"])
                    .git_dir(mirror)
                    .stdin(heads.stdout)
                    .priority(p),
            )
            .await?;
    }
    Ok(())
}

fn median(mut runs: Vec<Duration>) -> Duration {
    runs.sort();
    runs[runs.len() / 2]
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// A repository of loose objects, the way one that was never garbage
/// collected looks: `files` blobs, one commit.
fn synthetic_source(root: &Path, files: usize) -> Result<PathBuf> {
    let dir = root.join("synthetic");
    make_source(&dir, "main", files)?;
    // `make_source` commits once; add history so there are commits to walk.
    for i in 0..20 {
        std::fs::write(dir.join("README"), format!("revision {i}\n"))?;
        git(&dir, &["commit", "-q", "-am", &format!("revision {i}")])?;
    }
    Ok(dir)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark: run with --ignored --nocapture"]
async fn mirror_creation_before_and_after() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let source = match std::env::var_os("FLEET_BENCH_REPO") {
        Some(path) => PathBuf::from(path),
        None => synthetic_source(&root, 2_500)?,
    };
    let objects = git(&source, &["count-objects", "-v"])?;
    println!("source: {}\n{objects}\n", source.display());
    let source_text = source.to_str().unwrap();

    let mut floor = Vec::new();
    let mut legacy = Vec::new();
    let mut now = Vec::new();
    let (mut legacy_spawns, mut now_spawns) = (0, 0);
    for run in 0..RUNS {
        // The floor: what `git clone --bare` alone costs (the part no amount
        // of trimming can touch).
        let started = Instant::now();
        git(
            &root,
            &[
                "clone",
                "--bare",
                "--quiet",
                "--",
                source_text,
                &format!("floor-{run}.git"),
            ],
        )?;
        floor.push(started.elapsed());

        let runner = test_runner();
        let started = Instant::now();
        legacy_clone(
            &runner,
            source_text,
            &root.join(format!("legacy-{run}.git")),
        )
        .await?;
        legacy.push(started.elapsed());
        legacy_spawns = runner.stats().spawned_total;

        let runner = test_runner();
        let started = Instant::now();
        mirror::clone_mirror(&runner, source_text, &root.join(format!("now-{run}.git"))).await?;
        now.push(started.elapsed());
        now_spawns = runner.stats().spawned_total;
    }
    let (floor_median, legacy_median, now_median) = (
        median(floor.clone()),
        median(legacy.clone()),
        median(now.clone()),
    );
    let runs = |v: &[Duration]| v.iter().map(|d| ms(*d).round()).collect::<Vec<_>>();
    println!("{RUNS} runs each, milliseconds (interleaved, same machine and git):");
    println!(
        "  git clone --bare alone  median {:7.1}  runs {:?}",
        ms(floor_median),
        runs(&floor)
    );
    println!(
        "  before                  median {:7.1}  runs {:?}  git processes {legacy_spawns}",
        ms(legacy_median),
        runs(&legacy)
    );
    println!(
        "  after                   median {:7.1}  runs {:?}  git processes {now_spawns}",
        ms(now_median),
        runs(&now)
    );
    println!(
        "  spent beyond the clone  before {:7.1}   after {:7.1}",
        ms(legacy_median.saturating_sub(floor_median)),
        ms(now_median.saturating_sub(floor_median)),
    );
    // The same mirror either way, except that git 2.48+'s `fetch` (the old
    // path) also drops a `refs/remotes/origin/HEAD` symref, which nothing in
    // fleet reads (and the first scheduled fetch creates it anyway).
    let refs = |dir: &str| -> Result<String> {
        Ok(git(&root.join(dir), &["for-each-ref"])?
            .lines()
            .filter(|l| !l.ends_with("refs/remotes/origin/HEAD"))
            .collect::<Vec<_>>()
            .join("\n"))
    };
    assert_eq!(
        refs("legacy-0.git")?,
        refs("now-0.git")?,
        "the trimmed clone must leave the same refs"
    );
    Ok(())
}

/// A mirror from a local clone against a mirror from the URL.
///
/// The URL here is `file://`, so the "download" is git's pack transfer with
/// no network latency or bandwidth in it: the cheapest a clone from a URL can
/// ever be, and still the seed wins.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark: run with --ignored --nocapture"]
async fn seeded_mirror_against_a_url_clone() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let source = match std::env::var_os("FLEET_BENCH_REPO") {
        Some(path) => PathBuf::from(path),
        None => synthetic_source(&root, 2_500)?,
    };
    println!(
        "source: {}\n{}\n",
        source.display(),
        git(&source, &["count-objects", "-v"])?
    );
    let url = format!("file://{}", source.to_str().unwrap());
    // The user's own clone of that repository (its origin is the URL).
    let seed = root.join("seed");
    git(&root, &["clone", "-q", "--", &url, seed.to_str().unwrap()])?;

    let (mut from_url, mut seeded) = (Vec::new(), Vec::new());
    let (mut url_spawns, mut seed_spawns) = (0, 0);
    for run in 0..RUNS {
        let runner = test_runner();
        let started = Instant::now();
        mirror::clone_mirror(&runner, &url, &root.join(format!("url-{run}.git"))).await?;
        from_url.push(started.elapsed());
        url_spawns = runner.stats().spawned_total;

        let runner = test_runner();
        let started = Instant::now();
        fleet_git::seed::seed_mirror(&runner, &url, &seed, &root.join(format!("seed-{run}.git")))
            .await
            .unwrap();
        seeded.push(started.elapsed());
        seed_spawns = runner.stats().spawned_total;
    }
    let runs = |v: &[Duration]| v.iter().map(|d| ms(*d).round()).collect::<Vec<_>>();
    println!("{RUNS} runs each, milliseconds (interleaved, same machine and git):");
    println!(
        "  from the URL (file://)  median {:7.1}  runs {:?}  git processes {url_spawns}",
        ms(median(from_url.clone())),
        runs(&from_url)
    );
    println!(
        "  from the local clone    median {:7.1}  runs {:?}  git processes {seed_spawns}",
        ms(median(seeded.clone())),
        runs(&seeded)
    );
    Ok(())
}
