//! What an import costs on a big Canopy install, and how it grows with the
//! number of items. A benchmark, not a correctness test:
//!
//! `cargo test -p fleet-daemon --features perf --test import_cost --release -- --ignored --nocapture`
//!
//! The synthetic root has 300 MCP servers, 500 skills of 20 files each in 20
//! sources, and 60 projects that are real repositories with an `origin`. The
//! numbers it prints are the ones in `docs/perf/import.md`.

#![expect(
    clippy::unwrap_used,
    clippy::print_stdout,
    reason = "a benchmark: failures panic and the result is printed"
)]

use crate::test_tempdir as tempfile;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::import::{ImportOptions, ImportOutcome, ImportSourceKind};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;

const CANOPY: ImportSourceKind = ImportSourceKind::Canopy;
const SERVERS: usize = 300;
const SOURCES: usize = 20;
const SKILLS_PER_SOURCE: usize = 25;
const FILES_PER_SKILL: usize = 20;
const PROJECTS: usize = 60;

fn run(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn write(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// A Canopy data root with `SERVERS` servers, `SOURCES * SKILLS_PER_SOURCE`
/// skills and `PROJECTS` projects, under `home`.
fn build_root(home: &Path) -> PathBuf {
    let root = home.join(".canopy");
    let servers: Vec<String> = (0..SERVERS)
        .map(|i| {
            format!(r#"{{"id":"s{i}","name":"Server {i}","type":"command","configs":[],"updatedAt":"x"}}"#)
        })
        .collect();
    write(
        &root.join("mcp-servers/index.json"),
        &format!(r#"{{"version":1,"servers":[{}]}}"#, servers.join(",")),
    );
    for i in 0..SERVERS {
        write(
            &root.join(format!("mcp-servers/server-s{i}.json")),
            &format!(
                r#"{{"version":1,"server":{{"definition":{{"id":"s{i}","name":"Server {i}","type":"command","command":"npx","args":["-y","pkg{i}"]}},"configs":[{{"id":"default","name":"default","enabled":true,"envVars":{{"API_KEY":"x{i}"}}}}]}}}}"#
            ),
        );
    }
    for s in 0..SOURCES {
        let dir = root.join(format!("skills/github%3Aorg%3Arepo{s}"));
        write(
            &dir.join("source.json"),
            &format!(
                r#"{{"type":"github","sourceId":"github:org:repo{s}","url":"https://example.test/org/repo{s}"}}"#
            ),
        );
        for k in 0..SKILLS_PER_SOURCE {
            let skill = dir.join(format!("skill{k}"));
            write(
                &skill.join("SKILL.md"),
                &format!("---\nname: skill{k}\ndescription: Skill {k} of {s}\n---\nBody\n"),
            );
            for f in 1..FILES_PER_SKILL {
                write(&skill.join(format!("references/doc{f}.md")), "text\n");
            }
        }
    }
    let workspaces: Vec<String> = (0..PROJECTS)
        .map(|i| {
            format!(
                r##"{{"id":"w{i}","name":"Project {i}","type":"single-repo","color":"#808080","collapsed":false,"order":0}}"##
            )
        })
        .collect();
    write(
        &root.join("workspaces/index.json"),
        &format!(r#"{{"version":1,"workspaces":[{}]}}"#, workspaces.join(",")),
    );
    for i in 0..PROJECTS {
        let repo = home.join(format!("code/r{i}"));
        std::fs::create_dir_all(&repo).unwrap();
        run(&repo, &["init", "-q", "-b", "main"]);
        write(&repo.join("README"), "hi\n");
        run(&repo, &["add", "."]);
        run(&repo, &["commit", "-q", "-m", "init"]);
        run(
            &repo,
            &[
                "remote",
                "add",
                "origin",
                &format!("https://example.test/o/r{i}.git"),
            ],
        );
        write(
            &root.join(format!("workspaces/w{i}/workspace.json")),
            &format!(
                r#"{{"version":1,"type":"single-repo","repoPath":"{}","repos":[]}}"#,
                repo.display()
            ),
        );
    }
    root
}

/// `first (cold)` and the median of the rest.
fn describe(durations: &[Duration]) -> String {
    let mut rest = durations[1..].to_vec();
    rest.sort();
    format!(
        "{:?} first, {:?} median of the next {}",
        durations[0],
        rest[rest.len() / 2],
        rest.len()
    )
}

fn mean(durations: &[Duration]) -> Duration {
    durations.iter().sum::<Duration>() / u32::try_from(durations.len()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark: run with --ignored --nocapture (prefer --release)"]
async fn import_cost() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let home = base.join("home");
    let started = Instant::now();
    let root = build_root(&home);
    println!("built the synthetic root in {:?}", started.elapsed());

    let paths = Paths::new(base.join("fleet"));
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())));
    let kernel = fleet_daemon::test_support::open(
        paths,
        DaemonConfig::default(),
        drivers,
        Supervisor::default(),
    )
    .await
    .unwrap();

    // The reader alone: files only.
    let source = fleet_import::source_for(CANOPY).unwrap();
    let reads: Vec<Duration> = (0..6)
        .map(|_| {
            let t = Instant::now();
            let scan = source.scan(&root).unwrap();
            assert!(scan.items.len() > SERVERS + SOURCES * SKILLS_PER_SOURCE);
            t.elapsed()
        })
        .collect();
    println!(
        "reader scan ({} items): {}",
        SERVERS + SOURCES * SKILLS_PER_SOURCE + PROJECTS,
        describe(&reads)
    );

    // ScanImport: the reader, the fleet view, and the git probes of projects.
    let scans: Vec<Duration> = {
        let mut out = Vec::new();
        for _ in 0..6 {
            let t = Instant::now();
            let plan = kernel.imports.scan(CANOPY, &root).await.unwrap();
            assert_eq!(
                plan.items.len(),
                SERVERS + SOURCES * SKILLS_PER_SOURCE + PROJECTS
            );
            out.push(t.elapsed());
        }
        out
    };
    println!("ScanImport: {}", describe(&scans));

    // What one step of `apply_import_stepwise` costs without the import
    // itself: a dry run reads, judges and settles, and changes nothing.
    let ctx = RequestCtx::internal();
    let dry = ImportOptions {
        dry_run: true,
        ..ImportOptions::default()
    };
    let mut overhead = Vec::new();
    for i in 0..20 {
        let t = Instant::now();
        let report = kernel
            .imports
            .apply(
                &ctx,
                CANOPY,
                &root,
                vec![format!("mcp:s{i}/default").as_str().into()],
                dry,
            )
            .await
            .unwrap();
        assert_eq!(report.results[0].outcome, ImportOutcome::WouldImport);
        overhead.push(t.elapsed());
    }
    println!("one dry-run apply step: {}", describe(&overhead));

    // What `apply_import_stepwise` does: one request per MCP server.
    let steps_wanted: usize = std::env::var("FLEET_BENCH_STEPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(SERVERS);
    let started = Instant::now();
    let mut steps = Vec::new();
    for i in 0..steps_wanted {
        let t = Instant::now();
        let report = kernel
            .imports
            .apply(
                &ctx,
                CANOPY,
                &root,
                vec![format!("mcp:s{i}/default").as_str().into()],
                ImportOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
        steps.push(t.elapsed());
    }
    println!(
        "stepwise apply of {steps_wanted} servers: {:?} total, {:?} per step (first {:?}, median {:?}, last {:?})",
        started.elapsed(),
        mean(&steps),
        steps[0],
        {
            let mut sorted = steps.clone();
            sorted.sort();
            sorted[sorted.len() / 2]
        },
        steps[steps.len() - 1]
    );
}

use ::tempfile as test_tempdir;
