//! `GitRunner` behaviour, driven by a fake `git` script so timing and
//! ordering are deterministic.
#![cfg(unix)]

use crate::common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use common::{fake_git, test_runner_with};
use fleet_git::{GitCall, GitError, Priority};

const SIGNAL_WAIT: Duration = Duration::from_secs(120);

fn runner_with_script(dir: &Path, body: &str, budget: usize) -> Result<fleet_git::GitRunner> {
    let bin = fake_git(dir, body)?;
    Ok(test_runner_with(|c| {
        c.git_bin = bin;
        c.max_concurrency = budget;
        c.default_timeout = Duration::from_secs(180);
    }))
}

async fn wait_for_signal(what: &str, mut ready: impl FnMut() -> bool) -> Result<()> {
    tokio::time::timeout(SIGNAL_WAIT, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("timed out waiting for {what}"))?;
    Ok(())
}

struct ReleaseOnDrop(PathBuf);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "");
    }
}

#[tokio::test]
async fn budget_is_respected() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let runner = runner_with_script(tmp.path(), "sleep 0.1", 3)?;
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let r = runner.clone();
        tasks.push(tokio::spawn(async move {
            r.run(GitCall::new(["version"])).await
        }));
    }
    for t in tasks {
        t.await??;
    }
    let s = runner.stats();
    assert_eq!(s.spawned_total, 12);
    assert_eq!(s.in_flight, 0);
    assert_eq!(s.failed_total, 0);
    assert!(s.peak_in_flight <= 3, "peak {}", s.peak_in_flight);
    assert_eq!(s.peak_in_flight, 3, "budget should be saturated");
    assert!(s.wait(Priority::Background).count >= 12);
    assert!(s.wait(Priority::Background).max >= Duration::from_millis(100));
    Ok(())
}

#[tokio::test]
async fn interactive_jumps_ahead_of_earlier_background() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let log = tmp.path().join("log");
    // `hold` keeps its permit until the test has queued every waiter, so the
    // order does not depend on how fast this host spawns them.
    let release = tmp.path().join("release");
    let _release = ReleaseOnDrop(release.clone());
    let body = format!(
        r#"for a; do last=$a; done
echo "$last" >> {log}
if [ "$last" = hold ]; then while [ ! -e {release} ]; do sleep 0.01; done; fi"#,
        log = log.display(),
        release = release.display()
    );
    let runner = runner_with_script(tmp.path(), &body, 1)?;

    let hold = tokio::spawn({
        let r = runner.clone();
        async move {
            r.run(GitCall::new(["hold"]).priority(Priority::Background))
                .await
        }
    });
    let hold_started =
        wait_for_signal("the held call to start", || runner.stats().in_flight > 0).await;
    if let Err(err) = hold_started {
        std::fs::write(&release, "")?;
        let _ = hold.await;
        return Err(err);
    }
    let mut waiters = Vec::new();
    let mut queue_error = None;
    for (name, p) in [
        ("bg1", Priority::Background),
        ("bg2", Priority::Background),
        ("vis", Priority::Visible),
        ("int", Priority::Interactive),
    ] {
        let r = runner.clone();
        waiters.push(tokio::spawn(async move {
            r.run(GitCall::new([name]).priority(p)).await
        }));
        let want = waiters.len();
        if let Err(err) = wait_for_signal("the next waiter to queue", || {
            runner.stats().queued.iter().sum::<usize>() >= want
        })
        .await
        {
            queue_error = Some(err);
            break;
        }
    }
    std::fs::write(&release, "")?;
    let hold_result = hold.await;
    let mut waiter_results = Vec::with_capacity(waiters.len());
    for waiter in waiters {
        waiter_results.push(waiter.await);
    }
    if let Some(err) = queue_error {
        return Err(err);
    }
    hold_result??;
    for result in waiter_results {
        result??;
    }
    let order: Vec<_> = std::fs::read_to_string(&log)?
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(order, ["hold", "int", "vis", "bg1", "bg2"]);
    Ok(())
}

#[tokio::test]
async fn cancelled_waiter_does_not_leak_a_permit() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    // `a` keeps the only permit until the test has cancelled its waiters.
    let release = tmp.path().join("release");
    let _release = ReleaseOnDrop(release.clone());
    let body = format!(
        r#"for a; do last=$a; done
if [ "$last" = a ]; then while [ ! -e {release} ]; do sleep 0.01; done; fi"#,
        release = release.display()
    );
    let runner = runner_with_script(tmp.path(), &body, 1)?;
    let hold = tokio::spawn({
        let r = runner.clone();
        async move { r.run(GitCall::new(["a"])).await }
    });
    let hold_started =
        wait_for_signal("the held call to start", || runner.stats().in_flight > 0).await;
    if let Err(err) = hold_started {
        std::fs::write(&release, "")?;
        let _ = hold.await;
        return Err(err);
    }
    let mut cancelled = Vec::new();
    for _ in 0..5 {
        let r = runner.clone();
        cancelled.push(tokio::spawn(
            async move { r.run(GitCall::new(["b"])).await },
        ));
    }
    let all_queued = wait_for_signal("all five waiters to queue", || {
        runner.stats().queued.iter().sum::<usize>() >= 5
    })
    .await;
    for c in &cancelled {
        c.abort();
    }
    std::fs::write(&release, "")?;
    let hold_result = hold.await;
    for c in cancelled {
        let _ = c.await;
    }
    all_queued?;
    hold_result??;
    assert_eq!(runner.stats().queued, [0, 0, 0]);
    // A hang guard only: a leaked permit hangs, a loaded host only runs slowly.
    let again = tokio::time::timeout(SIGNAL_WAIT, runner.run(GitCall::new(["c"]))).await;
    assert!(again.is_ok(), "permit leaked");
    assert_eq!(runner.stats().in_flight, 0);
    Ok(())
}

#[tokio::test]
async fn timeout_kills_the_process_group() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let pidfile = tmp.path().join("pid");
    let body = format!("sleep 600 &\necho $! > {}\nwait", pidfile.display());
    let runner = runner_with_script(tmp.path(), &body, 2)?;
    // Generous enough that a loaded host still starts the helper before the
    // deadline (3 s was not enough under load). The test waits out this
    // deadline, so it is also what the test costs. The helper sleeps 600 s, so
    // it cannot exit on its own before the deadline or the check after it: only
    // the kill can end it.
    let timeout = Duration::from_secs(30);
    let err = tokio::time::timeout(
        SIGNAL_WAIT,
        runner.run(GitCall::new(["fetch"]).timeout(timeout)),
    )
    .await
    .map_err(|_| anyhow::anyhow!("GitRunner did not enforce its per-call timeout"))?
    .expect_err("must time out");
    assert!(err.is_timeout(), "{err}");
    let s = runner.stats();
    assert_eq!((s.timed_out_total, s.failed_total, s.in_flight), (1, 1, 0));

    let pid = std::fs::read_to_string(&pidfile)
        .map_err(|e| anyhow::anyhow!("the helper never started within {timeout:?}: {e}"))?
        .trim()
        .to_owned();
    // The kill is immediate; reaping the orphan is the OS's, so wait for the
    // process-exit signal with a generous hang guard.
    let alive = || {
        std::process::Command::new("kill")
            .args(["-0", &pid])
            .status()
            .is_ok_and(|status| status.success())
    };
    wait_for_signal("the timed-out grandchild to exit", || !alive()).await?;
    Ok(())
}

#[tokio::test]
async fn per_call_stdout_limit_keeps_the_normal_overflow_error() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let runner = runner_with_script(tmp.path(), "printf '0123456789'", 1)?;
    let result = tokio::time::timeout(
        // A hang guard only: generous so a loaded CI runner does not trip it.
        SIGNAL_WAIT,
        runner.run(GitCall::new(["list"]).stdout_limit(4)),
    )
    .await?;
    let err = result.expect_err("stdout over the per-call cap must fail");
    assert!(
        matches!(err, GitError::OutputTooLarge { limit: 4, .. }),
        "{err:?}"
    );
    assert_eq!(runner.stats().failed_total, 1);
    assert_eq!(runner.stats().in_flight, 0);
    Ok(())
}

#[tokio::test]
async fn nul_record_cap_kills_the_process_group_and_returns_complete_records() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let pidfile = tmp.path().join("pid");
    let body = format!(
        "sleep 600 &\necho $! > '{}'\nwhile :; do printf 'record-record-record\\0'; done",
        pidfile.display()
    );
    let runner = runner_with_script(tmp.path(), &body, 1)?;
    let output = tokio::time::timeout(
        // A hang guard only: generous so a loaded CI runner does not trip it.
        SIGNAL_WAIT,
        runner.run(GitCall::new(["list"]).stdout_nul_records(128)),
    )
    .await??;
    assert!(output.stdout_capped);
    assert!(output.stdout.len() <= 128);
    assert!(output.stdout.is_empty() || output.stdout.ends_with(&[0]));
    assert_eq!(runner.stats().failed_total, 0);
    assert_eq!(runner.stats().in_flight, 0);

    let pid = std::fs::read_to_string(&pidfile)?;
    let pid = pid.trim();
    let alive = || {
        std::process::Command::new("kill")
            .args(["-0", pid])
            .status()
            .is_ok_and(|status| status.success())
    };
    wait_for_signal("the capped helper to exit", || !alive()).await?;
    Ok(())
}

#[tokio::test]
async fn nul_record_cap_kills_descendants_after_git_exits_successfully() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let pidfile = tmp.path().join("pid");
    let body = format!(
        "sleep 600 &\necho $! > '{}'\ni=0\nwhile [ $i -lt 1000 ]; do printf 'record-record-record\\0'; i=$((i + 1)); done\nexit 0",
        pidfile.display()
    );
    let runner = runner_with_script(tmp.path(), &body, 1)?;
    let output = tokio::time::timeout(
        // A hang guard only: generous so a loaded CI runner does not trip it.
        SIGNAL_WAIT,
        runner.run(GitCall::new(["list"]).stdout_nul_records(128)),
    )
    .await??;
    assert!(output.stdout_capped);
    assert_eq!(output.code, 0);
    assert!(output.stdout.is_empty() || output.stdout.ends_with(&[0]));

    let pid = std::fs::read_to_string(&pidfile)?;
    let pid = pid.trim();
    let alive = || {
        std::process::Command::new("kill")
            .args(["-0", pid])
            .status()
            .is_ok_and(|status| status.success())
    };
    wait_for_signal("the descendant helper to exit", || !alive()).await?;
    assert_eq!(runner.stats().in_flight, 0);
    Ok(())
}

#[tokio::test]
async fn dropping_a_call_kills_the_process_group() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let pidfile = tmp.path().join("pid");
    let body = format!("sleep 600 &\necho $! > {}\nwait", pidfile.display());
    let runner = runner_with_script(tmp.path(), &body, 2)?;
    let call = tokio::spawn({
        let runner = runner.clone();
        async move { runner.run(GitCall::new(["clone"])).await }
    });
    // Wait for the helper to exist before dropping the call.
    let mut pid = String::new();
    let pid_ready = wait_for_signal("the helper process to start", || {
        pid = std::fs::read_to_string(&pidfile).unwrap_or_default();
        pid.trim().len() > 1 && pid.ends_with('\n')
    })
    .await;
    if let Err(err) = pid_ready {
        call.abort();
        let _ = call.await;
        return Err(err);
    }
    let pid = pid.trim().to_owned();
    assert!(!pid.is_empty(), "the helper never started");
    let alive = |pid: &str| {
        std::process::Command::new("kill")
            .args(["-0", pid])
            .status()
            .is_ok_and(|s| s.success())
    };
    assert!(alive(&pid));
    call.abort();
    let _ = call.await;
    wait_for_signal("the cancelled helper to exit", || !alive(&pid)).await?;
    assert_eq!(runner.stats().in_flight, 0);
    Ok(())
}

#[tokio::test]
async fn a_failed_look_for_ignored_files_shows_no_key() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let body = r#"cat >/dev/null; echo 'fatal: https://h/r?made-up-key' >&2
case "$*" in *"status "*) printf '# branch.oid x\0';; *) exit 128;; esac"#;
    let runner = runner_with_script(tmp.path(), body, 2)?;
    let looked = fleet_git::status::refuse_ignored_files(&runner, tmp.path(), &[]).await;
    let text = looked.expect_err("git failed").to_string();
    assert!(text.ends_with("fatal: https://h/r?***"), "{text}");
    let status = fleet_git::status::status_for_removal(&runner, tmp.path()).await;
    let text = status.expect_err("an unread file").to_string();
    assert!(text.ends_with("fatal: https://h/r?***"), "{text}");
    Ok(())
}

#[tokio::test]
async fn failure_is_typed_truncated_and_redacted() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let body = r#"i=0; while [ $i -lt 600 ]; do echo "padding padding padding" >&2; i=$((i+1)); done
echo "fatal: unable to access 'https://bob:hunter2@example.com/r.git?t=hunter2/'" >&2
exit 128"#;
    let runner = runner_with_script(tmp.path(), body, 2)?;
    let err = runner
        .run(GitCall::new([
            "fetch",
            "https://bob:hunter2@example.com/r.git?t=hunter2",
        ]))
        .await
        .expect_err("fails");
    let GitError::Failed { argv, code, stderr } = &err else {
        panic!("wrong variant: {err:?}");
    };
    assert_eq!(*code, Some(128));
    assert!(stderr.len() <= 4096, "{}", stderr.len());
    assert!(
        stderr.ends_with("https://***@example.com/r.git?***/'"),
        "{stderr}"
    );
    assert!(!err.to_string().contains("hunter2"));
    assert!(!argv.contains("hunter2"));
    assert_eq!(runner.stats().failed_total, 1);
    // `check(false)` surfaces the code instead.
    let out = runner.run(GitCall::new(["x"]).check(false)).await?;
    assert_eq!(out.code, 128);
    Ok(())
}

#[tokio::test]
async fn spawn_failure_is_typed() -> Result<()> {
    let runner = test_runner_with(|c| c.git_bin = "/nonexistent/git".into());
    let err = runner
        .run(GitCall::new(["status"]))
        .await
        .expect_err("no binary");
    assert!(matches!(err, GitError::Spawn { .. }), "{err:?}");
    assert_eq!(runner.stats().failed_total, 1);
    assert_eq!(runner.stats().spawned_total, 0);
    Ok(())
}

#[tokio::test]
async fn environment_and_global_flags() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let runner = runner_with_script(tmp.path(), r#"echo "ARGS $*"; env"#, 2)?;
    let read = runner
        .run(GitCall::new(["status"]).git_dir("/m.git"))
        .await?
        .stdout_lossy()
        .into_owned();
    assert!(read.contains("GIT_OPTIONAL_LOCKS=0"));
    assert!(read.contains("GIT_TERMINAL_PROMPT=0"));
    assert!(read.contains("LC_ALL=C"));
    assert!(read.contains("GIT_PAGER=cat"));
    assert!(read.contains("GIT_CONFIG_GLOBAL=/dev/null"));
    assert!(read.contains(
        "ARGS -c core.fsmonitor=false -c core.preloadIndex=false -c core.hooksPath=/dev/null --git-dir=/m.git status"
    ));
    let write = runner
        .run_mut(Path::new("/m.git"), GitCall::new(["config", "a", "b"]))
        .await?
        .stdout_lossy()
        .into_owned();
    assert!(
        !write.contains("GIT_OPTIONAL_LOCKS"),
        "mutating ops must be allowed optional locks"
    );
    assert!(write.contains("GIT_TERMINAL_PROMPT=0"));
    Ok(())
}

#[tokio::test]
async fn mutating_calls_serialise_per_repo_but_not_across_repos() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let runner = runner_with_script(tmp.path(), "sleep 0.1", 8)?;

    let mut same = Vec::new();
    for _ in 0..4 {
        let r = runner.clone();
        same.push(tokio::spawn(async move {
            r.run_mut(Path::new("/one.git"), GitCall::new(["gc"])).await
        }));
    }
    for t in same {
        t.await??;
    }
    assert_eq!(runner.stats().peak_in_flight, 1, "same repo must serialise");

    // Reads do not take the repo lock.
    let mut reads = Vec::new();
    for _ in 0..4 {
        let r = runner.clone();
        reads.push(tokio::spawn(async move {
            r.run(GitCall::new(["status"])).await
        }));
    }
    for t in reads {
        t.await??;
    }
    assert!(runner.stats().peak_in_flight >= 3, "reads should overlap");

    let before = runner.stats().peak_in_flight;
    // Different repos overlap: hold each child until the runner reports all
    // four in flight, then release them. A serialised repo lock cannot reach
    // that state before the generous hang guard.
    let dir = tmp.path().join("barrier");
    let gate = dir.join("gate");
    std::fs::create_dir_all(&gate)?;
    let release = gate.join("release");
    let _release = ReleaseOnDrop(release.clone());
    let body = format!(
        r"touch {gate}/$$
while [ ! -e {release} ]; do sleep 0.01; done",
        gate = gate.display(),
        release = release.display()
    );
    let barrier = runner_with_script(&dir, &body, 8)?;
    let mut diff = Vec::new();
    for i in 0..4 {
        let r = barrier.clone();
        diff.push(tokio::spawn(async move {
            r.run_mut(Path::new(&format!("/repo{i}.git")), GitCall::new(["gc"]))
                .await
        }));
    }
    let all_running = wait_for_signal("four repository mutations to overlap", || {
        barrier.stats().in_flight >= 4
    })
    .await;
    std::fs::write(&release, "")?;
    let mut results = Vec::with_capacity(diff.len());
    for task in diff {
        results.push(task.await);
    }
    all_running?;
    for result in results {
        result??;
    }
    assert_eq!(
        barrier.stats().peak_in_flight,
        4,
        "different repos should overlap"
    );
    assert!(runner.stats().peak_in_flight >= before);
    Ok(())
}
