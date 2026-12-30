//! Behavioural tests (Unix). They spawn real `sh`/`sleep` processes.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "test helpers outside #[test] bodies"
)]

use std::sync::mpsc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::oneshot;

use crate::{
    EnvPolicy, ExitKind, OrphanRegistry, Priority, ProcError, ReaperKind, ShutdownLadder,
    ShutdownStage, SpawnSpec, StdioMode, Supervisor, SupervisorConfig, sys,
};

fn sh(script: &str) -> SpawnSpec {
    SpawnSpec::new("/bin/sh").arg("-c").arg(script)
}

fn quick_ladder() -> ShutdownLadder {
    ShutdownLadder::default()
        .grace_stdin(Duration::from_millis(300))
        .grace_term(Duration::from_millis(400))
        .grace_kill(Duration::from_secs(5))
}

/// Poll until `pred` holds, or panic after `limit`.
async fn eventually(limit: Duration, what: &str, mut pred: impl FnMut() -> bool) {
    let start = Instant::now();
    while !pred() {
        assert!(start.elapsed() < limit, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Spawn a group with two `sleep` grandchildren; returns the child and their pids.
async fn spawn_with_grandchildren(sup: &Supervisor) -> (crate::Child, Vec<u32>) {
    let mut child = sup
        .spawn(sh("sleep 30 & echo $!; sleep 30 & echo $!; wait"))
        .expect("spawn");
    let mut lines = BufReader::new(child.take_stdout().expect("stdout")).lines();
    let mut pids = Vec::new();
    for _ in 0..2 {
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .expect("timeout")
            .expect("io")
            .expect("line");
        pids.push(line.trim().parse().expect("pid"));
    }
    (child, pids)
}

#[tokio::test]
async fn stdout_stderr_and_exit() {
    let sup = Supervisor::new();
    let mut child = sup.spawn(sh("echo hi; echo err >&2")).unwrap();
    let mut out = String::new();
    child
        .take_stdout()
        .unwrap()
        .read_to_string(&mut out)
        .await
        .unwrap();
    assert_eq!(out, "hi\n");

    let status = child.wait().await.unwrap();
    assert!(status.success());
    assert_eq!(child.try_exit_kind(), Some(ExitKind::Success));
    assert!(child.stderr_tail().contains("err"));
    assert_eq!(sup.live_count(), 0, "wait() returning implies deregistered");
    assert_eq!(sup.spawned_total(), 1);
    assert_eq!(child.pgid(), child.pid());
}

#[tokio::test]
async fn exit_code_and_signal_are_classified() {
    let sup = Supervisor::new();
    let c = sup.spawn(sh("exit 7")).unwrap();
    assert_eq!(ExitKind::from(c.wait().await.unwrap()), ExitKind::Code(7));
    let c = sup.spawn(sh("kill -9 $$")).unwrap();
    assert_eq!(ExitKind::from(c.wait().await.unwrap()), ExitKind::Signal(9));
}

#[tokio::test]
async fn spawn_failure_names_the_program() {
    let sup = Supervisor::new();
    let err = sup
        .spawn(SpawnSpec::new("/definitely/not/here"))
        .unwrap_err();
    assert!(
        matches!(err, ProcError::Spawn { ref program, .. } if program == "/definitely/not/here")
    );
    assert_eq!(sup.live_count(), 0);
    assert_eq!(sup.spawned_total(), 0);
}

#[tokio::test]
async fn env_policy_and_cwd_are_applied() {
    let sup = Supervisor::new();
    let dir = tempfile::tempdir().unwrap();
    let spec = sh("echo \"$FOO-${BAR-unset}-$(pwd -P)\"")
        .env(EnvPolicy::clean().set("FOO", "x"))
        .cwd(dir.path());
    let mut child = sup.spawn(spec).unwrap();
    let mut out = String::new();
    child
        .take_stdout()
        .unwrap()
        .read_to_string(&mut out)
        .await
        .unwrap();
    child.wait().await.unwrap();
    let want = std::fs::canonicalize(dir.path()).unwrap();
    assert_eq!(out.trim(), format!("x-unset-{}", want.display()));
}

#[tokio::test]
async fn background_priority_lowers_nice() {
    let sup = Supervisor::new();
    let child = sup
        .spawn(
            SpawnSpec::new("sleep")
                .arg("5")
                .priority(Priority::Background)
                .stdin(StdioMode::Null)
                .stdout(StdioMode::Null),
        )
        .unwrap();
    let pid = rustix::process::Pid::from_raw(i32::try_from(child.pid()).unwrap());
    let nice = rustix::process::getpriority_process(pid).unwrap();
    assert_eq!(nice, sys::BACKGROUND_NICE);
    child.shutdown(quick_ladder()).await.unwrap();
}

#[tokio::test]
async fn ladder_exits_at_step_one_when_stdin_closes() {
    let sup = Supervisor::new();
    let child = sup.spawn(sh("cat >/dev/null")).unwrap();
    let ladder = ShutdownLadder::default().grace_stdin(Duration::from_secs(5));
    let start = Instant::now();
    let out = child.shutdown(ladder).await.unwrap();
    assert_eq!(out.stage, ShutdownStage::StdinClosed);
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "should not burn the grace"
    );
    assert!(out.kind().is_success());
}

#[tokio::test]
async fn ladder_uses_sigterm_when_stdin_is_ignored() {
    let sup = Supervisor::new();
    let child = sup.spawn(SpawnSpec::new("sleep").arg("30")).unwrap();
    let out = child.shutdown(quick_ladder()).await.unwrap();
    assert_eq!(out.stage, ShutdownStage::Terminated);
    assert_eq!(out.kind(), ExitKind::Signal(15));
}

#[tokio::test]
async fn ladder_escalates_to_sigkill_when_term_is_ignored() {
    let sup = Supervisor::new();
    let child = sup.spawn(sh("trap '' TERM; sleep 30")).unwrap();
    // Let the shell install its trap before we start escalating.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let start = Instant::now();
    let mut observations = 0;
    let out = child
        .shutdown_with(quick_ladder(), || observations += 1)
        .await
        .unwrap();
    assert_eq!(observations, 2);
    assert_eq!(out.stage, ShutdownStage::Killed);
    assert_eq!(out.kind(), ExitKind::Signal(9));
    assert!(start.elapsed() < Duration::from_secs(4));
    assert_eq!(sup.live_count(), 0);
}

#[tokio::test]
async fn guarded_start_distinguishes_pipe_setup_from_refusal() {
    let supervisor = Supervisor::new();
    let spec = sh("exit 7").stdin(StdioMode::Null);
    let spawn = |permit: bool, notify| {
        supervisor.spawn_guarded_with_env_removals(&spec, None, Some(notify), |start| {
            if !permit {
                return Err(std::io::ErrorKind::PermissionDenied.into());
            }
            start();
            Ok(())
        })
    };
    crate::reaper::FAIL_PIPE.set(true);
    let (notify, refused) = oneshot::channel();
    assert!(matches!(spawn(false, notify), Err(ProcError::Spawn { .. })));
    assert!(refused.await.is_err());
    let (notify, started) = oneshot::channel();
    let error = spawn(true, notify).unwrap_err();
    assert!(!crate::reaper::FAIL_PIPE.get());
    assert!(matches!(error, ProcError::Registration(_)));
    let proof = started.await.unwrap().reaped;
    let exit = tokio::time::timeout(Duration::from_secs(5), proof)
        .await
        .unwrap()
        .unwrap();
    let kind = ExitKind::from(exit);
    assert!(matches!(kind, ExitKind::Code(7) | ExitKind::Signal(9)));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn peak_memory_is_read_only_while_the_child_runs() {
    let supervisor = Supervisor::new();
    let mut child = supervisor.spawn(sh("echo ready; read -r line")).unwrap();
    // Right after the start, the shell can still have only a few pages.
    let mut line = String::new();
    let mut stdout = BufReader::new(child.take_stdout().unwrap());
    stdout.read_line(&mut line).await.unwrap();
    assert_eq!(line, "ready\n");
    let bytes = child.peak_memory().unwrap().unwrap();
    assert!((64 * 1024..64 * 1024 * 1024).contains(&bytes), "{bytes}");
    drop(child.take_stdin());
    child.wait().await.unwrap();
    assert!(child.peak_memory().is_none());
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn try_kill_tree_kills_and_never_waits_for_the_gate() {
    let supervisor = Supervisor::new();
    let child = supervisor.spawn(sh("read -r line")).unwrap();
    let gate = std::sync::Arc::clone(&child.shared.gate);
    let (held, wait) = mpsc::channel();
    let (release, hold) = mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        gate.while_open(|| {
            held.send(()).unwrap();
            let _ = hold.recv_timeout(Duration::from_secs(10));
        });
    });
    wait.recv().unwrap();
    let start = Instant::now();
    child.try_kill_tree();
    assert!(start.elapsed() < Duration::from_secs(2), "it waited");
    release.send(()).unwrap();
    holder.join().unwrap();
    assert!(child.peak_memory().is_some(), "nothing was sent");
    child.try_kill_tree();
    let exit = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    // If the kill above did nothing, this one ends the child before the test fails.
    child.kill_tree().unwrap();
    let status = exit.expect("the direct kill had no effect").unwrap();
    assert_eq!(ExitKind::from(status), ExitKind::Signal(9));
    child.try_kill_tree();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn address_space_limit_applies_to_the_running_child() {
    let supervisor = Supervisor::new();
    let mut child = supervisor
        .spawn(sh("read -r line; ulimit -S -v; ulimit -H -v"))
        .unwrap();
    child.limit_address_space(1 << 30).unwrap().unwrap();
    drop(child.take_stdin());
    let mut out = String::new();
    let mut stdout = child.take_stdout().unwrap();
    stdout.read_to_string(&mut out).await.unwrap();
    assert_eq!(out, "1048576\n1048576\n");
    child.wait().await.unwrap();
    assert!(child.limit_address_space(1 << 30).is_none());
}

thread_local! {
    pub(crate) static UNKNOWN_ONCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[tokio::test]
async fn shutdown_keeps_its_cause_when_the_gate_has_no_exit_evidence() {
    let supervisor = with_reaper(ReaperKind::Tokio);
    let mut stages = Vec::new();
    for closed in [false, true] {
        let mut child = supervisor.spawn(sh("read -r line")).unwrap();
        let input = child.take_stdin().unwrap();
        if closed {
            child.shared.gate.close();
        } else {
            UNKNOWN_ONCE.set(true);
        }
        let ladder = quick_ladder().grace_term(Duration::from_secs(5));
        let mut observed = false;
        let stop = child.shutdown_with(ladder, || observed = true);
        let (outcome, ()) = tokio::join!(biased; stop, async { drop(input) });
        assert!(!observed);
        assert!(!UNKNOWN_ONCE.get());
        stages.push(outcome.unwrap().stage);
    }
    assert_eq!(stages, [ShutdownStage::Terminated; 2]);
}

#[tokio::test]
async fn shutdown_after_leader_exit_preserves_the_status() {
    let supervisor = with_reaper(ReaperKind::Tokio);
    let spec = sh("exit 7").stdin(StdioMode::Null);
    let (notify, mut started) = oneshot::channel();
    let child = supervisor
        .spawn_guarded_with_env_removals(&spec, None, Some(notify), |start| {
            start();
            Ok(())
        })
        .unwrap();
    let notice = started.try_recv().unwrap();
    assert_eq!(notice.pid, child.pid());
    let deadline = Instant::now() + Duration::from_secs(5);
    while sys::child_state(child.pid()) == sys::ChildState::Running {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert_eq!(sys::child_state(child.pid()), sys::ChildState::Exited);
    assert!(child.try_status().is_none());
    let (resume, pause) = oneshot::channel();
    crate::reaper::DRAIN.set(Some(pause));
    let during_drain = async {
        let exit = tokio::time::timeout(Duration::from_secs(5), notice.reaped)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exit.code(), Some(7));
        assert!(child.try_status().is_none());
        tokio::spawn(async move { resume.send(()).unwrap() });
        child.shutdown(quick_ladder()).await.unwrap()
    };
    let natural = child.shutdown_with(quick_ladder(), || panic!("the leader exited by itself"));
    let (first, closed) = tokio::join!(biased; natural, during_drain);
    let first = first.unwrap();
    assert_eq!(first.kind(), ExitKind::Code(7));
    assert_eq!(first.stage, ShutdownStage::AlreadyExited);
    assert_eq!(closed, first);
    assert_eq!(child.shutdown(quick_ladder()).await.unwrap(), first);
}

#[tokio::test]
async fn shutdown_after_exit_reports_already_exited() {
    let sup = Supervisor::new();
    let child = sup.spawn(sh("exit 0")).unwrap();
    child.wait().await.unwrap();
    let out = child.shutdown(quick_ladder()).await.unwrap();
    assert_eq!(out.stage, ShutdownStage::AlreadyExited);
}

#[tokio::test]
async fn kill_tree_reaps_grandchildren() {
    let sup = Supervisor::new();
    let (child, pids) = spawn_with_grandchildren(&sup).await;
    assert_eq!(pids.len(), 2);
    assert!(sys::group_exists(child.pgid()));
    assert_ne!(child.pgid(), std::process::id(), "own group, not ours");

    child.kill_tree().unwrap();
    child.wait().await.unwrap();
    assert_eq!(child.try_exit_kind(), Some(ExitKind::Signal(9)));
    let pgid = child.pgid();
    eventually(Duration::from_secs(5), "process group to vanish", || {
        !sys::group_exists(pgid)
    })
    .await;
}

#[tokio::test]
async fn shutdown_ladder_also_sweeps_grandchildren_of_a_clean_exit() {
    let sup = Supervisor::new();
    // Leader exits on stdin EOF but leaves a background sleeper behind.
    let mut child = sup.spawn(sh("sleep 30 & cat >/dev/null")).unwrap();
    child.take_stdout();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let pgid = child.pgid();
    let out = child
        .shutdown(ShutdownLadder::default().grace_stdin(Duration::from_secs(3)))
        .await
        .unwrap();
    assert_eq!(out.stage, ShutdownStage::StdinClosed);
    eventually(Duration::from_secs(5), "straggler to vanish", || {
        !sys::group_exists(pgid)
    })
    .await;
}

/// Spawn `script` (which must print a grandchild pid first), return child + pid.
async fn spawn_printing_grandchild(sup: &Supervisor, script: &str) -> (crate::Child, u32) {
    let mut child = sup.spawn(sh(script)).expect("spawn");
    let mut lines = BufReader::new(child.take_stdout().expect("stdout")).lines();
    let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .expect("timeout")
        .expect("io")
        .expect("line");
    (child, line.trim().parse().expect("pid"))
}

#[tokio::test]
async fn grandchildren_die_when_leader_exits_on_its_own() {
    let sup = Supervisor::new();
    let (child, _gc) = spawn_printing_grandchild(&sup, "sleep 30 & echo $!; exit 0").await;
    let pgid = child.pgid();
    child.wait().await.unwrap();
    eventually(Duration::from_secs(5), "grandchild to be swept", || {
        !sys::group_exists(pgid)
    })
    .await;
    // Dropping afterwards is harmless.
    drop(child);
}

#[tokio::test]
async fn grandchildren_die_when_leader_crashes() {
    let sup = Supervisor::new();
    let (child, _gc) = spawn_printing_grandchild(&sup, "sleep 30 & echo $!; kill -9 $$").await;
    let pgid = child.pgid();
    assert_eq!(
        ExitKind::from(child.wait().await.unwrap()),
        ExitKind::Signal(9)
    );
    eventually(Duration::from_secs(5), "grandchild to be swept", || {
        !sys::group_exists(pgid)
    })
    .await;
}

#[tokio::test]
async fn kill_tree_after_reap_is_ok() {
    let sup = Supervisor::new();
    let (child, _gc) = spawn_printing_grandchild(&sup, "sleep 30 & echo $!; exit 0").await;
    child.wait().await.unwrap();
    child.kill_tree().unwrap();
}

/// No signal after the reap: both reapers close the child's gate before they
/// reap the leader, so `wait` returning means every later signal is refused.
#[tokio::test]
async fn the_gate_is_closed_once_the_leader_is_reaped() {
    for reaper in [ReaperKind::Auto, ReaperKind::Tokio] {
        let sup = Supervisor::with_config(SupervisorConfig {
            reaper,
            ..SupervisorConfig::default()
        });
        let child = sup.spawn(SpawnSpec::new("sleep").arg("30")).unwrap();
        assert!(
            child.shared.gate.is_open(),
            "{reaper:?}: open while running"
        );
        child.shutdown(quick_ladder()).await.unwrap();
        assert!(
            !child.shared.gate.is_open(),
            "{reaper:?}: closed after the reap"
        );

        let exits = sup.spawn(sh("exit 0")).unwrap();
        exits.wait().await.unwrap();
        assert!(
            !exits.shared.gate.is_open(),
            "{reaper:?}: closed after an exit"
        );
    }
}

#[tokio::test]
async fn shutdown_skips_stdin_grace_when_caller_took_stdin() {
    let sup = Supervisor::new();
    let mut child = sup.spawn(SpawnSpec::new("sleep").arg("30")).unwrap();
    let _stdin = child.take_stdin().expect("piped stdin");
    let ladder = quick_ladder().grace_stdin(Duration::from_secs(10));
    let start = Instant::now();
    let out = child.shutdown(ladder).await.unwrap();
    assert_eq!(out.stage, ShutdownStage::Terminated);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "burned grace_stdin: {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn shutdown_after_caller_closed_stdin_is_not_delayed() {
    let sup = Supervisor::new();
    let mut child = sup.spawn(sh("cat >/dev/null")).unwrap();
    // Caller owns the pipe and closes it itself; the child exits on EOF.
    drop(child.take_stdin());
    child.wait().await.unwrap();
    let start = Instant::now();
    let out = child
        .shutdown(quick_ladder().grace_stdin(Duration::from_secs(10)))
        .await
        .unwrap();
    assert_eq!(out.stage, ShutdownStage::AlreadyExited);
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn dropping_a_child_kills_its_group_and_deregisters() {
    let sup = Supervisor::new();
    let (child, _pids) = spawn_with_grandchildren(&sup).await;
    let pgid = child.pgid();
    assert_eq!(sup.live_count(), 1);
    drop(child);
    eventually(Duration::from_secs(5), "group to die after drop", || {
        !sys::group_exists(pgid)
    })
    .await;
    eventually(Duration::from_secs(5), "deregistration", || {
        sup.live_count() == 0
    })
    .await;
}

#[tokio::test]
async fn stderr_ring_is_bounded_and_child_never_blocks() {
    let sup = Supervisor::new();
    // ~3 MB of stderr, far more than a pipe buffer; then a marker on stdout.
    let mut child = sup
        .spawn(sh("yes errline | head -c 3000000 >&2; echo done"))
        .unwrap();
    let mut out = String::new();
    let mut stdout = child.take_stdout().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        stdout.read_to_string(&mut out).await.unwrap();
        child.wait().await.unwrap();
    })
    .await
    .expect("child blocked on stderr");
    assert_eq!(out, "done\n");

    let tail = child.stderr_tail();
    assert!(tail.len() <= crate::DEFAULT_STDERR_TAIL_BYTES);
    assert!(tail.len() > crate::DEFAULT_STDERR_TAIL_BYTES / 2);
    assert_eq!(crate::DEFAULT_STDERR_TAIL_BYTES, 16 * 1024);
    assert!(
        tail.starts_with("errline\n"),
        "line-aware start: {:?}",
        &tail[..20]
    );
    assert!(tail.ends_with("errline\n"));
    assert!(child.stderr_dropped_bytes() > 1024 * 1024);
}

#[tokio::test]
async fn stderr_keeps_fleet_paths_and_short_values() {
    let spec = sh(r#"echo "$FLEET_HOME/run/x.sock" true 11 "$SPACE$PADDED" >&2"#)
        .set_env("SPACE", "        ")
        .set_env("PADDED", "abc defg")
        .set_env("FLEET_HOME", "/fixture/fleet")
        .set_env("FLAG", "true")
        .set_env("COUNT", "1");
    let child = Supervisor::new().spawn(spec).unwrap();
    child.wait().await.unwrap();
    let expected = "/fixture/fleet/run/x.sock true 11         abc defg\n";
    assert_eq!(child.stderr_tail(), expected);
}

#[tokio::test]
async fn stderr_names_the_longest_match() {
    let spec = sh("echo $DYE $CARGO_NEW >&2")
        .set_env("DYE", "fake-blue")
        .set_env("CARGO_NEW", "fake-blue-violet");
    let child = Supervisor::new().spawn(spec).unwrap();
    child.wait().await.unwrap();
    assert_eq!(child.stderr_tail(), "[value of DYE] [value of CARGO_NEW]\n");
}

#[tokio::test]
async fn stderr_masks_cut_values_but_keeps_short_ones() {
    let child = Supervisor::new()
        .spawn(
            sh(r#"printf '%s %s' "$COLOR" "$SHORT" >&2"#)
                .set_env("COLOR", "fake-αβγδεζηθ")
                .set_env("SHORT", "ééééééé")
                .stderr_tail_bytes("αβγδεζηθ ééééééé".len()),
        )
        .unwrap();
    child.wait().await.unwrap();
    assert_eq!(child.stderr_tail(), "[value of COLOR] ééééééé");
}

#[tokio::test]
async fn stderr_expansion_drops_whole_markers() {
    let spec = sh("printf %s $DYE$DYE >&2")
        .set_env("DYE", "lavender")
        .stderr_tail_bytes(16);
    let child = Supervisor::new().spawn(spec).unwrap();
    child.wait().await.unwrap();
    assert_eq!(child.stderr_tail(), "[value of DYE]");
    assert_eq!(child.stderr_dropped_bytes(), 0);
    assert!(child.stderr_truncated());
}

#[tokio::test]
async fn private_stderr_keeps_command_output() {
    let spec = sh("echo $DYE >&2").set_env("DYE", "lavender");
    let child = Supervisor::new().spawn(spec.private_stderr()).unwrap();
    child.wait().await.unwrap();
    assert_eq!(child.stderr_tail(), "lavender\n");
}

#[tokio::test]
async fn stderr_masks_inherited_credentials() {
    const NAME: &str = "FIXTURE_Credential";
    if std::env::var_os(NAME).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::stderr_masks_inherited_credentials"])
            .env_clear()
            .env(NAME, "fake-lavender")
            .env("HTTP_PROXY", "http://user:fake%40blue@host.test")
            .env("https_proxy", "http://host.test")
            .env("NO_PROXY", "localhost")
            .output()
            .unwrap();
        assert!(status.status.success());
        assert!(String::from_utf8_lossy(&status.stdout).contains("ok. 1 passed;"));
        return;
    }
    let spec = sh("echo $HTTP_PROXY fake%40blue $https_proxy $NO_PROXY >&2");
    let child = Supervisor::new().spawn(spec).unwrap();
    child.wait().await.unwrap();
    let expected = "[value of HTTP_PROXY] [value of HTTP_PROXY] http://host.test localhost\n";
    assert_eq!(child.stderr_tail(), expected);
    for (address, password) in [
        ("http://user:Pa#ssword1@host.test", "Pa#ssword1"),
        ("https://a.test,https://u:pa/ss?12@b.test", "pa/ss?12"),
        ("user:password1@proxy.test:8080", "password1"),
        ("http://user:Pa,ssword12@host.test", "Pa,ssword12"),
        ("https://user:TOKEN123@host.test/repo.git@v1", "TOKEN123"),
        ("user:password2@[::1]:8080/", "password2"),
        ("https://host.test/a@b", ""),
        ("mailto:security@example.test", ""),
    ] {
        let env = EnvPolicy::snapshot(&[("GOPROXY".into(), address.into())]);
        let found = env.stderr_values().into_iter().next().unwrap_or_default();
        assert_eq!(found.1, password);
    }
    for policy in [EnvPolicy::inherit(), EnvPolicy::allowlist([NAME])] {
        let child = Supervisor::new()
            .spawn(sh("echo $FIXTURE_Credential >&2").env(policy))
            .unwrap();
        child.wait().await.unwrap();
        assert_eq!(child.stderr_tail(), "[value of FIXTURE_Credential]\n");
    }
}

#[tokio::test]
async fn per_spec_stderr_capacity() {
    let sup = Supervisor::new();
    let child = sup
        .spawn(
            sh("i=0; while [ $i -lt 200 ]; do echo line$i >&2; i=$((i+1)); done")
                .stderr_tail_bytes(100),
        )
        .unwrap();
    child.wait().await.unwrap();
    let tail = child.stderr_tail();
    assert!(tail.len() <= 100);
    assert!(tail.contains("line199"));
}

#[tokio::test]
async fn supervisor_records_children_in_orphan_registry() {
    let dir = tempfile::tempdir().unwrap();
    let reg = OrphanRegistry::in_run_dir(dir.path()).unwrap();
    let sup = Supervisor::with_config(SupervisorConfig {
        orphans: Some(reg.clone()),
        ..SupervisorConfig::default()
    });
    let child = sup.spawn(SpawnSpec::new("sleep").arg("30")).unwrap();
    reg.flush().await;

    let on_disk = OrphanRegistry::open(reg.path()).unwrap().inherited();
    assert_eq!(on_disk.len(), 1);
    assert_eq!(on_disk[0].pid, child.pid());
    assert_eq!(on_disk[0].pgid, child.pid());
    assert_eq!(on_disk[0].label, "sleep");
    let raw: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(reg.path()).unwrap()).unwrap();
    assert_ne!(raw["children"][0]["job_owned"], true);
    assert!(
        on_disk[0].start_time.is_some() || !cfg!(any(target_os = "linux", target_os = "macos"))
    );

    child.kill_tree().unwrap();
    child.wait().await.unwrap();
    reg.flush().await;
    assert_eq!(
        OrphanRegistry::open(reg.path()).unwrap().inherited().len(),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_smoke_200_children() {
    // Each child costs one stderr pipe fd in the parent; macOS defaults to a
    // soft limit of 256, so lift it for the test.
    let mut lim = rustix::process::getrlimit(rustix::process::Resource::Nofile);
    lim.current = lim.maximum.map_or(Some(4096), |m| Some(m.min(4096)));
    let _ = rustix::process::setrlimit(rustix::process::Resource::Nofile, lim);

    let sup = Supervisor::new();
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..200 {
        let sup = sup.clone();
        set.spawn(async move {
            sup.spawn(
                // Longer than all starts take on a busy computer.
                SpawnSpec::new("sleep")
                    .arg("60")
                    .stdin(StdioMode::Null)
                    .stdout(StdioMode::Null),
            )
        });
    }
    let mut children = Vec::new();
    while let Some(res) = set.join_next().await {
        children.push(res.unwrap().unwrap());
    }
    assert_eq!(sup.live_count(), 200);
    assert_eq!(sup.spawned_total(), 200);
    assert_eq!(sup.children().len(), 200);

    let start = Instant::now();
    let report = sup.shutdown_all(quick_ladder()).await;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "took {:?}",
        start.elapsed()
    );
    assert_eq!(report.total, 200);
    assert_eq!(report.failed, 0);
    assert_eq!(sup.live_count(), 0);
    assert!(children.iter().all(|c| c.try_status().is_some()));
    assert!(matches!(
        sup.spawn(SpawnSpec::new("true")),
        Err(ProcError::ShuttingDown)
    ));
}

#[tokio::test]
async fn kill_all_now_kills_every_group_synchronously_and_refuses_new_spawns() {
    let sup = Supervisor::new();
    let (a, _) = spawn_with_grandchildren(&sup).await;
    let (b, _) = spawn_with_grandchildren(&sup).await;
    let (pgid_a, pgid_b) = (a.pgid(), b.pgid());
    assert!(sys::group_exists(pgid_a) && sys::group_exists(pgid_b));

    assert_eq!(sup.kill_all_now(), 2);
    // The signal was sent before the call returned; the processes only need
    // a moment to die and be reaped.
    eventually(Duration::from_secs(5), "groups gone", || {
        !sys::group_exists(pgid_a) && !sys::group_exists(pgid_b)
    })
    .await;
    assert!(matches!(
        sup.spawn(SpawnSpec::new("true")),
        Err(ProcError::ShuttingDown)
    ));
    // Nothing left to kill.
    eventually(Duration::from_secs(5), "children reaped", || {
        sup.live_count() == 0
    })
    .await;
    assert_eq!(sup.kill_all_now(), 0);
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SpawnPause {
    BeforeStart,
    Admitted,
    Registration,
    OrphanRecord,
}

#[derive(Debug)]
pub(crate) struct SpawnAdmission {
    pub(crate) point: SpawnPause,
    arrived: tokio::sync::oneshot::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl SpawnAdmission {
    pub(crate) fn pause(self) {
        self.arrived.send(()).unwrap();
        self.resume.recv_timeout(Duration::from_secs(5)).unwrap();
    }
}

#[tokio::test]
async fn graceful_stop_closes_admission_before_start() {
    assert_stop_closes_admission(false).await;
}

#[tokio::test]
async fn graceful_stop_bounds_admission_and_reaps_late_child() {
    let supervisor = Supervisor::new();
    let (resume, spawn) = pause_spawn(&supervisor, SpawnPause::Admitted).await;
    let stopping = supervisor.clone();
    let shutdown = tokio::task::spawn_blocking(move || {
        let ladder = ShutdownLadder {
            grace_stdin: Duration::ZERO,
            grace_term: Duration::ZERO,
            grace_kill: Duration::from_millis(100),
        };
        tokio::runtime::Handle::current().block_on(stopping.shutdown_all(ladder))
    });
    let result = tokio::time::timeout(Duration::from_secs(1), shutdown).await;
    resume.send(()).expect("resume admitted launch");
    let child = spawn.await.expect("launch task").expect("late child");
    let report = result
        .expect("shutdown blocked on admission")
        .expect("stop task");
    assert_eq!((report.total, report.failed), (0, 0));
    let exit = tokio::time::timeout(Duration::from_secs(5), child.reap_notification())
        .await
        .expect("late child not reaped");
    assert_eq!(exit, Some(ExitKind::Signal(9)));
    assert_eq!(supervisor.live_count(), 0);
}

#[test]
fn graceful_stop_captures_launch_inside_ladder_budget() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
    };
    let supervisor = Supervisor::new();
    let reaper = runtime();
    let (resume, spawn) = reaper.block_on(pause_spawn(&supervisor, SpawnPause::Admitted));
    let stopping = runtime();
    let (shutdown, child) = stopping.block_on(async {
        let mut shutdown =
            tokio::spawn(async move { supervisor.shutdown_all(quick_ladder()).await });
        let early = tokio::time::timeout(Duration::from_millis(150), &mut shutdown).await;
        resume.send(()).expect("resume admitted launch");
        let child = spawn.await.expect("launch task").expect("admitted child");
        assert!(early.is_err(), "graceful snapshot missed admitted launch");
        tokio::time::timeout(Duration::from_secs(2), async {
            while child.shared.stdin.lock().is_some() && !shutdown.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ladder did not close stdin");
        (shutdown, child)
    });
    reaper.block_on(child.wait()).expect("reap admitted child");
    let report = stopping.block_on(shutdown).expect("shutdown task");
    assert_eq!((report.total, report.failed), (1, 0));
}

#[tokio::test]
async fn emergency_stop_closes_admission_before_start() {
    assert_stop_closes_admission(true).await;
}

async fn assert_stop_closes_admission(emergency: bool) {
    let supervisor = Supervisor::new();
    let (resume, spawn) = pause_spawn(&supervisor, SpawnPause::BeforeStart).await;

    if emergency {
        assert_eq!(supervisor.kill_all_now(), 0);
    } else {
        let report = supervisor.shutdown_all(quick_ladder()).await;
        assert_eq!((report.total, report.failed), (0, 0));
    }
    resume.send(()).unwrap();

    let result = spawn.await.unwrap();
    assert!(
        matches!(result, Err(ProcError::ShuttingDown)),
        "expected closed admission, got {result:?}"
    );
    assert_eq!(supervisor.spawned_total(), 0);
    assert_eq!(supervisor.live_count(), 0);
}

pub(crate) async fn pause_spawn(
    supervisor: &Supervisor,
    point: SpawnPause,
) -> (
    mpsc::Sender<()>,
    tokio::task::JoinHandle<crate::Result<crate::Child>>,
) {
    let (arrived, reached_admission) = tokio::sync::oneshot::channel();
    let (resume, suspended) = mpsc::channel();
    supervisor.set_test_admission(SpawnAdmission {
        point,
        arrived,
        resume: suspended,
    });
    let spawning = supervisor.clone();
    let spawn = tokio::task::spawn_blocking(move || spawning.spawn(SpawnSpec::new("/bin/cat")));
    tokio::time::timeout(Duration::from_secs(5), reached_admission)
        .await
        .unwrap()
        .unwrap();

    (resume, spawn)
}

// ---- reapers (kqueue on macOS, tokio everywhere) ----------------------------------------

fn with_reaper(kind: ReaperKind) -> Supervisor {
    Supervisor::with_config(SupervisorConfig {
        reaper: kind,
        ..SupervisorConfig::default()
    })
}

/// Both reapers must give the same answers; on macOS `Auto` is the kqueue
/// reaper, elsewhere both are tokio's.
const REAPERS: [ReaperKind; 2] = [ReaperKind::Tokio, ReaperKind::Auto];

#[tokio::test]
async fn a_child_that_exits_before_anyone_waits_is_reaped_with_its_status() {
    for kind in REAPERS {
        let sup = with_reaper(kind);
        let ok = sup
            .spawn(
                SpawnSpec::new("true")
                    .stdin(StdioMode::Null)
                    .stdout(StdioMode::Null),
            )
            .unwrap();
        let seven = sup
            .spawn(sh("exit 7").stdin(StdioMode::Null).stdout(StdioMode::Null))
            .unwrap();
        // Long enough for both to be zombies before the first `wait`.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(ok.wait().await.unwrap().success(), "{kind:?}");
        assert_eq!(ok.try_exit_kind(), Some(ExitKind::Success), "{kind:?}");
        assert_eq!(seven.wait().await.unwrap().code(), Some(7), "{kind:?}");
        eventually(Duration::from_secs(5), "deregistration", || {
            sup.live_count() == 0
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn short_children_are_reaped_correctly_among_many_long_lived_ones() {
    for kind in REAPERS {
        let sup = with_reaper(kind);
        let long: Vec<_> = (0..60)
            .map(|_| {
                sup.spawn(SpawnSpec::new("sleep").arg("30").stdout(StdioMode::Null))
                    .unwrap()
            })
            .collect();
        let mut set = tokio::task::JoinSet::new();
        for i in 0..120 {
            let sup = sup.clone();
            set.spawn(async move {
                let child = sup
                    .spawn(sh(&format!("exit {}", i % 5)).stdout(StdioMode::Null))
                    .unwrap();
                (i % 5, child.wait().await.unwrap().code())
            });
        }
        while let Some(done) = set.join_next().await {
            let (want, got) = done.unwrap();
            assert_eq!(
                got,
                Some(want),
                "{kind:?}: every exit is attributed to its own child"
            );
        }
        // The long-lived ones were untouched by all that churn.
        assert!(long.iter().all(|c| c.try_status().is_none()), "{kind:?}");
        assert_eq!(sup.live_count(), 60, "{kind:?}");
        let report = sup.shutdown_all(quick_ladder()).await;
        assert_eq!((report.total, report.failed), (60, 0), "{kind:?}");
    }
}

#[tokio::test]
async fn dropping_the_supervisor_task_side_never_leaves_zombies_behind() {
    // The reaper owns the std child: a waiter that is dropped (here: the
    // `Child` handle, which kills the group) must not leave an unreaped
    // process.
    for kind in REAPERS {
        let sup = with_reaper(kind);
        let child = sup.spawn(SpawnSpec::new("sleep").arg("30")).unwrap();
        let pid = child.pid();
        drop(child);
        eventually(
            Duration::from_secs(5),
            "the dropped child to be reaped",
            || sup.live_count() == 0 && !sys::group_exists(pid),
        )
        .await;
    }
}

/// Marks the inner run of `an_inherited_sigchld_ignore_does_not_hide_exits`.
const IGNORED_SIGCHLD_RUN: &str = "FLEET_PROC_TEST_SIGCHLD_IGNORED";

/// A daemon may inherit `SIGCHLD` = `SIG_IGN`; the kernel then reaps exited
/// children by itself. Runs the inner test in a process that ignores
/// `SIGCHLD`: Python sets `SIG_IGN` and `exec`s the test binary, and both
/// kernels keep an ignored signal ignored across `exec` (a shell's
/// `trap '' CHLD` may not: POSIX leaves it open for `SIGCHLD`).
#[test]
fn an_inherited_sigchld_ignore_does_not_hide_exits() {
    let exe = std::env::current_exe().unwrap();
    let out = std::process::Command::new("python3")
        .args([
            "-c",
            "import os, signal, sys\nsignal.signal(signal.SIGCHLD, signal.SIG_IGN)\n\
             os.execv(sys.argv[1], sys.argv[1:])\n",
        ])
        .arg(&exe)
        .args([
            "--exact",
            "tests::sigchld_ignored_inner",
            "--ignored",
            "--test-threads=1",
        ])
        .env(IGNORED_SIGCHLD_RUN, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
#[ignore = "run by an_inherited_sigchld_ignore_does_not_hide_exits, in a process that ignores SIGCHLD"]
async fn sigchld_ignored_inner() {
    assert!(
        std::env::var_os(IGNORED_SIGCHLD_RUN).is_some(),
        "run only by its parent test"
    );
    // Nothing here claims SIGCHLD: the first `Supervisor::spawn` must do it
    // itself, before its child exists. Without that claim the kernel reaps
    // the child, its exit status is lost (`ECHILD`), and this test fails.
    #[cfg(target_os = "linux")]
    assert!(sigchld_ignored(), "precondition: SIGCHLD is ignored");
    for reaper in [ReaperKind::Auto, ReaperKind::Tokio] {
        let sup = Supervisor::with_config(SupervisorConfig {
            reaper,
            ..SupervisorConfig::default()
        });
        let child = sup.spawn(sh("exit 3")).unwrap();
        #[cfg(target_os = "linux")]
        assert!(!sigchld_ignored(), "the spawn replaced SIG_IGN");
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .expect("the exit is observed")
            .expect("the exit status is ours to read");
        assert_eq!(status.code(), Some(3), "{reaper:?}");
        assert!(!child.shared.gate.is_open(), "{reaper:?}: gate closed");
    }
}

/// Whether this process ignores `SIGCHLD` (bit 17 of `SigIgn`).
#[cfg(target_os = "linux")]
fn sigchld_ignored() -> bool {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let mask = status
        .lines()
        .find_map(|l| l.strip_prefix("SigIgn:"))
        .map(|m| u64::from_str_radix(m.trim(), 16).unwrap())
        .unwrap();
    mask & (1 << (17 - 1)) != 0
}
