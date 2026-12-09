//! Windows supervision contract tests.
//!
//! All child and grandchild processes re-exec the current test binary with
//! `CREATE_NO_WINDOW` (via [`Supervisor`] or explicit creation flags), so tests
//! never rely on external shells or pop console windows.

use std::collections::BTreeSet;
use std::io::{BufRead, Write};
use std::os::windows::process::CommandExt as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::win_job::JobHandle;
use crate::{
    EnvPolicy, ExitKind, OrphanRegistry, ShutdownLadder, ShutdownStage, SpawnSpec, StdioMode,
    Supervisor, SupervisorConfig, process_exists,
};

const HELPER_ENV: &str = "FLEET_PROC_WIN_TEST_HELPER";
const HELPER_TEST: &str = "win_tests::win_helper";
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[expect(clippy::expect_used, reason = "test helper")]
fn helper_spec(mode: &str) -> SpawnSpec {
    let exe = std::env::current_exe().expect("current_exe");
    SpawnSpec::new(exe)
        .args(["--exact", HELPER_TEST, "--nocapture"])
        .set_env(HELPER_ENV, mode)
        .label(format!("win-helper-{mode}"))
}

#[expect(clippy::expect_used, reason = "test helper")]
fn spawn_sleeper_grandchild() -> std::process::Child {
    let exe = std::env::current_exe().expect("current_exe");
    std::process::Command::new(exe)
        .args(["--exact", HELPER_TEST, "--nocapture"])
        .env(HELPER_ENV, "sleep")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .spawn()
        .expect("spawn grandchild sleeper")
}

/// Self-re-exec entry point for Windows supervision contract tests.
#[test]
#[expect(
    clippy::print_stdout,
    reason = "self-re-exec test helper communicates over stdout pipe"
)]
#[expect(
    clippy::zombie_processes,
    reason = "grandchild intentionally outlives leader to test Job Object sweep"
)]
fn win_helper() {
    let Ok(mode) = std::env::var(HELPER_ENV) else {
        return;
    };
    match mode.as_str() {
        "sleep" => {
            std::thread::sleep(Duration::from_secs(60));
        }
        "echo-and-stderr" => {
            eprintln!("ERR_MARKER_ONE");
            let stdin = std::io::stdin();
            let mut stdout = std::io::stdout();
            for line in stdin.lock().lines() {
                let line = line.expect("read stdin line");
                writeln!(stdout, "ECHO:{line}").expect("write stdout");
                stdout.flush().expect("flush stdout");
            }
            std::process::exit(0);
        }
        "exit-42" => {
            std::process::exit(42);
        }
        "wait-stdin" => {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf);
            std::process::exit(0);
        }
        "grandchild-wait" => {
            let child = spawn_sleeper_grandchild();
            println!("GRANDCHILD_PID={}", child.id());
            std::io::stdout().flush().expect("flush stdout");
            // Keep running even if stdin closes so tests can verify hard kill.
            std::thread::sleep(Duration::from_secs(60));
        }
        "grandchild-exit" => {
            let child = spawn_sleeper_grandchild();
            println!("GRANDCHILD_PID={}", child.id());
            std::io::stdout().flush().expect("flush stdout");
            std::process::exit(0);
        }
        "print-env" => {
            for key in ["FLEET_KEEP", "FLEET_DROP", "FLEET_PROTECTED"] {
                let val = std::env::var(key).unwrap_or_else(|_| "<missing>".to_owned());
                println!("ENV:{key}={val}");
            }
            std::io::stdout().flush().expect("flush stdout");
            std::process::exit(0);
        }
        other => panic!("unknown helper mode: {other}"),
    }
}

#[expect(clippy::expect_used, reason = "test helper")]
async fn read_tagged_line(
    reader: &mut BufReader<tokio::process::ChildStdout>,
    prefix: &str,
) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let mut line = String::new();
        let n = tokio::time::timeout_at(deadline, reader.read_line(&mut line))
            .await
            .expect("timed out reading stdout line")
            .expect("read stdout line");
        assert!(n > 0, "unexpected EOF waiting for prefix `{prefix}`");
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if let Some(rest) = trimmed.strip_prefix(prefix) {
            return rest.to_owned();
        }
    }
}

async fn wait_for_pid_gone(label: &str, pid: u32, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if process_exists(pid) == Some(false) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "{label} pid {pid} still exists after {timeout:?}: exists={:?}, zombie={:?}",
        process_exists(pid),
        crate::process_is_zombie(pid),
    );
}

#[tokio::test]
async fn stdio_pipes_stderr_capture_and_exit_codes() {
    let sup = Supervisor::new();
    let mut child = sup.spawn(helper_spec("echo-and-stderr")).expect("spawn");
    let mut stdin = child.take_stdin().expect("stdin");
    let stdout = child.take_stdout().expect("stdout");
    let mut reader = BufReader::new(stdout);

    stdin.write_all(b"hello windows\n").await.expect("write");
    stdin.flush().await.expect("flush");
    let echoed = read_tagged_line(&mut reader, "ECHO:").await;
    assert_eq!(echoed, "hello windows");

    drop(stdin);
    let status = child.wait().await.expect("wait");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);
    assert!(
        child.stderr_tail().contains("ERR_MARKER_ONE"),
        "stderr tail was: {:?}",
        child.stderr_tail()
    );
    assert_eq!(sup.live_count(), 0);

    let fail_child = sup
        .spawn(
            helper_spec("exit-42")
                .stdin(StdioMode::Null)
                .stdout(StdioMode::Null),
        )
        .expect("spawn exit-42");
    let status = fail_child.wait().await.expect("wait exit-42");
    assert_eq!(ExitKind::from_status(status), ExitKind::Code(42));

    // Bare executable name without extension resolves via parent PATH.
    let path_child = sup
        .spawn(
            SpawnSpec::new("where")
                .arg("where")
                .stdin(StdioMode::Null)
                .stdout(StdioMode::Null),
        )
        .expect("spawn bare PATH executable");
    let status = path_child.wait().await.expect("wait where");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);
}

#[tokio::test]
async fn kill_tree_reaps_leader_and_grandchild_and_post_reap_is_noop() {
    let sup = Supervisor::new();
    let mut child = sup.spawn(helper_spec("grandchild-wait")).expect("spawn");
    let leader_pid = child.pid();
    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    let gc_pid: u32 = read_tagged_line(&mut reader, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild pid");

    assert_eq!(process_exists(leader_pid), Some(true));
    assert_eq!(process_exists(gc_pid), Some(true));

    child.kill_tree().expect("kill_tree");
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("wait timed out")
        .expect("wait failed");
    assert!(!status.success());

    wait_for_pid_gone("leader", leader_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;
    assert_eq!(sup.live_count(), 0);

    // Gate is closed after reap: subsequent `kill_tree` must be a safe no-op.
    child.kill_tree().expect("post-reap kill_tree is a no-op");
}

#[tokio::test]
async fn shutdown_ladder_handles_stdin_eof_and_escalates_to_job_termination() {
    let sup = Supervisor::new();
    let ladder = ShutdownLadder::default()
        .grace_stdin(Duration::from_secs(5))
        .grace_term(Duration::from_millis(50))
        .grace_kill(Duration::from_secs(5));

    // Cooperative child exits cleanly on stdin EOF.
    let coop = sup
        .spawn(helper_spec("wait-stdin").stdout(StdioMode::Null))
        .expect("spawn wait-stdin");
    let outcome = coop.shutdown(ladder).await.expect("shutdown coop");
    assert_eq!(outcome.stage, ShutdownStage::StdinClosed);
    assert_eq!(outcome.kind(), ExitKind::Success);

    // Uncooperative child + grandchild ignore stdin EOF and are terminated via Job Object.
    let mut stubborn = sup
        .spawn(helper_spec("grandchild-wait"))
        .expect("spawn stubborn");
    let mut reader = BufReader::new(stubborn.take_stdout().expect("stdout"));
    let gc_pid: u32 = read_tagged_line(&mut reader, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild pid");
    let fast_ladder = ShutdownLadder::default()
        .grace_stdin(Duration::from_millis(50))
        .grace_term(Duration::from_millis(50))
        .grace_kill(Duration::from_secs(5));
    let outcome = stubborn
        .shutdown(fast_ladder)
        .await
        .expect("shutdown stubborn");
    assert_eq!(outcome.stage, ShutdownStage::Killed);
    wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn leader_self_exit_sweeps_surviving_grandchild() {
    let sup = Supervisor::new();
    let mut child = sup
        .spawn(helper_spec("grandchild-exit").stdin(StdioMode::Null))
        .expect("spawn");
    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    let gc_pid: u32 = read_tagged_line(&mut reader, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild pid");

    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("wait timed out")
        .expect("wait");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);
    wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn dropping_child_kills_leader_and_grandchild() {
    let sup = Supervisor::new();
    let mut child = sup.spawn(helper_spec("grandchild-wait")).expect("spawn");
    let leader_pid = child.pid();
    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    let gc_pid: u32 = read_tagged_line(&mut reader, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild pid");

    drop(child);
    wait_for_pid_gone("leader", leader_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;

    let deadline = Instant::now() + Duration::from_secs(5);
    while sup.live_count() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(sup.live_count(), 0);
}

#[tokio::test]
async fn orphan_sweep_detects_live_named_job_and_stale_after_exit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("children.json");
    let first_reg = OrphanRegistry::open(&path).expect("open registry");
    let sup = Supervisor::with_config(SupervisorConfig {
        orphans: Some(first_reg.clone()),
        ..SupervisorConfig::default()
    });

    let mut child = sup.spawn(helper_spec("grandchild-wait")).expect("spawn");
    let leader_pid = child.pid();
    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    let gc_pid: u32 = read_tagged_line(&mut reader, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild pid");
    first_reg.flush().await;

    // Simulate a restarted daemon reading the same registry file.
    let second_reg = OrphanRegistry::open(&path).expect("reopen registry");
    let report = second_reg.sweep();
    assert!(report.may_be_alive(), "{report:?}");
    assert_eq!(report.survivors.len(), 1, "{report:?}");
    assert_eq!(report.survivors[0].pid, leader_pid);
    let running_pids: Vec<u32> = report.running.iter().map(|p| p.pid).collect();
    assert!(
        running_pids.contains(&leader_pid) && running_pids.contains(&gc_pid),
        "expected leader {leader_pid} and grandchild {gc_pid} in {running_pids:?}"
    );
    // Sweep never signals: both leader and grandchild remain alive.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(process_exists(leader_pid), Some(true));
    assert_eq!(process_exists(gc_pid), Some(true));

    // Terminate the child tree; the named Job Object closes and disappears.
    child.kill_tree().expect("kill_tree");
    let _ = child.wait().await.expect("wait");
    wait_for_pid_gone("leader", leader_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;

    // Recheck sees `ERROR_FILE_NOT_FOUND` on the named job and proves cessation.
    let after = second_reg.recheck();
    assert!(!after.may_be_alive(), "{after:?}");
    assert_eq!(after.stale, 1);
    assert!(
        after.gone.iter().any(|&(pid, _)| pid == leader_pid),
        "expected cessation proof for {leader_pid} in {:?}",
        after.gone
    );
}

#[tokio::test]
async fn outer_job_attribute_contains_and_terminates_children() {
    let outer = JobHandle::create(None).expect("create outer job");
    let outer_handle = Arc::new(outer.into_owned_handle());
    let sup = Supervisor::with_outer_job(SupervisorConfig::default(), Arc::clone(&outer_handle));

    let mut child = sup.spawn(helper_spec("grandchild-wait")).expect("spawn");
    let leader_pid = child.pid();
    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    let gc_pid: u32 = read_tagged_line(&mut reader, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild pid");

    // Verify nested-job membership on the outer job before terminating it.
    {
        use std::os::windows::io::{AsHandle as _, AsRawHandle as _};
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;
        let members = JobHandle::query_handle_process_ids(outer_handle.as_handle())
            .expect("query outer job process ids");
        assert!(
            members.contains(&leader_pid) && members.contains(&gc_pid),
            "expected leader {leader_pid} and grandchild {gc_pid} in outer job {members:?}"
        );
        // SAFETY: `outer_handle` is a valid owned Job Object handle.
        let ok = unsafe { TerminateJobObject(outer_handle.as_raw_handle().cast(), 9) };
        assert_ne!(ok, 0, "TerminateJobObject on outer job failed");
    }

    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("wait timed out")
        .expect("wait");
    assert_eq!(ExitKind::from_status(status), ExitKind::Code(9));
    wait_for_pid_gone("leader", leader_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn env_policy_and_case_insensitive_removals_apply_to_spawned_child() {
    let sup = Supervisor::new();
    let removals = RwLock::new(BTreeSet::from([
        "fleet_drop".to_owned(),
        "fleet_protected".to_owned(),
    ]));
    let spec = helper_spec("print-env")
        .env(
            EnvPolicy::inherit()
                .set(HELPER_ENV, "print-env")
                .set("FLEET_KEEP", "kept")
                .set("FLEET_DROP", "removed")
                .set("FLEET_PROTECTED", "shielded"),
        )
        .stdin(StdioMode::Null);
    let mut child = sup
        .spawn_with_env_removals(spec, Some(&removals), &["FLEET_PROTECTED"])
        .expect("spawn print-env");
    assert_eq!(child.removal_generation(), 2);

    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    assert_eq!(
        read_tagged_line(&mut reader, "ENV:").await,
        "FLEET_KEEP=kept"
    );
    assert_eq!(
        read_tagged_line(&mut reader, "ENV:").await,
        "FLEET_DROP=<missing>"
    );
    assert_eq!(
        read_tagged_line(&mut reader, "ENV:").await,
        "FLEET_PROTECTED=shielded"
    );
    let status = child.wait().await.expect("wait");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);
}

#[tokio::test]
async fn bare_program_resolves_only_against_effective_child_path() {
    let dir = tempfile::tempdir().expect("tempdir");
    let custom_bin = dir.path().join("custom_where.exe");
    let system_where = std::path::Path::new(r"C:\Windows\System32\where.exe");
    std::fs::copy(system_where, &custom_bin).expect("copy where.exe");

    let sup = Supervisor::new();

    // Clean env with custom PATH resolves the bare name from that directory.
    let ok_child = sup
        .spawn(
            SpawnSpec::new("custom_where")
                .arg("custom_where.exe")
                .env(EnvPolicy::clean().set("PATH", dir.path()))
                .stdin(StdioMode::Null)
                .stdout(StdioMode::Null),
        )
        .expect("spawn from custom child PATH");
    let status = ok_child.wait().await.expect("wait custom_where");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);

    // Clean env without PATH refuses to fall back to the parent's PATH.
    let err = sup
        .spawn(
            SpawnSpec::new("where")
                .arg("where")
                .env(EnvPolicy::clean())
                .stdin(StdioMode::Null)
                .stdout(StdioMode::Null),
        )
        .expect_err("clean env must not fall back to parent PATH");
    assert!(
        matches!(err, crate::ProcError::Spawn { ref source, .. } if source.kind() == std::io::ErrorKind::NotFound),
        "unexpected error: {err:?}"
    );

    // Clean env without PATH also refuses to resolve a bare name from `cwd`.
    let err = sup
        .spawn(
            SpawnSpec::new("custom_where")
                .cwd(dir.path())
                .env(EnvPolicy::clean())
                .stdin(StdioMode::Null)
                .stdout(StdioMode::Null),
        )
        .expect_err("bare program must not resolve against cwd");
    assert!(
        matches!(err, crate::ProcError::Spawn { ref source, .. } if source.kind() == std::io::ErrorKind::NotFound),
        "unexpected error: {err:?}"
    );
}
