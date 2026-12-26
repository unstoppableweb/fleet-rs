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
fn spawn_sleeper_grandchild(inherit_stderr: bool) -> std::process::Child {
    let exe = std::env::current_exe().expect("current_exe");
    let stderr = if inherit_stderr {
        std::process::Stdio::inherit()
    } else {
        std::process::Stdio::null()
    };
    std::process::Command::new(exe)
        .args(["--exact", HELPER_TEST, "--nocapture"])
        .env(HELPER_ENV, "sleep")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(stderr)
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
            let child = spawn_sleeper_grandchild(false);
            println!("GRANDCHILD_PID={}", child.id());
            std::io::stdout().flush().expect("flush stdout");
            // Keep running even if stdin closes so tests can verify hard kill.
            std::thread::sleep(Duration::from_secs(60));
        }
        "grandchild-exit" => {
            let child = spawn_sleeper_grandchild(false);
            if let Ok(pid_file) = std::env::var("FLEET_PROC_WIN_GC_PID_FILE") {
                std::fs::write(pid_file, format!("{}\n", child.id())).expect("write gc pid file");
            }
            println!("GRANDCHILD_PID={}", child.id());
            std::io::stdout().flush().expect("flush stdout");
            std::process::exit(0);
        }
        "grandchild-hold-stderr-exit" => {
            let child = spawn_sleeper_grandchild(true);
            if let Ok(pid_file) = std::env::var("FLEET_PROC_WIN_GC_PID_FILE") {
                std::fs::write(pid_file, format!("{}\n", child.id())).expect("write gc pid file");
            }
            println!("GRANDCHILD_PID={}", child.id());
            std::io::stdout().flush().expect("flush stdout");
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf);
            std::process::exit(0);
        }
        "echo-args" => {
            let args: Vec<String> = std::env::args().skip(1).collect();
            let encoded = serde_json::to_string(&args).expect("serialize argv");
            println!("ARGV_JSON={encoded}");
            std::io::stdout().flush().expect("flush stdout");
            std::process::exit(0);
        }
        "quick-stdout" => {
            println!("QUICK_OK");
            std::io::stdout().flush().expect("flush stdout");
            std::process::exit(0);
        }
        "write-marker" => {
            if let Ok(path) = std::env::var("FLEET_PROC_WIN_MARKER_FILE") {
                std::fs::write(path, b"RAN\n").expect("write marker file");
            }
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
        "print-unicode-env" => {
            for (tag, key) in [
                ("RM_1F80", "FLEET_UNI_RM_\u{1f80}"),
                ("RM_1F88", "FLEET_UNI_RM_\u{1f88}"),
                ("OVR_1F80", "FLEET_UNI_OVR_\u{1f80}"),
                ("OVR_1F88", "FLEET_UNI_OVR_\u{1f88}"),
                ("SS", "FLEET_UNI_SS"),
                ("SHARP_S", "FLEET_UNI_\u{00df}"),
                ("DROP_SS", "FLEET_UNI_DROP_SS"),
                ("DROP_SHARP_S", "FLEET_UNI_DROP_\u{00df}"),
            ] {
                let val = std::env::var(key).unwrap_or_else(|_| "<missing>".to_owned());
                println!("UENV:{tag}={val}");
            }
            std::io::stdout().flush().expect("flush stdout");
            std::process::exit(0);
        }
        "supervisor-owner" => {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("rt")
                .block_on(async {
                    let orphans = std::env::var("FLEET_PROC_WIN_ORPHAN_PATH")
                        .ok()
                        .map(|p| OrphanRegistry::open(p).expect("open orphan registry"));
                    let sup = Supervisor::with_config(SupervisorConfig {
                        orphans: orphans.clone(),
                        ..SupervisorConfig::default()
                    });
                    let mut child = sup.spawn(helper_spec("grandchild-wait")).expect("spawn");
                    let mut r = BufReader::new(child.take_stdout().expect("stdout"));
                    let gc = read_tagged_line(&mut r, "GRANDCHILD_PID=").await;
                    if let Some(reg) = &orphans {
                        reg.flush().await;
                    }
                    println!("OWNER_PIDS={} {gc}", child.pid());
                    std::io::stdout().flush().expect("flush");
                    tokio::time::sleep(Duration::from_secs(60)).await;
                });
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

    // `StdioMode::Null` on stderr discards stderr output cleanly.
    let mut null_err_child = sup
        .spawn(helper_spec("echo-and-stderr").stderr(StdioMode::Null))
        .expect("spawn null stderr");
    let mut null_err_stdin = null_err_child.take_stdin().expect("stdin");
    let mut null_err_reader = BufReader::new(null_err_child.take_stdout().expect("stdout"));
    null_err_stdin.write_all(b"quiet\n").await.expect("write");
    null_err_stdin.flush().await.expect("flush");
    assert_eq!(
        read_tagged_line(&mut null_err_reader, "ECHO:").await,
        "quiet"
    );
    drop(null_err_stdin);
    let status = null_err_child.wait().await.expect("wait null stderr");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);
    assert_eq!(null_err_child.stderr_tail(), "");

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
async fn hard_killing_supervisor_owner_terminates_leader_and_grandchild() {
    use std::os::windows::io::AsRawHandle as _;
    use windows_sys::Win32::System::Threading::TerminateProcess;

    let dir = tempfile::tempdir().expect("tempdir");
    let orphan_path = dir.path().join("children.json");
    let mut owner = std::process::Command::new(std::env::current_exe().expect("exe"))
        .args(["--exact", HELPER_TEST, "--nocapture"])
        .env(HELPER_ENV, "supervisor-owner")
        .env("FLEET_PROC_WIN_ORPHAN_PATH", &orphan_path)
        .stdout(std::process::Stdio::piped())
        .creation_flags(CREATE_NO_WINDOW)
        .spawn()
        .expect("spawn owner");
    let out = owner.stdout.take().expect("stdout");
    let mut r = BufReader::new(tokio::process::ChildStdout::from_std(out).expect("wrap"));
    let pids = read_tagged_line(&mut r, "OWNER_PIDS=").await;
    let mut parts = pids.split_whitespace();
    let leader_pid: u32 = parts.next().expect("leader").parse().expect("parse");
    let gc_pid: u32 = parts.next().expect("gc").parse().expect("parse");
    assert_eq!(process_exists(leader_pid), Some(true));
    assert_eq!(process_exists(gc_pid), Some(true));
    let before = OrphanRegistry::open(&orphan_path).expect("reopen").sweep();
    assert_eq!(before.survivors.len(), 1, "{before:?}");
    assert!(before.survivors[0].job_owned);
    assert!(before.incomplete.is_empty(), "{before:?}");
    let leader_start = before.survivors[0].start_time.expect("start_time");

    // Hard-kill the supervising process (no Drop): Windows closes its anonymous
    // KILL_ON_JOB_CLOSE handle and must terminate both leader and grandchild.
    // SAFETY: `owner` holds a valid owned process handle.
    let ok = unsafe { TerminateProcess(owner.as_raw_handle().cast(), 1) };
    assert_ne!(ok, 0);
    let _ = owner.wait().expect("reap owner");
    drop(owner);
    wait_for_pid_gone("leader", leader_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;
    let after = OrphanRegistry::open(&orphan_path).expect("reopen").sweep();
    assert!(after.survivors.is_empty(), "{after:?}");
    assert!(after.incomplete.is_empty(), "{after:?}");
    assert_eq!(after.stale, 1, "{after:?}");
    assert!(!after.may_be_alive());
    assert!(after.gone.contains(&(leader_pid, leader_start)));
}

#[tokio::test]
async fn outer_job_attribute_contains_and_terminates_children() {
    let outer = JobHandle::create().expect("create outer job");
    let outer_handle = Arc::new(outer.into_owned_handle());
    let sup = Supervisor::with_outer_job(SupervisorConfig::default(), Arc::clone(&outer_handle));

    let mut child1 = sup.spawn(helper_spec("grandchild-wait")).expect("spawn 1");
    let leader1_pid = child1.pid();
    let mut reader1 = BufReader::new(child1.take_stdout().expect("stdout 1"));
    let gc1_pid: u32 = read_tagged_line(&mut reader1, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild 1 pid");

    let mut child2 = sup.spawn(helper_spec("grandchild-wait")).expect("spawn 2");
    let leader2_pid = child2.pid();
    let mut reader2 = BufReader::new(child2.take_stdout().expect("stdout 2"));
    let gc2_pid: u32 = read_tagged_line(&mut reader2, "GRANDCHILD_PID=")
        .await
        .parse()
        .expect("parse grandchild 2 pid");

    // Verify nested-job membership on the outer job for both children before
    // terminating it.
    {
        use std::os::windows::io::{AsHandle as _, AsRawHandle as _};
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;
        let members = JobHandle::query_handle_process_ids(outer_handle.as_handle())
            .expect("query outer job process ids");
        for expected in [leader1_pid, gc1_pid, leader2_pid, gc2_pid] {
            assert!(
                members.contains(&expected),
                "expected pid {expected} in outer job {members:?}"
            );
        }
        // SAFETY: `outer_handle` is a valid owned Job Object handle.
        let ok = unsafe { TerminateJobObject(outer_handle.as_raw_handle().cast(), 9) };
        assert_ne!(ok, 0, "TerminateJobObject on outer job failed");
    }

    for child in [child1, child2] {
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .expect("wait timed out")
            .expect("wait");
        assert_eq!(ExitKind::from_status(status), ExitKind::Code(9));
    }
    wait_for_pid_gone("leader 1", leader1_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("grandchild 1", gc1_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("leader 2", leader2_pid, Duration::from_secs(5)).await;
    wait_for_pid_gone("grandchild 2", gc2_pid, Duration::from_secs(5)).await;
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
async fn unicode_ordinal_case_env_override_and_removal_apply_to_spawned_child() {
    let sup = Supervisor::new();
    let removals = RwLock::new(BTreeSet::from([
        "FLEET_UNI_RM_\u{1f88}".to_owned(),
        "FLEET_UNI_DROP_SS".to_owned(),
    ]));
    let spec = helper_spec("print-unicode-env")
        .env(
            EnvPolicy::inherit()
                .set(HELPER_ENV, "print-unicode-env")
                .set("FLEET_UNI_RM_\u{1f80}", "removed-val")
                .set("FLEET_UNI_OVR_\u{1f88}", "first")
                .set("FLEET_UNI_OVR_\u{1f80}", "second")
                .set("FLEET_UNI_SS", "ss-val")
                .set("FLEET_UNI_\u{00df}", "sharp-s-val")
                .set("FLEET_UNI_DROP_SS", "drop-ss")
                .set("FLEET_UNI_DROP_\u{00df}", "keep-sharp-s"),
        )
        .stdin(StdioMode::Null);
    let mut child = sup
        .spawn_with_env_removals(spec, Some(&removals), &[])
        .expect("spawn print-unicode-env");

    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    for expected in [
        "RM_1F80=<missing>",
        "RM_1F88=<missing>",
        "OVR_1F80=second",
        "OVR_1F88=second",
        "SS=ss-val",
        "SHARP_S=sharp-s-val",
        "DROP_SS=<missing>",
        "DROP_SHARP_S=keep-sharp-s",
    ] {
        assert_eq!(read_tagged_line(&mut reader, "UENV:").await, expected);
    }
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

#[tokio::test]
async fn batch_targets_fail_closed_and_native_exe_preserves_metacharacters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let marker = dir.path().join("should_not_exist.txt");
    let script_body = format!("@echo off\r\necho ran > \"{}\"\r\n", marker.display());
    let cmd_file = dir.path().join("shim.cmd");
    let bat_file = dir.path().join("shim_bat.bat");
    std::fs::write(&cmd_file, &script_body).expect("write .cmd");
    std::fs::write(&bat_file, &script_body).expect("write .bat");

    let sup = Supervisor::new();

    // Explicit `.cmd` and `.bat` paths (and trailing dot) fail closed with InvalidInput.
    for target in [
        cmd_file.as_os_str().to_os_string(),
        bat_file.as_os_str().to_os_string(),
        std::ffi::OsString::from(format!("{}.", cmd_file.display())),
    ] {
        let err = sup
            .spawn(
                SpawnSpec::new(target)
                    .arg("a&calc")
                    .stdin(StdioMode::Null)
                    .stdout(StdioMode::Null),
            )
            .expect_err("explicit batch target must be rejected");
        assert!(
            matches!(err, crate::ProcError::Spawn { ref source, .. } if source.kind() == std::io::ErrorKind::InvalidInput),
            "unexpected error: {err:?}"
        );
    }

    // Bare `.cmd`/`.bat` names resolved through PATH also fail closed with InvalidInput.
    for bare in ["shim", "shim.cmd", "shim_bat", "shim_bat.bat"] {
        let err = sup
            .spawn(
                SpawnSpec::new(bare)
                    .env(EnvPolicy::clean().set("PATH", dir.path()))
                    .stdin(StdioMode::Null)
                    .stdout(StdioMode::Null),
            )
            .expect_err("PATH-resolved batch target must be rejected");
        assert!(
            matches!(err, crate::ProcError::Spawn { ref source, .. } if source.kind() == std::io::ErrorKind::InvalidInput),
            "unexpected error for {bare}: {err:?}"
        );
    }
    assert!(!marker.exists(), "rejected batch script must never execute");

    // Native `.exe` launch preserves embedded quotes, backslashes, and shell
    // metacharacters literally as argv elements.
    let payloads = vec![
        "plain".to_owned(),
        String::new(),
        "two words".to_owned(),
        r#"say "hi""#.to_owned(),
        r"trailing\".to_owned(),
        r#"esc\"quote"#.to_owned(),
        "meta&pipe|caret^pct%PATH%lt<gt>".to_owned(),
    ];
    let mut spec = helper_spec("echo-args").stdin(StdioMode::Null);
    for arg in &payloads {
        spec = spec.arg(arg);
    }
    let mut child = sup.spawn(spec).expect("spawn echo-args");
    let mut reader = BufReader::new(child.take_stdout().expect("stdout"));
    let json = read_tagged_line(&mut reader, "ARGV_JSON=").await;
    let status = child.wait().await.expect("wait echo-args");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);

    let received: Vec<String> = serde_json::from_str(&json).expect("parse argv json");
    // `helper_spec` prefixes `["--exact", HELPER_TEST, "--nocapture"]`.
    assert_eq!(&received[3..], payloads.as_slice());
}

#[tokio::test]
async fn concurrent_std_spawns_do_not_inherit_supervised_pipe_handles() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::AsyncReadExt as _;

    let exe = std::env::current_exe().expect("current_exe");
    let stop = Arc::new(AtomicBool::new(false));
    let bg_stop = Arc::clone(&stop);

    // Each supervised child's output reaches EOF while other children are still running.
    let bg = std::thread::spawn(move || {
        let mut children = Vec::new();
        while !bg_stop.load(Ordering::Relaxed) {
            let child = std::process::Command::new(&exe)
                .args(["--exact", HELPER_TEST, "--nocapture"])
                .env(HELPER_ENV, "sleep")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .expect("spawn concurrent std child");
            children.push(child);
            if children.len() > 6 {
                let mut old = children.remove(0);
                let _ = old.kill();
                let _ = old.wait();
            }
        }
        for mut child in children {
            let _ = child.kill();
            let _ = child.wait();
        }
    });

    let sup = Supervisor::new();
    for iter in 0..15 {
        let mut child = sup
            .spawn(helper_spec("quick-stdout").stdin(StdioMode::Null))
            .expect("spawn supervised child");
        let mut stdout = child.take_stdout().expect("stdout");
        let mut buf = String::new();
        tokio::time::timeout(Duration::from_secs(5), stdout.read_to_string(&mut buf))
            .await
            .unwrap_or_else(|_| panic!("iter {iter}: stdout EOF stalled (leaked pipe handle)"))
            .expect("read stdout");
        assert!(buf.contains("QUICK_OK"), "iter {iter}: {buf:?}");
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap_or_else(|_| panic!("iter {iter}: child.wait stalled"))
            .expect("wait");
        assert_eq!(ExitKind::from_status(status), ExitKind::Success);
    }

    stop.store(true, Ordering::Relaxed);
    bg.join().expect("join background spawner");
}

#[test]
fn leader_reap_sweeps_grandchild_under_saturated_blocking_pool() {
    // Part 1: `max_blocking_threads(1)` saturated by the child's own quiet
    // `ChildStderr` reader while a grandchild keeps stderr open.
    let rt1 = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("build rt1");
    rt1.block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let pid_file = dir.path().join("gc1.pid");
        let sup = Supervisor::new();
        let mut child = sup
            .spawn(
                helper_spec("grandchild-hold-stderr-exit")
                    .set_env("FLEET_PROC_WIN_GC_PID_FILE", &pid_file)
                    .stdout(StdioMode::Null),
            )
            .expect("spawn");
        let stdin = child.take_stdin().expect("stdin");

        // Wait for the leader to publish the grandchild PID without using
        // Tokio's blocking pool (which `run_child`'s stderr reader occupies).
        let deadline = Instant::now() + Duration::from_secs(10);
        let gc_pid: u32 = loop {
            if let Ok(text) = std::fs::read_to_string(&pid_file)
                && text.ends_with('\n')
                && let Ok(pid) = text.trim().parse::<u32>()
            {
                break pid;
            }
            assert!(Instant::now() < deadline, "timed out waiting for gc pid");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(process_exists(gc_pid), Some(true));

        // Let the stderr reader park on the single blocking thread, then exit
        // the leader while the grandchild still holds stderr open.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(stdin);

        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("wait deadlocked behind saturated blocking pool")
            .expect("wait");
        assert_eq!(ExitKind::from_status(status), ExitKind::Success);
        wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;
        assert_eq!(sup.live_count(), 0);
    });

    // Part 2: `max_blocking_threads(1)` held externally by a parked blocking
    // task from before spawn until AFTER `child.wait()` returns.
    let rt2 = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("build rt2");
    rt2.block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let pid_file = dir.path().join("gc.pid");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        entered_rx.await.expect("blocker acquired sole slot");

        let sup = Supervisor::new();
        let child = sup
            .spawn(
                helper_spec("grandchild-exit")
                    .set_env("FLEET_PROC_WIN_GC_PID_FILE", &pid_file)
                    .stdin(StdioMode::Null)
                    .stdout(StdioMode::Null),
            )
            .expect("spawn");

        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("wait stalled while blocking pool was completely occupied")
            .expect("wait");
        assert_eq!(ExitKind::from_status(status), ExitKind::Success);

        let gc_pid: u32 = std::fs::read_to_string(&pid_file)
            .expect("read gc pid file")
            .trim()
            .parse()
            .expect("parse gc pid");
        wait_for_pid_gone("grandchild", gc_pid, Duration::from_secs(5)).await;
        assert_eq!(sup.live_count(), 0);

        let _ = release_tx.send(());
        blocker.await.expect("join blocker");
    });
}

#[tokio::test]
async fn suspended_registration_failure_terminates_child_before_execution() {
    use crate::win_job::{RegisterFailStage, last_register_fail_pid, set_register_fail_stage};

    struct ResetFailStage;
    impl Drop for ResetFailStage {
        fn drop(&mut self) {
            set_register_fail_stage(None);
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let sup = Supervisor::new();

    // Baseline: without injected failure, the child runs and writes the marker.
    let ok_marker = dir.path().join("ok.marker");
    let child = sup
        .spawn(
            helper_spec("write-marker")
                .set_env("FLEET_PROC_WIN_MARKER_FILE", &ok_marker)
                .stdin(StdioMode::Null)
                .stdout(StdioMode::Null),
        )
        .expect("baseline spawn");
    let status = child.wait().await.expect("baseline wait");
    assert_eq!(ExitKind::from_status(status), ExitKind::Success);
    assert!(ok_marker.exists(), "baseline helper must create marker");

    // Injected registration failure at each pre-resume stage terminates the
    // suspended child before any child code can execute.
    for (idx, stage) in [
        RegisterFailStage::PipeWrap,
        RegisterFailStage::LeaderNew,
        RegisterFailStage::Resume,
    ]
    .into_iter()
    .enumerate()
    {
        let marker = dir.path().join(format!("fail-{idx}.marker"));
        let reset = ResetFailStage;
        set_register_fail_stage(Some(stage));
        let err = sup
            .spawn(
                helper_spec("write-marker")
                    .set_env("FLEET_PROC_WIN_MARKER_FILE", &marker)
                    .stdin(StdioMode::Null)
                    .stdout(StdioMode::Null),
            )
            .expect_err("injected register error must fail spawn");
        let pid = last_register_fail_pid().expect("injected stage must record pid");
        drop(reset);
        assert!(
            matches!(err, crate::ProcError::Io { .. }),
            "stage {stage:?}: expected Io error, got {err:?}"
        );
        wait_for_pid_gone("suspended-child", pid, Duration::from_secs(5)).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !marker.exists(),
            "stage {stage:?}: suspended child executed before registration completed"
        );
        assert_eq!(sup.live_count(), 0, "stage {stage:?}: live count not zero");
    }
}

#[test]
#[expect(unsafe_code, reason = "verifies Win32 job access mask")]
fn named_agents_job_fails_closed_when_name_exists() {
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use windows_sys::Win32::{Foundation as wf, System::JobObjects as wj};
    let denied = std::io::ErrorKind::PermissionDenied;
    let name = format!(r"Local\fleet-agents-test-{}", std::process::id());
    let j1 = crate::create_named_agents_job(&name).expect("first");
    assert_eq!(
        crate::create_named_agents_job(&name).unwrap_err().kind(),
        denied
    );
    let wide: Vec<u16> = format!("{name}\0").encode_utf16().collect();
    let mut child = spawn_sleeper_grandchild(false);
    let (jh, ch) = (j1.as_raw_handle().cast(), child.as_raw_handle().cast());
    // SAFETY: `wide` is NUL-terminated; `jh` and `ch` are valid handles.
    unsafe {
        let qry = wj::OpenJobObjectW(0x0004, 0, wide.as_ptr());
        assert!(!qry.is_null());
        drop(OwnedHandle::from_raw_handle(qry.cast()));
        wf::SetLastError(0);
        let term = wj::OpenJobObjectW(0x0008, 0, wide.as_ptr());
        assert!(term.is_null() && wf::GetLastError() == wf::ERROR_ACCESS_DENIED);
        assert_ne!(wj::AssignProcessToJobObject(jh, ch), 0);
        assert_ne!(wj::TerminateJobObject(jh, 1), 0);
    }
    let _ = (child.wait(), j1);
    let _j2 = crate::create_agents_job().expect("own");
    assert_eq!(crate::create_agents_job().unwrap_err().kind(), denied);
}
