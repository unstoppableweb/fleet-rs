use fleet_client::Paths;
use rustix::fs::{FlockOperation, flock};
use serde_json::{Value, json};

use super::daemon_guard::pids_for_home;
use super::fleet::Fleet;

const MESSAGE: &str = "fleetd is not running and starting it is disabled";

fn assert_no_daemon(fleet: &Fleet) {
    let paths = Paths::new(fleet.home.path());
    assert!(!paths.socket.exists());
    assert!(!paths.discovery.exists());
    assert!(!paths.run_dir.join("starting.json").exists());
    assert_eq!(pids_for_home(&paths.home), [] as [rustix::process::Pid; 0]);
}

fn assert_missing(fleet: &Fleet, args: &[&str]) {
    let mut command = vec!["--no-start", "--json"];
    command.extend_from_slice(args);
    let out = fleet.output(&command);
    assert_no_daemon(fleet);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    assert_eq!(out.stdout, b"");
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({"code": "daemon_not_running", "message": MESSAGE})
    );
}

fn hold_instance_lock(fleet: &Fleet, operation: FlockOperation) -> std::fs::File {
    let paths = Paths::new(fleet.home.path());
    std::fs::create_dir(&paths.run_dir).unwrap();
    let lock = std::fs::File::create(paths.run_dir.join("fleetd.lock")).unwrap();
    flock(&lock, operation).unwrap();
    lock
}

#[test]
fn flag_refuses_to_start_daemon() {
    let fleet = Fleet::new();
    let id = fleet_core::SessionId::new().to_string();
    let out = fleet
        .cmd(&["session", "show", &id, "--no-start"])
        .output()
        .unwrap();
    assert_no_daemon(&fleet);
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "");
    assert_eq!(
        String::from_utf8(out.stderr).unwrap(),
        format!("fleet: {MESSAGE}\n")
    );
}

#[test]
fn no_start_keeps_session_home_advice() {
    let fleet = Fleet::new();
    let out = fleet
        .cmd(&["session", "ls", "--no-start", "--json"])
        .env("FLEET_SESSION_HOME", fleet.home.path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let error: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(error["code"], "daemon_not_running");
    let text = error["message"].as_str().unwrap();
    assert!(text.contains("the person must start Fleet"), "{text}");
}

#[test]
fn env_refuses_to_start_daemon() {
    let fleet = Fleet::new();
    let id = fleet_core::SessionId::new().to_string();
    let out = fleet
        .cmd(&["session", "send", &id, "hello"])
        .env("FLEET_NO_START", "1")
        .output()
        .unwrap();
    assert_no_daemon(&fleet);
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "");
    assert_eq!(
        String::from_utf8(out.stderr).unwrap(),
        format!("fleet: {MESSAGE}\n")
    );
}

#[test]
fn json_error_and_default_autostart() {
    let fleet = Fleet::new();
    let out = fleet.output(&["--no-start", "--json", "session", "ls"]);
    assert_no_daemon(&fleet);
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "");
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({"code": "daemon_not_running", "message": MESSAGE})
    );

    let out = fleet.cmd(&["--json", "session", "ls"]).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(fleet.daemon_pid().is_some());
    assert_eq!(fleet.json(&["--no-start", "session", "ls"]), json!([]));
}

#[test]
fn held_instance_lock_is_not_no_daemon() {
    let fleet = Fleet::new();
    let _lock = hold_instance_lock(&fleet, FlockOperation::LockExclusive);
    let out = fleet
        .cmd(&["--no-start", "session", "ls"])
        .env("FLEET_SPAWN_TIMEOUT", "1")
        .output()
        .unwrap();
    assert_no_daemon(&fleet);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("fleetd is not accepting connections"),
        "{stderr}"
    );
}

#[test]
fn remote_reports_missing_daemon() {
    assert_missing(&Fleet::new(), &["remote"]);
}

#[test]
fn session_tools_report_missing_daemon() {
    let fleet = Fleet::new();
    for args in [
        &["run", "tool", "fleet_sessions"][..],
        &["run", "mcp"],
        &["run", "mcp", "docs", "get"],
    ] {
        assert_missing(&fleet, args);
    }
}

#[test]
fn existing_probe_lock_is_not_a_daemon() {
    let fleet = Fleet::new();
    let _lock = hold_instance_lock(&fleet, FlockOperation::LockShared);
    assert_missing(&fleet, &["session", "ls"]);
}

#[test]
fn bench_reports_missing_private_daemon() {
    assert_missing(&Fleet::new(), &["bench", "idle"]);
}

#[test]
fn status_and_stop_keep_offline_reports() {
    let fleet = Fleet::new();
    for (command, code, report) in [
        ("status", 3, json!({"running": false})),
        ("stop", 0, json!({"stopped": false, "running": false})),
    ] {
        let out = fleet.output(&["--no-start", "--json", "daemon", command]);
        assert_eq!(out.status.code(), Some(code));
        assert_eq!(out.stderr, b"");
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stdout).unwrap(),
            report
        );
        assert_no_daemon(&fleet);
    }
}

#[test]
fn probe_rejects_symlinks_and_nonregular_files() {
    for symlink in [true, false] {
        let fleet = Fleet::new();
        let lock = fleet.home.path().join("run/fleetd.lock");
        std::fs::create_dir(lock.parent().unwrap()).unwrap();
        if symlink {
            std::os::unix::fs::symlink(fleet.home.path().join("config.toml"), lock).unwrap();
        } else {
            std::fs::create_dir(lock).unwrap();
        }
        let out = fleet.output(&["--no-start", "--json", "session", "ls"]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert_eq!(out.stdout, b"");
        assert!(String::from_utf8_lossy(&out.stderr).contains("daemon lock"));
        assert_no_daemon(&fleet);
    }
}
