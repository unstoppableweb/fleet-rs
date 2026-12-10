//! Remote Control JSON and exit code contracts against a test daemon.

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::Stdio;

use serde_json::{Value, json};

use super::{CanopyStub, Fleet, collect_login, query_value};

#[test]
fn status_defaults_to_off_and_devices_are_an_array() {
    let fleet = Fleet::new();
    let status = fleet.json(&["remote", "status"]);
    assert_eq!(status["enabled"], false);
    assert!(status["name"].as_str().is_some_and(|name| !name.is_empty()));
    assert_eq!(status["state"], json!({"kind": "off"}));
    assert_eq!(status["devices"], json!([]));
    assert_eq!(status["sessions"], json!([]));
    assert_eq!(status["pairing"], json!({"pending": []}));
    assert_eq!(fleet.json(&["remote"]), status);
    assert_eq!(fleet.json(&["remote", "devices"]), json!([]));
}

#[test]
fn enable_and_disable_round_trip_json_settings() {
    let fleet = Fleet::new();
    let enabled = fleet.json(&["remote", "enable", "--name", "Test computer"]);
    assert_eq!(enabled["enabled"], true);
    assert_eq!(enabled["name"], "Test computer");
    assert_eq!(enabled["state"], json!({"kind": "signed_out"}));
    assert_eq!(fleet.json(&["remote", "status"]), enabled);

    let disabled = fleet.json(&["remote", "disable"]);
    assert_eq!(disabled["enabled"], false);
    assert_eq!(disabled["name"], "Test computer");
    assert_eq!(disabled["state"], json!({"kind": "off"}));
    assert_eq!(fleet.json(&["remote", "status"]), disabled);

    let renamed = fleet.json(&["remote", "enable"]);
    assert_eq!(renamed["name"], "Test computer");
}

#[test]
fn unknown_device_returns_exit_one_and_error_json() {
    let fleet = Fleet::new();
    let output = fleet.output(&["remote", "remove", "unknown-device", "--json"]);
    assert_eq!(output.status.code(), Some(1));
    let error: Value = serde_json::from_slice(&output.stdout).expect("parse error JSON");
    assert_eq!(
        error,
        json!({"error": "Remote device not found", "code": "not_found"})
    );
    assert_eq!(fleet.json(&["remote", "devices"]), json!([]));
}

#[test]
fn pair_requires_a_terminal_unless_json_and_a_live_host() {
    let fleet = Fleet::new();
    let output = fleet.output(&["remote", "pair"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("stdin must be a terminal"));

    // An open window requires a signed-in, enabled host.
    let output = fleet.output_with_stdin(&["remote", "pair", "--json"], b"");
    assert_eq!(output.status.code(), Some(1));
    let error: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(error["code"], "unavailable");
    assert!(
        fleet.json(&["remote"])["pairing"]
            .get("link_expires_at")
            .is_none()
    );
}

#[test]
fn pair_json_prints_link_first_and_eof_or_ctrl_c_closes_window() {
    let fleet = Fleet::new();
    let stub = CanopyStub::new();
    std::fs::write(
        fleet.home.path().join("config.toml"),
        format!(
            "[canopy]\norigin = {}\n",
            serde_json::to_string(&stub.origin).unwrap()
        ),
    )
    .unwrap();
    let mut login = fleet
        .cmd(&["canopy", "login", "--no-browser", "--json"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(login.stdout.take().unwrap());
    let mut stdin = login.stdin.take().unwrap();
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let started: Value = serde_json::from_str(&line).unwrap();
    let state = query_value(started["authorize_url"].as_str().unwrap(), "state").unwrap();
    writeln!(
        stdin,
        "{}?code=test-code&state={state}",
        started["redirect_uri"].as_str().unwrap()
    )
    .unwrap();
    stdin.flush().unwrap();
    let (status, _, _) = collect_login(login, stdout, stdin);
    assert!(status.success());
    assert_eq!(fleet.json(&["remote", "enable"])["enabled"], true);

    #[cfg(unix)]
    let modes = [false, true];
    #[cfg(not(unix))]
    let modes = [false];
    for ctrl_c in modes {
        let mut pair = fleet
            .cmd(&["remote", "pair", "--json"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let input = pair.stdin.take().unwrap();
        let mut stdout = BufReader::new(pair.stdout.take().unwrap());
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        // Do not print the link on a failed assertion. It contains a secret.
        let link: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(link.as_object().unwrap().len(), 2);
        assert!(
            link["link"]
                .as_str()
                .is_some_and(|link| link.contains("/portal/pair#"))
        );
        assert!(link["expires_at"].is_i64());
        let open = fleet.json(&["remote"]);
        assert_eq!(open["pairing"]["link_expires_at"], link["expires_at"]);
        let text = fleet.ok(&["remote"]);
        assert!(text.contains("link open until "));
        assert!(!text.contains("secret="));
        if ctrl_c {
            #[cfg(unix)]
            {
                let pid =
                    rustix::process::Pid::from_raw(i32::try_from(pair.id()).unwrap()).unwrap();
                rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
            }
            #[cfg(not(unix))]
            drop(input);
        } else {
            drop(input);
        }
        let output = pair.wait_with_output().unwrap();
        assert!(output.status.success());
        line.clear();
        stdout.read_line(&mut line).unwrap();
        assert!(line.is_empty(), "Closing pair produces no decision line");
        assert!(output.stderr.is_empty(), "Pairing wrote to stderr.");
        assert!(
            fleet.json(&["remote"])["pairing"]
                .get("link_expires_at")
                .is_none()
        );
    }
}
