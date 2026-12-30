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
fn messaging_shows_and_updates_one_channel_at_a_time() {
    let fleet = Fleet::new_as_person();
    let help = fleet.ok(&["remote", "messaging", "--help"]);
    assert!(help.contains("Starting limits"));
    let initial = fleet.json(&["remote", "messaging"]);
    assert_eq!(initial["master"], true);
    assert_eq!(initial, fleet.json(&["remote", "messaging", "show"]));
    let tree = fleet_core::WorktreeId::new().to_string();
    let slack = ["remote", "messaging", "channel", "slack"];
    for options in [
        &[][..],
        &["--worktree", tree.as_str(), "--clear-worktree"],
        &["--clear-model", "--model", "chat"],
    ] {
        let invalid = fleet.output(&[&slack[..], options].concat());
        assert_eq!(invalid.status.code(), Some(2));
    }
    fleet.json(&[&slack[..], &["--enabled", "on", "--worktree", &tree]].concat());
    let updated = fleet.json(&[&slack[..], &["--model", "chat\nmodel"]].concat());
    assert_eq!(
        updated["channels"]["slack"],
        json!({"enabled": true, "worktree": tree, "model": "chat\nmodel"})
    );
    let off = fleet.json(&["remote", "messaging", "master", "off"]);
    assert_eq!(off["master"], false);
    assert_eq!(off["channels"], updated["channels"]);
    let text = fleet.ok(&["remote", "messaging"]);
    assert!(text.contains("master: off"));
    for output in [&help, &text] {
        let output = output.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(output.contains("kill switch: ON by default"));
        assert!(output.contains("enables nothing by itself"));
        assert!(output.contains("stops every channel at once when OFF"));
        assert!(output.contains("ON again resumes channels"));
    }
    assert!(text.lines().any(|line| {
        line.split_whitespace()
            .eq(["slack", "on", &tree, "chat?model"])
    }));
    assert_eq!(
        fleet.json(&["remote", "messaging", "master", "on"]),
        updated
    );
    let no_model = fleet.json(&[&slack[..], &["--clear-model"]].concat());
    assert_eq!(
        no_model["channels"]["slack"],
        json!({"enabled": true, "worktree": tree, "model": null})
    );
    let no_tree = fleet.json(&[&slack[..], &["--clear-worktree"]].concat());
    assert_eq!(
        no_tree["channels"]["slack"],
        json!({"enabled": true, "worktree": null, "model": null})
    );
    assert_eq!(fleet.json(&["remote", "messaging", "show"]), no_tree);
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
fn unreadable_rows_are_named_and_never_shown_as_empty() {
    use fleet_store::{Store, StoreConfig, WriteCmd::PutKv};
    let fleet = Fleet::new();
    let db = Store::open(fleet.home.path().join("fleet.db"), StoreConfig::default());
    let (db, runtime) = (db.unwrap(), tokio::runtime::Runtime::new().unwrap());
    for row in ["messaging", "devices"] {
        let key = format!("remote.{row}/app.unstoppable.ai");
        let value = b"{".to_vec();
        runtime.block_on(db.write(PutKv { key, value })).unwrap();
    }
    runtime.block_on(db.close()).unwrap();
    let status = fleet.ok(&["remote"]);
    assert!(status.contains("cannot read the saved messaging and devices"));
    assert!(!status.contains("No paired devices."));
    for args in ["devices", "remove x", "messaging", "messaging master on"] {
        let args: Vec<_> = ["remote"].into_iter().chain(args.split(' ')).collect();
        assert!(fleet.fail(&args).contains("cannot read the saved"));
    }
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

    for ctrl_c in [false, true] {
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
            let pid = rustix::process::Pid::from_raw(i32::try_from(pair.id()).unwrap()).unwrap();
            rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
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
