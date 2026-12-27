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
    let (fleet, _stub) = signed_in_person();
    let help = fleet.ok(&["remote", "messaging", "--help"]);
    assert!(help.contains("Starting limits"));
    let initial = fleet.json(&["remote", "messaging"]);
    assert_eq!(initial["master"], true);
    assert_eq!(
        initial["channels"]["slack"]["permission_mode"], "ask",
        "Initial Slack mode"
    );
    assert_eq!(initial, fleet.json(&["remote", "messaging", "show"]));
    let tree = fleet_core::WorktreeId::new().to_string();
    let slack = ["remote", "messaging", "channel", "slack"];
    let help_mode = fleet.ok(&[&slack[..], &["--help"]].concat());
    let words = help_mode.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(words.contains("run any command with your account"));
    for options in [
        &[][..],
        &["--worktree", tree.as_str(), "--clear-worktree"],
        &["--clear-model", "--model", "chat"],
        &["--permission-mode", "plan"],
        &["--permission-mode", "full_access", "--enabled", "on"],
    ] {
        let invalid = fleet.output(&[&slack[..], options].concat());
        assert_eq!(invalid.status.code(), Some(2));
    }
    fleet.json(&[&slack[..], &["--enabled", "on", "--worktree", &tree]].concat());
    fleet.json(&[&slack[..], &["--permission-mode", "accept_edits"]].concat());
    let updated = fleet.json(&[&slack[..], &["--model", "chat\nmodel"]].concat());
    assert_eq!(
        updated["channels"]["slack"],
        json!({"enabled": true, "worktree": tree, "model": "chat\nmodel", "permission_mode":"accept_edits"})
    );
    let show = || fleet.ok(&["remote", "messaging", "show"]);
    let disabled = show();
    assert!(disabled.contains("SAVED_MODE"));
    assert!(disabled.contains("accept_edits"));
    assert!(disabled.contains("Slack level in force: ask"));
    fleet.json(&["remote", "enable"]);
    assert!(show().contains("Slack level in force: accept_edits"));
    let off = fleet.json(&["remote", "messaging", "master", "off"]);
    assert_eq!(off["master"], false);
    assert_eq!(off["channels"], updated["channels"]);
    let text = fleet.ok(&["remote", "messaging"]);
    assert!(text.contains("master: off"));
    assert!(text.contains("Slack level in force: ask"));
    for output in [&help, &text] {
        let output = output.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(output.contains("kill switch: ON by default"));
        assert!(output.contains("enables nothing by itself"));
        assert!(output.contains("stops every channel at once when OFF"));
        assert!(output.contains("ON again resumes channels"));
    }
    assert!(text.lines().any(|line| {
        line.split_whitespace()
            .eq(["slack", "on", &tree, "chat?model", "accept_edits"])
    }));
    for service in ["telegram", "discord"] {
        let row = text.lines().find(|line| line.starts_with(service)).unwrap();
        assert!(
            row.split_whitespace().eq([service, "off", "-", "-", "-"]),
            "Non-Slack mode"
        );
    }
    assert_eq!(
        fleet.json(&["remote", "messaging", "master", "on"]),
        updated
    );
    fleet.json(&[&slack[..], &["--enabled", "off"]].concat());
    assert!(show().contains("Slack level in force: ask"));
    fleet.json(&[&slack[..], &["--enabled", "on"]].concat());
    let no_model = fleet.json(&[&slack[..], &["--clear-model"]].concat());
    assert_eq!(
        no_model["channels"]["slack"],
        json!({"enabled": true, "worktree": tree, "model": null, "permission_mode":"accept_edits"})
    );
    let no_tree = fleet.json(&[&slack[..], &["--clear-worktree"]].concat());
    assert_eq!(
        no_tree["channels"]["slack"],
        json!({"enabled": true, "worktree": null, "model": null, "permission_mode":"accept_edits"})
    );
    assert_eq!(fleet.json(&["remote", "messaging", "show"]), no_tree);
    assert!(show().contains("Slack level in force: ask"));
    fleet.json(&[&slack[..], &["--worktree", &tree]].concat());
    assert!(show().contains("Slack level in force: accept_edits"));
    fleet.json(&["canopy", "logout", "--force"]);
    assert!(show().contains("Slack level in force: ask"));
}

const RUNNING: &str = "Work that already runs goes on. Stop it by hand if you do not want that.";
const PRICE: &str = "After you raise this level, Fleet continues interrupted work by itself on this computer only while the Slack level is Full Access. Else you send a message to go on. An old Slack link of an earlier account can stop automatic continues on this computer, and today there is no way to remove it.";

#[test]
fn messaging_at_ask_omits_the_running_work_notice() {
    let (fleet, _stub) = signed_in_person();
    fleet.json(&["remote", "enable"]);
    fleet.json(&["remote", "messaging", "channel", "slack", "--enabled", "on"]);
    check_switch_off_notice(&fleet, false);
}

fn check_switch_off_notice(fleet: &Fleet, raised: bool) {
    for args in [
        &[
            "remote",
            "messaging",
            "channel",
            "slack",
            "--enabled",
            "off",
        ][..],
        &["remote", "messaging", "master", "off"],
        &["remote", "disable", "--json"],
        &["canopy", "logout", "--force", "--json"],
    ] {
        let result = fleet.output(args);
        assert!(result.status.success(), "{args:?}");
        let stdout = String::from_utf8(result.stdout).unwrap();
        let stderr = String::from_utf8(result.stderr).unwrap();
        if args.contains(&"--json") {
            assert!(serde_json::from_str::<Value>(&stdout).is_ok());
            assert!(!stdout.contains(RUNNING));
            assert_eq!(stderr.contains(RUNNING), raised, "{args:?}");
        } else {
            assert_eq!(stdout.contains(RUNNING), raised, "{args:?}");
            assert!(!stderr.contains(RUNNING));
        }
    }
}

#[test]
fn messaging_raise_names_who_gets_the_level() {
    let (fleet, _stub) = signed_in_person();
    let slack = ["remote", "messaging", "channel", "slack"];
    let warning = "Everyone who can start a turn from your Slack channel gets this level. After a restart of Fleet, a message that was being sent can run a second time.";
    let mut expected = fleet.json(&["remote", "messaging"]);
    for (mode, advice) in [
        ("accept_edits", PRICE),
        ("full_access", PRICE),
        ("accept_edits", RUNNING),
        ("ask", RUNNING),
    ] {
        let args = [&slack[..], &["--permission-mode", mode, "--json"]].concat();
        let result = fleet.output(&args);
        assert!(result.status.success());
        expected["channels"]["slack"]["permission_mode"] = mode.into();
        let settings: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(settings, expected);
        let stderr = String::from_utf8(result.stderr).unwrap();
        let message = if mode == "ask" {
            format!("{advice}\n")
        } else if advice == PRICE {
            format!("{PRICE}\n{warning}\n")
        } else {
            format!("{PRICE}\n{warning}\n{advice}\n")
        };
        assert_eq!(stderr, message, "JSON warning: {mode}");
    }
    let at_ask = fleet.output(&[&slack[..], &["--permission-mode", "ask", "--json"]].concat());
    assert!(at_ask.status.success() && at_ask.stderr.is_empty());
    let output = fleet.ok(&[&slack[..], &["--permission-mode", "full_access"]].concat());
    assert!(output.contains(warning), "Slack raise warning");
    assert!(output.starts_with(PRICE));
    let edit = fleet.output(&[&slack[..], &["--model", "small", "--json"]].concat());
    assert!(edit.status.success() && edit.stderr.is_empty());
    let help = fleet.ok(&[&slack[..], &["--help"]].concat());
    let words = help.split_whitespace().collect::<Vec<_>>().join(" ");
    assert_eq!(words.matches(warning).count(), 2);
    assert!(words.contains(PRICE));
    check_switch_off_notice(&fleet, true);
}

#[test]
fn messaging_refuses_a_raise_without_sign_in() {
    let fleet = Fleet::new_as_person();
    let slack = ["remote", "messaging", "channel", "slack"];
    let change = |mode| [&slack[..], &["--permission-mode", mode]].concat();
    let result = fleet.output(&change("full_access"));
    assert_eq!(result.status.code(), Some(1), "Signed-out raise");
    assert_eq!(String::from_utf8_lossy(&result.stdout).trim(), PRICE);
    assert!(String::from_utf8_lossy(&result.stderr).contains("Sign in to Canopy"));
    let mut args = change("full_access");
    args.push("--json");
    let refused = fleet.output(&args);
    assert_eq!(refused.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&refused.stderr).trim(), PRICE);
    let settings = fleet.json(&change("ask"));
    assert_eq!(settings["channels"]["slack"]["permission_mode"], "ask");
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

fn signed_in_person() -> (Fleet, CanopyStub) {
    let home = Fleet::temp_home();
    let stub = CanopyStub::new();
    std::fs::write(
        home.path().join("config.toml"),
        format!(
            "[canopy]\norigin = {}\n",
            serde_json::to_string(&stub.origin).unwrap()
        ),
    )
    .unwrap();
    let fleet = Fleet::person_in(home);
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
    (fleet, stub)
}

#[test]
fn pair_json_prints_link_first_and_eof_or_ctrl_c_closes_window() {
    let (fleet, _stub) = signed_in_person();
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
