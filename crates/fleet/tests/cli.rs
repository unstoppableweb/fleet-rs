//! End-to-end tests of the `fleet` binary against a real `fleetd` in a
//! temporary `FLEET_HOME`.
//!
//! The daemon binary must be built first (`cargo build -p fleetd`, same
//! `CARGO_TARGET_DIR`). It is found via, in order: `$FLEETD_BIN`;
//! `$CARGO_TARGET_DIR/debug/fleetd`; next to the `fleet` binary under test.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use tempfile::TempDir;

#[path = "../../../tests/support/daemon.rs"]
mod daemon_guard;

#[path = "../../../tests/support/mcp_tools.rs"]
mod expected_tools;
#[path = "cli/fleet.rs"]
mod fleet;
#[path = "cli/mcp_stdio.rs"]
mod mcp_stdio;
#[path = "cli/no_start.rs"]
mod no_start;
#[path = "cli/remote.rs"]
mod remote;
#[path = "cli/run_ext.rs"]
mod run_ext;
#[path = "cli/skill_drift.rs"]
mod skill_drift;
#[cfg(unix)]
#[path = "fixtures/steer_agent.rs"]
mod steer_agent;

use daemon_guard::ChildGuard;
use fleet::{Fleet, bench, fleetd_bin, metric, own_daemon};
#[cfg(unix)]
use steer_agent::install_steering_fixture;

#[test]
fn run_gh_pr_view_usage_and_offline() {
    let fleet = Fleet::new();
    let args = ["run", "gh", "pr", "view", "42", "-R", "acme/widgets"];
    let invoke = |extra: &[&str]| fleet.output(&[&args[..], extra].concat());
    let help = invoke(&["--help"]);
    let help = String::from_utf8_lossy(&help.stdout)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(help.contains(
        "This works only in Claude sessions now. Support for Codex and ACP sessions comes later."
    ));
    assert!(help.contains("Windows sessions are refused"));
    assert!(help.contains("any repository the daemon GitHub account can read"));
    assert!(help.contains("input from outside this computer"));
    assert!(help.contains("before the first reply byte"));
    for extra in [&["--json", "title"][..], &["--no-start", "--json", "title"]] {
        let offline = invoke(extra);
        assert_eq!(offline.status.code(), Some(70));
        assert_eq!(offline.stdout, b"");
    }
    assert!(fleet.daemon_pid().is_none());
    let unknown = invoke(&["--json", "title,body"]);
    assert_eq!(unknown.status.code(), Some(2));
    let error = String::from_utf8_lossy(&unknown.stderr);
    for field in "number,state,isDraft,headRefOid,baseRefName,mergeable,mergeStateStatus,mergeCommit,statusCheckRollup,url,title".split(',') {
        assert!(error.contains(field), "missing {field}: {error}");
    }
    for extra in [&[][..], &["title"], &["--json", "title", "-q", ".title"]] {
        assert_eq!(invoke(extra).status.code(), Some(2));
    }
}

#[test]
fn run_mcp_compat() {
    let fleet = Fleet::new();
    let offline = fleet.output(&["run", "mcp", "--json"]);
    assert_eq!(offline.status.code(), Some(1));
    assert_eq!(offline.stdout, b"");
    assert!(String::from_utf8_lossy(&offline.stderr).contains("unavailable"));
    assert_eq!(fleet.output(&["run", "mcp", "docs"]).status.code(), Some(2));
    let args = ["run", "mcp", "docs", "get"];
    assert_eq!(fleet.output(&args).status.code(), Some(1));
    for input in ["[]", "null", "{fixture-detail"] {
        let output = fleet.output(&["run", "mcp", "docs", "get", input]);
        assert_eq!(output.status.code(), Some(1));
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("JSON object"));
        assert!(!error.contains("fixture-detail"));
    }
    let input = vec![b' '; fleet_harness::managed_mcp::MAX_MANAGED_MCP_LINE + 1];
    let output = fleet.output_with_stdin(&["run", "mcp", "docs", "get", "-"], &input);
    assert!(String::from_utf8_lossy(&output.stderr).contains("exceeds the limit"));
    assert!(fleet.daemon_pid().is_none());
}

#[tokio::test]
async fn run_gh_pr_view_output() {
    use fleet_protocol::{ErrorCode, ProtoError, RequestBody};
    use serde_json::json;

    let args = [
        "run",
        "gh",
        "pr",
        "view",
        "42",
        "--json",
        "title,mergeCommit",
        "-R",
        "acme/widgets",
    ];
    let request = RequestBody::GithubPrView {
        repo: "acme/widgets".into(),
        number: 42,
        fields: vec!["title".into(), "mergeCommit".into()],
    };
    let object = json!({"headRefOid":"a".repeat(40),"title":"New title", "mergeCommit":null});
    let read = |data: Value| json!({"ok":{"type":"github_read","data":data}});
    let external_refusal = "This chat has input from outside this computer, so Fleet does not lend its GitHub access here. Ask the person to start a new chat in the Fleet app for GitHub work.";
    for (reply, code, expected, hidden) in [
        (
            read(json!({"kind":"view","login":"fixture-reader","fields":object})),
            0,
            None,
            None,
        ),
        (
            read(json!({"kind":"quota","retry_at":1_700_000_000_000_i64})),
            75,
            Some("22:13:20 UTC"),
            None,
        ),
        (read(json!({"kind":"head_changed"})), 76, None, None),
        (
            json!({"err":ProtoError::new(ErrorCode::Unauthorized,"hidden-detail")}),
            70,
            Some(
                "This works only in Claude sessions now. Support for Codex and ACP sessions comes later.",
            ),
            Some("hidden-detail"),
        ),
        (
            json!({"err":ProtoError::new(ErrorCode::Unavailable,external_refusal)}),
            70,
            Some("Cannot read the pull request."),
            Some(external_refusal),
        ),
        (
            json!({"err":ProtoError::new(ErrorCode::Unauthorized,external_refusal)}),
            70,
            Some(external_refusal),
            Some("Cannot read the pull request."),
        ),
    ] {
        let output = run_scripted_cli(&args, [(request.clone(), reply)]).await;
        assert_eq!(output.status.code(), Some(code));
        let stderr = String::from_utf8_lossy(&output.stderr);
        if code == 0 {
            assert!(stderr.contains("fixture-reader"));
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                object
            );
        } else {
            assert_eq!(output.stdout, b"");
            assert_ne!(output.stderr, b"");
            if let Some(expected) = expected {
                assert!(stderr.contains(expected), "{stderr}");
            }
            if let Some(hidden) = hidden {
                assert!(!stderr.contains(hidden), "{stderr}");
            }
        }
    }
}

#[test]
fn run_background_cmd_wrong_timeout_is_a_usage_error() {
    let fleet = Fleet::new();
    for value in ["soon", "0m", "5h"] {
        let args = ["run", "background-cmd", "--timeout", value, "--", "true"];
        let output = fleet.output(&args);
        assert_eq!(output.status.code(), Some(2), "{value}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("--timeout"), "{error}");
    }
    assert!(fleet.daemon_pid().is_none());
}

#[tokio::test]
async fn run_background_cmd_output() {
    use fleet_protocol::{RequestBody, request::BackgroundCommand};
    use serde_json::json;

    let start = BackgroundCommand::Start {
        argv: vec!["make".into(), "test".into()],
        cwd: std::env::current_dir().unwrap(),
        path: std::env::var("PATH").ok(),
        timeout: Some(std::time::Duration::from_hours(2)),
    };
    let (get, stop) = (BackgroundCommand::Get, BackgroundCommand::Stop);
    let exited = json!({"exited": 7});
    for (args, request, status) in [
        ("--timeout 2h -- make test", start, exited.clone()),
        ("--get j1", get("j1".into()), exited.clone()),
        ("--stop j1", stop("j1".into()), exited),
        ("--stop j1", stop("j1".into()), json!("running")),
    ] {
        let running = status == "running";
        let stdout = if running { "" } else { "done" };
        let job = json!({"id": "j1", "status": status, "stdout": stdout, "stderr": "",
            "stdout_cut": false, "stderr_cut": false});
        let reply = json!({"ok": {"type": "background_job", "data": job}});
        let request = RequestBody::BackgroundCommand(request);
        let mut args: Vec<_> = ["run", "background-cmd"]
            .into_iter()
            .chain(args.split(' '))
            .collect();
        let output = run_scripted_cli(&args, [(request.clone(), reply.clone())]).await;
        assert_eq!(output.status.code(), Some(0));
        let text = String::from_utf8_lossy(&output.stdout);
        let line = if running {
            "j1 Stop requested"
        } else {
            "j1 Exited(7)"
        };
        assert_eq!(text.lines().next(), Some(line), "{text}");
        assert_eq!(text.contains("stdout: \"done\""), !running);

        args.insert(0, "--json");
        let output = run_scripted_cli(&args, [(request, reply)]).await;
        assert_eq!(output.status.code(), Some(0));
        let mut expected = job;
        if running {
            expected["stop_requested"] = json!(true);
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            expected
        );
    }
    // The daemon takes the request and goes away without an answer.
    let lost = run_with_scripted_daemon(
        &["--json", "run", "background-cmd", "--", "true"],
        fleet_protocol::Manifest::current(),
        async |mut command| command.output().await.unwrap(),
        async |mut peer, _| drop(futures::StreamExt::next(&mut peer).await),
    );
    let lost = lost.await;
    assert_eq!(lost.status.code(), Some(1));
    let error: Value = serde_json::from_slice(&lost.stderr).unwrap();
    assert_eq!(error["code"], "unknown", "{error}");
    let text = error["message"].as_str().unwrap();
    assert!(text.contains("may have started. Do not retry"), "{text}");
}

#[tokio::test]
async fn run_mcp_call_io() {
    use fleet_protocol::{ErrorCode, Manifest, ProtoError, RequestBody};
    use serde_json::json;
    use tokio::io::AsyncWriteExt as _;

    let request = |arguments: Value| -> RequestBody {
        serde_json::from_value(json!({"method":"call_session_mcp_tool","params":{
            "server":"docs","tool":"get","arguments":arguments
        }}))
        .unwrap()
    };
    for (input, status) in [(None, 0), (Some("-"), 1), (Some(r#"{"count":2}"#), 0)] {
        let mut args = vec!["run", "mcp", "docs", "get"];
        args.extend(input);
        let mut data = json!({"content":[{"type":"text","text":"done"}]});
        if status == 1 {
            data["isError"] = json!(true);
            data["structuredContent"] = json!({"count":0});
        }
        let arguments = if input.is_some() {
            json!({"count":2})
        } else {
            json!({})
        };
        let reply = json!({"ok":{"type":"session_mcp_tool_result","data":data}});
        let output = run_with_contract_daemon(
            &args,
            Manifest::current(),
            [(request(arguments), reply)],
            async |mut command| {
                if input != Some("-") {
                    return command.output().await.unwrap();
                }
                let mut child = command
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap();
                child
                    .stdin
                    .take()
                    .unwrap()
                    .write_all(br#"{"count":2}"#)
                    .await
                    .unwrap();
                child.wait_with_output().await.unwrap()
            },
        )
        .await;
        assert_eq!(output.status.code(), Some(status));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            data
        );
        assert_eq!(output.stderr, b"");
    }
    for (code, expected) in [
        (ErrorCode::InvalidRequest, "invalid managed MCP payload"),
        (
            ErrorCode::Timeout,
            "managed MCP call timed out. The tool may have run.",
        ),
        (
            ErrorCode::Unavailable,
            "unavailable: cannot call managed MCP tool",
        ),
    ] {
        let reply = json!({"err":ProtoError::new(code, "fixture-detail")});
        let output = run_scripted_cli(
            &["run", "mcp", "docs", "get", "--json"],
            [(request(json!({})), reply)],
        )
        .await;
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stdout, b"");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr).unwrap(),
            json!({"code": code, "message": expected})
        );
    }
}

#[test]
fn daemon_job_refuses_nested_fleet_before_connecting() {
    let fleet = Fleet::new();
    let output = fleet
        .cmd(&["--json", "status"])
        .env("FLEET_BACKGROUND_JOB", "1")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    assert!(String::from_utf8_lossy(&output.stderr).contains("no session credential"));
    assert!(fleet.daemon_pid().is_none());
}

#[test]
fn run_tool_does_not_start_daemon() {
    let fleet = Fleet::new();
    let output = fleet.output(&["run", "tool", "fleet_sessions"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("daemon is not running"));
    assert!(fleet.daemon_pid().is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn run_mcp_io() {
    use fleet_protocol::{ErrorCode, ProtoError, RequestBody};
    use serde_json::json;

    let mut old = fleet_protocol::Manifest::current();
    old.methods
        .retain(|name| name != "list_session_mcp_servers");
    let missing = run_with_contract_daemon(&["run", "mcp"], old, [], async |mut command| {
        command.output().await.unwrap()
    })
    .await;
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(missing.stdout, b"");
    assert!(String::from_utf8_lossy(&missing.stderr).contains("unavailable"));
    let limit = fleet_core::plugins::MAX_ENABLED_MCP_SERVERS;
    for count in [limit, limit + 1] {
        let servers: Vec<_> = (0..count)
            .map(|index| json!({"name":format!("server-{index:02}"),"readiness":"configured"}))
            .collect();
        let data = json!({"servers":servers});
        let reply = json!({"ok":{"type":"session_mcp_servers","data":data}});
        let output = run_scripted_cli(
            &["run", "mcp"],
            [(RequestBody::ListSessionMcpServers, reply)],
        )
        .await;
        if count == limit {
            assert!(output.status.success());
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                data
            );
        } else {
            assert_eq!(output.status.code(), Some(1));
            assert_eq!(output.stdout, b"");
            assert!(String::from_utf8_lossy(&output.stderr).contains("unavailable"));
        }
    }
    let data = json!({"servers":[{"name":"docs","readiness":"needs_value"}]});
    for args in [&["run", "mcp"][..], &["run", "mcp", "--json"]] {
        let reply = json!({"ok":{"type":"session_mcp_servers","data":data}});
        let output = run_scripted_cli(args, [(RequestBody::ListSessionMcpServers, reply)]).await;
        assert_eq!(output.status.code(), Some(0));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            data
        );
        for (code, expected) in [
            (ErrorCode::Unauthorized, "refused"),
            (ErrorCode::Timeout, "unavailable"),
            (ErrorCode::Unavailable, "unavailable"),
        ] {
            let reply = json!({"err":ProtoError::new(code, "fixture-detail")});
            let output =
                run_scripted_cli(args, [(RequestBody::ListSessionMcpServers, reply)]).await;
            assert_eq!(output.status.code(), Some(1));
            assert_eq!(output.stdout, b"");
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(error.contains(expected));
            assert!(!error.contains("fixture-detail"));
            if args.contains(&"--json") {
                let error: Value = serde_json::from_str(&error).unwrap();
                assert_eq!(error["code"], json!(code), "{error}");
            }
        }
    }
    // No answer: the command stops at its own limit of 5 seconds.
    let silent = run_with_scripted_daemon(
        &["run", "mcp", "--json"],
        fleet_protocol::Manifest::current(),
        async |mut command| command.output().await.unwrap(),
        async |mut peer, _| while let Some(Ok(_)) = futures::StreamExt::next(&mut peer).await {},
    )
    .await;
    assert_eq!(silent.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&silent.stderr).unwrap(),
        json!({"code": "timeout", "message": "unavailable: cannot list managed MCP servers"})
    );
}

#[tokio::test]
async fn run_tool_rejects_oversized_stdin_before_eof() {
    use tokio::io::AsyncWriteExt as _;

    let fleet = Fleet::new();
    let arguments = ["run", "tool", "fleet_sessions", "-"];
    let mut input = vec![b' '; fleet_protocol::MAX_FRAME_LEN];
    input[..2].copy_from_slice(b"{}");
    let output = fleet.output_with_stdin(&arguments, &input);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("daemon is not running"));
    input.push(b' ');

    let mut child = tokio::process::Command::from(fleet.cmd(&arguments))
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let output = tokio::time::timeout(Duration::from_secs(10), async {
        stdin.write_all(&input).await.unwrap();
        child.wait_with_output().await.unwrap()
    })
    .await
    .expect("oversized stdin must be refused before EOF");
    drop(stdin);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("stdin exceeds the limit"));
}

#[tokio::test]
async fn run_tool_on_old_daemon_does_not_fall_back() {
    let mut manifest = fleet_protocol::Manifest::current();
    manifest.methods.retain(|method| method != "run_tool");
    let output = run_with_contract_daemon(
        &["run", "tool", "fleet_sessions"],
        manifest,
        [],
        async |mut command| command.output().await.unwrap(),
    )
    .await;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("run_tool"));
}

#[tokio::test]
async fn run_tool_json_parity() {
    use fleet_protocol::RequestBody;
    use serde_json::json;
    let cases = json!({
        "fleet_sessions": [{"scope":"tree"}, {"ok":true,"sessions":[],"next_cursor":null}],
        "fleet_delegates": [{}, {"ok":true,"delegates":[],"next_cursor":null}],
        "fleet_delegate_output": [{"delegate":"example"}, {"ok":true,"answer":{"text":"é"}}],
        "fleet_session_usage": [{"limit":2}, {"total":{},"turns":{"items":[]}}],
        "fleet_get_base_branch": [{}, {"worktree":"example","base_branch":null,"effective_base":"refs/heads/main"}],
        "fleet_delegate_stop": [{}, {"ok":false,"error":{"code":"invalid_request","message":"this tool is not available through run tool yet","retryable":false}}]
    });
    for (name, case) in cases.as_object().unwrap() {
        let payload = &case[1];
        let is_error = payload["ok"] == false;
        let request = RequestBody::RunTool {
            name: name.clone(),
            args: case[0].clone(),
        };
        let reply = json!({"ok":{"type":"tool_result","data":{"text":payload.to_string(),"is_error":is_error}}});
        let args = &["run", "tool", name, &case[0].to_string(), "--json"];
        let output = run_scripted_cli(args, [(request, reply)]).await;
        assert_eq!(output.status.code(), Some(i32::from(is_error)), "{name}");
        assert_eq!(
            &serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            payload,
            "{name}"
        );
    }
}

#[test]
fn run_tool_uses_the_first_session_home_after_explicit_homes() {
    let fleet = Fleet::new_as_person();
    let issuer = fleet.home.path();
    let missing = issuer.join("no-daemon-home");
    let refused = "Unauthorized: run tool requires";
    let offline = "fleet daemon is not running";
    for (args, configured, first, expected) in [
        (&[][..], None, issuer, refused),
        (&[], Some(missing.as_path()), issuer, offline),
        (
            &["--home", issuer.to_str().unwrap()],
            Some(missing.as_path()),
            &missing,
            refused,
        ),
    ] {
        let mut command = fleet.cmd(&["run", "tool", "fleet_sessions"]);
        command.env("HOME", &missing).env_remove("FLEET_HOME").env(
            "FLEET_SESSION_HOME",
            std::env::join_paths([first, missing.as_path()]).unwrap(),
        );
        if let Some(home) = configured {
            command.env("FLEET_HOME", home);
        }
        let output = command.args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{stderr}");
    }
}

#[test]
fn dispatch_repair_cli_has_no_confirmation_bypass() {
    let help = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(["session", "repair-dispatch-blocked", "--help"])
        .output()
        .expect("read repair command help");
    assert!(
        help.status.success(),
        "{}",
        String::from_utf8_lossy(&help.stderr)
    );
    let help = String::from_utf8(help.stdout).expect("UTF-8 help");
    assert!(help.contains("<SESSION>"), "{help}");
    assert!(
        !help.contains("--confirmed") && !help.contains("--yes"),
        "{help}"
    );
}

impl Fleet {
    fn output_with_stdin(&self, args: &[&str], input: &[u8]) -> Output {
        let mut child = self
            .cmd(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start fleet with piped stdin");
        child
            .stdin
            .take()
            .expect("stdin is piped")
            .write_all(input)
            .expect("write stdin");
        child.wait_with_output().expect("wait for fleet")
    }

    /// Runs `fleet args...`, requires failure, returns stderr.
    fn fail(&self, args: &[&str]) -> String {
        let out = self.output(args);
        assert!(
            !out.status.success(),
            "fleet {args:?} unexpectedly succeeded"
        );
        String::from_utf8(out.stderr).unwrap()
    }

    fn daemon_pid(&self) -> Option<u32> {
        let text = std::fs::read_to_string(self.home.path().join("run/daemon.json")).ok()?;
        serde_json::from_str::<Value>(&text)
            .ok()?
            .get("pid")?
            .as_u64()
            .and_then(|p| u32::try_from(p).ok())
    }
}

/// Hold store startup beyond the losing child's former three-second grace.
/// A direct fleetd (no spawn.lock) reproduces a daemon migrating after a crash.
#[test]
fn start_and_restart_wait_for_a_daemon_opening_its_store_without_spawning_another() {
    use rustix::fs::{FlockOperation, flock};

    for command in ["start", "restart"] {
        let fleet = Fleet::new();
        let store_lock =
            std::fs::File::create(fleet.home.path().join("fleet.db.open-lock")).unwrap();
        flock(&store_lock, FlockOperation::LockExclusive).unwrap();
        let mut daemon = Command::new(fleetd_bin());
        daemon
            // Match normal client startup: a daemon outside an agent session
            // leads its own Unix session, so the fixture's CLI can stop it.
            .arg("--detach")
            .arg("--home")
            .arg(fleet.home.path())
            .env("FLEET_VAULT_KEYS", "ephemeral")
            .env("TOKIO_WORKER_THREADS", "2")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut child = ChildGuard(daemon.spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(300);
        loop {
            if fleet.home.path().join("run/starting.json").exists()
                && let Ok(file) = std::fs::File::open(fleet.home.path().join("run/fleetd.lock"))
            {
                match flock(&file, FlockOperation::NonBlockingLockExclusive) {
                    Err(rustix::io::Errno::WOULDBLOCK) => {
                        if fleet.home.path().join("run/starting.json").exists() {
                            break;
                        }
                    }
                    Ok(()) => {}
                    Err(error) => panic!("probe instance lock: {error}"),
                }
            }
            assert!(
                Instant::now() < deadline,
                "daemon never took its instance lock"
            );
            thread::sleep(Duration::from_millis(20));
        }
        let status = fleet.json(&["daemon", "status"]);
        assert_eq!(status["state"], "starting");
        assert_eq!(status["pid"].as_u64(), Some(u64::from(child.id())));
        assert_eq!(status["running"], false);
        if command == "restart" {
            use std::os::unix::fs::PermissionsExt as _;
            let marker = fleet.home.path().join("run/starting.json");
            std::fs::set_permissions(&marker, std::fs::Permissions::from_mode(0o000)).unwrap();
            // Root can read mode-000 files; exercise EACCES where this user
            // can actually make the advisory metadata unreadable.
            if std::fs::read(&marker).is_err() {
                let unavailable = fleet.output(&["daemon", "status", "--json"]);
                assert_eq!(unavailable.status.code(), Some(3));
                let value: Value = serde_json::from_slice(&unavailable.stdout).unwrap();
                assert_eq!(value["running"], false);
            }
        }
        let mut start = fleet
            .cmd(&["daemon", command, "--json"])
            // The winner already exists. Any attempt to resolve/execute a
            // second binary is a regression, even if that child starts slowly.
            .env("FLEETD_BIN", fleet.home.path().join("must-not-execute"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Observe the CLI entering startup before counting the grace window;
        // a newly built executable can itself take seconds to begin on macOS.
        let deadline = Instant::now() + Duration::from_secs(300);
        loop {
            if start.try_wait().unwrap().is_some() {
                break;
            }
            if let Ok(file) = std::fs::File::open(fleet.home.path().join("run/spawn.lock"))
                && flock(&file, FlockOperation::NonBlockingLockExclusive)
                    == Err(rustix::io::Errno::WOULDBLOCK)
            {
                break;
            }
            assert!(Instant::now() < deadline, "CLI never entered startup");
            thread::sleep(Duration::from_millis(20));
        }
        thread::sleep(Duration::from_millis(4200));
        let early_exit = start.try_wait().unwrap();
        drop(store_lock);
        let output = start.wait_with_output().unwrap();
        assert!(
            early_exit.is_none(),
            "{command} exited before the store opened: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["pid"].as_u64(), Some(u64::from(child.id())));
        assert!(String::from_utf8_lossy(&output.stderr).contains("fleetd is starting"));
        let starts: usize = std::fs::read_dir(fleet.home.path().join("logs"))
            .unwrap()
            .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
            .map(|log| log.matches("fleetd starting").count())
            .sum();
        assert_eq!(starts, 1, "{command} launched an extra fleetd");
        assert!(!fleet.home.path().join("run/starting.json").exists());
        // We own this direct child. Reap it while the stop command waits
        // for its PID to disappear (a zombie still answers kill(pid, 0)).
        let reaper = thread::spawn(move || child.wait().unwrap());
        fleet.ok(&["daemon", "stop"]);
        assert!(reaper.join().unwrap().success());
    }
}

struct OAuthStub {
    origin: String,
    state: Arc<OAuthStubState>,
    stopping: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

struct OAuthStubState {
    missing_metadata: bool,
    expected_redirect_uri: Mutex<Option<String>>,
    code_challenge: Mutex<Option<String>>,
    revocations: AtomicUsize,
}

const CANOPY_TEST_TOKEN: &str = "csk_test_cli_e2e_token";

struct CanopyStub {
    origin: String,
    state: Arc<CanopyStubState>,
    stopping: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

#[derive(Default)]
struct CanopyStubState {
    origin: String,
    revoked_bearers: Mutex<Vec<String>>,
    refresh_reads: AtomicUsize,
    auth_link_paths: Mutex<Vec<String>>,
}

impl OAuthStub {
    fn new(missing_metadata: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind OAuth test stub");
        let address = listener.local_addr().expect("read OAuth stub address");
        listener
            .set_nonblocking(true)
            .expect("make OAuth stub nonblocking");
        let origin = format!("http://{address}");
        let state = Arc::new(OAuthStubState {
            missing_metadata,
            expected_redirect_uri: Mutex::new(None),
            code_challenge: Mutex::new(None),
            revocations: AtomicUsize::new(0),
        });
        let stopping = Arc::new(AtomicBool::new(false));
        let thread_state = Arc::clone(&state);
        let thread_stopping = Arc::clone(&stopping);
        let thread_origin = origin.clone();
        let handle = thread::spawn(move || {
            while !thread_stopping.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        handle_oauth_stub_request(stream, &thread_origin, &thread_state);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            origin,
            state,
            stopping,
            thread: Some(handle),
        }
    }

    fn resource_url(&self) -> String {
        format!("{}/mcp", self.origin)
    }

    fn set_authorization(&self, redirect_uri: &str, challenge: &str) {
        *self
            .state
            .expected_redirect_uri
            .lock()
            .expect("lock expected redirect URI") = Some(redirect_uri.to_owned());
        *self
            .state
            .code_challenge
            .lock()
            .expect("lock PKCE challenge") = Some(challenge.to_owned());
    }

    fn revocations(&self) -> usize {
        self.state.revocations.load(Ordering::Relaxed)
    }
}

impl Drop for OAuthStub {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl CanopyStub {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind Canopy test stub");
        let address = listener.local_addr().expect("read Canopy stub address");
        listener
            .set_nonblocking(true)
            .expect("make Canopy stub nonblocking");
        let origin = format!("http://{address}");
        let state = Arc::new(CanopyStubState {
            origin: origin.clone(),
            ..CanopyStubState::default()
        });
        let stopping = Arc::new(AtomicBool::new(false));
        let thread_state = Arc::clone(&state);
        let thread_stopping = Arc::clone(&stopping);
        let handle = thread::spawn(move || {
            while !thread_stopping.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => handle_canopy_stub_request(stream, &thread_state),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            origin,
            state,
            stopping,
            thread: Some(handle),
        }
    }

    fn received_exactly_one_bearer(&self, expected: &str) -> bool {
        let Ok(bearers) = self.state.revoked_bearers.lock() else {
            return false;
        };
        bearers.len() == 1 && bearers.first().is_some_and(|bearer| bearer == expected)
    }

    fn auth_link_url(&self) -> String {
        synthetic_canopy_web_url(&self.origin)
    }

    fn auth_link_paths(&self) -> Vec<String> {
        self.state
            .auth_link_paths
            .lock()
            .expect("lock captured Canopy web paths")
            .clone()
    }
}

#[cfg(target_os = "macos")]
fn browser_opener_name() -> &'static str {
    "open"
}

#[cfg(target_os = "linux")]
fn browser_opener_name() -> &'static str {
    "xdg-open"
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn stub_browser_opener(exit_code: u8) -> TempDir {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().expect("create browser opener directory");
    let opener = dir.path().join(browser_opener_name());
    std::fs::write(
        &opener,
        format!("#!/bin/sh\nprintf '%s\\n' \"$1\"\nprintf '%s\\n' \"$1\" >&2\nexit {exit_code}\n"),
    )
    .expect("write browser opener stub");
    std::fs::set_permissions(&opener, std::fs::Permissions::from_mode(0o700))
        .expect("make browser opener stub executable");
    dir
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn path_with_browser_stub(directory: &Path) -> std::ffi::OsString {
    let mut paths = vec![directory.to_path_buf()];
    if let Some(path) = std::env::var_os("PATH") {
        paths.extend(std::env::split_paths(&path));
    }
    std::env::join_paths(paths).expect("join browser opener test PATH")
}

fn synthetic_canopy_web_url(origin: &str) -> String {
    let code = origin.rsplit(':').next().unwrap_or("test");
    format!("{origin}/api/v1/desktop-app/auth-link/consume?code={code}")
}

impl Drop for CanopyStub {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn handle_canopy_stub_request(stream: TcpStream, state: &CanopyStubState) {
    let mut request = oauth_stub_reader(stream);
    let mut request_line = String::new();
    if request.read_line(&mut request_line).is_err() || request_line.is_empty() {
        return;
    }
    let mut parts = request_line.split_ascii_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default();
    let mut content_length = 0_usize;
    let mut authorization = None;
    loop {
        let mut header = String::new();
        if request.read_line(&mut header).is_err() || header == "\r\n" || header == "\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or_default();
            } else if name.eq_ignore_ascii_case("authorization") {
                authorization = Some(value.trim().to_owned());
            }
        }
    }
    let mut body = vec![0; content_length];
    if request.read_exact(&mut body).is_err() {
        return;
    }

    let (status, response_body) = match (method, path) {
        ("POST", "/api/v1/desktop-app/desktop-auth/token") => (
            200,
            serde_json::to_vec(&serde_json::json!({
                "token": CANOPY_TEST_TOKEN,
                "userApiKey": { "id": "synthetic-key-id" },
                "account": {
                    "id": "synthetic-account-id",
                    "name": "Example User",
                    "email": "user@example.com",
                    "role": "DEVELOPER"
                },
                "organizations": [{ "id": "synthetic-org-id", "name": "Example Org" }],
                "personalOrganizationId": "synthetic-org-id",
                "teams": [],
                "capabilities": ["chat"],
                "enforcedSettings": []
            }))
            .expect("serialize synthetic Canopy token answer"),
        ),
        ("POST", "/api/v1/desktop-app/auth-link") => {
            let authenticated = authorization
                .as_deref()
                .and_then(|value| value.strip_prefix("Bearer "))
                .is_some_and(|bearer| bearer == CANOPY_TEST_TOKEN);
            assert!(authenticated, "Canopy web links use fleetd's stored key");
            let request: Value =
                serde_json::from_slice(&body).expect("parse Canopy auth-link request");
            let redirect_path = request["redirectPath"]
                .as_str()
                .expect("Canopy auth-link redirectPath");
            state
                .auth_link_paths
                .lock()
                .expect("lock captured Canopy web paths")
                .push(redirect_path.to_owned());
            (
                200,
                serde_json::to_vec(&serde_json::json!({
                    "url": synthetic_canopy_web_url(&state.origin)
                }))
                .expect("serialize synthetic Canopy web link"),
            )
        }
        ("GET", "/api/v1/desktop-app/account" | "/api/v1/entitlements") => {
            let authenticated = authorization
                .as_deref()
                .and_then(|value| value.strip_prefix("Bearer "))
                .is_some_and(|bearer| bearer == CANOPY_TEST_TOKEN);
            assert!(
                authenticated,
                "refresh authenticates with fleetd's stored key"
            );
            state.refresh_reads.fetch_add(1, Ordering::SeqCst);
            let value = if path == "/api/v1/desktop-app/account" {
                serde_json::json!({
                    "account": {"id":"synthetic-account-id", "name":"Refreshed User", "email":"refreshed@example.com", "role":"ADMIN"},
                    "organizations":[{"id":"synthetic-org-id", "name":"Refreshed Org"}],
                    "personalOrganizationId":"synthetic-org-id", "teams":[],
                    "capabilities":["portal-v1"], "enforcedSettings":[]
                })
            } else {
                serde_json::json!({
                    "capabilities":["remote_control","data_sync_control"],
                    "plan":{"key":"pro", "displayName":"Pro"}
                })
            };
            (
                200,
                serde_json::to_vec(&value).expect("serialize Canopy refresh response"),
            )
        }
        ("DELETE", "/api/v1/desktop-app/desktop-auth/current-key") => {
            let bearer = authorization
                .as_deref()
                .and_then(|value| value.strip_prefix("Bearer "))
                .unwrap_or_default();
            state
                .revoked_bearers
                .lock()
                .expect("lock captured Canopy revocations")
                .push(bearer.to_owned());
            (204, Vec::new())
        }
        _ => (404, Vec::new()),
    };
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        _ => "Not Found",
    };
    let response = request.get_mut();
    let _ = write!(
        response,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        response_body.len()
    );
    let _ = response.write_all(&response_body);
}

fn oauth_stub_reader(stream: TcpStream) -> BufReader<TcpStream> {
    // BSD accept inherits O_NONBLOCK from the polling listener; this handler
    // uses blocking Read/Write and must wait for the client's request bytes.
    stream
        .set_nonblocking(false)
        .expect("make accepted OAuth socket blocking");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set OAuth stub timeout");
    BufReader::new(stream)
}

#[test]
fn oauth_stub_reads_blocking_after_accepting_from_a_polling_listener() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (stream, _) = listener.accept().unwrap();
    // Force the BSD inherited state so the regression also runs on Linux.
    stream.set_nonblocking(true).unwrap();
    let reader = oauth_stub_reader(stream);
    assert!(
        !rustix::fs::fcntl_getfl(reader.get_ref())
            .unwrap()
            .contains(rustix::fs::OFlags::NONBLOCK),
        "the blocking OAuth fixture must not discard requests with WouldBlock"
    );
}

fn handle_oauth_stub_request(stream: TcpStream, origin: &str, state: &OAuthStubState) {
    let mut request = oauth_stub_reader(stream);
    let mut request_line = String::new();
    if request.read_line(&mut request_line).is_err() || request_line.is_empty() {
        return;
    }
    let mut parts = request_line.split_ascii_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default();
    let mut content_length = 0_usize;
    loop {
        let mut header = String::new();
        if request.read_line(&mut header).is_err() || header == "\r\n" || header == "\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap_or_default();
        }
    }
    let mut body = vec![0; content_length];
    if request.read_exact(&mut body).is_err() {
        return;
    }

    let (status, reason, content_type, response_body) = if state.missing_metadata {
        (404, "Not Found", "text/plain", String::new())
    } else {
        match (method, path) {
            ("GET", "/.well-known/oauth-protected-resource/mcp") => (
                200,
                "OK",
                "application/json",
                serde_json::json!({
                    "resource": format!("{origin}/mcp"),
                    "authorization_servers": [origin],
                    "scopes_supported": ["read"]
                })
                .to_string(),
            ),
            ("GET", "/.well-known/oauth-authorization-server") => (
                200,
                "OK",
                "application/json",
                serde_json::json!({
                    "issuer": origin,
                    "authorization_endpoint": format!("{origin}/authorize"),
                    "token_endpoint": format!("{origin}/token"),
                    "registration_endpoint": format!("{origin}/register"),
                    "revocation_endpoint": format!("{origin}/revoke"),
                    "code_challenge_methods_supported": ["S256"],
                    "authorization_response_iss_parameter_supported": true,
                    "token_endpoint_auth_methods_supported": ["none"],
                    "scopes_supported": ["read"]
                })
                .to_string(),
            ),
            ("POST", "/register") => (
                201,
                "Created",
                "application/json",
                serde_json::json!({
                    "client_id": "fleet-cli-test",
                    "token_endpoint_auth_method": "none"
                })
                .to_string(),
            ),
            ("POST", "/token") => {
                let form = parse_form(&body);
                let redirect_uri = form.get("redirect_uri");
                let expected_redirect = state
                    .expected_redirect_uri
                    .lock()
                    .expect("lock expected redirect URI");
                let challenge = state.code_challenge.lock().expect("lock PKCE challenge");
                let valid = form.get("grant_type").map(String::as_str)
                    == Some("authorization_code")
                    && form.contains_key("code")
                    && form
                        .get("code_verifier")
                        .is_some_and(|value| value.len() == 43)
                    && redirect_uri.is_some_and(|value| Some(value) == expected_redirect.as_ref())
                    && challenge.as_ref().is_some_and(|value| !value.is_empty());
                if valid {
                    (
                        200,
                        "OK",
                        "application/json",
                        serde_json::json!({
                            "access_token": "cli-oauth-secret-access",
                            "refresh_token": "cli-oauth-secret-refresh",
                            "expires_in": 3600,
                            "scope": "read"
                        })
                        .to_string(),
                    )
                } else {
                    (400, "Bad Request", "application/json", "{}".to_owned())
                }
            }
            ("POST", "/revoke") => {
                state.revocations.fetch_add(1, Ordering::Relaxed);
                (200, "OK", "application/json", "{}".to_owned())
            }
            _ => (404, "Not Found", "text/plain", String::new()),
        }
    };
    let response = request.get_mut();
    let _ = write!(
        response,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
        response_body.len()
    );
    let _ = response.flush();
}

fn parse_form(bytes: &[u8]) -> std::collections::HashMap<String, String> {
    String::from_utf8_lossy(bytes)
        .split('&')
        .filter_map(|field| {
            let (key, value) = field.split_once('=')?;
            Some((decode_form_component(key)?, decode_form_component(value)?))
        })
        .collect()
}

fn query_value(url: &str, name: &str) -> Option<String> {
    url.split_once('?')?
        .1
        .split('&')
        .filter_map(|field| {
            let (key, value) = field.split_once('=')?;
            Some((decode_form_component(key)?, decode_form_component(value)?))
        })
        .find_map(|(key, value)| (key == name).then_some(value))
}

fn decode_form_component(value: &str) -> Option<String> {
    let mut decoded = Vec::with_capacity(value.len());
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let high = from_hex(bytes[index + 1])?;
                let low = from_hex(bytes[index + 2])?;
                decoded.push(high * 16 + low);
                index += 3;
            }
            b'%' => return None,
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).ok()
}

fn from_hex(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

fn callback_url(redirect_uri: &str, state: &str, origin: &str, result: &str) -> String {
    let query = if result == "denied" {
        format!("error=access_denied&state={state}&iss={origin}")
    } else {
        format!("code={result}&state={state}&iss={origin}")
    };
    format!("{redirect_uri}?{query}")
}

fn get_callback(url: &str, expected_status: u16) -> Result<(), String> {
    let authority_and_path = url
        .strip_prefix("http://")
        .expect("callback uses loopback http");
    let (authority, path) = authority_and_path
        .split_once('/')
        .expect("callback URL has a path");
    let mut stream = TcpStream::connect(authority).expect("connect to OAuth callback");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set OAuth callback read timeout");
    write!(
        stream,
        "GET /{path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
    )
    .expect("send OAuth callback GET");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read OAuth callback response");
    if response.starts_with(&format!("HTTP/1.1 {expected_status}")) {
        Ok(())
    } else {
        Err(format!("callback rejected: {response}"))
    }
}

fn start_login(
    fleet: &Fleet,
    name: &str,
    json: bool,
) -> (Child, BufReader<ChildStdout>, ChildStdin) {
    let mut command = fleet.cmd(&["mcp-server", "login", name, "--no-browser"]);
    if json {
        command.arg("--json");
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start fleet OAuth login");
    let stdout = BufReader::new(child.stdout.take().expect("login stdout is piped"));
    let stdin = child.stdin.take().expect("login stdin is piped");
    (child, stdout, stdin)
}

fn collect_login(
    mut child: Child,
    mut stdout: BufReader<ChildStdout>,
    stdin: ChildStdin,
) -> (std::process::ExitStatus, String, String) {
    drop(stdin);
    let mut stdout_text = String::new();
    stdout
        .read_to_string(&mut stdout_text)
        .expect("read login output");
    let status = child.wait().expect("wait for OAuth login");
    let mut stderr_text = String::new();
    child
        .stderr
        .take()
        .expect("login stderr is piped")
        .read_to_string(&mut stderr_text)
        .expect("read login stderr");
    (status, stdout_text, stderr_text)
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .status()
        .expect("run git");
    assert!(status.success(), "git {args:?} failed");
}

fn temp_repo() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(dir.path().join("README.md"), "hello\n").unwrap();
    git(dir.path(), &["add", "."]);
    git(dir.path(), &["commit", "-q", "-m", "init"]);
    dir
}

fn parse_failure(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(args)
        .output()
        .expect("run fleet parser");
    assert!(
        !out.status.success(),
        "fleet {args:?} unexpectedly succeeded"
    );
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn status_json_starts_the_daemon_and_reports_it() {
    let fleet = Fleet::new();
    let status = fleet.json(&["status"]);
    let pid = status["daemon"]["pid"].as_u64().expect("pid");
    assert_eq!(Some(u32::try_from(pid).unwrap()), fleet.daemon_pid());
    assert!(status["uptime_ms"].is_u64());
    assert!(status["counters"]["connections"].as_u64().unwrap() >= 1);
    assert_eq!(status["caller"]["kind"], "person");
    assert!(status["shared_sessions"]["leads_own_session"].is_boolean());
    // Nothing left by an earlier run: no limit, no leftover fields.
    assert!(status.get("outside_callers_limited").is_none(), "{status}");
    assert!(status.get("earlier_children").is_none(), "{status}");

    // The human form shows the same facts.
    let text = fleet.ok(&["status"]);
    assert!(text.contains(&pid.to_string()), "{text}");
    assert!(text.contains("uptime"), "{text}");
    assert!(text.contains("connected as: the person"), "{text}");

    // Check the state, selected home's paths, recovery pointer, and saved rows.
    let selected = Fleet::new();
    let args = ["--home", selected.home.path().to_str().unwrap(), "status"];
    let run = selected.home.path().join("run");
    std::fs::create_dir(&run).unwrap();
    let mut leader = ChildGuard(
        Command::new("python3")
            .arg("-c")
            .arg("import os,sys; os.setsid(); print(1,flush=True); sys.stdin.read()")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = leader.stdout.as_mut().unwrap();
    stdout.read_exact(&mut [0]).unwrap();
    let sid = leader.id();
    let start = fleet_proc::process_start_time(sid).unwrap();
    let record = format!("{sid} {start}\n");
    let record_path = run.join("shared-session");
    std::fs::write(&record_path, &record).unwrap();
    let marker_path = run.join("shared-session.unknown");
    std::fs::write(&marker_path, "unknown leader\n").unwrap();
    // The children of another boot of the computer limit nobody, also when
    // their ids name a running program.
    let children = serde_json::json!({"version": 1, "boot": "a0000000-0000-4000-8000-000000000000", "children": [
        {"pid": sid, "pgid": sid, "start_time": start, "label": "old", "spawned_at": 0}
    ]});
    std::fs::write(run.join("children.json"), children.to_string()).unwrap();
    // This daemon refuses a stop request, so the test owns it.
    let _selected_daemon = own_daemon(Command::new(fleetd_bin()), selected.home.path());
    let status = fleet.json(&args);
    assert_eq!(status["shared_sessions"]["recorded"], 1);
    assert_eq!(status["shared_sessions"]["unknown"], true);
    assert!(status.get("outside_callers_limited").is_none(), "{status}");
    let text = fleet.ok(&args);
    let record_line = format!("record is at {}.", record_path.display());
    let marker_line = format!("marker at {}.", marker_path.display());
    assert!(text.contains(&record_line), "{text}");
    assert!(text.contains(&marker_line), "{text}");
    assert!(
        text.contains("warning: The shared-session state is unknown. Fleetd treats every caller that would qualify as outside as unverified."),
        "{text}"
    );
    assert!(
        text.contains("warning: Recovery steps are for the person: see \"Callers\" in section 4 of docs/ARCHITECTURE.md."),
        "{text}"
    );
    let saved = std::fs::read(record_path).unwrap();
    assert!(saved.starts_with(record.as_bytes()));
    assert_eq!(std::fs::read(marker_path).unwrap(), b"unknown leader\n");
}

/// A damaged child registry from an earlier run: what it left is unknown, so
/// no caller outside fleetd's own processes is the person until it is gone.
/// The status says so (JSON and text), a person-only action is refused with
/// the cause and whom to ask, and the file is left as it is. No earlier
/// process exists here: the damaged file alone is the evidence. The damaged
/// list of Codex threads beside it is in the status, too.
#[test]
fn a_damaged_earlier_registry_limits_outside_callers_and_says_whom_to_ask() {
    use std::os::unix::fs::DirBuilderExt as _;
    let fleet = Fleet::new();
    let run = fleet.home.path().join("run");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&run)
        .unwrap();
    std::fs::write(run.join("children.json"), b"{not json").unwrap();
    // The parser repeats a wrong value: the status must cut it.
    let long = format!(r#"{{"threads":"{}"}}"#, "x".repeat(4096));
    std::fs::write(run.join("codex-quarantine.json"), long).unwrap();
    // This daemon refuses a stop request, so the test owns it.
    let _daemon = own_daemon(Command::new(fleetd_bin()), fleet.home.path());

    let status = fleet.json(&["status"]);
    assert_eq!(status["outside_callers_limited"], true, "{status}");
    let problem = status["earlier_registry_problem"]
        .as_str()
        .expect("a problem");
    assert!(problem.contains("parsed"), "{problem}");
    let codex = status["codex_threads_problem"].as_str().expect("a problem");
    assert!(codex.len() <= fleet_protocol::EARLIER_CHILD_TEXT_BYTES);
    assert_eq!(status["caller"]["kind"], "unverified");

    // Without the variables of an agent, so that only the pipe hides the way.
    let mut piped = fleet.cmd(&["status"]);
    piped.env_remove("FLEET_SESSION_CREDENTIAL");
    piped.env_remove("FLEET_SESSION_HOME");
    let text = String::from_utf8(piped.output().unwrap().stdout).unwrap();
    assert!(
        text.contains("no caller outside fleetd's own processes"),
        "{text}"
    );
    assert!(text.contains("child registry is damaged"), "{text}");
    assert!(text.contains("the list of the Codex threads"), "{text}");
    let refused = fleet.fail(&["harnesses", "set", "claude", "--setting-sources", "default"]);
    // An agent can read both (this output is no terminal): neither names the way.
    for shown in [&text, &refused] {
        assert!(
            shown.contains("An agent asks the person at this computer"),
            "{shown}"
        );
        assert!(!shown.contains("children.json"), "{shown}");
        assert!(!shown.contains("codex-quarantine"), "{shown}");
    }
    // The only evidence of what the earlier run left is never written over.
    assert_eq!(
        std::fs::read(run.join("children.json")).unwrap(),
        b"{not json"
    );
}

#[test]
fn daemon_start_status_stop() {
    let fleet = Fleet::new();

    // Not running: status says so with exit code 3 and does not start one.
    let out = fleet.output(&["daemon", "status"]);
    assert_eq!(out.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&out.stdout).contains("not running"));
    assert!(fleet.daemon_pid().is_none());
    // Stopping nothing is fine.
    assert!(fleet.output(&["daemon", "stop"]).status.success());

    let started = fleet.json(&["daemon", "start"]);
    assert_eq!(started["already_running"], false);
    let pid = started["pid"].as_u64().unwrap();
    let again = fleet.json(&["daemon", "start"]);
    assert_eq!(again["already_running"], true);
    assert_eq!(again["pid"].as_u64().unwrap(), pid);

    let status = fleet.json(&["daemon", "status"]);
    assert_eq!(status["daemon"]["pid"].as_u64().unwrap(), pid);

    let stopped = fleet.json(&["daemon", "stop"]);
    assert_eq!(stopped["stopped"], true);
    assert_eq!(stopped["pid"].as_u64().unwrap(), pid);
    assert_eq!(fleet.output(&["daemon", "status"]).status.code(), Some(3));
}

#[test]
fn concurrent_invocations_share_one_daemon() {
    let fleet = Fleet::new();
    let children: Vec<_> = (0..8)
        .map(|i| {
            // Files let each guard retain its Child while status output is
            // read; a panic on one result still reaps every other spawner.
            let stdout = fleet.home.path().join(format!("status-{i}.out"));
            let stderr = fleet.home.path().join(format!("status-{i}.err"));
            let child = fleet
                .cmd(&["status", "--json"])
                .stdout(std::fs::File::create(&stdout).unwrap())
                .stderr(std::fs::File::create(&stderr).unwrap())
                .spawn()
                .map(ChildGuard)
                .unwrap();
            (child, stdout, stderr)
        })
        .collect();
    let mut pids = Vec::new();
    for (mut child, stdout, stderr) in children {
        let exit = child.wait().unwrap();
        assert!(
            exit.success(),
            "{}",
            std::fs::read_to_string(stderr).unwrap()
        );
        let status: Value = serde_json::from_slice(&std::fs::read(stdout).unwrap()).unwrap();
        pids.push(status["daemon"]["pid"].as_u64().unwrap());
    }
    pids.dedup();
    assert_eq!(pids.len(), 1, "one daemon for all CLIs: {pids:?}");

    let logs = fleet.home.path().join("logs");
    let started: usize = std::fs::read_dir(logs)
        .unwrap()
        .map(|e| std::fs::read_to_string(e.unwrap().path()).unwrap())
        .map(|log| log.matches("fleetd starting").count())
        .sum();
    assert_eq!(started, 1, "fleetd was started {started} times");
}

#[test]
fn worktree_show_help_and_parser_require_a_worktree() {
    let fleet = Fleet::new();
    let help = fleet.ok(&["wt", "show", "--help"]);
    assert!(
        help.contains("wt show") && help.contains("<WORKTREE>"),
        "{help}"
    );
    assert!(
        help.contains("identity, path, status and split diff"),
        "{help}"
    );

    let error = fleet.fail(&["wt", "show"]);
    assert!(
        error.contains("wt show") && error.contains("<WORKTREE>"),
        "{error}"
    );
}

#[test]
fn worktree_show_reads_one_entry_and_displays_its_split_diff() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    fleet.json(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    let created = fleet.json(&["wt", "new", "demo", "--slug", "inspection"]);
    let worktree_path = PathBuf::from(created["worktree"]["path"].as_str().unwrap());
    std::fs::write(worktree_path.join("committed.txt"), "committed line\n").unwrap();
    git(&worktree_path, &["add", "committed.txt"]);
    git(&worktree_path, &["commit", "-q", "-m", "committed line"]);
    std::fs::write(worktree_path.join("README.md"), "changed line\n").unwrap();
    std::fs::write(worktree_path.join("untracked.txt"), "untracked line\n").unwrap();
    fleet.ok(&["wt", "refresh", "demo/inspection"]);

    let deadline = Instant::now() + Duration::from_secs(20);
    let shown = loop {
        let shown = fleet.json(&["wt", "show", "demo/inspection"]);
        let diff = &shown["status"]["diff"];
        if diff["committed"]["added"] == 1
            && diff["uncommitted"]["added"] == 2
            && diff["uncommitted"]["removed"] == 1
        {
            break shown;
        }
        assert!(
            Instant::now() < deadline,
            "diff stats never became available: {shown}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let listed = fleet.json(&["wt", "list", "--project", "demo"]);
    let mut listed = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["worktree"]["id"] == created["worktree"]["id"])
        .unwrap()
        .clone();
    // A rescan between the two reads moves only `observed_at`.
    let mut shown = shown;
    for entry in [&mut shown, &mut listed] {
        entry["status"]
            .as_object_mut()
            .unwrap()
            .remove("observed_at");
    }
    assert_eq!(shown, listed, "show --json returns the whole WorktreeEntry");

    let mut shown_by_id = fleet.json(&["wt", "show", created["worktree"]["id"].as_str().unwrap()]);
    shown_by_id["status"]
        .as_object_mut()
        .unwrap()
        .remove("observed_at");
    assert_eq!(shown_by_id, shown, "worktree ids resolve too");
    fleet.ok(&["wt", "label", "demo/inspection", "Inspection label"]);
    let shown_by_label = fleet.json(&["wt", "show", "Inspection label"]);
    assert_eq!(
        shown_by_label["worktree"]["id"], shown["worktree"]["id"],
        "exact labels resolve too"
    );
    let text = fleet.ok(&["wt", "show", "demo/inspection"]);
    for field in [
        created["worktree"]["id"].as_str().unwrap(),
        "label: Inspection label",
        "project:",
        "branch:",
        worktree_path.to_str().unwrap(),
        "state: ready; origin: owned",
        "git status:",
        "committed +1 (1 file) since ",
        "; uncommitted +2 -1 (2 files)",
    ] {
        assert!(text.contains(field), "missing {field:?}:\n{text}");
    }
}

#[test]
fn projects_and_worktrees_round_trip() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    let repo_path = repo.path().to_str().unwrap();

    let project = fleet.json(&["project", "add", repo_path, "--name", "demo"]);
    let project_id = project["id"].as_str().unwrap().to_owned();
    let slug = project["slug"].as_str().unwrap().to_owned();
    assert_eq!(project["name"], "demo");

    let listed = fleet.json(&["project", "list"]);
    assert_eq!(listed.as_array().unwrap().len(), 1);
    let table = fleet.ok(&["project", "list"]);
    assert!(table.starts_with("ID"), "{table}");
    assert!(
        table.contains(&project_id) && table.contains("demo"),
        "{table}"
    );

    // The project can be named by id, slug, or name.
    for name in [project_id.as_str(), slug.as_str(), "demo"] {
        let wt = fleet.json(&["wt", "new", name]);
        assert_eq!(wt["worktree"]["state"]["state"], "ready", "{wt}");
    }
    let wt = fleet.json(&[
        "wt",
        "new",
        "demo",
        "--slug",
        "feature-x",
        "--branch",
        "feat/x",
    ]);
    let wt_id = wt["worktree"]["id"].as_str().unwrap().to_owned();
    assert_eq!(wt["worktree"]["slug"], "feature-x");
    assert_eq!(wt["worktree"]["branch"], "feat/x");

    let all = fleet.json(&["wt", "list"]);
    assert_eq!(all.as_array().unwrap().len(), 4);
    let ids: Vec<_> = all
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["worktree"]["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&wt_id.as_str()));
    let scoped = fleet.json(&["wt", "list", "--project", "demo"]);
    assert_eq!(scoped.as_array().unwrap().len(), 4);

    let table = fleet.ok(&["wt", "list"]);
    for column in [
        "ID",
        "SLUG",
        "PROJECT",
        "BRANCH",
        "STATE",
        "AHEAD/BEHIND",
        "CHANGES",
        "DIFF",
    ] {
        assert!(table.contains(column), "missing {column}:\n{table}");
    }
    assert!(
        table.contains("feature-x") && table.contains("feat/x"),
        "{table}"
    );

    // Refresh by slug, then remove by `<project>/<slug>`.
    fleet.ok(&["wt", "refresh", "demo/feature-x"]);
    fleet.ok(&["wt", "rm", "demo/feature-x", "--force"]);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let left = fleet.json(&["wt", "list"]);
        if left
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["worktree"]["id"] != wt_id.as_str())
        {
            break;
        }
        assert!(Instant::now() < deadline, "worktree was not removed");
        std::thread::sleep(Duration::from_millis(50));
    }

    // A project with worktrees cannot be removed; once they are gone it can.
    let refused = fleet.output(&["project", "rm", "demo"]);
    assert!(!refused.status.success());
    let left = fleet.json(&["wt", "list"]);
    let (path, branch) = (&left[0]["worktree"]["path"], &left[0]["worktree"]["branch"]);
    let path = Path::new(path.as_str().unwrap());
    std::fs::write(path.join("README.md"), "mine\n").unwrap();
    git(path, &["commit", "-qam", "mine"]);
    for entry in fleet.json(&["wt", "list"]).as_array().unwrap() {
        fleet.ok(&[
            "wt",
            "rm",
            entry["worktree"]["id"].as_str().unwrap(),
            "--force",
        ]);
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    // The refusal lists the local work; `--force` removes the project.
    let error = loop {
        let refused = fleet.output(&["project", "rm", "demo", "--json"]);
        assert_eq!(refused.status.code(), Some(1));
        let error: Value = serde_json::from_slice(&refused.stderr).unwrap();
        if error["local_work"].is_array() {
            break error;
        }
        assert!(Instant::now() < deadline, "the local work is not listed");
        std::thread::sleep(Duration::from_millis(100));
    };
    let work = serde_json::json!([{"kind": "branch", "name": branch, "commits": 1}]);
    assert_eq!(
        (&error["code"], &error["local_work"]),
        (&"conflict".into(), &work)
    );
    while !fleet
        .output(&["project", "rm", "demo", "--force"])
        .status
        .success()
    {
        assert!(Instant::now() < deadline, "project could not be removed");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        fleet.json(&["project", "list"]).as_array().unwrap().len(),
        0
    );
}

#[test]
fn worktree_groups_round_trip_through_the_cli() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    let project = fleet.json(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "groups",
    ]);
    let project_id = project["id"].as_str().unwrap().to_owned();
    let project_slug = project["slug"].as_str().unwrap().to_owned();

    let retained = fleet.json(&[
        "group",
        "set",
        "Pinned",
        "--project",
        &project_slug,
        "--color",
        "categorical_2",
        "--retain",
    ]);
    assert_eq!(retained["project_id"], project_id);
    assert_eq!(retained["label"], "Pinned");
    assert_eq!(retained["color"], "categorical_2");
    assert!(retained["retain"].as_bool().unwrap());

    let created = fleet.json(&[
        "wt",
        "new",
        &project_slug,
        "--slug",
        "new-grouped",
        "--group",
        "From New",
    ]);
    let created_id = created["worktree"]["id"].as_str().unwrap().to_owned();
    let new_group_id = created["worktree"]["group"].as_str().unwrap().to_owned();
    fleet.json(&[
        "group",
        "set",
        "From New",
        "--project",
        &project_slug,
        "--retain",
    ]);

    let assigned = fleet.json(&["wt", "group", "new-grouped", "Feature", "One"]);
    let assigned_id = assigned["worktree"]["id"].as_str().unwrap().to_owned();
    let feature_group_id = assigned["worktree"]["group"].as_str().unwrap().to_owned();
    assert_eq!(assigned_id, created_id);
    assert_ne!(new_group_id, feature_group_id);

    let all = fleet.json(&["wt", "list"]);
    assert_eq!(all.as_array().unwrap().len(), 1);
    assert_eq!(all[0]["worktree"]["id"], created_id);
    assert_eq!(all[0]["worktree"]["group"], feature_group_id);
    let filtered = fleet.json(&["wt", "list", "--group", "fEaTuRe   oNe"]);
    assert_eq!(filtered.as_array().unwrap().len(), 1);
    assert_eq!(filtered[0]["worktree"]["id"], created_id);
    let filtered_by_id = fleet.json(&["wt", "list", "--group", &feature_group_id]);
    assert_eq!(filtered_by_id.as_array().unwrap().len(), 1);
    assert_eq!(filtered_by_id[0]["worktree"]["id"], created_id);
    let from_new = fleet.json(&["wt", "list", "--group", "From New"]);
    assert_eq!(from_new.as_array().unwrap().as_slice(), &[] as &[Value]);
    assert!(fleet.ok(&["wt", "list"]).contains("GROUP"));

    let groups = fleet.json(&["group", "list", "--project", &project_slug]);
    let entries = groups.as_array().unwrap();
    assert_eq!(entries.len(), 3);
    let count = |label: &str| {
        entries
            .iter()
            .find(|entry| entry["group"]["label"] == label)
            .unwrap_or_else(|| panic!("missing group {label:?}: {groups}"))["worktrees"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(count("Pinned"), 0);
    assert_eq!(count("From New"), 0);
    assert_eq!(count("Feature One"), 1);

    let refused = fleet.output(&["group", "rm", "Feature One", "--project", &project_slug]);
    assert_eq!(refused.status.code(), Some(1));
    let removed = fleet.json(&[
        "group",
        "rm",
        "Feature One",
        "--project",
        &project_slug,
        "--ungroup",
    ]);
    assert_eq!(removed["removed"], "Feature One");
    assert!(removed["ungroup"].as_bool().unwrap());
    fleet.json(&["wt", "group", "new-grouped", "Temporary"]);
    fleet.json(&["wt", "group", "new-grouped", "--clear"]);
    let groups = fleet.json(&["group", "list", "--project", &project_slug]);
    assert!(
        groups
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["group"]["label"] != "Temporary")
    );

    fleet.json(&[
        "group",
        "set",
        "Move A",
        "--project",
        &project_slug,
        "--retain",
    ]);
    let move_b = fleet.json(&[
        "group",
        "set",
        "Move B",
        "--project",
        &project_slug,
        "--retain",
    ]);
    let moved = fleet.json(&[
        "group",
        "move",
        "Move B",
        "--before",
        "Move A",
        "--project",
        &project_slug,
    ]);
    assert_eq!(moved["moved"], move_b["id"]);
    assert_eq!(moved["place"], "before");
    let groups = fleet.json(&["group", "list", "--project", &project_slug]);
    let labels: Vec<_> = groups
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["group"]["label"].as_str().unwrap())
        .collect();
    assert!(
        labels.iter().position(|label| *label == "Move B")
            < labels.iter().position(|label| *label == "Move A"),
        "{labels:?}"
    );
}

#[test]
fn worktree_hints_json_and_refused_reuse_exit_code() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    fleet.json(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    let created = fleet.json(&["wt", "new", "demo", "--slug", "warm"]);
    let worktree_id = created["worktree"]["id"].as_str().unwrap();
    let worktree_path = PathBuf::from(created["worktree"]["path"].as_str().unwrap());
    let dirty_file = worktree_path.join("uncommitted.txt");
    std::fs::write(&dirty_file, "pending changes\n").unwrap();

    let refused = fleet.output(&["wt", "new", "demo", "--reuse", "warm"]);
    assert_eq!(
        refused.status.code(),
        Some(1),
        "reuse of a worktree never recycled should fail as a daemon refusal: {}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let refusal = String::from_utf8_lossy(&refused.stderr).to_lowercase();
    assert!(
        refusal.contains("never recycled"),
        "unexpected refusal: {refusal}"
    );
    std::fs::remove_file(dirty_file).unwrap();

    let recycled = fleet.json(&["wt", "recycle", "warm"]);
    assert_eq!(recycled["worktree"]["id"], worktree_id);
    let hints = fleet.json(&["wt", "hints", "--project", "demo"]);
    let hint_keys = hints
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        hint_keys,
        ["complete", "observed_at", "root", "worktrees"]
            .into_iter()
            .collect()
    );
    assert!(hints["complete"].as_bool().unwrap());
    assert!(hints["root"].is_string());
    assert!(hints["observed_at"].as_i64().is_some());
    let hint = hints["worktrees"]
        .as_array()
        .unwrap()
        .iter()
        .find(|hint| hint["id"] == worktree_id)
        .expect("recycled worktree is included in its project's hints");
    assert_eq!(hint["path"], created["worktree"]["path"]);
    assert_eq!(hint["state"], "recyclable");
    assert!(hint["recyclable_since"].as_i64().is_some());
    assert_eq!(
        hint.as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        ["id", "path", "project", "recyclable_since", "state"]
            .into_iter()
            .collect()
    );
}

#[test]
fn move_commands_require_exactly_one_anchor() {
    let cases = [
        (
            "project",
            vec!["project", "move", "one"],
            vec![
                "project", "move", "one", "--before", "two", "--after", "three",
            ],
        ),
        (
            "worktree",
            vec!["wt", "move", "one"],
            vec!["wt", "move", "one", "--before", "two", "--after", "three"],
        ),
        (
            "session",
            vec!["session", "move", "one"],
            vec![
                "session", "move", "one", "--before", "two", "--after", "three",
            ],
        ),
    ];
    for (kind, missing, both) in cases {
        let error = parse_failure(&missing);
        assert!(
            error.contains("--before") && error.contains("--after"),
            "{kind} without an anchor: {error}"
        );
        let error = parse_failure(&both);
        assert!(
            error.contains("cannot be used with")
                && error.contains("--before")
                && error.contains("--after"),
            "{kind} with both anchors: {error}"
        );
    }
}

#[test]
fn daemon_settings_show_set_and_reset_the_on_restart_choice() {
    let fleet = Fleet::new();

    let initial = fleet.json(&["daemon", "settings"]);
    assert_eq!(initial["on_restart"], "auto_resume");
    assert_eq!(initial["stored"], false);
    let text = fleet.ok(&["daemon", "settings"]);
    assert!(text.contains("on-restart: auto-resume (default)"), "{text}");
    assert!(text.contains("applies: next fleetd start"), "{text}");

    let help = fleet.ok(&["daemon", "settings", "set", "--help"]);
    assert!(help.contains("next fleetd start"), "{help}");

    let manual = fleet.json(&["daemon", "settings", "set", "--on-restart", "manual"]);
    assert_eq!(manual["on_restart"], "manual");
    assert_eq!(manual["stored"], true);
    assert!(
        fleet
            .ok(&["daemon", "settings", "show"])
            .contains("on-restart: manual (stored)")
    );

    let reset = fleet.json(&["daemon", "settings", "set", "--on-restart", "default"]);
    assert_eq!(reset["on_restart"], "auto_resume");
    assert_eq!(reset["stored"], false);

    assert_eq!(initial["auto_resume_usage_limit"], true);
    assert_eq!(initial["auto_resume_usage_limit_stored"], false);
    assert!(
        text.contains("auto-resume-usage-limit: on (default)"),
        "{text}"
    );
    let off = fleet.json(&[
        "daemon",
        "settings",
        "set",
        "--auto-resume-usage-limit",
        "off",
    ]);
    assert_eq!(off["auto_resume_usage_limit"], false);
    assert_eq!(off["auto_resume_usage_limit_stored"], true);
    // Setting one leaves the other as it was.
    assert_eq!(off["on_restart"], "auto_resume");
    let back = fleet.json(&[
        "daemon",
        "settings",
        "set",
        "--auto-resume-usage-limit",
        "default",
    ]);
    assert_eq!(back["auto_resume_usage_limit"], true);
    assert_eq!(back["auto_resume_usage_limit_stored"], false);
    fleet.fail(&["daemon", "settings", "set"]);
}

#[test]
fn interrupted_sessions_list_resume_and_dismiss_records() {
    let fleet = Fleet::new();
    assert_eq!(
        fleet.json(&["session", "interrupted"]),
        serde_json::json!([])
    );
    assert!(
        fleet
            .ok(&["session", "interrupted", "list"])
            .contains("no interrupted sessions")
    );
    fleet.json(&["daemon", "settings", "set", "--on-restart", "manual"]);

    let cwd = tempfile::tempdir().unwrap();
    let cwd_path = cwd.path().to_str().unwrap();
    let root = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd_path,
        "--title",
        "root session",
    ]);
    let root_id = root["id"].as_str().unwrap().to_owned();
    let directive = format!(
        "!tool fleet_delegate {}",
        serde_json::json!({"prompt": "child work", "harness": "fake"})
    );
    fleet.ok(&["session", "send", &root_id, &directive, "--wait"]);
    let sessions = fleet.json(&["session", "list"]);
    let child_id = sessions
        .as_array()
        .unwrap()
        .iter()
        .find(|session| session["parent"] == root_id)
        .expect("delegate session")["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let one = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd_path,
        "--title",
        "dismiss by id",
    ]);
    let one_id = one["id"].as_str().unwrap().to_owned();
    let all = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd_path,
        "--title",
        "dismiss all",
    ]);
    let all_id = all["id"].as_str().unwrap().to_owned();
    let fragile = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:resume=0",
        "--cwd",
        cwd_path,
        "--title",
        "cannot resume",
    ]);
    let fragile_id = fragile["id"].as_str().unwrap().to_owned();
    let long_prompt = "continue this turn ".repeat(300);
    let mid_turn = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:chunks=30,interval_ms=500",
        "--cwd",
        cwd_path,
        "--title",
        "mid-turn session",
        "--prompt",
        &long_prompt,
    ]);
    let mid_turn_id = mid_turn["id"].as_str().unwrap().to_owned();

    fleet.ok(&["daemon", "restart"]);
    let listed = fleet.json(&["session", "interrupted", "list"]);
    let listed_rows = listed.as_array().expect("interrupted rows");
    assert!(listed_rows.iter().any(|row| row["id"] == root_id));
    assert!(listed_rows.iter().all(|row| row["id"] != child_id));
    assert!(listed_rows.iter().any(|row| row["id"] == one_id));
    assert!(listed_rows.iter().any(|row| row["id"] == all_id));
    assert!(listed_rows.iter().any(|row| row["id"] == mid_turn_id));
    let root_row = listed_rows
        .iter()
        .find(|row| row["id"] == root_id)
        .expect("root row");
    assert_eq!(root_row["interrupted_delegates"], 1);
    assert_eq!(root_row["interrupted"]["cause"], "shutdown");
    assert!(
        listed_rows
            .iter()
            .all(|row| row["interrupted"]["cause"] == "shutdown")
    );
    let mid_row = listed_rows
        .iter()
        .find(|row| row["id"] == mid_turn_id)
        .expect("mid-turn row");
    assert_eq!(mid_row["interrupted"]["mid_turn"], true);
    assert_eq!(mid_row["model"], serde_json::Value::Null);
    let text = fleet.ok(&["session", "interrupted"]);
    assert!(text.contains("mid-turn"), "{text}");
    assert!(text.contains("shutdown"), "{text}");
    assert!(text.contains("root session"), "{text}");

    let shutdown_only = fleet.json(&["session", "interrupted", "list", "--cause", "shutdown"]);
    assert_eq!(shutdown_only, listed);
    assert_eq!(
        fleet.json(&["session", "interrupted", "list", "--cause", "usage-limit",]),
        serde_json::json!([])
    );
    let resume_usage_limit = fleet.json(&[
        "session",
        "interrupted",
        "resume",
        "--all",
        "--cause",
        "usage-limit",
    ]);
    assert!(
        resume_usage_limit["resumed"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
    assert!(
        resume_usage_limit["failed"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
    assert_eq!(
        fleet.json(&["session", "interrupted", "list", "--cause", "shutdown",]),
        shutdown_only
    );
    let dismiss_crash = fleet.json(&[
        "session",
        "interrupted",
        "dismiss",
        "--all",
        "--cause",
        "crash",
    ]);
    assert!(
        dismiss_crash["dismissed"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
    assert!(dismiss_crash["failed"].as_array().is_none_or(Vec::is_empty));
    assert_eq!(
        fleet.json(&["session", "interrupted", "list", "--cause", "shutdown",]),
        shutdown_only
    );

    let resumed = fleet.json(&["session", "interrupted", "resume", &root_id]);
    assert!(resumed["resumed"].as_array().unwrap().contains(&root["id"]));
    assert!(
        resumed["resumed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id.as_str() == Some(child_id.as_str()))
    );
    assert!(resumed["failed"].as_array().is_none());

    let no_continue = fleet.json(&[
        "session",
        "interrupted",
        "resume",
        &mid_turn_id,
        "--no-continue",
    ]);
    assert!(
        no_continue["resumed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id.as_str() == Some(mid_turn_id.as_str()))
    );
    assert!(no_continue["continued"].as_array().is_none());

    let dismissed = fleet.json(&["session", "interrupted", "dismiss", &one_id]);
    assert!(
        dismissed["dismissed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id.as_str() == Some(one_id.as_str()))
    );
    let failed = fleet.output(&["session", "interrupted", "resume", &fragile_id, "--json"]);
    assert_eq!(failed.status.code(), Some(1));
    let failed_json: Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(failed_json["failed"][0]["session"], fragile_id);
    assert!(failed_json["failed"][0]["reason"].is_string());

    let dismissed_all = fleet.json(&["session", "interrupted", "dismiss", "--all"]);
    let dismissed_ids = dismissed_all["dismissed"].as_array().unwrap();
    assert!(dismissed_ids.contains(&all["id"]));
    assert!(dismissed_ids.contains(&fragile["id"]));
    assert_eq!(
        fleet.json(&["session", "interrupted"]),
        serde_json::json!([])
    );

    // A second restart exercises the bulk resume path and continuation reporting.
    let final_turn = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:chunks=30,interval_ms=500",
        "--cwd",
        cwd_path,
        "--title",
        "continue on resume",
        "--prompt",
        &long_prompt,
    ]);
    let final_turn_id = final_turn["id"].as_str().unwrap().to_owned();
    fleet.ok(&["daemon", "restart"]);
    let resumed_all = fleet.json(&["session", "interrupted", "resume", "--all"]);
    assert!(
        resumed_all["resumed"]
            .as_array()
            .unwrap()
            .contains(&final_turn["id"])
    );
    assert!(
        resumed_all["continued"]
            .as_array()
            .unwrap()
            .contains(&final_turn["id"])
    );
    assert!(resumed_all["failed"].as_array().is_none());
    let listed = fleet.json(&["session", "interrupted"]);
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["id"] != final_turn_id)
    );
}

#[test]
fn interrupted_resume_requires_one_target_and_ids_conflict_with_all() {
    let missing = parse_failure(&["session", "interrupted", "resume"]);
    assert!(missing.contains("--all"), "{missing}");
    let both = parse_failure(&[
        "session",
        "interrupted",
        "resume",
        "ses_00000000000000000000000000",
        "--all",
    ]);
    assert!(both.contains("--all"), "{both}");
    assert!(both.contains("cannot be used with"), "{both}");

    let invalid_cause = parse_failure(&["session", "interrupted", "list", "--cause", "bogus"]);
    assert!(invalid_cause.contains("usage-limit"), "{invalid_cause}");
    for args in [
        vec![
            "session",
            "interrupted",
            "list",
            "--cause",
            "usage-limit",
            "--help",
        ],
        vec!["session", "interrupted", "--cause", "usage-limit", "--help"],
    ] {
        let valid_cause = Command::new(env!("CARGO_BIN_EXE_fleet"))
            .args(&args)
            .output()
            .expect("run fleet parser");
        assert!(
            valid_cause.status.success(),
            "{}",
            String::from_utf8_lossy(&valid_cause.stderr)
        );
    }
}

#[test]
fn move_commands_reorder_projects_worktrees_sessions_and_trees() {
    let fleet = Fleet::new();
    let first_repo = temp_repo();
    let second_repo = temp_repo();
    let first_project = fleet.json(&[
        "project",
        "add",
        first_repo.path().to_str().unwrap(),
        "--name",
        "first",
    ]);
    let second_project = fleet.json(&[
        "project",
        "add",
        second_repo.path().to_str().unwrap(),
        "--name",
        "second",
    ]);
    let first_id = first_project["id"].as_str().unwrap().to_owned();
    let first_slug = first_project["slug"].as_str().unwrap().to_owned();
    let second_id = second_project["id"].as_str().unwrap().to_owned();
    let second_slug = second_project["slug"].as_str().unwrap().to_owned();

    let moved = fleet.json(&["project", "move", &second_slug, "--before", &first_slug]);
    assert_eq!(moved["moved"], second_id.as_str());
    assert_eq!(moved["place"], "before");
    let projects = fleet.json(&["project", "list"]);
    let project_ids: Vec<_> = projects
        .as_array()
        .unwrap()
        .iter()
        .map(|project| project["id"].as_str().unwrap())
        .collect();
    assert_eq!(project_ids, [second_id.as_str(), first_id.as_str()]);

    fleet.json(&["project", "move", &second_id, "--after", &first_slug]);
    let projects = fleet.json(&["project", "list"]);
    let project_ids: Vec<_> = projects
        .as_array()
        .unwrap()
        .iter()
        .map(|project| project["id"].as_str().unwrap())
        .collect();
    assert_eq!(project_ids, [first_id.as_str(), second_id.as_str()]);

    for slug in ["one", "two", "three"] {
        fleet.json(&["wt", "new", &first_slug, "--slug", slug]);
    }
    let labeled = fleet.json(&["wt", "label", "three", "Move me"]);
    let third_wt_id = labeled["worktree"]["id"].as_str().unwrap().to_owned();
    let first_wt = format!("{first_slug}/one");
    let moved = fleet.json(&["wt", "move", "Move me", "--before", &first_wt]);
    assert_eq!(moved["moved"], third_wt_id.as_str());
    assert_eq!(moved["place"], "before");
    let worktree_slugs = |rows: &Value| {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["worktree"]["slug"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        worktree_slugs(&fleet.json(&["wt", "list", "--project", &first_slug])),
        ["three", "one", "two"]
    );

    fleet.json(&["wt", "move", "three", "--after", &first_wt]);
    assert_eq!(
        worktree_slugs(&fleet.json(&["wt", "list", "--project", &first_slug])),
        ["one", "three", "two"]
    );

    let first_session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        &first_wt,
        "--title",
        "first",
    ]);
    let second_session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        &first_wt,
        "--title",
        "second",
    ]);
    let third_session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        &first_wt,
        "--title",
        "third",
    ]);
    let first_session_id = first_session["id"].as_str().unwrap().to_owned();
    let second_session_id = second_session["id"].as_str().unwrap().to_owned();
    let third_session_id = third_session["id"].as_str().unwrap().to_owned();
    fleet.json(&[
        "session",
        "move",
        &third_session_id,
        "--before",
        &first_session_id,
    ]);
    fleet.json(&[
        "session",
        "move",
        &second_session_id,
        "--after",
        &third_session_id,
    ]);

    let first_child = serde_json::json!({"prompt": "first child", "description": "first child"});
    let second_child = serde_json::json!({"prompt": "second child", "description": "second child"});
    let prompt = format!("!tool fleet_delegate {first_child}\n!tool fleet_delegate {second_child}");
    fleet.ok(&["session", "send", &first_session_id, &prompt, "--wait"]);

    let deadline = Instant::now() + Duration::from_secs(30);
    let (first_child_id, second_child_id) = loop {
        let delegations = fleet.json(&["session", "delegates", &first_session_id]);
        if let Some(rows) = delegations.as_array().filter(|rows| rows.len() == 2) {
            let child_ids = (
                rows[0]["child"].as_str().unwrap().to_owned(),
                rows[1]["child"].as_str().unwrap().to_owned(),
            );
            let sessions = fleet.json(&["session", "list", "--worktree", &first_wt]);
            let visible = sessions.as_array().is_some_and(|sessions| {
                [&child_ids.0, &child_ids.1].iter().all(|child| {
                    sessions
                        .iter()
                        .any(|session| session["id"].as_str() == Some(child.as_str()))
                })
            });
            if visible {
                break child_ids;
            }
        }
        assert!(
            Instant::now() < deadline,
            "delegated sessions were not created"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    fleet.json(&[
        "session",
        "move",
        &second_child_id,
        "--before",
        &first_child_id,
    ]);

    let tree = fleet.json(&["session", "tree", &first_session_id]);
    assert_eq!(tree[0]["child"], second_child_id.as_str());
    assert_eq!(tree[1]["child"], first_child_id.as_str());
    let delegates = fleet.json(&["session", "delegates", &first_session_id]);
    assert_eq!(delegates[0]["child"], second_child_id.as_str());
    assert_eq!(delegates[1]["child"], first_child_id.as_str());
    let listed = fleet.json(&["session", "list", "--worktree", &first_wt]);
    let session_ids: Vec<_> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|session| session["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        session_ids,
        [
            third_session_id.as_str(),
            second_session_id.as_str(),
            first_session_id.as_str(),
            second_child_id.as_str(),
            first_child_id.as_str(),
        ]
    );
}

#[test]
fn unknown_names_fail_with_a_pointed_message() {
    let fleet = Fleet::new();
    let out = fleet.output(&["wt", "new", "no-such-project"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("no project matches `no-such-project`"),
        "{stderr}"
    );

    let out = fleet.output(&["session", "show", "not-an-id"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("invalid session id"));

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let id = fleet_core::SessionId::new().to_string();
        let out = fleet.output(&["bg", &id, "--list"]);
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("no such session"));
    }
}

#[test]
fn session_new_wait_streams_the_reply_and_exits_zero() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let out = fleet.output(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--prompt",
        "hi",
        "--wait",
    ]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{}\n{}",
        stdout,
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stdout, "echo: hi\n");
}

/// No text view prints a control code that an agent wrote, and `--json` keeps each character.
#[test]
fn text_views_print_no_control_code_of_an_agent() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let cwd = cwd.path().to_str().unwrap();
    let session = fleet.json(&["session", "new", "--harness", "fake", "--cwd", cwd]);
    let id = session["id"].as_str().unwrap();
    let words = "a\u{1b}[2J\u{9b}1m\u{7}\u{8}\u{7f}\r\u{202e}b\tc";
    let prompt = format!("{words}\n!notice warning code {words}");
    fleet.json(&["session", "rename", id, &format!("{words}\nstate  idle")]);
    let mut raw = Vec::new();
    let mut view = |args: &[&str]| {
        let out = fleet.output(args);
        assert!(out.status.success(), "{out:?}");
        let [out, err] = [out.stdout, out.stderr].map(|text| String::from_utf8(text).unwrap());
        let bad = |c: char| c.is_control() && !"\n\t".contains(c) || c == '\u{202e}';
        for (to, text) in [("stdout", &out), ("stderr", &err)] {
            if text.contains(bad) {
                raw.push(format!("{} {to}", args[1]));
            }
        }
        out + &err
    };
    view(&["session", "send", id, &prompt, "--wait"]);
    fleet.ok(&["session", "park", id]);
    view(&["session", "transcript", id]);
    view(&["session", "list"]);
    let show = view(&["session", "show", id]);
    let attach = view(&["session", "attach", id, "--until-settled"]);
    assert_eq!(raw, Vec::<String>::new(), "views with a raw code");
    // A line break in a title makes no row at the left edge.
    let rows = show.lines().filter(|row| row.starts_with("state"));
    assert_eq!(rows.count(), 1, "{show}");
    let next = format!("b\tc\n{:11}state  idle", "");
    assert!(show.contains(&next), "{show}");
    assert!(attach.contains("b?c?state  idle"), "{attach}");
    let items = fleet.json(&["session", "transcript", id, "--all"]);
    let reply = format!("echo: {prompt}");
    let kept = |item: &Value| item["body"]["content"][0]["text"] == reply.as_str();
    assert!(items.as_array().unwrap().iter().any(kept), "{items}");
}

/// A script that reads exit 1 finds the session on stdout, and on stderr what to do with it.
#[test]
fn a_first_prompt_with_no_known_start_ends_with_1_and_names_its_session() {
    let (fleet, cwd) = (Fleet::new(), tempfile::tempdir().unwrap());
    let cwd = cwd.path().to_str().unwrap();
    let took = fleet_core::plan::IMPLEMENT_PROMPT; // The agent takes it; its answer is lost.
    for (agent, prompt) in [
        ("fake:preflight_compact=1", "/compact"),
        ("fake:ambiguous_implement=2", took),
    ] {
        let starts = usize::from(prompt == took);
        let words = ["prompt was not started: ", "Fleet does not know yet"][starts];
        for option in ["--no-plugins", "--json", "--wait"] {
            let mut args = vec!["session", "new", "--harness", "fake", "--agent", agent];
            args.extend(["--cwd", cwd, "--prompt", prompt, option]);
            let out = fleet.output(&args);
            let stdout = String::from_utf8(out.stdout).unwrap();
            let mut stderr = String::from_utf8(out.stderr).unwrap();
            assert_eq!(out.status.code(), Some(1), "{option}: {stdout}\n{stderr}");
            if option == "--json" {
                let error: Value = serde_json::from_str(stderr.lines().last().unwrap()).unwrap();
                assert_eq!(error["code"], ["unsupported", "timeout"][starts], "{error}");
                stderr = format!("{}\n", error["message"].as_str().unwrap());
            }
            let id = stderr.split("Session ").nth(1).expect(&stderr);
            let id = id.split(' ').next().unwrap();
            let next = format!(
                ". Session {id} exists: do not start a second one. Its commands: `fleet session transcript {id} --all` shows the whole chat, `fleet session park {id}` parks it, `fleet session send {id} \"<prompt>\"` sends the prompt.\n"
            );
            assert!(stderr.contains(words), "{option}: {stderr}");
            assert!(stderr.ends_with(&next), "{option}: {stderr}");
            assert!(option == "--wait" || stdout.contains(id), "{stdout}");
            let chat = || fleet.ok(&["session", "transcript", id]);
            let deadline = Instant::now() + Duration::from_secs(20);
            while starts == 1 && !chat().contains("assistant: echo: ") {
                assert!(Instant::now() < deadline, "no reply: {}", chat());
                thread::sleep(Duration::from_millis(50));
            }
            assert_eq!(chat().matches("user: ").count(), starts, "{}", chat());
        }
    }
}

#[test]
fn session_lifecycle_commands() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let cwd_path = cwd.path().to_str().unwrap();

    // No prompt: the session just exists.
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd_path,
        "--title",
        "lifecycle",
    ]);
    let id = session["id"].as_str().unwrap().to_owned();
    assert_eq!(session["title"], "lifecycle");

    let shown = fleet.json(&["session", "show", &id]);
    assert_eq!(shown["id"], id.as_str());
    let text = fleet.ok(&["session", "show", &id]);
    assert!(text.contains("lifecycle"), "{text}");

    // Send with --wait, then without.
    let reply = fleet.ok(&["session", "send", &id, "one", "--wait"]);
    assert_eq!(reply, "echo: one\n");
    let sent = fleet.json(&["session", "send", &id, "two"]);
    assert!(sent["turn"].as_str().unwrap().starts_with("turn_"));

    // Wait for the second turn to finish, then read the transcript.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let transcript = fleet.json(&["session", "transcript", &id, "--all"]);
        let text = transcript.to_string();
        if text.contains("echo: two") {
            assert!(text.contains("echo: one"), "{text}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "second turn never finished: {text}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let text = fleet.ok(&["session", "transcript", &id]);
    assert!(
        text.contains("user: one") && text.contains("assistant: echo: one"),
        "{text}"
    );

    // Listing, with filters.
    let all = fleet.json(&["session", "list"]);
    assert_eq!(all.as_array().unwrap().len(), 1);
    let idle = fleet.json(&["session", "list", "--state", "idle"]);
    assert_eq!(idle.as_array().unwrap().len(), 1);
    let running = fleet.json(&["session", "list", "--state", "running"]);
    assert_eq!(running.as_array().unwrap().len(), 0);
    let table = fleet.ok(&["session", "list"]);
    assert!(
        table.contains(&id) && table.contains("lifecycle"),
        "{table}"
    );

    // Compact: an idle session compacts in place as a turn;
    // `--wait` follows it to its end. The answer and the exit codes are the
    // contract.
    let compact = fleet.json(&["session", "compact", &id]);
    assert_eq!(compact["session"], id.as_str(), "{compact}");
    assert_eq!(compact["queued"], false, "{compact}");
    assert!(
        compact["turn"]
            .as_str()
            .is_some_and(|t| t.starts_with("turn_")),
        "{compact}"
    );
    let followed = fleet.ok(&["session", "compact", &id, "--wait", "--json"]);
    let last: Value = serde_json::from_str(followed.lines().last().unwrap()).unwrap();
    assert_eq!(last["type"], "result", "{followed}");
    assert_eq!(last["outcome"]["outcome"], "completed", "{followed}");
    let long = "x".repeat(2_001);
    let err = fleet.fail(&["session", "compact", &id, "--instructions", &long]);
    assert!(err.contains("2000 characters"), "{err}");
    assert_eq!(
        fleet.json(&["session", "show", &id])["state"]["state"],
        "idle"
    );

    // Park, stop.
    fleet.ok(&["session", "park", &id]);
    assert_eq!(
        fleet.json(&["session", "show", &id])["state"]["state"],
        "parked"
    );
    let stop = fleet.output(&["session", "stop", &id]);
    assert!(stop.status.success());
    assert!(String::from_utf8_lossy(&stop.stderr).contains("Stopping"));
    assert_eq!(
        fleet.json(&["session", "show", &id])["state"]["state"],
        "stopped"
    );

    // Fork: a stopped session with turns behind it forks into a new idle one;
    // the source stays stopped.
    let fork = fleet.json(&["session", "fork", &id]);
    let fork_id = fork["id"].as_str().unwrap().to_owned();
    assert_ne!(fork_id, id);
    assert_eq!(fork["title"], "lifecycle (fork)");
    assert_eq!(fork["state"]["state"], "idle");
    assert_eq!(
        fleet.json(&["session", "show", &id])["state"]["state"],
        "stopped"
    );
    let text = fleet.ok(&["session", "transcript", &fork_id]);
    assert!(text.contains("assistant: echo: one"), "{text}");
    let line = fleet.ok(&["session", "fork", &fork_id]);
    assert!(line.contains(&format!("forked from {fork_id}")), "{line}");
    // A session with no turn yet is refused with the reason.
    let fresh = fleet.json(&["session", "new", "--harness", "fake", "--cwd", cwd_path]);
    let err = fleet.fail(&["session", "fork", fresh["id"].as_str().unwrap()]);
    assert!(err.contains("no history"), "{err}");
}

/// `fleet pin`, `fleet unpin` and `fleet pin list`: one JSON outcome per
/// target; a failed target makes the exit code 1 and the others still apply;
/// a repeat is a no-op success; a worktree slugged `list` is named
/// `<project>/list`; a closed pinned session stays listed, marked hidden; no
/// target is a usage error. JSON output and exit codes are the contract.
#[test]
fn pin_unpin_and_pin_list_report_each_target() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    fleet.json(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    let wt = fleet.json(&["wt", "new", "demo", "--slug", "pinme"]);
    let wt_id = wt["worktree"]["id"].as_str().unwrap().to_owned();
    let list_wt = fleet.json(&["wt", "new", "demo", "--slug", "list"]);
    let list_wt_id = list_wt["worktree"]["id"].as_str().unwrap().to_owned();
    let help_wt = fleet.json(&["wt", "new", "demo", "--slug", "help"]);
    let help_wt_id = help_wt["worktree"]["id"].as_str().unwrap().to_owned();
    let new_session = |title: &str| {
        let session = fleet.json(&[
            "session",
            "new",
            "--harness",
            "fake",
            "--worktree",
            "demo/pinme",
            "--title",
            title,
        ]);
        session["id"].as_str().unwrap().to_owned()
    };
    let (s1, s2) = (new_session("one"), new_session("two"));
    let ids = |list: &Value, key: &str| -> Vec<String> {
        list[key]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let row = if key == "worktrees" {
                    &row["worktree"]
                } else {
                    row
                };
                assert_eq!(row["pinned"], true, "{row}");
                row["id"].as_str().unwrap().to_owned()
            })
            .collect()
    };

    let empty = fleet.json(&["pin", "list"]);
    assert!(ids(&empty, "worktrees").is_empty() && ids(&empty, "sessions").is_empty());
    // A global flag before `list` still lists: it never pins the worktree
    // named `list`.
    let flagged: Value = serde_json::from_str(&fleet.ok(&["pin", "--json", "list"])).unwrap();
    assert!(flagged.get("worktrees").is_some(), "{flagged}");
    // With other targets it is a usage error, and nothing is pinned.
    let mixed = fleet.output(&["pin", "--json", "list", &s2]);
    assert_eq!(mixed.status.code(), Some(2), "{mixed:?}");
    assert!(
        fleet
            .json(&["session", "show", &s2])
            .get("pinned")
            .is_none()
    );
    let shown = fleet.json(&["wt", "show", &list_wt_id]);
    assert!(shown["worktree"].get("pinned").is_none(), "{shown}");
    // `help` is a target, not a subcommand.
    let help = fleet.json(&["pin", "help"]);
    assert_eq!(help[0]["id"], help_wt_id.as_str(), "{help}");
    assert_eq!(fleet.json(&["unpin", "help"])[0]["pinned"], false);

    let pinned = fleet.json(&["pin", &s1, "demo/pinme"]);
    assert_eq!(
        pinned,
        serde_json::json!([
            {"target": s1, "kind": "session", "id": s1, "pinned": true},
            {"target": "demo/pinme", "kind": "worktree", "id": wt_id, "pinned": true},
        ])
    );
    // A repeat, by id this time, changes nothing and succeeds.
    assert_eq!(fleet.json(&["pin", &wt_id])[0]["pinned"], true);
    assert_eq!(fleet.json(&["session", "show", &s1])["pinned"], true);
    assert!(
        fleet
            .json(&["session", "show", &s2])
            .get("pinned")
            .is_none()
    );
    let listed = fleet.json(&["pin", "list"]);
    assert_eq!(ids(&listed, "worktrees"), std::slice::from_ref(&wt_id));
    assert_eq!(ids(&listed, "sessions"), std::slice::from_ref(&s1));

    // `list` is the subcommand; the worktree named `list` is `demo/list`.
    let by_scope = fleet.json(&["pin", "demo/list"]);
    assert_eq!(by_scope[0]["id"], list_wt_id.as_str(), "{by_scope}");

    // One unknown target: reported, exit 1, the other target still pinned.
    let out = fleet.output(&["pin", &s2, "no-such-worktree", "--json"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let outcomes: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(outcomes[0]["pinned"], true, "{outcomes}");
    assert_eq!(outcomes[1]["target"], "no-such-worktree", "{outcomes}");
    assert!(
        outcomes[1]["error"]
            .as_str()
            .unwrap()
            .contains("no worktree matches")
    );
    assert!(outcomes[1].get("pinned").is_none(), "{outcomes}");

    // A closed session keeps its pin and stays listed, marked closed.
    fleet.ok(&["session", "close", &s1]);
    let listed = fleet.json(&["pin", "list"]);
    assert_eq!(ids(&listed, "sessions").len(), 2);
    let closed = listed["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == s1.as_str())
        .unwrap();
    assert_eq!(closed["hidden"], true);
    let table = fleet.ok(&["pin", "list"]);
    assert!(
        table.contains("(closed)") && table.contains(&wt_id),
        "{table}"
    );

    let unpinned = fleet.json(&["unpin", &s1, &s2, "demo/pinme", "demo/list"]);
    assert!(
        unpinned
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["pinned"] == false),
        "{unpinned}"
    );
    let empty = fleet.json(&["pin", "list"]);
    assert!(ids(&empty, "worktrees").is_empty() && ids(&empty, "sessions").is_empty());

    for usage in [&["pin"][..], &["unpin"][..], &["unpin", "list"][..]] {
        assert_eq!(fleet.output(usage).status.code(), Some(2), "{usage:?}");
    }
}

/// `session set --harness`: a queued handoff is
/// stored and shown, background work refuses it without `--force` (exit 1,
/// the work named), `--force` lists the work it stops, and
/// `--cancel-handoff` drops it. JSON output and exit codes are the contract.
#[test]
fn session_set_queues_and_cancels_a_harness_handoff() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap().to_owned();

    let queued = fleet.json(&[
        "session",
        "set",
        &id,
        "--harness",
        "codex",
        "--model",
        "gpt-test",
    ]);
    assert_eq!(
        queued["handoff"]["pending"]["harness"]["kind"], "codex",
        "{queued}"
    );
    assert_eq!(
        queued["handoff"]["pending"]["model"], "gpt-test",
        "{queued}"
    );
    assert_eq!(
        queued["harness"]["kind"], "fake",
        "the current harness stays"
    );
    let shown = fleet.ok(&["session", "show", &id]);
    assert!(
        shown.contains("pending handoff") && shown.contains("to codex (gpt-test)"),
        "{shown}"
    );
    let line = fleet.ok(&["session", "set", &id, "--cancel-handoff"]);
    assert!(line.contains("no handoff pending"), "{line}");
    assert!(
        fleet
            .json(&["session", "show", &id])
            .get("handoff")
            .is_none_or(|h| h.get("pending").is_none())
    );

    // Background work: refused without --force, listed with it.
    fleet.ok(&[
        "session",
        "send",
        &id,
        "!background shell npm run dev",
        "--wait",
    ]);
    let deadline = Instant::now() + Duration::from_secs(20);
    while fleet.json(&["session", "show", &id])["background"]
        .as_array()
        .is_none_or(Vec::is_empty)
    {
        assert!(Instant::now() < deadline, "background work never showed");
        std::thread::sleep(Duration::from_millis(50));
    }
    let refused = fleet.output(&["session", "set", &id, "--harness", "codex"]);
    assert_eq!(refused.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    // How much work, by kind; never a task's text (it can hold credentials).
    assert!(
        stderr.contains("(1 shell)") && stderr.contains("force") && !stderr.contains("npm run dev"),
        "{stderr}"
    );
    assert!(
        fleet
            .json(&["session", "show", &id])
            .get("handoff")
            .is_none_or(|h| h.get("pending").is_none())
    );
    // Each task by its token: in the refusal and in `session show`.
    let token = fleet.json(&["session", "show", &id])["background"][0]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(stderr.contains(&format!("(token {token})")), "{stderr}");
    assert!(stderr.contains("--stop <token>"), "{stderr}");
    let shown = fleet.ok(&["session", "show", &id]);
    assert!(shown.contains(&format!("(token {token})")), "{shown}");
    // A force names the tasks it stops: one that names none is refused.
    let unnamed = fleet.output(&["session", "set", &id, "--harness", "codex", "--force"]);
    assert_eq!(unnamed.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&unnamed.stderr);
    assert!(stderr.contains(&format!("(token {token})")), "{stderr}");
    // `--stop` goes only with `--force` (a usage error, exit 2).
    let loose = fleet.output(&[
        "session",
        "set",
        &id,
        "--harness",
        "codex",
        "--stop",
        &token,
    ]);
    assert_eq!(loose.status.code(), Some(2), "{loose:?}");
    let forced = fleet.ok(&[
        "session",
        "set",
        &id,
        "--harness",
        "codex",
        "--force",
        "--stop",
        &token,
    ]);
    assert!(forced.contains("handoff queued: fake → codex"), "{forced}");
    // An ACP agent name on another family is refused before anything is sent.
    let wrong = fleet.fail(&[
        "session",
        "set",
        &id,
        "--harness",
        "codex",
        "--agent",
        "antigravity",
    ]);
    assert!(wrong.contains("`--agent` goes only"), "{wrong}");
    // The machine-readable result carries no task description either.
    let cancel = fleet.ok(&["session", "set", &id, "--cancel-handoff"]);
    assert!(cancel.contains("no handoff pending"), "{cancel}");
    let forced_json = fleet.json(&[
        "session",
        "set",
        &id,
        "--harness",
        "codex",
        "--force",
        "--stop",
        &token,
    ]);
    assert!(
        !forced_json.to_string().contains("npm run dev"),
        "{forced_json}"
    );
    assert!(
        forced_json["background"]
            .as_array()
            .is_some_and(|b| !b.is_empty()),
        "{forced_json}"
    );
    // Kind, short id and start time; never the task's text.
    assert!(
        forced.contains("stops background work: shell ")
            && forced.contains(", started ")
            && forced.contains(" UTC")
            && !forced.contains("npm run dev"),
        "{forced}"
    );

    // Flags that do not go together are refused before anything is sent.
    let err = fleet.fail(&[
        "session",
        "set",
        &id,
        "--harness",
        "codex",
        "--mode",
        "plan",
    ]);
    assert!(err.contains("cannot be used with"), "{err}");
    let err = fleet.fail(&["session", "set", &id, "--force"]);
    assert!(err.contains("--harness"), "{err}");
}

#[test]
fn session_send_attaches_files_by_path() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let cwd_path = cwd.path().to_str().unwrap();
    std::fs::write(cwd.path().join("Build Log.txt"), "error: x\n").unwrap();
    std::fs::write(
        cwd.path().join("shot.png"),
        [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0],
    )
    .unwrap();
    std::fs::create_dir(cwd.path().join("folder")).unwrap();
    let session = fleet.json(&["session", "new", "--harness", "fake", "--cwd", cwd_path]);
    let id = session["id"].as_str().unwrap().to_owned();

    // A relative path is the caller's: run from the folder the files are in.
    let out = fleet
        .cmd(&[
            "session",
            "send",
            &id,
            "look",
            "--attach",
            "Build Log.txt",
            "--attach",
            &format!("{cwd_path}/shot.png"),
            "--wait",
        ])
        .current_dir(cwd.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "echo: look\n");

    // The daemon keeps copies in the session's folder, and the transcript
    // names them.
    let dir = fleet.home.path().join("attachments").join(&id);
    assert!(dir.join("build-log.txt").is_file() && dir.join("shot.png").is_file());
    let text = fleet.ok(&["session", "transcript", &id]);
    assert!(
        text.contains("[attachment Build Log.txt (file, 9 B)")
            && text.contains("[attachment shot.png (image, 9 B)"),
        "{text}"
    );

    // A folder is refused with the reason, and nothing is sent.
    let why = fleet.fail(&[
        "session",
        "send",
        &id,
        "nope",
        "--attach",
        &format!("{cwd_path}/folder"),
    ]);
    assert!(why.contains("is a folder"), "{why}");
}

#[test]
fn session_resume_brings_a_stopped_session_back_and_a_send_resumes_it_too() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let cwd_path = cwd.path().to_str().unwrap();
    let session = fleet.json(&["session", "new", "--harness", "fake", "--cwd", cwd_path]);
    let id = session["id"].as_str().unwrap().to_owned();
    assert_eq!(
        fleet.ok(&["session", "send", &id, "one", "--wait"]),
        "echo: one\n"
    );

    // Nothing to resume while it is live; the command says so and succeeds.
    let text = fleet.ok(&["session", "resume", &id]);
    assert!(text.contains("nothing to resume"), "{text}");

    // Stopped: a send resumes it and runs as the turn, no resume first.
    fleet.ok(&["session", "stop", &id]);
    assert_eq!(
        fleet.json(&["session", "show", &id])["state"]["state"],
        "stopped"
    );
    assert_eq!(
        fleet.ok(&["session", "send", &id, "two", "--wait"]),
        "echo: two\n"
    );

    // `resume` brings it back too, without sending anything: the agent is up
    // and idle.
    fleet.ok(&["session", "stop", &id]);
    let text = fleet.ok(&["session", "resume", &id]);
    assert!(
        text.contains(&format!("session {id} resumed (idle")),
        "{text}"
    );
    assert_eq!(
        fleet.json(&["session", "show", &id])["state"]["state"],
        "idle"
    );
    assert_eq!(
        fleet.ok(&["session", "send", &id, "three", "--wait"]),
        "echo: three\n"
    );

    // `--tree` reaches the stopped descendants too (here: just itself).
    fleet.ok(&["session", "stop", &id, "--tree"]);
    let outcome = fleet.json(&["session", "resume", &id, "--tree"]);
    assert_eq!(outcome["resumed"], serde_json::json!([id]));
    assert_eq!(outcome["session"]["state"]["state"], "idle");

    // A harness that cannot resume is refused, with the reason, whether
    // asked to resume or sent a message.
    let fragile = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:resume=0",
        "--cwd",
        cwd_path,
    ]);
    let fragile = fragile["id"].as_str().unwrap().to_owned();
    fleet.ok(&["session", "stop", &fragile]);
    let why = fleet.fail(&["session", "resume", &fragile]);
    assert!(why.contains("cannot resume a conversation"), "{why}");
    let why = fleet.fail(&["session", "send", &fragile, "hello"]);
    assert!(why.contains("cannot resume a conversation"), "{why}");
    assert_eq!(
        fleet.json(&["session", "show", &fragile])["state"]["state"],
        "stopped"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn session_resume_reports_pending_model_confirmation() {
    use fleet_core::{RequestId, SessionId, Timestamp};
    use fleet_protocol::{RequestBody, StopScope};
    let id = SessionId::new();
    let child = SessionId::new();
    let orphan = SessionId::new();
    let orphan_revision = RequestId::new();
    for tree in [false, true] {
        for state in ["choice_required", "pending_confirmation", "orphaned"] {
            let revision = RequestId::new();
            let pending = state == "pending_confirmation";
            let mut outcome = serde_json::json!({
                "session": {
                    "id": id, "root": id, "depth": 0, "cwd": ".", "harness": {"kind": "acp"},
                    "permission_mode": "ask", "title": "Root", "state": {"state": "idle"},
                    "native": {}, "speed": "normal", "tab_order": 0,
                    "created_at": Timestamp(0), "last_active_at": Timestamp(0),
                    "model_hold": {"reason": "waiting for confirmation"}
                },
                "model_choice_state": state,
            });
            if tree {
                outcome["resumed"] = serde_json::json!([child, orphan]);
                outcome["model_held"] = serde_json::json!([child]);
                outcome["model_reaffirm"] = serde_json::json!([{
                    "session": orphan,
                    "candidate": {"revision": orphan_revision, "model": "child-model", "reasoning_effort": "low"},
                }]);
            }
            if pending {
                outcome["model_confirmation_pending"] = Value::Bool(true);
            }
            if state == "orphaned" {
                outcome["model_choice_candidate"] = serde_json::json!({
                    "revision": revision, "model": "replacement", "reasoning_effort": null,
                });
            }
            for json in [false, true] {
                let id_arg = id.to_string();
                let mut args = vec!["session", "resume", &id_arg];
                if tree {
                    args.push("--tree");
                }
                if json {
                    args.push("--json");
                }
                let scope = if tree {
                    StopScope::Tree
                } else {
                    StopScope::Session
                };
                let output = run_model_guard_cli(
                    &args,
                    RequestBody::ResumeSession { id, scope },
                    serde_json::json!({"ok": {"type": "resumed", "data": outcome}}),
                )
                .await;
                assert_eq!(
                    output.status.code(),
                    Some(0),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                let stdout = String::from_utf8(output.stdout).unwrap();
                if json {
                    let mut expected = outcome.clone();
                    expected["session"]["labels"] = serde_json::json!({});
                    assert_eq!(serde_json::from_str::<Value>(&stdout).unwrap(), expected);
                } else {
                    let root = stdout
                        .lines()
                        .find(|line| line.starts_with(&format!("session {id}:")))
                        .unwrap();
                    assert_eq!(root.contains("choice is being saved"), pending, "{root}");
                    assert_eq!(
                        root.contains("fleet session set"),
                        state == "choice_required",
                        "{root}"
                    );
                    if state == "orphaned" {
                        assert!(
                            stdout.contains("saved model replacement, effort default"),
                            "{stdout}"
                        );
                        assert!(
                            stdout.contains(&format!("--reaffirm-model-choice {revision}")),
                            "{stdout}"
                        );
                    }
                    if tree {
                        assert!(
                            stdout
                                .lines()
                                .any(|line| line.starts_with(&format!("session {child}:"))
                                    && line.contains("fleet session set")),
                            "{stdout}"
                        );
                        let orphan_lines: Vec<_> = stdout
                            .lines()
                            .filter(|line| line.starts_with(&format!("session {orphan}")))
                            .collect();
                        assert!(
                            orphan_lines.iter().any(|line| {
                                line.contains(&format!(
                            "fleet session set {orphan} --reaffirm-model-choice {orphan_revision}"
                        )) && line.contains("saved model child-model, effort low")
                            }),
                            "{stdout}"
                        );
                        assert!(
                            !orphan_lines
                                .iter()
                                .any(|line| line.contains("first message")),
                            "{stdout}"
                        );
                    }
                }
            }
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn session_discard_staged_uploads_json_and_exit_codes() {
    use serde_json::json;

    let session = fleet_core::SessionId::new();
    let id = session.to_string();
    let args = ["--json", "session", "discard-staged-uploads", &id];
    let request = fleet_protocol::RequestBody::DiscardStagedUploads { session };
    let ok = run_model_guard_cli(&args, request.clone(), json!({"ok": {"type": "ok"}})).await;
    assert_eq!(ok.status.code(), Some(0));
    assert_eq!(
        serde_json::from_slice::<Value>(&ok.stdout).unwrap(),
        json!({"session": session, "status": "discarded staged uploads"})
    );
    let refused = run_model_guard_cli(
        &args,
        request,
        json!({"err": {"code": "conflict", "message": "staged uploads are in use"}}),
    )
    .await;
    assert_eq!(refused.status.code(), Some(1));
    assert_eq!(refused.stdout, [] as [u8; 0]);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("staged uploads are in use"));
    let mut old = fleet_protocol::Manifest::current();
    old.methods
        .retain(|method| method != "discard_staged_uploads");
    let gated =
        run_with_contract_daemon(&args, old, [], async |mut cmd| cmd.output().await.unwrap()).await;
    assert_eq!(gated.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&gated.stderr).contains("discard_staged_uploads"));
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_copy_store_json_refusal_and_an_old_daemon() {
    use serde_json::json;

    let args = ["--json", "daemon", "copy-store"];
    let request = fleet_protocol::RequestBody::CopyStore;
    let ok = run_model_guard_cli(&args, request.clone(), json!({"ok": {"type": "ok"}})).await;
    assert_eq!(ok.status.code(), Some(0));
    let shown = serde_json::from_slice::<Value>(&ok.stdout).unwrap();
    assert_eq!(shown, json!({"status": "started"}));
    let reason = json!({"err": {"code": "conflict", "message": "a copy of the store runs"}});
    let refused = run_model_guard_cli(&args, request, reason).await;
    assert_eq!(refused.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("a copy of the store runs"));
    let mut old = fleet_protocol::Manifest::current();
    old.methods.retain(|method| method != "copy_store");
    let gated =
        run_with_contract_daemon(&args, old, [], async |mut cmd| cmd.output().await.unwrap()).await;
    assert_eq!(gated.status.code(), Some(1));
    let text = String::from_utf8_lossy(&gated.stderr);
    assert!(
        text.contains("the daemon does not support `copy_store`"),
        "{text}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn session_repair_acp_binding_json_and_refusal_exit_code() {
    let help = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(["session", "repair-acp-binding", "--help"])
        .output()
        .unwrap();
    assert_eq!(
        help.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&help.stderr)
    );
    let id = fleet_core::SessionId::new();
    let expected: fleet_protocol::RequestBody = serde_json::from_value(serde_json::json!({
        "method": "repair_acp_binding", "params": {"id": id},
    }))
    .unwrap();
    let session = serde_json::json!({
        "id": id, "root": id, "depth": 0, "cwd": ".",
        "harness": {"kind": "acp", "agent": "synthetic"}, "permission_mode": "ask",
        "title": "Saved ACP conversation", "state": {"state": "parked"},
        "native": {"id": "synthetic-native"}, "speed": "normal", "tab_order": 0,
        "created_at": fleet_core::Timestamp(0), "last_active_at": fleet_core::Timestamp(0),
    });
    let id = id.to_string();
    let args = ["--json", "session", "repair-acp-binding", &id];
    let ok = run_model_guard_cli(
        &args,
        expected.clone(),
        serde_json::json!({"ok": {"type": "session", "data": session}}),
    )
    .await;
    assert_eq!(ok.status.code(), Some(0), "{:?}", ok.stderr);
    let returned: Value = serde_json::from_slice(&ok.stdout).unwrap();
    assert_eq!(returned["id"], id);
    assert_eq!(returned["native"]["id"], "synthetic-native");
    assert_eq!(returned["state"]["state"], "parked");

    let message = fleet_core::acp_lifecycle::BINDING_CONFLICT;
    let refused = run_model_guard_cli(
        &args,
        expected,
        serde_json::json!({"err": {"code": "conflict", "message": message}}),
    )
    .await;
    assert_eq!(refused.status.code(), Some(1));
    assert_eq!(refused.stdout, [] as [u8; 0]);
    assert!(String::from_utf8_lossy(&refused.stderr).contains(message));
}

#[cfg(unix)]
#[tokio::test]
async fn session_acp_fences_reports_rowless_attempts_and_refuses_unsafe_retry() {
    use fleet_core::{OperationId, SessionId};
    use fleet_protocol::RequestBody;

    let session = SessionId::new();
    let attempt = OperationId::new();
    let page = serde_json::json!({"entries": [{
        "session": session, "attempt": attempt, "row_retained": false,
        "reason": "ACP lifecycle operation has no confirmed outcome", "next_action": "await_proof",
    }]});
    let listed = run_model_guard_cli(
        &["--json", "session", "acp-fences"],
        RequestBody::AcpFences {
            after: None,
            retry: None,
        },
        serde_json::json!({"ok": {"type": "acp_fences", "data": page}}),
    )
    .await;
    assert_eq!(listed.status.code(), Some(0), "{:?}", listed.stderr);
    assert_eq!(
        serde_json::from_slice::<Value>(&listed.stdout).unwrap(),
        page
    );

    let reason = "ACP operation remains fenced until settlement is proved";
    let refused = run_model_guard_cli(
        &[
            "--json",
            "session",
            "acp-fences",
            "--retry",
            &attempt.to_string(),
        ],
        RequestBody::AcpFences {
            after: None,
            retry: Some(attempt),
        },
        serde_json::json!({"err": {"code": "conflict", "message": reason}}),
    )
    .await;
    assert_eq!(refused.status.code(), Some(1));
    assert_eq!(refused.stdout, [] as [u8; 0]);
    assert!(String::from_utf8_lossy(&refused.stderr).contains(reason));
}

#[cfg(unix)]
#[tokio::test]
async fn session_send_during_model_confirmation_exits_without_started_turn_json() {
    use fleet_core::SessionId;
    use fleet_protocol::{RequestBody, request::SendOptions};

    let id = SessionId::new();
    let text = "Continue.";
    let message = "the model choice is being saved; retry after it is saved";
    let output = run_model_guard_cli(
        &["--json", "session", "send", &id.to_string(), text],
        RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session: id,
            input: fleet_core::event::TurnInput::text(text),
            options: SendOptions::default(),
            source_label: None,
        },
        serde_json::json!({"err": {"code": "unavailable", "message": message}}),
    )
    .await;
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(output.stdout.is_empty(), "{:?}", output.stdout);
    assert!(stderr.contains(message), "{stderr}");
}

#[cfg(unix)]
#[tokio::test]
async fn session_send_held_json_and_wait() {
    use fleet_core::event::{EventKind, SessionEvent};
    use fleet_core::{SessionId, TurnId, event::TurnInput};
    use fleet_protocol::SessionStateKind::{Idle, Parked};
    use fleet_protocol::response::HELD_TURN_MESSAGE;
    use fleet_protocol::{
        ClientMessage, Cursor, Epoch, ProtoError, RequestBody, Response, ResponseBody,
        ServerMessage, SubscriptionId,
    };
    use fleet_protocol::{EventBody, EventEnvelope, SnapshotReason};
    use futures::{SinkExt as _, StreamExt as _};

    let session = SessionId::new();
    let session_arg = session.to_string();
    let turn = TurnId::new();
    let text = "Continue.";
    let busy = "session is busy";
    for (wait, guarded, next_turn) in [
        (false, false, false),
        (false, true, false),
        (true, false, false),
        (false, false, true),
        (true, false, true),
        (true, true, true),
    ] {
        let started = wait && guarded && next_turn;
        let mut args = vec!["--json", "session", "send", &session_arg, text];
        if next_turn {
            args.push("--next-turn");
        }
        if guarded {
            args.extend(["--if-state", "idle,parked"]);
        }
        if wait {
            args.push("--wait");
        }
        let output = run_with_scripted_daemon(
            &args,
            fleet_protocol::Manifest::current(),
            async |mut command| command.output().await.unwrap(),
            async move |mut peer, _| {
                if wait {
                    let ClientMessage::Request(watch) =
                        peer.next().await.unwrap().unwrap().unwrap()
                    else {
                        panic!("expected a subscription");
                    };
                    assert!(matches!(watch.body, RequestBody::Subscribe { filter, .. }
                        if filter.sessions == [session]));
                    peer.send(ServerMessage::Response(Response::ok(
                        watch.id,
                        ResponseBody::Subscribed {
                            sub: SubscriptionId(1),
                            cursor: Cursor {
                                epoch: Epoch(1),
                                seq: 0,
                            },
                        },
                    )))
                    .await
                    .unwrap();
                }
                let ClientMessage::Request(send) = peer.next().await.unwrap().unwrap().unwrap()
                else {
                    panic!("expected a send");
                };
                assert!(
                    matches!(send.body, RequestBody::SendTurn { session: id, input, options, if_busy, .. }
                    if id == session && input == TurnInput::text(text) && !options.steer
                        && if_busy.is_queue() && options.if_state == guarded.then(|| vec![Idle, Parked]))
                );
                assert_eq!(send.meta.next_turn, next_turn);
                assert_eq!(send.meta.hold_if_busy, !wait && !next_turn);
                if wait && next_turn {
                    let state = fleet_core::model::SessionState::Running { turn };
                    for seq in 1..=1026 {
                        let body = if seq == 1026 {
                            EventBody::SnapshotRequired { reason: SnapshotReason::Lagged }
                        } else {
                            let kind = EventKind::State { state: state.clone() };
                            let event = SessionEvent { session, seq, at: fleet_core::Timestamp(0), kind };
                            EventBody::Session { project: None, event }
                        };
                        let cursor = Cursor { epoch: Epoch(1), seq };
                        let event = EventEnvelope { sub: SubscriptionId(1), cursor, body };
                        peer.feed(ServerMessage::Event(event)).await.unwrap();
                    }
                }
                let reply = if started {
                    Response::ok(send.id, ResponseBody::TurnStarted { turn })
                } else if wait && !next_turn {
                    Response::err(send.id, ProtoError::conflict(busy))
                } else {
                    Response::ok(
                        send.id,
                        ResponseBody::TurnHeld {
                            turn,
                            message: HELD_TURN_MESSAGE.into(),
                        },
                    )
                };
                peer.send(ServerMessage::Response(reply)).await.unwrap();
                while let Some(Ok(Ok(ClientMessage::Request(request)))) = peer.next().await {
                    assert!(matches!(request.body, RequestBody::Unsubscribe { .. }));
                }
            },
        )
        .await;
        if started {
            let error = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1));
            assert!(error.contains(&format!("events may have been missed for turn {turn}")));
        } else if wait && !next_turn {
            assert_eq!(output.status.code(), Some(1));
            assert_eq!(output.stdout, b"");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(busy), "{stderr}");
        } else {
            assert_eq!(output.status.code(), Some(0), "{:?}", output.stderr);
            let stdout = String::from_utf8(output.stdout).unwrap();
            let value: Value = serde_json::from_str(stdout.lines().next_back().unwrap()).unwrap();
            assert_eq!(value["status"], "held");
            assert_eq!(value["turn"], turn.to_string());
            let message = value["message"].as_str().unwrap();
            assert_eq!(message, HELD_TURN_MESSAGE);
            assert!(
                message.contains("Fleet did not send the message")
                    && message.contains("check the session")
                    && !message.contains("if it is not there")
                    && !message.contains("for the next turn"),
                "{message}"
            );
        }
    }
}

#[tokio::test]
async fn session_send_replayed_turn() {
    use fleet_protocol::{ClientMessage, Manifest, RequestBody, encode_message_into};
    use futures::{SinkExt as _, StreamExt as _};
    use serde_json::json;

    let hint = "Fleet gave this to the agent, but does not know if it ran. Look at the chat first.";
    let session = fleet_core::SessionId::new().to_string();
    let turn = fleet_core::TurnId::new();
    for (status, wait, code) in [
        ("legacy", false, 0),
        ("running", false, 0),
        ("completed", false, 0),
        ("end_unknown", false, 0),
        ("end_unknown", true, 1),
        ("completed", true, 0),
        ("interrupted", true, 1),
        ("failed", false, 0),
        ("failed", true, 1),
    ] {
        let mut args = vec!["--json", "session", "send", &session, "hi"];
        if status == "failed" {
            args.remove(0);
        }
        args.extend(["--idempotency-key", "retry"]);
        if wait {
            args.push("--wait");
        }
        let mut manifest = Manifest::current();
        let feature = "send_turn.replayed_reply";
        if status == "legacy" {
            manifest.features.retain(|name| name != feature);
        }
        let output = run_with_scripted_daemon(&args, manifest, async |mut command| command.output().await.unwrap(), async move |mut peer, codec| {
            while let Some(Ok(Ok(ClientMessage::Request(request)))) = peer.next().await {
                let body = match request.body {
                    RequestBody::Subscribe { .. } => json!({"type":"subscribed","data":{"sub":1,"cursor":{"epoch":1,"seq":0}}}),
                    RequestBody::SendTurn { .. } if status == "legacy" => json!({"type":"turn_started","data":{"turn":turn}}),
                    RequestBody::SendTurn { .. } => {
                        let state = if matches!(status, "end_unknown" | "running") { json!({"status":status}) } else { json!({"status":"ended","outcome":{"outcome":status,"message":"bad\u{1b}[2J\u{7}","retryable":false}}) };
                        json!({"type":"turn_replayed","data":{"turn":turn,"state":state}})
                    }
                    RequestBody::GetSessionDetail { id } => json!({"type":"session_detail","data":{"session":{
                        "id":id,"root":id,"depth":0,"cwd":".","harness":{"kind":"fake"},
                        "permission_mode":"ask","title":"Replay","state":{"state":"idle"},
                        "native":{},"created_at":0,"last_active_at":0
                    }}}),
                    RequestBody::Unsubscribe { .. } => break,
                    _ => panic!("unexpected request"),
                };
                let reply = json!({"type":"response","data":{"id":request.id,"result":{"ok":body}}});
                encode_message_into(peer.write_buffer_mut(), codec, &reply, fleet_protocol::MAX_FRAME_LEN).unwrap();
                peer.flush().await.unwrap();
            }
        }).await;
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        if wait && status == "end_unknown" {
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(error.contains(hint));
        } else if status == "failed" {
            let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
            assert!(text.contains("bad?[2J?") && !text.contains('\u{1b}'));
        } else {
            let result: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(result["turn"], turn.to_string());
            if wait {
                assert_eq!(result["outcome"]["outcome"], status);
            } else if status != "legacy" {
                let expected = match status {
                    "running" => "already running",
                    "completed" => "already ended: completed",
                    _ => hint,
                };
                assert_eq!(result["status"], expected);
            }
        }
    }
}

#[test]
fn session_send_help_explains_holding() {
    let help = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(["session", "send", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success());
    let output = String::from_utf8(help.stdout).unwrap();
    let help = output.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(help.contains("top-level Antigravity session"), "{help}");
    assert!(help.contains("A key prevents holding."), "{help}");
}

#[cfg(unix)]
#[tokio::test]
async fn session_send_priority_conflict_is_discoverable_without_a_notice() {
    use fleet_core::{SessionId, TurnId, event::TurnInput};
    use fleet_protocol::{RequestBody, ResponseBody, request::SendOptions};
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    let id = SessionId::new();
    let id_arg = id.to_string();
    let text = "Continue.";
    let error = serde_json::json!({
        "code": "conflict", "message": "input was not sent",
        "holder": "person", "retry_after_ms": 1000
    });
    let send = RequestBody::SendTurn {
        session: id,
        input: TurnInput::text(text),
        options: SendOptions::default(),
        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
        source_label: None,
    };
    let refused = serde_json::json!({"err": error});
    for json in [false, true] {
        let mut args = vec!["session", "send", &id_arg, text];
        if json {
            args.push("--json");
        }
        let output = run_model_guard_cli(&args, send.clone(), refused.clone()).await;
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stdout, b"");
        let stderr = String::from_utf8(output.stderr).unwrap();
        if json {
            assert_eq!(serde_json::from_str::<Value>(&stderr).unwrap(), error);
        } else {
            assert!(stderr.contains("holder: person"), "{stderr}");
            assert!(stderr.contains("retry after 1000 ms"), "{stderr}");
        }
    }

    let turn = TurnId::new();
    let accepted = serde_json::json!({"ok": ResponseBody::TurnStarted { turn }});
    let retry = run_model_guard_cli(
        &["--json", "session", "send", &id_arg, text],
        send.clone(),
        accepted.clone(),
    )
    .await;
    assert_eq!(retry.status.code(), Some(0));
    let result: Value = serde_json::from_slice(&retry.stdout).unwrap();
    assert_eq!(result["turn"], turn.to_string());

    run_with_contract_daemon(
        &["serve", "mcp"],
        fleet_protocol::Manifest::current(),
        [(send.clone(), refused), (send, accepted)],
        async |mut command| {
            let mut child = command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let mut input = child.stdin.take().unwrap();
            let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
            let initialize = serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {"protocolVersion": "2025-03-26", "capabilities": {},
                           "clientInfo": {"name": "contract", "version": "1"}}
            });
            input.write_all(format!("{initialize}\n").as_bytes()).await.unwrap();
            let response: Value = serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
            assert!(response["result"].is_object(), "{response}");
            input
                .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
                .await
                .unwrap();
            for request_id in [2, 3] {
                let request = serde_json::json!({
                    "jsonrpc": "2.0", "id": request_id, "method": "tools/call",
                    "params": {"name": "fleet_session_send", "arguments": {"session": id, "text": text}}
                });
                input.write_all(format!("{request}\n").as_bytes()).await.unwrap();
                let response: Value = serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(response["id"], request_id);
                let result = &response["result"];
                let body: Value = serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
                if request_id == 2 {
                    assert_eq!(result["isError"], true);
                    assert_eq!(body, error);
                } else {
                    assert_ne!(result["isError"], true);
                    assert_eq!(body["turn"], turn.to_string());
                }
            }
            drop(input);
            assert!(child.wait().await.unwrap().success());
        },
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn session_show_dispatch_recovery_status_is_a_client_contract() {
    use fleet_core::{SessionId, Timestamp, TurnId};
    use fleet_protocol::{PageRequest, RequestBody};
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    let id = SessionId::new();
    let id_arg = id.to_string();
    let turn = TurnId::new();
    let reason = "process exit not confirmed";
    let repaired_turn = TurnId::new();
    let repair = serde_json::json!({
        "session": id, "turn": repaired_turn, "at": Timestamp(0),
        "state": "stopped", "parked": false, "fenced": true,
    });
    let (completed, failed, open) = (TurnId::new(), TurnId::new(), TurnId::new());
    let failure = serde_json::json!({
        "outcome": "failed", "message": "synthetic failure", "retryable": false
    });
    let name = "m\nstate  idle";
    let replies = || {
        [
            (
                RequestBody::GetSessionDetail { id },
                serde_json::json!({"ok": {"type": "session_detail", "data": {
                    "session": {
                        "id": id, "root": id, "depth": 0, "cwd": ".", "harness": {"kind": "acp"},
                        "permission_mode": "ask", "title": "Synthetic session", "state": {"state": "stopped"},
                        "native": {}, "created_at": Timestamp(0), "last_active_at": Timestamp(0)
                    },
                    "dispatch_blocked": reason,
                    "dispatch_unconfirmed": turn,
                    "dispatch_repair": repair,
                    "background_command": true,
                }}}),
            ),
            (
                RequestBody::GetSessionUsage {
                    session: id,
                    page: PageRequest::default(),
                },
                serde_json::json!({"ok": {"type": "session_usage", "data": {
                    "total": {"model": name}, "recorded_turns": 3, "reported_turns": 0, "turns": {"items": [
                        {"turn": completed, "started_at": Timestamp(1), "ended_at": Timestamp(2),
                         "outcome": {"outcome": "completed"}, "usage": null},
                        {"turn": failed, "started_at": Timestamp(3), "ended_at": Timestamp(4),
                         "outcome": failure, "usage": null},
                        {"turn": open, "started_at": Timestamp(5), "ended_at": null,
                         "usage": {"effort": name, "models": [{"model": "model-a"}, {"model": name}]}},
                    ]}
                }}}),
            ),
        ]
    };
    for json in [false, true] {
        let mut args = vec!["session", "show", &id_arg];
        if json {
            args.push("--json");
        }
        let output = run_with_contract_daemon(
            &args,
            fleet_protocol::Manifest::current(),
            replies(),
            async |mut command| command.output().await.unwrap(),
        )
        .await;
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        if json {
            let response: Value = serde_json::from_str(&text).unwrap();
            let _: fleet_core::model::Session = serde_json::from_str(&text).unwrap();
            assert_eq!(response["state"]["state"], "stopped");
            assert_eq!(response["dispatch_blocked"], reason);
            assert_eq!(response["dispatch_unconfirmed"], turn.to_string());
            assert_eq!(response["dispatch_repair"], repair);
            assert_eq!(
                response["background"],
                serde_json::json!([{
                    "kind": "other", "id": "", "description": "background-cmd", "started_at": 0
                }])
            );
            let turns = &response["usage"]["turns"]["items"];
            assert_eq!(turns[0]["outcome"]["outcome"], "completed");
            assert_eq!(turns[1]["outcome"], failure);
            assert!(turns[2].get("outcome").is_none(), "{turns}");
        } else {
            assert!(
                text.lines().any(|line| line.starts_with("background ")
                    && line.split_whitespace().last() == Some("background-cmd")),
                "{text}"
            );
            for (turn, word) in [
                (completed, "completed"),
                (failed, "failed"),
                (open, "unknown"),
            ] {
                assert!(text.contains(&format!("{turn} outcome={word} ")), "{text}");
            }
            assert!(
                text.contains(&format!("dispatch blocked: {reason}")),
                "{text}"
            );
            assert!(text.contains(&format!("turn {repaired_turn}")), "{text}");
            assert!(text.contains("ordinary forks remain blocked"), "{text}");
            let models = text.lines().filter(|row| row.starts_with("    input="));
            assert_eq!(models.count(), 2, "one line for each model: {text}");
            // A line break in a model or an effort makes no row.
            let rows = text.lines().filter(|row| row.starts_with("state"));
            assert_eq!(rows.count(), 1, "{text}");
            assert!(
                text.contains(&format!("dispatch unconfirmed: {turn}")),
                "{text}"
            );
        }
    }
    let run_mcp = async |mut command: tokio::process::Command| {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        let initialize = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-03-26", "capabilities": {},
                       "clientInfo": {"name": "contract", "version": "1"}}
        });
        input
            .write_all(format!("{initialize}\n").as_bytes())
            .await
            .unwrap();
        let response: Value =
            serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
        assert!(response["result"].is_object(), "{response}");
        input
            .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
            .await
            .unwrap();
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "fleet_session", "arguments": {"session": id}}
        });
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let response: Value =
            serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
        let result = &response["result"];
        assert_ne!(result["isError"], true, "{response}");
        let body: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["state"], "stopped");
        assert_eq!(body["dispatch_blocked"], reason);
        assert_eq!(body["dispatch_unconfirmed"], turn.to_string());
        assert!(body.get("dispatch_repair").is_none(), "{body}");
        assert!(body.get("background").is_none(), "{body}");
        drop(input);
        assert!(child.wait().await.unwrap().success());
    };
    run_with_contract_daemon(
        &["serve", "mcp"],
        fleet_protocol::Manifest::current(),
        replies(),
        run_mcp,
    )
    .await;
}

#[cfg(unix)]
async fn run_model_guard_cli(
    args: &[&str],
    expected: fleet_protocol::RequestBody,
    result: Value,
) -> Output {
    run_scripted_cli(args, [(expected, result)]).await
}

/// A JSON error keeps every character, with its control codes escaped.
#[tokio::test]
async fn a_json_error_keeps_every_character() {
    use fleet_protocol::{ErrorCode, ProtoError, RequestBody::ListExtensionApprovals as List};
    let words = "a\u{1b}\u{9b}\u{7f}\u{202e}b";
    let error = ProtoError::new(ErrorCode::StateMismatch, words);
    let replies = [(List { after: None }, serde_json::json!({ "err": error }))];
    let out = run_scripted_cli(&["--json", "plugin", "approvals"], replies).await;
    let text = String::from_utf8(out.stderr).unwrap();
    assert!(!text.contains(['\u{1b}', '\u{9b}', '\u{7f}']), "{text:?}");
    let error: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(error["message"], words, "{text:?}");
}

#[cfg(unix)]
async fn run_scripted_cli(
    args: &[&str],
    replies: impl IntoIterator<Item = (fleet_protocol::RequestBody, Value)>,
) -> Output {
    run_with_contract_daemon(
        args,
        fleet_protocol::Manifest::current(),
        replies,
        async |mut command| command.output().await.unwrap(),
    )
    .await
}

#[cfg(unix)]
async fn run_with_contract_daemon<T>(
    args: &[&str],
    manifest: fleet_protocol::Manifest,
    replies: impl IntoIterator<Item = (fleet_protocol::RequestBody, Value)>,
    run: impl AsyncFnOnce(tokio::process::Command) -> T,
) -> T {
    use fleet_protocol::{ClientMessage, MAX_FRAME_LEN, encode_message_into};
    use futures::{SinkExt as _, StreamExt as _};

    run_with_scripted_daemon(args, manifest, run, async move |mut peer, codec| {
        for (expected, result) in replies {
            let ClientMessage::Request(request) = peer.next().await.unwrap().unwrap().unwrap()
            else {
                panic!("expected request");
            };
            assert_eq!(request.body, expected);
            let reply = serde_json::json!({
                "type": "response", "data": {"id": request.id, "result": result}
            });
            encode_message_into(peer.write_buffer_mut(), codec, &reply, MAX_FRAME_LEN).unwrap();
            peer.flush().await.unwrap();
        }
        assert!(matches!(
            peer.next().await,
            None | Some(Ok(Ok(ClientMessage::Goodbye)))
        ));
    })
    .await
}

#[cfg(unix)]
#[tokio::test]
async fn broken_pipe_at_handshake_is_a_connection_error() {
    for args in [["session", "list"], ["remote", "--json"]] {
        let output = run_with_socket(
            &args,
            async |mut cmd| cmd.output().await.unwrap(),
            async |stream, _| drop(stream),
        )
        .await;
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        if args[0] == "remote" {
            let body: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert!(body["error"].as_str().unwrap().contains("daemon"));
        } else {
            assert!(String::from_utf8_lossy(&output.stderr).contains("daemon"));
        }
    }
}

#[tokio::test]
async fn disconnect_after_handshake_keeps_failure_with_closed_stdout() {
    use fleet_protocol::{ClientMessage, Manifest, RequestBody};
    use futures::StreamExt as _;

    for closed in [false, true] {
        let output = run_with_scripted_daemon(
            &["remote", "--json"],
            Manifest::current(),
            async |mut cmd| {
                if closed {
                    let (reader, writer) = std::io::pipe().unwrap();
                    drop(reader);
                    cmd.stdout(Stdio::from(writer));
                }
                cmd.spawn().unwrap().wait_with_output().await.unwrap()
            },
            async |mut peer, _| {
                assert!(
                    matches!(peer.next().await, Some(Ok(Ok(ClientMessage::Request(request))))
                    if request.body == RequestBody::GetRemoteControl)
                );
            },
        )
        .await;
        assert_eq!(output.status.code(), Some(1), "closed={closed}: {output:?}");
        if closed {
            assert!(String::from_utf8_lossy(&output.stderr).contains("disconnect"));
        } else {
            let body: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert!(body["error"].as_str().unwrap().contains("disconnect"));
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn broken_pipe_after_head_is_success() {
    let row =
        serde_json::json!({"kind": "acp", "capabilities": fleet_core::Capabilities::default()});
    let reply = serde_json::json!({"ok": {"type": "harnesses", "data": vec![row; 4096]}});
    let output = run_with_contract_daemon(
        &["harnesses"],
        fleet_protocol::Manifest::current(),
        [(fleet_protocol::RequestBody::ListHarnesses, reply)],
        async |mut cmd| {
            let mut child = cmd.spawn().unwrap();
            let reader: Stdio = child.stdout.take().unwrap().try_into().unwrap();
            let first = tokio::process::Command::new("head")
                .args(["-n", "1"])
                .stdin(reader)
                .kill_on_drop(true)
                .output()
                .await
                .unwrap();
            assert!(first.stdout.starts_with(b"HARNESS"), "{first:?}");
            child.wait_with_output().await.unwrap()
        },
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert_eq!(output.stderr, b"");
}

#[cfg(unix)]
async fn run_with_socket<T>(
    args: &[&str],
    run: impl AsyncFnOnce(tokio::process::Command) -> T,
    serve: impl AsyncFnOnce(tokio::net::UnixStream, &[u8]),
) -> T {
    use fleet_core::Timestamp;
    use fleet_protocol::ProtocolRange;

    let home = tempfile::Builder::new()
        .prefix("fl")
        .tempdir_in("/tmp")
        .unwrap();
    let paths = fleet_client::Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let token = b"synthetic-model-guard-test-token";
    std::fs::write(&paths.token, token).unwrap();
    let listener = tokio::net::UnixListener::bind(&paths.socket).unwrap();
    std::fs::write(
        &paths.discovery,
        serde_json::to_vec(&fleet_client::Discovery {
            pid: std::process::id(),
            started_at: Timestamp(0),
            version: "fake".into(),
            protocol: ProtocolRange::CURRENT,
            socket: paths.socket.clone(),
            mcp_http: None,
        })
        .unwrap(),
    )
    .unwrap();
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_fleet"));
    cmd.arg("--home")
        .arg(home.path())
        .arg("--fleetd")
        .arg(home.path().join("no-daemon"))
        .args(args)
        .env_remove("FLEET_SESSION_CREDENTIAL")
        .env_remove("FLEET_SESSION_HOME")
        .env("FLEET_SPAWN_TIMEOUT", "5")
        .env_remove("FLEET_NO_START")
        .env("TOKIO_WORKER_THREADS", "2")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let serve = async {
        let (stream, _) = listener.accept().await.unwrap();
        Box::pin(serve(stream, token)).await;
    };
    let (output, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run(cmd), serve)
    })
    .await
    .unwrap();
    assert_eq!(
        listener.into_std().unwrap().accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    output
}

#[cfg(unix)]
async fn run_with_scripted_daemon<T>(
    args: &[&str],
    manifest: fleet_protocol::Manifest,
    run: impl AsyncFnOnce(tokio::process::Command) -> T,
    script: impl AsyncFnOnce(
        tokio_util::codec::Framed<tokio::net::UnixStream, fleet_protocol::ServerCodec>,
        fleet_protocol::Codec,
    ),
) -> T {
    use fleet_core::Timestamp;
    use fleet_protocol::{
        Challenge, ClientMessage, Codec, DaemonInfo, Epoch, Nonce, ProtocolRange, ServerCodec,
        ServerMessage, Welcome,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_util::codec::Framed;

    run_with_socket(args, run, async move |stream, token| {
        let mut peer = Framed::new(stream, ServerCodec::pre_auth(Codec::MessagePack));
        let ClientMessage::Hello(hello) = peer.next().await.unwrap().unwrap().unwrap() else {
            panic!("expected hello");
        };
        if args.contains(&"--idempotency-key") {
            assert!(hello.understands("send_turn.replayed_reply"));
        }
        peer.codec_mut().set_codec(hello.codec);
        let nonce = Nonce::random();
        peer.send(ServerMessage::Challenge(Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: None,
            instance_id: None,
            server_proof: None,
            session_server_proof: None,
            remote_server_proof: None,
        }))
        .await
        .unwrap();
        let ClientMessage::Auth(auth) = peer.next().await.unwrap().unwrap().unwrap() else {
            panic!("expected authentication");
        };
        assert!(auth.proof.verify(token, &nonce));
        peer.send(ServerMessage::Welcome(Welcome {
            protocol: ProtocolRange::CURRENT.max,
            epoch: Epoch(1),
            daemon: DaemonInfo {
                pid: std::process::id(),
                version: "fake".into(),
                started_at: Timestamp(0),
                build: None,
            },
            manifest,
        }))
        .await
        .unwrap();
        script(peer, hello.codec).await;
    })
    .await
}

/// The daemon is a fake with this test's own pid, so it never exits.
#[tokio::test]
async fn a_restart_that_runs_out_of_time_names_the_command_that_starts_fleet() {
    let args = ["daemon", "restart", "--timeout", "1"];
    let ok = serde_json::json!({"ok": {"type": "ok"}});
    let output = run_scripted_cli(&args, [(fleet_protocol::RequestBody::Shutdown, ok)]).await;
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("after 1s; it is still stopping"), "{error}");
    assert!(error.contains("Run `fleet --home \"/"), "{error}");
    assert!(error.contains("\" daemon start`: it waits"), "{error}");
}

#[cfg(unix)]
#[tokio::test]
async fn session_new_wait_prints_fast_output_without_replay() {
    session_new_wait_wire(None, false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn session_new_wait_uses_two_steps_with_an_old_daemon() {
    session_new_wait_wire(Some("create_session_with_turn"), false).await;
}

#[tokio::test]
async fn session_new_wait_keeps_result_when_approval_read_disconnects() {
    session_new_wait_wire(None, true).await;
}

#[tokio::test]
async fn session_new_wait_succeeds_when_daemon_has_no_approval_read() {
    session_new_wait_wire(Some("get_session_detail"), false).await;
}

#[tokio::test]
async fn session_send_steer_wait_keeps_an_outcome_it_received() {
    use fleet_protocol::{ClientMessage, Manifest, RequestBody, ServerMessage};
    use futures::{SinkExt as _, StreamExt as _};
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _};
    let id = &fleet_core::SessionId::new().to_string();
    let turn = fleet_core::TurnId::new();
    let args = ["--json", "session", "send", id, "hi", "--steer", "--wait"];
    // The turn ends before the send's reply (only the last read runs), or during the first read.
    for (ended_first, expected_reads) in [(true, 1), (false, 2)] {
        let printed = tokio::sync::Notify::new();
        let run = async |mut command: tokio::process::Command| {
            let mut child = command.spawn().unwrap();
            let mut stdout = tokio::io::BufReader::new(child.stdout.take().unwrap());
            let mut text = String::new();
            stdout.read_line(&mut text).await.unwrap();
            printed.notify_one();
            stdout.read_to_string(&mut text).await.unwrap();
            (child.wait().await.unwrap().code(), text)
        };
        let (code, stdout) = run_with_scripted_daemon(&args, Manifest::current(), run, async |mut peer, _| {
            let end: ServerMessage = serde_json::from_value(json!({"type":"event","data":{"sub":1,"cursor":{"epoch":1,"seq":1},"body":{"type":"session","data":{"event":{
                "session":id,"seq":1,"at":0,"kind":{"type":"turn_ended","turn":turn,"outcome":{"outcome":"completed"}}}}}}})).unwrap();
            let mut reads = 0;
            while let Some(Ok(Ok(ClientMessage::Request(request)))) = peer.next().await {
                let result = match request.body {
                    RequestBody::Subscribe { .. } => json!({"ok":{"type":"subscribed","data":{"sub":1,"cursor":{"epoch":1,"seq":0}}}}),
                    RequestBody::SendTurn { .. } => {
                        if ended_first {
                            peer.send(end.clone()).await.unwrap();
                            printed.notified().await;
                        }
                        json!({"ok":{"type":"turn_started","data":{"turn":turn}}})
                    }
                    RequestBody::GetSessionDetail { .. } => {
                        reads += 1;
                        peer.send(end.clone()).await.unwrap();
                        json!({"err":{"code":"unavailable","message":"test"}})
                    }
                    _ => break,
                };
                peer.send(serde_json::from_value(json!({"type":"response","data":{"id":request.id,"result":result}})).unwrap()).await.unwrap();
            }
            assert_eq!(reads, expected_reads);
        }).await;
        let result: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
        let outcome = &result["outcome"]["outcome"];
        assert_eq!((code, outcome), (Some(1), &json!("completed")));
    }
}

#[cfg(unix)]
async fn session_new_wait_wire(missing: Option<&str>, disconnect: bool) {
    use fleet_core::event::{Delta, EventKind, SessionEvent, TurnOutcome};
    use fleet_core::{ItemId, SessionId, Timestamp, TurnId};
    use fleet_protocol::event::DeltaEntry;
    use fleet_protocol::{
        ClientMessage, CreateSubscriptionReady, Cursor, DeltaBatch, Epoch, EventBody,
        EventEnvelope, Manifest, RequestBody, Response, ResponseBody, ServerMessage,
        SnapshotReason, SubscriptionId,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use serde_json::json;
    use tokio::io::AsyncBufReadExt as _;

    let mut manifest = Manifest::current();
    let legacy = missing == Some("create_session_with_turn");
    let gone = |method: &str| missing.is_some_and(|name| method.starts_with(name));
    manifest.methods.retain(|method| !gone(method));
    let args = [
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        "/tmp",
        "--prompt",
        "hello",
        "--wait",
        "--json",
    ];
    let (seen, streamed) = tokio::sync::oneshot::channel();
    let run = async |mut cmd: tokio::process::Command| {
        let mut child = cmd.spawn().unwrap();
        let mut stdout = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
        let mut seen = Some(seen);
        let mut bytes = Vec::new();
        while let Some(line) = stdout.next_line().await.unwrap() {
            if line.contains("last chunk")
                && let Some(seen) = seen.take()
            {
                seen.send(()).unwrap();
            }
            bytes.extend_from_slice(line.as_bytes());
            bytes.push(b'\n');
        }
        let mut output = child.wait_with_output().await.unwrap();
        output.stdout = bytes;
        output
    };
    let output = run_with_scripted_daemon(&args, manifest, run, async move |mut peer, _| {
        let session = SessionId::new();
        let turn = TurnId::new();
        let row = json!({
            "id": session, "root": session, "depth": 0, "cwd": "/tmp", "harness": {"kind": "fake"},
            "permission_mode": "ask", "title": "Fast session", "state": {"state": "idle"},
            "native": {}, "created_at": Timestamp(0), "last_active_at": Timestamp(0)
        });
        let sub = SubscriptionId(1);
        let cursor = Cursor { epoch: Epoch(1), seq: 0 };
        let Some(Ok(Ok(ClientMessage::Request(first)))) = peer.next().await else {
            panic!("expected the create request");
        };
        let response = if legacy {
            let RequestBody::CreateSession(create) = first.body else {
                panic!("an older daemon must receive a create without the prompt before a subscription");
            };
            assert!(create.initial_prompt.is_none());
            assert_eq!(create.title.as_deref(), Some("hello"));
            let row = serde_json::from_value(row.clone()).unwrap();
            peer.send(ServerMessage::Response(Response::ok(first.id, ResponseBody::Session(row))))
                .await.unwrap();
            let Some(Ok(Ok(ClientMessage::Request(watch)))) = peer.next().await else {
                panic!("expected a subscription before the send");
            };
            let RequestBody::Subscribe { filter, after: None } = watch.body else {
                panic!("expected a live subscription");
            };
            assert_eq!(filter.sessions, [session]);
            peer.send(ServerMessage::Response(Response::ok(watch.id, ResponseBody::Subscribed { sub, cursor })))
                .await.unwrap();
            let Some(Ok(Ok(ClientMessage::Request(send)))) = peer.next().await else {
                panic!("expected one send");
            };
            assert!(matches!(send.body, RequestBody::SendTurn { session: id, input, .. }
                if id == session && input == fleet_core::event::TurnInput::text("hello")));
            Response::ok(send.id, ResponseBody::TurnStarted { turn })
        } else if matches!(first.body, RequestBody::Subscribe { .. }) {
            peer.send(ServerMessage::Response(Response::ok(first.id, ResponseBody::Subscribed { sub, cursor })))
                .await.unwrap();
            let create = loop {
                let Some(Ok(Ok(ClientMessage::Request(request)))) = peer.next().await else {
                    panic!("expected a create with an initial prompt");
                };
                match &request.body {
                    RequestBody::Unsubscribe { .. } => peer.send(ServerMessage::Response(Response::ok(request.id, ResponseBody::Ok))).await.unwrap(),
                    RequestBody::CreateSessionWithTurn(create) if create.initial_prompt.is_some() => break request,
                    _ => panic!("expected a create with an initial prompt"),
                }
            };
            let receipt = serde_json::from_value(json!({"session": row, "initial_turn": {"Ok": turn}})).unwrap();
            peer.send(ServerMessage::Response(Response::ok(create.id, ResponseBody::SessionCreated(receipt))))
                .await.unwrap();
            while let Some(Ok(Ok(ClientMessage::Request(request)))) = peer.next().await {
                match request.body {
                    RequestBody::Unsubscribe { .. } => peer.send(ServerMessage::Response(Response::ok(request.id, ResponseBody::Ok))).await.unwrap(),
                    RequestBody::Subscribe { after: Some(_), .. } => {
                        let sub = SubscriptionId(2);
                        peer.send(ServerMessage::Response(Response::ok(request.id, ResponseBody::Subscribed { sub, cursor }))).await.unwrap();
                        peer.send(ServerMessage::Event(EventEnvelope { sub, cursor, body: EventBody::SnapshotRequired { reason: SnapshotReason::CursorExpired } })).await.unwrap();
                    }
                    _ => panic!("unexpected request after cursor expiry"),
                }
            }
            return;
        } else {
            assert!(matches!(first.body, RequestBody::CreateSessionWithTurnAndSubscribe(create)
                if create.initial_prompt == Some(fleet_core::event::TurnInput::text("hello"))));
            peer.feed(ServerMessage::CreateSubscriptionReady(CreateSubscriptionReady {
                request: first.id, session, sub, cursor,
            })).await.unwrap();
            let response = json!({"id": first.id, "result": {"ok": {
                "type": "session_created_and_subscribed", "data": {
                    "receipt": {"session": row, "initial_turn": {"Ok": turn}}, "sub": sub, "cursor": cursor,
                }
            }}});
            serde_json::from_value(response).unwrap()
        };
        let item = ItemId::new();
        for text in ["first chunk ", "last chunk"] {
            peer.feed(ServerMessage::Deltas(DeltaBatch {
                sub, after: cursor, items: vec![DeltaEntry { session, project: None, item, delta: Delta::Text { text: text.into() } }],
            })).await.unwrap();
        }
        peer.send(ServerMessage::Event(EventEnvelope {
            sub, cursor: Cursor { seq: 1, ..cursor },
            body: EventBody::Session { project: None, event: SessionEvent {
                session, seq: 1, at: Timestamp(0), kind: EventKind::TurnEnded { turn, outcome: TurnOutcome::Completed, usage: None },
            } },
        })).await.unwrap();
        streamed.await.unwrap();
        peer.send(ServerMessage::Response(response)).await.unwrap();
        while let Some(Ok(Ok(ClientMessage::Request(request)))) = peer.next().await {
            let response = match request.body {
                RequestBody::GetSessionDetail { id } if id == session => {
                    if disconnect {
                        break;
                    }
                    let detail = serde_json::from_value(json!({"session": row})).unwrap();
                    Response::ok(request.id, ResponseBody::SessionDetail(Box::new(detail)))
                }
                RequestBody::Unsubscribe { .. } => break,
                _ => panic!("unexpected request after the fast turn"),
            };
            peer.send(ServerMessage::Response(response)).await.unwrap();
        }
    }).await;
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(i32::from(disconnect)),
        "{stdout}\n{stderr}"
    );
    assert!(
        stdout.contains("first chunk ") && stdout.contains("last chunk"),
        "{stdout}"
    );
    let result: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(result["type"], "result", "{stdout}");
    assert_eq!(result["outcome"]["outcome"], "completed");
    assert_eq!(
        result.get("pending_approvals"),
        (disconnect || missing == Some("get_session_detail")).then_some(&Value::Null)
    );
    if disconnect {
        assert!(stderr.contains("Cannot read pending approvals"), "{stderr}");
    }
}

#[test]
fn session_in_a_worktree_by_slug() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    fleet.ok(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    fleet.ok(&["wt", "new", "demo", "--slug", "w1"]);
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        "demo/w1",
        "--prompt",
        "hello",
    ]);
    assert!(session["worktree_id"].as_str().unwrap().starts_with("wt_"));
    let by_wt = fleet.json(&["session", "list", "--worktree", "demo/w1"]);
    assert_eq!(by_wt.as_array().unwrap().len(), 1);
    let by_project = fleet.json(&["session", "list", "--project", "demo"]);
    assert_eq!(by_project.as_array().unwrap().len(), 1);

    let other = tempfile::tempdir().unwrap();
    let cwd = other.path().to_str().unwrap();
    fleet.ok(&["session", "new", "--harness", "fake", "--cwd", cwd]);
    let second = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        "demo/w1",
    ]);
    let mut args = vec!["session", "list", "--worktree", "demo/w1"];
    let all = fleet.json(&args);
    assert_eq!(all.as_array().unwrap().len(), 2);
    assert!(!fleet.ok(&args).contains("--cursor"));
    args.extend(["--limit", "1"]);
    let first = fleet.json(&args);
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    let cursor = first["next"].as_str().unwrap();
    let more = format!("More sessions: run the same command with --cursor {cursor}");
    assert_eq!(fleet.ok(&args).lines().last(), Some(more.as_str()));
    args.extend(["--cursor", cursor]);
    let last = fleet.json(&args);
    assert_eq!(last["items"].as_array().unwrap().len(), 1);
    assert!(last.get("next").is_none());
    let ids = [&first["items"][0]["id"], &last["items"][0]["id"]];
    assert!(ids.contains(&&session["id"]));
    assert!(ids.contains(&&second["id"]));
    let tail = fleet.ok(&args);
    assert!(tail.contains(last["items"][0]["id"].as_str().unwrap()));
    assert!(!tail.contains("--cursor"));
    args.pop();
    args.push("bad");
    assert!(fleet.fail(&args).contains("invalid pagination cursor"));
}

#[test]
fn approvals_are_displayed_and_answered_from_another_command() {
    let fleet = Fleet::new();
    // Start the daemon first, so the wait below covers the approval and not a
    // cold daemon start on a loaded host.
    fleet.ok(&["daemon", "start"]);
    let cwd = tempfile::tempdir().unwrap();
    let out_file = fleet.home.path().join("wait.out");
    let err_file = fleet.home.path().join("wait.err");
    let mut waiter = fleet
        .cmd(&[
            "session",
            "new",
            "--harness",
            "fake",
            "--agent",
            "fake:tools=1,approval=1",
            "--cwd",
            cwd.path().to_str().unwrap(),
            "--prompt",
            "go",
            "--wait",
        ])
        .stdout(std::fs::File::create(&out_file).unwrap())
        .stderr(std::fs::File::create(&err_file).unwrap())
        .spawn()
        .map(ChildGuard)
        .unwrap();

    // The waiter prints how to answer; run exactly that command.
    let deadline = Instant::now() + Duration::from_secs(120);
    let command = loop {
        let text = std::fs::read_to_string(&err_file).unwrap_or_default();
        if let Some(line) = text.lines().find(|l| l.contains("fleet session approve")) {
            break line.trim().to_owned();
        }
        assert!(Instant::now() < deadline, "no approval notice:\n{text}");
        std::thread::sleep(Duration::from_millis(50));
    };
    let words: Vec<&str> = command
        .split_whitespace()
        .skip_while(|w| *w != "fleet")
        .skip(1)
        .collect();
    assert_eq!(words[..2], ["session", "approve"], "{command}");
    let notice = std::fs::read_to_string(&err_file).unwrap();
    assert!(notice.contains("\n  | echo step"), "{notice}");
    let shown = fleet.json(&["session", "show", words[2]]);
    assert_eq!(shown["pending_approvals"][0]["id"], words[3], "{shown}");
    let text = fleet.ok(&["session", "show", words[2]]);
    assert!(text.contains(words[3]), "{text}");
    assert!(text.contains("\n  | echo step"), "{text}");
    fleet.ok(&words);

    let status = waiter.wait().unwrap();
    let stdout = std::fs::read_to_string(&out_file).unwrap();
    assert!(
        status.success(),
        "{}",
        std::fs::read_to_string(&err_file).unwrap()
    );
    assert_eq!(stdout, "echo: go\n");
}

#[test]
fn denying_is_the_same_flow_with_the_other_verb() {
    let fleet = Fleet::new();
    // As above: the wait covers the approval, not a cold daemon start.
    fleet.ok(&["daemon", "start"]);
    let cwd = tempfile::tempdir().unwrap();
    let err_file = fleet.home.path().join("wait.err");
    let mut waiter = fleet
        .cmd(&[
            "session",
            "new",
            "--harness",
            "fake",
            "--agent",
            "fake:tools=1,approval=1",
            "--cwd",
            cwd.path().to_str().unwrap(),
            "--prompt",
            "go",
            "--wait",
        ])
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&err_file).unwrap())
        .spawn()
        .map(ChildGuard)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    let command = loop {
        let text = std::fs::read_to_string(&err_file).unwrap_or_default();
        if let Some(line) = text.lines().find(|l| l.contains("fleet session deny")) {
            break line.trim().to_owned();
        }
        assert!(Instant::now() < deadline, "no approval notice:\n{text}");
        std::thread::sleep(Duration::from_millis(50));
    };
    let words: Vec<&str> = command
        .split_whitespace()
        .skip_while(|w| *w != "fleet")
        .skip(1)
        .collect();
    fleet.ok(&words);
    // The turn still completes (the tool was denied, the reply follows).
    assert!(waiter.wait().unwrap().success());

    // Approving with a deny option is refused with a pointer to `deny`.
    let session = fleet.json(&["session", "list"]);
    let id = session[0]["id"].as_str().unwrap().to_owned();
    let out = fleet.output(&[
        "session",
        "approve",
        &id,
        "req_00000000000000000000000000",
        "deny",
    ]);
    assert!(!out.status.success());
}

#[test]
fn watch_json_streams_events_as_lines() {
    let fleet = Fleet::new();
    fleet.ok(&["daemon", "start"]);
    let mut watcher = fleet
        .cmd(&["watch", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map(ChildGuard)
        .unwrap();
    // Give the watcher time to subscribe, then cause events.
    std::thread::sleep(Duration::from_millis(800));
    let repo = temp_repo();
    fleet.ok(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "w",
    ]);

    let stdout = watcher.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead as _;
        for line in std::io::BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            let _ = tx.send(line);
        }
    });
    let line = rx
        .recv_timeout(Duration::from_secs(20))
        .expect("an event line");
    let value: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(value["item"], "event");
    assert_eq!(value["data"]["body"]["type"], "project_upserted");
    watcher.kill().unwrap();
    let _ = watcher.wait();
}

/// What another command changes in a catalog (the plugin catalog, the
/// endpoint profiles, Claude's setting sources, a project's defaults) reaches
/// `fleet watch` as a `catalog_changed` invalidation, in JSON and as a line
/// that says how to read the list again.
#[test]
fn watch_shows_catalog_changes_made_by_other_commands() {
    let fleet = Fleet::new();
    fleet.ok(&["daemon", "start"]);
    let repo = temp_repo();
    let project = fleet.json(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "cat",
    ]);
    let project_id = project["id"].as_str().unwrap().to_owned();
    let watch = |args: &[&str]| {
        let mut child = fleet
            .cmd(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map(ChildGuard)
            .unwrap();
        let lines = spawn_lines(&mut child);
        (child, lines)
    };
    let (mut json_watch, json_lines) = watch(&["watch", "--json"]);
    let (mut text_watch, text_lines) = watch(&["watch"]);
    // Give the watchers time to subscribe, then change every catalog.
    std::thread::sleep(Duration::from_millis(800));
    fleet.ok(&["plugin", "add", &plugin_fixture("plugins", "ud-perf")]);
    fleet.ok(&[
        "endpoint",
        "add",
        "cat-proxy",
        "--api",
        "anthropic",
        "--url",
        "http://127.0.0.1:1",
    ]);
    fleet.ok(&["endpoint", "rm", "cat-proxy"]);
    fleet.ok(&["harnesses", "set", "claude", "--setting-sources", "user"]);
    fleet.ok(&["project", "plugins", "cat", "--enable", "ud-perf"]);

    // The daemon coalesces changes in quick succession (the endpoint added
    // and removed may be one event), so this waits for every kind, once.
    let want: std::collections::BTreeSet<(String, Option<String>)> = [
        ("plugins", None),
        ("endpoints", None),
        ("harnesses", None),
        ("claude_setting_sources", None),
        ("project_plugins", Some(project_id.clone())),
    ]
    .into_iter()
    .map(|(kind, project)| (kind.to_owned(), project))
    .collect();
    let mut seen = std::collections::BTreeSet::new();
    while !want.is_subset(&seen) {
        let line = json_lines
            .recv_timeout(Duration::from_secs(60))
            .unwrap_or_else(|err| panic!("JSON watch: {err}; catalogs read: {seen:?}"));
        let value: Value = serde_json::from_str(&line).unwrap();
        let body = &value["data"]["body"];
        if body["type"] != "catalog_changed" {
            continue;
        }
        seen.insert((
            body["data"]["kind"].as_str().unwrap().to_owned(),
            body["data"]["project"].as_str().map(str::to_owned),
        ));
    }
    assert_eq!(seen, want, "nothing but the changed catalogs");

    let expected_lines = [
        "catalog changed: plugins (read it again: fleet plugin list)".to_owned(),
        "catalog changed: endpoints (read it again: fleet endpoint list)".to_owned(),
        "catalog changed: harnesses (read it again: fleet harnesses)".to_owned(),
        "catalog changed: claude_setting_sources (read it again: fleet harnesses show claude)"
            .to_owned(),
        format!(
            "catalog changed: project_plugins of {project_id} \
             (read it again: fleet project plugins {project_id})"
        ),
    ];
    let mut text: Vec<String> = Vec::new();
    while !expected_lines
        .iter()
        .all(|line| text.iter().any(|l| l.contains(line.as_str())))
    {
        let line = text_lines
            .recv_timeout(Duration::from_secs(60))
            .unwrap_or_else(|err| panic!("human watch: {err}; lines read: {text:?}"));
        text.push(line);
    }
    let text = text.join("\n");
    for expected in &expected_lines {
        assert!(
            text.contains(expected.as_str()),
            "{expected:?} missing from:\n{text}"
        );
    }
    for child in [&mut json_watch, &mut text_watch] {
        child.kill().unwrap();
        let _ = child.wait();
    }
}

#[test]
fn tabs_list_rename_move_close_and_reopen() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    fleet.ok(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    fleet.ok(&["wt", "new", "demo", "--slug", "w1"]);

    // Several agents in one worktree, each with its own title.
    let mut ids = Vec::new();
    for title in ["alpha", "beta", "gamma"] {
        std::thread::sleep(Duration::from_millis(5));
        let session = fleet.json(&[
            "session",
            "new",
            "--harness",
            "fake",
            "--worktree",
            "demo/w1",
            "--title",
            title,
        ]);
        ids.push(session["id"].as_str().unwrap().to_owned());
    }
    let titles = |tabs: &Value| -> Vec<String> {
        tabs.as_array()
            .unwrap()
            .iter()
            .map(|t| t["title"].as_str().unwrap().to_owned())
            .collect()
    };
    let tabs = fleet.json(&["tabs", "demo/w1"]);
    assert_eq!(titles(&tabs), ["alpha", "beta", "gamma"]);
    assert_eq!(tabs[0]["position"], 1);
    let table = fleet.ok(&["tabs", "demo/w1"]);
    assert!(
        table.contains("alpha") && table.contains("fake") && table.contains("idle"),
        "{table}"
    );

    // Move the last tab to the front; positions are 1-based.
    fleet.ok(&["tabs", "move", "demo/w1", &ids[2], "1"]);
    assert_eq!(
        titles(&fleet.json(&["tabs", "demo/w1"])),
        ["gamma", "alpha", "beta"]
    );

    fleet.ok(&["session", "rename", &ids[0], "renamed"]);
    assert_eq!(
        titles(&fleet.json(&["tabs", "demo/w1"])),
        ["gamma", "renamed", "beta"]
    );

    // Close: hidden from the tab list, stopped, history kept.
    fleet.ok(&["session", "close", &ids[1]]);
    assert_eq!(
        titles(&fleet.json(&["tabs", "demo/w1"])),
        ["gamma", "renamed"]
    );
    let closed = fleet.json(&["tabs", "demo/w1", "--closed"]);
    assert_eq!(titles(&closed), ["gamma", "renamed", "beta"]);
    assert_eq!(closed[2]["state"]["state"], "stopped");
    assert_eq!(closed[2]["hidden"], true);
    let listed = fleet.json(&["session", "list"]);
    assert_eq!(listed.as_array().unwrap().len(), 2);
    assert_eq!(
        fleet
            .json(&["session", "list", "--hidden"])
            .as_array()
            .unwrap()
            .len(),
        3
    );

    fleet.ok(&["session", "reopen", &ids[1]]);
    assert_eq!(
        titles(&fleet.json(&["tabs", "demo/w1"])),
        ["gamma", "renamed", "beta"]
    );
    assert_eq!(
        fleet.json(&["session", "show", &ids[1]])["state"]["state"],
        "stopped",
        "reopening does not restart the agent"
    );
}

#[test]
fn stop_and_interrupt_accept_a_tree_flag_and_transcript_shows_the_tail() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap().to_owned();
    for text in ["one", "two", "three"] {
        fleet.ok(&["session", "send", &id, text, "--wait"]);
    }
    // The default view is the newest items; --all is everything, in order.
    let all = fleet.json(&["session", "transcript", &id, "--all"]);
    assert_eq!(
        all.as_array()
            .unwrap()
            .iter()
            .filter(|i| i["body"]["type"] == "message")
            .count(),
        6
    );
    assert_eq!(all[0]["body"]["type"], "session_created");
    let text = fleet.ok(&["session", "transcript", &id]);
    let first = text.find("user: one").expect("user: one");
    let last = text.find("assistant: echo: three").expect("last reply");
    assert!(first < last, "{text}");

    // Nothing is running: a tree interrupt is a conflict, like a plain one.
    assert!(
        !fleet
            .output(&["session", "interrupt", &id, "--tree"])
            .status
            .success()
    );
    fleet.ok(&["session", "stop", &id, "--tree"]);
    assert_eq!(
        fleet.json(&["session", "show", &id])["state"]["state"],
        "stopped"
    );
}

#[test]
fn attach_shows_the_tail_then_follows_new_turns() {
    use std::io::{BufRead as _, BufReader};
    use std::sync::mpsc;

    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap().to_owned();
    fleet.ok(&["session", "send", &id, "before", "--wait"]);

    let mut child = fleet
        .cmd(&["session", "attach", &id, "--tail", "10"])
        .stdout(Stdio::piped())
        .spawn()
        .map(ChildGuard)
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let wait_for = |needle: &str| {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(left) {
                Ok(line) => {
                    let found = line.contains(needle);
                    seen.push(line);
                    if found {
                        return seen;
                    }
                }
                Err(e) => panic!("never saw `{needle}` ({e}); got {seen:?}"),
            }
        }
    };
    // The snapshot first...
    wait_for("assistant: echo: before");
    // ...then a turn started from elsewhere shows up live.
    fleet.ok(&["session", "send", &id, "after"]);
    let seen = wait_for("echo: after");
    assert!(
        !seen.iter().any(|l| l.contains("echo: before")),
        "the snapshot is not repeated: {seen:?}"
    );
    child.kill().unwrap();
    let _ = child.wait();
}

#[test]
fn attach_until_settled_exits_after_park() {
    check_attach_settlement("park", "parked", false);
}

#[test]
fn attach_until_settled_exits_when_already_parked() {
    check_attach_settlement("park", "parked", true);
}

#[test]
fn attach_until_settled_exits_after_stop() {
    check_attach_settlement("stop", "stopped", false);
}

#[test]
fn attach_until_settled_cancel_exits_nonzero() {
    check_attach_settlement("cancel", "", false);
}

fn check_attach_settlement(action: &str, state: &str, already_settled: bool) {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    if already_settled {
        fleet.ok(&["session", action, id]);
    }
    let mut child = fleet
        .cmd(&[
            "session",
            "attach",
            id,
            "--json",
            "--tail",
            "1",
            "--until-settled",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .map(ChildGuard)
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let bound = Duration::from_secs(10);
    let first: Value = serde_json::from_str(&rx.recv_timeout(bound).unwrap()).unwrap();
    assert_eq!(first["id"], id);
    if already_settled {
        assert_eq!(first["state"]["state"], state);
    } else if action == "cancel" {
        // A live event proves attach has started polling its signal handler.
        fleet.ok(&["session", "send", id, "ready", "--wait"]);
        while !rx.recv_timeout(bound).unwrap().contains("turn_ended") {}
        let pid = rustix::process::Pid::from_raw(i32::try_from(child.id()).unwrap()).unwrap();
        rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
    } else {
        fleet.ok(&["session", action, id]);
    }
    let deadline = Instant::now() + bound;
    let mut last = first;
    loop {
        match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) => last = serde_json::from_str(&line).unwrap(),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(err) => panic!("attach did not exit after {state}: {err}"),
        }
    }
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(i32::from(action == "cancel")));
            break;
        }
        assert!(Instant::now() < deadline, "attach process did not exit");
        thread::sleep(Duration::from_millis(10));
    }
    if !already_settled && action != "cancel" {
        assert_eq!(last["data"]["body"]["type"], "session_upserted");
        assert_eq!(last["data"]["body"]["data"]["id"], id);
        assert_eq!(last["data"]["body"]["data"]["state"]["state"], state);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn attach_ctrl_c_during_a_request_exits_without_an_answer() {
    use fleet_core::{RequestId, SessionId, TurnId};
    use fleet_protocol::{ClientMessage, Manifest, ServerCodec, ServerMessage};
    use futures::{SinkExt as _, StreamExt as _};
    use rustix::process::{Pid, Signal, kill_process};
    use serde_json::{from_value, json};
    use tokio_util::codec::Framed;

    for (flag, code) in [("--tail=1", 0), ("--until-settled", 1)] {
        let (session, asks) = (SessionId::new(), [RequestId::new(), RequestId::new()]);
        let args = ["session", "attach", &session.to_string(), flag];
        let (reading, second_read) = tokio::sync::oneshot::channel();
        let run = async |mut command: tokio::process::Command| {
            let child = command.spawn().unwrap();
            let pid = Pid::from_raw(i32::try_from(child.id().unwrap()).unwrap());
            second_read.await.unwrap();
            kill_process(pid.unwrap(), Signal::INT).unwrap();
            child.wait_with_output().await.unwrap()
        };
        let row = json!({"id": session, "root": session, "depth": 0, "cwd": "/tmp", "title": "Asks",
            "harness": {"kind": "fake"}, "permission_mode": "ask", "state": {"state": "idle"},
            "native": {}, "created_at": 0, "last_active_at": 0});
        let ok = json!({"type": "session", "data": row});
        let opened = json!({"type": "session_opened", "data": {"session": row, "items": [],
            "sub": 1, "cursor": {"epoch": 1, "seq": 0}}});
        let events = asks.map(|id| {
            json!({"type": "event", "data": {"sub": 1, "cursor": {"epoch": 1, "seq": 1}, "body": {
            "type": "session", "data": {"event": {"session": session, "seq": 1, "at": 0, "kind": {
            "type": "approval_requested", "request": {"id": id, "turn": TurnId::new(),
            "subject": {"kind": "question", "prompt": "Go on?"}, "options": []}}}}}}})
        });
        let mut replies = vec![(ok, vec![]), (opened, events.to_vec())];
        let script = async move |mut peer: Framed<tokio::net::UnixStream, ServerCodec>, _| {
            let (mut reading, mut seen) = (Some(reading), Vec::new());
            while let Some(Ok(Ok(ClientMessage::Request(request)))) = peer.next().await {
                seen.push(request.body.method());
                if let Some((ok, events)) = replies.pop() {
                    let reply = json!({"id": request.id, "result": {"ok": ok}});
                    let reply = json!({"type": "response", "data": reply});
                    for frame in std::iter::once(reply).chain(events) {
                        let frame = from_value::<ServerMessage>(frame).unwrap();
                        peer.send(frame).await.unwrap();
                    }
                } else if let Some(reading) = reading.take() {
                    reading.send(()).unwrap(); // Attach listens since the first read of the row.
                }
            }
            seen.retain(|method| *method != "unsubscribe");
            assert_eq!(seen, ["open_session", "get_session", "get_session"]);
        };
        let output = run_with_scripted_daemon(&args, Manifest::current(), run, script).await;
        let text = String::from_utf8(output.stderr).unwrap();
        let shown = asks.map(|id| text.contains(&id.to_string()));
        let ended = (output.status.code(), text.contains("wait canceled"), shown);
        assert_eq!(ended, (Some(code), code == 1, [true, false]), "{text}");
    }
}

#[test]
fn delegates_and_tree_show_what_an_agent_delegated() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let root = session["id"].as_str().unwrap().to_owned();
    // The agent delegates to "mid", which delegates to "leaf" (the fake
    // harness calls the fleet tools named on `!tool` lines).
    let leaf = serde_json::json!({"prompt": "leaf work", "description": "leaf"});
    let mid = serde_json::json!({
        "prompt": format!("!tool fleet_delegate {leaf}"),
        "description": "mid",
    });
    fleet.ok(&[
        "session",
        "send",
        &root,
        &format!("!tool fleet_delegate {mid}"),
        "--wait",
    ]);

    // Both delegations settle (the notices bubble up one level at a time).
    let start = Instant::now();
    let (mid_id, leaf_id) = loop {
        let direct = fleet.json(&["session", "delegates", &root]);
        if let Some(m) = direct
            .as_array()
            .and_then(|a| a.first())
            .filter(|m| m["status"] == "completed" && m["notified"] == true)
        {
            let mid_id = m["child"].as_str().unwrap().to_owned();
            let below = fleet.json(&["session", "delegates", &mid_id]);
            if let Some(l) = below
                .as_array()
                .and_then(|a| a.first())
                .filter(|l| l["status"] == "completed" && l["notified"] == true)
            {
                break (mid_id, l["child"].as_str().unwrap().to_owned());
            }
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "delegations did not settle"
        );
    };

    let direct = fleet.json(&["session", "delegates", &root]);
    assert_eq!(direct[0]["description"], "mid");
    assert_eq!(direct[0]["depth"], 1);
    assert_eq!(direct[0]["generation"], 1);
    assert!(direct[0]["results"][0]["excerpt"].as_str().is_some());
    let table = fleet.ok(&["session", "delegates", &root]);
    assert!(table.starts_with("ID"), "{table}");
    assert!(
        table.contains(&mid_id) && table.contains("completed") && table.contains("mid"),
        "{table}"
    );
    assert!(!table.contains(&leaf_id), "direct delegates only: {table}");

    // The tree shows both levels, nested.
    let tree = fleet.ok(&["session", "tree", &root]);
    assert!(tree.lines().next().unwrap().starts_with(&root), "{tree}");
    let mid_line = tree
        .lines()
        .position(|l| l.contains(&mid_id))
        .expect("mid in tree");
    let leaf_line = tree
        .lines()
        .position(|l| l.contains(&leaf_id))
        .expect("leaf in tree");
    assert!(mid_line < leaf_line, "{tree}");
    assert!(
        tree.lines().nth(leaf_line).unwrap().starts_with("   └─"),
        "{tree}"
    );
    assert_eq!(tree, fleet.ok(&["session", "delegates", &root, "--tree"]));
    let nested = fleet.json(&["session", "tree", &root]);
    assert_eq!(nested[0]["child"], mid_id.as_str());
    assert_eq!(nested[0]["truncated"], false);
    assert_eq!(nested[0]["count"], 2);
    assert_eq!(nested[0]["limit"], 2_000);
    assert_eq!(nested[0]["children"][0]["child"], leaf_id.as_str());
    assert_eq!(nested[0]["children"][0]["children"], serde_json::json!([]));
    assert!(nested[0]["children"][0].get("truncated").is_none());

    // A session that never delegated.
    let lonely = fleet.ok(&["session", "delegates", &leaf_id]);
    assert!(lonely.contains("no delegates"), "{lonely}");
    assert_eq!(
        fleet.json(&["session", "tree", &leaf_id]),
        serde_json::json!([])
    );
}

#[tokio::test]
async fn session_tree_json_distinguishes_exact_limit_from_truncation() {
    use fleet_core::SessionId;
    use fleet_protocol::{MAX_PAGE, PageRequest, RequestBody, SessionFilter};
    use serde_json::json;

    let root = SessionId::new();
    for (total, truncated) in [(2_000, false), (2_001, true)] {
        let mut page = PageRequest::first(MAX_PAGE);
        let mut replies = vec![(
            RequestBody::ListSessions {
                filter: SessionFilter {
                    root: Some(root),
                    include_hidden: true,
                    ..SessionFilter::default()
                },
                page: page.clone(),
            },
            json!({"ok": {"type": "sessions", "data": {"items": []}}}),
        )];
        for start in (0..total).step_by(MAX_PAGE as usize) {
            let end = (start + MAX_PAGE).min(total);
            let items: Vec<_> = (start..end)
                .map(|_| {
                    json!({
                        "child": SessionId::new(), "parent": root, "root": root, "depth": 1,
                        "generation": 1, "status": "queued", "description": "waiting",
                        "created_at": 0, "updated_at": 0,
                    })
                })
                .collect();
            let next = (end < total).then(|| end.to_string());
            replies.push((
                RequestBody::ListDelegations { parent: root, page },
                json!({"ok": {"type": "delegations", "data": {"items": items, "next": next}}}),
            ));
            page = PageRequest {
                limit: MAX_PAGE,
                after: next,
            };
        }
        let output =
            run_scripted_cli(&["session", "tree", &root.to_string(), "--json"], replies).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let tree: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(tree.len(), 2_000);
        for node in tree {
            assert_eq!(node["truncated"], truncated);
            assert_eq!(node["count"], 2_000);
            assert_eq!(node["limit"], 2_000);
            assert_eq!(node["status"], "queued");
            assert_eq!(node["children"], json!([]));
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn delegates_delivery_preserves_exact_generation_across_pages() {
    use fleet_core::SessionId;
    use fleet_protocol::{MAX_PAGE, PageRequest, RequestBody};
    use serde_json::json;

    let parent = SessionId::new();
    let child = SessionId::new();
    let parent_arg = parent.to_string();
    let outcome = |generation, state| json!({"parent": parent, "child": child, "generation": generation, "outcome": state});
    let output = run_scripted_cli(&["session", "delegates", &parent_arg, "--delivery"], vec![
        (RequestBody::ListDelegationDelivery { parent, page: PageRequest::first(MAX_PAGE) }, json!({"ok": {"type": "delegation_delivery", "data": {"items": [outcome(1, "delivery_unknown")], "next": "next-page"}}})),
        (RequestBody::ListDelegationDelivery { parent, page: PageRequest { limit: MAX_PAGE, after: Some("next-page".into()) } }, json!({"ok": {"type": "delegation_delivery", "data": {"items": [outcome(2, "delivery_unresolved")]}}})),
    ]).await;
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    for (generation, label) in [
        ("1", "delivery unknown"),
        ("2", "delivery unresolved; not retried"),
    ] {
        assert!(
            stdout.lines().any(|line| {
                line.contains(label)
                    && line
                        .split_whitespace()
                        .take(2)
                        .eq([child.to_string().as_str(), generation])
            }),
            "{stdout}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn delegates_show_the_receivers_notice_overdue_diagnostic() {
    use fleet_core::SessionId;
    use fleet_protocol::{MAX_PAGE, PageRequest, RequestBody, SessionFilter};
    use serde_json::json;

    let parent = SessionId::new();
    let receiver = SessionId::new();
    let message = "OVERDUE: A completion report is overdue. Read the child's result with fleet_delegate_output.";
    let page = PageRequest::first(MAX_PAGE);
    for (as_json, overdue) in [(true, true), (false, true), (true, false)] {
        let mut row = json!({
            "child": receiver, "parent": parent, "root": parent, "depth": 1, "generation": 1,
            "status": "running", "description": "receiver", "created_at": 0, "updated_at": 0,
            "phase": "idle", "notified": true,
        });
        if overdue {
            row["notice_overdue"] = json!(message);
        }
        let parent_arg = parent.to_string();
        let mut args = vec!["session", "delegates", &parent_arg];
        if as_json {
            args.push("--json");
        }
        let output = run_scripted_cli(
            &args,
            vec![
                (
                    RequestBody::ListDelegations {
                        parent,
                        page: page.clone(),
                    },
                    json!({"ok": {"type": "delegations", "data": {"items": [row]}}}),
                ),
                (
                    RequestBody::ListSessions {
                        filter: SessionFilter {
                            parent: Some(parent),
                            include_hidden: true,
                            ..SessionFilter::default()
                        },
                        page: page.clone(),
                    },
                    json!({"ok": {"type": "sessions", "data": {"items": []}}}),
                ),
            ],
        )
        .await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        if as_json {
            assert_eq!(
                serde_json::from_str::<Value>(&stdout).unwrap(),
                json!([row])
            );
        } else {
            assert!(
                stdout.contains(&receiver.to_string()) && stdout.contains(message),
                "{stdout}"
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delegates_reads_the_overdue_diagnostic_from_the_daemon() {
    use fleet_core::Timestamp;
    use fleet_daemon::bus::Delivery;
    use fleet_daemon::config::Limits;
    use fleet_daemon::server::{Server, ServerOptions};
    use fleet_daemon::test_support::ManualClock;
    use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
    use fleet_harness::fake::{FakeConfig, FakeDriver};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use serde_json::json;

    let home = tempfile::Builder::new()
        .prefix("fl.")
        .tempdir_in("/tmp")
        .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let clock = ManualClock::new(Timestamp::now());
    let quiet = Duration::from_hours(1);
    let config = DaemonConfig {
        limits: Limits {
            notice_quiet: quiet,
            notice_cap: quiet * 2,
            ..Limits::default()
        }
        .into(),
        ..DaemonConfig::default()
    };
    let kernel = Kernel::open_with_clock(
        Paths::new(home.path()),
        config,
        DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig {
            plan: true,
            ..FakeConfig::default()
        }))),
        fleet_proc::Supervisor::new(),
        clock.clone(),
    )
    .await
    .unwrap();
    let server = Server::bind(kernel.clone(), ServerOptions::default())
        .await
        .unwrap();
    let stop = server.stop_token();
    let _stop_on_drop = stop.clone().drop_guard();
    let daemon = tokio::spawn(server.run());
    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();

    let fleet = async |args: &[&str]| {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_fleet"))
            .args(args)
            .env("FLEET_HOME", home.path())
            .env("FLEETD_BIN", home.path().join("do-not-spawn"))
            .env_remove("FLEET_NO_START")
            .env("TOKIO_WORKER_THREADS", "2")
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let root: Value = serde_json::from_str(
        &fleet(&[
            "session",
            "new",
            "--harness",
            "fake",
            "--mode",
            "plan",
            "--cwd",
            cwd.path().to_str().unwrap(),
            "--json",
        ])
        .await,
    )
    .unwrap();
    let root = root["id"].as_str().unwrap();
    let leaf = json!({"prompt": "leaf work", "description": "leaf"});
    let mid = json!({"prompt": format!("!tool fleet_delegate {leaf}"), "description": "mid"});
    fleet(&[
        "session",
        "send",
        root,
        &format!("!tool fleet_delegate {mid}"),
        "--wait",
    ])
    .await;
    let leaf = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(Delivery::Event(event)) = events.next().await
                && let EventBody::DelegationUpserted(rec) = &*event.body
                && rec.depth == 2
                && rec.status.is_terminal()
            {
                break rec.child;
            }
        }
    })
    .await
    .unwrap();

    let list = ["session", "delegates", root, "--json"];
    let before: Value = serde_json::from_str(&fleet(&list).await).unwrap();
    assert_eq!(before[0]["description"], "mid");
    assert!(before[0].get("notice_overdue").is_none());
    clock.advance(quiet + Duration::from_mins(5));
    let after: Value = serde_json::from_str(&fleet(&list).await).unwrap();
    let diagnostic = after[0]["notice_overdue"]
        .as_str()
        .expect("receiver diagnostic");
    assert!(diagnostic.contains("OVERDUE") && diagnostic.contains("fleet_delegate_output"));
    assert_eq!(after[0]["child"], before[0]["child"]);
    let receiver = after[0]["child"].as_str().unwrap();
    let reports: Value =
        serde_json::from_str(&fleet(&["session", "delegates", receiver, "--json"]).await).unwrap();
    assert_eq!(reports[0]["child"], leaf.to_string());
    assert_eq!(reports[0]["notified"], false);
    assert!(reports[0].get("notice_overdue").is_none());
    assert!(
        fleet(&["session", "delegates", root])
            .await
            .contains(diagnostic)
    );
    stop.cancel();
    daemon.await.unwrap().unwrap();
}

// ---- harnesses and MCP ---------------------------------------------------------

#[test]
fn endpoint_profiles_round_trip_through_the_cli() {
    let fleet = Fleet::new();
    fleet.ok(&[
        "endpoint",
        "add",
        "cpa-test",
        "--api",
        "anthropic",
        "--url",
        "http://127.0.0.1:1",
        "--auth",
        "bearer",
        "--secret",
        "env:CPA_TEST_KEY",
    ]);
    let listed = fleet.json(&["endpoint", "list"]);
    let profile = &listed[0]["profile"];
    assert_eq!(profile["name"], "cpa-test");
    assert_eq!(profile["via"], "gateway");
    // The reference is shown, never a value.
    assert_eq!(profile["auth"]["secret"], "env:CPA_TEST_KEY");
    // Same name = update, not a second profile.
    fleet.ok(&[
        "endpoint",
        "add",
        "cpa-test",
        "--api",
        "anthropic",
        "--url",
        "http://127.0.0.1:2",
    ]);
    let listed = fleet.json(&["endpoint", "list"]);
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["profile"]["base_url"], "http://127.0.0.1:2");
    // Nothing listens there: the test reports a failure and exits non-zero.
    let out = fleet.output(&["endpoint", "test", "cpa-test"]);
    assert!(!out.status.success());
    // The failure names where it tried to connect and says what to do next.
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("could not connect to 127.0.0.1:2"),
        "{stdout}"
    );
    assert!(stdout.contains("hint:"), "{stdout}");
    // The listing says which profiles are a harness default (none here).
    let table = fleet.ok(&["endpoint", "list"]);
    assert!(table.contains("DEFAULT"), "{table}");
    // Validation errors come back as the daemon's message.
    let bad = fleet.output(&[
        "endpoint",
        "add",
        "bad",
        "--api",
        "anthropic",
        "--url",
        "nope",
    ]);
    assert!(!bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("base_url"));
    fleet.ok(&["endpoint", "rm", "cpa-test"]);
    assert_eq!(
        fleet.json(&["endpoint", "list"]).as_array().unwrap().len(),
        0
    );
    fleet.ok(&["daemon", "stop"]);
}

#[test]
fn harnesses_lists_the_registered_drivers() {
    let fleet = Fleet::new();
    let json = fleet.json(&["harnesses"]);
    let kinds: Vec<&str> = json
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["kind"].as_str().unwrap())
        .collect();
    assert!(kinds.contains(&"fake"), "{kinds:?}");
    assert!(kinds.contains(&"claude"), "{kinds:?}");
    let fake = json
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["kind"] == "fake")
        .unwrap();
    assert_eq!(fake["capabilities"]["in_band_tools"], true);

    let table = fleet.ok(&["harnesses"]);
    assert!(table.starts_with("HARNESS"), "{table}");
    assert!(table.contains("fake"), "{table}");
}

/// Reads lines of a child's stdout on a thread so a stuck child fails the
/// test with a timeout instead of hanging it.
fn spawn_lines(child: &mut std::process::Child) -> std::sync::mpsc::Receiver<String> {
    use std::io::BufRead as _;
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    rx
}

fn next_line(rx: &std::sync::mpsc::Receiver<String>) -> String {
    rx.recv_timeout(Duration::from_secs(60))
        .expect("a line of output")
}

#[test]
fn mcp_stdio_serves_the_fleet_tools_and_keeps_stdout_clean() {
    use std::io::Write as _;
    let fleet = Fleet::new();
    let mut child = fleet
        .cmd(&["serve", "mcp"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map(ChildGuard)
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let lines = spawn_lines(&mut child);
    let mut send = |message: &Value| {
        writeln!(stdin, "{message}").unwrap();
        stdin.flush().unwrap();
    };
    // Every line the server writes must be a JSON-RPC message.
    let reply = |id: u64| -> Value {
        loop {
            let line = next_line(&lines);
            let message: Value = serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("stdout carried a non-protocol line ({e}): {line}"));
            assert_eq!(message["jsonrpc"], "2.0", "{line}");
            if message["id"] == id {
                return message;
            }
        }
    };

    send(
        &serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "cli-test", "version": "0"}}}),
    );
    let init = reply(1);
    assert_eq!(init["result"]["serverInfo"]["name"], "fleet-mcp", "{init}");
    send(&serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    send(&serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}));
    let list = reply(2);
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"fleet_status"), "{names:?}");
    assert!(names.contains(&"fleet_session_send"), "{names:?}");

    // The daemon is started on demand by the first call that needs it.
    send(
        &serde_json::json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {"name": "fleet_status", "arguments": {}}}),
    );
    let status = reply(3);
    assert_eq!(status["result"]["isError"], false, "{status}");
    assert!(fleet.daemon_pid().is_some(), "the daemon was auto-started");

    drop(stdin);
    let waited = child.wait().unwrap();
    assert!(waited.success(), "{waited}");
}

#[test]
fn mcp_http_prints_the_url_and_a_private_token_file() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpStream;
    use std::os::unix::fs::PermissionsExt as _;

    let fleet = Fleet::new();
    let mut child = fleet
        .cmd(&["--json", "serve", "mcp", "--http"])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map(ChildGuard)
        .unwrap();
    let lines = spawn_lines(&mut child);
    let info: Value = serde_json::from_str(&next_line(&lines)).unwrap();
    let url = info["url"].as_str().unwrap();
    let token_file = PathBuf::from(info["token_file"].as_str().unwrap());
    // Named after the server's pid: two servers never share a token file.
    assert_eq!(
        token_file,
        fleet
            .home
            .path()
            .join("run")
            .join(format!("mcp-cli-{}.token", child.id()))
    );
    let mode = std::fs::metadata(&token_file).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    let token = std::fs::read_to_string(&token_file).unwrap();

    let addr = url
        .strip_prefix("http://")
        .and_then(|r| r.strip_suffix("/mcp"))
        .unwrap();
    let post = |bearer: Option<&str>| -> String {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}"#;
        let auth = bearer.map_or_else(String::new, |t| format!("Authorization: Bearer {t}\r\n"));
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        write!(
            stream,
            "POST /mcp HTTP/1.1\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\n\
             Accept: application/json, text/event-stream\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut text = String::new();
        let mut buf = [0u8; 4096];
        while !text.contains("\"result\"") {
            let n = stream.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            text.push_str(&String::from_utf8_lossy(&buf[..n]));
        }
        text
    };
    assert!(post(None).starts_with("HTTP/1.1 401"));
    let ok = post(Some(token.trim()));
    assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");

    // A terminated server takes its token with it.
    let term = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(term.success());
    let waited = child.wait().unwrap();
    assert!(waited.success(), "{waited}");
    assert!(!token_file.exists(), "the token file is removed on exit");
}

#[test]
fn serve_mcp_help_documents_registration_and_replaces_old_command() {
    let output = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(["serve", "mcp", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let help = String::from_utf8(output.stdout).unwrap();
    for needle in [
        "claude mcp add fleet -- fleet serve mcp",
        "claude_desktop_config.json",
        r#""args": ["serve", "mcp"]"#,
        "[mcp_servers.fleet]",
        r#"args = ["serve", "mcp"]"#,
        "--http",
        "mcp.token",
    ] {
        assert!(help.contains(needle), "help lacks {needle:?}:\n{help}");
    }
    let old = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(["mcp", "--help"])
        .output()
        .unwrap();
    assert_eq!(old.status.code(), Some(2), "{old:?}");
    let stderr = String::from_utf8(old.stderr).unwrap();
    assert!(stderr.contains("unrecognized subcommand 'mcp'"), "{stderr}");
}

#[test]
fn existing_worktrees_are_discovered_attached_and_detached() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    let repo_path = repo.path().canonicalize().unwrap();
    let linked = repo_path.with_file_name(format!(
        "{}-linked",
        repo_path.file_name().unwrap().to_string_lossy()
    ));
    git(
        &repo_path,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "feature",
            linked.to_str().unwrap(),
        ],
    );

    // `project add` registers the repository and nothing else: it does not
    // scan, and it says how to look for the worktrees the user already has.
    let text = fleet.ok(&[
        "project",
        "add",
        repo_path.to_str().unwrap(),
        "--name",
        "demo",
    ]);
    assert!(!text.contains("existing worktree"), "{text}");
    assert!(!text.contains(linked.to_str().unwrap()), "{text}");
    assert!(text.contains("fleet wt scan demo"), "{text}");
    assert_eq!(fleet.json(&["wt", "list"]).as_array().unwrap().len(), 0);

    // The scan is explicit (`discover` is its old name).
    let scanned = fleet.output(&["wt", "scan", "demo"]);
    assert!(scanned.status.success(), "{scanned:?}");
    let table = String::from_utf8_lossy(&scanned.stdout);
    assert!(
        table.contains("main checkout") && table.contains("feature"),
        "{table}"
    );
    // The hint about attaching goes to stderr, out of the way of the table.
    assert!(
        String::from_utf8_lossy(&scanned.stderr).contains("fleet wt attach"),
        "{scanned:?}"
    );
    let found = fleet.json(&["wt", "scan", "demo"]);
    assert_eq!(found.as_array().unwrap().len(), 2);
    assert!(
        found
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["tracked"].is_null())
    );
    assert_eq!(fleet.json(&["wt", "discover", "demo"]), found);

    let one = fleet.json(&[
        "wt",
        "attach",
        "demo",
        linked.to_str().unwrap(),
        "--slug",
        "feat",
    ]);
    assert_eq!(one["attached"][0]["worktree"]["origin"], "attached");
    assert_eq!(one["attached"][0]["worktree"]["slug"], "feat");
    // Attaching it again says so instead of failing.
    let again = fleet.json(&["wt", "attach", "demo", linked.to_str().unwrap()]);
    assert_eq!(again["attached"].as_array().unwrap().len(), 0);
    assert_eq!(again["already_tracked"].as_array().unwrap().len(), 1);
    let all = fleet.json(&["wt", "attach", "demo", "--all"]);
    assert_eq!(
        all["attached"].as_array().unwrap().len(),
        1,
        "only the main checkout is new"
    );
    let nothing_left = fleet.ok(&["wt", "attach", "demo", "--all"]);
    assert!(nothing_left.contains("nothing to attach"), "{nothing_left}");
    let listed = fleet.ok(&["wt", "list"]);
    assert!(listed.contains("attached"), "{listed}");
    let found = fleet.json(&["wt", "scan", "demo"]);
    assert!(
        found
            .as_array()
            .unwrap()
            .iter()
            .all(|c| !c["tracked"].is_null())
    );

    // Removing is refused; detaching leaves the checkout alone.
    let out = fleet.output(&["wt", "rm", "demo/feat"]);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("detach"),
        "{out:?}"
    );
    fleet.ok(&["wt", "detach", "demo/feat"]);
    assert!(linked.join("README.md").exists());
    assert_eq!(fleet.json(&["wt", "list"]).as_array().unwrap().len(), 1);

    // A foreign repository is refused.
    let other = temp_repo();
    let out = fleet.output(&["wt", "attach", "demo", other.path().to_str().unwrap()]);
    assert!(!out.status.success());

    // set-repo
    let moved = fleet.json(&["project", "set-repo", "demo", repo_path.to_str().unwrap()]);
    assert_eq!(moved["local_repo"], repo_path.to_str().unwrap());
    git(
        &repo_path,
        &["worktree", "remove", "--force", linked.to_str().unwrap()],
    );
}

#[test]
fn worktree_labels_are_set_cleared_listed_and_name_the_worktree() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    let repo_path = repo.path().canonicalize().unwrap();
    let linked = repo_path.with_file_name(format!(
        "{}-labelled",
        repo_path.file_name().unwrap().to_string_lossy()
    ));
    git(
        &repo_path,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "feature",
            linked.to_str().unwrap(),
        ],
    );
    fleet.ok(&[
        "project",
        "add",
        repo_path.to_str().unwrap(),
        "--name",
        "demo",
    ]);
    fleet.ok(&[
        "wt",
        "attach",
        "demo",
        linked.to_str().unwrap(),
        "--slug",
        "att",
    ]);
    fleet.ok(&["wt", "new", "demo", "--slug", "own", "--branch", "feat/own"]);

    let initial_base = fleet.json(&["wt", "base", "demo/own"]);
    assert!(initial_base["base_branch"].is_null(), "{initial_base}");
    assert!(initial_base.get("effective_base").is_some());
    let tracked = fleet.json(&["wt", "base", "demo/own", "feature"]);
    assert_eq!(tracked["base_branch"], "refs/remotes/origin/feature");
    let read = fleet.json(&["wt", "base", "demo/own"]);
    assert_eq!(read, tracked);
    let invalid = fleet.output(&["wt", "base", "demo/own", "refs/heads/no-such-base"]);
    assert_eq!(invalid.status.code(), Some(1));
    let conflict = fleet.output(&["wt", "base", "demo/own", "feature", "--clear"]);
    assert_eq!(conflict.status.code(), Some(2));
    let empty = fleet.output(&["wt", "base", "demo/own", ""]);
    assert_eq!(empty.status.code(), Some(1));
    let cleared_base = fleet.json(&["wt", "base", "demo/own", "--clear"]);
    assert!(cleared_base["base_branch"].is_null());

    // What the repository says about its worktrees before any label.
    let porcelain = || {
        let out = std::process::Command::new("git")
            .args(["worktree", "list", "--porcelain"])
            .current_dir(&repo_path)
            .output()
            .unwrap();
        String::from_utf8(out.stdout).unwrap()
    };
    let before = (
        porcelain(),
        std::fs::read_to_string(linked.join(".git")).unwrap(),
    );

    // Several words make one label, for an owned and for an attached worktree.
    let own = fleet.json(&["wt", "label", "demo/own", "Fix", "the", "login"]);
    assert_eq!(own["worktree"]["label"], "Fix the login", "{own}");
    assert_eq!(
        own["worktree"]["branch"], "feat/own",
        "the branch is untouched"
    );
    let att = fleet.json(&["wt", "label", "att", "  Review spike  "]);
    assert_eq!(att["worktree"]["label"], "Review spike", "{att}");
    assert_eq!(att["worktree"]["branch"], "feature");
    let said = fleet.ok(&["wt", "label", "att", "Review spike"]);
    assert!(said.contains("is now \"Review spike\""), "{said}");

    // Neither the repository nor the attached checkout changed.
    assert_eq!(
        before,
        (
            porcelain(),
            std::fs::read_to_string(linked.join(".git")).unwrap()
        )
    );
    let status = std::process::Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(&linked)
        .output()
        .unwrap();
    assert!(status.stdout.is_empty(), "the checkout stayed clean");

    // The list shows it (JSON and the table's LABEL column).
    let listed = fleet.json(&["wt", "list"]);
    let label_of = |slug: &str| {
        listed
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["worktree"]["slug"] == slug)
            .map(|e| e["worktree"]["label"].clone())
            .unwrap()
    };
    assert_eq!(label_of("own"), "Fix the login");
    assert_eq!(label_of("att"), "Review spike");
    let table = fleet.ok(&["wt", "list"]);
    assert!(
        table.contains("LABEL") && table.contains("Fix the login"),
        "{table}"
    );

    // The exact label names the worktree wherever a slug does.
    let by_label = fleet.json(&["wt", "label", "Fix the login", "Fix the login (v2)"]);
    assert_eq!(by_label["worktree"]["slug"], "own");
    let scoped = fleet.json(&["wt", "label", "demo/Fix the login (v2)", "Fix login"]);
    assert_eq!(scoped["worktree"]["slug"], "own");
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        "Review spike",
        "--prompt",
        "hello",
    ]);
    assert_eq!(session["worktree_id"], att["worktree"]["id"], "{session}");

    // A label two worktrees share is ambiguous, not guessed.
    fleet.ok(&["wt", "label", "att", "Fix login"]);
    let error = fleet.fail(&["wt", "refresh", "Fix login"]);
    assert!(error.contains("matches 2 worktrees"), "{error}");

    // The daemon's rules reach the user as the reason.
    let long = "x".repeat(121);
    assert!(
        fleet
            .fail(&["wt", "label", "att", long.as_str()])
            .contains("at most 120"),
    );
    assert!(
        fleet
            .fail(&["wt", "label", "att", "two\nlines"])
            .contains("control"),
    );
    fleet.fail(&["wt", "label", "att"]);
    fleet.fail(&["wt", "label", "att", "x", "--clear"]);

    // Clearing restores the branch as the title, and the old label no longer
    // names anything.
    let cleared = fleet.json(&["wt", "label", "att", "--clear"]);
    assert!(cleared["worktree"].get("label").is_none(), "{cleared}");
    let said = fleet.ok(&["wt", "label", "own", "--clear"]);
    assert!(said.contains("has no label"), "{said}");
    assert!(
        fleet
            .fail(&["wt", "refresh", "Fix login"])
            .contains("no worktree matches")
    );
    let table = fleet.ok(&["wt", "list"]);
    assert!(!table.contains("Fix login"), "{table}");
}

#[test]
fn wt_attach_takes_several_paths_and_reports_each_one() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    let repo_path = repo.path().canonicalize().unwrap();
    let linked = |name: &str| {
        let path = repo_path.with_file_name(format!(
            "{}-{name}",
            repo_path.file_name().unwrap().to_string_lossy()
        ));
        git(
            &repo_path,
            &["worktree", "add", "-q", "-b", name, path.to_str().unwrap()],
        );
        path
    };
    let (a, b) = (linked("feat-a"), linked("feat-b"));
    fleet.ok(&[
        "project",
        "add",
        repo_path.to_str().unwrap(),
        "--name",
        "demo",
    ]);
    let foreign = temp_repo();

    // Good and bad paths in one command: the good ones are attached, the bad
    // one is reported by path, and the command still fails.
    let out = fleet.output(&[
        "wt",
        "attach",
        "demo",
        a.to_str().unwrap(),
        foreign.path().to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert!(!out.status.success(), "{out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stdout.matches("attached worktree").count() == 2,
        "{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("could not attach") && stderr.contains(foreign.path().to_str().unwrap()),
        "{stderr}"
    );
    assert_eq!(fleet.json(&["wt", "list"]).as_array().unwrap().len(), 2);

    // A path that does not exist is one bad path like any other: reported by
    // name, while the others in the same command are still attached.
    let c = linked("feat-c");
    let missing = repo_path.with_file_name("no-such-worktree");
    let out = fleet.output(&[
        "wt",
        "attach",
        "demo",
        missing.to_str().unwrap(),
        c.to_str().unwrap(),
    ]);
    assert!(!out.status.success(), "{out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stdout.matches("attached worktree").count() == 1 && stdout.contains(c.to_str().unwrap()),
        "{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("could not attach") && stderr.contains(missing.to_str().unwrap()),
        "{stderr}"
    );
    assert_eq!(fleet.json(&["wt", "list"]).as_array().unwrap().len(), 3);

    // A slug names one worktree.
    let out = fleet.output(&[
        "wt",
        "attach",
        "demo",
        a.to_str().unwrap(),
        b.to_str().unwrap(),
        "--slug",
        "x",
    ]);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--slug"),
        "{out:?}"
    );
}

// ---- plugins ----------------------------------------------------------------

/// A plugin directory of the fleet-plugins fixtures (`layout_dir` is
/// `plugins` (agent-plugins source layout), `claude-plugins` or
/// `codex-plugins`).
fn plugin_fixture(layout_dir: &str, name: &str) -> String {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fleet-plugins/tests/fixtures/agent-plugins")
        .join(layout_dir)
        .join(name);
    assert!(dir.is_dir(), "missing fixture {}", dir.display());
    dir.to_str().unwrap().to_owned()
}

fn names(value: &Value) -> Vec<&str> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn plugin_removal_sends_consent_only_with_delete_lists() {
    for confirmed in [false, true] {
        let mut args = vec!["plugin", "rm", "notes"];
        let mut params = serde_json::json!({"name":"notes"});
        if confirmed {
            args.push("--delete-lists");
            params["delete_lists"] = Value::Bool(true);
        }
        let request = serde_json::json!({"method":"remove_plugin","params":params});
        let expected = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(serde_json::json!(expected), request);
        let ok = serde_json::json!({"ok":{"type":"ok"}});
        let list = (
            fleet_protocol::RequestBody::ListPlugins,
            serde_json::json!({"ok":{"type":"plugins","data":[]}}),
        );
        let output = run_scripted_cli(&args, [list, (expected, ok)]).await;
        assert!(output.status.success(), "{output:?}");
    }
}

#[test]
fn plugins_are_added_listed_inspected_and_removed() {
    let fleet = Fleet::new();
    assert!(
        fleet
            .ok(&["plugin", "list"])
            .contains("built-in (fleetd; opt-in): CLI + MCP skills"),
        "the catalog includes the opt-in built-in"
    );

    // One plugin per layout: agent-plugins source, Claude and Codex.
    let source = fleet.json(&["plugin", "add", &plugin_fixture("plugins", "ud-perf")]);
    assert_eq!(source["name"], "ud-perf");
    assert_eq!(source["layouts"], serde_json::json!(["source"]));
    assert_eq!(source["inventory"]["skills"].as_array().unwrap().len(), 1);
    assert_eq!(source["inventory"]["commands"].as_array().unwrap().len(), 1);
    assert_eq!(source["inventory"]["agents"].as_array().unwrap().len(), 1);
    let claude = fleet.json(&[
        "plugin",
        "add",
        &plugin_fixture("claude-plugins", "ud-canopy-data"),
    ]);
    assert_eq!(claude["name"], "ud-canopy-data");
    assert_eq!(claude["layouts"], serde_json::json!(["claude"]));
    assert_eq!(claude["inventory"]["skills"][0]["name"], "canopy-data");
    let codex = fleet.json(&[
        "plugin",
        "add",
        &plugin_fixture("codex-plugins", "ud-internal-mcps"),
    ]);
    assert_eq!(codex["name"], "ud-internal-mcps");
    assert_eq!(codex["layouts"], serde_json::json!(["codex"]));
    // MCP servers are listed by name and transport only: never the command,
    // URL, env or headers.
    let servers = codex["inventory"]["mcp_servers"].as_array().unwrap();
    assert!(!servers.is_empty(), "{codex}");
    for server in servers {
        let keys: Vec<&String> = server.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["name", "transport"], "{server}");
    }

    // Listing: JSON and table (`ls` is an alias).
    let listed = fleet.json(&["plugin", "list"]);
    let mut listed_names: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    listed_names.sort_unstable();
    assert_eq!(
        listed_names,
        [
            "fleet-tools",
            "ud-canopy-data",
            "ud-internal-mcps",
            "ud-perf"
        ]
    );
    let table = fleet.ok(&["plugin", "ls"]);
    for needle in ["NAME", "LAYOUTS", "SKILLS", "ud-perf", "1.0.1", "source"] {
        assert!(table.contains(needle), "{needle} missing from:\n{table}");
    }

    // Inventory of one plugin.
    let skills = fleet.ok(&["plugin", "skills", "ud-perf"]);
    for needle in [
        "react-memory-patterns",
        "memory-audit",
        "memory-auditor",
        "skill",
        "command",
        "agent",
        "--disable-skill ud-perf:",
    ] {
        assert!(skills.contains(needle), "{needle} missing from:\n{skills}");
    }
    let mcps = fleet.ok(&["plugin", "skills", "ud-internal-mcps"]);
    assert!(mcps.contains("mcp"), "{mcps}");
    let inventory = fleet.json(&["plugin", "skills", "ud-perf"]);
    assert_eq!(inventory["name"], "ud-perf");

    // Errors point at the fix.
    let unknown = fleet.output(&["plugin", "skills", "nope"]);
    assert!(!unknown.status.success());
    assert!(
        String::from_utf8_lossy(&unknown.stderr).contains("fleet plugin list"),
        "{}",
        String::from_utf8_lossy(&unknown.stderr)
    );
    let empty = tempfile::tempdir().unwrap();
    let not_a_plugin = fleet.output(&["plugin", "add", empty.path().to_str().unwrap()]);
    assert!(!not_a_plugin.status.success());
    assert!(
        String::from_utf8_lossy(&not_a_plugin.stderr).contains("not a plugin"),
        "{}",
        String::from_utf8_lossy(&not_a_plugin.stderr)
    );
    let missing = fleet.output(&["plugin", "add", "/definitely/not/here"]);
    assert!(!missing.status.success());
    let git_flag_on_a_dir = fleet.output(&[
        "plugin",
        "add",
        empty.path().to_str().unwrap(),
        "--rev",
        "main",
    ]);
    assert_eq!(git_flag_on_a_dir.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&git_flag_on_a_dir.stderr).contains("git sources"));

    // Removal.
    let removed = fleet.json(&["plugin", "rm", "ud-perf"]);
    assert_eq!(removed["removed"], "ud-perf");
    assert_eq!(removed["kind"], "plugin");
    assert_eq!(fleet.json(&["plugin", "list"]).as_array().unwrap().len(), 3);
    assert!(!fleet.output(&["plugin", "rm", "ud-perf"]).status.success());
}

/// A small synthetic Canopy data root: one skill and one MCP server whose
/// environment holds a (fake) secret.
fn canopy_root() -> TempDir {
    let root = tempfile::Builder::new().prefix("cn").tempdir().unwrap();
    let write = |rel: &str, text: &str| {
        let path = root.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write("skills/skills-lock.json", r#"{"version":2,"skills":{}}"#);
    write(
        "skills/custom:app/source.json",
        r#"{"type":"custom","sourceId":"custom:app","url":""}"#,
    );
    write(
        "skills/custom:app/notes/SKILL.md",
        "---\nname: notes\ndescription: Keeps notes\n---\nBody\n",
    );
    write(
        "mcp-servers/index.json",
        r#"{"version":1,"servers":[{"id":"search","name":"Search","description":"","type":"command","configs":[],"updatedAt":"x"}]}"#,
    );
    write(
        "mcp-servers/server-search.json",
        r#"{"version":1,"server":{"definition":{"id":"search","name":"Search","description":"","type":"command","command":"npx","args":["-y","search-mcp"],"createdAt":"x","updatedAt":"x"},
            "configs":[{"id":"default","name":"default","description":"","enabled":true,"envVars":{"API_KEY":"FAKE-SECRET-VALUE-9999"},"extraArgs":[],"extraHeaders":{},"createdAt":"x","updatedAt":"x"}]}}"#,
    );
    root
}

#[test]
fn canopy_data_is_listed_previewed_and_imported_without_its_secrets() {
    let fleet = Fleet::new();
    let canopy = canopy_root();
    let from = canopy.path().to_str().unwrap();

    // The default is to show the plan, as a table and as JSON.
    let text = fleet.ok(&["import", "canopy", "--from", from]);
    assert!(
        text.contains("Skills (1)") && text.contains("MCP servers (1)"),
        "{text}"
    );
    assert!(
        text.contains("API_KEY"),
        "the unfilled slot is named:\n{text}"
    );
    assert!(!text.contains("FAKE-SECRET"), "{text}");
    let plan = fleet.json(&["import", "canopy", "--from", from, "--list"]);
    assert_eq!(plan["install"]["counts"]["skills"], 1);
    let ids: Vec<&str> = plan["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["skill:custom:app/notes", "mcp:search/default"]);

    // A preview changes nothing.
    let preview = fleet.ok(&["import", "canopy", "--from", from, "--all", "--dry-run"]);
    assert!(
        preview.contains("would import") && preview.contains("2 would be imported"),
        "{preview}"
    );
    assert!(preview.contains(ADD_SENTENCE), "{preview}");
    assert_eq!(fleet.json(&["plugin", "list"]).as_array().unwrap().len(), 1);

    // Import the skill by name and the MCP server by kind.
    let report = fleet.json(&[
        "import", "canopy", "--from", from, "--skills", "notes", "--mcp",
    ]);
    let outcomes: Vec<&str> = report["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["outcome"].as_str().unwrap())
        .collect();
    assert_eq!(outcomes, ["imported", "imported"], "{report}");
    let plugins = fleet.json(&["plugin", "list"]);
    let mut plugin_names: Vec<&str> = plugins
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    plugin_names.sort_unstable();
    assert_eq!(plugin_names, ["canopy-custom-skills", "fleet-tools"]);
    let managed = fleet.json(&["mcp-server", "show", "search"]);
    assert_eq!(managed["config"]["source"]["kind"], "import");
    assert_eq!(managed["config"]["source"]["item"], "mcp:search/default");
    assert_eq!(managed["status"]["kind"], "needs_value");
    assert_eq!(managed["config"]["transport"]["env"][0][1]["kind"], "unset");
    assert!(!managed.to_string().contains("FAKE-SECRET"));
    assert!(
        !fleet
            .home
            .path()
            .join("imports/canopy/canopy-mcp-search")
            .exists()
    );

    // Again: nothing new, and the plan says so.
    let again = fleet.ok(&["import", "canopy", "--from", from, "--all"]);
    assert!(again.contains("nothing new to import"), "{again}");
    let text = fleet.ok(&["import", "canopy", "--from", from, "--list"]);
    assert!(text.contains("in fleet"), "{text}");

    // Mistakes are pointed.
    let missing = fleet.output(&["import", "canopy", "--from", from, "--skills", "nope"]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("no skill named `nope`"));
    let elsewhere = fleet.output(&["import", "canopy", "--from", "/nonexistent-canopy"]);
    assert!(!elsewhere.status.success());
    assert!(String::from_utf8_lossy(&elsewhere.stderr).contains("does not look like Canopy data"));
}

#[test]
fn a_marketplace_adds_every_plugin_it_lists() {
    let fleet = Fleet::new();
    // The fixture tree is an agent-plugins checkout: `plugins/*/plugin.yaml`.
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../fleet-plugins/tests/fixtures/agent-plugins");
    let added = fleet.json(&["plugin", "add-marketplace", root.to_str().unwrap()]);
    let mut added_names: Vec<&str> = added
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    added_names.sort_unstable();
    assert_eq!(
        added_names,
        ["ud-canopy-data", "ud-internal-mcps", "ud-perf"]
    );
    let text = fleet.ok(&["plugin", "add-marketplace", root.to_str().unwrap()]);
    assert!(text.contains("added 3 plugin(s)"), "{text}");
    assert!(text.ends_with(ADD_SENTENCE), "{text}");
    assert_eq!(fleet.json(&["plugin", "list"]).as_array().unwrap().len(), 4);
}

const ADD_SENTENCE: &str = "Plugins can run programs on your computer with your rights. Add only plugins that you trust.\n";

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

#[test]
fn a_marketplace_can_be_previewed_and_added_in_part() {
    let fleet = Fleet::new();
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../fleet-plugins/tests/fixtures/agent-plugins");
    let root = root.to_str().unwrap();

    // The preview lists what is there and adds nothing.
    let preview = fleet.json(&["plugin", "add-marketplace", root, "--preview"]);
    let found: Vec<(&str, &str)> = preview["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| (p["name"].as_str().unwrap(), p["effect"].as_str().unwrap()))
        .collect();
    assert_eq!(
        found,
        [
            ("ud-canopy-data", "new"),
            ("ud-internal-mcps", "new"),
            ("ud-perf", "new")
        ]
    );
    let text = fleet.ok(&["plugin", "add-marketplace", root, "--preview"]);
    for needle in ["NAME", "EFFECT", "ud-perf", "new", "nothing was added"] {
        assert!(text.contains(needle), "{needle} missing from:\n{text}");
    }
    assert_eq!(fleet.json(&["plugin", "list"]).as_array().unwrap().len(), 1);

    // A subset; a name the marketplace does not hold adds nothing.
    let ghost = fleet.output(&[
        "plugin",
        "add-marketplace",
        root,
        "--only",
        "ud-perf",
        "--only",
        "ghost",
    ]);
    assert!(!ghost.status.success());
    let stderr = String::from_utf8_lossy(&ghost.stderr);
    assert!(stderr.contains("`ghost`"), "{stderr}");
    assert_eq!(fleet.json(&["plugin", "list"]).as_array().unwrap().len(), 1);
    let added = fleet.json(&["plugin", "add-marketplace", root, "--only", "ud-perf"]);
    assert_eq!(added.as_array().unwrap().len(), 1);
    assert_eq!(added[0]["name"], "ud-perf");

    // The preview now knows ud-perf is in the catalog.
    let text = fleet.ok(&["plugin", "add-marketplace", root, "--preview"]);
    let perf = text.lines().find(|l| l.starts_with("ud-perf")).unwrap();
    assert!(perf.contains("unchanged"), "{perf}");

    // Previewing and picking are exclusive.
    let both = fleet.output(&[
        "plugin",
        "add-marketplace",
        root,
        "--preview",
        "--only",
        "ud-perf",
    ]);
    assert_eq!(both.status.code(), Some(2), "a usage error");
}

#[test]
fn plugins_are_updated_from_their_source_and_failures_do_not_stop_the_rest() {
    let fleet = Fleet::new();
    let tmp = tempfile::tempdir().unwrap();
    let copy = tmp.path().join("ud-perf");
    copy_tree(Path::new(&plugin_fixture("plugins", "ud-perf")), &copy);
    let text = fleet.ok(&["plugin", "add", copy.to_str().unwrap()]);
    assert!(text.ends_with(ADD_SENTENCE), "{text}");
    fleet.ok(&[
        "plugin",
        "add",
        &plugin_fixture("claude-plugins", "ud-canopy-data"),
    ]);

    let status_of = |out: &Value| -> Vec<(String, String)> {
        out.as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["name"].as_str().unwrap().to_owned(),
                    r["status"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };

    // Nothing changed upstream.
    let text = fleet.ok(&["plugin", "update", "ud-perf"]);
    assert!(text.starts_with("unchanged ud-perf"), "{text}");
    let sentence = "An update can add programs that run with your rights.\n";
    assert!(text.ends_with(sentence), "{text}");

    // Edit the source: the update reports it, the other plugin stays.
    let skill = copy.join("skills/react-memory-patterns/SKILL.md");
    let mut body = std::fs::read_to_string(&skill).unwrap();
    body.push_str("\nOne more rule.\n");
    std::fs::write(&skill, body).unwrap();
    let all = fleet.json(&["plugin", "update", "--all"]);
    assert_eq!(
        status_of(&all),
        [
            ("fleet-tools".to_owned(), "unchanged".to_owned()),
            ("ud-canopy-data".to_owned(), "unchanged".to_owned()),
            ("ud-perf".to_owned(), "updated".to_owned())
        ]
    );

    // An unknown name fails, the rest is still tried, the exit code says so.
    let out = fleet.output(&["plugin", "update", "ghost", "ud-perf"]);
    assert_eq!(out.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("failed ghost: "), "{stdout}");
    assert!(stdout.contains("unchanged ud-perf"), "{stdout}");

    // Names or --all, not neither.
    assert_eq!(fleet.output(&["plugin", "update"]).status.code(), Some(2));
}

#[test]
fn usage_says_which_projects_and_sessions_select_a_plugin() {
    let fleet = Fleet::new();
    fleet.ok(&["plugin", "add", &plugin_fixture("plugins", "ud-perf")]);
    fleet.ok(&[
        "plugin",
        "add",
        &plugin_fixture("claude-plugins", "ud-canopy-data"),
    ]);
    assert!(
        fleet
            .ok(&["plugin", "usage"])
            .contains("no plugin is selected"),
        "an unused catalog says so"
    );

    let repo = temp_repo();
    fleet.ok(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    fleet.ok(&["project", "plugins", "demo", "--enable", "ud-perf"]);
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--plugin",
        "ud-perf",
    ]);
    let id = session["id"].as_str().unwrap();

    let table = fleet.ok(&["plugin", "usage"]);
    for needle in ["PLUGIN", "PROJECTS", "SESSIONS", "LIVE"] {
        assert!(table.contains(needle), "{needle} missing from:\n{table}");
    }
    let row = table.lines().find(|l| l.starts_with("ud-perf")).unwrap();
    assert_eq!(
        row.split_whitespace().collect::<Vec<_>>(),
        ["ud-perf", "1", "1", "1"]
    );
    assert!(!table.contains("ud-canopy-data"), "{table}");

    let detail = fleet.ok(&["plugin", "usage", "ud-perf"]);
    for needle in ["1 project default(s)", "demo", id] {
        assert!(detail.contains(needle), "{needle} missing from:\n{detail}");
    }
    let json = fleet.json(&["plugin", "usage", "ud-perf"]);
    assert_eq!(json["sessions"], serde_json::json!([id]));
    assert_eq!(json["sessions_total"], 1);

    // In the catalog but selected nowhere; and not in the catalog.
    let unused = fleet.ok(&["plugin", "usage", "ud-canopy-data"]);
    assert!(unused.contains("is not selected by any"), "{unused}");
    let unknown = fleet.output(&["plugin", "usage", "ghost"]);
    assert!(!unknown.status.success());
    assert!(
        String::from_utf8_lossy(&unknown.stderr).contains("fleet plugin list"),
        "{}",
        String::from_utf8_lossy(&unknown.stderr)
    );
}

#[test]
fn revoke_consent_after_skill_removal() {
    let fleet = Fleet::new_as_person();
    let repo = temp_repo();
    let path = repo.path().to_str().unwrap();
    fleet.ok(&["project", "add", path, "--name", "demo"]);
    let session = fleet.json(&["session", "new", "--harness", "fake", "--cwd", path]);
    let scopes = [
        ("project", "demo"),
        ("session", session["id"].as_str().unwrap()),
    ];
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::create_dir(dir.join(".claude-plugin")).unwrap();
    std::fs::write(
        dir.join(".claude-plugin/plugin.json"),
        r#"{"name":"notes"}"#,
    )
    .unwrap();
    std::fs::create_dir_all(dir.join("skills/list")).unwrap();
    std::fs::write(
        dir.join("skills/list/SKILL.md"),
        "---\nname: list\ndescription: List notes.\n---\nList notes.\n",
    )
    .unwrap();
    std::fs::write(dir.join("fleet-extension.toml"), "api='0.1'\ngrants=[]").unwrap();
    std::fs::write(dir.join("extension.wasm"), b"\0asm\x0d\0\x01\0").unwrap();
    let plugin = fleet.json(&["plugin", "add", dir.to_str().unwrap()]);
    let approval = format!("notes:{}:-:declared", plugin["root"].as_str().unwrap());
    for (scope, id) in scopes {
        fleet.ok(&[
            scope,
            "plugins",
            id,
            "--enable",
            "notes",
            "--disable-skill",
            "notes:list",
            "--enable-extension",
            &approval,
        ]);
    }
    std::fs::rename(dir.join("skills"), dir.join("retired")).unwrap();
    fleet.ok(&["plugin", "update", "notes"]);
    for (scope, id) in scopes {
        let mixed = fleet.output(&[
            scope,
            "plugins",
            id,
            "--disable",
            "notes",
            "--disable-extension",
            "notes",
        ]);
        assert!(!mixed.status.success());
        let read = || {
            let result = fleet.json(&[scope, "plugins", id]);
            result.get("selection").cloned().unwrap_or(result)
        };
        let before = read();
        assert_eq!(before["extensions"][0]["stale"], true);
        fleet.ok(&[scope, "plugins", id, "--disable-extension", "notes"]);
        let after = read();
        assert!(after.get("extensions").is_none());
        assert_eq!(after["disabled_skills"], before["disabled_skills"]);
        assert_eq!(after["enabled"], serde_json::json!(["notes"]));
    }
}

fn approval_reply() -> Value {
    let session = fleet_core::SessionId::new();
    serde_json::json!({"ok":{"type":"extension_approvals","data":{"unseen":0,"next":null,"rows":[{
        "key":{"scope":{"session":session},"id":"notes","generation":1},"enabled":true,
        "scope_label":"session editor","approval":{"id":"notes","digest":"root","grants":[],"mode":"declared"}
    }]}}})
}

#[tokio::test]
async fn approval_snapshot_output() {
    use fleet_protocol::RequestBody::ListExtensionApprovals as List;
    use serde_json::json;
    let mut first = approval_reply();
    let page = &mut first["ok"]["data"];
    page["rows"][0]["key"]["scope"] = json!({"project": fleet_core::ProjectId::new()});
    page["rows"][0]["scope_label"] = json!("project editor");
    page["rows"][0]["session_copies"] = json!("1 on, 0 off");
    let cursor = json!([null, page["rows"][0]["key"]["scope"], "opaque"]);
    let after = serde_json::from_value(cursor.clone()).unwrap();
    page["next"] = cursor;
    page["unseen"] = json!(2);
    page["session_totals"] = json!([1, 0]);
    let mut last = approval_reply();
    last["ok"]["data"]["unseen"] = json!(2);
    last["ok"]["data"]["session_totals"] = json!([1, 0]);
    let replies = [(List { after: None }, first), (List { after }, last)];
    let out = run_scripted_cli(&["--json", "plugin", "approvals"], replies.clone()).await;
    assert!(out.status.success() && out.stderr.is_empty());
    let list: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(list.as_object().unwrap().len(), 3);
    assert_eq!(list["rows"][0]["session_copies"], "1 on, 0 off");
    assert_eq!(list["rows"][1]["scope_label"], "session editor");
    assert_eq!(list["session_totals"], json!([1, 0]));
    assert_eq!(list["unseen"], 2);
    let output = run_scripted_cli(&["plugin", "approvals"], replies).await;
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("Session copies: 1 on, 0 off"), "{text}");
    assert!(text.ends_with("Session approvals: 1 on, 0 off\n"), "{text}");
    assert_eq!(output.stderr, b"");
}

#[tokio::test]
async fn older_approval_lists_stop_at_one_page() {
    let mut old = fleet_protocol::Manifest::current();
    old.features
        .retain(|name| name != "extensions.approval_snapshot");
    let run = async |mut cmd: tokio::process::Command| cmd.output().await.unwrap();
    let mut reply = approval_reply();
    reply["ok"]["data"]["session_totals"] = serde_json::json!([1, 0]);
    let list = fleet_protocol::RequestBody::ListExtensionApprovals { after: None };
    let args = &["--json", "plugin", "approvals"];
    let replies = [(list.clone(), reply.clone())];
    let out = run_with_contract_daemon(args, old.clone(), replies, run).await;
    assert!(out.status.success());
    let answer: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(answer["session_totals"], serde_json::json!([1, 0]));
    let page = &mut reply["ok"]["data"];
    page["next"] = serde_json::json!([null, page["rows"][0]["key"]["scope"], "notes"]);
    for copies in [true, false] {
        if !copies {
            old.features.retain(|name| name != "extensions.copies");
            let page = reply["ok"]["data"].as_object_mut().unwrap();
            page.remove("session_totals");
        }
        for args in [&args[..], &args[1..]] {
            let replies = [(list.clone(), reply.clone())];
            let out = run_with_contract_daemon(args, old.clone(), replies, run).await;
            assert!(!out.status.success() && out.stdout.is_empty());
            assert!(String::from_utf8_lossy(&out.stderr).contains("restart"));
        }
    }
}

#[tokio::test]
async fn approval_copies_on_an_older_daemon() {
    use fleet_protocol::RequestBody::UpdateProjectPlugins;
    let mut old = fleet_protocol::Manifest::current();
    old.features
        .retain(|name| name != "extensions.copies" && name != "extensions.approval_snapshot");
    let notice = "The running Fleet daemon is older than this command and cannot list switched-off copies. They show after the person restarts Fleet.";
    let project = fleet_core::ProjectId::new();
    let id = project.to_string();
    let args = ["project", "plugins", &id, "--disable-extension", "notes"];
    let patch = serde_json::json!({"extensions":[{"op":"disable","id":"notes"}]});
    let patch = serde_json::from_value(patch).unwrap();
    let request = UpdateProjectPlugins { project, patch };
    let reply = serde_json::json!({"ok":{"type":"project_plugins","data":{}}});
    let run = async |mut cmd: tokio::process::Command| cmd.output().await.unwrap();
    let out = run_with_contract_daemon(&args, old.clone(), [(request, reply)], run).await;
    let answer = String::from_utf8(out.stdout).unwrap();
    assert_eq!(answer.lines().next_back(), Some(notice));
    let list = fleet_protocol::RequestBody::ListExtensionApprovals { after: None };
    let replies = [(list.clone(), approval_reply())];
    let args = &["--json", "plugin", "approvals"];
    let out = run_with_contract_daemon(args, old.clone(), replies, run).await;
    assert!(out.status.success());
    let answer: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(answer.as_object().unwrap().len(), 1);
    assert_eq!(answer["rows"][0]["scope_label"], "session editor");
    assert_eq!(out.stderr, format!("{notice}\n").as_bytes());
    let replies = [(list, approval_reply())];
    let out = run_with_contract_daemon(&["plugin", "approvals"], old, replies, run).await;
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(out.status.success() && text.contains("notes") && !text.contains("Session approvals:"));
    assert_eq!(out.stderr, format!("{notice}\n").as_bytes());
}

#[test]
fn consent_json() {
    #[derive(serde::Deserialize, PartialEq)]
    #[serde(rename_all = "snake_case")]
    enum LegacyMode {
        Declared,
        ToolsOnly,
        PanelOnly,
        #[serde(other)]
        Unknown,
    }
    #[derive(serde::Deserialize)]
    struct LegacyApproval {
        mode: LegacyMode,
        #[serde(default)]
        stale: bool,
    }
    let fleet = Fleet::new_as_person();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::create_dir(dir.join(".claude-plugin")).unwrap();
    std::fs::write(
        dir.join(".claude-plugin/plugin.json"),
        r#"{"name":"notes"}"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("fleet-extension.toml"),
        "api='0.1'\ngrants=['tools']",
    )
    .unwrap();
    std::fs::write(dir.join("extension.wasm"), b"\0asm\x0d\0\x01\0").unwrap();
    let path = dir.to_str().unwrap();
    let plugin = fleet.json(&["plugin", "add", path]);
    let root = plugin["root"].as_str().unwrap();
    let review = format!("notes:{root}:tools:declared");
    let session = fleet.json(&["session", "new", "--harness", "fake", "--cwd", path]);
    let id = session["id"].as_str().unwrap();
    let change = |flag, value: &str| fleet.json(&["session", "plugins", id, flag, value]);
    let mut info = change("--enable-extension", &review);
    assert_eq!(info["session"], id);
    let time = &info["selection"]["extensions"][0]["changed_at"];
    assert!(time.is_number());
    assert_eq!(
        info["selection"]["extensions"],
        serde_json::json!([{
            "id":"notes", "digest":root, "grants":["tools"], "mode":"stamped_declared",
            "changed_at":time, "changed_by":"person", "origin":"cli"
        }])
    );
    assert_eq!(info["selection"]["enabled"], serde_json::json!([]));
    let text = fleet.ok(&["session", "plugins", id]);
    assert!(text.contains("inactive"), "{text}");
    let enabled = change("--enable", "notes");
    let current = &enabled["selection"]["extensions"][0];
    let legacy: LegacyApproval = serde_json::from_value(current.clone()).unwrap();
    assert!(legacy.mode == LegacyMode::Unknown && !legacy.stale);
    fleet.json(&["session", "rename", id, "Notes\n\u{202e}\"editor\"\u{1b}"]);
    let line = fleet.ok(&["plugin", "approvals"]);
    let (line, _) = line.split_once("\nSession approvals: 1 on, 0 off").unwrap();
    assert!(line.contains(&format!(r#""Notes \"editor\"" {id}"#)));
    assert!(!line.trim_end().contains(char::is_control));
    let listed = fleet.json(&["plugin", "approvals"]);
    assert_eq!(listed["rows"][0]["approval"], *current);
    assert!(current["changed_at"].is_number());
    info["selection"]["extensions"][0]["changed_at"].clone_from(&current["changed_at"]);
    let text = fleet.ok(&["session", "plugins", id]);
    assert!(
        text.contains("approved") && !text.contains("inactive"),
        "{text}"
    );
    assert_eq!(
        enabled["selection"]["extensions"],
        info["selection"]["extensions"]
    );
    let restricted = change(
        "--extension-mode",
        &format!("notes:{root}:tools:tools_only"),
    );
    assert_eq!(
        restricted["selection"]["extensions"][0]["mode"],
        "stamped_tools_only"
    );
    let bad = format!("notes:{root}:tools:panel_only");
    assert!(
        !fleet
            .output(&["session", "plugins", id, "--extension-mode", &bad])
            .status
            .success()
    );
    let conflict = fleet.output(&[
        "session",
        "plugins",
        id,
        "--none",
        "--disable-extension",
        "notes",
    ]);
    assert_eq!(conflict.status.code(), Some(2));
    std::fs::write(dir.join("README"), "changed").unwrap();
    fleet.ok(&["plugin", "update", "notes"]);
    let stale = fleet.json(&["session", "plugins", id]);
    assert_eq!(stale["selection"]["extensions"][0]["stale"], true);
    let reason = "approved before the update, or the extension or its source changed";
    let list = || fleet.ok(&["plugin", "approvals"]);
    let text = list();
    assert!(text.contains("Stale extension approvals: 1"), "{text}");
    assert!(text.contains(reason), "{text}");
    assert!(fleet.ok(&["session", "plugins", id]).contains(reason));
    assert_eq!(
        fleet.json(&["plugin", "approvals"]),
        serde_json::json!({"rows": [], "session_totals": [0, 0], "unseen": 0})
    );
    let disabled = change("--disable-extension", "notes");
    assert!(!list().contains(reason));
    assert!(disabled["selection"].get("extensions").is_none());
    assert_eq!(
        disabled["selection"]["enabled"],
        serde_json::json!(["notes"])
    );
    let repo = temp_repo();
    let project = fleet.json(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    let member = fleet.json(&["plugin", "skills", "notes"]);
    let digest = member["root"].as_str().unwrap();
    let approval = format!("notes:{digest}:tools:tools_only");
    let approve = [
        "project",
        "plugins",
        "demo",
        "--enable-extension",
        &approval,
    ];
    let defaults = fleet.json(&approve);
    assert_eq!(defaults["extensions"][0]["digest"], digest);
    assert_eq!(defaults["enabled"], serde_json::json!([]));
    fleet.ok(&["wt", "new", "demo", "--slug", "w1"]);
    let wt = "demo/w1";
    let copy = fleet.json(&["session", "new", "--harness", "fake", "--worktree", wt]);
    let answer = fleet.ok(&["project", "plugins", "demo", "--disable-extension", "notes"]);
    assert!(answer.contains("0 on, 1 off. List: fleet plugin approvals"));
    assert!(answer.contains("fleet session plugins <session> --disable-extension notes"));
    assert!(fleet.ok(&["plugin", "approvals"]).contains("0 on, 1 off"));
    fleet.ok(&approve);
    std::fs::write(dir.join("README"), "changed again").unwrap();
    fleet.ok(&["plugin", "update", "notes"]);
    assert!(fleet.ok(&["project", "plugins", "demo"]).contains(reason));
    let text = list();
    assert!(text.contains("Stale extension approvals: 2"), "{text}");
    let label = "notes (tools_only) · project demo";
    let project_id = project["id"].as_str().unwrap();
    assert!(text.contains(&format!("{label} {project_id}")), "{text}");
    let session = copy["id"].as_str().unwrap();
    let prefix = format!("{label} · session \"");
    let named = text.lines().find(|line| line.starts_with(&prefix)).unwrap();
    assert!(named.ends_with(session), "{text}");
    assert!(text.contains("0 on, 0 off"), "{text}");
    // The commands that the notice names show and clear a project's and a session's approval.
    for step in [
        "fleet plugin skills <plugin>",
        "--enable-extension <extension review>",
        "keep the mode of the stale line instead of declared",
        "If Fleet shows two choices, the first keeps only the previous access that is still available. The second allows all current grants.",
        "If the review is missing or no longer lists what the mode needs, remove the approval.",
        "--disable-extension <plugin>",
    ] {
        assert!(text.contains(step), "{text}");
    }
    let member = fleet.ok(&["plugin", "skills", "notes"]);
    let (_, review) = member.split_once("extension review: ").unwrap();
    let review = review.lines().next().unwrap().strip_suffix("declared");
    for (kind, id) in [
        ("project", project["id"].as_str().unwrap()),
        ("session", copy["id"].as_str().unwrap()),
    ] {
        assert!(
            text.contains(&format!("fleet {kind} plugins <{kind}>")),
            "{text}"
        );
        let shown = fleet.ok(&[kind, "plugins", id]);
        let stale = shown.lines().find(|line| line.contains("stale")).unwrap();
        let mode = stale.rsplit_once(':').unwrap().1;
        assert_eq!(mode, "tools_only");
        let review = format!("{}{mode}", review.unwrap());
        fleet.ok(&[kind, "plugins", id, "--enable-extension", &review]);
    }
    let text = list();
    assert!(!text.contains("Stale") && text.contains("tools_only"));
    assert!(!text.contains("declared"), "{text}");
    for (kind, id) in [("session", &copy["id"]), ("project", &project["id"])] {
        let id = id.as_str().unwrap();
        fleet.ok(&[kind, "plugins", id, "--disable-extension", "notes"]);
    }
    assert!(list().contains("No current extension approvals"));

    let declared = format!("{}declared", review.unwrap());
    for (kind, id) in [("session", session), ("project", project_id)] {
        fleet.ok(&[kind, "plugins", id, "--enable-extension", &declared]);
    }
    std::fs::write(
        dir.join("fleet-extension.toml"),
        "api='0.1'\ngrants=['tools','ui.session_panel']",
    )
    .unwrap();
    fleet.ok(&["plugin", "update", "notes"]);
    let member = fleet.json(&["plugin", "skills", "notes"]);
    let root = member["root"].as_str().unwrap();
    let wide = format!("notes:{root}:tools+ui.session_panel:declared");
    for (kind, id, choice, mode) in [
        ("session", session, 0, "stamped_tools_only"),
        ("project", project_id, 1, "stamped_declared"),
    ] {
        let read = || fleet.json(&[kind, "plugins", id]);
        let before = read();
        let refuse = |review: &str| {
            let mut args = vec![kind, "plugins", id, "--enable", "notes"];
            args.extend(["--enable-extension", review, "--json"]);
            let refused = fleet.output(&args);
            assert_eq!(refused.status.code(), Some(1));
            assert_eq!(refused.stdout, b"");
            let error: Value = serde_json::from_slice(&refused.stderr).unwrap();
            assert_eq!(error["code"], "invalid_request");
            assert_eq!(read(), before);
            error["message"].as_str().unwrap().to_owned()
        };
        let old = refuse(&format!("notes:{digest}:tools+ui.session_panel:declared"));
        assert!(old.contains("check the extension digest"), "{old}");
        assert!(!old.contains("--disable-extension"));
        let message = refuse(&wide);
        let commands: Vec<_> = message
            .lines()
            .filter(|line| line.starts_with("fleet "))
            .collect();
        assert_eq!(commands.len(), 2, "{message}");
        for command in commands[choice].split(" && ") {
            let args = command.strip_prefix("fleet ").unwrap();
            fleet.ok(&args.split_whitespace().collect::<Vec<_>>());
        }
        let after = read();
        let selection = after.get("selection").unwrap_or(&after);
        let approval = &selection["extensions"][0];
        assert_eq!(approval["mode"], mode);
        assert_eq!(approval["digest"], root);
        assert!(approval.get("stale").is_none());
    }

    let replacement = tempfile::tempdir().unwrap();
    copy_tree(dir, replacement.path());
    let added = fleet.json(&["plugin", "add", replacement.path().to_str().unwrap()]);
    assert_eq!(added["root"], root);
    let info = fleet.json(&["session", "plugins", session]);
    assert_eq!(info["selection"]["extensions"][0]["stale"], true);
}

#[test]
fn session_plugins_are_chosen_at_creation_toggled_and_applied_at_the_next_turn() {
    let fleet = Fleet::new();
    fleet.ok(&["plugin", "add", &plugin_fixture("plugins", "ud-perf")]);
    fleet.ok(&[
        "plugin",
        "add",
        &plugin_fixture("claude-plugins", "ud-canopy-data"),
    ]);
    let cwd = tempfile::tempdir().unwrap();
    let cwd_path = cwd.path().to_str().unwrap();

    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd_path,
        "--plugin",
        "ud-perf",
        "--disable-skill",
        "ud-perf:memory-audit",
    ]);
    let id = session["id"].as_str().unwrap().to_owned();

    // The selection as created.
    let info = fleet.json(&["session", "plugins", &id]);
    assert_eq!(info["selection"]["enabled"], serde_json::json!(["ud-perf"]));
    assert_eq!(
        info["selection"]["disabled_skills"],
        serde_json::json!([{"plugin": "ud-perf", "skill": "memory-audit"}])
    );
    assert_eq!(info["generation"], 0);
    assert_eq!(info["pending"], false);
    let supported = info["supported"].as_bool().expect("supported is reported");
    let text = fleet.ok(&["session", "plugins", &id]);
    for needle in ["enabled: ud-perf", "skills off: ud-perf:memory-audit"] {
        assert!(text.contains(needle), "{needle} missing from:\n{text}");
    }

    // One atomic patch: a second plugin on, the skill back on. It is
    // pending until a turn starts.
    let toggled = fleet.json(&[
        "session",
        "plugins",
        &id,
        "--enable",
        "ud-canopy-data",
        "--enable-skill",
        "ud-perf:memory-audit",
    ]);
    assert_eq!(
        names(&toggled["selection"]["enabled"]),
        ["ud-canopy-data", "ud-perf"]
    );
    assert_eq!(
        toggled["selection"]["disabled_skills"],
        serde_json::json!([])
    );
    assert_eq!(toggled["generation"], 1);
    assert_eq!(toggled["pending"], true, "applies at the next turn");
    let text = fleet.ok(&["session", "plugins", &id]);
    assert!(text.contains("pending: applies at the next turn"), "{text}");
    assert_eq!(text.contains("cannot load plugins"), !supported, "{text}");

    // The next turn settles it.
    assert_eq!(
        fleet.ok(&["session", "send", &id, "go", "--wait"]),
        "echo: go\n"
    );
    let settled = fleet.json(&["session", "plugins", &id]);
    assert_eq!(settled["pending"], false);
    assert_eq!(settled["generation"], 1);

    // Switch things off again; `--disable` keeps the skill choices.
    let off = fleet.json(&[
        "session",
        "plugins",
        &id,
        "--disable",
        "ud-canopy-data",
        "--disable-skill",
        "ud-perf:react-memory-patterns",
    ]);
    assert_eq!(names(&off["selection"]["enabled"]), ["ud-perf"]);
    assert_eq!(off["generation"], 2);

    // Replacing: `--only` keeps no skill choice, `--none` empties.
    let only = fleet.json(&[
        "session",
        "plugins",
        &id,
        "--only",
        "ud-canopy-data,ud-perf",
    ]);
    assert_eq!(
        names(&only["selection"]["enabled"]),
        ["ud-canopy-data", "ud-perf"]
    );
    assert_eq!(only["selection"]["disabled_skills"], serde_json::json!([]));
    let none = fleet.json(&["session", "plugins", &id, "--none"]);
    assert_eq!(none["selection"]["enabled"], serde_json::json!([]));
    // A no-op does not move the generation.
    let again = fleet.json(&["session", "plugins", &id, "--none"]);
    assert_eq!(again["generation"], none["generation"]);

    // Mistakes are refused with a pointed message.
    let unknown = fleet.output(&["session", "plugins", &id, "--enable", "nope"]);
    assert!(!unknown.status.success());
    assert!(
        String::from_utf8_lossy(&unknown.stderr).contains("unknown plugin `nope`"),
        "{}",
        String::from_utf8_lossy(&unknown.stderr)
    );
    let bad_skill = fleet.output(&["session", "plugins", &id, "--disable-skill", "ud-perf:zzz"]);
    assert!(!bad_skill.status.success());
    assert!(String::from_utf8_lossy(&bad_skill.stderr).contains("no skill, command or agent"));
    let bad_ref = fleet.output(&["session", "plugins", &id, "--disable-skill", "nocolon"]);
    assert_eq!(bad_ref.status.code(), Some(2), "a usage error");
    assert!(String::from_utf8_lossy(&bad_ref.stderr).contains("PLUGIN:SKILL"));
    let conflict = fleet.output(&["session", "plugins", &id, "--none", "--enable", "ud-perf"]);
    assert_eq!(conflict.status.code(), Some(2));
    let no_such_session = fleet.output(&["session", "plugins", "ses_00000000000000000000000000"]);
    assert!(!no_such_session.status.success());
}

#[test]
fn session_plugins_toggle_managed_mcp_servers_and_refuse_unknown_names() {
    let fleet = Fleet::new();
    fleet.ok(&["mcp-server", "add", "toggle-tools", "--command", "echo"]);
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();

    let enabled = fleet.json(&["session", "plugins", id, "--enable-mcp", "toggle-tools"]);
    assert_eq!(
        enabled["selection"]["mcp_servers"],
        serde_json::json!(["toggle-tools"])
    );
    assert_eq!(enabled["pending"], true);
    let text = fleet.ok(&["session", "plugins", id]);
    assert!(text.contains("managed MCP servers: toggle-tools"), "{text}");
    assert!(text.contains("pending: applies at the next turn"), "{text}");

    let replaced = fleet.json(&["session", "plugins", id, "--none"]);
    assert_eq!(replaced["selection"]["enabled"], serde_json::json!([]));
    assert_eq!(
        replaced["selection"]["mcp_servers"],
        serde_json::json!(["toggle-tools"]),
        "plugin-only replacements keep managed MCP choices"
    );

    let disabled = fleet.json(&["session", "plugins", id, "--disable-mcp", "toggle-tools"]);
    assert!(
        !disabled["selection"]["mcp_servers"]
            .as_array()
            .is_some_and(|servers| servers.contains(&serde_json::json!("toggle-tools"))),
        "{disabled}"
    );

    let unknown = fleet.fail(&["session", "plugins", id, "--enable-mcp", "ghost-tools"]);
    assert!(
        unknown.contains("unknown MCP server `ghost-tools`"),
        "{unknown}"
    );
}

/// Waits until `fleet session commands <id> --json` says the agent reported.
fn loaded_commands(fleet: &Fleet, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let set = fleet.json(&["session", "commands", id]);
        if set["loaded"] == true {
            return set;
        }
        assert!(Instant::now() < deadline, "the agent never reported: {set}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn session_commands_lists_what_the_agent_offers_with_its_plugins_laid_over_it() {
    let fleet = Fleet::new();
    fleet.ok(&["plugin", "add", &plugin_fixture("plugins", "ud-perf")]);
    let cwd = tempfile::tempdir().unwrap();
    let cwd_path = cwd.path().to_str().unwrap();
    let new_session = |agent: &str, dir: &str| -> String {
        fleet.json(&[
            "session",
            "new",
            "--harness",
            "fake",
            "--agent",
            agent,
            "--cwd",
            dir,
        ])["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    // The agent's own list, in `/` syntax: sorted, skills marked, hints shown.
    let id = new_session("fake:commands=1", cwd_path);
    let set = loaded_commands(&fleet, &id);
    assert_eq!(set["syntax"], "slash");
    assert_eq!(set["session"], id.as_str());
    let listed: Vec<&str> = set["commands"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(listed, ["compact", "init", "review"]);
    assert_eq!(set["commands"][2]["kind"], "skill");
    let text = fleet.ok(&["session", "commands", &id]);
    assert!(
        text.starts_with(&format!("3 skill(s) and command(s) of session {id}\n")),
        "{text}"
    );
    assert!(!text.contains("still discovering"), "{text}");
    for needle in [
        "/compact",
        "/init [path]",
        "/review",
        "skill",
        "command",
        "Review the current diff",
    ] {
        assert!(text.contains(needle), "{needle} missing from:\n{text}");
    }
    assert!(
        !text.contains('$'),
        "slash syntax has no dollar sign:\n{text}"
    );

    // A plugin switched on shows at once (the agent has not applied it), under
    // the name the agent will call it; switched off, it is gone.
    fleet.ok(&["session", "plugins", &id, "--enable", "ud-perf"]);
    let with_plugin = fleet.ok(&["session", "commands", &id]);
    for needle in ["/ud-perf:react-memory-patterns", "/ud-perf:memory-audit"] {
        assert!(
            with_plugin.contains(needle),
            "{needle} missing from:\n{with_plugin}"
        );
    }
    fleet.ok(&["session", "plugins", &id, "--disable", "ud-perf"]);
    assert!(!fleet.ok(&["session", "commands", &id]).contains("ud-perf:"));

    // Codex's syntax is the set's: `$name`, whatever the user types in a menu.
    let other = tempfile::tempdir().unwrap();
    let dollar = new_session("fake:commands=1,dollar=1", other.path().to_str().unwrap());
    assert_eq!(loaded_commands(&fleet, &dollar)["syntax"], "dollar");
    let text = fleet.ok(&["session", "commands", &dollar]);
    assert!(
        text.contains("$review") && text.contains("$init [path]"),
        "{text}"
    );
    assert!(!text.contains("/review"), "{text}");

    // An agent that has reported nothing says it is still discovering.
    let quiet_dir = tempfile::tempdir().unwrap();
    let quiet = new_session("fake", quiet_dir.path().to_str().unwrap());
    let text = fleet.ok(&["session", "commands", &quiet]);
    assert!(text.contains("0 skill(s) and command(s)"), "{text}");
    assert!(text.contains("(still discovering)"), "{text}");
    assert!(text.contains("no skills or commands yet"), "{text}");
    let json = fleet.json(&["session", "commands", &quiet]);
    assert_eq!(json["loaded"], false);
    assert_eq!(json["commands"], serde_json::json!([]));

    // Mistakes are refused.
    assert!(
        !fleet
            .output(&["session", "commands", "ses_00000000000000000000000000"])
            .status
            .success()
    );
    assert!(
        !fleet
            .output(&["session", "commands", "nope"])
            .status
            .success()
    );
}

#[test]
fn project_defaults_seed_new_sessions_unless_overridden() {
    let fleet = Fleet::new();
    fleet.ok(&["plugin", "add", &plugin_fixture("plugins", "ud-perf")]);
    fleet.ok(&[
        "plugin",
        "add",
        &plugin_fixture("claude-plugins", "ud-canopy-data"),
    ]);
    fleet.ok(&["mcp-server", "add", "default-tools", "--command", "echo"]);
    fleet.ok(&["mcp-server", "add", "override-tools-a", "--command", "echo"]);
    fleet.ok(&["mcp-server", "add", "override-tools-b", "--command", "echo"]);
    let repo = temp_repo();
    fleet.ok(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    fleet.ok(&["wt", "new", "demo", "--slug", "w1"]);
    let new_session = |extra: &[&str]| -> Value {
        let mut args = vec![
            "session",
            "new",
            "--harness",
            "fake",
            "--worktree",
            "demo/w1",
        ];
        args.extend_from_slice(extra);
        fleet.json(&args)
    };
    let plugins_of = |session: &Value| -> Value {
        fleet.json(&["session", "plugins", session["id"].as_str().unwrap()])
    };

    // No default yet.
    assert_eq!(
        fleet.json(&["project", "plugins", "demo"])["enabled"],
        serde_json::json!([])
    );
    assert_eq!(
        plugins_of(&new_session(&[]))["selection"]["enabled"],
        serde_json::json!([])
    );

    // Set the default; the human view says what new sessions get.
    let default = fleet.json(&[
        "project",
        "plugins",
        "demo",
        "--enable",
        "ud-perf",
        "--enable-mcp",
        "default-tools",
    ]);
    assert_eq!(default["enabled"], serde_json::json!(["ud-perf"]));
    assert_eq!(default["mcp_servers"], serde_json::json!(["default-tools"]));
    let text = fleet.ok(&["project", "plugins", "demo"]);
    assert!(
        text.contains("enabled: ud-perf")
            && text.contains("new sessions start with")
            && text.contains("managed MCP servers: default-tools"),
        "{text}"
    );

    // A session created now inherits it...
    let inherited = new_session(&[]);
    assert_eq!(
        plugins_of(&inherited)["selection"]["enabled"],
        serde_json::json!(["ud-perf"])
    );
    assert_eq!(
        plugins_of(&inherited)["selection"]["mcp_servers"],
        serde_json::json!(["default-tools"])
    );
    // ...with extra skills switched off on top of the default plugin list...
    let trimmed = new_session(&["--disable-skill", "ud-perf:memory-audit"]);
    let trimmed_info = plugins_of(&trimmed);
    assert_eq!(
        trimmed_info["selection"]["enabled"],
        serde_json::json!(["ud-perf"])
    );
    assert_eq!(
        trimmed_info["selection"]["disabled_skills"],
        serde_json::json!([{"plugin": "ud-perf", "skill": "memory-audit"}])
    );
    // ...or overridden entirely.
    assert_eq!(
        plugins_of(&new_session(&["--plugin", "ud-canopy-data"]))["selection"]["enabled"],
        serde_json::json!(["ud-canopy-data"])
    );
    assert_eq!(
        plugins_of(&new_session(&["--no-plugins"]))["selection"]["enabled"],
        serde_json::json!([])
    );
    let overridden = new_session(&[
        "--mcp-server",
        "override-tools-a",
        "--mcp-server",
        "override-tools-b",
    ]);
    assert_eq!(
        plugins_of(&overridden)["selection"]["mcp_servers"],
        serde_json::json!(["override-tools-a", "override-tools-b"])
    );
    assert_eq!(
        plugins_of(&overridden)["selection"]["enabled"],
        serde_json::json!(["ud-perf"]),
        "MCP overrides do not replace the plugin selection"
    );
    let unknown = fleet.fail(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        "demo/w1",
        "--mcp-server",
        "ghost-tools",
    ]);
    assert!(
        unknown.contains("unknown MCP server `ghost-tools`"),
        "{unknown}"
    );

    // Changing the default leaves existing sessions alone.
    let patched = fleet.json(&[
        "project",
        "plugins",
        "demo",
        "--enable",
        "ud-canopy-data",
        "--disable-skill",
        "ud-perf:memory-audit",
    ]);
    assert_eq!(names(&patched["enabled"]), ["ud-canopy-data", "ud-perf"]);
    assert_eq!(
        plugins_of(&inherited)["selection"]["enabled"],
        serde_json::json!(["ud-perf"])
    );
    let fresh = plugins_of(&new_session(&[]));
    assert_eq!(
        names(&fresh["selection"]["enabled"]),
        ["ud-canopy-data", "ud-perf"]
    );
    assert_eq!(
        fresh["selection"]["disabled_skills"],
        serde_json::json!([{"plugin": "ud-perf", "skill": "memory-audit"}])
    );
    let only = fleet.json(&["project", "plugins", "demo", "--only", "ud-perf"]);
    assert_eq!(only["enabled"], serde_json::json!(["ud-perf"]));
    assert_eq!(only["mcp_servers"], serde_json::json!(["default-tools"]));
    let none = fleet.json(&["project", "plugins", "demo", "--none"]);
    assert_eq!(none["enabled"], serde_json::json!([]));
    assert_eq!(none["mcp_servers"], serde_json::json!(["default-tools"]));

    // Removal shows the affected defaults and sessions, then scrubs both.
    let usage = fleet.ok(&["mcp-server", "rm", "default-tools"]);
    for needle in [
        "usage of MCP server `default-tools`",
        "project defaults:",
        "sessions:",
    ] {
        assert!(usage.contains(needle), "{needle} missing from:\n{usage}");
    }
    let after_remove = fleet.json(&["project", "plugins", "demo"]);
    assert!(
        !after_remove["mcp_servers"]
            .as_array()
            .is_some_and(|servers| servers.contains(&serde_json::json!("default-tools"))),
        "{after_remove}"
    );
    assert!(
        !plugins_of(&inherited)["selection"]["mcp_servers"]
            .as_array()
            .is_some_and(|servers| servers.contains(&serde_json::json!("default-tools"))),
        "the removed server is gone from an inherited session"
    );
    let json_removed = fleet.json(&["mcp-server", "rm", "override-tools-a"]);
    assert_eq!(json_removed["removed"], "override-tools-a");
    assert!(json_removed["usage"]["session_total"].as_u64().unwrap() >= 1);
    assert!(
        json_removed["usage"]["sessions"]
            .as_array()
            .is_some_and(|sessions| sessions.contains(&overridden["id"])),
        "{json_removed}"
    );
    assert!(
        !plugins_of(&overridden)["selection"]["mcp_servers"]
            .as_array()
            .is_some_and(|servers| servers.contains(&serde_json::json!("override-tools-a"))),
        "the removed server is gone from an explicitly overridden session"
    );

    // Removing a plugin scrubs it from defaults and sessions.
    fleet.ok(&["project", "plugins", "demo", "--enable", "ud-perf"]);
    fleet.ok(&["plugin", "rm", "ud-perf"]);
    assert_eq!(
        fleet.json(&["project", "plugins", "demo"])["enabled"],
        serde_json::json!([])
    );
    assert_eq!(
        plugins_of(&inherited)["selection"]["enabled"],
        serde_json::json!([]),
        "the removed plugin is gone from a session that had it"
    );
    let missing = fleet.output(&["project", "plugins", "nope"]);
    assert!(!missing.status.success());
}

#[test]
fn bench_procs_delegation_idle_and_worktrees_smoke() {
    let procs = bench(&[
        "procs",
        "--long",
        "20",
        "--churn",
        "40",
        "--concurrency",
        "4",
    ]);
    assert!(
        procs["sections"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["title"].as_str().unwrap().contains("kill"))
    );

    let delegation = bench(&[
        "delegation",
        "--shape",
        "wide",
        "--fan",
        "6",
        "--timeout-secs",
        "60",
    ]);
    assert_eq!(
        metric(&delegation, "wide", "delegations seen"),
        6.0,
        "{delegation}"
    );
    assert_eq!(metric(&delegation, "wide", "failed or stopped"), 0.0);

    let idle = bench(&["idle", "--parked", "10", "--live", "4", "--secs", "2"]);
    assert_eq!(metric(&idle, "population", "sessions created"), 14.0);
    assert_eq!(metric(&idle, "restart", "live after restart"), 0.0);

    let wt = bench(&[
        "worktrees",
        "--worktrees",
        "6",
        "--files",
        "5",
        "--storm-rounds",
        "1",
    ]);
    // Accepting connections is fast; the statuses of attached worktrees come
    // back by rescanning (they are not in the status snapshot).
    assert!(
        metric(&wt, "restart", "cold start: slowest of 3") < 5_000.0,
        "{wt}"
    );
}

#[test]
fn a_project_added_in_the_background_shows_its_state_until_it_is_ready() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    let added = fleet.json(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "bg",
        "--background",
    ]);
    // Answered before the mirror exists (or, if the clone was quick, ready).
    let id = added["id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let listed = fleet.json(&["project", "list"]);
        let project = &listed.as_array().unwrap()[0];
        assert_eq!(project["id"], id.as_str());
        if project.get("state").is_none() {
            // `ready` is not written: a project without a state is ready.
            assert_eq!(project["default_branch"], "main");
            break;
        }
        assert_eq!(project["state"]["state"], "preparing", "{project}");
        assert!(Instant::now() < deadline, "never became ready: {project}");
        std::thread::sleep(Duration::from_millis(50));
    }
    let table = fleet.ok(&["project", "list"]);
    assert!(
        table.contains("STATE") && table.contains("ready"),
        "{table}"
    );
    // Not failed, so nothing to retry.
    let refused = fleet.fail(&["project", "retry", "bg"]);
    assert!(refused.contains("not failed"), "{refused}");
    // The corrected branch is accepted by the command; the project is still
    // not failed, so the daemon says so.
    let refused = fleet.fail(&["project", "retry", "bg", "--branch", "develop"]);
    assert!(refused.contains("not failed"), "{refused}");
}

#[test]
fn a_project_from_a_url_can_be_seeded_from_a_local_clone() {
    let fleet = Fleet::new();
    let upstream = temp_repo();
    let url = format!("file://{}", upstream.path().display());
    let seed = tempfile::tempdir().unwrap();
    let seed_path = seed.path().canonicalize().unwrap();
    git(
        seed.path().parent().unwrap(),
        &["clone", "-q", &url, seed_path.to_str().unwrap()],
    );
    // The URL stops answering: only the seed can make this mirror.
    std::fs::remove_dir_all(upstream.path().join(".git")).unwrap();

    let added = fleet.json(&[
        "project",
        "add",
        &url,
        "--name",
        "seeded",
        "--seed-from",
        seed_path.to_str().unwrap(),
    ]);
    assert_eq!(added["default_branch"], "main", "{added}");
    assert_eq!(added["local_repo"], seed_path.to_str().unwrap(), "{added}");
    assert!(added.get("state").is_none(), "ready: {added}");

    // Seeds are for URLs: a local repository is mirrored directly.
    let local = temp_repo();
    let refused = fleet.fail(&[
        "project",
        "add",
        local.path().to_str().unwrap(),
        "--seed-from",
        seed_path.to_str().unwrap(),
    ]);
    assert!(
        refused.contains("--seed-from only applies to a URL"),
        "{refused}"
    );
}

#[test]
fn a_seed_that_cannot_be_used_is_reported_and_the_url_is_cloned() {
    let fleet = Fleet::new();
    let upstream = temp_repo();
    let url = format!("file://{}", upstream.path().display());
    // Another repository: its history shares nothing with the URL's.
    let elsewhere = tempfile::tempdir().unwrap();
    git(elsewhere.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(
        elsewhere.path().join("OTHER.md"),
        "not the same repository\n",
    )
    .unwrap();
    git(elsewhere.path(), &["add", "."]);
    git(elsewhere.path(), &["commit", "-q", "-m", "other"]);

    let out = fleet.output(&[
        "project",
        "add",
        &url,
        "--name",
        "fallback",
        "--seed-from",
        elsewhere.path().to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("could not be used"), "{stderr}");
    let listed = fleet.json(&["project", "list"]);
    let project = &listed.as_array().unwrap()[0];
    assert_eq!(project["name"], "fallback");
    assert_eq!(project["default_branch"], "main");
    assert!(project.get("local_repo").is_none(), "{project}");
}

#[test]
fn session_auth_switch_resolves_profiles_and_resumes_the_same_conversation() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let profile = fleet.json(&[
        "endpoint",
        "add",
        "session-auth",
        "--api",
        "anthropic",
        "--url",
        "http://127.0.0.1:1",
    ]);
    let endpoint = profile["profile"]["id"].as_str().unwrap();
    let created = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--endpoint",
        "session-auth",
        "--model",
        "fake-fast",
    ]);
    let id = created["id"].as_str().unwrap();
    assert_eq!(created["endpoint"], endpoint);
    let native = created["native"].clone();
    assert!(fleet.ok(&["session", "show", id]).contains(endpoint));

    // Names and ids resolve to the current selection without restarting it.
    for profile in ["session-auth", endpoint] {
        let unchanged = fleet.json(&["session", "set", id, "--endpoint", profile]);
        assert_eq!(unchanged["state"]["state"], "idle", "{unchanged}");
        assert_eq!(unchanged["endpoint"], endpoint);
    }
    let error = fleet.fail(&["session", "set", id, "--endpoint", "missing-profile"]);
    assert!(error.contains("no endpoint profile"), "{error}");
    let error = fleet.fail(&[
        "session",
        "set",
        id,
        "--no-endpoint",
        "--model",
        "fake-deep",
    ]);
    assert!(error.contains("cannot be used"), "{error}");
    let unchanged = fleet.json(&["session", "show", id]);
    assert_eq!(unchanged["model"], "fake-fast");
    assert_eq!(unchanged["endpoint"], endpoint);

    let switched = fleet.json(&["session", "set", id, "--no-endpoint"]);
    assert!(switched["endpoint"].is_null(), "{switched}");
    assert_eq!(switched["state"]["state"], "parked", "{switched}");
    assert_eq!(switched["native"], native);
    let repeated = fleet.ok(&["session", "set", id, "--no-endpoint"]);
    assert!(repeated.contains("native sign-in"), "{repeated}");
    assert!(
        fleet
            .ok(&["session", "show", id])
            .contains("native sign-in")
    );
    fleet.ok(&[
        "session",
        "send",
        id,
        "continue after auth switch",
        "--wait",
    ]);
    let resumed = fleet.json(&["session", "show", id]);
    assert_eq!(resumed["state"]["state"], "idle");
    assert!(resumed["endpoint"].is_null());
    assert_eq!(resumed["native"], native);
}

#[test]
fn picking_a_gemini_route_warns_on_stderr_without_changing_json() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let gemini = fleet.json(&[
        "endpoint",
        "add",
        "gemini-test",
        "--api",
        "gemini",
        "--url",
        "http://127.0.0.1:1",
    ]);
    let gemini_id = gemini["profile"]["id"].as_str().unwrap();

    for (route_args, expected) in [
        (&["--endpoint", "gemini-test"][..], Some(gemini_id)),
        (&["--no-endpoint"][..], None),
    ] {
        let mut args = vec![
            "session",
            "new",
            "--harness",
            "fake",
            "--cwd",
            cwd.path().to_str().unwrap(),
            "--json",
        ];
        args.extend_from_slice(route_args);
        let out = fleet.output(&args);
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(out.status.success(), "{stderr}");
        let session: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(session["endpoint"].as_str(), expected);
        assert_eq!(
            stderr.matches("Google account risk.").count(),
            usize::from(expected.is_some()),
            "{stderr}"
        );

        if expected.is_some() {
            for disclosure in [
                "account_proxy in config.toml opts you in for the whole daemon",
                "An Antigravity root session an agent creates uses that default",
                "--no-endpoint opts a session and all its Antigravity delegates out",
                "already-running descendants keep their route until they end or you stop them",
            ] {
                assert!(
                    stderr.contains(disclosure),
                    "missing {disclosure}: {stderr}"
                );
            }
            let id = session["id"].as_str().unwrap();
            let out = fleet.output(&["session", "set", id, "--endpoint", gemini_id]);
            let stderr = String::from_utf8(out.stderr).unwrap();
            assert!(out.status.success(), "{stderr}");
            assert_eq!(
                stderr.matches("Google account risk.").count(),
                1,
                "{stderr}"
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_routes_emit_the_expected_disclosure() {
    use fleet_core::endpoint::EndpointApi;
    use fleet_core::model::{HarnessKind, HarnessRef};
    use fleet_protocol::{CreateSession, EndpointInfo, RequestBody, ResponseBody};

    let harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("antigravity".into()),
    };
    let profile: EndpointInfo = serde_json::from_value(serde_json::json!({
        "profile": {
            "id": fleet_core::EndpointId::new(),
            "name": "test-proxy",
            "api": "gemini",
            "base_url": "http://127.0.0.1:1"
        },
        "source": "config",
        "default_for_agents": [harness],
        "connection": "test-proxy"
    }))
    .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let mut explicit = profile.clone();
    explicit.profile.id = fleet_core::EndpointId::new();
    explicit.profile.name = "explicit-gemini".into();
    explicit.default_for_agents.clear();
    explicit.connection = None;
    for (named_agent, explicit_route, opt_out) in [
        (true, None, false),
        (false, None, false),
        (
            true,
            Some(("http://proxy.example/", "http://proxy.example/v1", true)),
            false,
        ),
        (
            true,
            Some(("HTTP://PROXY.Example", "http://proxy.example/v1", true)),
            false,
        ),
        (
            true,
            Some(("http://proxy.example:80", "http://proxy.example/v1", true)),
            false,
        ),
        (
            true,
            Some((
                "https://proxy.example",
                "https://proxy.example:443/v1",
                true,
            )),
            false,
        ),
        (
            true,
            Some((
                "https://proxy.example:80",
                "https://proxy.example/v1",
                false,
            )),
            false,
        ),
        (true, None, true),
    ] {
        let mut harness = harness.clone();
        let mut args = vec![
            "--json",
            "session",
            "new",
            "--harness",
            "acp",
            "--cwd",
            cwd.path().to_str().unwrap(),
        ];
        if named_agent {
            args.extend(["--agent", "antigravity"]);
        } else {
            harness.agent = None;
        }
        if let Some((endpoint_url, _, _)) = explicit_route {
            explicit.profile.base_url = endpoint_url.into();
            args.extend(["--endpoint", "explicit-gemini"]);
        }
        let mut script = Vec::new();
        if opt_out {
            args.push("--no-endpoint");
        } else {
            let mut default = profile.clone();
            if let Some((_, derived_url, _)) = explicit_route {
                default.profile.api = EndpointApi::OpenAiChat;
                default.profile.base_url = derived_url.into();
                default.default_for_agents.clear();
            } else {
                default
                    .default_for_agents
                    .push(HarnessRef::new(HarnessKind::Acp));
            }
            script.push((
                RequestBody::ListEndpoints,
                serde_json::json!({"ok": ResponseBody::Endpoints(vec![default, explicit.clone()])}),
            ));
        }
        let request: CreateSession = serde_json::from_value(serde_json::json!({
            "harness": harness,
            "cwd": cwd.path(),
            "disabled_skills": [],
            "no_endpoint": opt_out,
            "endpoint": explicit_route.map(|_| explicit.profile.id),
        }))
        .unwrap();
        script.push((
            RequestBody::CreateSession(request),
            serde_json::json!({"err": {"code": "unavailable", "message": "test create rejected"}}),
        ));
        let out = run_scripted_cli(&args, script).await;
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(out.stdout.is_empty(), "{:?}", out.stdout);
        assert_eq!(
            stderr.matches("Google account risk.").count(),
            usize::from(!opt_out)
        );
        assert!(stderr.contains("test create rejected"));
        assert_eq!(
            stderr.contains("points at a configured CLIProxyAPI URL"),
            explicit_route.is_some_and(|(_, _, matches)| matches),
            "{explicit_route:?}: {stderr}"
        );
    }
}

#[cfg(unix)]
async fn check_implicit_acp_disclosure(
    named_agent: Option<&str>,
    mut script: Vec<(fleet_protocol::RequestBody, Value)>,
    want_warning: bool,
) {
    use fleet_protocol::RequestBody;

    let cwd = tempfile::tempdir().unwrap();
    let mut args = vec!["--json", "session", "new", "--harness", "acp", "--cwd"];
    args.push(cwd.path().to_str().unwrap());
    if let Some(agent) = named_agent {
        args.extend(["--agent", agent]);
    }
    let request = serde_json::from_value(serde_json::json!({
        "harness": {"kind": "acp", "agent": named_agent},
        "cwd": cwd.path(),
        "disabled_skills": [],
    }))
    .unwrap();
    script.push((
        RequestBody::CreateSession(request),
        serde_json::json!({"err": {"code": "unavailable", "message": "test create rejected"}}),
    ));
    let out = run_scripted_cli(&args, script).await;
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert_eq!(out.stdout.as_slice(), b"");
    assert!(stderr.contains("test create rejected"), "{stderr}");
    assert_eq!(
        stderr.matches("Google account risk.").count(),
        usize::from(want_warning),
        "{stderr}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_legacy_endpoints_resolve_the_daemon_default_agent() {
    use fleet_protocol::RequestBody;

    let endpoints = serde_json::json!({"ok": {"type": "endpoints", "data": [{
        "profile": {
            "id": fleet_core::EndpointId::new(),
            "name": "test-proxy",
            "api": "gemini",
            "base_url": "http://127.0.0.1:1"
        },
        "source": "config",
        "default_for_agents": [{"kind": "acp", "agent": "antigravity"}]
    }]}});
    for default_agent in ["antigravity", "claude-acp"] {
        let harnesses = serde_json::json!({"ok": {"type": "harnesses", "data": [{
            "kind": "acp",
            "default_agent": default_agent,
            "capabilities": fleet_core::Capabilities::default()
        }]}});
        check_implicit_acp_disclosure(
            None,
            vec![
                (RequestBody::ListEndpoints, endpoints.clone()),
                (RequestBody::ListHarnesses, harnesses),
            ],
            default_agent == "antigravity",
        )
        .await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_endpoint_lookup_failure_still_discloses_risk() {
    use fleet_protocol::RequestBody;

    for agent in [None, Some("antigravity")] {
        check_implicit_acp_disclosure(
            agent,
            vec![(
                RequestBody::ListEndpoints,
                serde_json::json!({"err": {"code": "internal", "message": "test list failed"}}),
            )],
            true,
        )
        .await;
    }
}

#[test]
fn effort_and_model_are_chosen_at_creation_and_changed_with_session_set() {
    let fleet = Fleet::new();
    let repo = temp_repo();
    fleet.ok(&[
        "project",
        "add",
        repo.path().to_str().unwrap(),
        "--name",
        "demo",
    ]);
    fleet.ok(&["wt", "new", "demo", "--slug", "w1"]);
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--worktree",
        "demo/w1",
        "--model",
        "fake-fast",
        "--effort",
        "low",
    ]);
    assert_eq!(session["model"], "fake-fast");
    assert_eq!(session["reasoning_effort"], "low");
    let id = session["id"].as_str().unwrap().to_owned();

    let set = fleet.json(&[
        "session",
        "set",
        &id,
        "--model",
        "fake-deep",
        "--effort",
        "high",
    ]);
    assert_eq!(set["model"], "fake-deep");
    assert_eq!(set["reasoning_effort"], "high");
    let shown = fleet.ok(&["session", "show", &id]);
    assert!(
        shown.contains("fake-deep") && shown.contains("high"),
        "{shown}"
    );

    // `default` resets one and leaves the other.
    let reset = fleet.json(&["session", "set", &id, "--effort", "default"]);
    assert_eq!(reset["model"], "fake-deep");
    assert!(reset.get("reasoning_effort").is_none(), "{reset}");
    let said = fleet.ok(&["session", "set", &id, "--model", "default"]);
    assert!(said.contains("model default"), "{said}");

    // At least one of the two is required.
    let usage = fleet.fail(&["session", "set", &id]);
    assert!(
        usage.contains("--model") || usage.contains("required"),
        "{usage}"
    );

    // The catalog the choices come from.
    let harnesses = fleet.json(&["harnesses"]);
    let fake = harnesses
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["kind"] == "fake")
        .unwrap();
    assert_eq!(fake["capabilities"]["reasoning_effort"], true);
    let models: Vec<&str> = fake["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(models, ["fake-fast", "fake-deep"]);
    let table = fleet.ok(&["harnesses"]);
    assert!(
        table.contains("MODELS") && table.contains("fake-deep"),
        "{table}"
    );
}

#[test]
fn an_idle_session_with_background_work_says_so_in_list_show_and_tree() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let root = session["id"].as_str().unwrap().to_owned();

    // The agent starts a shell job in the background, and delegates to a
    // helper that does too (the fake harness reports what `!background`
    // lines say).
    let helper = serde_json::json!({
        "prompt": "help\n!background agent Audit the parser",
        "description": "helper",
    });
    fleet.ok(&[
        "session",
        "send",
        &root,
        &format!("go\n!background shell GATE_TOKEN=s3cret ./gate.sh --watch\n!tool fleet_delegate {helper}"),
        "--wait",
    ]);

    // The table says "idle+bg", not "idle".
    let start = Instant::now();
    let table = loop {
        let table = fleet.ok(&["session", "list"]);
        let line = table.lines().find(|l| l.starts_with(&root)).unwrap_or("");
        if line.contains("idle+bg") {
            break table;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "never idle+bg:\n{table}"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    assert!(table.contains("STATE"), "{table}");

    // --json carries the list, with the secret masked.
    let sessions = fleet.json(&["session", "list"]);
    let row = sessions
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == root.as_str())
        .unwrap();
    assert_eq!(row["state"]["state"], "idle");
    assert_eq!(row["background"][0]["kind"], "shell");
    assert_eq!(
        row["background"][0]["description"],
        "GATE_TOKEN=<redacted> ./gate.sh --watch"
    );

    // show lists the tasks.
    let shown = fleet.ok(&["session", "show", &root]);
    assert!(shown.contains("idle+bg"), "{shown}");
    assert!(shown.contains("1 running in the background"), "{shown}");
    assert!(
        shown.contains("shell") && shown.contains("GATE_TOKEN=<redacted> ./gate.sh --watch"),
        "{shown}"
    );
    assert!(!shown.contains("s3cret"), "{shown}");

    // The tree shows the root's tasks and the helper's.
    let start = Instant::now();
    let tree = loop {
        let tree = fleet.ok(&["session", "tree", &root]);
        if tree.contains("Audit the parser") {
            break tree;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "the helper's task never showed:\n{tree}"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let first = tree.lines().next().unwrap();
    assert!(
        first.starts_with(&root) && first.contains("idle+bg"),
        "{tree}"
    );
    assert!(
        tree.lines().any(|l| l.starts_with("   bg shell")),
        "the root's task: {tree}"
    );
    assert!(
        tree.lines()
            .any(|l| l.contains("bg agent") && l.contains("Audit the parser")),
        "the helper's task: {tree}"
    );
    let nested = fleet.json(&["session", "tree", &root]);
    assert_eq!(nested[0]["background"][0]["kind"], "agent");

    // The work ends: plain "idle" again, and no block in show.
    fleet.ok(&["session", "send", &root, "!background clear", "--wait"]);
    let start = Instant::now();
    loop {
        let table = fleet.ok(&["session", "list"]);
        let line = table.lines().find(|l| l.starts_with(&root)).unwrap_or("");
        if !line.contains("+bg") {
            assert!(line.contains("idle"), "{line}");
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "still +bg:\n{table}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let shown = fleet.ok(&["session", "show", &root]);
    assert!(!shown.contains("background"), "{shown}");
    assert!(!fleet.json(&["session", "show", &root])["background"].is_array());
}

#[test]
fn a_plan_mode_turn_prints_the_plan_it_proposed_when_waiting() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let cwd = cwd.path().to_str().unwrap();
    let out = fleet.output(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:plan=1",
        "--mode",
        "plan",
        "--cwd",
        cwd,
        "--prompt",
        "plan it\n!plan \"# Clamp retry backoff\\n\\n1. Clamp it\"",
        "--wait",
    ]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(stderr.contains("proposed plan [req_"), "{stderr}");
    assert!(stderr.contains("  | # Clamp retry backoff"), "{stderr}");
    assert!(stderr.contains("implement"), "{stderr}");
    // Listed as needing the user, and in the result line of --json.
    let list = fleet.ok(&["session", "list"]);
    assert!(list.contains("idle+plan"), "{list}");
    let id = fleet.json(&["session", "list"])[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let out = fleet.output(&[
        "session",
        "send",
        &id,
        "again\n!plan \"# Second\"",
        "--wait",
        "--json",
    ]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}");
    let last: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(last["type"], "result");
    assert_eq!(
        last["pending_approvals"][0]["subject"]["plan"], "# Second",
        "{last}"
    );
}

// ---- `fleet proxy` ----

/// A fake `CLIProxyAPI` on 127.0.0.1: answers every request with `status` and
/// `body` (and `x-cpa-version`), counting the requests it saw.
struct FakeCpa {
    port: u16,
    requests: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl FakeCpa {
    fn start(status: &'static str, body: &'static str) -> Self {
        use std::io::{Read as _, Write as _};
        use std::sync::atomic::Ordering;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = requests.clone();
        // Detached on purpose: it ends with the test process.
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut head = Vec::new();
                let mut byte = [0_u8; 1];
                while !head.ends_with(b"\r\n\r\n") {
                    match stream.read(&mut byte) {
                        Ok(1) => head.push(byte[0]),
                        _ => break,
                    }
                }
                if head.is_empty() {
                    continue;
                }
                seen.fetch_add(1, Ordering::SeqCst);
                let reply = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                     x-cpa-version: 8.0.27\r\ncontent-length: {}\r\n\
                     connection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(reply.as_bytes());
            }
        });
        Self { port, requests }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn seen(&self) -> usize {
        self.requests.load(std::sync::atomic::Ordering::SeqCst)
    }
}

const FAKE_MODELS: &str = r#"{"object":"list","data":[{"id":"claude-sonnet-4-5","owned_by":"anthropic"},{"id":"gpt-5","owned_by":"openai"}]}"#;

#[test]
fn proxy_set_refuses_a_key_that_is_not_a_reference_without_echoing_it() {
    let fleet = Fleet::new();
    let out = fleet.output(&[
        "proxy",
        "set",
        "--url",
        "http://127.0.0.1:1",
        "--key-ref",
        "sk-supersecret",
    ]);
    assert!(!out.status.success());
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!all.contains("sk-supersecret"), "{all}");
    assert!(all.contains("--key-ref takes a reference"), "{all}");
    // Refused before the daemon was contacted: none was started for it.
    assert!(fleet.daemon_pid().is_none());
}

#[test]
fn proxy_show_with_nothing_saved_says_so_and_json_is_null() {
    let fleet = Fleet::new();
    let text = fleet.ok(&["proxy", "show"]);
    assert!(text.contains("fleet proxy set --url"), "{text}");
    assert_eq!(fleet.ok(&["proxy"]), text, "bare `proxy` is `show`");
    assert_eq!(fleet.ok(&["proxy", "show", "--json"]).trim(), "null");
    assert!(fleet.json(&["proxy", "show"]).is_null());
}

#[test]
fn proxy_round_trip_against_a_fake_cpa() {
    let cpa = FakeCpa::start("200 OK", FAKE_MODELS);
    let fleet = Fleet::new();

    let said = fleet.ok(&["proxy", "set", "--url", &cpa.url()]);
    assert!(said.contains("saved account proxy"), "{said}");
    assert!(said.contains("models: 2"), "{said}");
    assert!(said.contains("claude-sonnet-4-5"), "{said}");
    assert!(said.contains("8.0.27"), "{said}");

    let shown = fleet.json(&["proxy", "show"]);
    assert_eq!(shown["url"], cpa.url());
    assert_eq!(shown["source"], "store");
    assert_eq!(shown["check"]["ok"], true);

    let human = fleet.ok(&["proxy", "show"]);
    assert!(human.contains("key: none"), "{human}");
    assert!(human.contains("source: stored"), "{human}");

    let listed = fleet.ok(&["endpoint", "ls"]);
    for name in ["cpa-claude", "cpa-codex", "cpa-chat"] {
        assert!(listed.contains(name), "{name} missing:\n{listed}");
    }
    let rows = fleet.json(&["endpoint", "ls"]);
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .any(|e| e["connection"].is_string()),
        "{rows}"
    );

    let tested = fleet.ok(&["proxy", "test"]);
    assert!(tested.contains("check: ok"), "{tested}");

    assert!(fleet.ok(&["proxy", "rm"]).contains("removed"));
    assert!(fleet.json(&["proxy", "show"]).is_null());
    assert!(fleet.ok(&["proxy", "show"]).contains("no account proxy"));
}

#[test]
fn proxy_set_with_a_rejected_key_fails_saves_nothing_and_asks_once() {
    let cpa = FakeCpa::start("401 Unauthorized", r#"{"error":"Invalid API key"}"#);
    let fleet = Fleet::new();
    // The daemon resolves the reference, so the variable must be in its
    // environment: the first command starts it, and it inherits this one's.
    let with_key = |args: &[&str]| {
        fleet
            .cmd(args)
            .env("FLEET_TEST_CPA_KEY", "sk-fake-not-a-real-key")
            .output()
            .expect("run fleet")
    };
    assert!(with_key(&["status"]).status.success());

    let out = with_key(&[
        "proxy",
        "set",
        "--url",
        &cpa.url(),
        "--key-ref",
        "env:FLEET_TEST_CPA_KEY",
    ]);
    assert_eq!(out.status.code(), Some(1));
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(all.contains("unauthorized"), "{all}");
    assert!(all.contains("nothing was saved"), "{all}");
    assert!(!all.contains("sk-fake-not-a-real-key"), "{all}");
    assert_eq!(cpa.seen(), 1, "a rejected key is asked about once");
    assert!(fleet.json(&["proxy", "show"]).is_null());
    assert_eq!(cpa.seen(), 1, "show never probes");
}

#[test]
fn project_set_source_keeps_the_project_worktree_and_local_repository() {
    let fleet = Fleet::new_as_person();
    let repo = temp_repo();
    let local = repo.path().canonicalize().unwrap();
    git(&local, &["branch", "old-only"]);
    let remote_dir = tempfile::tempdir().unwrap();
    let remote = remote_dir.path().join("remote.git");
    git(
        repo.path(),
        &[
            "clone",
            "--bare",
            "-q",
            local.to_str().unwrap(),
            remote.to_str().unwrap(),
        ],
    );
    let url = format!("file://{}", remote.display());
    git(repo.path(), &["remote", "add", "origin", &url]);
    let added = fleet.json(&[
        "project",
        "add",
        local.to_str().unwrap(),
        "--name",
        "switchable",
    ]);
    let wt = fleet.json(&["wt", "new", "switchable", "--slug", "keep"]);
    let updated = fleet.json(&["project", "set", "switchable", "--source", &url]);
    assert_eq!(updated["id"], added["id"]);
    assert_eq!(updated["source"]["kind"], "remote", "{updated}");
    assert_eq!(updated["source"]["url"], url);
    assert_eq!(updated["local_repo"], local.to_str().unwrap());
    assert_eq!(
        fleet.json(&["wt", "list"])[0]["worktree"]["id"],
        wt["worktree"]["id"]
    );
    assert!(
        fleet
            .ok(&["project", "set", "switchable", "--source", &url])
            .contains("source:")
    );
    fleet.json(&["project", "set-repo", "switchable", local.to_str().unwrap()]);
    assert!(
        fleet
            .fail(&["project", "set", "switchable"])
            .contains("--source")
    );
    assert!(
        parse_failure(&[
            "project",
            "set",
            "switchable",
            "--warm-pool",
            "none",
            "--allow-unrelated-history"
        ])
        .contains("--source")
    );
    let help = fleet.ok(&["project", "set", "--help"]);
    assert!(help.contains("--allow-unrelated-history"));
    let help = help.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(help.contains("person only"));
    assert!(help.contains("Fleet does not rebase or merge existing worktrees"));
    assert!(help.contains("Do not push old worktree branches to the new source"));

    let project_id = added["id"].as_str().unwrap();
    let mirror = fleet
        .home
        .path()
        .join("repos")
        .join(format!("{project_id}.git"));
    let worktree = Path::new(wt["worktree"]["path"].as_str().unwrap());
    let git_value = |dir: &Path, args: &[&str]| {
        let out = Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {:?}", out.stderr);
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    };
    std::fs::write(worktree.join("old-work.txt"), "keep this commit\n").unwrap();
    git(worktree, &["add", "old-work.txt"]);
    git(worktree, &["commit", "-qm", "keep old work"]);
    let old_branch = git_value(worktree, &["symbolic-ref", "HEAD"]);
    let old_head = git_value(worktree, &["rev-parse", "HEAD"]);
    let old_refs = git_value(&mirror, &["for-each-ref"]);
    assert!(old_refs.contains("refs/remotes/origin/old-only"));
    std::fs::write(worktree.join("untracked.txt"), "keep this line\n").unwrap();

    let fresh = tempfile::tempdir().unwrap();
    git(fresh.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(fresh.path().join("README.md"), "new source\n").unwrap();
    git(fresh.path(), &["add", "README.md"]);
    git(fresh.path(), &["commit", "-qm", "new root"]);
    let fresh_head = git_value(fresh.path(), &["rev-parse", "HEAD"]);
    let fresh_url = format!("file://{}", fresh.path().display());
    let args = ["project", "set", "switchable", "--source", &fresh_url];
    let error = fleet.fail(&args);
    assert!(error.contains(
        "source is a different repository: its default branch shares no history with this project's default branch"
    ), "{error}");
    assert_eq!(git_value(&mirror, &["remote", "get-url", "origin"]), url);
    assert_eq!(git_value(&mirror, &["for-each-ref"]), old_refs);
    assert_eq!(
        fleet.json(&["project", "list"])[0]["source"],
        updated["source"]
    );

    let output =
        fleet.output(&[args.as_slice(), &["--allow-unrelated-history", "--json"]].concat());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    assert!(stderr.contains("Fleet did not rebase or merge existing worktrees"));
    assert!(stderr.contains("Do not push old worktree branches to the new source"));
    let moved: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(moved["id"], added["id"]);
    assert_eq!(moved["local_repo"], added["local_repo"]);
    assert_eq!(moved["source"]["url"], fresh_url);
    assert_eq!(
        git_value(&mirror, &["remote", "get-url", "origin"]),
        fresh_url
    );
    assert_eq!(
        git_value(&mirror, &["rev-parse", "refs/remotes/origin/main"]),
        fresh_head
    );
    assert!(!git_value(&mirror, &["for-each-ref"]).contains("refs/remotes/origin/old-only"));
    assert_eq!(git_value(worktree, &["rev-parse", "HEAD"]), old_head);
    assert_eq!(git_value(worktree, &["symbolic-ref", "HEAD"]), old_branch);
    let audit_seen = std::fs::read_dir(fleet.home.path().join("logs"))
        .unwrap()
        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
        .any(|log| {
            log.lines().any(|line| {
                line.contains("fleet::audit: project source changed")
                    && line.contains(&format!("project={project_id}"))
                    && line.contains("caller=\"person\"")
                    && !line.contains(&fresh_url)
            })
        });
    assert!(
        audit_seen,
        "missing source change audit entry without the URL"
    );

    fleet.ok(&["wt", "refresh", "switchable/keep"]);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let shown = fleet.json(&["wt", "show", "switchable/keep"]);
        assert_eq!(shown["worktree"]["id"], wt["worktree"]["id"]);
        let diff = &shown["status"]["diff"];
        let provenance = &shown["diff_provenance"];
        if provenance["cached_base_oid"] == fresh_head
            && provenance["cached_head"] == old_head
            && diff["uncommitted"]["added"] == 1
        {
            assert_eq!(
                diff["committed"],
                serde_json::json!({"added": 0, "removed": 0, "files": 0})
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "diff stats never refreshed: {shown}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

/// A turn that failed or was interrupted is visible to someone who was not
/// watching: in the transcript where it happened, and on `show` and `list`.
/// (The report that started this: three prompts sent to a session whose turns
/// had all failed with a 401, because nothing after the fact said so.)
#[test]
fn a_failed_turn_is_visible_in_transcript_show_and_list_after_the_fact() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap().to_owned();
    // No turn has ended yet: nothing to say.
    let text = fleet.ok(&["session", "show", &id]);
    assert!(!text.contains("last turn"), "{text}");

    let reason = "workspace routing discovery unauthorized (401)";
    let prompt = format!("hello\n!notice error error {reason}\n!fail {reason}");
    // `--wait` returns when the turn ends (and fails): the event waited for.
    let waited = fleet.output(&["session", "send", &id, &prompt, "--wait"]);
    assert!(!waited.status.success(), "a failed turn exits nonzero");
    assert!(
        String::from_utf8_lossy(&waited.stderr).contains(&format!("failed: {reason}")),
        "{}",
        String::from_utf8_lossy(&waited.stderr)
    );

    // The transcript ends with the reason, once (the notice and the failure
    // said the same thing), in text and in --json.
    let text = fleet.ok(&["session", "transcript", &id]);
    let last = text
        .lines()
        .find(|line| line.starts_with("turn failed:"))
        .unwrap();
    assert_eq!(last, format!("turn failed: {reason}"), "{text}");
    assert!(
        !text.lines().any(|l| l.starts_with("error")),
        "no second row: {text}"
    );
    let all = fleet.ok(&["session", "transcript", &id, "--all"]);
    assert!(
        all.lines()
            .any(|line| line == format!("turn failed: {reason}")),
        "{all}"
    );
    let items = fleet.json(&["session", "transcript", &id]);
    let end = items
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["body"]["type"] == "turn_end")
        .unwrap();
    assert_eq!(end["body"]["type"], "turn_end");
    assert_eq!(end["body"]["outcome"], "failed");
    assert_eq!(end["body"]["message"], reason);
    assert_eq!(end["body"]["retryable"], false);

    // show: the state is still idle, and it says the last turn failed.
    let text = fleet.ok(&["session", "show", &id]);
    let row = text
        .lines()
        .find(|l| l.starts_with("last turn"))
        .unwrap_or_else(|| panic!("no last turn row:\n{text}"));
    assert!(
        row.contains(&format!("failed: {reason} (")) && row.ends_with(" ago)"),
        "{row}"
    );
    assert!(
        text.lines()
            .any(|l| l.starts_with("state") && l.contains("idle")),
        "{text}"
    );
    let shown = fleet.json(&["session", "show", &id]);
    assert_eq!(shown["last_turn"]["outcome"]["outcome"], "failed");
    assert_eq!(shown["last_turn"]["outcome"]["message"], reason);

    // list: a compact column.
    let text = fleet.ok(&["session", "list"]);
    let header = text.lines().next().unwrap();
    let column = header.find("LAST TURN").expect("a LAST TURN column");
    let line = text.lines().find(|l| l.starts_with(&id)).unwrap();
    assert_eq!(
        line[column..].split_whitespace().next(),
        Some("failed"),
        "{text}"
    );

    // An interrupted turn is kept too, and a later success replaces the row.
    fleet.output(&["session", "send", &id, "again\n!interrupt", "--wait"]);
    let text = fleet.ok(&["session", "transcript", &id]);
    assert!(
        text.lines().any(|line| line == "turn interrupted"),
        "{text}"
    );
    let text = fleet.ok(&["session", "show", &id]);
    assert!(
        text.lines()
            .any(|l| l.starts_with("last turn") && l.contains("interrupted (")),
        "{text}"
    );
    let reply = fleet.ok(&["session", "send", &id, "fine", "--wait"]);
    assert_eq!(reply, "echo: fine\n");
    let text = fleet.ok(&["session", "show", &id]);
    assert!(
        text.lines()
            .any(|l| l.starts_with("last turn") && l.contains("completed (")),
        "{text}"
    );
    // Both earlier rows are still where they happened.
    let all = fleet.ok(&["session", "transcript", &id, "--all"]);
    assert!(all.contains(&format!("turn failed: {reason}")) && all.contains("turn interrupted"));
}

/// Count a missing process or a zombie with parent PID 1 as exited.
/// PID 1 reaps the zombie. Do not accept zombies with other parents.
/// Do not accept a failed `ps` query as proof of exit.
fn has_exited(pid: rustix::process::Pid) -> bool {
    if rustix::process::test_kill_process(pid).is_err() {
        return true;
    }
    let Ok(out) = Command::new("ps")
        .args(["-o", "stat=,ppid=", "-p", &pid.as_raw_nonzero().to_string()])
        .output()
    else {
        return false;
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let mut fields = text.split_whitespace();
    let (Some(stat), Some(ppid)) = (fields.next(), fields.next()) else {
        return false;
    };
    out.status.success() && stat.starts_with('Z') && ppid == "1"
}

#[test]
fn a_panicking_cli_test_reaps_its_daemon_even_without_discovery() {
    let fleet = Fleet::new();
    fleet.ok(&["status"]);
    let pid = fleet.daemon_pid().unwrap();
    let home = fleet.home.path().to_owned();
    // A long-lived CLI can itself spawn a daemon after a failed assertion.
    // Reap the spawner before the home guard scans for daemons.
    let mut spawner = fleet
        .cmd(&["--json", "serve", "mcp", "--http"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map(ChildGuard)
        .unwrap();
    let spawner_pid = spawner.id();
    let lines = spawn_lines(&mut spawner);
    let _: Value = serde_json::from_str(&next_line(&lines)).unwrap();
    std::fs::remove_file(home.join("run/daemon.json")).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _fleet = fleet;
        let _spawner = spawner;
        panic!("simulated mid-test assertion failure");
    }));
    assert!(result.is_err());
    // The spawner's guard reaps the spawner before this check.
    let spawner_pid = rustix::process::Pid::from_raw(i32::try_from(spawner_pid).unwrap()).unwrap();
    assert!(rustix::process::test_kill_process(spawner_pid).is_err());
    // PID 1 adopts the daemon when `fleet status` exits.
    // A signal-0 check still finds a zombie before PID 1 reaps it.
    // Wait at most 30 seconds for the daemon to exit.
    let pid = rustix::process::Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !has_exited(pid) {
        assert!(
            Instant::now() < deadline,
            "the test daemon {pid:?} still runs 30 s after its home guard ran"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(daemon_guard::pids_for_home(&home), Vec::new());
}

#[test]
fn mcp_server_edit_reports_cleared_values_on_a_case_only_url_change() {
    let fleet = Fleet::new();
    let added = fleet.output_with_stdin(
        &[
            "mcp-server",
            "add",
            "case-url",
            "--url",
            "https://example.com/mcp",
            "--bearer-stdin",
        ],
        b"bearer-value\n",
    );
    assert!(
        added.status.success(),
        "{}",
        String::from_utf8_lossy(&added.stderr)
    );
    let edited = fleet.json(&[
        "mcp-server",
        "edit",
        "case-url",
        "--url",
        "https://EXAMPLE.com/mcp",
    ]);
    assert_eq!(edited["stored_values_cleared"], true, "{edited}");
    assert_eq!(edited["entry"]["config"]["auth"]["secret"]["kind"], "unset");

    // Switching transport drops the stored bearer too, and says so.
    let set = fleet.output_with_stdin(
        &["mcp-server", "secret", "set", "case-url", "--bearer"],
        b"bearer-value\n",
    );
    assert!(
        set.status.success(),
        "{}",
        String::from_utf8_lossy(&set.stderr)
    );
    let switched = fleet.json(&["mcp-server", "edit", "case-url", "--command", "node"]);
    assert_eq!(switched["stored_values_cleared"], true, "{switched}");
}

#[test]
fn mcp_server_add_bearer_stdin_stores_the_value_without_echoing_it() {
    let fleet = Fleet::new();
    let value = "bearer-from-stdin-must-not-appear";
    let added = fleet.output_with_stdin(
        &[
            "mcp-server",
            "add",
            "stdin-bearer",
            "--url",
            "https://example.com/mcp",
            "--bearer-stdin",
            "--json",
        ],
        format!("{value}\n").as_bytes(),
    );
    assert!(
        added.status.success(),
        "{}",
        String::from_utf8_lossy(&added.stderr)
    );
    let out = String::from_utf8(added.stdout).unwrap();
    assert!(!out.contains(value));
    let entry: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(entry["config"]["auth"]["secret"]["kind"], "stored");
    assert_eq!(entry["status"]["kind"], "ready");

    // Empty stdin adds nothing.
    let empty = fleet.output_with_stdin(
        &[
            "mcp-server",
            "add",
            "stdin-empty",
            "--url",
            "https://example.com/mcp",
            "--bearer-stdin",
        ],
        b"",
    );
    assert!(!empty.status.success());
    assert!(
        !fleet
            .output(&["mcp-server", "show", "stdin-empty"])
            .status
            .success()
    );
}

#[test]
fn mcp_server_cli_manages_stdio_http_and_stored_secrets() {
    let fleet = Fleet::new();
    let stdio = fleet.json(&[
        "mcp-server",
        "add",
        "local-tools",
        "--command",
        "node",
        "--arg",
        "server.js",
        "--env",
        "API_KEY",
        "--env",
        "TOKEN=env:MCP_TOKEN",
    ]);
    assert_eq!(stdio["config"]["transport"]["kind"], "stdio");
    assert_eq!(stdio["config"]["transport"]["env"][0][1]["kind"], "unset");
    assert_eq!(
        stdio["config"]["transport"]["env"][1][1]["ref"],
        "env:MCP_TOKEN"
    );

    let http = fleet.json(&[
        "mcp-server",
        "add",
        "remote-tools",
        "--url",
        "https://example.com/mcp",
        "--header",
        "X-API-Key",
        "--bearer",
    ]);
    assert_eq!(http["config"]["transport"]["kind"], "http");
    assert_eq!(http["config"]["auth"]["kind"], "bearer");
    assert_eq!(http["config"]["auth"]["secret"]["kind"], "unset");

    let value = "mcp-secret-value-must-not-appear";
    let empty = fleet.output_with_stdin(
        &["mcp-server", "secret", "set", "remote-tools", "--bearer"],
        b"",
    );
    assert!(!empty.status.success());
    let empty_error = String::from_utf8_lossy(&empty.stderr);
    assert!(empty_error.contains("remote-tools") && empty_error.contains("bearer"));

    let set = fleet.output_with_stdin(
        &[
            "mcp-server",
            "secret",
            "set",
            "remote-tools",
            "--bearer",
            "--json",
        ],
        format!("{value}\n").as_bytes(),
    );
    assert!(
        set.status.success(),
        "{}",
        String::from_utf8_lossy(&set.stderr)
    );
    let set_output = String::from_utf8(set.stdout).unwrap();
    assert!(set_output.contains("stored"), "{set_output}");
    assert!(!set_output.contains(value), "secret appeared in set output");

    let shown = fleet.json(&["mcp-server", "show", "remote-tools"]);
    let shown_text = shown.to_string();
    assert!(shown_text.contains("stored"), "{shown_text}");
    assert!(
        !shown_text.contains(value),
        "secret appeared in show output"
    );
    assert_eq!(shown["config"]["auth"]["secret"]["kind"], "stored");

    let cleared = fleet.json(&["mcp-server", "secret", "rm", "remote-tools", "--bearer"]);
    assert_eq!(cleared["config"]["auth"]["secret"]["kind"], "unset");

    let set_again = fleet.output_with_stdin(
        &["mcp-server", "secret", "set", "remote-tools", "--bearer"],
        format!("{value}\n").as_bytes(),
    );
    assert!(
        set_again.status.success(),
        "{}",
        String::from_utf8_lossy(&set_again.stderr)
    );
    let edit = fleet.ok(&[
        "mcp-server",
        "edit",
        "remote-tools",
        "--url",
        "https://new.example.com/mcp",
    ]);
    assert!(edit.contains("target changed"), "{edit}");
    assert!(edit.contains("stored secret values were cleared"), "{edit}");
    let edited = fleet.json(&["mcp-server", "show", "remote-tools"]);
    assert_eq!(edited["config"]["auth"]["secret"]["kind"], "unset");

    fleet.json(&["mcp-server", "rm", "local-tools"]);
    fleet.json(&["mcp-server", "rm", "remote-tools"]);
    let listing = fleet.json(&["mcp-server", "list"]);
    assert_eq!(listing["managed"], serde_json::json!([]));
}

#[test]
fn mcp_server_list_includes_plugin_servers_read_only() {
    let fleet = Fleet::new();
    fleet.ok(&[
        "plugin",
        "add",
        &plugin_fixture("plugins", "ud-internal-mcps"),
    ]);

    let list = fleet.json(&["mcp-server", "list"]);
    let plugins = list["plugins"].as_array().expect("plugin MCP listing");
    assert!(!plugins.is_empty(), "{list}");
    let server = &plugins[0];
    assert_eq!(server["plugin"], "ud-internal-mcps");
    assert_ne!(server["server"], "");
    assert_eq!(server["source"], "from plugin ud-internal-mcps");
    assert_eq!(server["editable"], false);

    let text = fleet.ok(&["mcp-server", "list"]);
    assert!(text.contains("from plugin ud-internal-mcps"), "{text}");
    // Plugin keys are reserved: editing one is refused as read-only.
    let name = format!(
        "plugin-ud-internal-mcps--{}",
        server["server"].as_str().unwrap()
    );
    let edit = fleet.output(&["mcp-server", "edit", &name, "--description", "not allowed"]);
    assert!(!edit.status.success());
    assert!(
        String::from_utf8_lossy(&edit.stderr).contains("read-only"),
        "{}",
        String::from_utf8_lossy(&edit.stderr)
    );
}

#[test]
fn mcp_oauth_cli_login_paste_status_logout_and_denial() {
    let fleet = Fleet::new();
    let stub = OAuthStub::new(false);
    for name in ["browser-tools", "paste-tools", "denied-tools"] {
        fleet.json(&[
            "mcp-server",
            "add",
            name,
            "--url",
            &stub.resource_url(),
            "--oauth",
        ]);
    }

    let (child, mut stdout, stdin) = start_login(&fleet, "browser-tools", true);
    let mut start_line = String::new();
    stdout
        .read_line(&mut start_line)
        .expect("read login start JSON");
    let started: Value = serde_json::from_str(&start_line).expect("parse login start JSON");
    let authorize_url = started["authorize_url"].as_str().expect("authorize URL");
    let redirect_uri = started["redirect_uri"].as_str().expect("redirect URI");
    let state = query_value(authorize_url, "state").expect("authorization state");
    let challenge = query_value(authorize_url, "code_challenge").expect("PKCE challenge");
    stub.set_authorization(redirect_uri, &challenge);
    let browser_callback = get_callback(
        &callback_url(redirect_uri, &state, &stub.origin, "browser-code"),
        200,
    );
    let (status, browser_output, browser_error) = collect_login(child, stdout, stdin);
    assert!(
        browser_callback.is_ok(),
        "{browser_callback:?}\n{browser_error}\n{browser_output}"
    );
    assert!(status.success(), "{browser_error}\n{browser_output}");
    let browser_result: Value = serde_json::from_str(
        browser_output
            .lines()
            .last()
            .expect("login result JSON line"),
    )
    .expect("parse login result JSON");
    assert_eq!(browser_result["kind"], "signed_in");

    let (child, mut stdout, mut stdin) = start_login(&fleet, "paste-tools", false);
    let mut heading = String::new();
    let mut authorize_url = String::new();
    stdout.read_line(&mut heading).expect("read login heading");
    stdout
        .read_line(&mut authorize_url)
        .expect("read printed authorization URL");
    let authorize_url = authorize_url.trim();
    let Some(redirect_uri) = query_value(authorize_url, "redirect_uri") else {
        let (status, rest, error) = collect_login(child, stdout, stdin);
        panic!(
            "login did not print an authorization URL: {status}; {heading:?}; {authorize_url:?}; {rest}; {error}"
        );
    };
    let state = query_value(authorize_url, "state").expect("authorization state");
    let challenge = query_value(authorize_url, "code_challenge").expect("PKCE challenge");
    stub.set_authorization(&redirect_uri, &challenge);
    // A stray stdin line must not consume the attempt or close the reader.
    writeln!(stdin, "not a callback URL").expect("paste garbage callback");
    writeln!(
        stdin,
        "{}",
        callback_url(&redirect_uri, &state, &stub.origin, "paste-code")
    )
    .expect("paste callback URL");
    stdin.flush().expect("flush pasted callback URL");
    let (status, paste_output, paste_error) = collect_login(child, stdout, stdin);
    assert!(status.success(), "{paste_error}\n{paste_output}");
    assert!(paste_output.contains("signed in to MCP server `paste-tools`"));

    let status_output = fleet.json(&["mcp-server", "status"]);
    let servers = status_output["servers"].as_array().expect("status servers");
    for name in ["browser-tools", "paste-tools"] {
        let entry = servers
            .iter()
            .find(|entry| entry["config"]["name"] == name)
            .expect("server status entry");
        assert_eq!(entry["auth_state"]["kind"], "signed_in");
        assert_eq!(entry["status"]["kind"], "ready");
    }
    let list = fleet.json(&["mcp-server", "list"]);
    assert_eq!(list["managed"][0]["auth_state"]["kind"], "signed_in");

    let logout = fleet.json(&["mcp-server", "logout", "browser-tools"]);
    assert_eq!(logout["revoked"], true);
    assert_eq!(logout["entry"]["auth_state"]["kind"], "signed_out");
    assert_eq!(stub.revocations(), 1);

    let (child, mut stdout, stdin) = start_login(&fleet, "denied-tools", false);
    let mut heading = String::new();
    let mut authorize_url = String::new();
    stdout.read_line(&mut heading).expect("read login heading");
    stdout
        .read_line(&mut authorize_url)
        .expect("read printed authorization URL");
    let authorize_url = authorize_url.trim();
    let Some(redirect_uri) = query_value(authorize_url, "redirect_uri") else {
        let (status, rest, error) = collect_login(child, stdout, stdin);
        panic!(
            "login did not print an authorization URL: {status}; {heading:?}; {authorize_url:?}; {rest}; {error}"
        );
    };
    let state = query_value(authorize_url, "state").expect("authorization state");
    let challenge = query_value(authorize_url, "code_challenge").expect("PKCE challenge");
    stub.set_authorization(&redirect_uri, &challenge);
    let denied_callback = get_callback(
        &callback_url(&redirect_uri, &state, &stub.origin, "denied"),
        400,
    );
    let (status, denied_output, denied_error) = collect_login(child, stdout, stdin);
    assert!(
        denied_callback.is_ok(),
        "{denied_callback:?}\n{denied_error}\n{denied_output}"
    );
    assert!(!status.success());
    assert!(
        denied_output.contains("denied by the provider"),
        "{denied_output}"
    );
    assert!(denied_error.is_empty(), "{denied_error}");

    let all_output = format!(
        "{browser_output}{browser_error}{paste_output}{paste_error}{status_output}{logout}{denied_output}"
    );
    assert!(!all_output.contains("cli-oauth-secret-access"));
    assert!(!all_output.contains("cli-oauth-secret-refresh"));
}

#[test]
#[expect(
    clippy::assert_is_empty,
    reason = "opener stderr may contain a sign-in credential; never print it on assertion failure"
)]
fn canopy_cli_status_login_open_logout_json_keeps_credentials_out_of_cli() {
    let fleet = Fleet::new();
    let stub = CanopyStub::new();
    std::fs::write(
        fleet.home.path().join("config.toml"),
        format!(
            "[canopy]\norigin = {}\n",
            serde_json::to_string(&stub.origin).expect("serialize Canopy origin")
        ),
    )
    .expect("write Canopy test config");

    let signed_out = fleet.output(&["--json", "canopy", "status"]);
    assert!(signed_out.status.success());
    let signed_out_json: Value =
        serde_json::from_slice(&signed_out.stdout).expect("parse signed-out Canopy status");
    assert_eq!(signed_out_json["origin"], stub.origin);
    assert_eq!(signed_out_json["state"]["kind"], "signed_out");

    let mut child = fleet
        .cmd(&["--json", "canopy", "login", "--no-browser"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start Canopy login");
    let mut stdout = BufReader::new(child.stdout.take().expect("login stdout is piped"));
    let mut stdin = child.stdin.take().expect("login stdin is piped");
    let mut start_line = String::new();
    stdout
        .read_line(&mut start_line)
        .expect("read Canopy login start JSON");
    let started: Value = serde_json::from_str(&start_line).expect("parse Canopy login start JSON");
    // An attempt in flight may replace an account, so a second login needs --replace too.
    let pending = fleet.output(&["--json", "canopy", "login", "--no-browser"]);
    assert!(!pending.status.success());
    let pending_json: Value =
        serde_json::from_slice(&pending.stdout).expect("parse refused pending login JSON");
    assert!(
        pending_json["error"]
            .as_str()
            .is_some_and(|error| error.contains("in progress") && error.contains("--replace"))
    );
    let authorize_url = started["authorize_url"]
        .as_str()
        .expect("authorization URL");
    let redirect_uri = started["redirect_uri"].as_str().expect("redirect URI");
    let state = query_value(authorize_url, "state").expect("authorization state");
    writeln!(stdin, "{redirect_uri}?code=test-code&state={state}")
        .expect("paste Canopy callback URL");
    stdin.flush().expect("flush pasted Canopy callback URL");
    let (login_status, remaining_stdout, login_stderr) = collect_login(child, stdout, stdin);
    let login_output = format!("{start_line}{remaining_stdout}");
    assert!(login_status.success());
    let login_result: Value = serde_json::from_str(
        login_output
            .lines()
            .last()
            .expect("Canopy login result JSON line"),
    )
    .expect("parse Canopy login result JSON");
    assert_eq!(login_result["kind"], "signed_in");

    let signed_in = fleet.output(&["--json", "canopy", "status"]);
    assert!(signed_in.status.success());
    let signed_in_json: Value =
        serde_json::from_slice(&signed_in.stdout).expect("parse signed-in Canopy status");
    assert_eq!(signed_in_json["state"]["kind"], "signed_in");
    assert_eq!(
        signed_in_json["state"]["account"]["email"],
        "user@example.com"
    );
    assert_eq!(
        signed_in_json["state"]["organizations"][0]["name"],
        "Example Org"
    );

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        let link_url = stub.auth_link_url();
        let successful_opener = stub_browser_opener(0);
        let opened = fleet
            .cmd(&["--json", "canopy", "open"])
            .env("PATH", path_with_browser_stub(successful_opener.path()))
            .output()
            .expect("open Canopy web with the successful opener stub");
        assert!(opened.status.success());
        assert!(
            opened.stdout == b"{\"opened\":true}\n",
            "open prints only the opened result"
        );
        assert!(opened.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&opened.stdout).contains(&link_url));
        assert!(!String::from_utf8_lossy(&opened.stderr).contains(&link_url));

        let failed_opener = stub_browser_opener(17);
        let failed = fleet
            .cmd(&["--json", "canopy", "open", "/org/example"])
            .env("PATH", path_with_browser_stub(failed_opener.path()))
            .output()
            .expect("open Canopy web with the failing opener stub");
        assert!(!failed.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&failed.stdout).expect("parse sanitized opener error"),
            serde_json::json!({ "error": "could not open Canopy web in a browser" })
        );
        assert!(failed.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&failed.stdout).contains(&link_url));
        assert!(!String::from_utf8_lossy(&failed.stderr).contains(&link_url));
        assert_eq!(
            stub.auth_link_paths(),
            vec!["/".to_owned(), "/org/example".to_owned()],
            "the path defaults to `/` and is sent when supplied"
        );
    }

    let telemetry_on = fleet.json(&["canopy", "telemetry", "on"]);
    assert_eq!(telemetry_on["state"]["telemetry"]["turn_signal"], true);
    let telemetry_off = fleet.json(&["canopy", "telemetry", "off"]);
    assert_eq!(telemetry_off["state"]["telemetry"]["turn_signal"], false);
    let telemetry_show = fleet.json(&["canopy", "telemetry", "show"]);
    assert_eq!(telemetry_show["state"]["telemetry"]["turn_signal"], false);
    let telemetry_default_show = fleet.json(&["canopy", "telemetry"]);
    assert_eq!(
        telemetry_default_show["state"]["telemetry"]["turn_signal"],
        false
    );
    // Signing in again would bind the host to whichever account approves.
    let refused = fleet.output(&["--json", "canopy", "login", "--no-browser"]);
    assert!(!refused.status.success());
    let refused_json: Value =
        serde_json::from_slice(&refused.stdout).expect("parse refused Canopy login JSON");
    let refusal = refused_json["error"].as_str().expect("refusal message");
    assert!(refusal.contains("user@example.com") && refusal.contains("--replace"));

    assert_eq!(
        stub.state.refresh_reads.load(Ordering::SeqCst),
        0,
        "plain status is local"
    );
    let refreshed = fleet.output(&["canopy", "status", "--refresh", "--json"]);
    assert!(refreshed.status.success());
    let refreshed_json: Value =
        serde_json::from_slice(&refreshed.stdout).expect("parse refreshed Canopy account JSON");
    assert_eq!(refreshed_json["origin"], stub.origin);
    assert_eq!(refreshed_json["state"]["kind"], "signed_in");
    assert_eq!(
        refreshed_json["state"]["account"]["email"],
        "refreshed@example.com"
    );
    assert_eq!(
        refreshed_json["state"]["organizations"][0]["name"],
        "Refreshed Org"
    );
    assert_eq!(
        refreshed_json["state"]["entitlements"]["remote_control"],
        true
    );
    assert_eq!(
        refreshed_json["state"]["entitlements"]["plan"]["display_name"],
        "Pro"
    );
    assert_eq!(
        refreshed_json["state"]["telemetry"]["turn_signal"], false,
        "refresh preserves the member's off preference"
    );
    assert_eq!(stub.state.refresh_reads.load(Ordering::SeqCst), 2);

    let logout = fleet.output(&["--json", "canopy", "logout"]);
    assert!(logout.status.success());
    let logout_json: Value =
        serde_json::from_slice(&logout.stdout).expect("parse Canopy logout JSON");
    assert_eq!(logout_json["revoked"], true);
    assert!(stub.received_exactly_one_bearer(CANOPY_TEST_TOKEN));

    let telemetry_output = serde_json::to_vec(&(
        &telemetry_on,
        &telemetry_off,
        &telemetry_show,
        &telemetry_default_show,
    ))
    .expect("serialize telemetry responses for the no-secret scan");
    let cli_output = [
        telemetry_output.as_slice(),
        signed_out.stdout.as_slice(),
        signed_out.stderr.as_slice(),
        login_output.as_bytes(),
        login_stderr.as_bytes(),
        signed_in.stdout.as_slice(),
        signed_in.stderr.as_slice(),
        refreshed.stdout.as_slice(),
        refreshed.stderr.as_slice(),
        refused.stdout.as_slice(),
        refused.stderr.as_slice(),
        logout.stdout.as_slice(),
        logout.stderr.as_slice(),
    ]
    .concat();
    assert!(!String::from_utf8_lossy(&cli_output).contains(CANOPY_TEST_TOKEN));
}

#[test]
fn canopy_cli_ingest_json_round_trips_off_preference() {
    let fleet = Fleet::new();
    let stub = CanopyStub::new();
    std::fs::write(
        fleet.home.path().join("config.toml"),
        format!(
            "[canopy]\norigin = {}\n",
            serde_json::to_string(&stub.origin).expect("serialize Canopy origin")
        ),
    )
    .expect("write Canopy test config");

    let signed_out = fleet.output(&["canopy", "ingest", "--json"]);
    assert!(signed_out.status.success());
    let signed_out_account: Value =
        serde_json::from_slice(&signed_out.stdout).expect("parse signed-out ingest account");
    assert_eq!(signed_out_account["origin"], stub.origin);
    assert_eq!(signed_out_account["state"]["kind"], "signed_out");

    let mut child = fleet
        .cmd(&["--json", "canopy", "login", "--no-browser"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start Canopy login");
    let mut stdout = BufReader::new(child.stdout.take().expect("login stdout is piped"));
    let mut stdin = child.stdin.take().expect("login stdin is piped");
    let mut start_line = String::new();
    stdout
        .read_line(&mut start_line)
        .expect("read Canopy login start JSON");
    let started: Value = serde_json::from_str(&start_line).expect("parse Canopy login start JSON");
    let authorize_url = started["authorize_url"]
        .as_str()
        .expect("authorization URL");
    let redirect_uri = started["redirect_uri"].as_str().expect("redirect URI");
    let state = query_value(authorize_url, "state").expect("authorization state");
    writeln!(stdin, "{redirect_uri}?code=test-code&state={state}")
        .expect("paste Canopy callback URL");
    stdin.flush().expect("flush pasted Canopy callback URL");
    let (login_status, _, _) = collect_login(child, stdout, stdin);
    assert!(login_status.success());

    let off = fleet.json(&["canopy", "ingest", "off"]);
    let shown = fleet.json(&["canopy", "ingest", "show"]);
    assert_eq!(shown["state"]["telemetry"], off["state"]["telemetry"]);
    assert_eq!(off["state"]["telemetry"]["ingest"], false);
    assert_eq!(shown["state"]["telemetry"]["ingest"], false);
}

#[test]
fn mcp_oauth_cli_login_reports_discovery_start_error() {
    let fleet = Fleet::new();
    let stub = OAuthStub::new(true);
    fleet.json(&[
        "mcp-server",
        "add",
        "missing-metadata",
        "--url",
        &stub.resource_url(),
        "--oauth",
    ]);

    let output = fleet.output(&["mcp-server", "login", "missing-metadata", "--no-browser"]);
    assert!(!output.status.success());
    assert_eq!(output.stdout, Vec::<u8>::new());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.to_ascii_lowercase().contains("discovery failed"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_server_stale_revision_conflicts() {
    let fleet = Fleet::new();
    fleet.json(&[
        "mcp-server",
        "add",
        "revision-check",
        "--url",
        "https://example.com/mcp",
    ]);
    let paths = fleet_client::Paths::resolve(Some(fleet.home.path()));
    let client = fleet_client::Client::connect(&paths).await.unwrap();
    let name = fleet_core::mcp_servers::McpServerName::new("revision-check").unwrap();
    let old = client.get_mcp_server(name).await.unwrap();

    let mut newer = old.config.clone();
    newer.description = Some("fresh revision".to_owned());
    let updated = client
        .put_mcp_server(newer, Some(old.revision))
        .await
        .unwrap();
    assert_eq!(updated.revision, old.revision + 1);

    let error = client
        .put_mcp_server(old.config, Some(old.revision))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(fleet_protocol::ErrorCode::Conflict));
}

#[test]
fn conditional_send_cli_mismatch_has_distinct_exit_and_preserves_stopped() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    f.ok(&["session", "stop", id]);
    let out = f.output_with_stdin(
        &[
            "--json",
            "session",
            "send",
            id,
            "-",
            "--if-state",
            "idle,parked",
        ],
        b"do not wake",
    );
    assert_eq!(
        out.status.code(),
        Some(4),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let error: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(error["code"], "state_mismatch");
    assert_eq!(error["actual_state"], "stopped");
    assert_eq!(
        f.json(&["session", "show", id])["state"]["state"],
        "stopped"
    );
}

#[test]
fn scheduled_sends_round_trip_through_the_cli() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();

    // A bad time is refused before anything is sent.
    let bad = f.fail(&["session", "schedule", id, "--in", "soon", "x"]);
    assert!(bad.contains("not a duration"), "{bad}");
    assert!(f.fail(&["session", "schedule", id, "x"]).contains("--at"));

    let out = f.output_with_stdin(
        &["--json", "session", "schedule", id, "--in", "2h", "-"],
        b"check the build",
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let send: Value = serde_json::from_slice(&out.stdout).unwrap();
    let sch = send["id"].as_str().unwrap();
    assert!(sch.starts_with("sch_"), "{send}");
    assert_eq!(send["state"], "pending");
    assert_eq!(send["session"], id);

    let listed = f.json(&["scheduled", "list", "--session", id]);
    assert_eq!(listed.as_array().map(Vec::len), Some(1), "{listed}");
    assert_eq!(listed[0]["id"], sch);

    let due = send["due_at"].as_i64().unwrap();
    let updated = f.json(&[
        "scheduled",
        "update",
        sch,
        "--in",
        "3h",
        "--text",
        "check again",
    ]);
    assert!(updated["due_at"].as_i64().unwrap() > due, "{updated}");
    assert_eq!(
        f.json(&["scheduled", "show", sch])["input"]["content"][0]["text"],
        "check again"
    );

    assert_eq!(f.json(&["scheduled", "cancel", sch])["state"], "cancelled");
    // Pending only by default; the cancelled one shows with --all.
    assert_eq!(f.json(&["scheduled", "list"]), serde_json::json!([]));
    assert_eq!(
        f.json(&["scheduled", "list", "--all"])[0]["state"],
        "cancelled"
    );
    let again = f.output(&["scheduled", "cancel", sch]);
    assert_eq!(again.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&again.stderr).contains("not pending"));
}

#[cfg(unix)]
#[tokio::test]
async fn scheduled_list_keeps_the_highest_revision_and_show_escapes_last_error() {
    use fleet_core::event::TurnInput;
    use fleet_core::{ScheduledSendId, SessionId};
    use fleet_protocol::{PageRequest, RequestBody};
    use serde_json::json;

    let session = SessionId::new();
    let recurring = ScheduledSendId::new();
    let other = ScheduledSendId::new();
    let row = |id, due_at, revision| {
        json!({
            "id": id, "session": session, "input": TurnInput::text("test"), "every_s": 60,
            "state": "pending", "created_by": {"kind": "client", "client": "test"},
            "due_at": due_at, "created_at": 0, "updated_at": 0, "revision": revision,
        })
    };
    let request = |after| RequestBody::ListScheduledSends {
        session: None,
        states: Vec::new(),
        page: PageRequest {
            after,
            ..PageRequest::default()
        },
    };
    let first = json!({"items": [row(recurring, 10, 1)], "next": "second"});
    let second = json!({"items": [row(other, 20, 1), row(recurring, 30, 2)], "next": "third"});
    let third = json!({"items": [row(recurring, 40, 1)]});
    let reply = |page| json!({"ok": {"type": "scheduled_sends", "data": page}});
    let output = Box::pin(run_scripted_cli(
        &["--json", "scheduled", "list", "--all"],
        [
            (request(None), reply(first)),
            (request(Some("second".into())), reply(second)),
            (request(Some("third".into())), reply(third)),
        ],
    ))
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], json!(other));
    assert_eq!(rows[1]["id"], json!(recurring));
    assert_eq!(rows[1]["revision"], 2);
    assert_eq!(rows[1]["due_at"], 30);

    let message = "diagnostic\x1b[31m";
    let mut failed = row(recurring, 30, 2);
    failed["last_occurrence"] = json!({
        "due_at": 10, "state": "failed", "error": {"code": "unavailable", "message": message},
    });
    let response = json!({"ok": {"type": "scheduled_send", "data": failed}});
    let id = recurring.to_string();
    for json_output in [false, true] {
        let mut args = vec!["scheduled", "show", &id];
        if json_output {
            args.insert(0, "--json");
        }
        let output = Box::pin(run_scripted_cli(
            &args,
            [(
                RequestBody::GetScheduledSend { id: recurring },
                response.clone(),
            )],
        ))
        .await;
        assert!(output.status.success(), "{:?}", output.stderr);
        if json_output {
            let data: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(data["last_occurrence"]["error"]["message"], message);
        } else {
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(!stdout.contains('\x1b'), "{stdout:?}");
            assert!(stdout.contains("last error: diagnostic?[31m (unavailable)"));
        }
    }
}

#[test]
fn cli_steer_unsupported_is_distinct_from_plain_send_conflict() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:chunks=32,interval_ms=1000",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--prompt",
        "keep this long fake turn running for the test",
    ]);
    let id = session["id"].as_str().unwrap();
    let out = f.output_with_stdin(&["session", "steer", id, "-"], b"guidance");
    assert_eq!(
        out.status.code(),
        Some(5),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let plain = f.output(&["session", "send", id, "guidance"]);
    assert_eq!(plain.status.code(), Some(1));
    let hint = String::from_utf8_lossy(&plain.stderr);
    assert!(
        hint.contains("cannot steer") && hint.contains(&format!("fleet session interrupt {id}")),
        "{hint}"
    );
    f.ok(&["session", "stop", id]);
}

/// A refused steer (the fake harness cannot steer) is exit 5 with a JSON error
/// on stderr under `--json`, on every path that reaches the daemon's steer check.
#[test]
fn refused_steer_with_json_is_one_unsupported_feature_error() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:chunks=32,interval_ms=1000",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--prompt",
        "keep this long fake turn running for the test",
    ]);
    let id = session["id"].as_str().unwrap();
    for args in [
        vec!["--json", "session", "steer", id, "-"],
        vec!["--json", "session", "send", id, "-", "--steer"],
        vec!["--json", "session", "send", id, "-", "--steer", "--wait"],
    ] {
        let out = f.output_with_stdin(&args, b"guidance");
        assert_eq!(
            out.status.code(),
            Some(5),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{args:?} printed on stdout");
        let error: Value = serde_json::from_slice(&out.stderr).unwrap_or_else(|e| {
            panic!(
                "{args:?} stderr is not JSON ({e}): {}",
                String::from_utf8_lossy(&out.stderr)
            )
        });
        assert_eq!(error["code"], "unsupported_feature", "{error}");
        assert_eq!(error["details"]["feature"], "steer_mid_turn", "{error}");
        assert!(
            error["message"]
                .as_str()
                .is_some_and(|m| m.contains("cannot steer")),
            "{error}"
        );
        assert!(error.get("actual_state").is_none(), "{error}");
    }
    // The other refusals of a send to a busy session are JSON too, with exit 1.
    for (extra, code, words) in [
        (&[][..], "conflict", "is already running a turn"),
        (
            &["--if-state", "running"],
            "invalid_request",
            "requires steer=true",
        ),
    ] {
        let send = ["--json", "session", "send", id, "guidance"];
        let out = f.output(&[&send[..], extra].concat());
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert_eq!(out.stdout, b"");
        let error: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(error["code"], code, "{error}");
        assert!(
            error["message"].as_str().unwrap().contains(words),
            "{error}"
        );
    }
    // Without --json the same refusal is the usual one-line text.
    let text = f.output_with_stdin(&["session", "steer", id, "-"], b"guidance");
    assert_eq!(text.status.code(), Some(5));
    let stderr = String::from_utf8_lossy(&text.stderr);
    assert!(
        stderr.starts_with("fleet: ") && stderr.contains("cannot steer"),
        "{stderr}"
    );
    assert!(
        serde_json::from_str::<Value>(stderr.trim()).is_err(),
        "{stderr}"
    );
    f.ok(&["session", "stop", id]);
}

#[test]
fn raw_compact_preflight_precedes_steer_capability_on_the_cli_send_route() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:chunks=32,interval_ms=1000,confirms_settings=1,preflight_compact=1",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--model",
        "fake-fast",
        "--prompt",
        "keep this long fake turn running for the test",
    ]);
    let id = session["id"].as_str().unwrap();

    let compact = f.output_with_stdin(
        &["--json", "session", "send", id, "-", "--steer"],
        b"/compact",
    );

    let guidance = f.output_with_stdin(
        &["--json", "session", "send", id, "-", "--steer"],
        b"guidance",
    );
    // Stop the daemon through its protocol before assertions can fail. This
    // keeps the test's HomeGuard fallback from having to discover a PID.
    let stopped_session = f.output(&["session", "stop", id]);
    let stopped_daemon = f.output(&["daemon", "stop"]);

    assert_eq!(compact.status.code(), Some(1));
    assert!(compact.stdout.is_empty(), "{compact:?}");
    let compact: Value = serde_json::from_slice(&compact.stderr).unwrap();
    assert!(
        compact["message"]
            .as_str()
            .unwrap()
            .contains("use compaction instead of sending /compact"),
        "{compact}"
    );
    assert_eq!(guidance.status.code(), Some(5));
    let guidance: Value = serde_json::from_slice(&guidance.stderr).unwrap();
    assert_eq!(guidance["code"], "unsupported_feature", "{guidance}");
    assert_eq!(
        guidance["details"]["feature"], "steer_mid_turn",
        "{guidance}"
    );
    assert!(stopped_session.status.success());
    assert!(stopped_daemon.status.success());
}

#[test]
fn compact_preflight_refuses_raw_send_steer_when_supported() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:steer=1,chunks=32,interval_ms=1000,confirms_settings=1,preflight_compact=1",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--model",
        "fake-fast",
        "--prompt",
        "keep this long fake turn running for the test",
    ]);
    let id = session["id"].as_str().unwrap();
    let compact = f.output_with_stdin(
        &["--json", "session", "send", id, "-", "--steer"],
        b"/compact",
    );
    let stopped_session = f.output(&["session", "stop", id]);
    let stopped_daemon = f.output(&["daemon", "stop"]);

    assert_eq!(compact.status.code(), Some(1));
    assert!(compact.stdout.is_empty(), "{compact:?}");
    let error = String::from_utf8_lossy(&compact.stderr);
    assert!(
        error.contains("use compaction instead of sending /compact"),
        "{error}"
    );
    assert!(stopped_session.status.success());
    assert!(stopped_daemon.status.success());
}

#[test]
fn send_steer_during_compaction_keeps_steer_mid_turn_exit() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:chunks=1,compact_ms=30000",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    f.ok(&["session", "send", id, "hello", "--wait"]);

    let compact = f.json(&["session", "compact", id]);
    assert_eq!(compact["queued"], false, "{compact}");
    let refused = f.output_with_stdin(
        &["--json", "session", "send", id, "-", "--steer"],
        b"guidance",
    );
    // Stop through the protocol before asserting, so the fixture's fallback
    // never needs to discover a daemon PID.
    let stopped_session = f.output(&["session", "stop", id]);
    let stopped_daemon = f.output(&["daemon", "stop"]);

    assert_eq!(refused.status.code(), Some(5));
    assert!(refused.stdout.is_empty(), "{refused:?}");
    let error: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(error["code"], "unsupported_feature", "{error}");
    assert_eq!(error["details"]["feature"], "steer_mid_turn", "{error}");
    assert!(stopped_session.status.success());
    assert!(stopped_daemon.status.success());
}

#[test]
fn send_steer_resolves_missing_attachment_before_compacting_conflict() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:steer=1,compact_ms=30000",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    f.ok(&["session", "send", id, "hello", "--wait"]);

    let compact = f.json(&["session", "compact", id]);
    assert_eq!(compact["queued"], false, "{compact}");
    let missing = cwd.path().join("missing.txt");
    let refused = f.output(&[
        "--json",
        "session",
        "send",
        id,
        "guidance",
        "--steer",
        "--attach",
        missing.to_str().unwrap(),
    ]);
    let stopped_session = f.output(&["session", "stop", id]);
    let stopped_daemon = f.output(&["daemon", "stop"]);

    assert!(!refused.status.success(), "{refused:?}");
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    let error: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(error["code"], "invalid_request", "{error}");
    let error = error["message"].as_str().unwrap();
    assert!(error.contains("cannot attach"), "{error}");
    assert!(error.contains(missing.to_str().unwrap()), "{error}");
    assert!(stopped_session.status.success());
    assert!(stopped_daemon.status.success());
}

/// A refused conditional send is exit 4 with `state_mismatch` and the state
/// it saw under `--json`, also with `--wait`; text mode keeps its one line.
#[test]
fn refused_conditional_send_with_wait_is_exit_4_json_and_text_otherwise() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    f.ok(&["session", "stop", id]);

    let out = f.output_with_stdin(
        &[
            "--json",
            "session",
            "send",
            id,
            "-",
            "--if-state",
            "idle,parked",
            "--wait",
        ],
        b"do not wake",
    );
    assert_eq!(
        out.status.code(),
        Some(4),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty(), "refused send printed on stdout");
    let error: Value = serde_json::from_slice(&out.stderr).unwrap_or_else(|e| {
        panic!(
            "stderr is not JSON ({e}): {}",
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert_eq!(error["code"], "state_mismatch", "{error}");
    assert_eq!(error["actual_state"], "stopped", "{error}");
    assert!(error.get("details").is_none(), "{error}");

    let text = f.output_with_stdin(
        &[
            "session",
            "send",
            id,
            "-",
            "--if-state",
            "idle,parked",
            "--wait",
        ],
        b"do not wake",
    );
    assert_eq!(text.status.code(), Some(4));
    let stderr = String::from_utf8_lossy(&text.stderr);
    assert!(stderr.starts_with("fleet: "), "{stderr}");
    assert!(
        serde_json::from_str::<Value>(stderr.trim()).is_err(),
        "{stderr}"
    );
    assert_eq!(
        f.json(&["session", "show", id])["state"]["state"],
        "stopped"
    );
}

#[cfg(unix)]
fn cli_steering_fixture(harness: &str, claude_fixture: &str) {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let binary = cwd.path().join(harness);
    install_steering_fixture(&binary);
    std::fs::write(cwd.path().join("claude.ndjson"), claude_fixture).unwrap();
    let other = if harness == "claude" {
        "codex"
    } else {
        "claude"
    };
    std::fs::write(
        f.home.path().join("config.toml"),
        format!(
            "[agents.build]\nenabled = false\n[{harness}]\nbinary = {}\n[{other}]\nenabled = false\n",
            serde_json::to_string(&binary).unwrap()
        ),
    )
    .unwrap();
    let s = f.json(&[
        "session",
        "new",
        "--harness",
        harness,
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = s["id"].as_str().unwrap();
    let sent = f.json(&[
        "session",
        "send",
        id,
        "hold this turn",
        "--steer",
        "--if-state",
        "idle",
    ]);
    let started = Instant::now();
    loop {
        if f.json(&["session", "show", id])["state"]["state"] == "running" {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "session never ran"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let refusal = f.output(&["session", "send", id, "plain send must refuse"]);
    assert_eq!(refusal.status.code(), Some(1));
    let hint = String::from_utf8_lossy(&refusal.stderr);
    assert!(
        hint.contains(&format!("fleet session steer {id} -")),
        "{hint}"
    );
    assert!(hint.contains("--steer"), "{hint}");
    let mismatch = f.output(&[
        "session",
        "send",
        id,
        "must not reach input",
        "--if-state",
        "idle",
    ]);
    assert_eq!(
        mismatch.status.code(),
        Some(4),
        "{}",
        String::from_utf8_lossy(&mismatch.stderr)
    );
    let attached = cwd.path().join("attached.txt");
    std::fs::write(&attached, "steering attachment").unwrap();
    f.json(&[
        "session",
        "steer",
        id,
        "attached guidance",
        "--attach",
        attached.to_str().unwrap(),
    ]);
    let steered = f.json(&[
        "session",
        "send",
        id,
        "guidance via send",
        "--steer",
        "--if-state",
        "running",
    ]);
    assert_eq!(
        sent["turn"], steered["turn"],
        "steering must keep the turn id"
    );
    let out = f.output_with_stdin(&["--json", "session", "steer", id, "-"], b"finish");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ack: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ack["status"], "steered");
    let started = Instant::now();
    loop {
        if f.json(&["session", "show", id])["state"]["state"] == "idle" {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "session never finished"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let received: Vec<Value> = std::fs::read_to_string(cwd.path().join("received.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let texts: Vec<String> = received
        .iter()
        .filter_map(|v| {
            let content = if harness == "claude" {
                &v["message"]["content"]
            } else {
                &v["params"]["input"]
            };
            content.as_str().map(str::to_owned).or_else(|| {
                content.as_array().map(|blocks| {
                    blocks
                        .iter()
                        .filter_map(|b| b["text"].as_str())
                        .collect::<Vec<_>>()
                        .join("\n")
                })
            })
        })
        .collect();
    assert_eq!(texts.len(), 4, "{received:?}");
    assert_eq!(texts[0], "hold this turn");
    assert!(texts[1].ends_with("attached guidance"), "{received:?}");
    assert_eq!(&texts[2..], ["guidance via send", "finish"]);
    assert!(
        serde_json::to_string(&received)
            .unwrap()
            .contains("/attachments/")
    );
    if harness == "codex" {
        let steers: Vec<_> = received
            .iter()
            .filter(|v| v["method"] == "turn/steer")
            .collect();
        assert_eq!(steers.len(), 3);
        assert!(
            steers
                .iter()
                .all(|v| v["params"]["expectedTurnId"] == "turn-1")
        );
    }
    // The live row can say idle before its durable transition has committed.
    // Wait for the evidence this test needs, not that earlier in-memory state.
    let expected = if harness == "codex" {
        "guidance reached Codex"
    } else {
        "finish"
    };
    let started = Instant::now();
    loop {
        let transcript = f.ok(&["session", "transcript", id, "--all"]);
        if transcript.contains(expected) {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "{transcript}");
        thread::sleep(Duration::from_millis(20));
    }
    f.ok(&["session", "stop", id]);
}

#[test]
#[cfg(unix)]
fn cli_steer_reaches_claude_running_input_and_folds_at_tool_boundary() {
    cli_steering_fixture(
        "claude",
        include_str!("../../fleet-harness-claude/tests/fixtures/steer_folded.ndjson"),
    );
}

#[test]
#[cfg(unix)]
fn cli_steer_reaches_claude_input_when_it_becomes_the_next_turn() {
    cli_steering_fixture(
        "claude",
        include_str!("../../fleet-harness-claude/tests/fixtures/steer_next_turn.ndjson"),
    );
}

#[test]
#[cfg(unix)]
fn cli_steer_reaches_codex_running_turn_rpc() {
    cli_steering_fixture("codex", "");
}

#[cfg(unix)]
#[test]
fn cli_codex_compaction_reports_an_operation_and_waits_for_observation() {
    let fleet = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let binary = cwd.path().join("codex");
    install_steering_fixture(&binary);
    std::fs::write(
        fleet.home.path().join("config.toml"),
        format!(
            "[agents.build]\nenabled = false\n[codex]\nbinary = {}\n[claude]\nenabled = false\n",
            serde_json::to_string(&binary).unwrap(),
        ),
    )
    .unwrap();
    let session = fleet.json(&[
        "session",
        "new",
        "--harness",
        "codex",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    let submitted = fleet.json(&["session", "compact", id]);
    assert_eq!(submitted["session"], id);
    assert_eq!(submitted["status"], "submitted");
    assert_eq!(submitted["observed"], false);
    assert!(submitted["warning"].as_str().unwrap().contains("interrupt"));
    assert!(submitted.get("turn").is_none() && submitted.get("queued").is_none());
    std::fs::write(cwd.path().join("ack-before-observation"), []).unwrap();
    let observed = fleet.json(&["session", "compact", id, "--wait"]);
    assert_eq!(observed["status"], "unknown");
    assert_eq!(observed["observed"], true);
    assert_eq!(
        observed["observation"],
        "Compaction observed; trigger unknown"
    );
    let operation = submitted["operation"].as_str().unwrap();
    assert!(!operation.is_empty() && observed["operation"].as_str().unwrap() != operation);
    fleet.json(&["session", "send", id, "hold"]);
    let refused = fleet.fail(&["session", "compact", id]);
    assert!(refused.contains("idle session"), "{refused}");
    assert_eq!(
        std::fs::read_to_string(cwd.path().join("received.jsonl"))
            .unwrap()
            .matches("thread/compact/start")
            .count(),
        2
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cli_codex_compaction_negotiates_before_dispatch_to_an_older_daemon() {
    use fleet_protocol::handshake::feature;

    let id = fleet_core::SessionId::new();
    let mut manifest = fleet_protocol::Manifest::current();
    manifest
        .features
        .retain(|flag| flag != feature::SESSION_COMPACT_THREAD);
    assert!(manifest.has_feature(feature::SESSION_COMPACT));
    let session = serde_json::json!({
        "ok": {"type": "session", "data": {
            "id": id, "root": id, "depth": 0, "cwd": ".", "title": "synthetic",
            "harness": {"kind": "codex"}, "permission_mode": "ask", "state": {"state": "idle"},
            "created_at": 0, "last_active_at": 0
        }}
    });
    let id_arg = id.to_string();
    for wait in [false, true] {
        let mut args = vec!["session", "compact", id_arg.as_str()];
        if wait {
            args.push("--wait");
        }
        let result = run_with_contract_daemon(
            &args,
            manifest.clone(),
            [(
                fleet_protocol::RequestBody::GetSession { id },
                session.clone(),
            )],
            async |mut command| command.output().await.unwrap(),
        )
        .await;
        assert_eq!(result.status.code(), Some(1));
        assert_eq!(result.stdout, [] as [u8; 0]);
        let stderr = String::from_utf8(result.stderr).unwrap();
        assert!(
            stderr.contains("does not support Codex thread compaction"),
            "{stderr}"
        );
    }
}

#[cfg(unix)]
/// Every approval request that one JSON line of `--wait --json` offers: the
/// requests of a `pending_approvals` snapshot line, or of `approval_requested`
/// events anywhere in the line (the event envelope nests them).
fn offered_approvals(line: &Value) -> Vec<&Value> {
    if line["type"] == "pending_approvals" {
        return line["pending_approvals"]
            .as_array()
            .map(|requests| requests.iter().collect())
            .unwrap_or_default();
    }
    let mut found = Vec::new();
    approval_requested_events(line, &mut found);
    found
}

/// The requests of the `approval_requested` events nested anywhere in
/// `value`.
fn approval_requested_events<'a>(value: &'a Value, found: &mut Vec<&'a Value>) {
    match value {
        Value::Object(map) => {
            if map.get("type").is_some_and(|t| t == "approval_requested")
                && let Some(request) = map.get("request")
            {
                found.push(request);
                return;
            }
            for v in map.values() {
                approval_requested_events(v, found);
            }
        }
        Value::Array(items) => {
            for v in items {
                approval_requested_events(v, found);
            }
        }
        _ => {}
    }
}

#[cfg(unix)]
fn steer_wait_shows_existing_approval(as_json: bool) {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let binary = cwd.path().join("codex");
    install_steering_fixture(&binary);
    std::fs::write(
        cwd.path().join("approval.json"),
        include_str!("../../fleet-harness-codex/tests/fixtures/command_approval.json"),
    )
    .unwrap();
    std::fs::write(
        f.home.path().join("config.toml"),
        format!(
            "[agents.build]\nenabled = false\n[codex]\nbinary = {}\n[claude]\nenabled = false\n",
            serde_json::to_string(&binary).unwrap()
        ),
    )
    .unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "codex",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    let sent = f.json(&["session", "send", id, "hold for approval"]);
    let deadline = Instant::now() + Duration::from_secs(120);
    let request = loop {
        let detail = f.json(&["session", "show", id]);
        if let Some(request) = detail["pending_approvals"][0]["id"].as_str() {
            break request.to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "initial turn did not request approval: {detail}"
        );
        thread::sleep(Duration::from_millis(50));
    };
    let out_file = f.home.path().join("steer-wait.out");
    let err_file = f.home.path().join("steer-wait.err");
    let mut args = vec![
        "session",
        "send",
        id,
        "extra guidance",
        "--steer",
        "--if-state",
        "awaiting-approval",
        "--wait",
    ];
    if as_json {
        args.push("--json");
    }
    let mut waiter = ChildGuard(
        f.cmd(&args)
            .stdout(std::fs::File::create(&out_file).unwrap())
            .stderr(std::fs::File::create(&err_file).unwrap())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let text = std::fs::read_to_string(if as_json { &out_file } else { &err_file }).unwrap();
        if text.contains(&request) {
            if as_json {
                // The approval reaches the JSON stream at least once, in one or
                // both of two forms. The daemon lists a request
                // before it publishes its `approval_requested` event (that
                // waits for the row's commit), and the waiter both subscribes
                // and reads the listed requests after the steer:
                // - the event can arrive first: the CLI prints it and leaves
                //   out the `pending_approvals` snapshot, which would repeat it;
                // - the snapshot can come first, and the event (published after
                //   that read) is still printed, because `--json` prints every
                //   live event: then both name the request;
                // - the event can be older than the subscription: only the
                //   snapshot names it.
                // So the check is: at least one line offers an approval, and
                // every approval offered is this request, for the sent turn.
                let lines: Vec<Value> = text
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect();
                let offers: Vec<&Value> = lines.iter().flat_map(offered_approvals).collect();
                assert!(!offers.is_empty(), "approval offered: {text}");
                for offer in offers {
                    assert_eq!(offer["id"], request, "{text}");
                    assert_eq!(offer["turn"], sent["turn"], "{text}");
                }
            } else {
                assert!(
                    text.contains(&format!("fleet session approve {id} {request}")),
                    "{text}"
                );
            }
            break;
        }
        assert!(
            waiter.try_wait().unwrap().is_none(),
            "waiter exited: {}",
            std::fs::read_to_string(&err_file).unwrap()
        );
        assert!(
            Instant::now() < deadline,
            "steer-and-wait hid the existing approval: {text}"
        );
        thread::sleep(Duration::from_millis(50));
    }
    f.ok(&["session", "steer", id, "finish"]);
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if let Some(status) = waiter.try_wait().unwrap() {
            assert!(
                status.success(),
                "{}",
                std::fs::read_to_string(&err_file).unwrap()
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "waiter did not follow the turn to completion"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
#[cfg(unix)]
fn steer_wait_displays_an_existing_approval() {
    steer_wait_shows_existing_approval(false);
}

#[test]
#[cfg(unix)]
fn steer_wait_emits_an_existing_approval_as_json() {
    steer_wait_shows_existing_approval(true);
}

#[test]
fn send_steer_wait_starts_an_idle_session_and_preserves_legacy_unsupported_exit() {
    let f = Fleet::new();
    let cwd = tempfile::tempdir().unwrap();
    let session = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let id = session["id"].as_str().unwrap();
    let reply = f.ok(&[
        "session",
        "send",
        id,
        "idle still starts",
        "--steer",
        "--if-state",
        "idle",
        "--wait",
    ]);
    assert!(reply.contains("echo: idle still starts"), "{reply}");
    let fragile = f.json(&[
        "session",
        "new",
        "--harness",
        "fake",
        "--agent",
        "fake:resume=0",
        "--cwd",
        cwd.path().to_str().unwrap(),
    ]);
    let fragile = fragile["id"].as_str().unwrap();
    f.ok(&["session", "stop", fragile]);
    for flags in [vec!["--if-state", "stopped"], vec!["--steer"]] {
        let mut args = vec!["session", "send", fragile, "cannot resume"];
        args.extend(flags);
        let refused = f.output(&args);
        assert_eq!(
            refused.status.code(),
            Some(1),
            "{}",
            String::from_utf8_lossy(&refused.stderr)
        );
    }
    let unsupported = f.output(&["session", "send", fragile, "legacy"]);
    assert_eq!(
        unsupported.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&unsupported.stderr)
    );
}

use fleet_test_tempdir as test_tempdir;
