//! The real stdio transport: `fleet serve mcp` as a child process
//! speaking newline-delimited JSON-RPC over its pipes, against a real `fleetd`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use super::Fleet;
use super::daemon_guard::AsyncChildGuard;
use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::process::Command;

#[cfg(unix)]
fn effort_test_agent(fleet: &Fleet) -> std::path::PathBuf {
    use std::io::Write as _;

    use std::os::unix::fs::PermissionsExt as _;

    let agent = fleet.home.path().join("mock-agy");
    std::fs::write(
        &agent,
        r#"#!/bin/sh
if [ "$1" = --version ]; then
    echo '1.5.20'
    exit 0
fi
model='{"id":"model","name":"Model","category":"model","type":"select","currentValue":"neon","options":[{"value":"neon","name":"Neon"}]}'
low='{"value":"low","name":"Low"}'
high='{"value":"high","name":"High"}'
options() {
    printf '[%s,{"id":"thought_level","name":"Thinking Level","category":"thought_level","type":"select","currentValue":"%s","options":[%s]}]' "$model" "$1" "$2"
}
while IFS= read -r line; do
    id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+|"[^"]+").*/\1/p')
    [ -n "$id" ] || continue
    case "$line" in
        *'"initialize"'*)
            result='{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.5.20"}}' ;;
        *'"session/new"'*)
            model_sets=0
            if [ -f "$0.no-model" ]; then
                result='{"sessionId":"effort-test","configOptions":[]}'
            else
                result=$(printf '{"sessionId":"effort-test","configOptions":%s}' "$(options low "$low,$high")")
            fi ;;
        *'"configId":"model"'*)
            printf '%s\n' model >> "$0.log"
            model_sets=$((model_sets + 1))
            if [ "$model_sets" = 1 ]; then
                result=$(printf '{"configOptions":%s}' "$(options low "$low,$high")")
            else
                result=$(printf '{"configOptions":[%s]}' "$model")
            fi ;;
        *'"configId":"thought_level"'*'"value":"high"'*)
            printf '%s\n' thought_level=high >> "$0.log"
            result=$(printf '{"configOptions":%s}' "$(options high "$low,$high")") ;;
        *'"session/prompt"'*)
            printf '%s\n' prompt >> "$0.log"
            result='{"stopReason":"end_turn"}' ;;
        *) result='{}' ;;
    esac
    printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$result"
done
"#,
    )
    .unwrap();
    std::fs::set_permissions(&agent, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut config = std::fs::OpenOptions::new()
        .append(true)
        .open(fleet.home.path().join("config.toml"))
        .unwrap();
    writeln!(
        config,
        "\n[antigravity]\nbinary = {:?}",
        agent.to_str().unwrap()
    )
    .unwrap();
    agent.with_extension("log")
}

#[cfg(unix)]
fn start_effort_test(fleet: &Fleet, effort: &str, extra: &[&str]) -> std::process::Output {
    let mut args = vec![
        "session",
        "new",
        "--harness",
        "acp",
        "--agent",
        "antigravity",
        "--cwd",
        fleet.home.path().to_str().unwrap(),
        "--model",
        "neon",
        "--effort",
        effort,
        "--prompt",
        "hello",
    ];
    args.extend(extra);
    fleet.output(&args)
}

#[cfg(unix)]
#[test]
fn agy_first_prompt_uses_one_effort_confirmation() {
    let fleet = Fleet::new();
    let log = effort_test_agent(&fleet);
    let output = start_effort_test(&fleet, "high", &[]);
    assert!(output.status.success(), "{output:?}");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(
        calls.lines().filter(|call| *call == "model").count(),
        1,
        "{calls}"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let calls = std::fs::read_to_string(&log).unwrap();
        if calls.ends_with("prompt\n") {
            assert_eq!(calls, "model\nthought_level=high\nprompt\n");
            break;
        }
        assert!(std::time::Instant::now() < deadline, "no prompt: {calls}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(unix)]
#[test]
fn agy_wait_follows_the_initial_prompt_without_resending_it() {
    let fleet = Fleet::new();
    let log = effort_test_agent(&fleet);
    let output = start_effort_test(&fleet, "high", &["--wait", "--json"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        std::fs::read_to_string(log).unwrap(),
        "model\nthought_level=high\nprompt\n"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let result: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(result["type"], "result", "{stdout}");
}

#[cfg(unix)]
#[test]
fn agy_wait_reports_the_initial_effort_refusal() {
    let fleet = Fleet::new();
    let log = effort_test_agent(&fleet);
    let output = start_effort_test(&fleet, "xhigh", &["--wait"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{output:?}");
    assert!(
        stderr.contains("create session")
            && stderr.contains("the agent offers no reasoning effort `xhigh`"),
        "{stderr}"
    );
    assert_eq!(std::fs::read_to_string(log).unwrap(), "model\n");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_create_with_effort_keeps_the_session_on_an_unrelated_initial_refusal() {
    let fleet = Fleet::new();
    let log = effort_test_agent(&fleet);
    std::fs::write(log.with_extension("no-model"), "").unwrap();
    let (_client, notices) = watch_effort_test(&fleet).await;
    let cwd = fleet_test_tempdir::tempdir().unwrap();
    let output = fleet.output(&[
        "session",
        "new",
        "--harness",
        "acp",
        "--agent",
        "antigravity",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--effort",
        "high",
        "--prompt",
        "hello",
        "--json",
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let session: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(session["state"]["state"], "idle", "{session}");
    initial_prompt_notices(notices, session["id"].as_str().unwrap().parse().unwrap()).await;
    assert!(!log.exists());
}

#[cfg(unix)]
async fn watch_effort_test(fleet: &Fleet) -> (fleet_client::Client, fleet_client::Subscription) {
    fleet.ok(&["harnesses"]);
    let client = fleet_client::Client::connect(&fleet_client::Paths::new(fleet.home.path()))
        .await
        .unwrap();
    let events = client
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .await
        .unwrap();
    (client, events)
}

#[cfg(unix)]
async fn initial_prompt_notices(
    mut events: fleet_client::Subscription,
    session: fleet_core::SessionId,
) -> Vec<String> {
    use fleet_client::SubscriptionItem;
    use fleet_core::event::EventKind;
    use fleet_protocol::EventBody;

    tokio::time::timeout(Duration::from_secs(10), async {
        let mut notices = Vec::new();
        loop {
            if let SubscriptionItem::Event(envelope) = events.next().await.unwrap()
                && let EventBody::Session { event, .. } = envelope.body
                && event.session == session
                && let EventKind::Notice { notice } = event.kind
            {
                notices.push(notice.code.to_string());
                if notice.code == "initial_prompt_failed" {
                    return notices;
                }
            }
        }
    })
    .await
    .expect("the daemon announces the refused initial prompt")
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_startup_effort_refusal_rolls_back_initial_attachments() {
    use fleet_core::{attachment::AttachmentRequest, event::TurnInput};
    use fleet_protocol::request::{CreateSession, SessionFilter};

    let fleet = Fleet::new();
    let log = effort_test_agent(&fleet);
    let cwd = fleet_test_tempdir::tempdir().unwrap();
    let attachment = cwd.path().join("synthetic.txt");
    std::fs::write(&attachment, "attachment to roll back").unwrap();
    let (client, events) = watch_effort_test(&fleet).await;
    let mut request: CreateSession = serde_json::from_value(json!({
        "harness": {"kind": "acp", "agent": "antigravity"}, "cwd": cwd.path(),
        "model": "neon", "reasoning_effort": "xhigh"
    }))
    .unwrap();
    request.initial_prompt =
        Some(TurnInput::text("hello").with_attachments([AttachmentRequest::new(attachment)]));
    let error = client.create_session(request).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the agent offers no reasoning effort `xhigh`"),
        "{error}"
    );
    assert_eq!(std::fs::read_to_string(log).unwrap(), "model\n");
    let sessions = client.all_sessions(SessionFilter::default()).await.unwrap();
    assert_eq!(sessions.len(), 1);
    let session = sessions[0].id;
    let notices = initial_prompt_notices(events, session).await;
    let folder = fleet
        .home
        .path()
        .join("attachments")
        .join(session.to_string());
    let mut copies = std::fs::read_dir(folder).expect("read the session attachment folder");
    let first = copies.next().transpose().expect("read the first entry");
    let extra = copies.next().transpose().expect("read the next entry");
    assert!(
        extra.is_none()
            && first.is_none_or(|entry| {
                let file_type = entry.file_type().expect("read the attachment entry type");
                entry.file_name() == ".operations"
                    && file_type.is_dir()
                    && std::fs::read_dir(entry.path())
                        .expect("read the attachment workspace")
                        .next()
                        .transpose()
                        .expect("read the attachment workspace entry")
                        .is_none()
            }),
        "initial attachment copy was kept; notices: {notices:?}"
    );
    assert!(
        !notices.iter().any(|code| code == "delivery_unknown"),
        "{notices:?}"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_create_retry_returns_the_recorded_effort_refusal() {
    use fleet_core::event::TurnInput;
    use fleet_protocol::{RequestBody, RequestMeta, SessionFilter};

    let fleet = Fleet::new();
    let log = effort_test_agent(&fleet);
    let (client, _events) = watch_effort_test(&fleet).await;
    let mut request: fleet_protocol::CreateSession = serde_json::from_value(json!({
        "harness": {"kind": "acp", "agent": "antigravity"}, "cwd": fleet.home.path(),
        "model": "neon", "reasoning_effort": "xhigh"
    }))
    .unwrap();
    request.initial_prompt = Some(TurnInput::text("hello"));
    let key = RequestMeta::idempotent("effort-refusal");
    let first = client
        .request_with(key.clone(), RequestBody::CreateSession(request.clone()))
        .await
        .unwrap_err();
    let retry = client
        .request_with(key, RequestBody::CreateSession(request))
        .await
        .unwrap_err();
    assert_eq!(first.to_string(), retry.to_string());
    assert!(
        first
            .to_string()
            .contains("the agent offers no reasoning effort `xhigh`")
    );
    assert_eq!(std::fs::read_to_string(log).unwrap(), "model\n");
    assert_eq!(
        client
            .all_sessions(SessionFilter::default())
            .await
            .unwrap()
            .len(),
        1
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_startup_effort_refusal_reaches_cli_and_mcp() {
    let cli = Fleet::new();
    let cli_log = effort_test_agent(&cli);
    let output = start_effort_test(&cli, "xhigh", &[]);
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let reason = "the agent offers no reasoning effort `xhigh`";
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(reason),
        "{output:?}"
    );
    assert_eq!(std::fs::read_to_string(cli_log).unwrap(), "model\n");

    let mcp = Fleet::new();
    let mcp_log = effort_test_agent(&mcp);
    let mut child = Command::from(mcp.cmd(&["serve", "mcp"]))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map(AsyncChildGuard)
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut send = async |message: Value| {
        stdin
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    };
    send(
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "effort-test", "version": "0"}}}),
    )
    .await;
    assert!(next_response(&mut stdout, 1).await["result"].is_object());
    send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"})).await;
    send(
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
        "name": "fleet_session_create", "arguments": {
            "harness": "acp", "agent": "antigravity", "cwd": mcp.home.path(),
            "model": "neon", "effort": "xhigh", "prompt": "hello"}}}),
    )
    .await;
    let reply = next_response(&mut stdout, 2).await;
    assert_eq!(reply["result"]["isError"], true, "{reply}");
    let text = reply["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains(&format!("InvalidRequest: {reason}")),
        "{reply}"
    );
    assert_eq!(std::fs::read_to_string(mcp_log).unwrap(), "model\n");

    drop(send);
    drop(stdin);
    assert!(
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stdio_server_speaks_mcp_over_pipes() {
    let fleet = Fleet::new();
    let mut child = Command::from(fleet.cmd(&["serve", "mcp"]))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .map(AsyncChildGuard)
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();

    let mut send = async |message: Value| {
        stdin
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();
    };

    send(
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "stdio-test", "version": "0"}}}),
    )
    .await;
    let init = next_response(&mut stdout, 1).await;
    assert_eq!(init["result"]["serverInfo"]["name"], "fleet-mcp", "{init}");
    assert!(
        init["result"]["capabilities"]["tools"].is_object(),
        "{init}"
    );
    send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"})).await;

    send(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})).await;
    let list = next_response(&mut stdout, 2).await;
    assert_eq!(
        list["result"]["tools"].as_array().unwrap().len(),
        super::expected_tools::EXPECTED_TOOLS.len(),
        "{list}"
    );

    assert!(
        list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "fleet_session_endpoint")
    );

    send(json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {"name": "fleet_status", "arguments": {}}}))
    .await;
    let status = next_response(&mut stdout, 3).await;
    assert_eq!(status["result"]["isError"], false, "{status}");
    let body: Value =
        serde_json::from_str(status["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(body["pid"].as_u64().unwrap() > 0);

    // Closing stdin ends the server cleanly.
    drop(send);
    drop(stdin);
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .expect("server exits when stdin closes")
        .unwrap();
    assert!(exit.success(), "{exit}");
}

/// Reads lines until the JSON-RPC response with `id`; every line on stdout
/// must be a JSON-RPC message (nothing else may pollute the channel).
async fn next_response(
    stdout: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    id: u64,
) -> Value {
    loop {
        let line = tokio::time::timeout(Duration::from_secs(60), stdout.next_line())
            .await
            .expect("timed out waiting for the server")
            .unwrap()
            .expect("server closed stdout");
        let message: Value = serde_json::from_str(&line)
            .unwrap_or_else(|e| panic!("non-JSON on stdout ({e}): {line}"));
        assert_eq!(message["jsonrpc"], "2.0", "{line}");
        if message["id"] == id {
            return message;
        }
    }
}

#[tokio::test]
async fn a_panicking_stdio_test_reaps_its_server_without_runtime_assistance() {
    use futures::FutureExt as _;
    let fleet = Fleet::new();
    let mut child = Command::from(fleet.cmd(&["serve", "mcp"]))
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(false)
        .spawn()
        .map(AsyncChildGuard)
        .unwrap();
    let pid = child.id().unwrap();
    // Keep stdin open outside the unwind: EOF cannot make the server exit,
    // and this single-thread runtime cannot poll an orphan reaper meanwhile.
    let _stdin = child.stdin.take().unwrap();
    let result = std::panic::AssertUnwindSafe(async move {
        let _fleet = fleet;
        let _child = child;
        panic!("simulated stdio assertion failure");
    })
    .catch_unwind()
    .await;
    assert!(result.is_err());
    let pid = rustix::process::Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
    assert!(rustix::process::test_kill_process(pid).is_err());
}
