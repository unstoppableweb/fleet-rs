//! Process-level tests: the real driver launching scripted stand-ins for the
//! `claude` binary. Unix only (the stand-ins are `sh` scripts).
#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code asserts by panicking"
)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_core::event::{EventKind, TurnInput, TurnOutcome};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode};
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SessionCredential};
use fleet_core::{SessionId, TurnId};
use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, Secret};
use fleet_harness::sink::{EventStream, channel};
use fleet_harness::{
    CloseMode, EnvInherit, HarnessDriver, HarnessError, HarnessEvent, McpServerSpec, McpTransport,
    ResumeMode, SessionSpec,
};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_proc::{ShutdownLadder, Supervisor};

#[path = "../../../tests/support/inline_attachment.rs"]
mod inline_attachment;

const APPEND: &str = "-fleet test marker\nélan";

const RECORD_LAUNCH: &str = r#"printf '%s\n' "$@" > "$FAKE_DIR/args.txt"
env > "$FAKE_DIR/env.txt"
pwd > "$FAKE_DIR/cwd.txt"
"#;

const PRELUDE: &str = r#"#!/bin/sh
reply_ok() {
  id=$(printf '%s' "$1" | sed 's/.*"request_id":"\([^"]*\)".*/\1/')
  printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{}}}\n' "$id"
}
"#;

const ECHO_LOOP: &str = r#"
while IFS= read -r line; do
  case "$line" in
    *'"subtype":"initialize"'*) printf '%s\n' "$line" > "$FAKE_DIR/initialize.txt"; reply_ok "$line" ;;
    *'"type":"user"'*)
      if [ -n "${FAKE_ATTACHMENT_FRAME:-}" ]; then printf '%s\n' "$line" > "$FAKE_ATTACHMENT_FRAME"; fi
      printf '{"type":"system","subtype":"init"}\n'
      printf '{"type":"system","subtype":"session_state_changed","state":"running"}\n'
      printf '{"type":"assistant","message":{"id":"m1","content":[{"type":"text","text":"pong"}]}}\n'
      printf '{"type":"result","subtype":"success","is_error":false,"result":"pong","total_cost_usd":0.001,"usage":{"input_tokens":1,"output_tokens":1}}\n'
      printf '{"type":"system","subtype":"session_state_changed","state":"idle"}\n' ;;
  esac
done
"#;

fn write_script(dir: &Path, body: &str) -> PathBuf {
    let path = dir.join("claude");
    // A warm-up call exits before the prelude runs (it records argv and env).
    let prelude = PRELUDE.replacen(
        "#!/bin/sh\n",
        "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\n",
        1,
    );
    std::fs::write(&path, format!("{prelude}{body}")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    // macOS checks a fresh executable on its first exec, which can take seconds
    // under load: pay that here, not inside a launch a test times.
    warm_up(&path);
    path
}

/// Runs a script once with the warm-up argument, retrying while another test's
/// fork still holds it open for writing (Linux ETXTBSY, errno 26).
fn warm_up(path: &Path) {
    for _ in 0..500 {
        match std::process::Command::new(path).arg("__warm_up__").status() {
            Err(e) if e.raw_os_error() == Some(26) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            status => {
                status.unwrap();
                return;
            }
        }
    }
    panic!("{} stayed busy (ETXTBSY) for 5 s", path.display());
}

struct Fixture {
    dir: tempfile::TempDir,
    supervisor: Supervisor,
}

impl Fixture {
    fn new(body: &str) -> (Self, ClaudeDriver) {
        Self::with_config(body, |_| {})
    }

    fn with_config(body: &str, tweak: impl FnOnce(&mut ClaudeConfig)) -> (Self, ClaudeDriver) {
        Self::from_script(&format!("{RECORD_LAUNCH}{body}"), tweak)
    }

    fn from_script(body: &str, tweak: impl FnOnce(&mut ClaudeConfig)) -> (Self, ClaudeDriver) {
        let dir = tempfile::tempdir().unwrap();
        let binary = write_script(dir.path(), body);
        let mut cfg = ClaudeConfig::with_binary(binary);
        // A hang guard for a healthy fake child, which a loaded host can start slowly.
        cfg.startup_timeout = Duration::from_secs(30);
        tweak(&mut cfg);
        let supervisor = Supervisor::new();
        let driver = ClaudeDriver::new(cfg, supervisor.clone());
        (Self { dir, supervisor }, driver)
    }

    fn spec(&self) -> SessionSpec {
        let mut spec = SessionSpec::new(
            SessionId::new(),
            HarnessKind::Claude,
            self.dir.path().into(),
        );
        spec.env.push((
            "FAKE_DIR".into(),
            Some(self.dir.path().to_string_lossy().into_owned()),
        ));
        spec
    }

    fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.dir.path().join(name)).unwrap()
    }
}

async fn next(stream: &mut EventStream) -> HarnessEvent {
    tokio::time::timeout(Duration::from_secs(30), stream.recv())
        .await
        .expect("timed out")
        .expect("stream ended")
}

async fn until(
    stream: &mut EventStream,
    done: impl Fn(&HarnessEvent) -> bool,
) -> Vec<HarnessEvent> {
    let mut out = Vec::new();
    loop {
        let ev = next(stream).await;
        let stop = done(&ev);
        out.push(ev);
        if stop {
            return out;
        }
    }
}

fn check_append(fx: &Fixture) {
    let frame: serde_json::Value = serde_json::from_str(&fx.read("initialize.txt")).unwrap();
    assert_eq!(
        (
            fx.read("args.txt").contains("-fleet test marker"),
            fx.read("env.txt").contains("-fleet test marker"),
            frame["request"]["appendSystemPrompt"]
                .as_str()
                .map(str::as_bytes),
        ),
        (false, false, Some(APPEND.as_bytes()))
    );
}

fn is_exit(e: &HarnessEvent) -> bool {
    matches!(e, HarnessEvent::Exited { .. })
}

#[tokio::test]
async fn launches_with_the_researched_argv_env_and_cwd() {
    let (fx, driver) = Fixture::new(ECHO_LOOP);
    let mut spec = fx.spec();
    let credential = SessionCredential::new(spec.session, [0x5a; 32]);
    let credential_value = credential.to_env_value();
    spec.env.push((SESSION_CREDENTIAL_ENV.into(), None));
    spec.credential = Some(credential);
    spec.model = Some("haiku".into());
    spec.permission_mode = PermissionMode::AcceptEdits;
    spec.system_prompt_append = Some(APPEND.into());
    spec.plugin_roots = vec!["/plugins/one".into()];
    spec.endpoint = Some(ResolvedEndpoint {
        name: "gw".into(),
        api: fleet_core::endpoint::EndpointApi::Anthropic,
        base_url: "http://127.0.0.1:9/r/tok".into(),
        auth: ResolvedAuth::Bearer(Secret::new("route-token")),
        headers: std::collections::BTreeMap::default(),
        compat: fleet_core::endpoint::EndpointCompat::default(),
        model_override: None,
    });
    spec.env.push(("CUSTOM_VAR".into(), Some("x".into())));
    let (sink, mut stream) = channel(64);
    let session = driver.open(spec, sink).await.unwrap();

    check_append(&fx);
    let args = fx.read("args.txt");
    let args: Vec<&str> = args.lines().collect();
    let session_id = session.native_ref().id.unwrap();
    assert_eq!(
        args,
        [
            "--output-format",
            "stream-json",
            "--verbose",
            "--input-format",
            "stream-json",
            "--permission-prompt-tool",
            "stdio",
            "--include-partial-messages",
            "--thinking-display=summarized",
            "--setting-sources=",
            "--strict-mcp-config",
            "--model=haiku",
            "--permission-mode=acceptEdits",
            &format!("--session-id={session_id}"),
            "--plugin-dir",
            "/plugins/one",
        ]
    );
    let env = fx.read("env.txt");
    let has = |kv: &str| env.lines().any(|l| l == kv);
    assert!(has("CLAUDE_CODE_ENTRYPOINT=fleet-rs"));
    assert!(has("CLAUDE_CODE_SDK_READS_SESSION_STATE=1"));
    assert!(has("ANTHROPIC_BASE_URL=http://127.0.0.1:9/r/tok"));
    assert!(has("ANTHROPIC_AUTH_TOKEN=route-token"));
    assert!(has("ANTHROPIC_API_KEY="));
    assert!(has(&format!("{SESSION_CREDENTIAL_ENV}={credential_value}")));
    assert!(has("CUSTOM_VAR=x"));
    assert!(!env.lines().any(|l| l.starts_with("CLAUDECODE=")));
    // cwd is the spec's cwd (compare canonical forms: /tmp symlinks).
    let cwd = std::fs::canonicalize(fx.read("cwd.txt").trim()).unwrap();
    assert_eq!(cwd, std::fs::canonicalize(fx.dir.path()).unwrap());
    session.close(CloseMode::Stop).await.unwrap();
    until(&mut stream, is_exit).await;
}

#[tokio::test]
async fn resume_and_fork_use_the_right_flags_and_ids() {
    let (fx, driver) = Fixture::new(ECHO_LOOP);
    let mut spec = fx.spec();
    spec.system_prompt_append = Some(APPEND.into());
    spec.resume = Some(NativeRef {
        id: Some("11111111-1111-4111-8111-111111111111".into()),
        extra: serde_json::Value::Null,
    });
    let (sink, _s) = channel(64);
    let session = driver.open(spec.clone(), sink).await.unwrap();
    check_append(&fx);
    assert_eq!(
        session.native_ref().id.as_deref(),
        Some("11111111-1111-4111-8111-111111111111")
    );
    let args = fx.read("args.txt");
    assert!(
        args.lines()
            .any(|l| l == "--resume=11111111-1111-4111-8111-111111111111")
    );
    assert!(!args.lines().any(|l| l == "--fork-session"));
    session.close(CloseMode::Park).await.unwrap();

    spec.resume_mode = ResumeMode::Fork {
        at: Some("22222222-2222-4222-8222-222222222222".into()),
    };
    let (sink, _s) = channel(64);
    let session = driver.open(spec, sink).await.unwrap();
    check_append(&fx);
    let new_id = session.native_ref().id.unwrap();
    assert_ne!(new_id, "11111111-1111-4111-8111-111111111111");
    let args = fx.read("args.txt");
    assert!(args.lines().any(|l| l == "--fork-session"));
    assert!(
        args.lines()
            .any(|l| l == "--resume-session-at=22222222-2222-4222-8222-222222222222")
    );
    assert!(args.lines().any(|l| l == format!("--session-id={new_id}")));
    session.close(CloseMode::Stop).await.unwrap();
}

#[tokio::test]
async fn effort_and_extra_mcp_servers_reach_the_cli_without_secrets_in_argv() {
    let (fx, driver) = Fixture::new(ECHO_LOOP);
    let mut spec = fx.spec();
    spec.reasoning_effort = Some("low".into());
    spec.mcp_servers = vec![McpServerSpec {
        name: "docs".into(),
        transport: McpTransport::Http {
            url: "https://mcp.example/path-token".into(),
            headers: vec![("Authorization".into(), "Bearer hdr-secret".into())],
        },
    }];
    let (sink, mut stream) = channel(64);
    let session = driver.open(spec, sink).await.unwrap();
    let args = fx.read("args.txt");
    assert!(args.lines().any(|l| l == "--effort=low"));
    assert!(args.lines().any(|l| l == "--strict-mcp-config"));
    let mcp = args
        .lines()
        .find(|l| l.starts_with("--mcp-config="))
        .expect("--mcp-config");
    assert!(
        !mcp.contains("hdr-secret") && !mcp.contains("path-token"),
        "{mcp}"
    );
    let env = fx.read("env.txt");
    assert!(
        env.lines()
            .any(|l| l == "FLEET_MCP_0_URL=https://mcp.example/path-token")
    );
    assert!(env.lines().any(|l| l == "FLEET_MCP_0_H0=Bearer hdr-secret"));
    session.close(CloseMode::Stop).await.unwrap();
    until(&mut stream, is_exit).await;
}

#[tokio::test]
async fn only_the_initialize_reply_confirms_file_mention_support() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("claude");
    let install = |version_action: &str, initialize: &str| {
        let next = dir.path().join("next");
        let script = format!(
            r#"#!/bin/sh
if [ "$1" = --version ]; then
    printf x >> "${{0%/*}}/count"
    {version_action}
fi
while IFS= read -r line; do
    case "$line" in
        *initialize*) id=$(printf %s "$line" | sed -E 's/.*"request_id":"([^"]+)".*/\1/'); printf '{{"type":"control_response","response":{{"subtype":"success","request_id":"%s","response":{initialize}}}}}\n' "$id";;
    esac
done
"#
        );
        std::fs::write(&next, script).unwrap();
        std::fs::set_permissions(&next, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::rename(next, &binary).unwrap();
    };
    let supervisor = Supervisor::new();
    let driver = ClaudeDriver::new(ClaudeConfig::with_binary(&binary), supervisor.clone());
    for (probe, reply, supported, reads, opens) in [
        ("echo 2.1.248; exit 0", "{}", false, 0, 1),
        ("exit 1", r#"{"claude_code_version":"2.1.248"}"#, true, 0, 1),
        (
            "echo 2.1.248; exit 0",
            r#"{"claude_code_version":"2.1.247"}"#,
            false,
            0,
            1,
        ),
    ] {
        install(probe, reply);
        for _ in 0..opens {
            let spec = SessionSpec::new(SessionId::new(), HarnessKind::Claude, dir.path().into());
            let (sink, mut stream) = channel(256);
            let session = driver.open(spec, sink).await.unwrap();
            let answer = session
                .start_turn(TurnId::new(), TurnInput::text("read @./notes"))
                .await;
            assert_eq!(answer.is_ok(), supported);
            session.close(CloseMode::Stop).await.unwrap();
            until(&mut stream, is_exit).await;
            assert_eq!(supervisor.live_count(), 0);
            assert_eq!(
                std::fs::metadata(dir.path().join("count")).map_or(0, |meta| meta.len()),
                reads
            );
        }
    }
}

#[tokio::test]
async fn inline_attachment_delivers_prepared_bytes() {
    let (fixture, driver) = Fixture::from_script(ECHO_LOOP, |_| {});
    let mut spec = fixture.spec();
    spec.env.push((
        "FAKE_ATTACHMENT_FRAME".into(),
        Some(
            fixture
                .dir
                .path()
                .join("frame.json")
                .to_str()
                .unwrap()
                .into(),
        ),
    ));
    let (path, input) =
        inline_attachment::prepared(fixture.dir.path(), spec.session, "colors.gif", true);
    let (sink, mut stream) = channel(256);
    let session = driver.open(spec, sink).await.unwrap();
    let sent = session.start_turn(TurnId::new(), input).await;
    assert!(
        path.with_extension("original").exists(),
        "read boundary was not reached"
    );
    sent.unwrap();
    until(&mut stream, |event| {
        matches!(event, HarnessEvent::Event(EventKind::TurnEnded { .. }))
    })
    .await;
    let frame: serde_json::Value = serde_json::from_str(&fixture.read("frame.json")).unwrap();
    assert_eq!(frame["message"]["content"][0]["type"], "image");
    assert_eq!(
        frame["message"]["content"][0]["source"]["data"],
        inline_attachment::ENCODED
    );
    session.close(CloseMode::Park).await.unwrap();
    until(&mut stream, is_exit).await;
}

#[tokio::test]
async fn a_turn_runs_end_to_end_and_close_reaps_the_process() {
    let (fx, driver) = Fixture::new(ECHO_LOOP);
    let (sink, mut stream) = channel(256);
    let mut spec = fx.spec();
    spec.system_prompt_append = Some(APPEND.into());
    let session = driver.open(spec, sink).await.unwrap();
    assert_eq!(fx.supervisor.live_count(), 1);
    assert_eq!(driver.open_sessions(), 1);

    session
        .start_turn(TurnId::new(), TurnInput::text("ping"))
        .await
        .unwrap();
    let evs = until(&mut stream, |e| {
        matches!(e, HarnessEvent::Event(EventKind::TurnEnded { .. }))
    })
    .await;
    assert!(matches!(
        evs.last(),
        Some(HarnessEvent::Event(EventKind::TurnEnded { outcome: TurnOutcome::Completed, usage: Some(u), .. })) if u.cost_usd == Some(0.001)
    ));

    session.close(CloseMode::Park).await.unwrap();
    let evs = until(&mut stream, is_exit).await;
    assert_eq!(evs.last(), Some(&HarnessEvent::Exited { error: None }));
    assert_eq!(fx.supervisor.live_count(), 0, "child reaped");
    assert_eq!(driver.open_sessions(), 0);
}

#[tokio::test]
async fn a_crash_mid_turn_reports_exit_code_and_stderr_tail() {
    let body = r#"
while IFS= read -r line; do
  case "$line" in
    *'"subtype":"initialize"'*) reply_ok "$line" ;;
    *'"type":"user"'*) echo "fatal: something broke" >&2; exit 3 ;;
  esac
done
"#;
    let (fx, driver) = Fixture::new(body);
    let (sink, mut stream) = channel(256);
    let session = driver.open(fx.spec(), sink).await.unwrap();
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("go"))
        .await
        .unwrap();
    let evs = until(&mut stream, is_exit).await;
    let ended = evs
        .iter()
        .find_map(|e| match e {
            HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) => Some(outcome),
            _ => None,
        })
        .expect("turn ended");
    let TurnOutcome::Failed { message, retryable } = ended else {
        panic!("expected failure, got {ended:?}");
    };
    assert!(*retryable);
    assert!(message.contains("exit code 3"), "{message}");
    assert!(message.contains("fatal: something broke"), "{message}");
    let Some(HarnessEvent::Exited { error: Some(e) }) = evs.last() else {
        panic!("exit with error expected");
    };
    assert!(e.contains("exit code 3") && e.contains("fatal: something broke"));
}

#[tokio::test]
async fn startup_failure_surfaces_stderr_in_the_launch_error() {
    let body = "echo 'No conversation found with session ID: x' >&2\nexit 1\n";
    let (fx, driver) = Fixture::new(body);
    let (sink, _stream) = channel(8);
    let err = driver.open(fx.spec(), sink).await.unwrap_err();
    assert!(
        matches!(&err, HarnessError::Launch { message, .. } if message.contains("No conversation found")),
        "{err:?}"
    );
    assert_eq!(fx.supervisor.live_count(), 0);
    assert_eq!(driver.open_sessions(), 0);
}

#[tokio::test]
async fn appended_prompt_is_not_in_initialize_failure_diagnostics() {
    for response in [CONTROL_FAILURE, RESULT_FAILURE, ""] {
        check_initialize_failure(response, "", false).await;
    }
}

#[tokio::test]
async fn append_startup_classifies_numeric_401() {
    let response = RESULT_FAILURE.replace(
        "\"is_error\":true",
        "\"is_error\":true,\"api_error_status\":401",
    );
    check_initialize_failure(&response, "", true).await;
}

#[tokio::test]
async fn append_startup_classifies_terminal_auth_status() {
    check_initialize_failure(CONTROL_FAILURE, r#", "isAuthenticating":false"#, true).await;
    check_initialize_failure("", r#", "isAuthenticating":false"#, true).await;
}

#[tokio::test]
async fn echoed_auth_word_does_not_classify_as_auth() {
    check_initialize_failure(
        &CONTROL_FAILURE.replace("MARKER", "login MARKER"),
        "",
        false,
    )
    .await;
}

const CONTROL_FAILURE: &str = r#"{"type":"control_response","response":{"subtype":"error","request_id":"%s","error":"MARKER"}}"#;
const RESULT_FAILURE: &str =
    r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["MARKER"]}"#;

async fn check_initialize_failure(response: &str, auth_status: &str, auth: bool) {
    const MARKER: &str = "fleet-initialize-echo-marker";
    let response = response.replace("MARKER", MARKER);
    let body = format!(
        r#"IFS= read -r line
case "$line $*" in *'{MARKER}'*) ;; *) exit 2 ;; esac
printf yes > "$FAKE_DIR/echoed.txt"
id=$(printf '%s' "$line" | sed 's/.*"request_id":"\([^"]*\)".*/\1/')
echo 'Unauthorized: {MARKER}' >&2
if [ -n '{response}{auth_status}' ]; then
    printf '%s\n' '{{"type":"auth_status","error":"{MARKER}"{auth_status}}}'
fi
if [ -n '{response}' ]; then printf '{response}\n' "$id"; fi
"#
    );
    let (fx, driver) = Fixture::new(&body);
    let mut spec = fx.spec();
    spec.system_prompt_append = Some(if response.contains("login") {
        format!("login {MARKER}")
    } else {
        MARKER.into()
    });
    let path = fx.dir.path().join("log.txt");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(std::fs::File::create(&path).unwrap())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let (sink, mut stream) = channel(64);
    let error = driver.open(spec, sink).await.unwrap_err();
    let mut event_echo = false;
    while let Some(event) = tokio::time::timeout(Duration::from_secs(30), stream.recv())
        .await
        .unwrap()
    {
        event_echo |= format!("{event:?}").contains(MARKER);
    }
    let logs = std::fs::read_to_string(path).unwrap();
    assert_eq!(fx.read("echoed.txt"), "yes");
    assert!(logs.contains("spawned child"));
    assert_eq!(
        (
            format!("{error:?}").contains(MARKER),
            event_echo,
            logs.contains(MARKER)
        ),
        (false, false, false)
    );
    assert_eq!(matches!(error, HarnessError::Auth(_)), auth, "{error:?}");
}

#[tokio::test]
async fn appended_prompt_is_not_in_first_native_init_diagnostics() {
    const MARKER: &str = "fleet-native-init-echo-marker";
    let body = r#"
IFS= read -r init
reply_ok "$init"
IFS= read -r user
case "$user" in *'"type":"user"'*) ;; *) exit 2 ;; esac
printf '{"type":"system","subtype":"init","plugin_errors":["fleet-native-init-echo-marker"],"permissionMode":"fleet-native-init-echo-marker"}\n'
printf '{"type":"assistant","message":{"id":"m1","content":[{"type":"text","text":"ordinary reply"}]}}\n'
echo 'fleet-native-init-echo-marker' >&2
exit 3
"#;
    let (fx, driver) = Fixture::new(body);
    let mut spec = fx.spec();
    spec.system_prompt_append = Some(MARKER.into());
    let path = fx.dir.path().join("log.txt");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(std::fs::File::create(&path).unwrap())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let (sink, mut stream) = channel(64);
    let session = driver.open(spec, sink).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("go"))
        .await
        .unwrap();
    let events = format!("{:?}", until(&mut stream, is_exit).await);
    let logs = std::fs::read_to_string(path).unwrap();
    assert!(
        events.contains("plugin_error") && events.contains(r#"Text { text: "ordinary reply" }"#)
    );
    assert!(logs.contains("spawned child"));
    assert_eq!(
        (events.contains(MARKER), logs.contains(MARKER)),
        (false, false)
    );
}

#[tokio::test]
async fn a_silent_child_times_out_the_handshake_and_is_killed() {
    // The child outlives the reap wait below, so only the kill can end it.
    let (fx, driver) = Fixture::with_config("sleep 600\n", |c| {
        c.startup_timeout = Duration::from_millis(300);
    });
    let (sink, _stream) = channel(8);
    let err = driver.open(fx.spec(), sink).await.unwrap_err();
    assert!(matches!(err, HarnessError::Timeout(_)), "{err:?}");
    // The group kill is asynchronous; the supervisor reaps shortly after.
    for _ in 0..600 {
        if fx.supervisor.live_count() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("child still alive after a failed open");
}

#[tokio::test]
async fn missing_binary_and_missing_cwd_are_launch_errors() {
    let supervisor = Supervisor::new();
    let driver = ClaudeDriver::new(
        ClaudeConfig::with_binary("/definitely/not/claude"),
        supervisor,
    );
    let (sink, _s) = channel(8);
    let spec = SessionSpec::new(SessionId::new(), HarnessKind::Claude, std::env::temp_dir());
    let err = driver.open(spec, sink).await.unwrap_err();
    assert!(matches!(err, HarnessError::Launch { .. }), "{err:?}");

    let (fx, driver) = Fixture::new(ECHO_LOOP);
    let mut spec = fx.spec();
    spec.cwd = "/definitely/not/a/dir".into();
    let (sink, _s) = channel(8);
    let err = driver.open(spec, sink).await.unwrap_err();
    assert!(matches!(err, HarnessError::Launch { .. }), "{err:?}");
}

#[tokio::test]
async fn process_hook_runs_before_initialize_and_reports_the_child_pid() {
    let body = r#"
# Wait briefly for the hook before consuming initialize. This makes a callback
# that runs only after initialization observably too late, without a long hang.
for _ in 1 2 3 4 5 6 7 8 9 10; do
  [ -f "$FAKE_DIR/hook-pid.txt" ] && break
  sleep 0.01
done
if [ -f "$FAKE_DIR/hook-pid.txt" ]; then
  printf yes > "$FAKE_DIR/hook-before-initialize.txt"
else
  printf no > "$FAKE_DIR/hook-before-initialize.txt"
fi
while IFS= read -r line; do
  case "$line" in *'"subtype":"initialize"'*) reply_ok "$line"; break ;; esac
done
"#;
    let (fx, driver) = Fixture::new(body);
    let mut spec = fx.spec();
    let pid_path = fx.dir.path().join("hook-pid.txt");
    spec.on_process = Some(Arc::new(move |pid| {
        let _ = std::fs::write(&pid_path, pid.to_string());
    }));
    let (sink, _stream) = channel(8);
    let session = driver.open(spec, sink).await.unwrap();

    assert_eq!(fx.read("hook-before-initialize.txt"), "yes");
    assert_eq!(
        fx.read("hook-pid.txt").parse::<u32>().unwrap(),
        session.os_pid().unwrap()
    );
    session.close(CloseMode::Stop).await.unwrap();
}

#[tokio::test]
async fn a_child_that_ignores_eof_and_term_is_killed_by_the_ladder() {
    let body = r#"
trap '' TERM
while IFS= read -r line; do
  case "$line" in *'"subtype":"initialize"'*) reply_ok "$line"; break ;; esac
done
# Ignore EOF and SIGTERM: only SIGKILL stops this.
while :; do sleep 0.1; done
"#;
    let (fx, driver) = Fixture::with_config(body, |c| {
        c.shutdown = ShutdownLadder::default()
            .grace_stdin(Duration::from_millis(100))
            .grace_term(Duration::from_millis(100))
            .grace_kill(Duration::from_secs(5));
    });
    let (sink, mut stream) = channel(64);
    let session = driver.open(fx.spec(), sink).await.unwrap();
    let started = std::time::Instant::now();
    session.close(CloseMode::Stop).await.unwrap();
    // `close` only starts the stop; it must not wait for the ladder.
    // Under the 5 s grace_kill, so a close that waited for the ladder fails.
    assert!(started.elapsed() < Duration::from_secs(3));
    let evs = until(&mut stream, is_exit).await;
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "ladder took too long"
    );
    assert_eq!(fx.supervisor.live_count(), 0);
    assert_eq!(evs.last(), Some(&HarnessEvent::Exited { error: None }));
}

#[tokio::test]
async fn driver_shutdown_stops_every_open_session() {
    let (fx, driver) = Fixture::new(ECHO_LOOP);
    let mut streams = Vec::new();
    let mut sessions = Vec::new();
    for _ in 0..3 {
        let (sink, stream) = channel(64);
        sessions.push(driver.open(fx.spec(), sink).await.unwrap());
        streams.push(stream);
    }
    assert_eq!(fx.supervisor.live_count(), 3);
    driver.shutdown().await;
    assert_eq!(fx.supervisor.live_count(), 0);
    for stream in &mut streams {
        let evs = until(stream, is_exit).await;
        assert_eq!(evs.last(), Some(&HarnessEvent::Exited { error: None }));
    }
    drop(sessions);
}

/// Cargo sets `CARGO_*` for every test process: stand-ins for "a variable the
/// daemon has that the agent must not".
const DAEMON_ONLY_VAR: &str = "CARGO_PKG_NAME";

async fn child_env(inherit: EnvInherit) -> String {
    let (fx, driver) = Fixture::new(ECHO_LOOP);
    let mut spec = fx.spec();
    spec.env.push(("KEEP_ME".into(), Some("1".into())));
    spec.env_inherit = inherit;
    let (sink, mut stream) = channel(8);
    let session = driver.open(spec, sink).await.unwrap();
    let env = fx.read("env.txt");
    session.close(CloseMode::Stop).await.unwrap();
    until(&mut stream, is_exit).await;
    env
}

#[tokio::test]
async fn the_default_environment_is_the_minimal_allowlist() {
    assert_eq!(EnvInherit::default(), EnvInherit::Minimal);
    let env = child_env(EnvInherit::default()).await;
    assert!(env.lines().any(|l| l == "KEEP_ME=1"), "spec env is applied");
    assert!(env.lines().any(|l| l.starts_with("PATH=")));
    assert!(
        !env.lines().any(|l| l.starts_with("CARGO_")),
        "the daemon's own variables must not leak into the agent"
    );
}

#[tokio::test]
async fn minimal_plus_adds_exactly_the_named_variables() {
    let env = child_env(EnvInherit::MinimalPlus(vec![DAEMON_ONLY_VAR.to_owned()])).await;
    assert!(
        env.lines()
            .any(|l| l.starts_with(&format!("{DAEMON_ONLY_VAR}=")))
    );
    assert!(!env.lines().any(|l| l.starts_with("CARGO_PKG_VERSION=")));
}

#[tokio::test]
async fn all_inherits_the_daemon_environment() {
    let env = child_env(EnvInherit::All).await;
    assert!(
        env.lines()
            .any(|l| l.starts_with(&format!("{DAEMON_ONLY_VAR}=")))
    );
    // `CLAUDECODE` is still removed so the child does not think it is nested.
    assert!(!env.lines().any(|l| l.starts_with("CLAUDECODE=")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_launch_and_resume_pass_both_permission_flags() {
    for resume in [false, true] {
        let (fx, driver) = Fixture::new(ECHO_LOOP);
        let mut spec = fx.spec();
        spec.permission_mode = PermissionMode::FullAccess;
        if resume {
            spec.resume = Some(NativeRef {
                id: Some("11111111-1111-4111-8111-111111111111".into()),
                extra: serde_json::Value::Null,
            });
        }
        let (sink, _stream) = channel(64);
        let session = driver.open(spec, sink).await.unwrap();
        let args = fx.read("args.txt");
        assert!(
            args.lines()
                .any(|a| a == "--permission-mode=bypassPermissions")
        );
        assert!(
            args.lines()
                .any(|a| a == "--allow-dangerously-skip-permissions")
        );
        assert!(!args.lines().any(|a| a == "--dangerously-skip-permissions"));
        session.close(CloseMode::Stop).await.unwrap();
        driver.shutdown().await;
    }
}
