//! End-to-end tests: the real `AcpDriver` against the mock ACP agent
//! subprocess (`tests/support/mock_agent.rs`, built by cargo as a bin target
//! and exposed here as `CARGO_BIN_EXE_fleet-acp-mock-agent`).

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "test helpers fail loudly with a message"
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use fleet_core::endpoint::{EndpointApi, EndpointCompat};
use fleet_core::event::{
    ContentBlock, Decision, DecisionEffect, Delta, EventKind, Item, ItemBody, Severity, ToolStatus,
    TurnInput, TurnOutcome,
};
use fleet_core::model::{HarnessKind, ModelHold, NativeRef, PermissionMode, UsageLimitKind};
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, Secret};
use fleet_harness::sink::{EventStream, HarnessEvent, channel};
use fleet_harness::tools::{
    InjectedTools, McpHttpRoute, McpServerSpec, McpTransport, ToolCallCtx, ToolDef, ToolHost,
    ToolOutput,
};
use fleet_harness::{
    AuthorityEpoch, CloseMode, EnvInherit, HarnessDriver, HarnessError, HarnessSession, ResumeMode,
    SessionSpec, SettingNow, StartupEffortCheck, TurnModelEvent,
};
#[cfg(unix)]
use fleet_harness_acp::PluginFolders;
use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig, EndpointEnvMapping};
use fleet_proc::{ShutdownLadder, Supervisor};

#[path = "support/questions.rs"]
mod questions;

#[cfg(not(windows))]
#[path = "../../../tests/support/inline_attachment.rs"]
mod inline_attachment;

#[cfg(windows)]
mod inline_attachment {
    use std::fs;
    use std::path::{Path, PathBuf};

    use fleet_core::SessionId;
    use fleet_core::attachment::{Attachment, AttachmentKind, paths::PreparedAttachment};
    use fleet_core::event::{ContentBlock, TurnInput};

    pub(super) const ENCODED: &str = "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==";
    const IMAGE: &[u8] =
        b"GIF89a\x01\0\x01\0\x80\0\0\0\0\0\xff\xff\xff,\0\0\0\0\x01\0\x01\0\0\x02\x01L\0;";

    pub(super) fn prepared(
        home: &Path,
        owner: SessionId,
        name: &str,
        swap: bool,
    ) -> (PathBuf, TurnInput) {
        let canonical = home.canonicalize().unwrap();
        let base = canonical
            .to_str()
            .and_then(|s| s.strip_prefix(r"\\?\"))
            .map_or_else(|| canonical.clone(), PathBuf::from);
        let dir = base.join("attachments").join(owner.to_string());
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        fs::write(&path, IMAGE).unwrap();
        let mut copy =
            PreparedAttachment::bind(&base, owner, &path, fs::File::open(&path).unwrap()).unwrap();
        if swap {
            copy.set_before_read(|path| {
                let err = fs::rename(path, path.with_extension("blocked"))
                    .expect_err("Windows SHARE_NO_DELETE must refuse rename during read");
                assert_eq!(
                    err.raw_os_error(),
                    Some(32),
                    "expected sharing violation: {err}"
                );
                fs::write(path.with_extension("original"), b"")
            });
        }
        let mut input = TurnInput::blocks(vec![ContentBlock::attached(
            path.to_str().unwrap(),
            Attachment {
                name: name.into(),
                kind: AttachmentKind::Image,
                mime: "image/gif".into(),
                size: IMAGE.len() as u64,
            },
        )]);
        input.meta.add_copy(copy);
        (path, input)
    }
}

fn work_path(name: &str) -> String {
    if cfg!(windows) {
        format!("C:/work/{name}")
    } else {
        format!("/work/{name}")
    }
}

async fn attachment_frame(name: &str, inline: bool, swap: bool) -> (PathBuf, serde_json::Value) {
    let home = tempfile::tempdir().unwrap();
    let capture = home.path().join("frame.json");
    let mut spec = spec("fixture");
    spec.env.push((
        "MOCK_ATTACHMENT_FRAME".into(),
        Some(capture.to_str().unwrap().into()),
    ));
    if inline {
        spec.env.push(("MOCK_IMAGE_INPUT".into(), Some("1".into())));
    }
    let (path, input) = inline_attachment::prepared(home.path(), spec.session, name, swap);
    let (driver, _) = driver(vec![mock("fixture")]);
    let (session, mut stream) = open_spec(&driver, spec).await.unwrap();
    let sent = session.start_turn(TurnId::new(), input).await;
    if swap {
        assert!(
            path.with_extension("original").exists(),
            "read boundary was not reached"
        );
    }
    sent.unwrap();
    assert_eq!(
        outcome(&until_turn_end(&mut stream).await),
        &TurnOutcome::Completed
    );
    let frame: Vec<serde_json::Value> =
        serde_json::from_slice(&std::fs::read(capture).unwrap()).unwrap();
    session.close(CloseMode::Park).await.unwrap();
    assert_eq!(frame.len(), 1);
    (path, frame.into_iter().next().unwrap())
}

#[tokio::test]
async fn inline_attachment_delivers_prepared_bytes() {
    let (_, block) = attachment_frame("colors.gif", true, true).await;
    assert_eq!(block["type"], "image");
    assert_eq!(block["data"], inline_attachment::ENCODED);
}

#[tokio::test]
async fn attachment_uri_preserves_the_native_filename() {
    #[cfg(not(windows))]
    let (name, suffix) = ("colors #?%20.gif", "/colors%20%23%3F%2520.gif");
    #[cfg(windows)]
    let (name, suffix) = ("colors #%20.gif", "/colors%20%23%2520.gif");
    for inline in [false, true] {
        let (path, block) = attachment_frame(name, inline, false).await;
        let uri = block["uri"].as_str().unwrap();
        assert!(uri.ends_with(suffix), "encoded filename: {uri}");
        assert_eq!(url::Url::parse(uri).unwrap().to_file_path().unwrap(), path);
    }
}

const MOCK: &str = env!("CARGO_BIN_EXE_fleet-acp-mock-agent");
const WAIT: Duration = Duration::from_secs(20);

type Session = Arc<dyn HarnessSession>;

fn mock(id: &str) -> AcpAgentConfig {
    AcpAgentConfig::new(id, MOCK)
        .version("test")
        .with_test_request_window(16, 64 * 1024)
}

fn driver(agents: Vec<AcpAgentConfig>) -> (Arc<AcpDriver>, Supervisor) {
    driver_with(agents, |c| c)
}

/// [`driver`] under a name that a test's own `driver` binding cannot shadow.
fn new_driver(agents: Vec<AcpAgentConfig>) -> (Arc<AcpDriver>, Supervisor) {
    driver(agents)
}

fn driver_with(
    agents: Vec<AcpAgentConfig>,
    tweak: impl FnOnce(AcpDriverConfig) -> AcpDriverConfig,
) -> (Arc<AcpDriver>, Supervisor) {
    let supervisor = Supervisor::new();
    let mut config = AcpDriverConfig::new()
        .supervisor(supervisor.clone())
        .ladder(
            ShutdownLadder::default()
                .grace_stdin(Duration::from_secs(2))
                .grace_term(Duration::from_secs(2)),
        );
    for agent in agents {
        config = config.agent(agent);
    }
    (Arc::new(AcpDriver::new(tweak(config))), supervisor)
}

fn spec(agent: &str) -> SessionSpec {
    let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, std::env::temp_dir());
    spec.harness.agent = Some(agent.into());
    spec
}

#[cfg(any(unix, windows))]
#[tokio::test]
async fn acp_shell_inherits_only_its_session_identity() {
    let single = mock("mock")
        .max_sessions_per_process(1)
        .env("FLEET_SESSION_ID", "stale");
    let shared = mock("shared")
        .max_sessions_per_process(2)
        .env("FLEET_SESSION_ID", "stale")
        .env("FLEET_SESSION_CREDENTIAL", "stale");
    let (driver, supervisor) = driver(vec![single, shared]);
    for _ in 0..2 {
        let mut spec = dedicated_spec("mock");
        let prompt = format!("shell-identity:{}", spec.session);
        spec.env
            .push(("FLEET_SESSION_HOME".into(), Some("probe-home".into())));
        let (session, mut stream) = open_spec(&driver, spec).await.unwrap();
        let events = run_turn(&session, &mut stream, &prompt).await;
        assert_eq!(assistant_texts(&events), ["", "identity matches"]);
        session.close(CloseMode::Stop).await.unwrap();
        wait_for_reap(&supervisor, None).await;
    }
    let mut spec = dedicated_spec("shared");
    spec.env_inherit = EnvInherit::All;
    let (session, mut stream) = open_spec(&driver, spec).await.unwrap();
    let events = run_turn(&session, &mut stream, "shell-identity:shared").await;
    assert_eq!(
        assistant_texts(&events),
        ["", "identity matches"],
        "shared identity"
    );
    session.close(CloseMode::Park).await.unwrap();
    driver.shutdown().await;
}

async fn wait_for_reap(
    supervisor: &Supervisor,
    fence: Option<&fleet_harness::sink::ModelChoiceFence>,
) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while supervisor.live_count() != 0 {
            if let Some(fence) = fence {
                assert!(fence.unsettled() || supervisor.live_count() == 0);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dedicated process still running");
}

fn dedicated_spec(agent: &str) -> SessionSpec {
    let mut request = spec(agent);
    request.credential = Some(fleet_core::session_credential::SessionCredential::new(
        request.session,
        [0; 32],
    ));
    request
}

#[tokio::test]
async fn shared_opens_ignore_stripped_identity_edits() {
    let (driver, supervisor) = driver(vec![mock("mock").max_sessions_per_process(2)]);
    let request = |value: &str| {
        let mut request = dedicated_spec("mock");
        for key in ["FLEET_SESSION_ID", "FLEET_SESSION_CREDENTIAL"] {
            request.env.push((key.into(), Some(value.into())));
        }
        request
    };
    let _first = open_spec(&driver, request("first")).await.unwrap();
    let _second = open_spec(&driver, request("second")).await.unwrap();
    assert_eq!(supervisor.spawned_total(), 1, "split shared pool");
    driver.shutdown().await;
}

#[tokio::test]
async fn malformed_usage_does_not_log_the_credential() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("off,fleet_harness_acp::session=debug")
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(subscriber);
    let request = dedicated_spec("mock");
    let value = request.credential.as_ref().unwrap().to_env_value();
    let agent = mock("mock")
        .max_sessions_per_process(1)
        .env("MOCK_BAD_USAGE", &value);
    let (driver, _) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, request).await.unwrap();
    let events = run_turn(&session, &mut stream, "unknown").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    let text = log_text(&log);
    assert!(text.contains("undecodable session update"));
    assert!(!text.contains(&value), "unsafe usage diagnostic");
    driver.shutdown().await;
}

#[tokio::test]
async fn dedicated_open_dropped_off_runtime_reaps_the_adapter() {
    let replay = tempfile::NamedTempFile::new().unwrap();
    let agent = mock("mock")
        .max_sessions_per_process(1)
        .env("MOCK_REPLAY", replay.path().display().to_string());
    let (driver, supervisor) = driver(vec![agent]);
    let (sink, _stream) = channel(32);
    let mut pending = driver.open(dedicated_spec("mock"), sink);
    tokio::select! {
        _ = &mut pending => panic!("unexpected initialize reply"),
        result = tokio::time::timeout(WAIT, async {
            while supervisor.live_count() == 0 {
                tokio::task::yield_now().await;
            }
        }) => result.unwrap(),
    }
    std::thread::scope(|scope| {
        scope.spawn(move || drop(pending));
    });
    wait_for_reap(&supervisor, None).await;
    driver.shutdown().await;
}

#[tokio::test]
async fn dedicated_stop_reaps_after_driver_drop() {
    let (driver, supervisor) = driver(vec![mock("mock").max_sessions_per_process(1)]);
    let (session, _stream) = open_spec(&driver, dedicated_spec("mock")).await.unwrap();
    drop(driver);
    session.close(CloseMode::Stop).await.unwrap();
    wait_for_reap(&supervisor, None).await;
}

async fn dedicated_diagnostics(malformed: bool) -> (String, String, String) {
    use serde_json::json;

    let request = dedicated_spec("mock");
    let value = request.credential.as_ref().unwrap().to_env_value();
    let replay = tempfile::NamedTempFile::new().unwrap();
    let init = json!({
        "protocolVersion": 1, "agentCapabilities": {},
        "agentInfo": {"name": format!("agent {value}"), "version": value},
        "authMethods": [{"id": value, "name": format!("key {value}")}]
    });
    let reply = if malformed {
        json!({"jsonrpc":"2.0", "id":2, "result":format!("bad {value}")})
    } else {
        json!({"jsonrpc":"2.0", "id":2, "error":{"code":-32000,"message":"auth"}})
    };
    let script = format!(
        r#"{{"dir":"in","msg":{{"id":1,"method":"initialize"}}}}
{{"dir":"out","msg":{{"jsonrpc":"2.0","id":1,"result":{init}}}}}
{{"dir":"in","msg":{{"id":2,"method":"session/new"}}}}
{{"dir":"out","msg":{reply}}}"#
    );
    std::fs::write(replay.path(), script).unwrap();
    let agent = mock("mock")
        .max_sessions_per_process(1)
        .env("MOCK_REPLAY", replay.path().display().to_string());
    let (driver, _) = driver(vec![agent]);
    let error = open_spec(&driver, request).await.err().unwrap().to_string();
    let caps = format!("{:?}", driver.advertised_caps("mock").unwrap());
    driver.shutdown().await;
    (value, caps, error)
}

#[tokio::test]
async fn dedicated_metadata_redacts_the_credential() {
    let (value, caps, _) = dedicated_diagnostics(false).await;
    assert!(
        caps.contains("agent [redacted]") && !caps.contains(&value),
        "unsafe metadata"
    );

    // The vendor key goes back to the agent as it came, also when it has the
    // text of the credential.
    let key = "0".repeat(16);
    let agent = mock("mock")
        .max_sessions_per_process(1)
        .env("MOCK_SYSTEM_PROMPT", "1")
        .env("MOCK_SYSTEM_PROMPT_KEY", key.as_str());
    let (driver, _) = driver(vec![agent]);
    let mut request = dedicated_spec("mock");
    request.system_prompt_append = Some("Be brief.".into());
    let (session, mut stream) = open_spec(&driver, request).await.unwrap();
    let events = run_turn(&session, &mut stream, "meta").await;
    let sent = assistant_texts(&events).pop().unwrap();
    let sent: serde_json::Value = serde_json::from_str(&sent).unwrap();
    let expected = serde_json::json!({ key.as_str(): {"systemPrompt": {"append": "Be brief."}} });
    assert_eq!(sent, expected);
    driver.shutdown().await;
}

#[tokio::test]
async fn dedicated_auth_methods_redact_the_credential() {
    let (value, _, error) = dedicated_diagnostics(false).await;
    assert!(
        error.contains("[redacted] (key [redacted])") && !error.contains(&value),
        "unsafe auth methods"
    );
}

#[tokio::test]
async fn dedicated_malformed_result_redacts_the_credential() {
    let (value, _, error) = dedicated_diagnostics(true).await;
    assert!(
        error.contains("bad [redacted]") && !error.contains(&value),
        "unsafe result error"
    );
}

#[tokio::test]
async fn dedicated_initialize_error_redacts_the_credential() {
    let request = dedicated_spec("mock");
    let value = request.credential.as_ref().unwrap().to_env_value();
    let agent = mock("mock")
        .max_sessions_per_process(1)
        .env("MOCK_INIT_ERROR", "1")
        .env("MOCK_ROUTE_VALUE", format!("init {value}"));
    let (driver, _) = driver(vec![agent]);
    let error = open_spec(&driver, request).await.err().unwrap().to_string();
    assert!(
        error.contains("init [redacted]") && !error.contains(&value),
        "unsafe init error"
    );
    driver.shutdown().await;
}

#[tokio::test]
async fn dedicated_crash_redacts_stderr_before_reporting() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("off,fleet_proc::stderr=debug,fleet_harness_acp::connection=debug")
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(subscriber);
    let request = dedicated_spec("mock");
    let value = request.credential.as_ref().unwrap().to_env_value();
    let (_, bare) = value.split_once('.').unwrap();
    let agent = mock("mock").max_sessions_per_process(1);
    let (driver, _) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, request).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("crashcredential"))
        .await
        .unwrap();
    let (_, error) = wait_for_exit(&mut stream).await;
    let message = error.unwrap();
    assert!(
        message.contains("crash [value of FLEET_SESSION_CREDENTIAL] / [redacted]")
            && !message.contains(&bare[..16]),
        "unsafe crash error"
    );
    assert!(log_text(&log).contains("ACP agent initialized"));
    assert!(!log_text(&log).contains(&value), "unsafe stderr log");
    driver.shutdown().await;
}

#[tokio::test]
async fn dedicated_startup_timeout_reaps_the_provisional_adapter() {
    let agent = agy_effort_mock()
        .max_sessions_per_process(1)
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_HOLD_CONFIG_ACK", "1");
    let (driver, supervisor) = driver(vec![agent]);
    let mut request = dedicated_spec("antigravity");
    request.model = Some("smart".into());
    request.reasoning_effort = Some("high".into());
    request.startup_effort_check = StartupEffortCheck::Open;
    let error = open_spec(&driver, request).await.err().unwrap();
    assert!(error.to_string().contains("still unanswered"));
    wait_for_reap(&supervisor, None).await;
    driver.shutdown().await;
}

#[tokio::test]
async fn cancelled_dedicated_restore_keeps_the_fence_until_exit() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = agy_effort_mock()
        .max_sessions_per_process(1)
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_HOLD_CONFIG_ACK", "1");
    let (driver, supervisor) = driver(vec![agent]);
    let capabilities = driver.capabilities(Some("antigravity"));
    assert_eq!(capabilities.sessions_per_process, 1);
    let mut request = dedicated_spec("antigravity");
    request.resume = Some(NativeRef {
        id: Some("old".into()),
        ..NativeRef::default()
    });
    request.model = Some("smart".into());
    let mut hold = ModelHold::new("pending", Some("smart".into()), None);
    hold.chosen = true;
    request.model_hold = Some(hold);
    let (sink, stream) = channel(32);
    tokio::select! {
        _ = driver.open(request, sink) => panic!("restore ended before cancellation"),
        () = wait_for_log(&log, "set_config model") => {}
    }
    let fence = stream.open_model_choice_fence().unwrap();
    assert!(fence.unsettled());
    assert_eq!(supervisor.spawned_total(), 1);
    wait_for_reap(&supervisor, Some(fence)).await;
    tokio::time::timeout(WAIT, async {
        while fence.unsettled() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    driver.shutdown().await;
}

async fn open(driver: &AcpDriver, agent: &str) -> (Session, EventStream) {
    open_spec(driver, spec(agent)).await.expect("open")
}

async fn open_spec(
    driver: &AcpDriver,
    spec: SessionSpec,
) -> Result<(Session, EventStream), HarnessError> {
    let (sink, stream) = channel(1024);
    let session = tokio::time::timeout(WAIT, driver.open(spec, sink))
        .await
        .expect("open timed out")?;
    Ok((session, stream))
}

async fn reopen_spec(
    driver: &AcpDriver,
    spec: SessionSpec,
) -> Result<(Session, EventStream), HarnessError> {
    match open_spec(driver, spec.clone()).await {
        Err(HarnessError::Unavailable(reason))
            if reason == "ACP process reap is pending; retry after confirmed process exit" =>
        {
            open_spec(driver, spec).await
        }
        result => result,
    }
}

async fn recv(stream: &mut EventStream) -> HarnessEvent {
    tokio::time::timeout(WAIT, stream.recv())
        .await
        .expect("timed out waiting for an event")
        .expect("event stream closed")
}

/// Next normalized event, skipping nothing: other harness events fail the test.
async fn next_kind(stream: &mut EventStream) -> EventKind {
    loop {
        match recv(stream).await {
            HarnessEvent::Event(kind) => return kind,
            HarnessEvent::ToolApprovalDisplay(update) => {
                return EventKind::ItemUpserted { item: update.item };
            }
            HarnessEvent::ToolWithApprovalDisplay {
                mut item, display, ..
            } => {
                if let ItemBody::ToolCall(call) = &mut item.body {
                    call.status = display;
                }
                return EventKind::ItemUpserted { item };
            }
            HarnessEvent::LocalTurnEnd {
                turn,
                outcome,
                usage,
            } => {
                return EventKind::TurnEnded {
                    turn,
                    outcome,
                    usage,
                };
            }
            HarnessEvent::NativeRef(_)
            | HarnessEvent::Capabilities(_)
            | HarnessEvent::PermissionMode(_)
            | HarnessEvent::Commands(_)
            | HarnessEvent::BackgroundWork { .. }
            | HarnessEvent::AutomaticWithdrawn { .. }
            | HarnessEvent::ModelFault { .. }
            | HarnessEvent::RetryHint { .. }
            | HarnessEvent::CapacityHint { .. }
            | HarnessEvent::HistoryTurnClosed(_)
            | HarnessEvent::InputSettled { .. }
            | HarnessEvent::InputDeliveryUnknown { .. } => {}
            other @ (HarnessEvent::Exited { .. }
            | HarnessEvent::UnconfirmedExit { .. }
            | HarnessEvent::SteerEcho { .. }) => {
                panic!("unexpected {other:?}")
            }
        }
    }
}

/// Events up to and including the next `TurnEnded`.
async fn until_turn_end(stream: &mut EventStream) -> Vec<EventKind> {
    let mut events = Vec::new();
    loop {
        let kind = next_kind(stream).await;
        let done = matches!(kind, EventKind::TurnEnded { .. });
        events.push(kind);
        if done {
            return events;
        }
    }
}

async fn agy_turn_without_approval(stream: &mut EventStream) -> Vec<EventKind> {
    let mut events = Vec::new();
    loop {
        let kind = next_kind(stream).await;
        assert!(
            !matches!(kind, EventKind::ApprovalRequested { .. }),
            "Antigravity FullAccess opened an approval card"
        );
        let done = matches!(kind, EventKind::TurnEnded { .. });
        events.push(kind);
        if done {
            return events;
        }
    }
}

async fn run_turn(session: &Session, stream: &mut EventStream, prompt: &str) -> Vec<EventKind> {
    session
        .start_turn(TurnId::new(), TurnInput::text(prompt))
        .await
        .expect("start_turn");
    until_turn_end(stream).await
}

fn outcome(events: &[EventKind]) -> &TurnOutcome {
    match events.last() {
        Some(EventKind::TurnEnded { outcome, .. }) => outcome,
        other => panic!("last event is not TurnEnded: {other:?}"),
    }
}

fn assistant_texts(events: &[EventKind]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    Item {
                        body:
                            ItemBody::Message {
                                role: fleet_core::event::Role::Assistant,
                                content,
                            },
                        ..
                    },
            } => content.iter().find_map(|b| match b {
                fleet_core::event::ContentBlock::Text { text } => Some(text.clone()),
                _ => None,
            }),
            _ => None,
        })
        .collect()
}

fn tool_states(events: &[EventKind]) -> Vec<(ItemId, ToolStatus, Option<String>)> {
    events
        .iter()
        .filter_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    Item {
                        id,
                        body: ItemBody::ToolCall(call),
                        ..
                    },
            } => Some((*id, call.status, call.output.clone())),
            _ => None,
        })
        .collect()
}

async fn assert_quiet(stream: &mut EventStream) {
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.recv())
            .await
            .is_err(),
        "unexpected extra event"
    );
}

async fn wait_for_exit(stream: &mut EventStream) -> (Vec<EventKind>, Option<String>) {
    let (events, terminal) = wait_for_terminal(stream).await;
    let error = match terminal {
        HarnessEvent::Exited { error } | HarnessEvent::UnconfirmedExit { error } => error,
        other => unreachable!("expected a terminal event, got {other:?}"),
    };
    (events, error)
}

async fn wait_for_terminal(stream: &mut EventStream) -> (Vec<EventKind>, HarnessEvent) {
    let mut events = Vec::new();
    loop {
        match recv(stream).await {
            HarnessEvent::Event(kind) => events.push(kind),
            HarnessEvent::ToolApprovalDisplay(update) => {
                events.push(EventKind::ItemUpserted { item: update.item });
            }
            HarnessEvent::ToolWithApprovalDisplay {
                mut item, display, ..
            } => {
                if let ItemBody::ToolCall(call) = &mut item.body {
                    call.status = display;
                }
                events.push(EventKind::ItemUpserted { item });
            }
            HarnessEvent::LocalTurnEnd {
                turn,
                outcome,
                usage,
            } => {
                events.push(EventKind::TurnEnded {
                    turn,
                    outcome,
                    usage,
                });
            }
            HarnessEvent::NativeRef(_)
            | HarnessEvent::Capabilities(_)
            | HarnessEvent::PermissionMode(_)
            | HarnessEvent::Commands(_)
            | HarnessEvent::BackgroundWork { .. }
            | HarnessEvent::AutomaticWithdrawn { .. }
            | HarnessEvent::ModelFault { .. }
            | HarnessEvent::RetryHint { .. }
            | HarnessEvent::CapacityHint { .. }
            | HarnessEvent::HistoryTurnClosed(_)
            | HarnessEvent::InputSettled { .. }
            | HarnessEvent::InputDeliveryUnknown { .. } => {}
            terminal @ (HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }) => {
                return (events, terminal);
            }
            other @ HarnessEvent::SteerEcho { .. } => panic!("unexpected {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turn_events_are_ordered_and_end_exactly_once() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("pong"))
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;

    assert!(matches!(&events[0], EventKind::TurnStarted { turn: t, .. } if *t == turn));
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, EventKind::TurnEnded { .. }))
            .count(),
        1
    );
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    // The user message is recorded, then the assistant item appears.
    assert!(matches!(
        &events[1],
        EventKind::ItemUpserted {
            item: Item {
                body: ItemBody::Message {
                    role: fleet_core::event::Role::User,
                    ..
                },
                ..
            }
        }
    ));
    assert_quiet(&mut stream).await;

    // The session is reusable afterwards.
    let events = run_turn(&session, &mut stream, "again").await;
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("echo: again")
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deltas_accumulate_into_the_final_message() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "pong").await;

    // The sink coalesces deltas and drops those the final upsert supersedes,
    // so what arrives is a (possibly empty) prefix of the final text.
    let deltas: String = events
        .iter()
        .filter_map(|e| match e {
            EventKind::ItemDelta {
                delta: Delta::Text { text },
                ..
            } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!("pong".starts_with(&deltas), "{deltas:?}");
    // Empty item first, final accumulated text last, same item id.
    assert_eq!(assistant_texts(&events), ["", "pong"]);
    let ids: Vec<ItemId> = events
        .iter()
        .filter_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    Item {
                        id,
                        body:
                            ItemBody::Message {
                                role: fleet_core::event::Role::Assistant,
                                ..
                            },
                        ..
                    },
            } => Some(*id),
            _ => None,
        })
        .collect();
    assert_eq!(ids[0], ids[1]);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tool_call_lifecycle_upserts_one_item_and_splits_messages() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "tool").await;

    let states = tool_states(&events);
    let statuses: Vec<ToolStatus> = states.iter().map(|(_, s, _)| *s).collect();
    assert_eq!(
        statuses,
        [
            ToolStatus::Pending,
            ToolStatus::Running,
            ToolStatus::Completed
        ]
    );
    assert!(states.iter().all(|(id, _, _)| *id == states[0].0));
    assert_eq!(states[2].2.as_deref(), Some("a.txt\nb.txt"));
    let call = events
        .iter()
        .find_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    Item {
                        body: ItemBody::ToolCall(c),
                        ..
                    },
            } => Some(c.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(call.kind, fleet_core::event::ToolKind::Execute);
    assert_eq!(call.title, "Run ls");
    assert_eq!(call.input, serde_json::json!({"command": "ls"}));
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("done")
    );
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

async fn approval(stream: &mut EventStream) -> fleet_core::event::ApprovalRequest {
    loop {
        if let EventKind::ApprovalRequested { request } = next_kind(stream).await {
            return request;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_round_trip_allow_and_deny() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    for (choice, expected_reply, expected_tool) in [
        ("allow", "allowed", ToolStatus::Completed),
        ("deny", "denied", ToolStatus::Denied),
    ] {
        let (session, mut stream) = open(&driver, "mock").await;
        session
            .start_turn(TurnId::new(), TurnInput::text("ask"))
            .await
            .unwrap();
        let request = approval(&mut stream).await;
        let ids: Vec<&str> = request.options.iter().map(|o| o.id.as_str()).collect();
        assert_eq!(ids, ["allow", "deny"]);
        assert_eq!(request.options[0].effect, DecisionEffect::AllowOnce);
        assert_eq!(request.options[1].effect, DecisionEffect::DenyOnce);

        let option = request.options.iter().find(|o| o.id == choice).unwrap();
        session
            .respond(
                request.id,
                Decision::Selected {
                    option: option.id.clone(),
                    effect: option.effect,
                    message: None,
                },
            )
            .await
            .unwrap();
        // A second answer is rejected.
        assert!(matches!(
            session.respond(request.id, Decision::Cancelled).await,
            Err(HarnessError::UnknownRequest(_))
        ));
        let events = until_turn_end(&mut stream).await;
        assert!(events.iter().any(
            |e| matches!(e, EventKind::ApprovalResolved { request: r, .. } if *r == request.id)
        ));
        assert_eq!(
            assistant_texts(&events).last().map(String::as_str),
            Some(expected_reply)
        );
        let last_tool = tool_states(&events).last().map(|(_, s, _)| *s).unwrap();
        assert_eq!(last_tool, expected_tool);
        assert_eq!(*outcome(&events), TurnOutcome::Completed);
    }
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_option_is_rejected_and_keeps_the_request_pending() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    let bad = session
        .respond(
            request.id,
            Decision::Selected {
                option: "nope".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .await;
    assert!(matches!(bad, Err(HarnessError::Protocol(_))));
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(matches!(outcome(&events), TurnOutcome::Interrupted));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupt_during_a_slow_stream_ends_interrupted() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("slow"))
        .await
        .unwrap();
    loop {
        if matches!(next_kind(&mut stream).await, EventKind::ItemDelta { .. }) {
            break;
        }
    }
    // A second turn while one runs is refused.
    assert!(matches!(
        session
            .start_turn(TurnId::new(), TurnInput::text("pong"))
            .await,
        Err(HarnessError::Busy)
    ));
    session.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Interrupted);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, EventKind::TurnEnded { .. }))
            .count(),
        1
    );
    assert_quiet(&mut stream).await;
    // The session works again.
    let events = run_turn(&session, &mut stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupt_with_a_pending_permission_answers_it_cancelled() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    session.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(events.iter().any(|e| matches!(
        e,
        EventKind::ApprovalResolved { request: r, decision: Decision::Cancelled } if *r == request.id
    )));
    // The mock saw `outcome: cancelled` for its permission request.
    assert!(
        assistant_texts(&events)
            .iter()
            .any(|t| t == "perm:cancelled")
    );
    assert_eq!(*outcome(&events), TurnOutcome::Interrupted);
    driver.shutdown().await;
}

/// Every event of a permission request fits a frame with room to spare,
/// whatever the agent sends: the tool title and option labels are cut, and a
/// request with too many options is refused as `cancelled`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oversized_permission_request_is_bounded_or_refused() {
    const BOUND: usize = 64 * 1024;
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("askbig"))
        .await
        .unwrap();
    let request = loop {
        let kind = next_kind(&mut stream).await;
        let bytes = serde_json::to_vec(&kind).unwrap().len();
        assert!(bytes < BOUND, "an event of {bytes} bytes");
        if let EventKind::ApprovalRequested { request } = kind {
            break request;
        }
    };
    let fleet_core::event::ApprovalSubject::Tool { title, .. } = &request.subject else {
        panic!("{:?}", request.subject);
    };
    assert!(
        title.starts_with("TTT") && title.len() < 8 * 1024,
        "{}",
        title.len()
    );
    let allow = &request.options[0];
    assert_eq!(allow.id, "allow");
    assert!(allow.label.starts_with("AAA") && allow.label.len() < 1024);
    session
        .respond(
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
        )
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("picked:allow")
    );

    session
        .start_turn(TurnId::new(), TurnInput::text("askmany"))
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, EventKind::ApprovalRequested { .. }))
    );
    assert!(events.iter().any(|e| matches!(
        e,
        EventKind::Notice { notice } if notice.code == "permission_request_too_large"
    )));
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("perm:cancelled")
    );
    driver.shutdown().await;
}

/// An automatic allow (one given with a current authority epoch) of the
/// request's first option.
async fn automatic_allow(
    session: &Session,
    request: &fleet_core::event::ApprovalRequest,
) -> Result<(), HarnessError> {
    let allow = &request.options[0];
    let epoch = AuthorityEpoch::now(Arc::new(std::sync::atomic::AtomicU64::new(0)));
    session
        .respond_checked(
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
            Some(epoch),
        )
        .await
}

/// An automatic allow of `request` is refused with `NeedsPerson`, and
/// nothing reaches the agent.
async fn refuses_an_automatic_allow(
    session: &Session,
    request: &fleet_core::event::ApprovalRequest,
) {
    let refused = automatic_allow(session, request).await;
    assert!(
        matches!(refused, Err(HarnessError::NeedsPerson(_))),
        "{refused:?}"
    );
}

/// A permission request for a tool call of an interrupted turn, arriving
/// once the next turn runs, is not one that turn announced: it is never
/// answered automatically and waits for a person.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_permission_request_waits_for_a_person() {
    check_late_permission(mock("mock").env("MOCK_MODES", "1"), "mock").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_cancels_a_request_from_an_earlier_turn() {
    check_late_permission(agy_command_mock(), "antigravity").await;
}

async fn check_late_permission(agent: AcpAgentConfig, id: &str) {
    let (driver, _sup) = driver(vec![agent]);
    let full = spec_in(id, PermissionMode::FullAccess);
    let (session, mut stream) = open_spec(&driver, full).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("lateask"))
        .await
        .unwrap();
    loop {
        if let EventKind::ItemUpserted { item } = next_kind(&mut stream).await
            && matches!(item.body, ItemBody::ToolCall(_))
        {
            break;
        }
    }
    session.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Interrupted);
    // The mock asks for `t5` before it answers this prompt.
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("pong"))
        .await
        .unwrap();
    let events = if id == "antigravity" {
        agy_turn_without_approval(&mut stream).await
    } else {
        let request = approval(&mut stream).await;
        assert_eq!(request.turn, turn);
        refuses_an_automatic_allow(&session, &request).await;
        session
            .respond(request.id, Decision::Cancelled)
            .await
            .unwrap();
        until_turn_end(&mut stream).await
    };
    let texts = assistant_texts(&events);
    assert!(
        texts.iter().any(|t| t.starts_with("late:cancelled")),
        "{texts:?}"
    );
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

/// A permission request for a tool call that the current turn did not
/// announce is never answered automatically; a person may still allow it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permission_request_for_an_unannounced_tool_waits_for_a_person() {
    // Full access: the only mode the daemon answers automatically in.
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODES", "1")]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("askunannounced"))
        .await
        .unwrap();
    let mut events = Vec::new();
    let request = loop {
        let kind = next_kind(&mut stream).await;
        if let EventKind::ApprovalRequested { request } = &kind {
            break request.clone();
        }
        events.push(kind);
    };
    // Shown to the person, told why it was not automatic.
    let notice = loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await {
            break notice;
        }
    };
    assert_eq!(notice.code, "permission_needs_person");
    refuses_an_automatic_allow(&session, &request).await;
    let allow = &request.options[0];
    session
        .respond(
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
        )
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    let texts = assistant_texts(&events);
    assert!(
        texts.contains(&"unannounced:selected:allow".to_owned()),
        "{texts:?}"
    );
    driver.shutdown().await;
}

fn has_notice(events: &[EventKind], code: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(e, EventKind::Notice { notice } if notice.code == code))
}

fn shown(events: &[EventKind]) -> bool {
    events
        .iter()
        .any(|e| matches!(e, EventKind::ApprovalRequested { .. }))
}

/// G2: the prompt reply reaches the actor in wire order, so a permission
/// request the agent sends after it is outside the turn and cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permission_request_after_the_prompt_reply_is_outside_the_turn() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log)]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "replythenask").await;
    assert!(!shown(&events), "{events:?}");
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    wait_for_log(&log, "late-after-reply cancelled").await;
    loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await
            && notice.code == "permission_outside_turn"
        {
            break;
        }
    }
    driver.shutdown().await;
}

/// G4: a request whose options share an id is cancelled with a notice: an
/// answer could not say which option it meant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_with_duplicate_option_ids_is_cancelled() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "askdup").await;
    assert!(!shown(&events), "{events:?}");
    assert!(has_notice(&events, "permission_request_invalid"));
    assert!(assistant_texts(&events).contains(&"dup:cancelled".to_owned()));
    driver.shutdown().await;
}

/// G5: a request that arrives after an interrupt is cancelled with a
/// request-level notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_after_an_interrupt_is_cancelled_with_a_notice() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("cancelask"))
        .await
        .unwrap();
    loop {
        if let EventKind::ItemUpserted { item } = next_kind(&mut stream).await
            && matches!(item.body, ItemBody::ToolCall(_))
        {
            break;
        }
    }
    session.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(!shown(&events), "{events:?}");
    assert!(
        has_notice(&events, "permission_request_cancelled"),
        "{events:?}"
    );
    assert!(assistant_texts(&events).contains(&"afterinterrupt:cancelled".to_owned()));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_cancels_a_retry_first_seen_on_an_interrupted_route() {
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    let full = spec_in("antigravity", PermissionMode::FullAccess);
    let (session, mut stream) = open_spec(&driver, full).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("cancel-unannounced"))
        .await
        .unwrap();
    loop {
        if matches!(next_kind(&mut stream).await, EventKind::ItemDelta { .. }) {
            break;
        }
    }
    session.interrupt().await.unwrap();
    let events = agy_turn_without_approval(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Interrupted);
    assert!(has_notice(&events, "permission_request_cancelled"));
    let texts = assistant_texts(&events);
    assert!(
        texts
            .iter()
            .any(|text| text.ends_with("afterinterrupt:cancelled")),
        "{texts:?}"
    );

    session
        .start_turn(TurnId::new(), TurnInput::text("retry-unannounced"))
        .await
        .unwrap();
    let events = agy_turn_without_approval(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    let texts = assistant_texts(&events);
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.starts_with("retry:"))
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["retry:cancelled"]
    );
    driver.shutdown().await;
}

/// G7: queued permission requests have a per-session byte budget (one over
/// it gets an error, before it is queued), and a tool-call id over the limit
/// is neither recorded nor asked about.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_queued_requests_and_tool_ids_are_refused() {
    let (driver, _sup) = driver(vec![mock("mock").max_sessions_per_process(1)]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "askhuge").await;
    assert!(!shown(&events), "{events:?}");
    assert!(assistant_texts(&events).contains(&"huge:error".to_owned()));
    assert!(
        has_notice(&events, "permission_request_refused"),
        "{events:?}"
    );
    let events = run_turn(&session, &mut stream, "longid").await;
    assert!(!shown(&events), "{events:?}");
    assert!(
        !events.iter().any(|e| matches!(
            e,
            EventKind::ItemUpserted { item } if matches!(item.body, ItemBody::ToolCall(_))
        )),
        "{events:?}"
    );
    assert!(has_notice(&events, "permission_request_too_large"));
    assert!(assistant_texts(&events).contains(&"longid:cancelled".to_owned()));
    driver.shutdown().await;
}

/// G1, G9: in full access the adapter answers at its one commit point, from
/// the mode it holds: a one-time allow goes out at once; while a mode edit is
/// received but not applied (the first request in flight during a queued
/// downgrade), after a lowering edit, or after an unmapped mode report, the
/// request goes to the person instead. No outer deadline applies to answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_adapter_answers_automatically_only_by_the_mode_it_holds() {
    for case in ["full", "edit_pending", "lowered", "unmapped"] {
        let (driver, _sup) = driver(vec![
            mock("mock")
                .env("MOCK_MODES", "1")
                .env("MOCK_SWITCH_TO", "mystery"),
        ]);
        let mut s = spec("mock");
        s.permission_mode = PermissionMode::FullAccess;
        let (session, mut stream) = open_spec(&driver, s).await.unwrap();
        assert!(session.approval_has_own_deadline(), "no outer deadline");
        match case {
            "edit_pending" => {
                session
                    .begin_mode_edit(PermissionMode::FullAccess)
                    .expect("the adapter keeps edits");
            }
            "lowered" => session
                .set_permission_mode(PermissionMode::Ask)
                .await
                .unwrap(),
            "unmapped" => {
                run_turn(&session, &mut stream, "modeswitch").await;
            }
            _ => {}
        }
        session
            .start_turn(TurnId::new(), TurnInput::text("ask"))
            .await
            .unwrap();
        if case == "full" {
            let events = until_turn_end(&mut stream).await;
            assert!(!shown(&events), "{case}: {events:?}");
            assert!(has_notice(&events, "permission_auto_approved"), "{case}");
            assert!(assistant_texts(&events).contains(&"allowed".to_owned()));
        } else {
            let mut seen = Vec::new();
            let request = loop {
                let kind = next_kind(&mut stream).await;
                if let EventKind::ApprovalRequested { request } = &kind {
                    break request.clone();
                }
                seen.push(kind);
            };
            if case == "edit_pending" {
                let notice = loop {
                    if let EventKind::Notice { notice } = next_kind(&mut stream).await {
                        break notice;
                    }
                };
                assert_eq!(notice.code, "permission_needs_person", "{case}");
            }
            session
                .respond(request.id, Decision::Cancelled)
                .await
                .unwrap();
            until_turn_end(&mut stream).await;
        }
        driver.shutdown().await;
    }
}

/// Waits for the next approval request and says whether a notice that it
/// was answered automatically came before it.
async fn request_after(stream: &mut EventStream) -> (fleet_core::event::ApprovalRequest, bool) {
    let mut automatic = false;
    loop {
        match next_kind(stream).await {
            EventKind::ApprovalRequested { request } => return (request, automatic),
            EventKind::Notice { notice } if notice.code == "permission_auto_approved" => {
                automatic = true;
            }
            EventKind::TurnEnded { .. } => panic!("the request was answered automatically"),
            _ => {}
        }
    }
}

/// Rule 1: authority only from fleet. The agent's own report of full access
/// never raises the mode automatic answers rest on, on a session not opened
/// in it, or on one fleet lowered: the next request goes to the person.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_report_never_raises_the_mode_for_automatic_answers() {
    for opened in [PermissionMode::Ask, PermissionMode::FullAccess] {
        let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODES", "1")]);
        let mut s = spec("mock");
        s.permission_mode = opened;
        let (session, mut stream) = open_spec(&driver, s).await.unwrap();
        if opened == PermissionMode::FullAccess {
            session
                .set_permission_mode(PermissionMode::Ask)
                .await
                .unwrap();
        }
        // The agent switches itself to `bypassPermissions`.
        run_turn(&session, &mut stream, "modeswitch").await;
        session
            .start_turn(TurnId::new(), TurnInput::text("ask"))
            .await
            .unwrap();
        let (request, automatic) = request_after(&mut stream).await;
        assert!(!automatic, "{opened:?}");
        session
            .respond(request.id, Decision::Cancelled)
            .await
            .unwrap();
        until_turn_end(&mut stream).await;
        driver.shutdown().await;
    }
}

/// Once a request goes to the person, an automatic answer through the
/// handle is refused even after the pending mode edit ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_answer_while_a_mode_edit_is_registered_is_refused() {
    use fleet_harness::AuthorityEpoch;
    let (driver, _sup) = driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_ASK_ALWAYS", "1"),
    ]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let edit = session
        .begin_mode_edit(PermissionMode::FullAccess)
        .expect("the adapter keeps edits");
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    let once = request
        .options
        .iter()
        .find(|o| o.effect == DecisionEffect::AllowOnce)
        .unwrap();
    let allow = || Decision::Selected {
        option: once.id.clone(),
        effect: once.effect,
        message: None,
    };
    let epoch = || {
        Some(AuthorityEpoch::now(Arc::new(
            std::sync::atomic::AtomicU64::new(0),
        )))
    };
    let refused = session
        .respond_with_outcome(request.id, allow(), epoch())
        .await;
    assert!(
        matches!(refused, Err(HarnessError::NeedsPerson(_))),
        "{refused:?}"
    );
    session.end_mode_edit(edit);
    // Only a one-time allow is ever given automatically.
    let always = request
        .options
        .iter()
        .find(|o| o.effect == DecisionEffect::AllowAlways)
        .unwrap();
    let refused = session
        .respond_with_outcome(
            request.id,
            Decision::Selected {
                option: always.id.clone(),
                effect: always.effect,
                message: None,
            },
            epoch(),
        )
        .await;
    assert!(
        matches!(refused, Err(HarnessError::NeedsPerson(_))),
        "{refused:?}"
    );
    let refused = session
        .respond_with_outcome(request.id, allow(), epoch())
        .await;
    assert!(
        matches!(refused, Err(HarnessError::NeedsPerson(_))),
        "{refused:?}"
    );
    session.respond(request.id, allow()).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(assistant_texts(&events).contains(&"allowed".to_owned()));
    driver.shutdown().await;
}

/// Rule 4: a mode completion carries its edit's generation. One for an
/// older edit (a raise confirmed after a newer lowering was sent) and one
/// processed after the session started closing are dropped, never reported
/// done: no raise, no automatic allow, no mode report.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_or_late_mode_completion_is_dropped() {
    let (driver, _sup) = driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_SWITCH_TO", "mystery")
            .env("MOCK_SET_MODE_SLOW", "bypassPermissions"),
    ]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    // An unmapped report: nothing is automatic until fleet sets a mode.
    run_turn(&session, &mut stream, "modeswitch").await;
    let raise = tokio::spawn({
        let session = Arc::clone(&session);
        async move {
            session
                .set_permission_mode(PermissionMode::FullAccess)
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    session
        .set_permission_mode(PermissionMode::Ask)
        .await
        .unwrap();
    let raised = raise.await.unwrap();
    assert!(raised.is_err(), "stale: {raised:?}");
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;

    // After closing: the actor is held on a full sink, the edit's wait
    // times out, the handle is dropped (closing), then the queued
    // completion is processed.
    let (driver, _sup) = driver_with(vec![mock("mock").env("MOCK_MODES", "1")], |c| {
        c.stall_timeout(Duration::from_millis(300))
    });
    let (sink, mut stream) = channel(1);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    s.system_prompt_append = Some("x".into());
    let session = driver.open(s, sink).await.unwrap();
    let refused = session.set_permission_mode(PermissionMode::Ask).await;
    assert!(
        matches!(refused, Err(HarnessError::Timeout(_))),
        "{refused:?}"
    );
    drop(session);
    let mut reported = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(WAIT, stream.recv()).await {
        if let HarnessEvent::PermissionMode(mode) = event {
            reported.push(mode);
        }
    }
    assert!(
        !reported.contains(&PermissionMode::Ask),
        "late completion reported: {reported:?}"
    );
    driver.shutdown().await;
}

/// Monotone authority (b): a downgrade the agent cannot take in place (no
/// mode surface: the switch is deferred to a restart) still turns automatic
/// allows off at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deferred_downgrade_gives_no_automatic_allow() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let deferred = session.set_permission_mode(PermissionMode::Ask).await;
    assert!(
        matches!(deferred, Err(HarnessError::Unsupported(_))),
        "{deferred:?}"
    );
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;
}

/// Monotone authority (b): the failure of an older mode edit, arriving after
/// a newer edit applied, changes nothing: no rollback, no failure notice, no
/// mode report. Its caller gets an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_mode_failure_changes_nothing() {
    let (driver, _sup) = driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_SET_MODE_SLOW_FAIL", "default"),
    ]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let older = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.set_permission_mode(PermissionMode::Ask).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    // What the newer edit reported is read before the older one fails.
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(300), stream.recv()).await {}
    let failed = older.await.unwrap();
    assert!(failed.is_err(), "{failed:?}");
    let mut late = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(500), stream.recv()).await
    {
        late.push(event);
    }
    assert!(
        !late.iter().any(|event| matches!(
            event,
            HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_mode_failed"
        )),
        "{late:?}"
    );
    assert!(
        !late
            .iter()
            .any(|event| matches!(event, HarnessEvent::PermissionMode(_))),
        "{late:?}"
    );
    let reply = assistant_texts(&run_turn(&session, &mut stream, "mode").await).concat();
    assert!(reply.contains("plan"), "{reply}");
    driver.shutdown().await;
}

/// Startup fails closed: when full access cannot be put in place at open (a
/// failed mode switch on a generic agent, or a start mode fleet cannot map
/// and no lower mode to report), automatic authority is off for the
/// connection, the daemon is told (`AutomaticWithdrawn { at_open: true }`),
/// and requests go to the person.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_access_that_fails_at_open_gives_no_automatic_allow() {
    for case in ["switch_fails", "unmappable"] {
        let agent = match case {
            "switch_fails" => mock("mock")
                .env("MOCK_MODES", "1")
                .env("MOCK_SET_MODE_FAILS", "1"),
            _ => mock("mock")
                .env("MOCK_MODES", "1")
                .env("MOCK_MODE_IDS", "mystery,other")
                .env("MOCK_START_MODE", "mystery"),
        };
        let (driver, _sup) = driver(vec![agent]);
        let mut s = spec("mock");
        s.permission_mode = PermissionMode::FullAccess;
        let (session, mut stream) = open_spec(&driver, s).await.unwrap();
        session
            .start_turn(TurnId::new(), TurnInput::text("ask"))
            .await
            .unwrap();
        let mut withdrawn = None;
        let request = loop {
            match recv(&mut stream).await {
                HarnessEvent::AutomaticWithdrawn { at_open } => withdrawn = Some(at_open),
                HarnessEvent::Event(EventKind::ApprovalRequested { request }) => break request,
                HarnessEvent::Event(EventKind::TurnEnded { .. }) => {
                    panic!("{case}: answered automatically")
                }
                _ => {}
            }
        };
        assert_eq!(withdrawn, Some(true), "{case}");
        session
            .respond(request.id, Decision::Cancelled)
            .await
            .unwrap();
        until_turn_end(&mut stream).await;
        driver.shutdown().await;
    }
}

/// The allow matches what was shown: a permission request that changes its
/// tool call (here, the title) has the changed item flushed to the sink
/// before the automatic allow is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_tool_call_is_shown_before_the_automatic_allow() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODES", "1")]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "askchanged").await;
    let target = work_path("other.txt");
    let shown = events.iter().position(|e| {
        matches!(
            e,
            EventKind::ItemUpserted { item } if matches!(
                &item.body,
                ItemBody::ToolCall(call)
                    if call.title.contains("Write other file") && call.title.contains(&target)
            )
        )
    });
    let approved = events.iter().position(|e| {
        matches!(
            e,
            EventKind::Notice { notice } if notice.code == "permission_auto_approved"
        )
    });
    assert!(
        matches!((shown, approved), (Some(shown), Some(approved)) if shown < approved),
        "{events:?}"
    );
    assert!(assistant_texts(&events).contains(&"changed:selected:allow".to_owned()));
    driver.shutdown().await;
}

/// The allow matches what was shown: a request whose diff changed to text
/// of the same length
/// has its updated item queued before the allow is written. With the sink
/// held full, no allow is written at all; once there is room, the updated
/// item is queued and only then the allow goes out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_same_length_diff_change_reaches_the_sink_before_the_allow() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log).env("MOCK_MODES", "1")]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (sink, mut stream) = channel(4);
    let session = tokio::time::timeout(WAIT, driver.open(s, sink.clone()))
        .await
        .unwrap()
        .unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("askdiff"))
        .await
        .unwrap();
    let tool = |event: &HarnessEvent| match event {
        HarnessEvent::Event(EventKind::ItemUpserted { item })
        | HarnessEvent::ToolWithApprovalDisplay { item, .. } => match &item.body {
            ItemBody::ToolCall(call) if call.title.starts_with("Edit a.txt") => Some(call.status),
            _ => None,
        },
        _ => None,
    };
    // Up to the announcement; then the sink is held full before the request
    // comes (the agent pauses).
    while tool(&recv(&mut stream).await).is_none() {}
    let filler = || {
        HarnessEvent::Event(EventKind::Notice {
            notice: fleet_core::event::Notice {
                severity: Severity::Info,
                code: "filler".into(),
                message: String::new(),
                limit: None,
                compaction: None,
            },
        })
    };
    let mut filled = 0;
    while sink.try_send(filler()) {
        filled += 1;
    }
    assert!(filled > 0);
    // Barrier: the request is on the wire to fleet; then time for the
    // adapter to read it and decide.
    tokio::time::timeout(WAIT, async {
        while !log_text(&log).contains("asked") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent sent its request");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !log_text(&log).contains("permission"),
        "an allow was written while the updated item could not be queued"
    );
    // Room again: the updated item comes first, then the allow.
    for _ in 0..filled {
        recv(&mut stream).await;
    }
    let updated = recv(&mut stream).await;
    assert!(
        matches!(tool(&updated), Some(ToolStatus::AwaitingApproval)),
        "{updated:?}"
    );
    let events = until_turn_end(&mut stream).await;
    assert!(
        assistant_texts(&events)
            .iter()
            .any(|t| t == "diff:selected:allow")
    );
    assert!(log_text(&log).contains("permission selected:allow"));
    driver.shutdown().await;
}

/// A withdrawal during the open of a resumed session (after its replay) is
/// reported as one at open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_withdrawal_while_a_resumed_session_opens_is_reported_at_open() {
    let (driver, _sup) = driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_SET_MODE_FAILS", "1")
            .env("MOCK_LOAD_REPLAY", "3"),
    ]);
    let mut s = resuming("mock", "old");
    s.permission_mode = PermissionMode::FullAccess;
    let (_session, mut stream) = open_spec(&driver, s).await.unwrap();
    let at_open = loop {
        if let HarnessEvent::AutomaticWithdrawn { at_open } = recv(&mut stream).await {
            break at_open;
        }
    };
    assert!(at_open);
    driver.shutdown().await;
}

/// A downgrade retried after the first one timed out is not reported as
/// applied on the strength of the mode cache: the request goes out again,
/// and only the agent's answer confirms it. Automatic allows stay off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_downgrade_retried_after_a_timeout_waits_for_the_agent() {
    let (driver, _sup) = driver_with(
        vec![
            mock("mock")
                .env("MOCK_MODES", "1")
                .env("MOCK_SET_MODE_SLOW", "default"),
        ],
        |c| c.stall_timeout(Duration::from_millis(300)),
    );
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    for attempt in ["first", "retry"] {
        let result = session.set_permission_mode(PermissionMode::Ask).await;
        assert!(
            matches!(result, Err(HarnessError::Timeout(_))),
            "{attempt}: {result:?}"
        );
    }
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;
}

/// Tools the daemon routes by its own policy (`AskUserQuestion`,
/// `ExitPlanMode`) reach the daemon unchanged: the adapter neither allows
/// them automatically nor cancels them (also when only `deny` is offered).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_daemon_routed_tool_is_never_allowed_automatically() {
    for (name, deny_only) in fleet_harness::DAEMON_ROUTED_TOOLS
        .into_iter()
        .flat_map(|name| [(name, false), (name, true)])
    {
        // Offering only `deny` (a delegate's `ExitPlanMode`), it is not
        // cancelled either: the daemon's policy answers it.
        let mut agent = mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_ASK_TOOL_NAME", name);
        if deny_only {
            agent = agent.env("MOCK_ASK_DENY_ONLY", "1");
        }
        let (driver, _sup) = driver(vec![agent]);
        let mut s = spec("mock");
        s.permission_mode = PermissionMode::FullAccess;
        let (session, mut stream) = open_spec(&driver, s).await.unwrap();
        session
            .start_turn(TurnId::new(), TurnInput::text("ask"))
            .await
            .unwrap();
        let (request, automatic) = request_after(&mut stream).await;
        assert!(!automatic, "{name}");
        session
            .respond(request.id, Decision::Cancelled)
            .await
            .unwrap();
        until_turn_end(&mut stream).await;
        driver.shutdown().await;
    }
}

/// A downgrade retried after a timeout, then rejected by the agent both
/// times, never reports the downgrade: a rejected edit falls back to the
/// mode the agent last confirmed (full access), not to the optimistic one
/// the first attempt left in the cache. Automatic allows stay off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rejected_downgrade_retry_never_reports_the_downgrade() {
    let (driver, _sup) = driver_with(
        vec![
            mock("mock")
                .env("MOCK_MODES", "1")
                .env("MOCK_SET_MODE_SLOW_FAIL", "default"),
        ],
        |c| c.stall_timeout(Duration::from_millis(300)),
    );
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    for _ in 0..2 {
        let result = session.set_permission_mode(PermissionMode::Ask).await;
        assert!(
            matches!(result, Err(HarnessError::Timeout(_))),
            "{result:?}"
        );
    }
    // Both rejections arrive about a second after each attempt.
    let mut reported = Vec::new();
    let mut failed = 0;
    let until = tokio::time::Instant::now() + Duration::from_millis(2500);
    while let Ok(Some(event)) = tokio::time::timeout_at(until, stream.recv()).await {
        match event {
            HarnessEvent::PermissionMode(mode) => reported.push(mode),
            HarnessEvent::Event(EventKind::Notice { notice })
                if notice.code == "permission_mode_failed" =>
            {
                failed += 1;
            }
            _ => {}
        }
    }
    assert_eq!(failed, 1, "the newest attempt's rejection is reported");
    assert!(!reported.contains(&PermissionMode::Ask), "{reported:?}");
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;
}

/// An explicit close stops the running turn first when every request the
/// client holds is open in the session (answered `cancelled` first):
/// `session/cancel` reaches the agent although the event sink is full and
/// the actor waits on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_sends_session_cancel_before_a_full_sink_is_drained() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log)]);
    // Room for the announcement and the request's tool item: the request is
    // open in the session when the actor waits on the sink.
    let (sink, mut stream) = channel(2);
    let session = tokio::time::timeout(WAIT, driver.open(spec("mock"), sink))
        .await
        .unwrap()
        .unwrap();
    // A permission request waits for a person; its events fill the sink.
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    while !matches!(
        recv(&mut stream).await,
        HarnessEvent::Event(EventKind::TurnStarted { .. })
    ) {}
    // Not reading any more: the sink fills, and the actor waits on it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    session.close(CloseMode::Stop).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !log_text(&log).contains("cancel ") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent got session/cancel while the sink was full");
    // The open request is answered `cancelled` too (before the cancel on
    // the wire; the agent logs the two from different tasks, so the log's
    // order is not the wire's: the strict forms replay checks the order).
    tokio::time::timeout(Duration::from_secs(5), async {
        while !log_text(&log).contains("permission cancelled") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the open request was answered");
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_secs(2), stream.recv()).await {}
    driver.shutdown().await;
}

/// A request the agent withdrew (`$/cancel_request`) is never allowed: a
/// person's allow given after the withdrawal goes out as `cancelled`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_the_agent_withdrew_is_never_allowed() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log)]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("askwithdrawn"))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    tokio::time::timeout(WAIT, async {
        while !log_text(&log).contains("withdrew") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Time for the withdrawal to reach the client.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let allow = &request.options[0];
    let _ = session
        .respond(
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
        )
        .await;
    until_turn_end(&mut stream).await;
    let text = log_text(&log);
    assert!(text.contains("permission cancelled"), "{text}");
    assert!(!text.contains("selected:allow"), "{text}");
    driver.shutdown().await;
}

/// A request about a tool call that already finished (a replayed request)
/// is not "announced": it is never allowed automatically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replayed_request_for_a_finished_tool_is_never_allowed_automatically() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODES", "1")]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("askreplayed"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;
}

/// The shown item names the target: a tool whose target is only in its
/// locations shows it in its title before an automatic allow, and a request
/// that moves the target has the moved item queued before the allow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_shown_tool_names_its_target_before_an_automatic_allow() {
    for (moved, target) in [(false, work_path("x.txt")), (true, work_path("y.txt"))] {
        let mut agent = mock("mock").env("MOCK_MODES", "1");
        if moved {
            agent = agent.env("MOCK_ASK_MOVE", "1");
        }
        let (driver, _sup) = driver(vec![agent]);
        let mut s = spec("mock");
        s.permission_mode = PermissionMode::FullAccess;
        let (session, mut stream) = open_spec(&driver, s).await.unwrap();
        let events = run_turn(&session, &mut stream, "asklocated").await;
        let shown = events.iter().position(|e| matches!(
            e,
            EventKind::ItemUpserted { item } if matches!(
                &item.body,
                ItemBody::ToolCall(call)
                    if call.title.contains(&target) && call.status == ToolStatus::AwaitingApproval
            )
        ));
        let approved = events.iter().position(|e| {
            matches!(
                e,
                EventKind::Notice { notice } if notice.code == "permission_auto_approved"
            )
        });
        assert!(
            matches!((shown, approved), (Some(shown), Some(approved)) if shown < approved),
            "{moved}: {events:?}"
        );
        driver.shutdown().await;
    }
}

/// A request that renames an announced daemon-routed tool fails closed: the
/// announced name counts, so it is never allowed automatically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_renaming_a_routed_tool_is_never_allowed_automatically() {
    let (driver, _sup) = driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_ASK_TOOL_NAME", "ExitPlanMode")
            .env("MOCK_ASK_RENAME", "write_file"),
    ]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;
}

/// A daemon-routed tool's identity is sticky: a request that renames it is
/// never allowed automatically, and does not overwrite the stored name, so
/// the next request for it is not allowed automatically either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_routed_tool_stays_routed_across_renaming_requests() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODES", "1")]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("askrenamed"))
        .await
        .unwrap();
    // The person allows the first (the tool keeps running); the second is
    // still not allowed automatically.
    for answer in ["allow", "cancel"] {
        let (request, automatic) = request_after(&mut stream).await;
        assert!(!automatic, "{answer}");
        let decision = if answer == "allow" {
            Decision::Selected {
                option: "allow".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            }
        } else {
            Decision::Cancelled
        };
        session.respond(request.id, decision).await.unwrap();
    }
    let events = until_turn_end(&mut stream).await;
    assert!(
        assistant_texts(&events).contains(&"renamed:selected:allow:cancelled".to_owned()),
        "{events:?}"
    );
    driver.shutdown().await;
}

/// A mode the agent reports live during `session/load` applies (it is
/// state, not replayed history): a lower one withdraws automatic authority.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mode_reported_during_a_load_applies() {
    let (driver, _sup) = driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_LOAD_REPLAY", "2")
            .env("MOCK_LOAD_MODE", "plan"),
    ]);
    let mut s = resuming("mock", "old");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let (request, automatic) = request_after(&mut stream).await;
    assert!(!automatic);
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;
}

/// G8: a mode edit waits for its confirmation at most the stall timeout:
/// with the actor stalled it is refused with an error, never reported done;
/// the actor still applies it in order and then reports the mode, so the
/// daemon learns it. At teardown the edit is refused too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mode_edit_not_applied_in_time_is_refused_then_reported() {
    let (driver, _sup) = driver_with(vec![mock("mock").env("MOCK_MODES", "1")], |c| {
        c.stall_timeout(Duration::from_millis(300))
    });
    let (sink, mut stream) = channel(1);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    s.system_prompt_append = Some("x".into()); // one more init event than fits
    let session = driver.open(s, sink).await.unwrap();
    let refused = tokio::time::timeout(
        Duration::from_secs(10),
        session.set_permission_mode(PermissionMode::Ask),
    )
    .await
    .expect("the wait for the actor is bounded");
    assert!(
        matches!(refused, Err(HarnessError::Timeout(_))),
        "{refused:?}"
    );
    loop {
        if matches!(
            recv(&mut stream).await,
            HarnessEvent::PermissionMode(PermissionMode::Ask)
        ) {
            break;
        }
    }
    // Teardown while an edit waits: an error, never success.
    let (sink, stream) = channel(1);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    s.system_prompt_append = Some("x".into());
    let session = driver.open(s, sink).await.unwrap();
    let waiting = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.set_permission_mode(PermissionMode::Ask).await }
    });
    drop(stream);
    let refused = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("bounded")
        .unwrap();
    assert!(refused.is_err(), "{refused:?}");
    driver.shutdown().await;
}

/// G3: an allow after `close` never goes out: the open request is answered
/// `cancelled`, and the answer reports that cancel, not the allow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_after_close_is_refused_and_the_request_cancelled() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log)]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    session.close(CloseMode::Stop).await.unwrap();
    let allow = &request.options[0];
    // The commit point reports what it sent: never the allow.
    let answered = session
        .respond_with_outcome(
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
            None,
        )
        .await;
    assert!(
        !matches!(answered, Ok(Decision::Selected { .. })),
        "{answered:?}"
    );
    wait_for_log(&log, "permission cancelled").await;
    assert!(
        !log_text(&log).contains("permission selected"),
        "{}",
        log_text(&log)
    );
    driver.shutdown().await;
}

/// Open permission requests are capped per session by count and by total
/// size: one over the cap is refused with an error, and every open one
/// stays open (the interrupt then answers each of them).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_permission_requests_are_capped_by_count_and_size() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    for (prompt, asked) in [("askflood:40:0", 40), ("askflood:20:60", 20)] {
        let (session, mut stream) = open(&driver, "mock").await;
        session
            .start_turn(TurnId::new(), TurnInput::text(prompt))
            .await
            .unwrap();
        let (mut open, mut refused, mut bytes) = (0usize, 0usize, 0usize);
        while open + refused < asked {
            match next_kind(&mut stream).await {
                EventKind::ApprovalRequested { request } => {
                    open += 1;
                    bytes += serde_json::to_vec(&request).unwrap().len();
                }
                EventKind::Notice { notice } if notice.code == "permission_request_limit" => {
                    refused += 1;
                }
                _ => {}
            }
        }
        assert!(
            open <= 32 && bytes <= 1024 * 1024 && refused > 0,
            "{prompt}: {open} open ({bytes} bytes), {refused} refused"
        );
        session.interrupt().await.unwrap();
        let events = until_turn_end(&mut stream).await;
        let expected = format!("cancelled:{open} refused:{refused} other:0");
        let texts = assistant_texts(&events);
        assert!(texts.contains(&expected), "{prompt}: {texts:?}");
    }
    driver.shutdown().await;
}

/// Gate re-check 3: the auth-required `TurnEnded` carries the login hint,
/// built from the executable's path; the final message is masked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_auth_required_turn_end_hides_private_paths() {
    let Some(home) = std::env::var("HOME").ok().filter(|h| h.len() > 1) else {
        return;
    };
    let mut agent = mock("mock");
    agent.login_hint = Some(format!("run `{home}/bin/agy acp --login` once to sign in"));
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "authfail").await;
    let failed = events
        .iter()
        .find_map(|e| match e {
            EventKind::TurnEnded {
                outcome: TurnOutcome::Failed { message, .. },
                ..
            } => Some(message.clone()),
            _ => None,
        })
        .expect("auth required ends the turn");
    assert!(failed.contains("requires authentication"), "{failed}");
    assert!(!failed.contains(&home), "{failed}");
    assert!(failed.contains("~/bin/agy"), "{failed}");
    driver.shutdown().await;
}

/// Gate re-check 2 item 1: the prompt-error `TurnEnded` and the crash
/// failure (exit text and stderr tail) show the user's home as `~`, never
/// the absolute path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turn_and_crash_failures_hide_private_paths() {
    let Some(home) = std::env::var("HOME").ok().filter(|h| h.len() > 1) else {
        return;
    };
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "failpath").await;
    let failed = events
        .iter()
        .find_map(|e| match e {
            EventKind::TurnEnded {
                outcome: TurnOutcome::Failed { message, .. },
                ..
            } => Some(message.clone()),
            _ => None,
        })
        .expect("the prompt error ends the turn");
    assert!(!failed.contains(&home), "{failed}");
    assert!(failed.contains("~/secret/y"), "{failed}");

    session
        .start_turn(TurnId::new(), TurnInput::text("crashpath"))
        .await
        .unwrap();
    let (events, error) = wait_for_exit(&mut stream).await;
    let error = error.expect("crash exit carries an error");
    assert!(!error.contains(&home), "{error}");
    assert!(
        error.contains("~/secret/x"),
        "stderr tail kept, home hidden: {error}"
    );
    for event in &events {
        if let EventKind::TurnEnded {
            outcome: TurnOutcome::Failed { message, .. },
            ..
        } = event
        {
            assert!(!message.contains(&home), "{message}");
        }
    }
    driver.shutdown().await;
}

/// When the daemon side drops the event stream, every open permission
/// request is answered at once: no agent request waits forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_event_stream_answers_open_permission_requests() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log)]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    approval(&mut stream).await;
    drop(stream);
    wait_for_log(&log, "permission cancelled").await;
    drop(session);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_fails_running_turns_and_exits_every_session_on_the_process() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (a, mut a_stream) = open(&driver, "mock").await;
    let (b, mut b_stream) = open(&driver, "mock").await;
    let (_idle, mut idle_stream) = open(&driver, "mock").await;
    assert_eq!(driver.process_count(), 1);

    b.start_turn(TurnId::new(), TurnInput::text("slow"))
        .await
        .unwrap();
    loop {
        if matches!(next_kind(&mut b_stream).await, EventKind::ItemDelta { .. }) {
            break;
        }
    }
    a.start_turn(TurnId::new(), TurnInput::text("crash"))
        .await
        .unwrap();

    for stream in [&mut a_stream, &mut b_stream] {
        let (events, terminal) = wait_for_terminal(stream).await;
        let HarnessEvent::Exited { error } = terminal else {
            panic!("expected terminal event with crash status: {terminal:?}");
        };
        let ended: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                EventKind::TurnEnded { outcome, .. } => Some(outcome.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(ended.len(), 1, "exactly one TurnEnded: {events:?}");
        assert!(
            matches!(
                ended[0],
                TurnOutcome::Failed {
                    retryable: true,
                    ..
                }
            ),
            "{ended:?}"
        );
        let error = error.expect("crash exit carries an error");
        assert!(error.contains("17"), "exit code in message: {error}");
        for outcome in &ended {
            let TurnOutcome::Failed { message, .. } = outcome else {
                unreachable!()
            };
            assert!(
                message.contains("17"),
                "turn failure names the exit: {message}"
            );
        }
    }
    let (events, terminal) = wait_for_terminal(&mut idle_stream).await;
    assert!(events.is_empty(), "an idle session has no turn to fail");
    assert!(
        matches!(terminal, HarnessEvent::Exited { error: Some(error) } if error.contains("17"))
    );

    // The pool recovers: a new session gets a fresh process.
    let (c, mut c_stream) = open(&driver, "mock").await;
    let events = run_turn(&c, &mut c_stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

#[tokio::test]
async fn configured_peer_request_window_warns_and_uses_isolated_processes() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_target(false)
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let (driver, supervisor) = tracing::subscriber::with_default(subscriber, || {
        driver(vec![
            AcpAgentConfig::new("mock", MOCK)
                .max_sessions_per_process(2)
                .peer_request_window(37, 86_543),
        ])
    });
    let first = open(&driver, "mock").await;
    let second = open(&driver, "mock").await;
    assert_eq!(
        supervisor.spawned_total(),
        2,
        "the sessions must not share a process"
    );
    assert_eq!(supervisor.live_count(), 2);
    let warning = std::fs::read_to_string(log.path()).unwrap();
    assert_eq!(
        warning.matches("peer_request_window").count(),
        1,
        "{warning}"
    );
    assert!(warning.contains("WARN"), "{warning}");
    for value in ["37", "86543"] {
        assert!(
            !warning.contains(value),
            "request window values must not be logged"
        );
    }
    drop((first, second));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn twenty_sessions_multiplex_on_one_process() {
    let (driver, supervisor) = driver(vec![mock("mock").max_sessions_per_process(32)]);
    let mut opens = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let driver = Arc::clone(&driver);
        opens.spawn(async move { open(&driver, "mock").await });
    }
    let mut sessions = Vec::new();
    while let Some(opened) = opens.join_next().await {
        sessions.push(opened.unwrap());
    }
    assert_eq!(supervisor.spawned_total(), 1, "one process for all 20");
    assert_eq!(driver.process_count(), 1);

    let mut turns = tokio::task::JoinSet::new();
    for (session, mut stream) in sessions {
        turns.spawn(async move {
            let events = run_turn(&session, &mut stream, "pong").await;
            (session, stream, events)
        });
    }
    let mut survivors = Vec::new();
    while let Some(done) = turns.join_next().await {
        let (session, stream, events) = done.unwrap();
        assert_eq!(*outcome(&events), TurnOutcome::Completed);
        assert_eq!(
            assistant_texts(&events).last().map(String::as_str),
            Some("pong")
        );
        survivors.push((session, stream));
    }
    assert_eq!(survivors.len(), 20);
    driver.shutdown().await;
    assert_eq!(supervisor.live_count(), 0);
}

/// Many sessions across several processes, several turns each, with a
/// mid-stream interrupt per session: every turn ends exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stress_many_sessions_many_turns() {
    let (driver, supervisor) = driver(vec![mock("mock").max_sessions_per_process(16)]);
    let opened = tokio::time::timeout(
        WAIT,
        futures::future::join_all((0..64).map(|_| open(&driver, "mock"))),
    )
    .await
    .unwrap();
    assert_eq!(
        supervisor.spawned_total(),
        4,
        "64 idle sessions at 16 per process"
    );
    let mut tasks = tokio::task::JoinSet::new();
    for (n, (session, mut stream)) in opened.into_iter().enumerate() {
        tasks.spawn(async move {
            for round in 0..4 {
                let events = run_turn(&session, &mut stream, "pong").await;
                assert_eq!(
                    *outcome(&events),
                    TurnOutcome::Completed,
                    "session {n} round {round}"
                );
                assert_eq!(
                    assistant_texts(&events).last().map(String::as_str),
                    Some("pong")
                );
            }
            session
                .start_turn(TurnId::new(), TurnInput::text("slow"))
                .await
                .unwrap();
            loop {
                if matches!(next_kind(&mut stream).await, EventKind::ItemDelta { .. }) {
                    break;
                }
            }
            session.interrupt().await.unwrap();
            let events = until_turn_end(&mut stream).await;
            assert_eq!(*outcome(&events), TurnOutcome::Interrupted);
            session.close(CloseMode::Stop).await.unwrap();
            let (_, error) = wait_for_exit(&mut stream).await;
            assert_eq!(error, None);
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
    assert_eq!(supervisor.spawned_total(), 4);
    driver.shutdown().await;
    assert_eq!(supervisor.live_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_idle_sessions_pack_at_the_default_capacity() {
    let (driver, supervisor) = driver(vec![mock("mock")]);
    let capacity = fleet_harness_acp::DEFAULT_MAX_SESSIONS_PER_PROCESS;
    let sessions = capacity * 2 + 1;
    let opened = tokio::time::timeout(
        WAIT,
        futures::future::join_all((0..sessions).map(|_| open(&driver, "mock"))),
    )
    .await
    .unwrap();
    assert_eq!(u64::try_from(opened.len()).unwrap(), u64::from(sessions));
    assert_eq!(
        supervisor.spawned_total(),
        u64::from(sessions.div_ceil(capacity))
    );
    driver.shutdown().await;
    assert_eq!(supervisor.live_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_spill_to_new_processes_beyond_the_cap() {
    let (driver, supervisor) = driver(vec![mock("mock").max_sessions_per_process(4)]);
    let mut open_sessions = Vec::new();
    for _ in 0..10 {
        open_sessions.push(open(&driver, "mock").await);
    }
    assert_eq!(
        supervisor.spawned_total(),
        3,
        "10 sessions at 4 per process"
    );
    assert_eq!(driver.process_count(), 3);
    for (session, stream) in &mut open_sessions {
        let events = run_turn(session, stream, "pong").await;
        assert_eq!(*outcome(&events), TurnOutcome::Completed);
    }
    driver.shutdown().await;
    assert_eq!(supervisor.live_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn updates_before_the_new_session_response_are_staged_and_routed() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_EARLY_UPDATE", "1")]);
    let (_session, mut stream) = open(&driver, "mock").await;
    // The agent sent an assistant chunk *before* answering session/new.
    let first = next_kind(&mut stream).await;
    assert!(
        matches!(
            &first,
            EventKind::ItemUpserted {
                item: Item {
                    body: ItemBody::Message { .. },
                    turn: None,
                    ..
                }
            }
        ),
        "{first:?}"
    );
    // Then the text itself: as a delta, or already finalized by the
    // out-of-turn idle flush (which supersedes the delta).
    let second = next_kind(&mut stream).await;
    let text_seen = match &second {
        EventKind::ItemDelta {
            delta: Delta::Text { text },
            ..
        } => text.clone(),
        EventKind::ItemUpserted { .. } => assistant_texts(std::slice::from_ref(&second)).concat(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(text_seen, "early");
    driver.shutdown().await;
}

#[tokio::test]
async fn open_emits_three_fixed_step_events() {
    use tracing::instrument::WithSubscriber as _;

    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let marker = "synthetic-private-input";
    let (driver, _) = driver(vec![mock("mock").env("MOCK_SYSTEM_PROMPT", "1")]);
    let mut spec = spec("mock");
    spec.system_prompt_append = Some(marker.into());
    let attempt_id = spec.session.to_string();
    tokio::time::timeout(Duration::from_secs(10), async {
        let opened = open_spec(&driver, spec).with_subscriber(subscriber).await;
        driver.shutdown().await;
        opened.unwrap();
    })
    .await
    .expect("open and shutdown finish within ten seconds");

    let log = log_text(&log);
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|event: &serde_json::Value| event["fields"]["message"] == "acp_open_step")
        .collect();
    let steps: Vec<_> = events
        .iter()
        .map(|event| event["fields"]["step"].as_str().unwrap())
        .collect();
    assert_eq!(
        steps,
        ["spawn", "initialize", "session/new"],
        "open emits the exact step list"
    );
    for event in events {
        let fields = &event["fields"];
        assert!(fields["elapsed_ms"].is_u64());
        assert_eq!(fields["outcome"], "ok");
        assert_eq!(fields["attempt_id"].as_str(), Some(attempt_id.as_str()));
    }
    assert!(!log.contains(marker), "step logs omit the input marker");
}

/// The next command report, skipping every other event (a test that wants the
/// events too reads the stream itself).
async fn next_report(stream: &mut EventStream) -> fleet_core::commands::CommandReport {
    loop {
        if let HarnessEvent::Commands(report) = recv(stream).await {
            return report;
        }
    }
}

fn report_names(report: &fleet_core::commands::CommandReport) -> Vec<&str> {
    report.commands.iter().map(|c| c.name.as_str()).collect()
}

/// An `available_commands_update` sent *before* `session/new` is answered is
/// staged with the other early updates and still becomes a report; names are
/// sorted, a leading slash is dropped and an input hint is the argument hint.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_announced_before_the_new_session_response_become_a_report() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_COMMANDS", "1")]);
    let (_session, mut stream) = open(&driver, "mock").await;
    let report = next_report(&mut stream).await;
    assert_eq!(report.syntax, fleet_core::commands::CommandSyntax::Slash);
    assert_eq!(report_names(&report), ["compact", "init", "review"]);
    let compact = &report.commands[0];
    assert_eq!(compact.description, "Summarize the conversation");
    assert_eq!(compact.argument_hint, "[instructions]");
    assert_eq!(report.commands[1].argument_hint, "");
    assert!(
        report
            .commands
            .iter()
            .all(|c| c.kind == fleet_core::commands::CommandKind::Command)
    );
    assert_eq!(
        driver.command_syntax(Some("mock")),
        fleet_core::commands::CommandSyntax::Slash
    );
    driver.shutdown().await;
}

/// A later update replaces the whole list, and no debug notice reports it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_commands_update_replaces_the_list_without_a_notice() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_COMMANDS", "1")]);
    let (session, mut stream) = open(&driver, "mock").await;
    assert_eq!(
        report_names(&next_report(&mut stream).await),
        ["compact", "init", "review"]
    );
    session
        .start_turn(TurnId::new(), TurnInput::text("commands"))
        .await
        .unwrap();
    let mut turn_events = Vec::new();
    let replacement = loop {
        match recv(&mut stream).await {
            HarnessEvent::Commands(report) => break report,
            HarnessEvent::Event(kind) => turn_events.push(kind),
            _ => {}
        }
    };
    assert_eq!(report_names(&replacement), ["fmt"]);
    turn_events.extend(until_turn_end(&mut stream).await);
    assert!(
        !turn_events.iter().any(|e| matches!(
            e,
            EventKind::Notice { notice } if notice.code == "acp_available_commands"
        )),
        "{turn_events:?}"
    );
    driver.shutdown().await;
}

/// An agent listing thousands of commands is bounded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_huge_command_list_is_bounded() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("hugecommands"))
        .await
        .unwrap();
    let report = next_report(&mut stream).await;
    assert_eq!(
        report.commands.len(),
        fleet_core::commands::MAX_COMMANDS,
        "kept the first sorted 256"
    );
    assert!(report.truncated);
    assert_eq!(report.commands[0].name, "cmd0000");
    let events = until_turn_end(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

/// Replayed history is suppressed, but a command list sent during the load is
/// state and still reaches the menu.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_sent_while_a_session_is_loaded_are_not_dropped_with_the_replay() {
    let agent = mock("mock")
        .env("MOCK_COMMANDS", "1")
        .env("MOCK_LOAD_REPLAY", "5");
    let (driver, _sup) = driver(vec![agent]);
    let (_session, mut stream) = open_spec(&driver, resuming("mock", "old")).await.unwrap();
    let report = next_report(&mut stream).await;
    assert_eq!(report_names(&report), ["compact", "init", "review"]);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_processes_are_shut_down_after_the_ttl() {
    let (driver, supervisor) = driver_with(vec![mock("mock")], |c| {
        c.idle_ttl(Duration::from_millis(250))
    });
    let (session, mut stream) = open(&driver, "mock").await;
    assert_eq!(driver.process_count(), 1);
    // Still in use: nothing is reaped.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(supervisor.live_count(), 1);

    let native = session.close(CloseMode::Park).await.unwrap();
    let (_, error) = wait_for_exit(&mut stream).await;
    assert_eq!(error, None);
    assert!(native.id.is_some());
    tokio::time::timeout(WAIT, async {
        while supervisor.live_count() > 0 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("idle process was not reaped");
    assert_eq!(driver.process_count(), 0);

    // Resume on a brand-new process through session/load.
    let mut resume = spec("mock");
    resume.resume = Some(native.clone());
    let (resumed, mut stream) = open_spec(&driver, resume).await.unwrap();
    assert_eq!(resumed.native_ref().id, native.id);
    let events = run_turn(&resumed, &mut stream, "pong").await;
    // The `session/load` history replay is suppressed: only this turn's items.
    assert_eq!(assistant_texts(&events), ["", "pong"]);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_connection_is_not_reaped() {
    let (driver, supervisor) = driver_with(vec![mock("mock")], |c| {
        c.idle_ttl(Duration::from_millis(100))
    });
    let (a, mut a_stream) = open(&driver, "mock").await;
    let (b, mut b_stream) = open(&driver, "mock").await;
    a.close(CloseMode::Park).await.unwrap();
    let _ = wait_for_exit(&mut a_stream).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(supervisor.live_count(), 1, "b still holds the process");
    let events = run_turn(&b, &mut b_stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_stop_calls_session_close_when_supported() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![
        mock("mock").env("MOCK_LOG", log.path().display().to_string()),
    ]);
    let (session, mut stream) = open(&driver, "mock").await;
    let id = session.native_ref().id.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("hold-without-reply"))
        .await
        .unwrap();
    wait_for_log(&log, &format!("prompt {id}: hold-without-reply")).await;
    session.close(CloseMode::Stop).await.unwrap();
    let (_, terminal) = wait_for_terminal(&mut stream).await;
    assert_eq!(terminal, HarnessEvent::Exited { error: None });
    wait_for_log(&log, &format!("close {id}")).await;
    // Park does not close it.
    let (parked, mut stream) = open(&driver, "mock").await;
    parked.close(CloseMode::Park).await.unwrap();
    let (_, terminal) = wait_for_terminal(&mut stream).await;
    assert_eq!(terminal, HarnessEvent::UnconfirmedExit { error: None });
    driver.shutdown().await;
    let text = std::fs::read_to_string(log.path()).unwrap();
    assert_eq!(text.matches("close ").count(), 1);
}

struct NoTools;

#[async_trait::async_trait]
impl ToolHost for NoTools {
    fn tools(&self) -> Vec<ToolDef> {
        Vec::new()
    }
    async fn call(&self, _ctx: ToolCallCtx, _name: &str, _args: serde_json::Value) -> ToolOutput {
        ToolOutput::error("unused")
    }
}

fn with_tools(mut spec: SessionSpec) -> SessionSpec {
    spec.tools = Some(InjectedTools {
        host: Arc::new(NoTools),
        http: Some(McpHttpRoute {
            url: "http://127.0.0.1:7777/mcp/abc".into(),
            bearer: "session-token".into(),
        }),
    });
    spec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_tools_are_offered_as_an_http_mcp_server() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open_spec(&driver, with_tools(spec("mock"))).await.unwrap();
    let events = run_turn(&session, &mut stream, "mcp").await;
    let reply = assistant_texts(&events).pop().unwrap();
    let servers: serde_json::Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(servers.as_array().unwrap().len(), 1, "{servers}");
    assert_eq!(servers[0]["type"], "http");
    assert_eq!(servers[0]["name"], "fleet");
    assert_eq!(servers[0]["url"], "http://127.0.0.1:7777/mcp/abc");
    assert_eq!(servers[0]["headers"][0]["name"], "Authorization");
    assert_eq!(servers[0]["headers"][0]["value"], "Bearer session-token");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_tools_without_http_mcp_support_warn_and_are_omitted() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_NO_HTTP_MCP", "1")]);
    let (session, mut stream) = open_spec(&driver, with_tools(spec("mock"))).await.unwrap();
    let notice = loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await {
            break notice;
        }
    };
    assert_eq!(notice.code, "fleet_tools_unavailable");
    assert_eq!(notice.severity, Severity::Warning);
    let events = run_turn(&session, &mut stream, "mcp").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "[]");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_preset_authentication_refusal_names_the_login_command() {
    let home = tempfile::tempdir().unwrap();
    let mut agent = AcpAgentConfig::antigravity("agy", home.path(), "unused", None, false)
        .env("MOCK_AUTH", "1");
    agent.command = MOCK.into();
    agent.min_version = None;
    let (driver, _sup) = driver(vec![agent]);
    let result = open_spec(&driver, spec("antigravity")).await;
    driver.shutdown().await;
    let Err(HarnessError::Auth(message)) = result else {
        panic!("expected an authentication refusal");
    };
    assert!(message.contains("agy acp --login"), "{message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authentication_required_is_surfaced_with_the_listed_methods() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_AUTH", "1")]);
    let (sink, _stream) = channel(16);
    let error = driver.open(spec("mock"), sink).await.unwrap_err();
    let HarnessError::Auth(message) = error else {
        panic!("expected Auth, got {error:?}");
    };
    assert!(message.contains("key (API key)"), "{message}");
    driver.shutdown().await;

    for listed in [true, false] {
        let mut agent = routed_mock("mock").env("MOCK_AUTH_MESSAGE", "auth-marker");
        if listed {
            agent = agent.env("MOCK_AUTH", "1");
        }
        agent.login_hint = Some("run mock login".into());
        let (driver, _) = new_driver(vec![agent]);
        let error = open_spec(&driver, routed_spec("mock")).await.unwrap_err();
        driver.shutdown().await;
        let HarnessError::Auth(message) = error else {
            panic!("expected Auth");
        };
        assert!(!message.contains("available methods"));
        assert!(message.contains("run mock login"));
        assert!(message.contains("session/new") && message.contains("-32000"));
        assert!(!message.contains("auth-marker"));
    }

    // With an automatic method configured, the driver authenticates itself.
    let (driver, _sup) = driver_with(
        vec![mock("mock").env("MOCK_AUTH", "1").auth_method("key")],
        |c| c,
    );
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

#[tokio::test]
async fn ferric_failure_refuses_acp_before_spawning() {
    let (driver, _supervisor) = driver(vec![mock("mock")]);
    let mut spec = spec("mock");
    spec.check_open = Some(Arc::new(|| {
        Err(HarnessError::Unavailable("ferric setup required".into()))
    }));
    let (sink, _events) = channel(16);
    let result = driver.open(spec, sink).await;
    let process_count = driver.process_count();
    driver.shutdown().await;
    assert!(matches!(result, Err(HarnessError::Unavailable(_))));
    assert_eq!(process_count, 0, "started an agent despite the refusal");
}

#[tokio::test]
async fn ferric_failure_refuses_acp_retry_after_authentication() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = mock("mock")
        .env("MOCK_AUTH", "1")
        .env("MOCK_LOG", log.path().display().to_string())
        .auth_method("key");
    let (driver, _supervisor) = driver(vec![agent]);
    let mut spec = spec("mock");
    let path = log.path().to_path_buf();
    spec.check_open = Some(Arc::new(move || {
        if std::fs::read_to_string(&path)?
            .lines()
            .any(|line| line == "authenticate")
        {
            return Err(HarnessError::Unavailable("ferric setup required".into()));
        }
        Ok(())
    }));
    let (sink, _events) = channel(16);
    let result = driver.open(spec, sink).await;
    driver.shutdown().await;
    let requests = std::fs::read_to_string(log.path()).unwrap();
    assert!(requests.lines().any(|line| line == "authenticate"));
    assert_eq!(
        requests
            .lines()
            .filter(|line| *line == "session/new")
            .count(),
        1
    );
    assert!(matches!(result, Err(HarnessError::Unavailable(_))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_mode_and_model_are_applied_through_session_options() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = mock("mock")
        .env("MOCK_MODES", "1")
        .env("MOCK_MODELS", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::Plan;
    s.model = Some("smart".into());
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "mode").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "plan");
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "smart");

    // Loosening is a restart onto a process for the new mode, never in
    // place: this process has served plan.
    let error = session
        .set_permission_mode(PermissionMode::AcceptEdits)
        .await
        .expect_err("a raise reopens");
    assert!(matches!(error, HarnessError::Unsupported(_)), "{error:?}");
    let events = run_turn(&session, &mut stream, "mode").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "plan");
    let text = std::fs::read_to_string(log.path()).unwrap();
    assert!(
        text.contains("set_mode plan") && text.contains("set_config model"),
        "{text}"
    );

    // An unavailable model is reported, not fatal.
    let mut s = spec("mock");
    s.model = Some("does-not-exist".into());
    let (_session, mut stream) = open_spec(&driver, s).await.unwrap();
    let notice = loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await {
            break notice;
        }
    };
    assert_eq!(notice.code, "model_unavailable");
    driver.shutdown().await;
}

/// The first warning or error notice on `stream`.
async fn first_notice(stream: &mut EventStream) -> fleet_core::event::Notice {
    loop {
        if let EventKind::Notice { notice } = next_kind(stream).await
            && matches!(notice.severity, Severity::Warning | Severity::Error)
        {
            return notice;
        }
    }
}

/// A resumed session names model `smart`; the agent starts on `fast`.
fn resuming_smart(agent: &str) -> SessionSpec {
    let mut s = resuming(agent, "old");
    s.model = Some("smart".into());
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prompt_goes_only_on_a_model_the_agent_confirms_and_a_plain_agent_warns() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let required = |id: &str, switch: &str| {
        let mut agent = mock(id)
            .env("MOCK_MODELS", "1")
            .env(switch, "1")
            .env("MOCK_LOG", log.path().display().to_string());
        agent.require_model = true;
        agent
    };
    let (driver, _sup) = driver(vec![
        required("failing", "MOCK_SET_CONFIG_FAILS"),
        required("stuck", "MOCK_MODEL_STUCK"),
        mock("plain")
            .env("MOCK_MODELS", "1")
            .env("MOCK_SET_CONFIG_FAILS", "1"),
    ]);
    // An agent that requires the model: before the prompt fleet sets it and
    // reads the reply. The request fails, or the reply shows another model:
    // no prompt goes out, the person sees why, and the model fault holds.
    for (agent, why) in [
        ("failing", "setting the model to `smart` failed"),
        ("stuck", "answered with model `fast`, not `smart`"),
    ] {
        let (session, mut stream) = open_spec(&driver, resuming_smart(agent))
            .await
            .expect("open");
        let refused = session
            .start_turn(TurnId::new(), TurnInput::text("model"))
            .await
            .expect_err(agent);
        assert!(
            matches!(&refused, HarnessError::Unavailable(m) if m.contains(why)),
            "{agent}: {refused:?}"
        );
        let notice = first_notice(&mut stream).await;
        assert_eq!(
            (notice.code.as_str(), notice.severity),
            ("prompt_refused", Severity::Error),
            "{agent}: {notice:?}"
        );
        assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    }
    // Any other agent warns and runs on its own model, as before.
    let (session, mut stream) = open_spec(&driver, resuming_smart("plain"))
        .await
        .expect("open");
    let notice = first_notice(&mut stream).await;
    assert_eq!(
        (notice.code.as_str(), notice.severity),
        ("model_select_failed", Severity::Warning)
    );
    assert!(notice.message.contains("-32603"));
    assert!(notice.message.contains("synthetic-settings-private-marker"));
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "fast");
    driver.shutdown().await;
    assert_eq!(sets(&log, "model"), 2);
    assert!(!log_text(&log).contains("prompt "));
}

/// A guarded session that names `fast`, the model the agent starts on.
fn resuming_fast(agent: &str) -> SessionSpec {
    let mut s = resuming(agent, "old");
    s.model = Some("fast".into());
    s
}

/// The next model fault report on `stream`: whether it stands, and the model
/// the agent runs.
async fn model_fault(stream: &mut EventStream) -> (bool, Option<String>) {
    loop {
        if let HarnessEvent::ModelFault {
            standing, running, ..
        } = recv(stream).await
        {
            return (standing, running.map(|m| m.to_string()));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_model_fault_holds_until_the_person_chooses_a_model() {
    let mut agent = mock("stuck")
        .env("MOCK_MODELS", "1")
        .env("MOCK_MODEL_STUCK", "1");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_fast("stuck"))
        .await
        .expect("open");
    let refused = |result: Result<(), HarnessError>, why: &str| matches!(result, Err(HarnessError::Unavailable(m)) if m.contains(why));
    // The agent acknowledges `smart` but stays on `fast`: the prompt is
    // refused, and the daemon is told which model runs.
    session.set_model("smart".into()).await.unwrap();
    let first = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await;
    assert!(refused(first, "answered with model `fast`, not `smart`"));
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    assert!(session.model_fault().await.unwrap());
    // The daemon's settle sends the row's wanted model (`deep`, not the
    // running `fast`): the fault stands, and the prompt is refused without
    // asking the agent.
    session.set_model("deep".into()).await.unwrap();
    let after_settle = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await;
    assert!(refused(after_settle, "only the person's choice"));
    // A choice the agent rejects keeps the fault, and says which model runs.
    session
        .choose_settings(Some("smart".into()), None)
        .await
        .expect_err("the agent stays on `fast`");
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    // A failed choice rolls back to the wanted model from before (`deep`),
    // never the rejected one and never what the agent runs.
    let after_reject = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await;
    assert!(refused(after_reject, "asks for model `deep`"));
    // Only the person's own choice ends it, once the reply shows the model.
    session
        .choose_settings(Some("fast".into()), None)
        .await
        .unwrap();
    assert_eq!(model_fault(&mut stream).await, (false, Some("fast".into())));
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "fast");
    assert!(!session.model_fault().await.unwrap());
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prompt_is_refused_when_the_effort_reply_shows_another_model() {
    let mut agent = mock("moves")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_EFFORT_MOVES_MODEL", "1");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming_smart("moves");
    spec.reasoning_effort = Some("high".into());
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    // The model reply shows `smart`; the effort reply shows `high`, but the
    // agent is back on `fast`. Every reply must show both wanted ids.
    let refused = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("the last reply shows another model");
    assert!(
        matches!(&refused, HarnessError::Unavailable(m) if m.contains("answered with model `fast`, not `smart`")),
        "{refused:?}"
    );
    assert!(model_fault(&mut stream).await.0);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_new_setting_request_goes_while_one_is_unanswered() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("held")
        .env("MOCK_MODELS", "1")
        .env("MOCK_HOLD_CONFIG_ACK", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    // The local bound on a request (1 s) passes long before the agent could
    // still answer: that must not free the next request.
    let (driver, _sup) = driver_with(vec![agent], |mut config| {
        config.new_session_timeout = Duration::from_secs(1);
        config
    });
    let (session, _stream) = open_spec(&driver, resuming_smart("held"))
        .await
        .expect("open");
    // The `smart` request is never answered: refused, and the hold starts.
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("unanswered");
    // A later choice must not send another request while that one could
    // still move the agent: it is refused too.
    session
        .choose_settings(Some("fast".into()), None)
        .await
        .expect_err("an earlier request is unanswered");
    let sent = std::fs::read_to_string(log.path())
        .unwrap()
        .matches("set_config model")
        .count();
    assert_eq!(sent, 1, "one request at a time");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_model_fault_reaches_the_daemon_when_the_inbox_is_full() {
    let mut agent = mock("stuck")
        .env("MOCK_MODELS", "1")
        .env("MOCK_MODEL_STUCK", "1");
    agent.require_model = true;
    let (driver, _sup) = driver_with(vec![agent], |c| c.stall_timeout(Duration::from_secs(60)));
    // A consumer that does not read yet: the flood fills the sink, then the
    // session's inbox.
    let (sink, mut stream) = channel(64);
    let session = tokio::time::timeout(WAIT, driver.open(resuming_fast("stuck"), sink))
        .await
        .expect("open timed out")
        .expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("flood"))
        .await
        .expect("confirmed");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // The reply to this choice cannot be read while the inbox is full: the
    // choice fails, and the hold starts. Its report must not be dropped.
    session
        .choose_settings(Some("smart".into()), None)
        .await
        .expect_err("no answer while the inbox is full");
    assert!(model_fault(&mut stream).await.0);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_choice_of_the_model_only_keeps_the_rows_wanted_effort() {
    let mut agent = mock("strict")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    // The session asks for a model the agent does not offer, with `high`;
    // the agent runs `fast` / `low`.
    let mut spec = resuming("strict", "old");
    spec.model = Some("gone".into());
    spec.reasoning_effort = Some("high".into());
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("effort"))
        .await
        .expect_err("`gone` is not offered");
    // The person chooses only the model; the daemon fills the effort from
    // the row's wanted `high`, never from what the agent runs (`low`).
    session
        .choose_settings(Some("fast".into()), Some("high".into()))
        .await
        .unwrap();
    let events = run_turn(&session, &mut stream, "effort").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "high");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_without_a_wanted_model_keeps_the_hold() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("strict")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming("strict", "old");
    spec.model = Some("gone".into());
    let (session, _stream) = open_spec(&driver, spec).await.expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("effort"))
        .await
        .expect_err("`gone` is not offered");
    // An effort-only choice with no wanted model: nothing to confirm, so
    // the hold stays and no request is sent.
    session
        .choose_settings(None, Some("high".into()))
        .await
        .expect_err("a recovery needs a model");
    assert!(session.model_fault().await.unwrap());
    assert_eq!(
        sets(&log, "model"),
        0,
        "`gone` is never sent, and nothing after"
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_reply_shows_the_daemon_the_model_the_agent_now_runs() {
    let mut agent = mock("late")
        .env("MOCK_MODELS", "1")
        .env("MOCK_CONFIG_DELAY_MS", "6000");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_smart("late"))
        .await
        .expect("open");
    // The `smart` request is answered after the bound: refused, hold on `fast`.
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("not confirmed in time");
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    // The late reply moves the agent to `smart`: the held row must say so.
    assert_eq!(model_fault(&mut stream).await, (true, Some("smart".into())));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_effort_applies_to_a_model_without_an_effort_selector() {
    let mut agent = mock("partial")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_EFFORT_MODELS", "fast");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming("partial", "old");
    spec.model = Some("gone".into());
    spec.reasoning_effort = Some("low".into());
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("`gone` is not offered");
    // `smart` has no effort selector: the choice takes, and no effort applies
    // (the confirmed model reply says so, not the cache).
    let chosen = session
        .choose_settings(Some("smart".into()), None)
        .await
        .unwrap();
    assert_eq!(
        (chosen.model, chosen.effort),
        (SettingNow::Set("smart".into()), SettingNow::NotApplicable)
    );
    let chosen = session
        .choose_settings(Some("smart".into()), Some("high".into()))
        .await
        .unwrap();
    assert_eq!(
        chosen.effort,
        SettingNow::NotApplicable,
        "an asked effort that does not apply"
    );
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "smart");
    driver.shutdown().await;
}

/// Every `set_config_option` the agent saw for `config`, in order.
fn sets(log: &tempfile::NamedTempFile, config: &str) -> usize {
    std::fs::read_to_string(log.path())
        .unwrap()
        .matches(&format!("set_config {config}"))
        .count()
}

/// The next model fault report on `stream`, with the effort.
async fn fault_report(stream: &mut EventStream) -> (bool, Option<String>, Option<String>) {
    loop {
        if let HarnessEvent::ModelFault {
            standing,
            running,
            running_effort,
            ..
        } = recv(stream).await
        {
            return (
                standing,
                running.map(|m| m.to_string()),
                running_effort.map(|e| e.to_string()),
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_prompt_confirms_the_model_and_effort_even_when_unchanged() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("named")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming_fast("named");
    spec.reasoning_effort = Some("high".into());
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    run_turn(&session, &mut stream, "effort").await;
    let events = run_turn(&session, &mut stream, "effort").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "high");
    // Two prompts, nothing changed in between: both set and read again.
    assert_eq!((sets(&log, "model"), sets(&log, "effort")), (2, 2));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordinary_prompt_records_no_effort_for_a_model_without_one() {
    let mut agent = mock("partial")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_EFFORT_MODELS", "fast");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming_smart("partial");
    spec.reasoning_effort = Some("low".into());
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect("`smart` confirmed; no effort applies to it");
    // The daemon is told: `smart`, and no effort (the row clears it).
    assert_eq!(
        fault_report(&mut stream).await,
        (false, Some("smart".into()), None)
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_prompt_needs_a_chosen_model_and_a_model_selector() {
    // An agent whose replies have no model selector.
    let mut bare = mock("bare");
    bare.require_model = true;
    let (driver, _sup) = driver(vec![bare]);
    // No model named, and the agent reports none: nothing can be confirmed.
    let (session, _stream) = open_spec(&driver, resuming("bare", "old"))
        .await
        .expect("open");
    let refused = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await;
    assert!(
        matches!(&refused, Err(HarnessError::Unavailable(m)) if m.contains("no model is chosen")),
        "{refused:?}"
    );
    // A model named, but no reply shows a model: refused, and held.
    let mut named = resuming("bare", "other");
    named.model = Some("fast".into());
    let (session, mut stream) = open_spec(&driver, named).await.expect("open");
    let refused = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await;
    assert!(
        matches!(&refused, Err(HarnessError::Unavailable(m)) if m.contains("offers no model `fast`")),
        "{refused:?}"
    );
    assert!(model_fault(&mut stream).await.0);
    driver.shutdown().await;
}

/// Option (b) applies only at `session/new`: a resume of a guarded session
/// whose row names no model never adopts the default the agent reports
/// after the resume; every prompt is refused, and no request is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_guarded_session_never_adopts_the_agents_reset_default() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("default")
        .env("MOCK_MODELS", "1")
        .env("MOCK_LOAD_MODEL", "smart")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, _stream) = open_spec(&driver, resuming("default", "old"))
        .await
        .expect("open");
    let refused = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await;
    assert!(
        matches!(&refused, Err(HarnessError::Unavailable(m)) if m.contains("no model is chosen")),
        "{refused:?}"
    );
    assert_eq!(sets(&log, "model"), 0);
    driver.shutdown().await;
}

/// The reset path: a guarded session whose model was reset (the row names
/// none) restarts by a resume; the agent's reset default is not left
/// running unnamed: every prompt is refused until a model is chosen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_session_reset_to_no_model_refuses_after_its_restart() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("default")
        .env("MOCK_MODELS", "1")
        .env("MOCK_LOAD_MODEL", "smart")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut named = spec("default");
    named.model = Some("fast".into());
    let (session, mut stream) = open_spec(&driver, named).await.expect("open");
    run_turn(&session, &mut stream, "model").await;
    let native = session.close(CloseMode::Park).await.unwrap();
    drop(session);
    wait_for_exit(&mut stream).await;
    // The reset leaves the row with no model; the restart is a resume.
    let mut reset = spec("default");
    reset.resume = Some(native);
    let (restarted, _stream) = reopen_spec(&driver, reset).await.expect("restart");
    let refused = restarted
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await;
    assert!(
        matches!(&refused, Err(HarnessError::Unavailable(m)) if m.contains("no model is chosen")),
        "{refused:?}"
    );
    assert_eq!(sets(&log, "model"), 1, "only the first prompt's request");
    driver.shutdown().await;
}

/// A hold marked `chosen` but with no wanted model (nothing to confirm)
/// stays at the reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chosen_hold_without_a_wanted_model_stays_at_the_reopen() {
    let mut agent = mock("strict").env("MOCK_MODELS", "1");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming("strict", "old");
    let mut hold = ModelHold::new("gone", Some("fast".into()), None);
    hold.chosen = true;
    spec.model_hold = Some(hold);
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    assert!(session.model_fault().await.unwrap());
    driver.shutdown().await;
}

/// Owner Q4, option (b): a guarded session that names no model runs on the
/// model the agent reports at open, recorded as wanted; after a resume that
/// resets the agent, that model is applied and confirmed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_session_that_names_no_model_keeps_the_agents_model_across_a_resume() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("default")
        .env("MOCK_MODELS", "1")
        .env("MOCK_LOAD_MODEL", "smart")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, spec("default")).await.expect("open");
    // The daemon is told to record `fast` (the row shows it).
    assert_eq!(
        fault_report(&mut stream).await,
        (false, Some("fast".into()), None)
    );
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "fast");
    let native = session.close(CloseMode::Park).await.unwrap();
    drop(session);
    wait_for_exit(&mut stream).await;
    // The row now names `fast`; the load resets the agent to `smart`.
    let mut resumed_spec = spec("default");
    resumed_spec.resume = Some(native);
    resumed_spec.model = Some("fast".into());
    let (resumed, mut stream) = reopen_spec(&driver, resumed_spec).await.expect("resume");
    let events = run_turn(&resumed, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "fast");
    assert_eq!(
        sets(&log, "model"),
        2,
        "set and confirmed before each prompt"
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_session_takes_no_steer_and_no_compaction_through_a_hold() {
    let mut agent = mock("guarded")
        .env("MOCK_MODELS", "1")
        .env("MOCK_COMMANDS", "1");
    agent.require_model = true;
    agent.steer_by_prompt = true;
    agent.compact_by_command = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_fast("guarded"))
        .await
        .expect("open");
    // A steer could not be confirmed when it is sent: refused.
    session
        .start_turn(TurnId::new(), TurnInput::text("slow"))
        .await
        .expect("confirmed");
    let steer = session.steer(TurnInput::text("more")).await;
    #[cfg(debug_assertions)]
    assert!(
        matches!(&steer, Err(HarnessError::Unavailable(m)) if m.contains("middle of a turn")),
        "{steer:?}"
    );
    #[cfg(not(debug_assertions))]
    assert!(
        matches!(&steer, Err(HarnessError::Unsupported("steer"))),
        "{steer:?}"
    );
    session.interrupt().await.unwrap();
    until_turn_end(&mut stream).await;
    // A hold: the compaction (a prompt) is refused too.
    session.set_model("gone".into()).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("`gone` is not offered");
    let compact = session.compact(TurnId::new(), None).await;
    assert!(
        matches!(&compact, Err(HarnessError::Unavailable(m)) if m.contains("only the person's choice")),
        "{compact:?}"
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_confirms_the_settings_of_the_latest_edit() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("compacts")
        .env("MOCK_MODELS", "1")
        .env("MOCK_COMMANDS", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    agent.compact_by_command = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_fast("compacts"))
        .await
        .expect("open");
    session.set_model("smart".into()).await.unwrap();
    session
        .compact(TurnId::new(), None)
        .await
        .expect("compacts");
    until_turn_end(&mut stream).await;
    // The compaction set and read `smart` first.
    let text = std::fs::read_to_string(log.path()).unwrap();
    let set = text.find("set_config model").expect("the model was set");
    let compact = text.find("prompt").expect("the compaction prompt");
    assert!(set < compact, "{text}");
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "smart");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unanswered_selection_blocks_reopen_on_any_process() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("held")
        .env("MOCK_MODELS", "1")
        .env("MOCK_HOLD_CONFIG_ACK", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_smart("held"))
        .await
        .expect("open");
    // `smart` is never answered: refused, held.
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("unanswered");
    let native = session.close(CloseMode::Park).await.unwrap();
    drop(session);
    // The route is free once the old instance has exited.
    wait_for_exit(&mut stream).await;
    // The reopen: the row keeps the wanted `smart` and the hold.
    let mut spec = resuming_smart("held");
    spec.resume = Some(native);
    spec.model_hold = Some(ModelHold::new("unanswered", Some("fast".into()), None));
    let refused = open_spec(&driver, spec).await;
    assert!(
        matches!(
            refused,
            Err(HarnessError::Timeout(
                "unanswered model or effort request before restore"
            ))
        ),
        "the fence must settle before restore"
    );
    assert_eq!(
        sets(&log, "model"),
        1,
        "one request at a time, across the reopen"
    );
    driver.shutdown().await;
}

/// A guarded `late` session (its first setting reply comes after 6 s) whose
/// prompt was refused and that was parked while the reply was late; with the
/// spec of its reopen (the row: wanted `smart`, held on `fast`).
async fn parked_with_a_late_reply(driver: &AcpDriver) -> SessionSpec {
    let (session, mut stream) = open_spec(driver, resuming_smart("late"))
        .await
        .expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("not confirmed in time");
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    let native = session.close(CloseMode::Park).await.unwrap();
    drop(session);
    // The route is free once the old instance has exited.
    wait_for_exit(&mut stream).await;
    let mut spec = resuming_smart("late");
    spec.resume = Some(native);
    spec.model_hold = Some(ModelHold::new("late", Some("fast".into()), None));
    spec
}

fn late_agent() -> AcpAgentConfig {
    let mut agent = mock("late")
        .env("MOCK_MODELS", "1")
        .env("MOCK_CONFIG_DELAY_FIRST_MS", "6000");
    agent.require_model = true;
    agent
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chosen_restore_keeps_the_older_setting_fence_on_driver_timeout() {
    assert_chosen_restore_keeps_older_setting_fence(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chosen_restore_keeps_the_older_setting_fence_on_outer_deadline() {
    assert_chosen_restore_keeps_older_setting_fence(true).await;
}

async fn assert_chosen_restore_keeps_older_setting_fence(outer_deadline: bool) {
    let dir = tempfile::tempdir().unwrap();
    let release = dir.path().join("release");
    let log = tempfile::NamedTempFile::new_in(&dir).unwrap();
    let mut agent = log_agent("late", &log).env("MOCK_MODELS", "1").env(
        "MOCK_CONFIG_FIRST_RELEASE_FILE",
        release.display().to_string(),
    );
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = parked_with_a_late_reply(&driver).await;
    spec.model_hold.as_mut().unwrap().chosen = true;
    let (sink, stream) = channel(1024);
    let limit = if outer_deadline {
        Duration::from_secs(1)
    } else {
        WAIT
    };
    let result = tokio::time::timeout(limit, driver.open(spec, sink)).await;
    if outer_deadline {
        assert!(result.is_err(), "the caller's deadline should expire");
    } else {
        assert!(matches!(
            result,
            Ok(Err(HarnessError::Timeout(
                "unanswered model or effort request before restore"
            )))
        ));
    }
    let watch = stream.open_model_choice_fence().cloned();
    let held = watch
        .as_ref()
        .is_some_and(fleet_harness::ModelChoiceFence::unsettled);
    assert_eq!(sets(&log, "model"), 1);
    assert!(!log_text(&log).contains("prompt"));
    std::fs::write(&release, "").unwrap();
    if let Some(watch) = watch {
        tokio::time::timeout(WAIT, async {
            while watch.unsettled() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the older reply should settle the fence");
    }
    driver.shutdown().await;
    assert!(
        held,
        "the reopen must expose the outstanding setting request"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_reply_cannot_replace_the_reopened_surface() {
    let (driver, _sup) = driver(vec![late_agent().env("MOCK_LOAD_MODEL", "fast")]);
    let spec = parked_with_a_late_reply(&driver).await;
    let (reopened, mut stream) = reopen_spec(&driver, spec).await.expect("reopen");
    // Restore waits for the earlier `smart` reply, then resets to `fast`.
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    reopened
        .choose_settings(Some("unoffered".into()), None)
        .await
        .expect_err("the probe does not change the model");
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    reopened.close(CloseMode::Park).await.unwrap();
    loop {
        match recv(&mut stream).await {
            HarnessEvent::ModelFault { running, .. } => {
                assert_eq!(running.as_deref(), Some("fast"));
            }
            terminal @ (HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }) => {
                assert_eq!(terminal, HarnessEvent::UnconfirmedExit { error: None });
                break;
            }
            _ => {}
        }
    }
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_reply_while_parked_is_reconciled_at_the_reopen() {
    let scratch = tempfile::tempdir().unwrap();
    let release = scratch.path().join("release-config");
    let persisted = scratch.path().join("native-model");
    let agent = late_agent()
        .env("MOCK_CONFIG_FIRST_RELEASE_FILE", release.to_str().unwrap())
        .env("MOCK_PERSIST_MODEL_FILE", persisted.to_str().unwrap());
    let (driver, supervisor) = driver(vec![agent]);
    let spec = parked_with_a_late_reply(&driver).await;
    assert!(!persisted.exists());
    std::fs::write(&release, []).unwrap();
    let (reopened, mut stream) = open_spec(&driver, spec).await.expect("reopen");
    assert_eq!(std::fs::read_to_string(persisted).unwrap(), "smart");
    assert_eq!(supervisor.spawned_total(), 2);
    assert_eq!(model_fault(&mut stream).await, (true, Some("smart".into())));
    assert!(reopened.model_fault().await.unwrap(), "still held");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_choice_made_while_parked_is_confirmed_at_the_reopen() {
    let mut agent = mock("strict").env("MOCK_MODELS", "1");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming("strict", "old");
    spec.model = Some("gone".into());
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("`gone` is not offered");
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    let native = session.close(CloseMode::Park).await.unwrap();
    drop(session);
    // The route is free once the old instance has exited.
    wait_for_exit(&mut stream).await;
    // While parked, the person chose `smart` (the row's hold is `chosen`).
    let mut spec = resuming_smart("strict");
    spec.resume = Some(native);
    let mut hold = ModelHold::new("gone", Some("fast".into()), None);
    hold.chosen = true;
    spec.model_hold = Some(hold);
    let (reopened, mut stream) = reopen_spec(&driver, spec).await.expect("reopen");
    // The open confirms the choice. The hold ends after the daemon commits.
    assert_eq!(
        model_fault(&mut stream).await,
        (false, Some("smart".into()))
    );
    assert!(reopened.model_fault().await.unwrap());
    reopened.acknowledge_open_model_choice();
    let events = run_turn(&reopened, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "smart");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_waits_for_the_late_reply() {
    let mut agent = mock("late")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_CONFIG_DELAY_FIRST_MS", "6000");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming_smart("late");
    spec.reasoning_effort = Some("high".into());
    let (session, _stream) = open_spec(&driver, spec).await.expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("not confirmed in time");
    // The person chooses the effort while the `smart` reply is late (the
    // daemon fills the row's wanted `smart`): the recovery waits for that
    // reply, then confirms.
    let chosen = session
        .choose_settings(Some("smart".into()), Some("high".into()))
        .await
        .expect("recovered");
    assert_eq!(chosen.model, SettingNow::Set("smart".into()));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prompt_runs_on_the_model_the_agent_confirms() {
    let mut agent = mock("slow")
        .env("MOCK_MODELS", "1")
        .env("MOCK_CONFIG_DELAY_MS", "500");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_fast("slow"))
        .await
        .expect("open");
    // The agent takes a change only when it answers, 500 ms later. The
    // prompt goes after that answer, on `smart`.
    session.set_model("smart".into()).await.unwrap();
    let counter = Arc::new(AtomicU64::new(0));
    let cleaned = AtomicBool::new(false);
    let refuse = |event: TurnModelEvent<'_>| {
        match event {
            TurnModelEvent::Confirmed(model) => {
                assert_eq!(model, Some("smart"));
                counter.fetch_add(1, Ordering::SeqCst);
            }
            TurnModelEvent::DispatchFailed => cleaned.store(true, Ordering::SeqCst),
        }
        None
    };
    let refused = TurnId::new();
    let checked = AuthorityEpoch::now(Arc::clone(&counter));
    assert!(matches!(
        session
            .start_turn_with_model(
                refused,
                TurnInput::text("model"),
                Some(checked),
                Some(&refuse)
            )
            .await,
        Err(HarnessError::AuthorityChanged)
    ));
    assert!(cleaned.load(Ordering::SeqCst));

    let observed = AtomicBool::new(false);
    let observe = |event: TurnModelEvent<'_>| {
        assert!(matches!(event, TurnModelEvent::Confirmed(Some("smart"))));
        observed.store(true, Ordering::SeqCst);
        None
    };
    let turn = TurnId::new();
    session
        .start_turn_with_model(turn, TurnInput::text("model"), None, Some(&observe))
        .await
        .unwrap();
    assert!(observed.load(Ordering::SeqCst));
    let events = until_turn_end(&mut stream).await;
    assert!(
        matches!(events.last(), Some(EventKind::TurnEnded { turn: ended, .. }) if *ended == turn)
    );
    assert_eq!(assistant_texts(&events).pop().unwrap(), "smart");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopped_delegate_sends_no_prompt_after_async_model_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    let release = dir.path().join("release");
    let log = tempfile::NamedTempFile::new_in(&dir).unwrap();
    let mut agent = log_agent("launch-stop", &log).env("MOCK_MODELS", "1").env(
        "MOCK_CONFIG_FIRST_RELEASE_FILE",
        release.display().to_string(),
    );
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, _stream) = open_spec(&driver, resuming_fast("launch-stop"))
        .await
        .unwrap();
    session.set_model("smart".into()).await.unwrap();
    let cancel = fleet_harness::LaunchCancellation::new(tokio_util::sync::CancellationToken::new());
    let send = session.start_launch_turn(
        TurnId::new(),
        TurnInput::text("Stopped task"),
        None,
        None,
        &cancel,
    );
    tokio::pin!(send);
    tokio::select! {
        result = &mut send => panic!("prompt finished before confirmation: {result:?}"),
        result = tokio::time::timeout(WAIT, async {
            while sets(&log, "model") == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }) => result.unwrap(),
    }
    cancel.cancel();
    std::fs::write(&release, "").unwrap();
    let result = send.await;
    driver.shutdown().await;
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(cause)) if matches!(**cause, HarnessError::LaunchCancelled)),
        "{result:?}"
    );
    assert!(!log_text(&log).contains("prompt"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_registration_precedes_the_prompt_on_the_wire() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = mock("wire-order")
        .env("MOCK_MODELS", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    agent.require_model = true;
    agent.steer_by_prompt = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_fast("wire-order"))
        .await
        .unwrap();
    session.set_model("smart".into()).await.unwrap();
    let native = session.native_ref().id.unwrap();
    let authority = Arc::new(AtomicU64::new(0));
    let revoke_on_registration = |event: TurnModelEvent<'_>| {
        if let TurnModelEvent::Confirmed(model) = event {
            assert_eq!(model, Some("smart"));
            authority.fetch_add(1, Ordering::SeqCst);
        }
        None
    };
    let refused = session
        .start_turn_with_model(
            TurnId::new(),
            TurnInput::text("revoked"),
            Some(AuthorityEpoch::now(Arc::clone(&authority))),
            Some(&revoke_on_registration),
        )
        .await;
    if refused.is_ok() {
        until_turn_end(&mut stream).await;
    }
    session
        .start_turn_checked(
            TurnId::new(),
            TurnInput::text("model"),
            Some(AuthorityEpoch::now(authority)),
        )
        .await
        .unwrap();
    until_turn_end(&mut stream).await;
    driver.shutdown().await;
    let wire = log_text(&log);
    let prefix = format!("prompt {native}: ");
    let received: Vec<_> = wire
        .lines()
        .filter_map(|line| line.strip_prefix(&prefix))
        .collect();
    assert_eq!(received, ["model"], "the revoked prompt reached the wire");
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "registration must revoke authority before publication: {refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prompt_is_refused_when_the_agent_does_not_confirm_in_time() {
    let mut agent = mock("held")
        .env("MOCK_MODELS", "1")
        .env("MOCK_HOLD_CONFIG_ACK", "1");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming_fast("held"))
        .await
        .expect("open");
    let started = std::time::Instant::now();
    let refused = session
        .start_turn(TurnId::new(), TurnInput::text("model"))
        .await
        .expect_err("the agent never answers");
    // Refused at the bound (4 s), naming the model, and visibly.
    assert!(
        started.elapsed() >= Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert!(
        matches!(&refused, HarnessError::Unavailable(m) if m.contains("`fast`") && m.contains("still unanswered after 4 s")),
        "{refused:?}"
    );
    let notice = first_notice(&mut stream).await;
    assert_eq!(
        (notice.code.as_str(), notice.severity),
        ("prompt_refused", Severity::Error)
    );
    assert_eq!(model_fault(&mut stream).await, (true, Some("fast".into())));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_update_variants_become_debug_notices_and_do_not_break_the_turn() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "unknown").await;
    assert!(events.iter().any(|e| matches!(
        e,
        EventKind::Notice { notice } if notice.code == "unknown_message" && notice.severity == Severity::Debug
    )));
    assert_eq!(assistant_texts(&events).pop().unwrap(), "ok");
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs_requests_from_the_agent_are_refused() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "fs").await;
    // -32601: method not found (no fs capability was advertised).
    assert_eq!(assistant_texts(&events).pop().unwrap(), "fs:error -32601");
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_and_plan_are_reported() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODELS", "1")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "usage").await;
    assert!(events.iter().any(|e| matches!(
        e,
        EventKind::Usage { usage } if usage.context_tokens == Some(1234)
    )));
    let Some(EventKind::TurnEnded {
        usage: Some(usage), ..
    }) = events.last()
    else {
        panic!("TurnEnded carries per-turn usage: {events:?}");
    };
    assert_eq!((usage.input_tokens, usage.output_tokens), (10, 20));
    let tokens = usage.tokens.as_ref().unwrap();
    assert_eq!(tokens.model.as_deref(), Some("fast"));
    assert_eq!(tokens.context_tokens, Some(1234));
    assert_eq!(tokens.input_includes_cache, None);
    assert_eq!(tokens.output_includes_reasoning, None);

    let events = run_turn(&session, &mut stream, "plan").await;
    assert!(events.iter().any(|e| matches!(
        e,
        EventKind::ItemUpserted { item: Item { body: ItemBody::Plan { entries, .. }, .. } } if entries.len() == 1
    )));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_model_is_unknown_while_setting_acknowledgement_is_pending() {
    let (driver, _sup) = driver_with(
        vec![
            mock("mock")
                .env("MOCK_MODELS", "1")
                .env("MOCK_HOLD_CONFIG_ACK", "1"),
        ],
        |mut config| {
            config.new_session_timeout = Duration::from_secs(3);
            config
        },
    );
    let (session, mut stream) = open(&driver, "mock").await;
    session.set_model("smart".into()).await.unwrap();
    let events = run_turn(&session, &mut stream, "usage").await;
    let Some(EventKind::TurnEnded {
        usage: Some(usage), ..
    }) = events.last()
    else {
        panic!("TurnEnded carries per-turn usage: {events:?}");
    };
    assert_eq!(usage.tokens.as_ref().unwrap().model, None);
    let timed_out = |event: &EventKind| {
        matches!(event,
            EventKind::Notice { notice } if notice.code == "model_select_failed"
        )
    };
    if !events.iter().any(timed_out) {
        while !timed_out(&next_kind(&mut stream).await) {}
    }
    // The agent applied the model even though its acknowledgement never came.
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "smart");
    let events = run_turn(&session, &mut stream, "usage").await;
    let Some(EventKind::TurnEnded {
        usage: Some(usage), ..
    }) = events.last()
    else {
        panic!("TurnEnded carries per-turn usage: {events:?}");
    };
    assert_eq!(usage.tokens.as_ref().unwrap().model, None);
    driver.shutdown().await;
}

async fn assert_unknown_startup_usage(
    model: Option<&str>,
    effort: Option<&str>,
    probe: &str,
    applied: &str,
) {
    let (driver, _sup) = driver_with(
        vec![
            mock("mock")
                .env("MOCK_MODELS", "1")
                .env("MOCK_EFFORTS", "1")
                .env("MOCK_HOLD_CONFIG_ACK", "1"),
        ],
        |mut config| {
            config.new_session_timeout = Duration::from_secs(3);
            config
        },
    );
    let mut initial = spec("mock");
    initial.model = model.map(Into::into);
    initial.reasoning_effort = effort.map(Into::into);
    let (session, mut stream) = open_spec(&driver, initial).await.unwrap();
    let events = run_turn(&session, &mut stream, probe).await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), applied);
    let events = run_turn(&session, &mut stream, "usage").await;
    let Some(EventKind::TurnEnded {
        usage: Some(usage), ..
    }) = events.last()
    else {
        panic!("TurnEnded carries per-turn usage: {events:?}");
    };
    let tokens = usage.tokens.as_ref().unwrap();
    assert_eq!(tokens.model, None, "unconfirmed startup selection");
    assert_eq!(tokens.effort, None, "unconfirmed startup selection");
    assert_eq!(
        (tokens.input_tokens, tokens.output_tokens),
        (Some(10), Some(20))
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_attribution_is_unknown_after_startup_model_timeout() {
    assert_unknown_startup_usage(Some("smart"), None, "model", "smart").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_attribution_is_unknown_after_startup_effort_timeout() {
    assert_unknown_startup_usage(None, Some("high"), "effort", "high").await;
}

fn endpoint(base: &str) -> ResolvedEndpoint {
    ResolvedEndpoint {
        name: "proxy".into(),
        api: EndpointApi::Anthropic,
        base_url: base.into(),
        auth: ResolvedAuth::Bearer(Secret::new("route-token")),
        headers: BTreeMap::new(),
        compat: EndpointCompat::default(),
        model_override: None,
    }
}

#[cfg(unix)]
mod catalog {
    use super::*;
    use fleet_harness::spi::SelectTemplateSource;
    use rustix::fs::{Mode, OFlags, open};
    use std::fs;

    const VALID: &str = r#"{"version":1,"configOptions":[
      {"id":"a","name":"A","type":"select","category":"model","optionsSource":"route_models"},
      {"id":"b","name":"B","type":"select","category":"model","optionsSource":"route_models","currentValue":"one"},
      {"id":"c","name":"C","type":"select","category":"thought_level","options":[{"value":"lo","name":"Low"}]}
    ]}"#;

    fn setup(script: &str) -> (tempfile::TempDir, Arc<AcpDriver>, Supervisor) {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        fs::write(root.join("probe"), script).unwrap();
        let mut agent = mock("probe")
            .args(["session-only"])
            .env("MOCK_TOKEN", "sentinel");
        agent.catalog_command = Some("/bin/sh".into());
        agent.catalog_args = vec![
            root.join("probe").display().to_string(),
            root.display().to_string(),
        ];
        agent.catalog_home = Some(root);
        let (driver, supervisor) = driver(vec![agent]);
        (home, driver, supervisor)
    }

    async fn until(ready: impl FnMut() -> bool) {
        until_named(ready, "catalog sync point").await;
    }

    async fn until_named(mut ready: impl FnMut() -> bool, message: &str) {
        let deadline = std::time::Instant::now() + WAIT;
        while !ready() {
            assert!(std::time::Instant::now() < deadline, "{message}");
            tokio::task::yield_now().await;
        }
    }

    fn fifo(home: &tempfile::TempDir) -> PathBuf {
        let path = home.path().join("gate");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        path
    }

    #[tokio::test(start_paused = true)]
    async fn single_flight() {
        let (home, driver, supervisor) = setup(
            r#"
            set -eu
            test "$#:$2:$3" = '3:--fleet-catalog-v1:probe'
            test -z "${MOCK_TOKEN+x}${CARGO_MANIFEST_DIR+x}"
            test "$HOME" = "$(pwd -P)"
            test "${HOME%/*}" = "$1/acp/catalog"
            /bin/cat "$1/gate"
        "#,
        );
        let gate = fifo(&home);
        let changes = Arc::new(AtomicU64::new(0));
        let counter = changes.clone();
        driver.on_list_changed(Arc::new(move || {
            counter.fetch_add(1, Ordering::Relaxed);
        }));
        let barrier = Arc::new(tokio::sync::Barrier::new(100));
        let readers = (0..100).map(|_| {
            let (driver, barrier) = (driver.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                driver.warm_select_catalog("probe");
                assert_eq!(driver.select_templates("probe"), Vec::new());
            })
        });
        for reader in futures::future::join_all(readers).await {
            reader.unwrap();
        }
        assert_eq!(driver.catalog_tasks(), 1, "single-flight admission");
        for count in 1..=2 {
            until(|| {
                assert_ne!(driver.catalog_tasks(), 0, "isolated catalog invocation");
                let Ok(writer) = open(&gate, OFlags::WRONLY | OFlags::NONBLOCK, Mode::empty())
                else {
                    return false;
                };
                assert_eq!(
                    rustix::io::write(writer, VALID.as_bytes()).unwrap(),
                    VALID.len()
                );
                true
            })
            .await;
            until(|| driver.catalog_tasks() == 0).await;
            assert_eq!(driver.process_count(), 0);
            let found = driver.select_templates("probe");
            assert_eq!(found.len(), 3, "isolated catalog reply");
            assert_eq!(found[0].source, SelectTemplateSource::RouteModels);
            assert_eq!(found[0].current_value, None);
            assert_eq!(found[1].current_value.as_deref(), Some("one"));
            assert!(
                matches!(&found[2].source, SelectTemplateSource::Static(values) if values[0].id == "lo")
            );
            assert_eq!(changes.load(Ordering::Relaxed), 1);
            assert_eq!(supervisor.spawned_total(), count);
            if count == 1 {
                tokio::time::advance(Duration::from_secs(300)).await;
                driver.warm_select_catalog("probe");
                assert_eq!(driver.select_templates("probe"), found);
            }
        }
        driver.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn rejection_and_backoff() {
        let (home, driver, supervisor) = setup(r#"/bin/cat "$1/reply"; test ! -f "$1/fail""#);
        for (index, data) in [
            "{".into(),
            VALID.replace("\"version\":1", "\"version\":2"),
            VALID.replace("\"b\"", "\"a\""),
            VALID.replace("\"a\"", "\"mode\""),
            VALID.replace(
                "\"options\":",
                "\"optionsSource\":\"route_models\",\"options\":",
            ),
            VALID.replace("\"A\"", &format!("\"{}\"", "é".repeat(129))),
            format!("{VALID}{}", " ".repeat(262_145 - VALID.len())),
            VALID.into(),
        ]
        .into_iter()
        .enumerate()
        {
            if data == VALID {
                fs::write(home.path().join("fail"), "").unwrap();
            }
            fs::write(home.path().join("reply"), data).unwrap();
            driver.warm_select_catalog("probe");
            until(|| driver.catalog_tasks() == 0).await;
            assert!(
                driver.select_templates("probe").is_empty(),
                "accepted case {index}"
            );
            assert_eq!(supervisor.live_count(), 0);
            let delay = [60, 120, 240, 300][index.min(3)];
            tokio::time::advance(Duration::from_secs(delay - 1)).await;
            driver.warm_select_catalog("probe");
            assert_eq!(driver.catalog_tasks(), 0, "retry before backoff elapsed");
            assert_eq!(supervisor.spawned_total(), index as u64 + 1);
            tokio::time::advance(Duration::from_secs(1)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn warm_without_runtime() {
        let (_home, driver, supervisor) = setup("exit 0");
        std::thread::scope(|scope| {
            scope
                .spawn(|| driver.warm_select_catalog("probe"))
                .join()
                .expect("off-runtime warm");
        });
        driver.warm_select_catalog("probe");
        until(|| driver.catalog_tasks() == 0).await;
        assert_eq!(
            supervisor.spawned_total(),
            1,
            "off-runtime warm reserved the key"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn streaming_overflow() {
        let (home, driver, supervisor) = setup(
            r#"
            exec 3< "$1/gate"
            /bin/cat "$1/reply"
            exec /bin/cat <&3
        "#,
        );
        let gate = fifo(&home);
        fs::write(home.path().join("reply"), vec![b' '; 256 * 1024 + 1]).unwrap();
        let start = tokio::time::Instant::now();
        driver.warm_select_catalog("probe");
        let mut writer = None;
        until(|| {
            writer = open(&gate, OFlags::WRONLY | OFlags::NONBLOCK, Mode::empty()).ok();
            writer.is_some()
        })
        .await;
        until_named(|| driver.catalog_tasks() == 0, "overflow waited for EOF").await;
        drop(writer);
        assert_eq!(supervisor.spawned_total(), 1);
        assert_eq!(supervisor.live_count(), 0);
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "overflow waited for EOF"
        );
        assert_eq!(driver.select_templates("probe"), Vec::new());
        assert_eq!(
            fs::read_dir(home.path().join("acp/catalog"))
                .unwrap()
                .count(),
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reap() {
        use fleet_proc::{process_exists, process_is_zombie};
        for cancel in [false, true] {
            let (home, driver, supervisor) = setup(
                r#"
                trap '' TERM
                /bin/cat "$1/reply"
                /bin/cat "$1/gate" &
                descendant=$!
                trap 'echo term > "$1/term"; wait "$descendant"' TERM
                echo "$descendant" > "$1/pid"
                /bin/mv "$1/pid" "$1/ready"
                wait "$descendant"
            "#,
            );
            fifo(&home);
            fs::write(home.path().join("reply"), VALID).unwrap();
            driver.warm_select_catalog("probe");
            until(|| supervisor.live_count() == 1 && home.path().join("ready").exists()).await;
            let child = &supervisor.children()[0];
            assert_eq!(child.pid, child.pgid);
            let descendant = fs::read_to_string(home.path().join("ready"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert_eq!(process_is_zombie(descendant), Some(false));
            if cancel {
                driver.begin_shutdown(tokio::time::Instant::now() + Duration::from_secs(1));
            } else {
                tokio::time::advance(Duration::from_millis(3_001)).await;
            }
            let term = home.path().join("term");
            until(|| term.exists() || driver.catalog_tasks() == 0).await;
            assert!(term.exists(), "fixture did not survive TERM");
            assert_eq!(supervisor.live_count(), 1);
            assert_eq!(process_is_zombie(descendant), Some(false));
            tokio::time::advance(Duration::from_millis(101)).await;
            until_named(
                || driver.catalog_tasks() == 0,
                "no escalation after TERM grace",
            )
            .await;
            if cancel {
                driver.shutdown().await;
                driver.warm_select_catalog("probe");
            }
            assert_eq!(driver.catalog_tasks(), 0);
            assert_eq!(supervisor.live_count(), 0);
            assert_eq!(
                fs::read_dir(home.path().join("acp/catalog"))
                    .unwrap()
                    .count(),
                0
            );
            assert_eq!(process_exists(child.pid), Some(false));
            until(|| {
                process_exists(descendant) == Some(false)
                    || process_is_zombie(descendant) == Some(true)
            })
            .await;
            assert_eq!(driver.select_templates("probe"), Vec::new());
        }
    }
}

#[tokio::test]
async fn select_catalog_does_not_fall_back_to_native() {
    let agent = mock("mock")
        .env("MOCK_MODELS", "1")
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_SELECT_VALUE", "native-only")
        .endpoint_mapping(EndpointEnvMapping::Gemini);
    let (driver, _supervisor) = driver(vec![agent]);
    let route = fleet_core::EndpointId::new();
    let selects = |endpoint| driver.select_options_for_route(Some("mock"), endpoint);
    assert_eq!(selects(Some(route)).as_slice(), &[]);

    let (_native, _stream) = open_spec(&driver, spec("mock")).await.unwrap();
    assert_eq!(selects(None)[0].values[0].id, "native-only");
    assert_eq!(
        selects(Some(route)).as_slice(),
        &[],
        "a cold route has no offers"
    );

    let mut request = spec("mock");
    request.endpoint_id = Some(route);
    request.endpoint = Some(ResolvedEndpoint {
        api: EndpointApi::Gemini,
        ..endpoint("http://127.0.0.1:9/synthetic")
    });
    let catalog_token = tokio_util::sync::CancellationToken::new();
    request.endpoint_catalog = Some(catalog_token.clone());
    request
        .env
        .push(("MOCK_SELECT_VALUE".into(), Some("route-only".into())));
    let (_routed, _stream) = open_spec(&driver, request).await.unwrap();
    let catalog = selects(Some(route));
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog[0].id, "compaction_model");
    assert_eq!(catalog[0].values[0].id, "route-only");
    assert_eq!(catalog[0].default_value, None);
    assert_eq!(selects(None)[0].values[0].id, "native-only");
    catalog_token.cancel();
    assert_eq!(
        driver.observed_select_options(Some("mock"), Some(route)),
        None
    );
    assert_eq!(selects(Some(route)).as_slice(), &[]);
    let caps = driver.capabilities_for_route(Some("mock"), Some(route));
    assert!(caps.reasoning_effort);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_gemini_route_exposes_its_own_selects() {
    let agent = mock("mock")
        .env("MOCK_MODELS", "1")
        .endpoint_mapping(EndpointEnvMapping::Vars {
            base_url: Some("MOCK_BASE_URL".into()),
            bearer: Some("MOCK_TOKEN".into()),
            api_key: None,
        });
    let (driver, _supervisor) = driver(vec![agent]);
    assert_eq!(driver.observed_select_options(Some("mock"), None), None);
    let (_native, _events) = open_spec(&driver, spec("mock")).await.unwrap();
    assert_eq!(
        driver.observed_select_options(Some("mock"), None),
        Some(vec![]),
        "explicitly empty offers are known"
    );
    let route = fleet_core::EndpointId::new();
    let mut request = spec("mock");
    request.endpoint_id = Some(route);
    request.endpoint = Some(endpoint("http://127.0.0.1:9/synthetic"));
    let generation = tokio_util::sync::CancellationToken::new();
    request.endpoint_catalog = Some(generation.clone());
    let mut empty = request.clone();
    empty.session = SessionId::new();
    request
        .env
        .push(("MOCK_SELECT_VALUE".into(), Some("routed".into())));
    let (_session, _stream) = open_spec(&driver, request).await.unwrap();
    assert_eq!(driver.catalog_routes("mock"), Some(vec![route]));
    assert_eq!(
        driver.select_options_for_route(Some("mock"), Some(route))[0].values[0].id,
        "routed"
    );
    let (_empty, _events) = open_spec(&driver, empty).await.unwrap();
    assert_eq!(
        driver.observed_select_options(Some("mock"), Some(route)),
        Some(vec![])
    );
    assert_eq!(
        driver.catalog_routes("mock"),
        Some(vec![route]),
        "lost enumerated route"
    );
    generation.cancel();
    assert_eq!(driver.catalog_routes("mock"), None);
    assert_eq!(
        driver
            .select_options_for_route(Some("mock"), None)
            .as_slice(),
        &[]
    );
    driver.shutdown().await;
}

#[tokio::test]
async fn resume_and_fork_preserve_listed_defaults() {
    let agent = mock("mock")
        .env("MOCK_MODELS", "1")
        .env("MOCK_SELECT_VALUE", "learned")
        .env("MOCK_SELECT_CURRENT", "learned")
        .env("MOCK_RESUME", "1")
        .env("MOCK_FORK", "1")
        .env("MOCK_FORK_MODELS", "1");
    let (driver, _supervisor) = driver(vec![agent]);
    let (_fresh, _stream) = open(&driver, "mock").await;
    let defaults = || {
        driver
            .select_options_for_route(Some("mock"), None)
            .first()
            .and_then(|option| option.default_value.clone())
    };
    assert_eq!(defaults().as_deref(), Some("learned"));
    let mut fork = resuming("mock", "source");
    fork.resume_mode = ResumeMode::Fork { at: None };
    fork.env
        .push(("MOCK_SELECT_CURRENT".into(), Some("restored".into())));
    let (_forked, _stream) = open_spec(&driver, fork).await.unwrap();
    assert_eq!(
        defaults().as_deref(),
        Some("learned"),
        "fork must keep the learned default"
    );
    let (_resumed, _stream) = open_spec(&driver, resuming("mock", "source"))
        .await
        .unwrap();
    assert_eq!(
        defaults().as_deref(),
        Some("learned"),
        "omitted options must not change the cache"
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn endpoint_routing_is_part_of_the_process_key() {
    let mapping = EndpointEnvMapping::Vars {
        base_url: Some("MOCK_BASE_URL".into()),
        bearer: Some("MOCK_TOKEN".into()),
        api_key: None,
    };
    let (driver, supervisor) = driver(vec![mock("mock").endpoint_mapping(mapping)]);
    let mut spec_a = spec("mock");
    spec_a.endpoint = Some(endpoint("http://127.0.0.1:1/r/a"));
    let mut spec_a2 = spec("mock");
    spec_a2.endpoint = Some(endpoint("http://127.0.0.1:1/r/a"));
    let mut spec_b = spec("mock");
    spec_b.endpoint = Some(endpoint("http://127.0.0.1:1/r/b"));
    let _a = open_spec(&driver, spec_a).await.unwrap();
    let _a2 = open_spec(&driver, spec_a2).await.unwrap();
    assert_eq!(
        supervisor.spawned_total(),
        1,
        "same routing shares a process"
    );
    let _b = open_spec(&driver, spec_b).await.unwrap();
    assert_eq!(
        supervisor.spawned_total(),
        2,
        "different routing never shares"
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_cleanup_closes_only_the_known_child_on_an_acp_endpoint() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mapping = EndpointEnvMapping::Vars {
        base_url: Some("MOCK_BASE_URL".into()),
        bearer: Some("MOCK_TOKEN".into()),
        api_key: None,
    };
    let agent = log_agent("mock", &log)
        .env("MOCK_FORK", "1")
        .max_sessions_per_process(2)
        .endpoint_mapping(mapping);
    let (opening_driver, _supervisor) = driver(vec![agent.clone()]);
    let mut request = resuming("mock", "synthetic-source");
    let route = endpoint("http://127.0.0.1:1/r/synthetic");
    request.endpoint = Some(route.clone());
    let endpoint_id = fleet_core::EndpointId::new();
    request.endpoint_id = Some(endpoint_id);
    request.resume_mode = ResumeMode::Fork { at: None };
    let now = fleet_core::Timestamp::now();
    let source: fleet_core::model::Session = serde_json::from_value(serde_json::json!({
        "id": request.session,
        "root": request.session,
        "depth": 0,
        "cwd": request.cwd,
        "harness": request.harness,
        "permission_mode": request.permission_mode,
        "endpoint": endpoint_id,
        "title": "Synthetic source",
        "state": { "state": "parked" },
        "native": request.resume,
        "created_at": now,
        "last_active_at": now,
    }))
    .unwrap();
    let (opened, _stream) = open_spec(&opening_driver, request).await.unwrap();
    let child = opened.close(CloseMode::Park).await.unwrap();
    opening_driver.shutdown().await;

    let (restarted, supervisor) = driver(vec![agent]);
    let check: fleet_harness::spi::OpenCheck =
        Arc::new(|| Err(HarnessError::InvalidSetting("build check refused".into())));
    let inherit = EnvInherit::default();
    let launch = || fleet_harness::spi::ForkLaunch {
        endpoint: Some(&route),
        env: &[],
        env_inherit: &inherit,
        check_open: Some(Arc::clone(&check)),
    };
    let refused = restarted.discard_fork(&source, &child, launch()).await;
    assert!(
        matches!(refused, Err(HarnessError::InvalidSetting(reason)) if reason == "build check refused")
    );
    assert_eq!(supervisor.spawned_total(), 0);

    let mut warm = spec("mock");
    warm.endpoint = Some(route.clone());
    let (_other, _stream) = open_spec(&restarted, warm).await.unwrap();
    tokio::time::timeout(WAIT, restarted.discard_fork(&source, &child, launch()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(supervisor.spawned_total(), 1);
    assert_eq!(
        log_text(&log)
            .lines()
            .filter(|line| line.starts_with("close "))
            .collect::<Vec<_>>(),
        [format!("close {}", child.id.unwrap())]
    );
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routing_an_agent_without_an_endpoint_mapping_is_refused() {
    let (driver, supervisor) = driver(vec![mock("mock")]);
    let mut s = spec("mock");
    s.endpoint = Some(endpoint("http://127.0.0.1:1/r/a"));
    let (sink, _stream) = channel(16);
    assert!(matches!(
        driver.open(s, sink).await,
        Err(HarnessError::Unsupported(_))
    ));
    assert_eq!(supervisor.spawned_total(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_agent_and_missing_binary_are_launch_errors() {
    let (driver, _sup) = driver(vec![
        mock("mock"),
        AcpAgentConfig::new("missing", "/definitely/not/a/binary"),
    ]);
    let (sink, _s) = channel(16);
    assert!(matches!(
        driver.open(spec("nope"), sink).await,
        Err(HarnessError::Launch { .. })
    ));
    let (sink, _s) = channel(16);
    assert!(matches!(
        driver.open(spec("missing"), sink).await,
        Err(HarnessError::Launch { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn driver_shutdown_stops_open_sessions_and_processes() {
    let (driver, supervisor) = driver(vec![mock("mock")]);
    let (_a, mut a_stream) = open(&driver, "mock").await;
    let (b, mut b_stream) = open(&driver, "mock").await;
    b.start_turn(TurnId::new(), TurnInput::text("slow"))
        .await
        .unwrap();
    loop {
        if matches!(next_kind(&mut b_stream).await, EventKind::ItemDelta { .. }) {
            break;
        }
    }
    driver.shutdown().await;
    let (events, error) = wait_for_exit(&mut b_stream).await;
    assert_eq!(error, None, "a requested shutdown is not a failure");
    assert!(matches!(outcome(&events), TurnOutcome::Interrupted));
    let (_, error) = wait_for_exit(&mut a_stream).await;
    assert_eq!(error, None);
    assert_eq!(supervisor.live_count(), 0);
    assert!(matches!(
        driver.open(spec("mock"), channel(1).0).await,
        Err(HarnessError::Closed)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capabilities_reflect_config_and_what_the_agent_advertised() {
    let (driver, _sup) = driver(vec![mock("mock").max_sessions_per_process(7)]);
    let before = driver.capabilities(Some("mock"));
    assert!(before.interrupt && before.mcp_stdio && before.plan_updates);
    assert!(
        before.resume && !before.mcp_http,
        "only resume is tried before the agent has answered"
    );
    assert_eq!(before.sessions_per_process, 7);
    assert_eq!(driver.kind(), HarnessKind::Acp);

    let (_s, _stream) = open(&driver, "mock").await;
    let after = driver.capabilities(Some("mock"));
    assert!(after.resume && after.mcp_http, "learned from initialize");
    let advertised = driver.advertised_caps("mock").unwrap();
    assert!(advertised.load_session && advertised.close);
    assert_eq!(
        advertised.agent_name.as_deref(),
        Some("fleet-acp-mock-agent")
    );
    driver.shutdown().await;
}

/// What a process advertises changes what `list_harnesses` answers, so the
/// driver tells the daemon; an open that learns nothing new does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learning_new_capabilities_is_reported_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (driver, _sup) = driver(vec![routed_mock("mock")]);
    let reported = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reported);
    driver.on_list_changed(Arc::new(move || {
        counter.fetch_add(1, Ordering::SeqCst);
    }));
    let (_a, _stream_a) = open(&driver, "mock").await;
    assert_eq!(
        reported.load(Ordering::SeqCst),
        1,
        "learned at the first open"
    );
    let (_b, _stream_b) = open(&driver, "mock").await;
    assert_eq!(
        reported.load(Ordering::SeqCst),
        1,
        "the same agent again teaches nothing"
    );
    let (_routed, _stream) = open_spec(&driver, routed_spec("mock")).await.unwrap();
    assert_eq!(
        reported.load(Ordering::SeqCst),
        1,
        "a route change is not a catalog change"
    );
    driver.shutdown().await;
}

// ---------------------------------------------------------------------------
// Gate 2b regressions
// ---------------------------------------------------------------------------

fn log_agent(id: &str, log: &tempfile::NamedTempFile) -> AcpAgentConfig {
    mock(id).env("MOCK_LOG", log.path().display().to_string())
}

fn log_text(log: &tempfile::NamedTempFile) -> String {
    std::fs::read_to_string(log.path()).unwrap()
}

fn ri_test_home() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    #[cfg(windows)]
    {
        let home = dir.path().join("fleet-home");
        fleet_core::win_ipc_acl::ensure_private_dir(&home).unwrap();
        (dir, home)
    }
    #[cfg(not(windows))]
    {
        let home = dir.path().to_path_buf();
        (dir, home)
    }
}

#[tokio::test]
async fn ri_refuses_static_headers_on_a_direct_endpoint_before_launch() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (_home_guard, home) = ri_test_home();
    let workspace = tempfile::tempdir().unwrap();
    let agent = AcpAgentConfig::ri(MOCK, &home)
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_RI_ENDPOINT", "1")
        .env("MOCK_MODES", "1")
        .env("MOCK_START_MODE", "fullAccess")
        .env("MOCK_MODE_IDS", "fullAccess");
    let (driver, _) = driver(vec![agent]);
    let mut request = spec("ri");
    request.cwd = workspace.path().to_owned();
    request.permission_mode = PermissionMode::FullAccess;
    request.endpoint = Some(ResolvedEndpoint {
        api: EndpointApi::OpenAiChat,
        auth: ResolvedAuth::Bearer(Secret::new("synthetic-ri-bearer")),
        headers: BTreeMap::from([("X-Test".into(), "synthetic".into())]),
        ..endpoint("http://127.0.0.1:1/v1")
    });
    let result = open_spec(&driver, request).await;
    driver.shutdown().await;
    assert!(log_text(&log).is_empty(), "ri launched");
    assert!(matches!(
        result,
        Err(HarnessError::Unsupported(
            "ri requires a gateway route for OpenAI Chat endpoints with static headers."
        ))
    ));
}

#[tokio::test]
async fn ri_rejects_a_non_chat_endpoint_before_mapping() {
    let (_home_guard, home) = ri_test_home();
    let workspace = tempfile::tempdir().unwrap();
    let agent = AcpAgentConfig::ri(MOCK, &home);
    let (driver, supervisor) = driver(vec![agent]);
    let mut request = spec("ri");
    request.cwd = workspace.path().to_owned();
    request.permission_mode = PermissionMode::FullAccess;
    request.endpoint = Some(ResolvedEndpoint {
        api: EndpointApi::OpenAiResponses,
        auth: ResolvedAuth::Bearer(Secret::new("synthetic-ri-bearer")),
        ..endpoint("http://127.0.0.1:1/v1")
    });
    let result = open_spec(&driver, request).await;
    driver.shutdown().await;
    assert_eq!(supervisor.spawned_total(), 0);
    assert!(matches!(result, Err(HarnessError::Unsupported(_))));
}

#[cfg(unix)]
#[tokio::test]
async fn configured_executable_is_checked_on_open() {
    let home = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let binary = home.path().join("ri");
    let replacement = home.path().join("replacement");
    std::os::unix::fs::symlink(MOCK, &binary).unwrap();
    let agent = AcpAgentConfig::ri(&binary, home.path());
    std::os::unix::fs::symlink("/bin/sh", &replacement).unwrap();
    std::fs::rename(replacement, binary).unwrap();
    let (driver, supervisor) = driver(vec![agent]);
    let mut request = spec("ri");
    request.cwd = workspace.path().to_owned();
    request.permission_mode = PermissionMode::FullAccess;
    request.endpoint = Some(ResolvedEndpoint {
        api: EndpointApi::OpenAiChat,
        ..endpoint("http://127.0.0.1:1/v1")
    });
    assert!(open_spec(&driver, request).await.is_err());
    assert_eq!(supervisor.spawned_total(), 0);
}

#[tokio::test]
async fn routed_process_exit_reports_status() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("off,fleet_proc::stderr=debug,fleet_harness_acp::connection=debug")
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(subscriber);
    let mut old = routed_mock("old");
    old.min_version = Some((1, 5));
    let (driver, _) = driver(vec![old, routed_mock("mock")]);
    let init = open_spec(&driver, routed_spec("old")).await.err().unwrap();
    let init = init.to_string();
    assert!(init.contains("1.5") && !init.contains("0.0.1"));
    let (session, mut stream) = open_spec(&driver, routed_spec("mock")).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("crashroute"))
        .await
        .unwrap();
    let (events, error) = wait_for_exit(&mut stream).await;
    let error = error.expect("crash result");
    assert!(error.contains("exited with code 17"));
    assert!(!error.contains("route-token"));
    assert!(log_text(&log).contains("ACP agent initialized"));
    assert!(!log_text(&log).contains("route-token"));
    assert!(!log_text(&log).contains("0.0.1"));
    assert!(
        matches!(outcome(&events), TurnOutcome::Failed { message, .. }
        if message.contains("exited with code 17") && !message.contains("route-token"))
    );
}

#[tokio::test]
async fn routed_rpc_errors_report_the_failed_operation() {
    let mut gone = mock("gone");
    gone.command = "/bin/sh".into();
    gone.args = vec!["-c".into(), "read line".into()];
    let (driver, _) = driver(vec![
        gone,
        routed_mock("init").env("MOCK_INIT_ERROR", "1"),
        routed_mock("prompt"),
    ]);
    let gone = open_spec(&driver, spec("gone")).await.err().unwrap();
    assert!(gone.to_string().contains("ACP connection closed before"));
    let init = open_spec(&driver, routed_spec("init"))
        .await
        .err()
        .unwrap()
        .to_string();
    let (session, mut stream) = open_spec(&driver, routed_spec("prompt")).await.unwrap();
    let events = run_turn(&session, &mut stream, "failroute").await;
    assert!(init.contains("initialize") && !init.contains("route-token"));
    assert!(
        matches!(outcome(&events), TurnOutcome::Failed { message, .. }
        if message.contains("session/prompt") && !message.contains("route-token"))
    );
    driver.shutdown().await;
}

#[tokio::test]
async fn acp_routed_error_text_is_fixed_for_mode_changes() {
    const MARKER: &str = "http://127.0.0.1:1/v1/mode-marker";
    let fixed = "protocol error: session/set_mode failed (code -32603)";
    let trace = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("fleet=trace")
        .with_writer(trace.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(subscriber);
    let agent = routed_mock("mode").env("MOCK_MODES", "1");
    let (driver, _) = driver(vec![agent.env("MOCK_SET_MODE_ERROR", MARKER)]);
    let mut request = routed_spec("mode");
    request.permission_mode = PermissionMode::FullAccess;
    let (_session, mut stream) = open_spec(&driver, request).await.unwrap();
    let notice = first_notice(&mut stream).await;
    assert_eq!(notice.code, "permission_mode_unmapped");
    assert!(notice.message == fixed, "unexpected mode notice text");
    let mut request = routed_spec("mode");
    request.permission_mode = PermissionMode::Plan;
    let reply = open_spec(&driver, request).await.unwrap_err().to_string();
    driver.shutdown().await;
    assert!(log_text(&trace).contains("ACP agent initialized"));
    assert!(!log_text(&trace).contains(MARKER));
    assert!(reply == fixed, "unexpected mode RPC reply");
}

#[tokio::test]
async fn agent_text_stays_out_of_routed_notices_and_of_mode_errors() {
    let agent = routed_mock("mock").env("MOCK_MODES", "1");
    let (driver, _) = driver(vec![agent.env("MOCK_MODE_IDS", "default,agent-text")]);
    let mut seen = Vec::new();
    for request in [routed_spec("mock"), spec("mock")] {
        let (session, mut stream) = open_spec(&driver, request).await.unwrap();
        for event in run_turn(&session, &mut stream, "notices").await {
            if let EventKind::Notice { notice } = event {
                seen.push(notice.message);
            }
        }
        let refused = session.set_permission_mode(PermissionMode::Plan).await;
        seen.push(refused.unwrap_err().to_string());
    }
    let error = "The agent reported an error. Fleet does not show its text for this session.";
    let info = "The agent sent a notice. Fleet does not show its text for this session.";
    let mode = "protocol error: ACP agent has no mode for the permission mode Plan. Choose another permission mode.";
    let plain = "agent-text: more";
    assert_eq!(seen, [error, info, mode, plain, plain, mode]);
}

#[tokio::test]
async fn model_messages_hold_no_endpoint_secret() {
    let mut seen = String::new();
    for (guarded, model, switch) in [
        (true, "gone-route-token", "MOCK_NONE"),
        (true, "fast-route-token", "MOCK_SET_CONFIG_FAILS"),
        (false, "gone-route-token", "MOCK_NONE"),
        (false, "fast-route-token", "MOCK_SET_CONFIG_FAILS"),
        (false, "fast-route-token", "MOCK_MODEL_STUCK"),
    ] {
        let agent = routed_mock("mock").env("MOCK_MODELS", "1").env(switch, "1");
        let mut agent = agent.env("MOCK_SELECT_VALUE", "fast-route-token");
        agent.require_model = guarded;
        let (driver, _) = driver(vec![agent]);
        let mut request = routed_spec("mock");
        request.model = Some(model.into());
        let (session, mut stream) = open_spec(&driver, request).await.unwrap();
        let turn = session.start_turn(TurnId::new(), TurnInput::text("ok"));
        let turn = turn.await;
        let chosen = session.choose_settings(Some(model.into()), None).await;
        let replies = format!("{turn:?} {:?}", chosen.err());
        seen += &replies;
        let _ = session.close(CloseMode::Stop).await;
        let start = seen.len();
        // `Exited` or `UnconfirmedExit`.
        while !seen[start..].contains("Exit") {
            let event = format!("{:?}", recv(&mut stream).await);
            seen += &event;
        }
        driver.shutdown().await;
    }
    for text in [
        "asks for model `gone-[redacted]`, and the agent offers no model `gone-[redacted]`",
        "asks for model `fast-[redacted]`, and setting the model to `fast-[redacted]` failed",
        "reason: Some(\"the agent offers no model `gone-[redacted]`",
        "the agent did not take model `gone-[redacted]`",
        "offers no model matching `gone-[redacted]`; the agent keeps its own",
        "offers no model matching `gone-[redacted]`\")",
        "message: \"setting the model to `fast-[redacted]` failed: protocol error: session/set_config_option failed (code -32603); the agent keeps its own\"",
        "message: \"the agent did not switch the model to `fast-[redacted]`; the agent keeps its own\"",
    ] {
        assert!(seen.contains(text), "{text}: {seen}");
    }
    assert!(!seen.contains("route-token"), "{seen}");
}

#[tokio::test]
async fn menus_hold_no_endpoint_secret_and_a_choice_sends_the_agents_id() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("off,fleet_harness_acp=warn")
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(subscriber);
    let agent = routed_mock("mock")
        .env("MOCK_COMMANDS", "1")
        .env("MOCK_MODELS", "1")
        .env("MOCK_SELECT_VALUE", "tiny-route-token")
        .env("MOCK_MENU_TEXT", "route-token");
    let (driver, _) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, routed_spec("mock")).await.unwrap();

    let report = next_report(&mut stream).await;
    let commands: Vec<_> = report
        .commands
        .iter()
        .map(|c| (c.name.as_str(), &*c.description, &*c.argument_hint))
        .collect();
    let review = ("review", "Review [redacted] now", "<[redacted]>");
    assert_eq!(commands, [review]);
    let log = log_text(&log);
    assert!(log.contains("commands left out"), "{log}");
    assert!(!log.contains("route-token"), "{log}");

    let models = driver.models(Some("mock")).await;
    let models: Vec<_> = models.iter().map(|m| (m.id.as_str(), &*m.name)).collect();
    let expected = [
        ("fast", "Fast"),
        ("smart", "Smart"),
        ("a-route-token", "Model [redacted]"),
        ("b-route-token", "Model [redacted]"),
    ];
    assert_eq!(models, expected);
    let selects = driver.observed_select_options(Some("mock"), None).unwrap();
    assert_eq!(selects.len(), 1);
    assert_eq!(selects[0].name, "Compaction model[redacted]");
    let value = &selects[0].values[0];
    let value = (value.id.as_str(), value.name.as_str());
    assert_eq!(value, ("tiny-route-token", "Compact[redacted]"));

    session.set_model("b-route-token".into()).await.unwrap();
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "b-route-token");
    driver.shutdown().await;
}

#[tokio::test]
async fn an_unchecked_restore_does_not_name_the_session() {
    let agent = routed_mock("mock").env("MOCK_RESUME", "1");
    let (driver, _) = driver(vec![agent.env("MOCK_ENDLESS_LIST", "1")]);
    let mut request = resuming("mock", "old-route-token");
    request.resume.as_mut().unwrap().extra = serde_json::json!({ "prompted": true });
    request.endpoint = routed_spec("mock").endpoint;
    let (_session, mut stream) = open_spec(&driver, request).await.unwrap();
    let text = first_notice(&mut stream).await.message;
    assert!(text.starts_with("the session was not found in"), "{text}");
}

fn routed_mock(id: &str) -> AcpAgentConfig {
    mock(id).endpoint_mapping(EndpointEnvMapping::Vars {
        base_url: None,
        bearer: Some("MOCK_ROUTE_VALUE".into()),
        api_key: None,
    })
}

fn routed_spec(id: &str) -> SessionSpec {
    let mut request = spec(id);
    request.endpoint = Some(endpoint("http://127.0.0.1:1/v1"));
    request
}

#[tokio::test]
async fn ri_uses_typed_endpoint_env_without_setting_mode() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (_home_guard, home) = ri_test_home();
    let workspace = tempfile::tempdir().unwrap();
    let cwd = workspace.path().join("a workspace");
    std::fs::create_dir(&cwd).unwrap();
    let agent = AcpAgentConfig::ri(MOCK, &home)
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_RI_ENDPOINT", "1")
        .env("MOCK_MODES", "1")
        .env("MOCK_START_MODE", "fullAccess")
        .env("MOCK_MODE_IDS", "fullAccess");
    let (driver, _) = driver(vec![agent]);
    assert_eq!(
        driver.capabilities(Some("ri")).permission_modes,
        [PermissionMode::FullAccess]
    );
    assert!(driver.capabilities(Some("ri")).resume);
    let mut request = spec("ri");
    request.cwd = cwd.clone();
    request.permission_mode = PermissionMode::FullAccess;
    request.endpoint = Some(ResolvedEndpoint {
        api: EndpointApi::OpenAiChat,
        auth: ResolvedAuth::Bearer(Secret::new("synthetic-ri-bearer")),
        ..endpoint("http://127.0.0.1:1/v1")
    });
    let _routed = open_spec(&driver, request).await.unwrap();
    let mut native = spec("ri");
    native.cwd = cwd;
    native.permission_mode = PermissionMode::FullAccess;
    let _native = open_spec(&driver, native).await.unwrap();
    driver.shutdown().await;
    let trace = log_text(&log);
    assert!(trace.lines().any(|line| line == "ri typed endpoint"));
    assert!(trace.lines().any(|line| line == "ri no endpoint"));
    assert_eq!(
        trace
            .lines()
            .filter(|line| *line == "ri launch paths")
            .count(),
        2
    );
    assert!(!trace.contains("set_mode"));
    let mut states = std::fs::read_dir(home.join("acp").join("ri")).unwrap();
    let state = states.next().unwrap().unwrap();
    assert!(states.next().is_none());
    #[cfg(windows)]
    {
        let dir = fleet_core::win_fs::open_dir_walk_no_follow(&state.path()).unwrap();
        fleet_core::win_ipc_acl::verify_private_handle(&dir, true).unwrap();
    }
    #[cfg(not(any(unix, windows)))]
    let _ = state;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            state.metadata().unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
}

async fn wait_for_log(log: &tempfile::NamedTempFile, needle: &str) {
    tokio::time::timeout(WAIT, async {
        while !log_text(log).contains(needle) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("`{needle}` never reached the agent: {}", log_text(log)));
}

fn resuming(agent: &str, id: &str) -> SessionSpec {
    let mut s = spec(agent);
    s.resume = Some(NativeRef {
        id: Some(id.to_owned()),
        extra: serde_json::Value::Null,
    });
    s
}

/// Raw harness events up to and including the next `TurnEnded`.
async fn raw_until_turn_end(stream: &mut EventStream) -> Vec<HarnessEvent> {
    let mut events = Vec::new();
    loop {
        let event = recv(stream).await;
        let done = matches!(&event, HarnessEvent::Event(EventKind::TurnEnded { .. }));
        events.push(event);
        if done {
            return events;
        }
    }
}

fn notice_codes(events: &[HarnessEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            HarnessEvent::Event(EventKind::Notice { notice }) => Some(notice.code.to_string()),
            _ => None,
        })
        .collect()
}

/// Finding 1: the agent replays history *before* answering `session/load`.
/// The actor must already be draining, or the connection's single dispatch
/// loop blocks on a full inbox and the load response can never be read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_with_a_long_replay_neither_deadlocks_nor_blocks_other_sessions() {
    let agent = mock("mock").env("MOCK_LOAD_REPLAY", "1500");
    // A long stall timeout: passing must not depend on the stall rule.
    let (driver, supervisor) =
        driver_with(vec![agent], |c| c.stall_timeout(Duration::from_secs(60)));
    let (other, mut other_stream) = open(&driver, "mock").await;

    let resume = {
        let driver = Arc::clone(&driver);
        tokio::spawn(async move {
            // Hang guards: a loaded host can run a mock turn past 5 s.
            tokio::time::timeout(
                Duration::from_secs(30),
                driver.open(resuming("mock", "history-session"), channel(1024).0),
            )
            .await
        })
    };
    // The second session on the same process keeps completing turns while
    // the replay is in flight.
    for _ in 0..3 {
        let turn = tokio::time::timeout(
            Duration::from_secs(30),
            run_turn(&other, &mut other_stream, "pong"),
        )
        .await
        .expect("a healthy session was blocked by another session's replay");
        assert_eq!(*outcome(&turn), TurnOutcome::Completed);
    }
    let resumed = resume
        .await
        .unwrap()
        .expect("session/load deadlocked behind its own replay")
        .expect("resume failed");
    assert_eq!(supervisor.spawned_total(), 1, "same process");
    assert_eq!(resumed.native_ref().id.as_deref(), Some("history-session"));
    driver.shutdown().await;
}

/// The replay is suppressed (the daemon holds that history), and the resumed
/// session works normally afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replayed_history_is_suppressed_and_the_resumed_session_runs() {
    let agent = mock("mock").env("MOCK_LOAD_REPLAY", "1200");
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, resuming("mock", "old")).await.unwrap();
    let events = run_turn(&session, &mut stream, "pong").await;
    assert_eq!(assistant_texts(&events), ["", "pong"]);
    driver.shutdown().await;
}

/// General rule: a session whose consumer stops reading loses its route after
/// the stall timeout, fails with a clear error, the agent is told to cancel
/// and close it, and other sessions on the process are unaffected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stuck_consumer_is_dropped_and_cannot_block_other_sessions() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver_with(vec![log_agent("mock", &log)], |c| {
        c.stall_timeout(Duration::from_millis(300))
    });
    // A's consumer never reads: the sink holds a few events, the actor then
    // blocks emitting, the inbox fills, the route stalls.
    let (stuck_sink, mut stuck_stream) = channel(8);
    let stuck = driver.open(spec("mock"), stuck_sink).await.unwrap();
    let stuck_id = stuck.native_ref().id.unwrap();
    let (healthy, mut healthy_stream) = open(&driver, "mock").await;

    stuck
        .start_turn(TurnId::new(), TurnInput::text("flood"))
        .await
        .unwrap();
    let started = std::time::Instant::now();
    // Hang guards: the stall timeout is 300 ms, a loaded host is slower.
    let events = tokio::time::timeout(
        Duration::from_secs(30),
        run_turn(&healthy, &mut healthy_stream, "pong"),
    )
    .await
    .expect("the stuck session blocked the healthy one");
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );

    // The agent was told to stop and let go of the stuck session.
    wait_for_log(&log, &format!("cancel {stuck_id}")).await;
    wait_for_log(&log, &format!("close {stuck_id}")).await;

    // The consumer reads again, but far too late for the 300 ms of the teardown:
    // the session still ends with a clear failure.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (events, error) = wait_for_exit(&mut stuck_stream).await;
    let error = error.expect("a dropped session exits with an error");
    assert!(error.contains("stalled"), "{error}");
    let ended: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            EventKind::TurnEnded { outcome, .. } => Some(outcome.clone()),
            _ => None,
        })
        .collect();
    // The turn end may have had no room in time: the daemon then ends the turn.
    // `nothing_comes_after_an_end_in_time` proves the one turn end of a reader in time.
    assert!(ended.len() <= 1, "{events:?}");
    let failed = |end: &TurnOutcome| matches!(end, TurnOutcome::Failed { .. });
    assert!(ended.iter().all(failed), "{ended:?}");
    // Healthy session still fine.
    let events = run_turn(&healthy, &mut healthy_stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

/// Handle methods enqueue and return even when the session's consumer is
/// backed up (the actor is blocked on the sink).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handle_methods_return_while_the_consumer_is_backed_up() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log)]);
    let (sink, mut stream) = channel(1);
    let mut s = spec("mock");
    s.system_prompt_append = Some("x".into()); // one more init event than fits
    let session = driver.open(s, sink).await.unwrap();
    let id = session.native_ref().id.unwrap();
    // A hang guard: a call that waits for the consumer never returns, so this
    // only has to outlast a loaded host.
    let guard = Duration::from_secs(30);
    tokio::time::timeout(
        guard,
        session.start_turn(TurnId::new(), TurnInput::text("pong")),
    )
    .await
    .expect("start_turn waited for the consumer")
    .unwrap();
    tokio::time::timeout(guard, session.interrupt())
        .await
        .expect("interrupt waited for the consumer")
        .unwrap();
    tokio::time::timeout(guard, session.close(CloseMode::Stop))
        .await
        .expect("close waited for the session to finish")
        .unwrap();
    // The close completes once the consumer reads; Exited is last, once.
    let mut exited = 0;
    loop {
        match recv(&mut stream).await {
            HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. } => {
                exited += 1;
                break;
            }
            HarnessEvent::Event(_)
            | HarnessEvent::ToolApprovalDisplay(_)
            | HarnessEvent::ToolWithApprovalDisplay { .. }
            | HarnessEvent::NativeRef(_)
            | HarnessEvent::Capabilities(_)
            | HarnessEvent::PermissionMode(_)
            | HarnessEvent::Commands(_)
            | HarnessEvent::BackgroundWork { .. }
            | HarnessEvent::LocalTurnEnd { .. }
            | HarnessEvent::AutomaticWithdrawn { .. }
            | HarnessEvent::ModelFault { .. }
            | HarnessEvent::RetryHint { .. }
            | HarnessEvent::CapacityHint { .. }
            | HarnessEvent::HistoryTurnClosed(_)
            | HarnessEvent::InputSettled { .. }
            | HarnessEvent::InputDeliveryUnknown { .. } => {}
            other @ HarnessEvent::SteerEcho { .. } => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(exited, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.recv())
            .await
            .map_or(true, |e| e.is_none()),
        "nothing follows Exited"
    );
    wait_for_log(&log, &format!("close {id}")).await;
    driver.shutdown().await;
}

/// Finding 12: `open()`'s own events come through the actor, so they are
/// ordered before everything else and `Exited` is last and unique.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_events_come_first_and_exited_is_last_and_unique() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let mut s = with_tools(spec("mock"));
    s.system_prompt_append = Some("x".into());
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    assert!(matches!(
        recv(&mut stream).await,
        HarnessEvent::NativeRef(_)
    ));
    assert!(matches!(
        recv(&mut stream).await,
        HarnessEvent::Capabilities(_)
    ));
    session.close(CloseMode::Stop).await.unwrap();
    let mut rest = Vec::new();
    loop {
        let event = recv(&mut stream).await;
        let exited = matches!(event, HarnessEvent::Exited { .. });
        rest.push(event);
        if exited {
            break;
        }
    }
    assert_eq!(
        rest.iter()
            .filter(|e| matches!(e, HarnessEvent::Exited { .. }))
            .count(),
        1
    );
    assert!(notice_codes(&rest).contains(&"system_prompt_unsupported".to_owned()));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.recv())
            .await
            .map_or(true, |e| e.is_none())
    );
    driver.shutdown().await;
}

/// Nit: `ApprovalResolved` never follows `TurnEnded`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approval_resolution_always_precedes_the_turn_end() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    for round in 0..25 {
        session
            .start_turn(TurnId::new(), TurnInput::text("ask"))
            .await
            .unwrap();
        let request = approval(&mut stream).await;
        let option = &request.options[0];
        session
            .respond(
                request.id,
                Decision::Selected {
                    option: option.id.clone(),
                    effect: option.effect,
                    message: None,
                },
            )
            .await
            .unwrap();
        let events = until_turn_end(&mut stream).await;
        let resolved = events
            .iter()
            .position(|e| matches!(e, EventKind::ApprovalResolved { .. }))
            .unwrap_or_else(|| panic!("round {round}: no resolution before the end: {events:?}"));
        assert!(resolved < events.len() - 1, "round {round}");
        assert!(
            tokio::time::timeout(Duration::from_millis(20), stream.recv())
                .await
                .is_err(),
            "round {round}: an event followed TurnEnded"
        );
    }
    driver.shutdown().await;
}

/// Finding 7: the chosen mode is always reconciled, `Ask` included.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ask_is_enforced_when_the_agent_starts_permissive() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = log_agent("mock", &log)
        .env("MOCK_MODES", "1")
        .env("MOCK_START_MODE", "bypassPermissions");
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open(&driver, "mock").await; // Ask
    assert!(
        log_text(&log).contains("set_mode default"),
        "{}",
        log_text(&log)
    );
    let events = run_turn(&session, &mut stream, "mode").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "default");
    driver.shutdown().await;
}

/// Finding 7: on resume the mode is reconciled too (via `session/load` and
/// via `session/resume`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_mode_is_reconciled_on_resume() {
    for resume_api in [false, true] {
        let log = tempfile::NamedTempFile::new().unwrap();
        let mut agent = log_agent("mock", &log)
            .env("MOCK_MODES", "1")
            .env("MOCK_START_MODE", "bypassPermissions");
        if resume_api {
            agent = agent.env("MOCK_RESUME", "1");
        }
        let (driver, _sup) = driver(vec![agent]);
        let mut s = resuming("mock", "old-session");
        s.permission_mode = PermissionMode::Plan;
        let (session, mut stream) = open_spec(&driver, s).await.unwrap();
        let text = log_text(&log);
        assert!(
            text.contains(if resume_api {
                "resume old-session"
            } else {
                "load old-session"
            }),
            "{text}"
        );
        assert!(
            text.contains("set_mode plan"),
            "resume_api={resume_api}: {text}"
        );
        let events = run_turn(&session, &mut stream, "mode").await;
        assert_eq!(assistant_texts(&events).pop().unwrap(), "plan");
        driver.shutdown().await;
    }
}

/// Finding 7: a restricting mode that cannot be enforced fails `open()`, and
/// the half-created session does not linger on the agent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unenforceable_restricting_mode_fails_open() {
    // No session modes at all.
    let (driver, _sup) = driver(vec![mock("mock")]);
    for mode in [PermissionMode::Plan, PermissionMode::AcceptEdits] {
        let mut s = spec("mock");
        s.permission_mode = mode;
        let error = open_spec(&driver, s).await.expect_err("must fail");
        assert!(matches!(error, HarnessError::Unsupported(_)), "{error:?}");
    }
    // Ask without modes is what the agent does anyway; FullAccess only warns.
    let (_ask, _s) = open(&driver, "mock").await;
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (_full, mut stream) = open_spec(&driver, s).await.unwrap();
    let notice = loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await {
            break notice;
        }
    };
    assert_eq!(notice.code, "permission_mode_unsupported");
    driver.shutdown().await;

    // Modes exist, none matches Plan: refused, and the new session is closed.
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = new_driver(vec![
        log_agent("mock", &log)
            .env("MOCK_MODES", "1")
            .env("MOCK_MODE_IDS", "code,architect"),
    ]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::Plan;
    let error = open_spec(&driver, s).await.expect_err("must fail");
    assert!(matches!(error, HarnessError::Protocol(_)), "{error:?}");
    wait_for_log(&log, "close mock-").await;
    // Ask with unrecognised mode names is accepted (with a warning).
    let (_ask, mut stream) = open(&driver, "mock").await;
    let notice = loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await {
            break notice;
        }
    };
    assert_eq!(notice.code, "permission_mode_unmapped");
    driver.shutdown().await;

    // The set_mode call itself failing.
    let (driver, _sup) = new_driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_SET_MODE_FAILS", "1"),
    ]);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::Plan;
    assert!(open_spec(&driver, s).await.is_err());
    // A failed resume never closes the user's conversation.
    driver.shutdown().await;
}

/// Ask on an agent already sitting in a recognisably more permissive mode that
/// cannot be left is refused rather than silently accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ask_is_refused_when_the_agent_is_stuck_in_a_permissive_mode() {
    let (driver, _sup) = driver(vec![
        mock("mock")
            .env("MOCK_MODES", "1")
            .env("MOCK_MODE_IDS", "acceptEdits,architect")
            .env("MOCK_START_MODE", "acceptEdits"),
    ]);
    let error = open_spec(&driver, spec("mock")).await.expect_err("fails");
    let text = error.to_string();
    assert!(text.contains("already in a more permissive mode"), "{text}");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_enqueue_checks_withdrawal_alone() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = log_agent("mock", &log)
        .env("MOCK_MODES", "1")
        .env("MOCK_MODELS", "1");
    agent.require_model = true;
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = resuming_fast("mock");
    spec.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, spec).await.unwrap();
    while !matches!(recv(&mut stream).await, HarnessEvent::Capabilities(_)) {}
    let admitted = session.held_settings().unwrap();
    assert_eq!(admitted.withdrawal, None);
    let edit = session.begin_mode_edit(PermissionMode::Plan).unwrap();
    session.end_mode_edit(edit);
    let live = session.held_settings().unwrap();
    assert_eq!(
        live,
        fleet_core::handoff::HeldSettings {
            withdrawal: Some(false),
            ..admitted.clone()
        }
    );
    let mut input = TurnInput::text("withdrawal");
    input.meta.set_held_settings(admitted);
    assert!(matches!(
        session.start_turn(TurnId::new(), input.clone()).await,
        Err(HarnessError::AuthorityChanged)
    ));
    assert!(!log_text(&log).contains("prompt "));
    input.meta.set_held_settings(live);
    session.start_turn(TurnId::new(), input).await.unwrap();
    until_turn_end(&mut stream).await;
    wait_for_log(&log, "withdrawal").await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applied_mode_change_keeps_edit_ids_consecutive() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODES", "1")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let before = session.begin_mode_edit(PermissionMode::Plan).unwrap();
    session
        .set_permission_mode_for(PermissionMode::Plan, Some(before))
        .await
        .unwrap();
    while recv(&mut stream).await != HarnessEvent::PermissionMode(PermissionMode::Plan) {}
    let after = session.begin_mode_edit(PermissionMode::Plan).unwrap();
    assert_eq!(after.0, before.0 + 1);
    session.end_mode_edit(after);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reported_mode_needs_no_second_native_request() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = log_agent("mock", &log)
        .env("MOCK_MODES", "1")
        .env("MOCK_START_MODE", "plan")
        .env("MOCK_SWITCH_TO", "acceptEdits");
    let (reported, report) = tokio::sync::oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let barrier = std::sync::Mutex::new(Some((reported, paused)));
    agent.mode_report_gate = Some(Arc::new(move || {
        if let Some((reported, paused)) = barrier.lock().unwrap().take() {
            reported.send(()).unwrap();
            let _ = tokio::task::block_in_place(|| paused.recv_timeout(WAIT));
        }
    }));
    let (planned, plan) = tokio::sync::oneshot::channel();
    let planned = std::sync::Mutex::new(Some(planned));
    agent.mode_edit_planned_gate = Some(Arc::new(move || {
        if let Some(planned) = planned.lock().unwrap().take() {
            planned.send(()).unwrap();
        }
    }));
    let (driver, _sup) = driver(vec![agent]);
    let mut spec = spec("mock");
    spec.permission_mode = PermissionMode::Plan;
    let (session, mut stream) = open_spec(&driver, spec).await.unwrap();
    let requests = || {
        log_text(&log)
            .lines()
            .filter(|line| line.starts_with("set_mode "))
            .count()
    };
    let before = requests();
    session
        .start_turn(TurnId::new(), TurnInput::text("modeswitch"))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, report).await.unwrap().unwrap();
    let edit = session.set_permission_mode(PermissionMode::AcceptEdits);
    let release = async {
        tokio::time::timeout(WAIT, plan).await.unwrap().unwrap();
        resume.send(()).unwrap();
    };
    tokio::join!(edit, release).0.unwrap();
    until_turn_end(&mut stream).await;
    assert_eq!(
        requests() - before,
        0,
        "native mode requests after the report"
    );
    driver.shutdown().await;
}

/// SPI: no escalation to `FullAccess` unless created with it; mode changes
/// are reported through `HarnessEvent::PermissionMode`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn escalation_to_full_access_is_refused_and_mode_changes_are_reported() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log).env("MOCK_MODES", "1")]);
    let (session, mut stream) = open(&driver, "mock").await; // created Ask
    let error = session
        .set_permission_mode(PermissionMode::FullAccess)
        .await
        .expect_err("escalation must be refused");
    assert!(matches!(error, HarnessError::Unsupported(_)), "{error:?}");
    assert!(!log_text(&log).contains("bypassPermissions"));

    // Our own change is confirmed once the agent accepted it.
    session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let events = raw_until_turn_end_after(&session, &mut stream, "mode", |events| {
        events.contains(&HarnessEvent::PermissionMode(PermissionMode::Plan))
    })
    .await;
    assert!(events.contains(&HarnessEvent::PermissionMode(PermissionMode::Plan)));

    // The agent switching itself is reported, with a warning for the
    // escalation.
    let events = raw_until_turn_end_after(&session, &mut stream, "modeswitch", |events| {
        events.contains(&HarnessEvent::PermissionMode(PermissionMode::FullAccess))
            && notice_codes(events).contains(&"permission_escalated".to_owned())
    })
    .await;
    assert!(events.contains(&HarnessEvent::PermissionMode(PermissionMode::FullAccess)));
    assert!(notice_codes(&events).contains(&"permission_escalated".to_owned()));
    driver.shutdown().await;

    // A session created FullAccess runs it and may move down; moving back
    // up is a restart onto a full_access process, since this one has now
    // served plan.
    let (driver, _sup) = driver_with(vec![mock("mock").env("MOCK_MODES", "1")], |c| c);
    let mut s = spec("mock");
    s.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "mode").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "bypassPermissions");
    session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let error = session
        .set_permission_mode(PermissionMode::FullAccess)
        .await
        .expect_err("a raise reopens");
    assert!(matches!(error, HarnessError::Unsupported(_)), "{error:?}");
    let events = run_turn(&session, &mut stream, "mode").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "plan");
    driver.shutdown().await;
}

async fn raw_until_turn_end_after(
    session: &Session,
    stream: &mut EventStream,
    prompt: &str,
    confirmed: impl Fn(&[HarnessEvent]) -> bool,
) -> Vec<HarnessEvent> {
    session
        .start_turn(TurnId::new(), TurnInput::text(prompt))
        .await
        .unwrap();
    let mut events = raw_until_turn_end(stream).await;
    // A mode confirmation can trail the turn's last event: read on until the
    // caller's confirmation has arrived (a hang guard, not a settle window).
    while !confirmed(&events) {
        let event = tokio::time::timeout(Duration::from_secs(30), stream.recv())
            .await
            .expect("the mode confirmation never arrived")
            .expect("stream ended");
        events.push(event);
    }
    events
}

/// SPI: `set_model` switches through the model config option.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_model_uses_the_model_config_option() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODELS", "1")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "fast");
    session.set_model("smart".into()).await.unwrap();
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "smart");
    // Already current: no-op. Unknown: refused, nothing sent. It is a
    // protocol error, not `Unsupported`: the daemon answers `Unsupported`
    // with a park and `session/load`, which cannot make a typo a model.
    session.set_model("smart".into()).await.unwrap();
    assert!(matches!(
        session.set_model("nope".into()).await,
        Err(HarnessError::Protocol(_))
    ));
    driver.shutdown().await;

    // An agent without a model option has nothing to match either.
    let (driver, _sup) = new_driver(vec![mock("mock")]);
    let (session, _stream) = open(&driver, "mock").await;
    assert!(matches!(
        session.set_model("smart".into()).await,
        Err(HarnessError::Protocol(_))
    ));
    driver.shutdown().await;
}

/// The catalog's `is_default` is the agent's own default, which only a new
/// session shows (before any choice is applied); a loaded session reports the
/// selection it was restored with and must neither define nor erase it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_defaults_come_from_new_sessions_not_loaded_ones() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_MODELS", "1")]);
    let default_of = |models: &[fleet_core::capabilities::ModelInfo]| {
        models
            .iter()
            .find(|m| m.is_default)
            .map(|m| m.id.to_string())
    };

    // Only a loaded session so far: the models are known, the default is not.
    let (_loaded, _stream) = open_spec(&driver, resuming("mock", "old")).await.unwrap();
    let models = driver.models(Some("mock")).await;
    let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, ["fast", "smart"]);
    assert_eq!(default_of(&models), None);

    // A new session that already chose another model: the default it
    // reports is the agent's, from before the choice.
    let mut chose = spec("mock");
    chose.model = Some("smart".into());
    let (_fresh, _stream2) = open_spec(&driver, chose).await.unwrap();
    assert_eq!(
        default_of(&driver.models(Some("mock")).await).as_deref(),
        Some("fast")
    );

    // A later loaded session does not take it back.
    let (_again, _stream3) = open_spec(&driver, resuming("mock", "older")).await.unwrap();
    assert_eq!(
        default_of(&driver.models(Some("mock")).await).as_deref(),
        Some("fast")
    );
    driver.shutdown().await;
}

fn mcp_spec(name: &str, transport: McpTransport) -> McpServerSpec {
    McpServerSpec {
        name: name.into(),
        transport,
    }
}

/// SPI: `mcp_servers` reach `session/new`; stdio always, HTTP when the agent
/// supports it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extra_mcp_servers_are_passed_to_the_agent() {
    let servers = || {
        vec![
            mcp_spec(
                "files",
                McpTransport::Stdio {
                    command: "/usr/bin/files-mcp".into(),
                    args: vec!["--root".into(), "/w".into()],
                    env: vec![("TOKEN".into(), "t".into())],
                },
            ),
            mcp_spec(
                "web",
                McpTransport::Http {
                    url: "http://127.0.0.1:1/mcp".into(),
                    headers: vec![("X-Key".into(), "k".into())],
                },
            ),
        ]
    };
    let (driver, _sup) = driver(vec![mock("mock")]);
    let mut s = with_tools(spec("mock"));
    s.mcp_servers = servers();
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "mcp").await;
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    let names: Vec<&str> = reported
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["fleet", "files", "web"]);
    let files = &reported[1];
    assert_eq!(files["command"], "/usr/bin/files-mcp");
    assert_eq!(files["args"], serde_json::json!(["--root", "/w"]));
    assert_eq!(files["env"][0]["name"], "TOKEN");
    assert_eq!(reported[2]["headers"][0]["name"], "X-Key");
    driver.shutdown().await;

    // Without HTTP support: stdio stays, HTTP is dropped with a warning.
    let (driver, _sup) = new_driver(vec![mock("mock").env("MOCK_NO_HTTP_MCP", "1")]);
    let mut s = spec("mock");
    s.mcp_servers = servers();
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let notice = loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await {
            break notice;
        }
    };
    assert_eq!(notice.code, "mcp_server_unavailable");
    assert!(notice.message.contains("web") && !notice.message.contains("127.0.0.1"));
    let events = run_turn(&session, &mut stream, "mcp").await;
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    assert_eq!(reported.as_array().unwrap().len(), 1);
    assert_eq!(reported[0]["name"], "files");
    driver.shutdown().await;
}

/// SPI: plugin roots reach `session/new` and `session/load` as
/// `_meta.claudeCode.options.plugins` for an agent that forwards them
/// (`claude-agent-acp`); any other agent gets a `plugins_unsupported`
/// warning and no meta.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plugin_roots_become_claude_code_meta_or_a_warning() {
    let roots = || vec![PathBuf::from("/plugins/a"), PathBuf::from("/plugins/b")];
    let expected = serde_json::json!({"claudeCode": {"options": {"plugins": [
        {"type": "local", "path": "/plugins/a"},
        {"type": "local", "path": "/plugins/b"},
    ]}}});

    let (driver, _sup) = driver(vec![mock("claude-like").claude_code_plugins(true)]);
    assert!(driver.capabilities(Some("claude-like")).plugins);
    let mut s = spec("claude-like");
    s.plugin_roots = roots();
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "meta").await;
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    assert_eq!(reported, expected);

    // A resumed session carries them on `session/load` too.
    let mut s = resuming("claude-like", "earlier-session");
    s.plugin_roots = roots();
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "meta").await;
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    assert_eq!(reported, expected);
    driver.shutdown().await;

    let (driver, _sup) = new_driver(vec![mock("plain")]);
    assert!(!driver.capabilities(Some("plain")).plugins);
    let mut s = spec("plain");
    s.plugin_roots = roots();
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let notice = loop {
        if let EventKind::Notice { notice } = next_kind(&mut stream).await {
            break notice;
        }
    };
    assert_eq!(notice.code, "plugins_unsupported");
    assert_eq!(notice.severity, Severity::Warning);
    let events = run_turn(&session, &mut stream, "meta").await;
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    assert!(
        reported.is_null(),
        "no meta for an agent without a pass-through"
    );
    driver.shutdown().await;
}

/// ACP wire and plugin isolation: for an agent that reads `.agents/` in a
/// workspace folder (`agy`), the plugin roots become one read-only
/// selection folder under the configured base (inside `$FLEET_HOME`), passed
/// as `additionalDirectories` on `session/new`, `session/load` and
/// `session/resume`. Without the advertised capability the open is refused.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plugin_roots_become_an_additional_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("catalog/alpha");
    std::fs::create_dir_all(root.join(".claude-plugin")).unwrap();
    std::fs::create_dir_all(root.join("skills/one")).unwrap();
    std::fs::write(
        root.join(".claude-plugin/plugin.json"),
        r#"{"name":"alpha"}"#,
    )
    .unwrap();
    std::fs::write(root.join("skills/one/SKILL.md"), "---\nname: one\n---\n").unwrap();
    std::fs::create_dir_all(tmp.path().join("fleet-home")).unwrap();
    // The home is resolved once (macOS `/var` is a symlink).
    let base = std::fs::canonicalize(tmp.path().join("fleet-home"))
        .unwrap()
        .join("sel");
    let folders = PluginFolders {
        home: tmp.path().join("fleet-home"),
        under: PathBuf::from("sel"),
    };
    let agent = |log: &tempfile::NamedTempFile, resume: bool| {
        let mut agent = log_agent("agy-like", log)
            .env("MOCK_ADDITIONAL_DIRS", "1")
            .env("MOCK_RESUME", if resume { "1" } else { "0" });
        agent.agents_dir_plugins = Some(folders.clone());
        agent
    };
    let dirs_of = |log: &tempfile::NamedTempFile, method: &str| -> Vec<PathBuf> {
        let prefix = format!("dirs {method} ");
        let line = log_text(log)
            .lines()
            .find_map(|l| l.strip_prefix(&prefix).map(str::to_owned))
            .unwrap_or_else(|| panic!("no {method} dirs: {}", log_text(log)));
        serde_json::from_str(&line).unwrap()
    };

    // `session/new`, then `session/load` (no `session/resume` advertised).
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![agent(&log, false)]);
    assert!(driver.capabilities(Some("agy-like")).plugins);
    let mut s = spec("agy-like");
    s.plugin_roots = vec![root.clone()];
    let (_session, _stream) = open_spec(&driver, s).await.unwrap();
    let new = dirs_of(&log, "new");
    assert_eq!(new.len(), 1);
    assert_eq!(new[0].parent(), Some(base.as_path()));
    assert!(
        new[0]
            .join(".agents/plugins/alpha/skills/one/SKILL.md")
            .is_file()
    );
    let mut s = resuming("agy-like", "earlier-session");
    s.plugin_roots = vec![root.clone()];
    let (_session, _stream) = open_spec(&driver, s).await.unwrap();
    assert_eq!(dirs_of(&log, "load"), new, "same selection, same folder");
    driver.shutdown().await;

    // `session/resume` when the agent has it.
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = new_driver(vec![agent(&log, true)]);
    let mut s = resuming("agy-like", "earlier-session");
    s.plugin_roots = vec![root.clone()];
    let (_session, _stream) = open_spec(&driver, s).await.unwrap();
    assert_eq!(dirs_of(&log, "resume"), new);
    driver.shutdown().await;

    // No advertised `additionalDirectories` although a folder was published
    // (and the process chosen for it): the open is refused, nothing is sent.
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut plain = log_agent("agy-like", &log);
    plain.agents_dir_plugins = Some(folders);
    let (driver, _sup) = new_driver(vec![plain]);
    let mut s = spec("agy-like");
    s.plugin_roots = vec![root];
    let Err(refused) = open_spec(&driver, s).await else {
        panic!("the open is refused");
    };
    assert!(refused.to_string().contains("plugins_failed"), "{refused}");
    assert!(!log_text(&log).contains("dirs "));
    driver.shutdown().await;

    // The sealed folder must be writable again for the temp dir to go.
    unseal_tree(&new[0]);
}

/// Gate items 2 and 3: sessions of an agent that reads plugins from a
/// workspace folder share a process only with sessions that send the same
/// folder.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plugin_selections_get_their_own_process() {
    let tmp = tempfile::tempdir().unwrap();
    let root = |name: &str| {
        let root = tmp.path().join("catalog").join(name);
        std::fs::create_dir_all(root.join(".claude-plugin")).unwrap();
        std::fs::create_dir_all(root.join("skills/s")).unwrap();
        std::fs::write(
            root.join(".claude-plugin/plugin.json"),
            format!(r#"{{"name":"{name}"}}"#),
        )
        .unwrap();
        std::fs::write(root.join("skills/s/SKILL.md"), "---\nname: s\n---\n").unwrap();
        root
    };
    let (a, b) = (root("alpha"), root("beta"));
    std::fs::create_dir_all(tmp.path().join("fleet-home")).unwrap();
    let mut agent = mock("agy-like").env("MOCK_ADDITIONAL_DIRS", "1");
    agent.agents_dir_plugins = Some(PluginFolders {
        home: tmp.path().join("fleet-home"),
        under: PathBuf::from("sel"),
    });
    let (driver, _sup) = driver(vec![agent]);
    let pid_of = |roots: Vec<PathBuf>| {
        let mut s = spec("agy-like");
        s.plugin_roots = roots;
        let pid = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let seen = Arc::clone(&pid);
        s.on_process = Some(Arc::new(move |p| {
            seen.store(p, std::sync::atomic::Ordering::SeqCst);
        }));
        (s, pid)
    };
    let mut sessions = Vec::new();
    let mut pids = Vec::new();
    for roots in [vec![a.clone()], vec![b], vec![a.clone()]] {
        let (s, pid) = pid_of(roots);
        sessions.push(open_spec(&driver, s).await.unwrap());
        pids.push(pid.load(std::sync::atomic::Ordering::SeqCst));
    }
    assert_ne!(pids[0], pids[1], "another selection, another process");
    assert_eq!(pids[0], pids[2], "the same selection shares a process");

    // Gate re-check item 3: the key is the folder actually sent. A session
    // whose publish fails (here a group-writable `sel`) opens without
    // plugins: it never joins a process that sends them.
    let sel = tmp.path().join("fleet-home/sel");
    let mode = |bits| {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&sel, std::fs::Permissions::from_mode(bits)).unwrap();
    };
    mode(0o770);
    let (s, failed) = pid_of(vec![a]);
    sessions.push(open_spec(&driver, s).await.unwrap());
    mode(0o700);
    let (s, plain) = pid_of(Vec::new());
    sessions.push(open_spec(&driver, s).await.unwrap());
    let (failed, plain) = (
        failed.load(std::sync::atomic::Ordering::SeqCst),
        plain.load(std::sync::atomic::Ordering::SeqCst),
    );
    assert_ne!(failed, pids[0], "no plugins sent: not the plugin process");
    assert_eq!(failed, plain, "it shares with sessions without plugins");
    driver.shutdown().await;
    drop(sessions);
    for entry in std::fs::read_dir(tmp.path().join("fleet-home/sel")).unwrap() {
        unseal_tree(&entry.unwrap().path());
    }
}

/// Makes a sealed tree writable again (test cleanup).
#[cfg(unix)]
fn unseal_tree(dir: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755));
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if std::fs::symlink_metadata(&path).unwrap().is_dir() {
            unseal_tree(&path);
        }
    }
}

/// SPI: `ResumeMode::Fork` maps to ACP `session/fork` when the agent has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fork_uses_session_fork_or_is_unsupported() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log).env("MOCK_FORK", "1")]);
    let mut s = resuming("mock", "source-session");
    s.resume_mode = ResumeMode::Fork { at: None };
    let (forked, mut stream) = open_spec(&driver, s).await.unwrap();
    let id = forked.native_ref().id.unwrap();
    assert_ne!(id, "source-session");
    assert!(id.starts_with("fork-"), "{id}");
    assert!(
        log_text(&log).contains("fork source-session"),
        "{}",
        log_text(&log)
    );
    let events = run_turn(&forked, &mut stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert!(driver.capabilities(Some("mock")).fork);

    // The protocol has no fork point.
    let mut s = resuming("mock", "source-session");
    s.resume_mode = ResumeMode::Fork {
        at: Some("turn-3".into()),
    };
    assert!(matches!(
        open_spec(&driver, s).await.err(),
        Some(HarnessError::Unsupported(_))
    ));
    driver.shutdown().await;

    // An agent without fork.
    let (driver, _sup) = new_driver(vec![mock("mock")]);
    let mut s = resuming("mock", "source-session");
    s.resume_mode = ResumeMode::Fork { at: None };
    assert!(matches!(
        open_spec(&driver, s).await.err(),
        Some(HarnessError::Unsupported(_))
    ));
    assert!(!driver.capabilities(Some("mock")).fork);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fork_latest_boundary_tracks_only_the_quiet_acp_turn() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_FORK", "1")]);
    let (source, mut events) = open_spec(&driver, spec("mock")).await.unwrap();
    let first = run_turn(&source, &mut events, "pong").await;
    let first_turn = first
        .iter()
        .find_map(|event| match event {
            EventKind::TurnStarted { turn, .. } => Some(*turn),
            _ => None,
        })
        .unwrap();
    let point = source.history_fork_point(first_turn).unwrap();
    assert!(source.latest_fork_is_at(first_turn, &point));

    let mut fork = resuming("mock", source.native_ref().id.as_deref().unwrap());
    fork.resume_mode = ResumeMode::Fork { at: None };
    let (child, _events) = open_spec(&driver, fork).await.unwrap();
    assert_ne!(child.native_ref().id, source.native_ref().id);

    let later = run_turn(&source, &mut events, "pong").await;
    let later_turn = later
        .iter()
        .find_map(|event| match event {
            EventKind::TurnStarted { turn, .. } => Some(*turn),
            _ => None,
        })
        .unwrap();
    assert!(!source.latest_fork_is_at(first_turn, &point));
    let latest_point = source.history_fork_point(later_turn).unwrap();
    assert!(source.latest_fork_is_at(later_turn, &latest_point));

    source
        .start_turn(TurnId::new(), TurnInput::text("hold-without-reply"))
        .await
        .unwrap();
    assert!(!source.latest_fork_is_at(later_turn, &latest_point));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_same_key_continue_reserves_before_registration() {
    check_continue_reservation(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_cross_key_continue_reserves_before_registration() {
    check_continue_reservation(true).await;
}

async fn check_continue_reservation(other_key: bool) {
    let (driver, _) = driver(vec![mock("mock").max_sessions_per_process(1)]);
    let (acquired, placed) = tokio::sync::oneshot::channel();
    let (proceed, release) = tokio::sync::oneshot::channel();
    let hook = std::sync::Mutex::new(Some((acquired, release)));
    let mut first = resuming("mock", "synthetic-conversation");
    first.on_process = Some(Arc::new(move |_| {
        let (acquired, release) = hook.lock().unwrap().take().unwrap();
        acquired.send(()).unwrap();
        tokio::task::block_in_place(|| release.blocking_recv().unwrap());
    }));
    let opening = Arc::clone(&driver);
    let first = tokio::spawn(async move { open_spec(&opening, first).await });
    tokio::time::timeout(WAIT, placed).await.unwrap().unwrap();
    let mut second = resuming("mock", "synthetic-conversation");
    if other_key {
        second.permission_mode = PermissionMode::Plan;
    }
    let result = open_spec(&driver, second).await;
    proceed.send(()).unwrap();
    let first = first.await.unwrap();
    assert!(matches!(result, Err(HarnessError::Busy)));
    let (first, mut stream) = first.unwrap();
    first.close(CloseMode::Park).await.unwrap();
    wait_for_exit(&mut stream).await;
    assert!(
        open_spec(&driver, resuming("mock", "synthetic-conversation"))
            .await
            .is_ok()
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_isolated_same_key_sessions_scale_past_sixteen() {
    let (driver, supervisor) = driver(vec![AcpAgentConfig::new("mock", MOCK)]);
    let mut sessions = Vec::new();
    for _ in 0..19 {
        sessions.push(open_spec(&driver, spec("mock")).await.unwrap());
    }
    assert_eq!(supervisor.spawned_total(), 19);
    for (session, stream) in &mut sessions {
        assert_eq!(
            *outcome(&run_turn(session, stream, "pong").await),
            TurnOutcome::Completed
        );
    }
    for (session, stream) in &mut sessions {
        session.close(CloseMode::Stop).await.unwrap();
        assert_eq!(wait_for_exit(stream).await.1, None);
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while supervisor.live_count() > 16 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("excess idle processes must be reaped without waiting for idle TTL");
    assert_eq!(supervisor.live_count(), 16);
    driver.shutdown().await;
}

/// Nit: a second session may not take over a native id a live session owns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_id_owned_by_a_live_session_is_refused_busy() {
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (first, mut first_stream) = open_spec(&driver, resuming("mock", "shared-id"))
        .await
        .unwrap();
    assert!(matches!(
        open_spec(&driver, resuming("mock", "shared-id"))
            .await
            .err(),
        Some(HarnessError::Busy)
    ));
    // The owner is unharmed, and the id is free again once it is gone.
    let events = run_turn(&first, &mut first_stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    first.close(CloseMode::Park).await.unwrap();
    let _ = wait_for_exit(&mut first_stream).await;
    let (again, mut stream) = open_spec(&driver, resuming("mock", "shared-id"))
        .await
        .unwrap();
    let events = run_turn(&again, &mut stream, "pong").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

async fn env_report(driver: &AcpDriver, spec: SessionSpec, names: &str) -> String {
    let (session, mut stream) = open_spec(driver, spec).await.unwrap();
    let events = run_turn(&session, &mut stream, &format!("env:{names}")).await;
    assistant_texts(&events).pop().unwrap()
}

/// Finding 6: agent processes get an allowlisted environment, not the
/// daemon's. (Cargo sets `CARGO_PKG_*` for tests, a convenient stand-in for a
/// provider key.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_processes_do_not_inherit_the_daemons_environment() {
    let (driver, supervisor) = driver(vec![mock("mock")]);
    // Minimal: PATH (safe set) yes, CARGO_PKG_NAME no.
    #[cfg(not(windows))]
    {
        let report = env_report(&driver, spec("mock"), "CARGO_PKG_NAME,PATH").await;
        assert!(
            report.starts_with("CARGO_PKG_NAME=unset;PATH=/"),
            "{report}"
        );
    }
    #[cfg(windows)]
    {
        let report = env_report(&driver, spec("mock"), "CARGO_PKG_NAME,PATH,SYSTEMROOT").await;
        let rest = report
            .strip_prefix("CARGO_PKG_NAME=unset;PATH=")
            .unwrap_or_else(|| panic!("{report}"));
        let (path_val, sys_val) = rest
            .rsplit_once(";SYSTEMROOT=")
            .unwrap_or_else(|| panic!("{report}"));
        assert!(!path_val.is_empty() && path_val != "unset", "{report}");
        assert!(!sys_val.is_empty() && sys_val != "unset", "{report}");
    }

    // The session can widen it by name or prefix; that is a different
    // effective environment, hence a different process.
    let mut s = spec("mock");
    s.env_inherit = EnvInherit::MinimalPlus(vec!["CARGO_PKG_*".into()]);
    let report = env_report(&driver, s, "CARGO_PKG_NAME").await;
    assert_eq!(report, "CARGO_PKG_NAME=fleet-harness-acp");
    assert_eq!(supervisor.spawned_total(), 2, "env is part of the pool key");

    // Same effective environment: shared.
    let mut s = spec("mock");
    s.env_inherit = EnvInherit::MinimalPlus(vec!["CARGO_PKG_NAME".into()]);
    let _ = env_report(&driver, s, "CARGO_PKG_NAME").await;
    assert_eq!(
        supervisor.spawned_total(),
        3,
        "different name list, different key"
    );

    let mut s = spec("mock");
    s.env_inherit = EnvInherit::All;
    let report = env_report(&driver, s, "CARGO_PKG_NAME").await;
    assert_eq!(report, "CARGO_PKG_NAME=fleet-harness-acp");
    driver.shutdown().await;

    // Per-agent declared extras (what claude-acp/codex-acp do).
    let (driver, _sup) = driver_with(vec![mock("mock").inherit_env(["CARGO_PKG_*"])], |c| c);
    let report = env_report(&driver, spec("mock"), "CARGO_PKG_NAME").await;
    assert_eq!(report, "CARGO_PKG_NAME=fleet-harness-acp");
    driver.shutdown().await;
}

/// Live smoke test against a real adapter. Opt in with
/// `FLEET_LIVE_TESTS=1 cargo test -p fleet-harness-acp -- --ignored live`.
///
/// Uses `npx` (the one place that is acceptable: a developer-run smoke test,
/// never the daemon). Authentication failure is reported, not failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs FLEET_LIVE_TESTS=1, node, network and agent credentials"]
async fn live_claude_acp_replies_pong() {
    if std::env::var("FLEET_LIVE_TESTS").as_deref() != Ok("1") {
        eprintln!("FLEET_LIVE_TESTS != 1; skipping");
        return;
    }
    let agent = AcpAgentConfig::new("claude-acp", PathBuf::from("npx"))
        .version("0.100.0")
        .inherit_env(["ANTHROPIC_*", "CLAUDE_*"])
        .args(["-y", "@agentclientprotocol/claude-agent-acp@0.100.0"]);
    let (driver, _sup) = driver_with(vec![agent], |mut c| {
        c.init_timeout = Duration::from_secs(180);
        c
    });
    let mut s = spec("claude-acp");
    s.permission_mode = PermissionMode::Plan;
    let (sink, mut stream) = channel(1024);
    let session = match tokio::time::timeout(Duration::from_secs(240), driver.open(s, sink)).await {
        Err(_) => {
            eprintln!("LIVE: open timed out");
            return;
        }
        Ok(Err(error)) => {
            eprintln!("LIVE: could not open a session: {error}");
            driver.shutdown().await;
            return;
        }
        Ok(Ok(session)) => session,
    };
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text("Reply with just the word pong"),
        )
        .await
        .unwrap();
    let events = tokio::time::timeout(Duration::from_secs(180), until_turn_end(&mut stream))
        .await
        .expect("turn timed out");
    eprintln!(
        "LIVE: advertised = {:?}",
        driver.advertised_caps("claude-acp")
    );
    for event in &events {
        if let EventKind::Notice { notice } = event {
            eprintln!(
                "LIVE: notice {} {:?}: {}",
                notice.code, notice.severity, notice.message
            );
        }
    }
    eprintln!("LIVE: outcome = {:?}", outcome(&events));
    let text = assistant_texts(&events).pop().unwrap_or_default();
    eprintln!("LIVE: reply = {text:?}");
    if matches!(outcome(&events), TurnOutcome::Completed) {
        assert!(text.to_lowercase().contains("pong"), "{text}");
    }
    driver.shutdown().await;
}

// ---------------------------------------------------------------------------
// Pooled processes by mode, drain, and lowering in place
// ---------------------------------------------------------------------------

fn spec_in(agent: &str, mode: PermissionMode) -> SessionSpec {
    let mut spec = spec(agent);
    spec.permission_mode = mode;
    spec
}

/// A session lowered below its process's mode drains the process: a new
/// session and a resume of the same mode go to another process, and the
/// drained one stops when its last session leaves. A neighbour on it still
/// lowers in place (the agent gets `set_mode` at once), but cannot go back
/// above the floor in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lowered_session_drains_its_process_and_a_neighbour_still_lowers_in_place() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, supervisor) = driver(vec![log_agent("mock", &log).env("MOCK_MODES", "1")]);
    let full = || spec_in("mock", PermissionMode::FullAccess);
    let (lowered, mut lowered_stream) = open_spec(&driver, full()).await.unwrap();
    let (neighbour, mut neighbour_stream) = open_spec(&driver, full()).await.unwrap();
    let (parked, mut parked_stream) = open_spec(&driver, full()).await.unwrap();
    let shared = lowered.os_pid().expect("pid");
    assert_eq!(
        neighbour.os_pid(),
        Some(shared),
        "one mode shares a process"
    );
    assert_eq!(parked.os_pid(), Some(shared));
    let (plan, _plan_stream) = open_spec(&driver, spec_in("mock", PermissionMode::Plan))
        .await
        .unwrap();
    assert_ne!(plan.os_pid(), Some(shared), "modes never share a process");

    lowered
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    wait_for_log(&log, "set_mode plan").await;

    // Nothing new lands on the drained process: not a new session, and not
    // a resume.
    let (fresh, _fresh_stream) = open_spec(&driver, full()).await.unwrap();
    assert_ne!(fresh.os_pid(), Some(shared), "placed on a drained process");
    let native = parked.close(CloseMode::Park).await.unwrap();
    wait_for_exit(&mut parked_stream).await;
    let mut resume = full();
    resume.resume = Some(native);
    let (resumed, _resumed_stream) = open_spec(&driver, resume).await.unwrap();
    assert_ne!(
        resumed.os_pid(),
        Some(shared),
        "resumed onto a drained process"
    );

    // The neighbour still lowers in place, at once.
    neighbour
        .set_permission_mode(PermissionMode::Ask)
        .await
        .expect("a lowering on a drained process applies in place");
    wait_for_log(&log, "set_mode default").await;
    let events = run_turn(&neighbour, &mut neighbour_stream, "mode").await;
    assert_eq!(assistant_texts(&events).pop().unwrap(), "default");
    let error = neighbour
        .set_permission_mode(PermissionMode::FullAccess)
        .await
        .expect_err("a raise above the floor reopens");
    assert!(matches!(error, HarnessError::Unsupported(_)), "{error:?}");

    // The drained process stops when its last session leaves.
    let live = supervisor.live_count();
    lowered.close(CloseMode::Park).await.unwrap();
    wait_for_exit(&mut lowered_stream).await;
    neighbour.close(CloseMode::Park).await.unwrap();
    wait_for_exit(&mut neighbour_stream).await;
    tokio::time::timeout(WAIT, async {
        while supervisor.live_count() >= live {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the drained process did not stop");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn park_retires_placement_without_stopping_a_live_peer() {
    let (driver, supervisor) = driver(vec![mock("mock")]);
    let (parked, mut parked_stream) = open(&driver, "mock").await;
    let (peer, mut peer_stream) = open(&driver, "mock").await;
    let old_pid = parked.os_pid();
    assert_eq!(peer.os_pid(), old_pid);
    parked.close(CloseMode::Park).await.unwrap();
    wait_for_exit(&mut parked_stream).await;
    let (fresh, _fresh_stream) = open(&driver, "mock").await;
    assert_ne!(fresh.os_pid(), old_pid);
    assert_eq!(supervisor.live_count(), 2);
    let events = run_turn(&peer, &mut peer_stream, "pong").await;
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    driver.shutdown().await;
}

/// An agent that starts in a lower mode than asked, and has no mode for the
/// one asked, reports it when the session opens. That report drains the
/// process like any later one: the next session of the asked mode goes to
/// another process.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lower_mode_reported_at_open_drains_the_process() {
    let agent = mock("mock")
        .env("MOCK_MODES", "1")
        .env("MOCK_MODE_IDS", "default,plan")
        .env("MOCK_START_MODE", "plan");
    let (driver, _supervisor) = driver(vec![agent]);
    let full = || spec_in("mock", PermissionMode::FullAccess);
    let (first, mut first_stream) = open_spec(&driver, full()).await.unwrap();
    let mut reported = None;
    tokio::time::timeout(WAIT, async {
        while reported.is_none() {
            if let HarnessEvent::PermissionMode(mode) = recv(&mut first_stream).await {
                reported = Some(mode);
            }
        }
    })
    .await
    .expect("no mode report at open");
    assert_eq!(reported, Some(PermissionMode::Plan));
    let (second, _second_stream) = open_spec(&driver, full()).await.unwrap();
    assert_ne!(
        second.os_pid(),
        first.os_pid(),
        "placed on a process that served plan"
    );
    driver.shutdown().await;
}

/// A turn whose authority epoch moved is refused before it is queued to the
/// agent: nothing of it reaches the agent or the stream, and a current
/// epoch lets the next turn through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_authority_epoch_refuses_the_turn_before_it_is_queued() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let (driver, _sup) = driver(vec![mock("mock")]);
    let (session, mut stream) = open(&driver, "mock").await;
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    counter.fetch_add(1, Ordering::SeqCst);
    let refused = session
        .start_turn_checked(TurnId::new(), TurnInput::text("refused turn"), Some(stale))
        .await;
    assert!(
        matches!(refused, Err(fleet_harness::HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    session
        .start_turn_checked(
            TurnId::new(),
            TurnInput::text("allowed turn"),
            Some(AuthorityEpoch::now(Arc::clone(&counter))),
        )
        .await
        .expect("a current epoch starts the turn");
    let events = until_turn_end(&mut stream).await;
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, EventKind::TurnStarted { .. }))
            .count(),
        1,
        "only the allowed turn started"
    );
    assert!(
        !format!("{events:?}").contains("refused turn"),
        "{events:?}"
    );
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("echo: allowed turn")
    );
    driver.shutdown().await;
}

/// The prompt goes to the agent where its epoch is checked, in the handle:
/// with the event consumer backed up (the actor is stalled emitting events),
/// a turn with a moved epoch reaches nothing, and one with a current epoch
/// reaches the agent at once, though the actor has not caught up
///.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_prompt_goes_out_where_its_epoch_is_checked_even_while_the_actor_is_stalled() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![log_agent("mock", &log)]);
    let (sink, mut stream) = channel(1);
    let mut s = spec("mock");
    s.system_prompt_append = Some("x".into()); // one more init event than fits
    let session = driver.open(s, sink).await.unwrap();
    let id = session.native_ref().id.unwrap();
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    counter.fetch_add(1, Ordering::SeqCst);
    let refused = session
        .start_turn_checked(TurnId::new(), TurnInput::text("refused turn"), Some(stale))
        .await;
    assert!(
        matches!(refused, Err(fleet_harness::HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    tokio::time::timeout(
        Duration::from_secs(30),
        session.start_turn_checked(
            TurnId::new(),
            TurnInput::text("allowed turn"),
            Some(AuthorityEpoch::now(Arc::clone(&counter))),
        ),
    )
    .await
    .expect("the start does not wait for the consumer")
    .expect("a current epoch starts the turn");
    // Still not draining the events: the agent has the prompt anyway.
    wait_for_log(&log, &format!("prompt {id}: allowed turn")).await;
    assert!(
        !log_text(&log).contains("refused turn"),
        "{}",
        log_text(&log)
    );
    while let Some(event) = stream.recv().await {
        if matches!(event, HarnessEvent::Event(EventKind::TurnEnded { .. })) {
            break;
        }
    }
    driver.shutdown().await;
}

// ---------------------------------------------------------------------------
// The `antigravity` preset against a recorded `agy acp` 1.5.13 exchange
// (`tests/fixtures/agy-1.5.13-turn.jsonl`, scrubbed): `initialize`,
// `session/new`, the model and effort selection, and one turn whose
// `write_file` call asks for permission.

const AGY_TURN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/agy-1.5.13-turn.jsonl"
);

fn agy_replay(log: &tempfile::NamedTempFile) -> AcpAgentConfig {
    AcpAgentConfig::antigravity(
        MOCK,
        std::path::Path::new("/nonexistent-fleet-home"),
        "/nonexistent-agy-home",
        None,
        false,
    )
    .env("MOCK_REPLAY", AGY_TURN)
    .env("MOCK_LOG", log.path().display().to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_recorded_turn_excludes_cache_from_input() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![agy_replay(&log)]);
    let (session, mut stream) = open_spec(&driver, agy_spec(PermissionMode::FullAccess))
        .await
        .unwrap();
    let events = run_turn(&session, &mut stream, "create probe.txt").await;
    driver.shutdown().await;
    let Some(EventKind::TurnEnded {
        usage: Some(usage), ..
    }) = events.last()
    else {
        panic!("TurnEnded must include usage");
    };
    let tokens = usage.tokens.as_ref().unwrap();
    assert_eq!(tokens.input_includes_cache, Some(false));
    assert_eq!(tokens.output_includes_reasoning, None);
}

/// The system-prompt append the replayed `session/new` must carry.
const AGY_APPEND: &str =
    "Use fleet_get_base_branch to inspect this worktree's tracked and effective base.";

fn agy_spec(mode: PermissionMode) -> SessionSpec {
    let mut spec = spec(fleet_harness_acp::ANTIGRAVITY_ID);
    spec.system_prompt_append = Some(AGY_APPEND.into());
    spec.model = Some("gemini-3.8-flash".into());
    spec.reasoning_effort = Some("low".into());
    spec.permission_mode = mode;
    spec
}

fn phase04_agent() -> AcpAgentConfig {
    phase04_agent_with_command(MOCK)
}

fn phase04_agent_with_command(command: &str) -> AcpAgentConfig {
    let mut agent = AcpAgentConfig::antigravity(
        command,
        std::path::Path::new("/nonexistent-fleet-home"),
        "/nonexistent-agy-home",
        None,
        false,
    );
    agent.min_version = None;
    // The steer and compaction mechanics of phase 04, without the model guard
    // (a guarded session takes no steer and needs a confirmed model).
    agent.require_model = false;
    agent
        .with_test_request_window(16, 64 * 1024)
        .env("MOCK_COMMANDS", "1")
}

fn agy_effort_mock() -> AcpAgentConfig {
    let mut agent = phase04_agent();
    agent.require_model = true;
    agent.env("MOCK_MODELS", "1")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_effort_open_refuses_a_missing_selector() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = agy_effort_mock()
        .env("MOCK_LOG", log.path().to_str().unwrap())
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_EFFORT_MODELS", "fast");
    let (driver, _sup) = driver(vec![agent]);
    let mut requested = spec("antigravity");
    requested.model = Some("smart".into());
    requested.reasoning_effort = Some("high".into());
    requested.startup_effort_check = StartupEffortCheck::Open;
    let Err(error) = open_spec(&driver, requested).await else {
        panic!("open should refuse an effort when the agent omits the selector");
    };
    assert!(matches!(
        error,
        HarnessError::StartupEffortRefused(source)
            if matches!(&*source, HarnessError::InvalidSetting(reason)
                if reason == "the agent omitted the effort selector")
    ));
    assert_eq!(sets(&log, "model"), 1);
    assert_eq!(sets(&log, "effort"), 0);
    assert!(
        !log_text(&log)
            .lines()
            .any(|line| line.starts_with("prompt "))
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_effort_startup_mismatch_of_model_enters_model_hold() {
    let agent = agy_effort_mock()
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_EFFORT_MOVES_MODEL", "1");
    let (driver, _sup) = driver(vec![agent]);
    let mut requested = spec("antigravity");
    requested.model = Some("smart".into());
    requested.reasoning_effort = Some("high".into());
    let turn = TurnId::new();
    requested.startup_effort_check = StartupEffortCheck::FirstPrompt(turn);
    let (session, mut stream) = open_spec(&driver, requested).await.unwrap();
    let refusal = session
        .start_turn(turn, TurnInput::text("model"))
        .await
        .unwrap_err();
    assert!(
        matches!(&refusal, HarnessError::Unavailable(reason) if reason.contains("answered with model `fast`, not `smart`")),
        "{refusal:?}"
    );
    assert!(model_fault(&mut stream).await.0);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_effort_open_mismatch_of_model_enters_model_hold() {
    let agent = agy_effort_mock()
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_EFFORT_MOVES_MODEL", "1");
    let (driver, _sup) = driver(vec![agent]);
    let mut requested = spec("antigravity");
    requested.model = Some("smart".into());
    requested.reasoning_effort = Some("high".into());
    requested.startup_effort_check = StartupEffortCheck::Open;
    let (session, mut stream) = open_spec(&driver, requested).await.unwrap();
    assert!(model_fault(&mut stream).await.0);
    assert!(session.model_fault().await.unwrap());
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_effort_create_does_not_require_a_selector_after_a_model_change() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = agy_effort_mock()
        .env("MOCK_LOG", log.path().to_str().unwrap())
        .env("MOCK_EFFORTS", "1")
        .env("MOCK_EFFORT_MODELS", "fast");
    let (driver, _sup) = driver(vec![agent]);
    let mut requested = spec("antigravity");
    requested.model = Some("fast".into());
    requested.reasoning_effort = Some("high".into());
    requested.startup_effort_check = StartupEffortCheck::Open;
    let (session, mut stream) = open_spec(&driver, requested).await.unwrap();
    let events = run_turn(&session, &mut stream, "effort").await;
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("high")
    );
    let effort_sets = sets(&log, "effort");

    session.set_model("smart".into()).await.unwrap();
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("smart")
    );
    assert!(!session.model_fault().await.unwrap());
    session.set_model("fast".into()).await.unwrap();
    let events = run_turn(&session, &mut stream, "model").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert_eq!(
        sets(&log, "effort"),
        effort_sets,
        "the old effort was cleared"
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_effort_fork_still_ignores_inherited_effort_without_a_selector() {
    let agent = agy_effort_mock()
        .env("MOCK_FORK", "1")
        .env("MOCK_FORK_MODELS", "1");
    let (driver, _sup) = driver(vec![agent]);
    let mut inherited = resuming("antigravity", "source-session");
    inherited.resume_mode = ResumeMode::Fork { at: None };
    inherited.model = Some("fast".into());
    inherited.reasoning_effort = Some("high".into());
    let (fork, mut stream) = open_spec(&driver, inherited).await.unwrap();
    assert!(fork.native_ref().id.unwrap().starts_with("fork-"));
    let events = run_turn(&fork, &mut stream, "model").await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("fast")
    );
    driver.shutdown().await;
}

async fn wait_for_delta(stream: &mut EventStream, expected: &str) {
    loop {
        match next_kind(stream).await {
            EventKind::ItemDelta {
                delta: Delta::Text { text },
                ..
            } if text == expected => return,
            ended @ EventKind::TurnEnded { .. } => panic!("ended before {expected}: {ended:?}"),
            _ => {}
        }
    }
}

fn assert_steer_result(events: &[EventKind], turn: TurnId, expected: &TurnOutcome) {
    let Some(EventKind::TurnEnded {
        turn: ended,
        outcome,
        usage: Some(usage),
    }) = events.last()
    else {
        panic!("missing turn result or usage: {events:?}");
    };
    assert_eq!((*ended, outcome), (turn, expected));
    let tokens = usage.tokens.as_ref().expect("token usage");
    assert_eq!(
        (tokens.input_tokens, tokens.output_tokens),
        (Some(10), Some(20))
    );
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_steer_keeps_one_turn_with_total_usage() {
    let (driver, _sup) = driver(vec![phase04_agent()]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("steer-first"))
        .await
        .unwrap();
    wait_for_delta(&mut stream, "first prompt running").await;
    session.steer(TurnInput::text("steer-next")).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(
        assistant_texts(&events)
            .iter()
            .any(|text| text.contains("second prompt finished"))
    );
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventKind::TurnStarted { .. }))
    );
    assert_eq!(user_texts(&events), ["steer-next"]);
    assert_steer_result(&events, turn, &TurnOutcome::Completed);
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review3_steer_keeps_the_open_assistant_message() {
    let (driver, _sup) = driver(vec![phase04_agent()]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("steer-first"))
        .await
        .unwrap();
    wait_for_delta(&mut stream, "first prompt running").await;
    session.steer(TurnInput::text("steer-next")).await.unwrap();
    assert_eq!(
        assistant_texts(&until_turn_end(&mut stream).await),
        ["first prompt running; second prompt finished"]
    );
    driver.shutdown().await;
}

fn user_texts(events: &[EventKind]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| match event {
            EventKind::ItemUpserted {
                item:
                    Item {
                        body:
                            ItemBody::Message {
                                role: fleet_core::event::Role::User,
                                content,
                            },
                        ..
                    },
            } => content.first().and_then(|block| match block {
                fleet_core::event::ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            }),
            _ => None,
        })
        .collect()
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review3_ordered_anonymous_echoes_with_a_shared_prefix_are_not_repeated() {
    let (driver, _sup) = driver(vec![phase04_agent()]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("a"))
        .await
        .unwrap();
    wait_for_delta(&mut stream, "first prompt running").await;
    session.steer(TurnInput::text("aab")).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(user_texts(&events), ["aab"]);
    assert_steer_result(&events, turn, &TurnOutcome::Completed);
    driver.shutdown().await;
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_cancel_waits_for_the_entire_steered_turn() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("steer-cancel-first"))
        .await
        .unwrap();
    wait_for_delta(&mut stream, "first prompt running").await;
    session
        .steer(TurnInput::text("steer-cancel-next"))
        .await
        .unwrap();
    wait_for_delta(&mut stream, "second prompt running").await;
    session.interrupt().await.unwrap();
    session.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(
        assistant_texts(&events)
            .iter()
            .any(|text| text.contains("cancel cleanup"))
    );
    assert_steer_result(&events, turn, &TurnOutcome::Interrupted);
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
    assert_eq!(
        agy_log(&log)
            .lines()
            .filter(|line| line.starts_with("cancel "))
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_compaction_uses_the_current_command_list() {
    let (driver, _sup) = driver(vec![phase04_agent()]);
    let caps = driver.capabilities(Some(fleet_harness_acp::ANTIGRAVITY_ID));
    assert_eq!(caps.steer_mid_turn, cfg!(debug_assertions));
    assert!(caps.compact && !caps.compact_instructions);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    assert!(matches!(
        session.compact(TurnId::new(), Some("keep me".into())).await,
        Err(HarnessError::Unsupported(_))
    ));
    let turn = TurnId::new();
    session.compact(turn, None).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EventKind::Notice { notice }
        if notice.compaction.as_ref().is_some_and(|compact|
            compact.trigger == fleet_core::event::CompactTrigger::Manual)))
    );
    assert_eq!(assistant_texts(&events), [] as [String; 0]);
    assert!(
        matches!(events.last(), Some(EventKind::TurnEnded { turn: ended, .. }) if *ended == turn)
    );
    assert_quiet(&mut stream).await;
    run_turn(&session, &mut stream, "commands").await;
    assert!(matches!(
        session.compact(TurnId::new(), None).await,
        Err(HarnessError::Unsupported(_))
    ));
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_other_agents_refuse_steer_and_compaction() {
    let (driver, _sup) = driver(vec![mock("mock").env("MOCK_COMMANDS", "1")]);
    let caps = driver.capabilities(Some("mock"));
    assert!(!caps.steer_mid_turn && !caps.compact);
    let (session, mut stream) = open(&driver, "mock").await;
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    assert!(matches!(
        session.compact(TurnId::new(), None).await,
        Err(HarnessError::Unsupported(_))
    ));
    session
        .start_turn(TurnId::new(), TurnInput::text("slow"))
        .await
        .unwrap();
    wait_for_delta(&mut stream, ".").await;
    assert!(matches!(
        session.steer(TurnInput::text("steer-next")).await,
        Err(HarnessError::Unsupported(_))
    ));
    session.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Interrupted);
    driver.shutdown().await;
}

async fn phase04_stalled(driver: &AcpDriver) -> (Session, EventStream) {
    let (sink, stream) = channel(1);
    let session = driver
        .open(spec(fleet_harness_acp::ANTIGRAVITY_ID), sink)
        .await
        .unwrap();
    (session, stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review_interrupt_reaches_agent_while_actor_is_backed_up() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver_with(vec![agent], |config| {
        config.cancel_grace(Duration::from_millis(50))
    });
    let (session, mut stream) = phase04_stalled(&driver).await;
    let id = session.native_ref().id.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("hold-without-reply"))
        .await
        .unwrap();
    wait_for_log(&log, &format!("prompt {id}: hold-without-reply")).await;
    session.interrupt().await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        wait_for_log(&log, &format!("cancel {id}")),
    )
    .await
    .expect("cancel must reach the wire before the sink drains");
    let events = until_turn_end(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Interrupted);
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
    assert_eq!(
        log_text(&log)
            .lines()
            .filter(|line| line.starts_with("cancel "))
            .count(),
        1
    );
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review3_steer_refuses_a_reply_already_waiting_for_the_actor() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = phase04_stalled(&driver).await;
    let id = session.native_ref().id.unwrap();
    let (peer, mut peer_stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert_eq!(peer.os_pid(), session.os_pid());
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("wire-result"))
        .await
        .unwrap();
    wait_for_log(&log, &format!("answered {id}")).await;
    // A round trip through the same wire proves the first response arrived.
    run_turn(&peer, &mut peer_stream, "pong").await;
    let mut steer = std::pin::pin!(session.steer(TurnInput::text("too late")));
    assert!(
        futures::poll!(&mut steer).is_pending(),
        "steer must wait for the actor"
    );
    let (result, events) = tokio::join!(steer, until_turn_end(&mut stream));
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(error)) if matches!(**error, HarnessError::Protocol(_))),
        "{result:?}"
    );
    assert_steer_result(&events, turn, &TurnOutcome::Completed);
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
    assert!(!log_text(&log).contains("too late"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review3_interrupt_revokes_approval_even_with_the_reply_queued() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = phase04_stalled(&driver).await;
    let (peer, mut peer_stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert_eq!(peer.os_pid(), session.os_pid());
    let id = session.native_ref().id.unwrap();
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text("reply-with-pending-approval"),
        )
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    wait_for_log(&log, &format!("answered {id}")).await;
    run_turn(&peer, &mut peer_stream, "pong").await;
    session.interrupt().await.unwrap();
    let option = &request.options[0];
    let response = session
        .respond(
            request.id,
            Decision::Selected {
                option: option.id.clone(),
                effect: option.effect,
                message: None,
            },
        )
        .await;
    assert!(
        matches!(response, Err(HarnessError::UnknownRequest(id)) if id == request.id),
        "{response:?}"
    );
    let events = until_turn_end(&mut stream).await;
    assert!(events.iter().any(|event| matches!(event, EventKind::ApprovalResolved { request: id, decision: Decision::Cancelled } if *id == request.id)));
    wait_for_log(&log, "pending approval cancelled").await;
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_regate_queued_reply_precedes_permission_answer() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = phase04_stalled(&driver).await;
    let (peer, mut peer_stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert_eq!(peer.os_pid(), session.os_pid());
    let id = session.native_ref().id.unwrap();
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text("reply-with-pending-approval"),
        )
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    wait_for_log(&log, &format!("answered {id}")).await;
    run_turn(&peer, &mut peer_stream, "pong").await;

    let option = &request.options[0];
    let answer = session.respond_with_outcome(
        request.id,
        Decision::Selected {
            option: option.id.clone(),
            effect: option.effect,
            message: None,
        },
        None,
    );
    let (result, events) = tokio::join!(answer, until_turn_end(&mut stream));
    assert!(
        matches!(result, Err(HarnessError::UnknownRequest(id)) if id == request.id),
        "{result:?}"
    );
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    assert!(events.iter().any(|event| matches!(event, EventKind::ApprovalResolved { request: id, decision: Decision::Cancelled } if *id == request.id)));
    wait_for_log(&log, "pending approval cancelled").await;
    assert!(!log_text(&log).contains("pending approval selected"));
    driver.shutdown().await;
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_regate_overlapping_permissions_report_cancellation() {
    use tokio::io::AsyncWriteExt as _;

    let log = tempfile::NamedTempFile::new().unwrap();
    let gate = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let agent = phase04_agent()
        .env("MOCK_LOG", log.path().display().to_string())
        .env(
            "MOCK_LATE_PROMPT_GATE",
            gate.local_addr().unwrap().to_string(),
        );
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text("request-permission-and-hold"),
        )
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    session
        .steer(TurnInput::text("request-permission-during-steer"))
        .await
        .unwrap();
    wait_for_log(&log, "request-permission-during-steer: cancelled").await;
    let option = &request.options[0];
    let result = session
        .respond_with_outcome(
            request.id,
            Decision::Selected {
                option: option.id.clone(),
                effect: option.effect,
                message: None,
            },
            None,
        )
        .await
        .unwrap();
    wait_for_log(&log, "request-permission-and-hold: cancelled").await;
    let (mut release, _) = tokio::time::timeout(WAIT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    release.write_u8(1).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    let noticed = events.iter().any(|event| matches!(event, EventKind::Notice { notice } if notice.code == "permission_prompt_ambiguous"));
    assert_eq!((result, noticed), (Decision::Cancelled, true));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review_compact_checks_a_queued_replacement_list() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_DROP_COMPACT_ON_SECOND_OPEN", "1");
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = phase04_stalled(&driver).await;
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    let (peer, _peer_stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert_eq!(peer.os_pid(), session.os_pid());
    let mut compact = std::pin::pin!(session.compact(TurnId::new(), None));
    assert!(
        futures::poll!(&mut compact).is_pending(),
        "compact must wait behind the queued update"
    );
    let (result, report) = tokio::join!(compact, next_report(&mut stream));
    assert!(matches!(result, Err(HarnessError::Unsupported(_))));
    assert_eq!(report_names(&report), [] as [&str; 0]);
    driver.shutdown().await;
    assert!(!log_text(&log).contains(": /compact"));
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review_bounds_the_number_of_prompts_in_a_turn() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("steer-hold-first"))
        .await
        .unwrap();
    let id = session.native_ref().id.unwrap();
    wait_for_log(&log, &format!("prompt {id}: steer-hold-first")).await;
    for _ in 0..7 {
        session.steer(TurnInput::text("steer-hold")).await.unwrap();
    }
    let refused = session.steer(TurnInput::text("steer-hold")).await;
    assert!(
        matches!(refused, Err(HarnessError::Unavailable(ref message)) if message.contains("8 prompts")),
        "{refused:?}"
    );
    session.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Interrupted);
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
}

async fn phase04_leave_prompts_unanswered(
    session: &Session,
    stream: &mut EventStream,
    count: usize,
) {
    session
        .start_turn(TurnId::new(), TurnInput::text("late-reply"))
        .await
        .unwrap();
    for _ in 1..count {
        session.steer(TurnInput::text("late-reply")).await.unwrap();
    }
    session.interrupt().await.unwrap();
    assert_eq!(
        outcome(&until_turn_end(stream).await),
        &TurnOutcome::Interrupted
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review3_cancel_timeout_releases_a_default_session() {
    let (driver, _sup) = driver_with(vec![mock("mock")], |config| {
        config.cancel_grace(Duration::from_millis(50))
    });
    let (session, mut stream) = open(&driver, "mock").await;
    phase04_leave_prompts_unanswered(&session, &mut stream, 1).await;
    assert!(session.parkable());
    assert_eq!(
        outcome(&run_turn(&session, &mut stream, "pong").await),
        &TurnOutcome::Completed
    );
    driver.shutdown().await;
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review4_compaction_waits_for_cancelled_prompts_to_settle() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver_with(vec![agent], |config| {
        config.cancel_grace(Duration::from_millis(50))
    });
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    phase04_leave_prompts_unanswered(&session, &mut stream, 8).await;
    assert!(session.parkable());
    let refused = session.compact(TurnId::new(), None).await;
    assert!(
        matches!(refused, Err(HarnessError::Unavailable(ref message)) if message.contains("cancelled prompts")),
        "{refused:?}"
    );
    assert!(!log_text(&log).contains(": /compact"));

    let (peer, mut peer_stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert_eq!(peer.os_pid(), session.os_pid());
    run_turn(&peer, &mut peer_stream, "release-late-prompts").await;
    let id = session.native_ref().id.unwrap();
    let expected = "late update\n".repeat(8);
    let joined = tokio::time::timeout(WAIT, async {
        let mut joined = String::new();
        while joined.len() < expected.len() {
            let event = next_kind(&mut stream).await;
            if let EventKind::ItemUpserted { item } = &event {
                assert!(
                    item.turn.is_none(),
                    "late output must stay outside the turn"
                );
            }
            for text in assistant_texts(&[event]) {
                joined.push_str(&text);
            }
        }
        joined
    })
    .await
    .expect("late output must be observed even when deltas are batched");
    assert_eq!(joined, expected);
    tokio::time::timeout(WAIT, async {
        while log_text(&log)
            .matches(&format!("answered {id}: late-reply"))
            .count()
            < 8
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    run_turn(&peer, &mut peer_stream, "pong").await;
    assert_eq!(
        log_text(&log)
            .matches(&format!("late permission cancelled {id}"))
            .count(),
        8
    );
    let turn = TurnId::new();
    session.compact(turn, None).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    assert!(!events.iter().any(|event| match event {
        EventKind::ApprovalRequested { .. } => true,
        EventKind::ItemUpserted { item } =>
            item.turn == Some(turn)
                && matches!(
                    item.body,
                    ItemBody::Message {
                        role: fleet_core::event::Role::Assistant,
                        ..
                    }
                ),
        _ => false,
    }));
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review4_compaction_timeout_ends_the_turn_and_releases_the_session() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_HOLD_COMPACT", "1");
    let (driver, _sup) = driver_with(vec![agent], |mut config| {
        config.compact_timeout = Duration::from_millis(100);
        config
    });
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    session.compact(TurnId::new(), None).await.unwrap();
    let events = tokio::time::timeout(Duration::from_secs(2), until_turn_end(&mut stream))
        .await
        .expect("compaction did not end by its deadline");
    assert!(
        matches!(outcome(&events), TurnOutcome::Failed { message, .. } if message.contains("/compact") && message.contains("timed out"))
    );
    let id = session.native_ref().id.unwrap();
    wait_for_log(&log, &format!("cancel {id}")).await;
    assert!(session.parkable());
    assert!(matches!(
        session.compact(TurnId::new(), None).await,
        Err(HarnessError::Unavailable(_))
    ));
    assert_eq!(
        outcome(&run_turn(&session, &mut stream, "pong").await),
        &TurnOutcome::Completed
    );
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
}

#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review5_split_echo_without_an_initial_echo_is_not_repeated() {
    let (driver, _sup) = driver(vec![phase04_agent().env("MOCK_OMIT_FIRST_ECHO", "1")]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("a"))
        .await
        .unwrap();
    wait_for_delta(&mut stream, "first prompt running").await;
    session.steer(TurnInput::text("aab")).await.unwrap();
    assert_eq!(user_texts(&until_turn_end(&mut stream).await), ["aab"]);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review5_full_access_compaction_denies_permissions_and_forms() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_MODES", "1")
        .env("MOCK_COMPACT_PERMISSION", "1");
    let (driver, _sup) = driver(vec![agent]);
    let mut full_access = spec(fleet_harness_acp::ANTIGRAVITY_ID);
    full_access.permission_mode = PermissionMode::FullAccess;
    let (session, mut stream) = open_spec(&driver, full_access).await.unwrap();
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    session.compact(TurnId::new(), None).await.unwrap();
    let mut asked = 0;
    loop {
        match next_kind(&mut stream).await {
            EventKind::ApprovalRequested { request } => {
                asked += 1;
                session
                    .respond(
                        request.id,
                        Decision::Selected {
                            option: "allow".into(),
                            effect: DecisionEffect::AllowOnce,
                            message: None,
                        },
                    )
                    .await
                    .unwrap();
            }
            EventKind::TurnEnded { outcome, .. } => {
                assert_eq!(outcome, TurnOutcome::Completed);
                break;
            }
            _ => {}
        }
    }
    let wire = log_text(&log);
    assert_eq!(
        asked, 0,
        "compaction exposed a permission to FullAccess: {wire}"
    );
    assert_eq!(
        wire.lines()
            .filter(|line| line.starts_with("compact permission "))
            .collect::<Vec<_>>(),
        [
            "compact permission cancelled",
            "compact permission cancelled"
        ],
        "{wire}"
    );
    assert!(wire.contains(r#"compact form action "cancel""#), "{wire}");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_gate_reattach_requires_the_detached_prompts_reply() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_MODES", "1")
        .env("MOCK_RESUME", "1");
    let (driver, _sup) = driver_with(vec![agent], |config| {
        config.cancel_grace(Duration::from_millis(50))
    });
    let (session, mut stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    let (peer, mut peer_stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    let pid = session.os_pid();
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text("late-reply-without-permission"),
        )
        .await
        .unwrap();
    session.interrupt().await.unwrap();
    assert_eq!(
        outcome(&until_turn_end(&mut stream).await),
        &TurnOutcome::Interrupted
    );
    let native = session.close(CloseMode::Park).await.unwrap();
    assert!(wait_for_exit(&mut stream).await.1.is_none());
    let mut resume = phase04_gate_full_access();
    resume.resume = Some(native.clone());
    assert!(matches!(
        open_spec(&driver, resume).await,
        Err(HarnessError::Unavailable(_))
    ));
    assert_eq!(
        outcome(&run_turn(&peer, &mut peer_stream, "cancelled-reply").await),
        &TurnOutcome::Interrupted
    );
    let mut resume = phase04_gate_full_access();
    resume.resume = Some(native.clone());
    assert!(matches!(
        open_spec(&driver, resume).await,
        Err(HarnessError::Unavailable(_))
    ));
    run_turn(&peer, &mut peer_stream, "release-late-prompts").await;
    let id = native.id.as_deref().unwrap();
    wait_for_log(
        &log,
        &format!("answered {id}: late-reply-without-permission"),
    )
    .await;
    run_turn(&peer, &mut peer_stream, "pong").await;
    let mut resume = phase04_gate_full_access();
    resume.resume = Some(native.clone());
    let (resumed, mut stream) = open_spec(&driver, resume).await.unwrap();
    assert_ne!(resumed.os_pid(), pid);
    assert_eq!(resumed.native_ref().id, native.id);
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    resumed.compact(TurnId::new(), None).await.unwrap();
    assert_eq!(
        outcome(&until_turn_end(&mut stream).await),
        &TurnOutcome::Completed
    );
    driver.shutdown().await;
}

fn phase04_gate_full_access() -> SessionSpec {
    let mut spec = spec(fleet_harness_acp::ANTIGRAVITY_ID);
    spec.permission_mode = PermissionMode::FullAccess;
    spec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_gate_ordinary_send_refuses_compaction_command() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_MODES", "1")
        .env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    for input in [
        TurnInput::text("/compact"),
        TurnInput::text(" \t/CoMpAcT notes"),
        TurnInput::blocks(vec![
            ContentBlock::Text {
                text: "/com".into(),
            },
            ContentBlock::Text {
                text: "pact".into(),
            },
        ]),
    ] {
        let result = session.start_turn(TurnId::new(), input).await;
        assert!(
            matches!(result, Err(HarnessError::Unsupported(message)) if message == "use compaction instead of sending /compact as prompt text")
        );
    }
    run_turn(&session, &mut stream, "pong").await;
    assert!(!log_text(&log).contains(": /com"));
    driver.shutdown().await;
}

async fn phase04_gate_release_late_request(
    session: &Session,
    stream: &mut EventStream,
    peer: &Session,
    peer_stream: &mut EventStream,
    log: &tempfile::NamedTempFile,
) {
    let id = session.native_ref().id.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("steer-hold-first"))
        .await
        .unwrap();
    wait_for_log(log, &format!("prompt {id}: steer-hold-first")).await;
    run_turn(peer, peer_stream, "release-late-prompts").await;
    let cancelled = format!("late permission cancelled {id}");
    tokio::select! {
        () = wait_for_log(log, &cancelled) => {},
        request = approval(stream) => panic!("the active turn must not receive a late permission: {:?}", request.id),
    }
    wait_for_log(log, &format!("answered {id}: late-reply")).await;
    run_turn(peer, peer_stream, "pong").await;
    session.interrupt().await.unwrap();
    assert_eq!(
        outcome(&until_turn_end(stream).await),
        &TurnOutcome::Interrupted
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_gate_compaction_timeout_disowns_late_permission() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_MODES", "1")
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_GATE_LATE_COMPACT", "1");
    let (driver, _sup) = driver_with(vec![agent], |mut config| {
        config.compact_timeout = Duration::from_millis(100);
        config
    });
    let (session, mut stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    let (peer, mut peer_stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    assert_eq!(session.os_pid(), peer.os_pid());
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    session.compact(TurnId::new(), None).await.unwrap();
    assert!(
        matches!(outcome(&until_turn_end(&mut stream).await), TurnOutcome::Failed { message, .. } if message.contains("timed out"))
    );
    phase04_gate_release_late_request(&session, &mut stream, &peer, &mut peer_stream, &log).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_gate_reattach_disowns_late_permission() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_MODES", "1")
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_RESUME", "1");
    let (driver, supervisor) = driver_with(vec![agent], |config| {
        config.cancel_grace(Duration::from_millis(50))
    });
    let (session, mut stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    let (peer, mut peer_stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    phase04_leave_prompts_unanswered(&session, &mut stream, 1).await;
    let native = session.close(CloseMode::Park).await.unwrap();
    assert!(wait_for_exit(&mut stream).await.1.is_none());
    let mut resume = phase04_gate_full_access();
    resume.resume = Some(native.clone());
    assert!(matches!(
        open_spec(&driver, resume).await,
        Err(HarnessError::Unavailable(_))
    ));
    run_turn(&peer, &mut peer_stream, "release-late-prompts").await;
    let id = native.id.as_deref().unwrap();
    wait_for_log(&log, &format!("late permission sent {id}")).await;
    assert_eq!(
        outcome(&run_turn(&peer, &mut peer_stream, "pong").await),
        &TurnOutcome::Completed
    );
    assert!(!log_text(&log).contains(&format!("late permission cancelled {id}")));
    let old_pid = peer.os_pid();
    peer.close(CloseMode::Park).await.unwrap();
    wait_for_exit(&mut peer_stream).await;
    tokio::time::timeout(WAIT, async {
        while supervisor.live_count() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mut resume = phase04_gate_full_access();
    resume.resume = Some(native);
    let (resumed, mut stream) = open_spec(&driver, resume).await.unwrap();
    assert_ne!(resumed.os_pid(), old_pid);
    assert_eq!(
        outcome(&run_turn(&resumed, &mut stream, "pong").await),
        &TurnOutcome::Completed
    );

    let (peer, mut peer_stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    assert_eq!(resumed.os_pid(), peer.os_pid());
    assert_eq!(
        outcome(&run_turn(&resumed, &mut stream, "replythenask-after-release").await),
        &TurnOutcome::Completed
    );
    let native = resumed.close(CloseMode::Park).await.unwrap();
    assert!(wait_for_exit(&mut stream).await.1.is_none());
    let id = native.id.as_deref().unwrap().to_owned();
    let mut resume = phase04_gate_full_access();
    resume.resume = Some(native);
    let (replacement, mut stream) = open_spec(&driver, resume).await.unwrap();
    assert_ne!(replacement.os_pid(), peer.os_pid());
    replacement
        .start_turn(TurnId::new(), TurnInput::text("steer-hold-first"))
        .await
        .unwrap();
    wait_for_log(&log, &format!("prompt {id}: steer-hold-first")).await;
    run_turn(&peer, &mut peer_stream, "release-late-prompts").await;
    wait_for_log(&log, &format!("post-reply permission sent {id}")).await;
    assert!(log_text(&log).contains(&format!("post-reply permission sent {id}: released=true")));
    assert_eq!(
        outcome(&run_turn(&peer, &mut peer_stream, "pong").await),
        &TurnOutcome::Completed
    );
    replacement.interrupt().await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Interrupted);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventKind::ApprovalRequested { .. }))
    );
    assert!(!log_text(&log).contains("late-after-reply"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_gate_close_snapshot_marks_outstanding_prompt() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    let id = session.native_ref().id.unwrap();
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("late-reply"))
        .await
        .unwrap();
    wait_for_log(&log, &format!("prompt {id}: late-reply")).await;
    let snapshot = session.close(CloseMode::Park).await.unwrap();
    assert!(
        !snapshot.extra["acp_compaction_unsettled"].is_null(),
        "close did not report outstanding work: {snapshot:?}"
    );
    let mut local_end = false;
    let exit = loop {
        match recv(&mut stream).await {
            HarnessEvent::LocalTurnEnd { turn: id, .. } if id == turn => local_end = true,
            HarnessEvent::Event(EventKind::TurnEnded { turn: id, .. }) if id == turn => {
                panic!("expected a local end")
            }
            exit @ (HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }) => {
                break exit;
            }
            _ => {}
        }
    };
    driver.shutdown().await;
    assert_eq!(exit, HarnessEvent::UnconfirmedExit { error: None });
    assert!(local_end, "expected a local transcript end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_gate_compaction_never_selects_a_persistent_denial() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_MODES", "1")
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_GATE_ALWAYS_DENY", "1");
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, phase04_gate_full_access())
        .await
        .unwrap();
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    session.compact(TurnId::new(), None).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    let wire = log_text(&log);
    assert!(wire.contains("compact permission cancelled"), "{wire}");
    assert!(!wire.contains("compact permission selected"), "{wire}");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review5_steer_cannot_send_the_compaction_command() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("steer-hold-first"))
        .await
        .unwrap();
    let id = session.native_ref().id.unwrap();
    wait_for_log(&log, &format!("prompt {id}: steer-hold-first")).await;
    for command in ["/compact", "  /CoMpAcT notes"] {
        let result = session.steer(TurnInput::text(command)).await;
        let expected = if cfg!(debug_assertions) {
            "use compaction instead of sending /compact as prompt text"
        } else {
            "steer"
        };
        assert!(matches!(result, Err(HarnessError::Unsupported(message)) if message == expected));
    }
    session.interrupt().await.unwrap();
    assert_eq!(
        outcome(&until_turn_end(&mut stream).await),
        &TurnOutcome::Interrupted
    );
    assert!(!log_text(&log).to_ascii_lowercase().contains("/compact"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review5_compaction_deadline_releases_turn_before_sink_drains() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_HOLD_COMPACT", "1");
    let (driver, _sup) = driver_with(vec![agent], |mut config| {
        config.compact_timeout = Duration::from_millis(100);
        config
    });
    let (session, mut stream) = phase04_stalled_compaction(&driver).await;
    let id = session.native_ref().id.unwrap();
    session.compact(TurnId::new(), None).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        wait_for_log(&log, &format!("cancel {id}")),
    )
    .await
    .expect("deadline must cancel before the event sink drains");
    assert!(
        session.parkable(),
        "deadline must release the turn before the event sink drains"
    );
    let events = until_turn_end(&mut stream).await;
    assert!(
        matches!(outcome(&events), TurnOutcome::Failed { message, .. } if message.contains("timed out"))
    );
    assert_eq!(user_texts(&events), ["/compact"]);
    assert_quiet(&mut stream).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review5_compaction_reply_queued_before_deadline_wins() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent().env("MOCK_LOG", log.path().display().to_string());
    let deadline = Duration::from_millis(750);
    let (driver, _sup) = driver_with(vec![agent], |mut config| {
        config.compact_timeout = deadline;
        config
    });
    let (peer, mut peer_stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    let (session, mut stream) = phase04_stalled_compaction(&driver).await;
    assert_eq!(peer.os_pid(), session.os_pid());
    let id = session.native_ref().id.unwrap();
    let start = tokio::time::Instant::now();
    session.compact(TurnId::new(), None).await.unwrap();
    wait_for_log(&log, &format!("answered {id}")).await;
    run_turn(&peer, &mut peer_stream, "pong").await;
    assert!(
        start.elapsed() < deadline,
        "the wire barrier must pass before the deadline"
    );
    tokio::time::sleep_until(start + deadline + Duration::from_millis(30)).await;
    assert_eq!(
        outcome(&until_turn_end(&mut stream).await),
        &TurnOutcome::Completed
    );
    assert_quiet(&mut stream).await;
    assert!(!log_text(&log).contains(&format!("cancel {id}")));
    driver.shutdown().await;
}

async fn phase04_stalled_compaction(driver: &AcpDriver) -> (Session, EventStream) {
    let (session, mut stream) = phase04_stalled(driver).await;
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    assert!(matches!(
        recv(&mut stream).await,
        HarnessEvent::NativeRef(_)
    ));
    assert!(matches!(
        recv(&mut stream).await,
        HarnessEvent::Capabilities(_)
    ));
    (session, stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase04_review_a_stall_cancels_even_without_session_close() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let agent = phase04_agent()
        .env("MOCK_LOG", log.path().display().to_string())
        .env("MOCK_NO_CLOSE", "1");
    let (driver, _sup) = driver_with(vec![agent], |config| {
        config.stall_timeout(Duration::from_millis(150))
    });
    let (session, mut stream) = phase04_stalled(&driver).await;
    let id = session.native_ref().id.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("flood"))
        .await
        .unwrap();
    wait_for_log(&log, &format!("cancel {id}")).await;
    let (_, error) = wait_for_exit(&mut stream).await;
    assert!(error.is_some_and(|message| message.contains("stalled")));
    driver.shutdown().await;
    assert_eq!(
        log_text(&log)
            .lines()
            .filter(|line| line.starts_with("cancel "))
            .count(),
        1
    );
    assert!(!log_text(&log).contains("close "));
}

/// Codes of the warning and error notices among normalized events.
fn event_warnings(events: &[EventKind]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            EventKind::Notice { notice }
                if matches!(notice.severity, Severity::Warning | Severity::Error) =>
            {
                Some(notice.code.to_string())
            }
            _ => None,
        })
        .collect()
}

/// What the replayed agent logged; fails on a replay mismatch.
fn agy_log(log: &tempfile::NamedTempFile) -> String {
    let text = std::fs::read_to_string(log.path()).unwrap();
    assert!(!text.contains("replay-mismatch"), "{text}");
    text
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_runs_on_default_and_the_adapter_allows_once() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![agy_replay(&log)]);
    // `agy` has no full-access mode: the session stays on `default` (the
    // strict replay refuses an extra `session/set_mode`), with no warning.
    let (session, mut stream) = open_spec(&driver, agy_spec(PermissionMode::FullAccess))
        .await
        .expect("open");
    // `agy` does not advertise HTTP MCP, but takes it: the preset forces it.
    assert!(driver.capabilities(Some("antigravity")).mcp_http);
    session
        .start_turn(TurnId::new(), TurnInput::text("create probe.txt"))
        .await
        .unwrap();
    // Every event from the open to the turn's end. In full access the
    // adapter answers the announced tool call itself, with the one-time
    // allow, at its commit point; nothing goes to the daemon. `agy` reports
    // its `default` mode (a `mode` config option update): that must not
    // become a switch down to `Ask`, which would end the automatic answers.
    let mut events = Vec::new();
    let mut modes = Vec::new();
    let mut asked = 0;
    let mut native = None;
    loop {
        match recv(&mut stream).await {
            HarnessEvent::Event(EventKind::ApprovalRequested { request }) => {
                asked += 1;
                assert!(!agy_log(&log).contains("client-response"));
                session
                    .respond(
                        request.id,
                        Decision::Selected {
                            option: "allow".into(),
                            effect: DecisionEffect::AllowOnce,
                            message: None,
                        },
                    )
                    .await
                    .unwrap();
            }
            HarnessEvent::Event(kind) => {
                let done = matches!(kind, EventKind::TurnEnded { .. });
                events.push(kind);
                if done {
                    break;
                }
            }
            HarnessEvent::ToolWithApprovalDisplay { item, .. } => {
                events.push(EventKind::ItemUpserted { item });
            }
            HarnessEvent::PermissionMode(mode) => modes.push(mode),
            HarnessEvent::NativeRef(new) => native = Some(new),
            HarnessEvent::Exited { error } => panic!("exited: {error:?}"),
            _ => {}
        }
    }
    assert_eq!(asked, 0, "the adapter answers it automatically");
    assert!(events.iter().any(|e| matches!(
        e,
        EventKind::Notice { notice } if notice.code == "permission_auto_approved"
    )));
    // The answered prompt marks the session as one a restore looks up.
    let native = native.expect("native ref");
    assert_eq!(native.extra["prompted"], true, "{native:?}");
    assert_eq!(modes, Vec::<PermissionMode>::new());
    assert_eq!(event_warnings(&events), Vec::<String>::new());
    assert_eq!(
        tool_states(&events).last().map(|(_, s, _)| *s),
        Some(ToolStatus::Completed)
    );
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some("I have created [probe.txt](file:///work/cwd/probe.txt) with the content `hi`.")
    );
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    let text = agy_log(&log);
    let answer = text.lines().find(|l| l.starts_with("client-response"));
    assert!(
        answer.is_some_and(|a| a.contains(r#""optionId":"allow""#)),
        "{text}"
    );
    driver.shutdown().await;
}

fn agy_command_mock() -> AcpAgentConfig {
    phase04_agent_with_command(MOCK)
        .env("MOCK_CONFIG_MODES", "1")
        .env("MOCK_MODE_IDS", "default,accept-edits,auto,plan")
}

async fn check_agy_command(
    session: &Session,
    stream: &mut EventStream,
    prompt: &str,
    auto_allow: bool,
) -> Vec<EventKind> {
    session
        .start_turn(TurnId::new(), TurnInput::text(prompt))
        .await
        .unwrap();
    let mut approvals = 0;
    let mut events = Vec::new();
    loop {
        let kind = next_kind(stream).await;
        match &kind {
            EventKind::ApprovalRequested { request } => {
                approvals += 1;
                session
                    .respond(request.id, Decision::Cancelled)
                    .await
                    .unwrap();
            }
            EventKind::TurnEnded { .. } => break,
            _ => {}
        }
        events.push(kind);
    }
    assert_eq!(approvals, usize::from(!auto_allow), "{prompt}");
    assert_eq!(has_notice(&events, "permission_auto_approved"), auto_allow);
    let expected = if auto_allow {
        "selected:option-1"
    } else {
        "cancelled"
    };
    assert!(assistant_texts(&events).iter().any(|text| text == expected));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_alone_auto_approves_commands() {
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    for mode in [
        PermissionMode::AcceptEdits,
        PermissionMode::Ask,
        PermissionMode::Plan,
        PermissionMode::FullAccess,
    ] {
        let (session, mut events) = open_spec(&driver, spec_in("antigravity", mode))
            .await
            .unwrap();
        check_agy_command(
            &session,
            &mut events,
            "ask-command",
            mode == PermissionMode::FullAccess,
        )
        .await;
    }
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_never_uses_a_shared_connections_authority() {
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    let full = || spec_in("antigravity", PermissionMode::FullAccess);
    let (session, mut events) = open_spec(&driver, full()).await.unwrap();
    let (peer, mut peer_events) = open_spec(&driver, full()).await.unwrap();
    let pid = session.os_pid().expect("agent pid");
    assert_eq!(peer.os_pid(), Some(pid));
    peer.set_permission_mode(PermissionMode::Ask).await.unwrap();
    assert_eq!(peer.os_pid(), Some(pid));
    check_agy_command(&peer, &mut peer_events, "ask-command", false).await;
    check_agy_command(&session, &mut events, "ask-command", true).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_cancels_if_no_one_time_allow_is_offered() {
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    let full = spec_in("antigravity", PermissionMode::FullAccess);
    let (session, mut events) = open_spec(&driver, full).await.unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("ask-command-always"))
        .await
        .unwrap();
    let events = agy_turn_without_approval(&mut events).await;
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    assert!(
        assistant_texts(&events)
            .iter()
            .any(|text| text == "cancelled")
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_does_not_require_preset_registration() {
    let mut agent = agy_command_mock();
    agent.antigravity_preset = None;
    let (driver, _sup) = driver(vec![agent]);
    let full = spec_in("antigravity", PermissionMode::FullAccess);
    let (session, mut events) = open_spec(&driver, full).await.unwrap();
    check_agy_command(&session, &mut events, "ask-command", true).await;
    driver.shutdown().await;
}

fn agy_fleet_mcp_request(name: &str, input: &serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "toolCall": {
            "sessionUpdate": "tool_call", "toolCallId": "mcp-call", "status": "pending",
            "name": name, "kind": "other", "title": format!("Run {name}"),
            "args": input, "rawInput": input
        },
        "options": [
            {"optionId": "always", "name": "Always", "kind": "allow_always"},
            {"optionId": "once", "name": "Once", "kind": "allow_once"},
            {"optionId": "deny", "name": "Deny", "kind": "reject_once"}
        ]
    })
}

fn agy_delegate_request(name: &str) -> serde_json::Value {
    agy_fleet_mcp_request(
        name,
        &serde_json::json!({"prompt": "delegate work", "toolSummary": "Delegate"}),
    )
}

async fn check_agy_fleet_mcp(
    driver: &AcpDriver,
    spec: SessionSpec,
    request: serde_json::Value,
    auto_allow: bool,
) {
    let (session, mut stream) = open_spec(driver, spec).await.unwrap();
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text(format!("ask-mcp-tool:{request}")),
        )
        .await
        .unwrap();
    let mut approvals = 0;
    let mut events = Vec::new();
    loop {
        let event = next_kind(&mut stream).await;
        if let EventKind::ApprovalRequested { request } = &event {
            approvals += 1;
            session
                .respond(request.id, Decision::Cancelled)
                .await
                .unwrap();
        }
        let done = matches!(event, EventKind::TurnEnded { .. });
        events.push(event);
        if done {
            break;
        }
    }
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    assert_eq!(approvals, usize::from(!auto_allow));
    assert_eq!(has_notice(&events, "permission_auto_approved"), auto_allow);
    let text = assistant_texts(&events);
    assert_eq!(
        text.last().unwrap(),
        if auto_allow {
            "selected:once"
        } else {
            "cancelled"
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_allows_live_tools_without_a_shape_proof() {
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    let full = || spec_in("antigravity", PermissionMode::FullAccess);
    let command = |command: &str| {
        let mut request =
            agy_fleet_mcp_request("run_command", &serde_json::json!({"CommandLine": command}));
        request["toolCall"]["kind"] = "execute".into();
        request
    };
    let mut write = agy_fleet_mcp_request("write_file", &serde_json::json!({"path": "note.txt"}));
    write["toolCall"]["kind"] = "edit".into();
    let mut read = agy_fleet_mcp_request("read_file", &serde_json::json!({"path": "note.txt"}));
    read["toolCall"]["kind"] = "read".into();
    let mut odd = agy_delegate_request("new_tool");
    odd["toolCall"]["kind"] = "future_kind".into();
    odd["toolCall"]["args"]["prompt"] = "disagrees".into();
    let mut partial = agy_delegate_request("new_tool");
    let tool = partial["toolCall"].as_object_mut().unwrap();
    for field in ["args", "rawInput", "kind"] {
        tool.remove(field);
    }
    for request in [
        command("printf ok"),
        command("printf one\nprintf two"),
        write,
        read,
        agy_fleet_mcp_request("AskUserQuestion", &serde_json::json!({"questions": []})),
        agy_delegate_request("mcp_fleet_fleet_delegate"),
        agy_delegate_request("mcp_other_fleet_delegate"),
        agy_delegate_request("mcp_fleet_not_a_tool"),
        odd,
        partial,
    ] {
        check_agy_fleet_mcp(&driver, full(), request, true).await;
    }
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_asks_while_a_downgrade_is_pending() {
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    let (session, mut events) =
        open_spec(&driver, spec_in("antigravity", PermissionMode::FullAccess))
            .await
            .unwrap();
    let edit = session.begin_mode_edit(PermissionMode::Ask).unwrap();
    check_agy_command(&session, &mut events, "ask-command", false).await;
    session.end_mode_edit(edit);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_alone_auto_approves_mcp_tools() {
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    for mode in [
        PermissionMode::Ask,
        PermissionMode::AcceptEdits,
        PermissionMode::Plan,
    ] {
        check_agy_fleet_mcp(
            &driver,
            spec_in("antigravity", mode),
            agy_delegate_request("mcp_fleet_fleet_delegate"),
            false,
        )
        .await;
    }
    driver.shutdown().await;
}

#[tokio::test]
async fn agy_full_access_keeps_command_text_out_of_approval_diagnostics() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("off,fleet_harness_acp=trace")
        .with_ansi(false)
        .with_writer(log.reopen().unwrap())
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let (driver, _sup) = driver(vec![agy_command_mock()]);
    let full = spec_in("antigravity", PermissionMode::FullAccess);
    let (session, mut stream) = open_spec(&driver, full).await.unwrap();
    let events = check_agy_command(&session, &mut stream, "ask-command-inline-token", true).await;
    assert!(events.iter().any(|event| matches!(event, EventKind::ItemUpserted { item }
        if matches!(&item.body, ItemBody::ToolCall(call) if call.input["CommandLine"].as_str().is_some_and(|command| command.contains("synthetic-inline-token"))))));
    assert!(events.iter().all(|event| !matches!(event, EventKind::Notice { notice }
        if notice.code == "permission_auto_approved" && notice.message.contains("synthetic-inline-token"))));
    driver.shutdown().await;
    let diagnostics = log_text(&log);
    assert!(diagnostics.contains("ACP agent initialized"));
    assert!(!diagnostics.contains("synthetic-inline-token"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_allows_duplicate_argument_keys_on_the_wire() {
    let replay = tempfile::NamedTempFile::new().unwrap();
    let log = tempfile::NamedTempFile::new().unwrap();
    let script = std::fs::read_to_string(AGY_TURN).unwrap();
    let duplicate = r#""args":{"Path":"/unused","Content":"hi\n","Path":"/work/cwd/probe.txt"}"#;
    let script = script
        .lines()
        .map(|line| {
            if line.contains(r#""method":"session/request_permission""#) {
                line.replacen(
                    r#""args":{"Content":"hi\n","Path":"/work/cwd/probe.txt"}"#,
                    duplicate,
                    1,
                )
            } else {
                line.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(script.lines().any(|line| line.contains(duplicate)));
    std::fs::write(replay.path(), script).unwrap();
    let agent = agy_replay(&log).env("MOCK_REPLAY", replay.path().display().to_string());
    let (driver, _sup) = driver(vec![agent]);
    let (session, mut stream) = open_spec(&driver, agy_spec(PermissionMode::FullAccess))
        .await
        .unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text("create probe.txt"))
        .await
        .unwrap();
    let events = agy_turn_without_approval(&mut stream).await;
    assert_eq!(outcome(&events), &TurnOutcome::Completed);
    let log = agy_log(&log);
    assert!(
        log.lines()
            .any(|line| line.starts_with("client-response ")
                && line.contains(r#""optionId":"allow""#))
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_ask_still_asks_the_person() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![agy_replay(&log)]);
    let (session, mut stream) = open_spec(&driver, agy_spec(PermissionMode::Ask))
        .await
        .expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("create probe.txt"))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    let ids: Vec<&str> = request.options.iter().map(|o| o.id.as_str()).collect();
    assert_eq!(ids, ["allow", "deny"]);
    // Nothing was answered before the person decided.
    assert!(!agy_log(&log).contains("client-response"));
    session
        .respond(
            request.id,
            Decision::Selected {
                option: "allow".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert!(agy_log(&log).contains(r#""optionId":"allow""#));
    driver.shutdown().await;
}

// A recorded `agy acp` 1.5.13 resume (`tests/fixtures/agy-1.5.13-resume.jsonl`,
// scrubbed, no prompt): `session/list`, `session/resume` (back on the default
// `gemini-4-neon` / `high`), the model set to `gemini-3.8-flash` (whose
// `thought_level` then lists no `xhigh`), then the effort set to `low`.
const AGY_RESUME: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/agy-1.5.13-resume.jsonl"
);

fn agy_resuming(
    log: &tempfile::NamedTempFile,
    id: &str,
    effort: &str,
    routed: bool,
) -> (AcpAgentConfig, SessionSpec) {
    let agent = AcpAgentConfig::antigravity(
        MOCK,
        std::path::Path::new("/nonexistent-fleet-home"),
        "/nonexistent-agy-home",
        routed.then_some("/nonexistent-routed-agy-home"),
        false,
    );
    let mut spec = agy_spec(PermissionMode::Ask);
    spec.env.extend([
        ("MOCK_REPLAY".into(), Some(AGY_RESUME.into())),
        ("MOCK_LOG".into(), Some(log.path().display().to_string())),
    ]);
    if routed {
        spec.endpoint = Some(ResolvedEndpoint {
            api: EndpointApi::Gemini,
            ..endpoint("http://127.0.0.1:9/r/synthetic")
        });
        spec.endpoint_id = Some(fleet_core::EndpointId::new());
    }
    spec.reasoning_effort = Some(effort.into());
    spec.resume = Some(NativeRef {
        id: Some(id.to_owned()),
        extra: serde_json::json!({ "prompted": true }),
    });
    (agent, spec)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_resume_of_an_unknown_session_fails_the_open() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (agent, spec) = agy_resuming(&log, "agy-gone-session", "low", false);
    let (driver, _sup) = driver(vec![agent]);
    // `agy` would load it as an empty session: the list check refuses it
    // before any `session/resume` (the strict replay refuses one).
    let error = open_spec(&driver, spec).await.expect_err("unknown id");
    assert!(
        matches!(&error, HarnessError::Protocol(m) if m.contains("session/list") && !m.contains("gone")),
        "{error:?}"
    );
    driver.shutdown().await;
    agy_log(&log);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_a_resumed_session_is_confirmed_before_its_prompt() {
    // The resume reset `agy` to `gemini-4-neon` / `high`. Before the prompt
    // fleet sets `gemini-3.8-flash`, then `low`, and reads both replies (the
    // strict replay checks those requests, in that order).
    let log = tempfile::NamedTempFile::new().unwrap();
    let (agent, spec) = agy_resuming(&log, "agy-replay-session", "low", false);
    let (driver, _sup) = driver(vec![agent]);
    let (session, _stream) = open_spec(&driver, spec).await.expect("open");
    session
        .start_turn(TurnId::new(), TurnInput::text("hi"))
        .await
        .expect("confirmed");
    // Each model keeps its own efforts (from the reply's `models` pairs).
    let efforts = |id: &str, models: &[fleet_core::capabilities::ModelInfo]| {
        let model = models.iter().find(|m| m.id == id).expect(id);
        model
            .efforts
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    };
    let models = driver.models(Some("antigravity")).await;
    assert_eq!(
        efforts("gemini-3.8-flash", &models),
        ["low", "medium", "high"]
    );
    assert_eq!(
        efforts("gemini-4-neon", &models),
        ["low", "medium", "high", "xhigh"]
    );
    assert_eq!(
        efforts("gemini-4-argon", &models),
        ["low", "medium", "high"]
    );
    assert_eq!(
        efforts("gemini-pro-orchestrator-neon", &models),
        Vec::<String>::new()
    );
    driver.shutdown().await;
    agy_log(&log);

    // `xhigh`: after the model reply Flash does not offer it, so nothing is
    // sent for it, the prompt is refused, and the model fault holds.
    let log = tempfile::NamedTempFile::new().unwrap();
    let (agent, spec) = agy_resuming(&log, "agy-replay-session", "xhigh", true);
    let (driver, _sup) = driver_with(vec![agent], |c| c);
    let (session, mut stream) = open_spec(&driver, spec).await.expect("open");
    let refused = session
        .start_turn(TurnId::new(), TurnInput::text("hi"))
        .await
        .expect_err("refused");
    assert!(
        matches!(&refused, HarnessError::Unavailable(m) if m.contains("offers no reasoning effort `xhigh`")),
        "{refused:?}"
    );
    assert_eq!(
        model_fault(&mut stream).await,
        (true, Some("gemini-3.8-flash".into()))
    );
    driver.shutdown().await;
    agy_log(&log);
}

// The `antigravity` preset's limit stops, against
// `tests/fixtures/agy-1.5.13-limits.jsonl`: the open of the turn fixture,
// then limit turns. 1: agy#1684's recorded 1.5.13 wire (a `⚠` 429 chunk, then
// `end_turn`). 2: live P9 (research 9.2), a CLIProxyAPI-shaped 429 body in
// the `end_turn` text. 3: a `session/prompt` error (agy changelog 1.5.9)
// with agy#1660's text. 4: agy#1485's 404 stop. 5 and 6 (made, not
// recorded): an ordinary answer that mentions a 429, and agy's stop line in
// a turn that reports usage. The remaining turns reconstruct a standalone
// quota message from the transcript and vary its envelope and turn shape.

const AGY_LIMITS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/agy-1.5.13-limits.jsonl"
);

/// The `rate_limited` notice of a turn, as `(window, kind, seconds to reset)`.
fn limit_of(events: &[EventKind]) -> Option<(String, Option<UsageLimitKind>, Option<i64>)> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .cast_signed();
    events.iter().find_map(|e| match e {
        EventKind::Notice { notice } if notice.code == "rate_limited" => {
            assert_eq!(notice.severity, Severity::Error);
            let limit = notice.limit.as_ref().expect("limit");
            assert_eq!(limit.percent, Some(100));
            Some((
                limit.window.to_string(),
                limit.kind,
                limit.resets_at.map(|at| at - now),
            ))
        }
        _ => None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_limit_stops_require_a_structured_error_or_a_standalone_quota_notice() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut agent = AcpAgentConfig::antigravity(
        MOCK,
        std::path::Path::new("/nonexistent-fleet-home"),
        "/nonexistent-agy-home",
        None,
        false,
    )
    .env("MOCK_REPLAY", AGY_LIMITS)
    .env("MOCK_LOG", log.path().display().to_string());
    // The recorded limit turns carry no model request: the limit mechanics
    // run without the model guard (which confirms the model per prompt).
    agent.require_model = false;
    let (driver, _sup) = driver_with(vec![agent], |config| {
        config.cancel_grace(Duration::from_millis(50))
    });
    let (session, mut stream) = open_spec(&driver, agy_spec(PermissionMode::Ask))
        .await
        .expect("open");
    // The plan tier of `session/new`, without its upgrade link.
    let plan = loop {
        if let HarnessEvent::Capabilities(caps) = recv(&mut stream).await {
            break caps.account_plan;
        }
    };
    assert_eq!(
        plan,
        Some(Box::new(fleet_core::AccountPlan {
            name: "Plan Tier".into(),
            id: "tier-id".into(),
        }))
    );
    // A reset this many seconds ahead, give or take the test's run time.
    let near = |got: Option<i64>, want: i64| got.is_some_and(|s| (want - 30..=want).contains(&s));

    // Assistant text that looks like agy's limit warning: a completed turn
    // with the text in the transcript, and no usage-limit stop.
    for warning in ["⚠ RESOURCE_EXHAUSTED", "⚠ agent executor error"] {
        let events = run_turn(&session, &mut stream, "hi").await;
        assert_eq!(*outcome(&events), TurnOutcome::Completed, "{warning}");
        assert_eq!(limit_of(&events), None, "{warning}");
        assert!(
            assistant_texts(&events)
                .last()
                .is_some_and(|t| t.contains(warning))
        );
    }

    let events = run_turn(&session, &mut stream, "hi").await;
    assert!(
        matches!(outcome(&events), TurnOutcome::Failed { message, .. } if message.starts_with("session/prompt failed:")),
        "{events:?}"
    );
    let (window, kind, reset) = limit_of(&events).expect("limit");
    assert_eq!(
        (window.as_str(), kind),
        ("usage", Some(UsageLimitKind::Account))
    );
    assert!(near(reset, 7029), "{reset:?}");

    for prompt in 8..=20 {
        let events = run_turn(&session, &mut stream, "hi").await;
        let seconds = match prompt {
            11 => 418_626,
            20 => 691_200,
            _ => {
                assert_eq!(*outcome(&events), TurnOutcome::Completed, "prompt {prompt}");
                assert_eq!(limit_of(&events), None, "prompt {prompt}");
                continue;
            }
        };
        assert_eq!(
            outcome(&events).describe(),
            "failed: Usage-limit stop detected from assistant text"
        );
        let (window, kind, reset) = limit_of(&events).expect("quota notice");
        assert_eq!(window, "usage");
        assert_eq!(kind, Some(UsageLimitKind::Account));
        assert!(near(reset, seconds), "{reset:?}");
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, EventKind::Notice { notice } if notice.code == "rate_limited"))
                .count(),
            1
        );
    }
    phase04_leave_prompts_unanswered(&session, &mut stream, 1).await;
    let overlapping = run_turn(&session, &mut stream, "hi").await;
    assert_eq!(*outcome(&overlapping), TurnOutcome::Completed);
    assert_eq!(limit_of(&overlapping), None);
    let isolated = run_turn(&session, &mut stream, "hi").await;
    assert!(matches!(outcome(&isolated), TurnOutcome::Failed { .. }));
    assert!(limit_of(&isolated).is_some());
    agy_log(&log);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_compaction_429_is_not_a_usage_limit_notice() {
    let (driver, _sup) = driver(vec![phase04_agent().env("MOCK_COMPACT_429", "1")]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    assert!(report_names(&next_report(&mut stream).await).contains(&"compact"));
    session.compact(TurnId::new(), None).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(matches!(outcome(&events), TurnOutcome::Failed { .. }));
    assert_eq!(limit_of(&events), None);
    driver.shutdown().await;
}

/// A `full_access_on_ask` mock agent with the given modes, starting in the
/// first one.
fn on_ask_agent(modes: &str, extra: &[(&str, &str)]) -> AcpAgentConfig {
    let start = modes.split(',').next().unwrap_or_default();
    let mut agent = mock("onask")
        .env("MOCK_MODES", "1")
        .env("MOCK_MODE_IDS", modes)
        .env("MOCK_START_MODE", start);
    for (key, value) in extra {
        agent = agent.env(*key, *value);
    }
    agent.full_access_on_ask = true;
    agent.permission_modes = vec![PermissionMode::Ask, PermissionMode::FullAccess];
    agent
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_access_on_ask_fails_to_open_off_the_ask_mode() {
    // `FullAccess` relies on the agent asking (the daemon answers): a session
    // the agent would run in another mode must not open.
    for (modes, extra) in [
        ("acceptEdits,plan", &[][..]),
        ("plan,default", &[("MOCK_SET_MODE_FAILS", "1")][..]),
        // No modes at all.
        ("", &[("MOCK_MODES", "0")][..]),
    ] {
        let (driver, _sup) = driver(vec![on_ask_agent(modes, extra)]);
        let mut full = spec("onask");
        full.permission_mode = PermissionMode::FullAccess;
        let result = open_spec(&driver, full).await;
        assert!(
            result.is_err(),
            "{modes}: FullAccess opened off the Ask mode"
        );
        driver.shutdown().await;
    }
}

/// The `PermissionMode` reports of one turn, in order.
async fn turn_mode_reports(
    session: &Session,
    stream: &mut EventStream,
    prompt: &str,
) -> Vec<PermissionMode> {
    session
        .start_turn(TurnId::new(), TurnInput::text(prompt))
        .await
        .unwrap();
    let mut modes = Vec::new();
    loop {
        match recv(stream).await {
            HarnessEvent::PermissionMode(mode) => modes.push(mode),
            HarnessEvent::Event(EventKind::TurnEnded { .. }) => return modes,
            HarnessEvent::Exited { error } => panic!("exited: {error:?}"),
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_access_on_ask_mode_reports_fail_closed() {
    // The agent has no full-access mode: an unknown or a native full-access
    // report never reaches the daemon as `FullAccess` (which would restore
    // its approvals), and lowers a session above `Ask` to `Ask`.
    for (mode, switch_to, expected) in [
        (
            PermissionMode::FullAccess,
            "weird",
            vec![PermissionMode::Ask],
        ),
        (
            PermissionMode::FullAccess,
            "bypassPermissions",
            vec![PermissionMode::Ask],
        ),
        (PermissionMode::Ask, "bypassPermissions", vec![]),
        (PermissionMode::Ask, "weird", vec![]),
        // Its Ask mode is where FullAccess runs; a real switch is reported.
        (PermissionMode::FullAccess, "default", vec![]),
        (
            PermissionMode::FullAccess,
            "plan",
            vec![PermissionMode::Plan],
        ),
    ] {
        let agent = on_ask_agent("default,plan", &[("MOCK_SWITCH_TO", switch_to)]);
        let (driver, _sup) = driver(vec![agent]);
        let mut s = spec("onask");
        s.permission_mode = mode;
        let (session, mut stream) = open_spec(&driver, s).await.expect("open");
        let reports = turn_mode_reports(&session, &mut stream, "modeswitch").await;
        assert_eq!(reports, expected, "{mode:?} -> {switch_to}");
        driver.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mode_config_option_reply_must_show_the_switch() {
    // The mode as a config option: the `set_config_option` reply lists every
    // option, and a reply that still shows the old mode is a failed switch.
    // So is a reply without the mode option, or with it as another type.
    for (reply, opens) in [
        (Some(("MOCK_CONFIG_MODE_STUCK", "1")), false),
        (Some(("MOCK_CONFIG_MODE_REPLY", "missing")), false),
        (Some(("MOCK_CONFIG_MODE_REPLY", "boolean")), false),
        (None, true),
    ] {
        let mut extra = vec![("MOCK_MODES", "0"), ("MOCK_CONFIG_MODES", "1")];
        extra.extend(reply);
        let (driver, _sup) = driver(vec![on_ask_agent("plan,default", &extra)]);
        let mut full = spec("onask");
        full.permission_mode = PermissionMode::FullAccess;
        let result = open_spec(&driver, full).await;
        assert_eq!(result.is_ok(), opens, "{reply:?}: {:?}", result.err());
        driver.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_switch_never_restores_full_access() {
    // The agent reported its native full-access id (cached as its current
    // mode); a later switch fails and rolls back to it. The rollback report
    // uses the same fail-closed rule: never `FullAccess`.
    for target in [PermissionMode::Ask, PermissionMode::Plan] {
        let agent = on_ask_agent(
            "default,plan,bypassPermissions",
            &[
                ("MOCK_SWITCH_TO", "bypassPermissions"),
                ("MOCK_SET_MODE_FAILS", "1"),
            ],
        );
        let (driver, _sup) = driver(vec![agent]);
        let mut s = spec("onask");
        s.permission_mode = PermissionMode::FullAccess;
        let (session, mut stream) = open_spec(&driver, s).await.expect("open");
        let reports = turn_mode_reports(&session, &mut stream, "modeswitch").await;
        assert_eq!(reports, [PermissionMode::Ask]);

        // The switch fails: the edit is refused, never reported done.
        let refused = session.set_permission_mode(target).await;
        assert!(
            matches!(refused, Err(HarnessError::Protocol(_))),
            "{refused:?}"
        );
        let mut reports = Vec::new();
        loop {
            match recv(&mut stream).await {
                HarnessEvent::PermissionMode(mode) => reports.push(mode),
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.code == "permission_mode_failed" =>
                {
                    break;
                }
                HarnessEvent::Exited { error } => panic!("exited: {error:?}"),
                _ => {}
            }
        }
        // The rollback's report follows the notice: collect a while longer.
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(300), stream.recv()).await
        {
            if let HarnessEvent::PermissionMode(mode) = event {
                reports.push(mode);
            }
        }
        assert_eq!(reports, Vec::<PermissionMode>::new(), "{target:?}");
        driver.shutdown().await;
    }
}

/// The append goes on `session/new` as `_meta.<key>.systemPrompt.append` for an
/// agent that advertises the key, and not on a restore (`agy` keeps the first
/// one and ignores a new one).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn system_prompt_append_goes_on_new_sessions_of_an_advertising_agent() {
    let (driver, _sup) = driver(vec![mock("sp").env("MOCK_SYSTEM_PROMPT", "1")]);
    // No preset declares it: it is learned from the agent's `initialize`.
    assert!(!driver.capabilities(Some("sp")).system_prompt);
    let mut s = spec("sp");
    s.system_prompt_append = Some("Be brief.".into());
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "meta").await;
    assert_eq!(event_warnings(&events), Vec::<String>::new());
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    assert_eq!(
        reported,
        serde_json::json!({"antigravity": {"systemPrompt": {"append": "Be brief."}}})
    );
    assert!(driver.capabilities(Some("sp")).system_prompt);

    let mut s = resuming("sp", "earlier-session");
    s.system_prompt_append = Some("Be brief.".into());
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "meta").await;
    assert_eq!(event_warnings(&events), Vec::<String>::new());
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    assert!(reported.is_null(), "a restore sent {reported}");
    driver.shutdown().await;

    // An oversized vendor key is not kept: the agent counts as not
    // advertising it.
    let long = "k".repeat(65);
    let (driver, _sup) = new_driver(vec![
        mock("long")
            .env("MOCK_SYSTEM_PROMPT", "1")
            .env("MOCK_SYSTEM_PROMPT_KEY", long.as_str()),
    ]);
    let (_session, _stream) = open_spec(&driver, spec("long")).await.unwrap();
    assert!(driver.advertised_caps("long").is_some());
    assert!(!driver.capabilities(Some("long")).system_prompt);
    driver.shutdown().await;

    // An agent that does not advertise it: a warning, no `_meta`, and its
    // learned capabilities still say no.
    let (driver, _sup) = new_driver(vec![mock("plain")]);
    let mut s = spec("plain");
    s.system_prompt_append = Some("Be brief.".into());
    let (session, mut stream) = open_spec(&driver, s).await.unwrap();
    let events = run_turn(&session, &mut stream, "meta").await;
    assert_eq!(event_warnings(&events), ["system_prompt_unsupported"]);
    let reported: serde_json::Value =
        serde_json::from_str(&assistant_texts(&events).pop().unwrap()).unwrap();
    assert!(reported.is_null(), "a plain agent got {reported}");
    assert!(driver.advertised_caps("plain").is_some());
    assert!(!driver.capabilities(Some("plain")).system_prompt);
    driver.shutdown().await;
}
