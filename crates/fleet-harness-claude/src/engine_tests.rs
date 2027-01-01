//! Engine tests: the protocol engine driven over `tokio::io::duplex` by a
//! scripted fake CLI, replaying scrubbed captures from `tests/fixtures`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::background::{BackgroundKind, BackgroundTask};
use fleet_core::commands::{CommandKind, CommandReport, CommandSyntax, MAX_COMMANDS};
use fleet_core::event::{
    ApprovalSubject, Decision, DecisionEffect, EventKind, ItemBody, Provenance, Role, Severity,
    ToolKind, ToolStatus, TurnInput, TurnOutcome,
};
use fleet_core::model::{NativeRef, PermissionMode, UsageLimitKind};
use fleet_core::{SessionId, TurnId};
use fleet_harness::managed_mcp::{MANAGED_STDIO_UNAVAILABLE, MAX_MANAGED_MCP_LINE, ManagedMcp};
use fleet_harness::sink::{EventStream, channel};
use fleet_harness::{
    CloseMode, HarnessError, HarnessEvent, HarnessSession, ToolDef, ToolHost, ToolOutput,
};
use futures::FutureExt as _;
use serde_json::{Value, json};
use tokio::io::{AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::{Barrier, mpsc};

use crate::engine::{self, Limits, NoProcess, Params, ProcessControl, Reaped};
use crate::framing::LineReader;
use crate::session::ClaudeSession;
use crate::shared::Shared;

const T: Duration = Duration::from_secs(5);

const RUNNING: &str = r#"{"type":"system","subtype":"session_state_changed","state":"running"}"#;
const IDLE: &str = r#"{"type":"system","subtype":"session_state_changed","state":"idle"}"#;
const RESULT_OK: &str = r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","total_cost_usd":0.001,"usage":{"input_tokens":1,"output_tokens":1}}"#;

fn fixture(name: &str) -> Vec<String> {
    let path = format!(
        "{}/tests/fixtures/{name}.ndjson",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn json_of(line: &str) -> Value {
    serde_json::from_str(line).unwrap()
}

/// The `request_id` of the first `control_request` in `lines`.
fn control_request_id(lines: &[String]) -> String {
    lines
        .iter()
        .map(|l| json_of(l))
        .find(|v| v["type"] == "control_request")
        .and_then(|v| v["request_id"].as_str().map(str::to_owned))
        .unwrap()
}

// ----- rig -----------------------------------------------------------------

struct Cli {
    rd: LineReader<ReadHalf<DuplexStream>>,
    wr: WriteHalf<DuplexStream>,
}

impl Cli {
    async fn recv(&mut self) -> Value {
        let line = tokio::time::timeout(T, self.rd.next_line())
            .await
            .expect("timed out waiting for a line from the engine")
            .unwrap()
            .expect("engine closed stdin");
        serde_json::from_slice(&line).unwrap()
    }

    /// Next line, or `None` after `wait` of silence / on stdin EOF.
    async fn recv_within(&mut self, wait: Duration) -> Option<Value> {
        match tokio::time::timeout(wait, self.rd.next_line()).await {
            Ok(Ok(Some(line))) => Some(serde_json::from_slice(&line).unwrap()),
            _ => None,
        }
    }

    async fn send(&mut self, line: &str) {
        self.wr.write_all(line.as_bytes()).await.unwrap();
        self.wr.write_all(b"\n").await.unwrap();
    }

    async fn send_all(&mut self, lines: &[String]) {
        for line in lines {
            self.send(line).await;
        }
    }

    async fn send_fixture(&mut self, name: &str) {
        self.send_all(&fixture(name)).await;
    }

    /// Replies success to the control request `req` with `response`.
    async fn ack(&mut self, req: &Value, response: Value) {
        self.send(
            &json!({"type": "control_response", "response": {
                "subtype": "success", "request_id": req["request_id"], "response": response
            }})
            .to_string(),
        )
        .await;
    }

    /// Ends stdout (the process exited).
    async fn exit(&mut self) {
        self.wr.shutdown().await.unwrap();
    }

    /// Waits until the engine closed the CLI's stdin (it began a close),
    /// skipping lines it wrote before.
    async fn stdin_closed(&mut self) {
        loop {
            match tokio::time::timeout(T, self.rd.next_line())
                .await
                .expect("timed out waiting for the engine to close stdin")
            {
                Ok(None) => return,
                Ok(Some(line)) => self.rd.recycle(line),
                Err(error) => panic!("reading the engine's stdin failed: {error}"),
            }
        }
    }
}

struct Events(EventStream);

impl Events {
    async fn next(&mut self) -> HarnessEvent {
        tokio::time::timeout(T, self.0.recv())
            .await
            .expect("timed out waiting for an event")
            .expect("event stream ended")
    }

    /// Events up to and including the first one `done` accepts.
    async fn until(&mut self, done: impl Fn(&HarnessEvent) -> bool) -> Vec<HarnessEvent> {
        let mut out = Vec::new();
        loop {
            let ev = self.next().await;
            let stop = done(&ev);
            out.push(ev);
            if stop {
                return out;
            }
        }
    }

    async fn until_turn_end(&mut self) -> Vec<HarnessEvent> {
        self.until(is_turn_ended).await
    }

    async fn until_approval(&mut self) -> (Vec<HarnessEvent>, fleet_core::event::ApprovalRequest) {
        let evs = self
            .until(|e| matches!(e, HarnessEvent::Event(EventKind::ApprovalRequested { .. })))
            .await;
        let Some(HarnessEvent::Event(EventKind::ApprovalRequested { request })) =
            evs.last().cloned()
        else {
            unreachable!()
        };
        (evs, request)
    }

    /// No further event within `wait`.
    async fn assert_quiet(&mut self, wait: Duration) {
        if let Ok(Some(ev)) = tokio::time::timeout(wait, self.0.recv()).await {
            panic!("unexpected event: {ev:?}");
        }
    }
}

fn is_turn_ended(e: &HarnessEvent) -> bool {
    ended_turn(e).is_some()
}

fn ended_turn(event: &HarnessEvent) -> Option<TurnId> {
    match event {
        HarnessEvent::Event(EventKind::TurnEnded { turn, .. })
        | HarnessEvent::LocalTurnEnd { turn, .. } => Some(*turn),
        _ => None,
    }
}

fn kinds(events: &[HarnessEvent]) -> Vec<&EventKind> {
    events
        .iter()
        .filter_map(|e| match e {
            HarnessEvent::Event(k) => Some(k),
            _ => None,
        })
        .collect()
}

fn turn_ends(events: &[HarnessEvent]) -> Vec<&TurnOutcome> {
    events
        .iter()
        .filter_map(|event| match event {
            HarnessEvent::Event(EventKind::TurnEnded { outcome, .. })
            | HarnessEvent::LocalTurnEnd { outcome, .. } => Some(outcome),
            _ => None,
        })
        .collect()
}

/// Compact description of an event for order assertions.
fn tag(e: &HarnessEvent) -> String {
    match e {
        HarnessEvent::NativeRef(_) => "native_ref".into(),
        HarnessEvent::Capabilities(_) => "capabilities".into(),
        HarnessEvent::PermissionMode(m) => format!("mode:{m:?}").to_lowercase(),
        HarnessEvent::Commands(c) => format!("commands:{}", c.commands.len()),
        HarnessEvent::BackgroundWork { tasks, .. } => format!("background:{}", tasks.len()),
        HarnessEvent::AutomaticWithdrawn { at_open } => format!("withdrawn:{at_open}"),
        HarnessEvent::ModelFault { standing, .. } => format!("model_fault:{standing}"),
        HarnessEvent::RetryHint { status } => format!("retry_hint:{status}"),
        HarnessEvent::CapacityHint { turn } => format!("capacity_hint:{turn}"),
        HarnessEvent::SteerEcho { .. } => "steer_echo".into(),
        HarnessEvent::InputSettled { item, .. } => format!("settled:{}", item.is_some()),
        HarnessEvent::InputDeliveryUnknown { .. } => "input_delivery_unknown".into(),
        HarnessEvent::HistoryTurnClosed(_) => "history_turn_closed".into(),
        HarnessEvent::ToolApprovalDisplay(_) | HarnessEvent::ToolWithApprovalDisplay { .. } => {
            "tool_approval_display".into()
        }
        HarnessEvent::LocalTurnEnd { outcome, .. }
        | HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) => {
            format!("turn_ended:{outcome:?}")
                .split(['{', ' '])
                .next()
                .unwrap_or("")
                .to_owned()
        }
        HarnessEvent::Exited { error } => format!("exited:{}", error.is_some()),
        HarnessEvent::UnconfirmedExit { error } => format!("unconfirmed_exit:{}", error.is_some()),
        HarnessEvent::Event(k) => match k {
            EventKind::TurnStarted { .. } => "turn_started".into(),
            EventKind::TurnEnded { .. } => unreachable!("handled with local turn ends"),
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::Message { role, .. } => format!("item:message:{role:?}").to_lowercase(),
                ItemBody::Reasoning { .. } => "item:reasoning".into(),
                ItemBody::ToolCall(c) => format!("item:tool:{:?}", c.status).to_lowercase(),
                ItemBody::Plan { .. } => "item:plan".into(),
                ItemBody::Notice(notice) => format!("item:notice:{}", notice.code),
                // Adapters never write these rows: the daemon does.
                ItemBody::TurnEnd(_)
                | ItemBody::FocusedResponse { .. }
                | ItemBody::SessionCreated { .. }
                | ItemBody::SessionLabels { .. }
                | ItemBody::SessionState { .. }
                | ItemBody::AccountTransition(_)
                | ItemBody::HarnessTransition(_) => unreachable!("daemon-written item"),
            },
            EventKind::ItemDelta { .. } => "delta".into(),
            EventKind::ApprovalRequested { .. } => "approval_requested".into(),
            EventKind::ApprovalResolved { .. } => "approval_resolved".into(),
            EventKind::Notice { notice } => format!("notice:{}", notice.code),
            EventKind::State { .. } => "state".into(),
            EventKind::Usage { .. } => "usage".into(),
            EventKind::ChildLinked { .. } => "child".into(),
        },
    }
}

fn tags(events: &[HarnessEvent]) -> Vec<String> {
    events.iter().map(tag).collect()
}

struct RigOptions {
    delegate: bool,
    tools: Option<Arc<dyn ToolHost>>,
    managed: Option<Arc<ManagedMcp>>,
    limits: Limits,
    fresh: bool,
    native_extra: Value,
    mode: PermissionMode,
    allow_full: bool,
    sink_capacity: usize,
    /// The CLI pipe's buffer: small, so that the writer blocks on purpose.
    cli_buffer: usize,
    /// The engine's writer queue, when not the default.
    out_capacity: Option<usize>,
    /// A process whose exit is never confirmed (see [`UnreapedProcess`]).
    unreaped: bool,
}

/// A [`ProcessControl`] whose exit is never confirmed: as a process that a
/// kill was asked for and that did not exit in time. It sends no signal.
#[derive(Debug)]
struct UnreapedProcess;

#[async_trait]
impl ProcessControl for UnreapedProcess {
    fn begin_shutdown(&self) {}
    fn kill(&self) {}
    fn reap_confirmed(&self) -> bool {
        false
    }
    async fn reaped(&self) -> Reaped {
        Reaped {
            detail: "did not exit; kill asked for, exit not seen".to_owned(),
            exited: false,
        }
    }
}

impl Default for RigOptions {
    fn default() -> Self {
        Self {
            delegate: false,
            tools: None,
            managed: None,
            limits: Limits {
                max_line_bytes: 64 * 1024 * 1024,
                startup_timeout: Duration::from_secs(5),
                control_timeout: Duration::from_secs(5),
                interrupt_timeout: Duration::from_secs(5),
                shutdown_budget: Duration::from_secs(1),
            },
            fresh: true,
            native_extra: Value::Null,
            mode: PermissionMode::Ask,
            allow_full: false,
            sink_capacity: 4096,
            cli_buffer: 8 * 1024 * 1024,
            out_capacity: None,
            unreaped: false,
        }
    }
}

struct Rig {
    session: Arc<ClaudeSession>,
    events: Events,
    cli: Cli,
    /// Where the engine files the models of the `initialize` answer.
    models: crate::catalog::ModelCache,
    /// The engine's shared state (the running turn, the compaction state).
    shared: Arc<Shared>,
}

fn rig(opts: RigOptions) -> Rig {
    let (engine_side, cli_side) = tokio::io::duplex(opts.cli_buffer);
    engine::OUT_CAPACITY_FOR_TEST.set(opts.out_capacity);
    let (er, ew) = tokio::io::split(engine_side);
    let (cr, cw) = tokio::io::split(cli_side);
    let (sink, stream) = channel(opts.sink_capacity);
    let shared = Arc::new(Shared::new(
        SessionId::new(),
        NativeRef {
            id: Some("00000000-0000-4000-8000-0000000000aa".into()),
            extra: opts.native_extra,
        },
        opts.mode,
        opts.allow_full,
    ));
    let models = crate::catalog::ModelCache::default();
    let link = engine::spawn(
        er,
        ew,
        Params {
            build_check: None,
            delegate: opts.delegate,
            shared: Arc::clone(&shared),
            sink,
            tools: opts.tools,
            managed: opts.managed,
            proc: if opts.unreaped {
                Arc::new(UnreapedProcess)
            } else {
                Arc::new(NoProcess)
            },
            limits: opts.limits,
            fresh: opts.fresh,
            on_exit: Box::new(|| {}),
            models: models.clone(),
        },
    );
    Rig {
        models,
        shared,
        session: Arc::new(ClaudeSession::new(
            link,
            opts.limits.shutdown_budget,
            crate::session::LoadedPlugins::default(),
        )),
        events: Events(stream),
        cli: Cli {
            rd: LineReader::new(cr, 64 * 1024 * 1024),
            wr: cw,
        },
    }
}

#[tokio::test]
async fn managed_dispatch_replies_to_rejections_and_cancels_at_capacity() {
    use tokio::sync::Notify;

    #[derive(Default)]
    struct HeldTool {
        entered: Notify,
        release: Notify,
    }
    #[async_trait]
    impl ToolHost for HeldTool {
        fn tools(&self) -> Vec<ToolDef> {
            Vec::new()
        }
        async fn call(&self, _: fleet_harness::ToolCallCtx, _: &str, _: Value) -> ToolOutput {
            self.entered.notify_one();
            self.release.notified().await;
            ToolOutput::ok("held")
        }
    }
    let builtin = Arc::new(HeldTool::default());
    let (sender, mut requests) = mpsc::channel(17);
    let managed = Arc::new(ManagedMcp {
        servers: vec![("managed".into(), sender)],
        notifications: parking_lot::Mutex::new(None),
        cancel: tokio_util::sync::CancellationToken::new(),
    });
    let mut rig = rig(RigOptions {
        managed: Some(managed.clone()),
        tools: Some(builtin.clone()),
        ..RigOptions::default()
    });
    let (initialize, open) = begin_append_initialize(&mut rig).await;
    assert_eq!(
        initialize["request"]["sdkMcpServers"],
        json!(["fleet", "managed"])
    );
    let cli = &mut rig.cli;
    let frame = |id: &str, server: &str, message: Value| {
        json!({
            "type":"control_request","request_id":id,
            "request":{"subtype":"mcp_message","server_name":server,"message":message}
        })
        .to_string()
    };
    let call = json!({"jsonrpc":"2.0","id":1,"method":"ping"});
    let ask = |id: &str, message: Value| frame(id, "managed", message);
    let oversized =
        json!({"jsonrpc":"2.0","id":1,"method":"ping","params":"x".repeat(MAX_MANAGED_MCP_LINE)});
    cli.send(&ask("oversized", oversized)).await;
    for id in [0, 0].into_iter().chain(1..16) {
        cli.send(&ask(&id.to_string(), call.clone())).await;
    }
    cli.send(&ask("extra", call.clone())).await;
    let tool = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"held"}});
    cli.send(&frame("builtin", "fleet", tool)).await;
    tokio::time::timeout(T, builtin.entered.notified())
        .await
        .unwrap();
    cli.send(&ask("builtin", call.clone())).await;
    let cancel =
        json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}});
    cli.send(&ask("cancel", cancel.clone())).await;
    cli.send(&frame("barrier", "unknown", call.clone())).await;
    for id in ["oversized", "0", "extra", "builtin"] {
        let response = cli.recv().await["response"].take();
        assert_eq!(response["request_id"], id);
        assert_eq!(response["error"], MANAGED_STDIO_UNAVAILABLE);
    }
    assert_eq!(cli.recv().await["response"]["request_id"], "barrier");
    let _held: Vec<_> = (0..16).map(|_| requests.try_recv().unwrap()).collect();
    let forwarded = requests.try_recv().unwrap();
    assert_eq!(forwarded.message, cancel);
    let ack = json!({"jsonrpc":"2.0","result":{}});
    forwarded.reply.send(ack.clone()).unwrap();
    let response = cli.recv().await["response"].take();
    assert_eq!(response["response"]["mcp_response"], ack);
    managed.cancel.cancel();
    cli.send(&ask("closed", call)).await;
    let closed = cli.recv().await;
    assert_eq!(closed["response"]["request_id"], "closed");
    assert_eq!(closed["response"]["error"], MANAGED_STDIO_UNAVAILABLE);
    builtin.release.notify_one();
    assert_eq!(cli.recv().await["response"]["request_id"], "builtin");
    cli.ack(&initialize, json!({})).await;
    open.await.unwrap().unwrap();
}

#[tokio::test]
async fn gate230_closed_command_queue_proves_no_turn_submitted() {
    let mut rig = rig(RigOptions::default());
    let (sender, mailbox) = mpsc::channel(1);
    drop(mailbox);
    let session = Arc::get_mut(&mut rig.session).unwrap();
    let _original = session.replace_test_mailbox(sender);
    let error = session
        .start_turn_checked(TurnId::new(), TurnInput::text("not sent"), None)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, HarnessError::NotDispatched(cause) if matches!(**cause, HarnessError::Closed)),
        "{error:?}"
    );
    let (sender, mut mailbox) = mpsc::channel(1);
    let _closed = session.replace_test_mailbox(sender);
    let start = session.start_turn_checked(TurnId::new(), TurnInput::text("not sent"), None);
    let (answer, ()) = tokio::join!(start, async { drop(mailbox.recv().await) });
    assert!(matches!(answer, Err(HarnessError::NotDispatched(_))));
}

impl Rig {
    /// Sends `line` and waits until the engine has handled it: its own count
    /// of handled lines, not a timer, says so.
    async fn send_handled(&mut self, line: &str) {
        use std::sync::atomic::Ordering;
        let before = self.shared.lines_handled.load(Ordering::Acquire);
        self.cli.send(line).await;
        loop {
            let handled = self.shared.line_handled.notified();
            tokio::pin!(handled);
            handled.as_mut().enable();
            if self.shared.lines_handled.load(Ordering::Acquire) > before {
                return;
            }
            tokio::time::timeout(T, handled)
                .await
                .expect("the engine handles the line");
        }
    }

    /// Starts a turn and consumes the user message the engine writes.
    async fn start(&mut self, text: &str) -> (TurnId, Value) {
        let turn = TurnId::new();
        self.session
            .start_turn(turn, TurnInput::text(text))
            .await
            .unwrap();
        let line = self.cli.recv().await;
        (turn, line)
    }
}

struct EchoHost;

#[async_trait]
impl ToolHost for EchoHost {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: "echo".into(),
            description: "Echo back the given text".into(),
            input_schema: json!({
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"]
            }),
        }]
    }

    async fn call(&self, _ctx: fleet_harness::ToolCallCtx, name: &str, args: Value) -> ToolOutput {
        if name == "echo" {
            ToolOutput::ok(format!("echo:{}", args["text"].as_str().unwrap_or("")))
        } else {
            ToolOutput::error(format!("unknown tool {name}"))
        }
    }
}

// ----- tests ---------------------------------------------------------------

#[tokio::test]
async fn initialize_handshake_registers_the_fleet_server() {
    let mut r = rig(RigOptions {
        tools: Some(Arc::new(EchoHost)),
        ..RigOptions::default()
    });
    let session = Arc::clone(&r.session);
    let init = tokio::spawn(async move {
        session
            .link()
            .initialize(Some("-wire marker\nélan".into()))
            .await
    });
    let req = r.cli.recv().await;
    assert_eq!(req["type"], "control_request");
    assert_eq!(
        req["request"],
        json!({"subtype": "initialize", "hooks": null, "sdkMcpServers": ["fleet"],
               "appendSystemPrompt": "-wire marker\nélan"})
    );
    r.cli.ack(&req, json!({"commands": []})).await;
    init.await.unwrap().unwrap();
}

async fn begin_append_initialize(
    rig: &mut Rig,
) -> (Value, tokio::task::JoinHandle<Result<(), HarnessError>>) {
    let session = Arc::clone(&rig.session);
    let open = tokio::spawn(async move { session.link().initialize(Some("append".into())).await });
    (rig.cli.recv().await, open)
}

#[tokio::test]
async fn initialize_without_tools_omits_the_server_list() {
    let mut r = rig(RigOptions::default());
    let session = Arc::clone(&r.session);
    let init = tokio::spawn(async move { session.link().initialize(None).await });
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "initialize", "hooks": null})
    );
    r.cli.ack(&req, json!({})).await;
    init.await.unwrap().unwrap();
}

#[tokio::test]
async fn startup_failure_result_fails_initialize_with_the_cli_error() {
    let mut r = rig(RigOptions::default());
    let session = Arc::clone(&r.session);
    let init = tokio::spawn(async move { session.link().initialize(None).await });
    let _req = r.cli.recv().await;
    r.cli.send_fixture("resume_failure").await;
    let err = init.await.unwrap().unwrap_err();
    assert!(err.conversation_gone(), "{err:?}");
    assert!(
        matches!(&err, HarnessError::Launch { message, .. } if message.contains("No conversation found")),
        "{err:?}"
    );
}

#[tokio::test]
async fn plain_turn_streams_deltas_and_ends_exactly_once() {
    let mut r = rig(RigOptions::default());
    let (turn, user_line) = r.start("Reply with just the word pong").await;
    assert_eq!(
        user_line,
        json!({
            "type": "user",
            "session_id": "",
            "message": {"role": "user", "content": "Reply with just the word pong"},
            "parent_tool_use_id": null
        })
    );
    r.cli.send_fixture("plain_turn").await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(
        tags(&evs),
        [
            "turn_started",
            "item:message:user",
            "native_ref",
            // No `initialize` answer here, so `init`'s `slash_commands`
            // (compact, clear) is the first list there is.
            "commands:2",
            "notice:claude_init",
            // The allowed usage event: a debug notice the daemon reads only to
            // see a window reset (clients never show it).
            "notice:rate_limited",
            "item:message:assistant", // empty, at content_block_start
            // The delta is coalesced by the sink and superseded by the
            // final upsert, which carries the full text.
            "item:message:assistant", // final
            "native_ref",             // allowlisted cumulative accounting baseline
            "turn_ended:Completed",
        ]
    );
    let ks = kinds(&evs);
    assert!(matches!(
        ks[0],
        EventKind::TurnStarted { turn: t, provenance: Provenance::Human } if *t == turn
    ));
    let EventKind::TurnEnded {
        turn: ended, usage, ..
    } = ks.last().unwrap()
    else {
        unreachable!()
    };
    assert_eq!(*ended, turn);
    let usage = usage.as_ref().unwrap();
    assert_eq!(
        (
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens,
            usage.cache_write_tokens
        ),
        (2, 4, 11364, 3517)
    );
    assert_eq!(usage.cost_usd, Some(0.000_944_04));
    let tokens = usage.tokens.as_ref().unwrap();
    assert_eq!(
        (tokens.input_tokens, tokens.output_tokens),
        (Some(1175), Some(19))
    );
    let baseline = &r.session.native_ref().extra;
    assert_eq!(
        baseline["token_usage_v1"]["claude-haiku-5-5"]["inputTokens"],
        1175
    );
    assert!(evs.iter().any(
        |event| matches!(event, HarnessEvent::NativeRef(native) if native.extra == *baseline)
    ));

    // The final upsert replaces the empty item created at block start (after
    // the allowed usage notice, at index 3).
    let (EventKind::ItemUpserted { item: first }, EventKind::ItemUpserted { item: last }) =
        (ks[4], ks[5])
    else {
        panic!("item upserts expected, got {:?} / {:?}", ks[4], ks[5]);
    };
    assert_eq!(first.id, last.id);
    assert!(matches!(
        &last.body,
        ItemBody::Message { content, .. }
            if content == &[fleet_core::event::ContentBlock::Text { text: "pong".into() }]
    ));
    // init reported a different session id than we launched with.
    assert_eq!(
        r.session.native_ref().id.as_deref(),
        Some("00000000-0000-4000-8000-000000000002")
    );
    // The trailing idle state frame produced nothing, and a new turn works.
    r.events.assert_quiet(Duration::from_millis(100)).await;
    let (_, _) = r.start("again").await;
}

/// The last reasoning item each turn's events leave behind, by item id.
fn final_reasoning(events: &[HarnessEvent]) -> Vec<(fleet_core::ItemId, String)> {
    let mut out: Vec<(fleet_core::ItemId, String)> = Vec::new();
    for k in kinds(events) {
        if let EventKind::ItemUpserted { item } = k
            && let ItemBody::Reasoning { text } = &item.body
        {
            match out.iter_mut().find(|(id, _)| *id == item.id) {
                Some(slot) => slot.1.clone_from(text),
                None => out.push((item.id, text.clone())),
            }
        }
    }
    out
}

/// A captured Opus turn run with `--thinking-display summarized` (what fleet
/// launches with): the summary streams as `thinking_delta`s and the stored
/// reasoning item carries it.
#[tokio::test]
async fn summarized_thinking_is_stored_on_the_reasoning_item() {
    let mut r = rig(RigOptions::default());
    r.start("count").await;
    r.cli.send_fixture("thinking_summarized").await;
    let evs = r.events.until_turn_end().await;
    let reasoning = final_reasoning(&evs);
    assert_eq!(reasoning.len(), 1, "one thinking block: {reasoning:?}");
    let text = &reasoning[0].1;
    assert!(
        text.starts_with("I'm counting multiples of 3, 5 and 15 below 200"),
        "{text:?}"
    );
    // (The summary ends in a blank line, as the API sends it.)
    assert!(text.trim_end().ends_with("leaves 79."), "{text:?}");
}

/// The same turn without a display option (Claude Code's default for Opus
/// is "omitted"): the deltas are empty and so is the stored item. This is
/// the shape of the empty items already in stores from before the flag.
#[tokio::test]
async fn omitted_thinking_leaves_an_empty_reasoning_item() {
    let mut r = rig(RigOptions::default());
    r.start("count").await;
    r.cli.send_fixture("thinking_omitted").await;
    let evs = r.events.until_turn_end().await;
    let reasoning = final_reasoning(&evs);
    assert_eq!(reasoning.len(), 1, "{reasoning:?}");
    assert_eq!(reasoning[0].1, "");
}

/// A message with an attached screenshot and an attached file: the CLI gets
/// the image as a base64 block and the file's path in the attachment block
/// before the text; the transcript's user item keeps the person's text and
/// both attached blocks with their metadata, not the block.
#[tokio::test]
async fn attachments_reach_the_cli_and_the_transcript_keeps_their_metadata() {
    use fleet_core::attachment::{Attachment, AttachmentKind};
    use fleet_core::event::ContentBlock;

    let dir = tempfile::tempdir().unwrap();
    let mut r = rig(RigOptions::default());
    let owner = r.shared.session;
    #[cfg(windows)]
    let home = std::path::PathBuf::from(fleet_core::win_fs::strip_verbatim(
        &dir.path().canonicalize().unwrap().to_string_lossy(),
    ));
    #[cfg(not(windows))]
    let home = dir.path().canonicalize().unwrap();
    let folder = home.join("attachments").join(owner.to_string());
    std::fs::create_dir_all(&folder).unwrap();
    let png = folder.join("screenshot-1.png");
    std::fs::write(
        &png,
        [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3],
    )
    .unwrap();
    let log = folder.join("build.log");
    std::fs::write(&log, b"error: linker failed").unwrap();
    let (png, log) = (png.to_str().unwrap(), log.to_str().unwrap());
    let blocks = vec![
        ContentBlock::Text {
            text: "why does this fail?".into(),
        },
        ContentBlock::attached(
            png,
            Attachment {
                name: "Screenshot 1.png".into(),
                kind: AttachmentKind::Image,
                mime: "image/png".into(),
                size: 11,
            },
        ),
        ContentBlock::attached(
            log,
            Attachment {
                name: "build.log".into(),
                kind: AttachmentKind::File,
                mime: "text/plain".into(),
                size: 20,
            },
        ),
    ];
    let mut input = TurnInput::blocks(blocks.clone());
    assert!(
        r.session
            .start_turn(TurnId::new(), input.clone())
            .await
            .is_err()
    );
    for path in [png, log] {
        input.meta.add_copy(
            fleet_core::attachment::paths::PreparedAttachment::bind(
                &home,
                owner,
                path.as_ref(),
                std::fs::File::open(path).unwrap(),
            )
            .unwrap(),
        );
    }
    r.session.start_turn(TurnId::new(), input).await.unwrap();
    let line = r.cli.recv().await;
    assert_eq!(
        line["message"]["content"],
        json!([
            {"type": "image", "source": {
                "type": "base64", "media_type": "image/png", "data": "iVBORw0KGgoBAgM="
            }},
            {"type": "text", "text": format!(
                "<system_instruction>Review these attachments before responding to the user message:\n\
                 {log}\n</system_instruction>\n\nwhy does this fail?"
            )}
        ])
    );
    let evs = r.events.until(|e| tag(e) == "item:message:user").await;
    let Some(HarnessEvent::Event(EventKind::ItemUpserted { item })) = evs.last() else {
        panic!("user item expected, got {:?}", evs.last());
    };
    assert!(matches!(
        &item.body,
        ItemBody::Message { role: Role::User, content } if content == &blocks
    ));
}

#[tokio::test]
async fn unconfirmed_mentions_give_a_fixed_recovery_action_before_dispatch() {
    let mut rig = rig(RigOptions::default());
    for prompt in ["read @./synthetic-note", "ask person@example.invalid"] {
        let error = rig
            .session
            .start_turn(TurnId::new(), TurnInput::text(prompt))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("this Claude CLI does not support safe file mentions; update Claude Code to 2.1.248 or later, or remove the @mention"));
        assert!(!error.to_string().contains("synthetic-note"));
    }
    rig.session
        .start_turn(TurnId::new(), TurnInput::text("/compact"))
        .await
        .unwrap();
    let next = rig.cli.recv().await;
    assert_eq!(next["message"]["content"], "/compact");
    assert!(next.get("client_composed").is_none());
}

#[tokio::test]
async fn generated_text_is_flagged_without_being_rewritten_as_a_file() {
    use fleet_core::handoff::InputOrigin;
    let mut rig = rig(RigOptions::default());
    let session = Arc::clone(&rig.session);
    let init = tokio::spawn(async move { session.link().initialize(None).await });
    let request = rig.cli.recv().await;
    rig.cli
        .ack(&request, json!({"claude_code_version":"2.1.248"}))
        .await;
    init.await.unwrap().unwrap();
    let quotation = "file://quoted@host.invalid";
    let input = TurnInput::generated_text(quotation, InputOrigin::Mail);
    rig.session.start_turn(TurnId::new(), input).await.unwrap();
    let wire = rig.cli.recv().await;
    assert_eq!(wire["message"]["content"], quotation);
    assert_eq!(wire["client_composed"], true);
}

#[tokio::test]
async fn generated_parts_arrive_in_order_without_native_mentions_on_an_older_or_unknown_cli() {
    use fleet_core::attachment::paths::requires_composed_text;
    use fleet_core::event::ContentBlock;
    use fleet_core::handoff::InputOrigin;

    for version in [None, Some("2.1.247"), Some("2.1.248")] {
        let mut rig = rig(RigOptions::default());
        let session = Arc::clone(&rig.session);
        let init = tokio::spawn(async move { session.link().initialize(None).await });
        let request = rig.cli.recv().await;
        rig.cli
            .ack(
                &request,
                version.map_or_else(|| json!({}), |value| json!({"claude_code_version":value})),
            )
            .await;
        init.await.unwrap().unwrap();
        let originals = [
            "history @first",
            "mail git@host",
            "report @@last",
            "continue @ please",
        ];
        let mut input = TurnInput {
            content: originals
                .iter()
                .map(|text| ContentBlock::Text {
                    text: (*text).into(),
                })
                .collect(),
            ..Default::default()
        };
        input.meta.prepend_generated(3);
        input.meta.set_origins(vec![
            InputOrigin::Fleet,
            InputOrigin::Mail,
            InputOrigin::Report,
            InputOrigin::Person,
        ]);
        rig.session.start_turn(TurnId::new(), input).await.unwrap();
        let frame = rig.cli.recv().await;
        let parts: Vec<_> = frame["message"]["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(|block| block["text"].as_str().unwrap())
            .collect();
        if version == Some("2.1.248") {
            assert_eq!(parts, originals);
            assert_eq!(frame["client_composed"], true);
        } else {
            assert_eq!(
                parts,
                [
                    "history ＠first",
                    "mail git＠host",
                    "report ＠＠last",
                    "continue @ please"
                ]
            );
            assert!(parts.iter().all(|text| !requires_composed_text(text)));
            assert!(frame.get("client_composed").is_none());
        }
    }
}

#[tokio::test]
async fn an_attachment_with_an_at_token_is_never_silently_omitted() {
    use fleet_core::attachment::{Attachment, AttachmentKind};
    use fleet_core::event::ContentBlock;

    let dir = tempfile::tempdir().unwrap();
    for version in [None, Some("2.1.247"), Some("2.1.248")] {
        let mut rig = rig(RigOptions::default());
        let owner = rig.shared.session;
        #[cfg(windows)]
        let home = std::path::PathBuf::from(fleet_core::win_fs::strip_verbatim(
            &dir.path().canonicalize().unwrap().to_string_lossy(),
        ))
        .join("copy@home");
        #[cfg(not(windows))]
        let home = dir.path().canonicalize().unwrap().join("copy@home");
        let path = home
            .join("attachments")
            .join(owner.to_string())
            .join("note.txt");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"example").unwrap();
        let path = path.to_str().unwrap();
        let mut input = TurnInput::text("check the note");
        input.content.push(ContentBlock::attached(
            path,
            Attachment {
                name: "note.txt".into(),
                kind: AttachmentKind::File,
                mime: "text/plain".into(),
                size: 7,
            },
        ));
        input.meta.add_copy(
            fleet_core::attachment::paths::PreparedAttachment::bind(
                &home,
                owner,
                path.as_ref(),
                std::fs::File::open(path).unwrap(),
            )
            .unwrap(),
        );
        let session = Arc::clone(&rig.session);
        let init = tokio::spawn(async move { session.link().initialize(None).await });
        let request = rig.cli.recv().await;
        let reply = version.map_or_else(
            || json!({}),
            |version| json!({"claude_code_version": version}),
        );
        rig.cli.ack(&request, reply).await;
        init.await.unwrap().unwrap();
        let result = rig.session.start_turn(TurnId::new(), input.clone()).await;
        if version == Some("2.1.248") {
            result.unwrap();
            let wire = rig.cli.recv().await;
            assert_eq!(wire["client_composed"], true);
            let text = wire["message"]["content"].as_str().unwrap();
            assert!(text.contains(path) && text.ends_with("check the note"));
        } else {
            assert!(result.unwrap_err().to_string().contains("this Claude CLI does not support safe file mentions; update Claude Code to 2.1.248 or later, or remove the @mention"));
            let (_, wire) = rig.start("still available").await;
            assert_eq!(wire["message"]["content"], "still available");
            assert!(wire.get("client_composed").is_none());
        }
    }
}

#[tokio::test]
async fn second_turn_while_busy_is_rejected() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("one").await;
    let err = r
        .session
        .start_turn(TurnId::new(), TurnInput::text("two"))
        .await
        .unwrap_err();
    assert!(matches!(err, HarnessError::Busy));
    // Empty input is rejected without touching the turn state.
    let err = r
        .session
        .start_turn(TurnId::new(), TurnInput::default())
        .await
        .unwrap_err();
    assert!(matches!(err, HarnessError::Protocol(_)) || matches!(err, HarnessError::Busy));
}

#[tokio::test]
async fn can_use_tool_allow_round_trip_writes_the_exact_response() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("fetch it").await;
    let request_lines = fixture("perm_allowed_request");
    let cli_id = control_request_id(&request_lines);
    let input = request_lines
        .iter()
        .map(|l| json_of(l))
        .find(|v| v["type"] == "control_request")
        .unwrap()["request"]["input"]
        .clone();
    r.cli.send_all(&request_lines).await;

    let (evs, req) = r.events.until_approval().await;
    // The tool call item exists (Running) before the approval is asked.
    assert!(
        tags(&evs).contains(&"item:tool:running".to_owned()),
        "{:?}",
        tags(&evs)
    );
    let ApprovalSubject::Tool {
        name,
        tool_kind,
        title,
        input: shown,
    } = &req.subject
    else {
        panic!("tool subject expected");
    };
    assert_eq!(name.as_str(), "WebFetch");
    assert_eq!(*tool_kind, ToolKind::Fetch);
    assert_eq!(title, "https://example.com");
    assert_eq!(shown, &input);
    assert!(req.item.is_some());
    let effects: Vec<_> = req
        .options
        .iter()
        .map(|o| (o.id.as_str(), o.effect))
        .collect();
    assert_eq!(
        effects,
        [
            ("allow_once", DecisionEffect::AllowOnce),
            ("allow_always", DecisionEffect::AllowAlways),
            ("deny_once", DecisionEffect::DenyOnce),
        ]
    );
    assert_eq!(
        req.options[1].label,
        "Always allow WebFetch(domain:example.com)"
    );

    r.session
        .respond(
            req.id,
            Decision::Selected {
                option: "allow_once".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .await
        .unwrap();
    let written = r.cli.recv().await;
    assert_eq!(
        written,
        json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": cli_id,
                "response": {"behavior": "allow", "updatedInput": input}
            }
        })
    );
    // A second answer to the same request is refused.
    assert!(matches!(
        r.session.respond(req.id, Decision::Cancelled).await,
        Err(HarnessError::UnknownRequest(_))
    ));

    r.cli.send_fixture("perm_allowed_after").await;
    let evs = r.events.until_turn_end().await;
    let t = tags(&evs);
    assert_eq!(t.iter().filter(|x| x.starts_with("turn_ended")).count(), 1);
    assert!(t.contains(&"approval_resolved".to_owned()));
    assert!(
        t.iter().position(|x| x == "approval_resolved").unwrap()
            < t.iter().position(|x| x.starts_with("turn_ended")).unwrap()
    );
    let done = kinds(&evs)
        .into_iter()
        .find_map(|k| match k {
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::ToolCall(c) if c.status == ToolStatus::Completed => Some(c.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("tool completed");
    assert_eq!(done.output.as_deref(), Some("Example Domain"));
    assert_eq!(turn_ends(&evs)[0], &TurnOutcome::Completed);
}

#[tokio::test]
async fn can_use_tool_deny_round_trip_marks_the_call_denied() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("fetch it").await;
    let request_lines = fixture("perm_request");
    let cli_id = control_request_id(&request_lines);
    r.cli.send_all(&request_lines).await;
    let (_, req) = r.events.until_approval().await;
    r.session
        .respond(
            req.id,
            Decision::Selected {
                option: "deny_once".into(),
                effect: DecisionEffect::DenyOnce,
                message: Some("not today".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        r.cli.recv().await,
        json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": cli_id,
                "response": {"behavior": "deny", "message": "not today", "interrupt": false}
            }
        })
    );
    r.cli.send_fixture("perm_denied_after").await;
    let evs = r.events.until_turn_end().await;
    let statuses: Vec<ToolStatus> = kinds(&evs)
        .into_iter()
        .filter_map(|k| match k {
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::ToolCall(c) => Some(c.status),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(statuses, [ToolStatus::Denied]);
    assert!(matches!(
        kinds(&evs)
            .iter()
            .find(|k| matches!(k, EventKind::ApprovalResolved { .. })),
        Some(EventKind::ApprovalResolved {
            decision: Decision::Selected {
                effect: DecisionEffect::DenyOnce,
                ..
            },
            ..
        })
    ));
}

#[tokio::test]
async fn allow_always_persists_a_session_scoped_rule_never_local_settings() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("fetch it").await;
    let lines = fixture("perm_request");
    r.cli.send_all(&lines).await;
    let (_, req) = r.events.until_approval().await;
    r.session
        .respond(
            req.id,
            Decision::Selected {
                option: "allow_always".into(),
                effect: DecisionEffect::AllowAlways,
                message: None,
            },
        )
        .await
        .unwrap();
    let written = r.cli.recv().await;
    let perms = &written["response"]["response"]["updatedPermissions"];
    assert_eq!(
        perms,
        &json!([{
            "type": "addRules",
            "destination": "session",
            "rules": [{"toolName": "WebFetch", "ruleContent": "domain:example.com"}],
            "behavior": "allow"
        }])
    );
}

#[tokio::test]
async fn control_cancel_request_withdraws_the_approval_without_replying() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("fetch it").await;
    let before = fixture("cancel_before");
    let cli_id = control_request_id(&before);
    r.cli.send_all(&before).await;
    let (_, req) = r.events.until_approval().await;

    r.cli
        .send(&json!({"type": "control_cancel_request", "request_id": cli_id}).to_string())
        .await;
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Event(EventKind::ApprovalResolved { .. })))
        .await;
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::ApprovalResolved { request, decision: Decision::Cancelled }) if *request == req.id
    ));
    // Nothing is written back for a request the CLI withdrew.
    assert!(
        r.cli
            .recv_within(Duration::from_millis(150))
            .await
            .is_none()
    );
    // A late answer is refused.
    assert!(matches!(
        r.session.respond(req.id, Decision::Cancelled).await,
        Err(HarnessError::UnknownRequest(_))
    ));

    // The CLI then aborts the turn.
    let rest: Vec<String> = fixture("cancel_after")
        .into_iter()
        .filter(|l| !l.contains("\"control_response\"") && !l.contains("control_cancel_request"))
        .collect();
    r.cli.send_all(&rest).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Interrupted]);
}

#[tokio::test]
async fn interrupt_mid_turn_yields_exactly_one_interrupted_end() {
    let mut r = rig(RigOptions::default());
    let (turn, _) = r.start("count to 100").await;
    r.cli.send_fixture("interrupt_before").await;
    // Wait for the first streamed text.
    r.events
        .until(|e| matches!(e, HarnessEvent::Event(EventKind::ItemDelta { .. })))
        .await;

    r.session.interrupt().await.unwrap();
    // A second interrupt while one is in flight is absorbed.
    r.session.interrupt().await.unwrap();
    let req = r.cli.recv().await;
    assert_eq!(req["type"], "control_request");
    assert_eq!(req["request"], json!({"subtype": "interrupt"}));
    r.cli.ack(&req, json!({"still_queued": []})).await;
    r.cli.send_fixture("interrupt_after").await;

    let evs = r.events.until_turn_end().await;
    let ends = turn_ends(&evs);
    assert_eq!(ends, [&TurnOutcome::Interrupted]);
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::TurnEnded { turn: t, .. }) if *t == turn
    ));
    r.events.assert_quiet(Duration::from_millis(100)).await;
    assert!(
        r.cli.recv_within(Duration::from_millis(50)).await.is_none(),
        "one interrupt request only"
    );
    // The session is reusable.
    let _ = r.start("pong").await;
}

#[tokio::test]
async fn interrupt_cancels_pending_approvals_first_and_denies_them() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("fetch it").await;
    let lines = fixture("perm_request");
    let cli_id = control_request_id(&lines);
    r.cli.send_all(&lines).await;
    let (_, req) = r.events.until_approval().await;

    r.session.interrupt().await.unwrap();
    // The approval is revoked at once: a late "allow" is refused...
    assert!(matches!(
        r.session
            .respond(
                req.id,
                Decision::Selected {
                    option: "allow_once".into(),
                    effect: DecisionEffect::AllowOnce,
                    message: None,
                },
            )
            .await,
        Err(HarnessError::UnknownRequest(_))
    ));
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Event(EventKind::ApprovalResolved { .. })))
        .await;
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::ApprovalResolved {
            decision: Decision::Cancelled,
            ..
        })
    ));
    // ...the CLI is told "deny" and asked to interrupt (either order).
    let a = r.cli.recv().await;
    let b = r.cli.recv().await;
    let both = [a, b];
    let deny = both
        .iter()
        .find(|v| v["response"]["request_id"] == json!(cli_id))
        .expect("deny response");
    assert_eq!(deny["response"]["response"]["behavior"], "deny");
    assert_eq!(
        deny["response"]["response"]["interrupt"], true,
        "a cancelled approval stops the CLI instead of letting the model go on"
    );
    assert!(both.iter().any(|v| v["request"]["subtype"] == "interrupt"));
}

#[tokio::test(start_paused = true)]
async fn interrupt_that_never_finishes_is_ended_by_the_adapter() {
    let mut opts = RigOptions::default();
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    let (local, _) = r.start("hang").await;
    r.session.interrupt().await.unwrap();
    let _req = r.cli.recv().await; // never acknowledged
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Interrupted]);
    assert!(matches!(evs.last(), Some(HarnessEvent::LocalTurnEnd { turn, .. }) if *turn == local));
    assert!(tags(&evs).contains(&"notice:interrupt_timeout".to_owned()));
    // The aborted turn's late tail is dropped, not turned into a new end or
    // a phantom turn...
    r.cli
        .send(r#"{"type":"assistant","message":{"id":"late","content":[{"type":"text","text":"late"}]}}"#)
        .await;
    r.cli
        .send(r#"{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming"}"#)
        .await;
    r.events.assert_quiet(Duration::from_millis(200)).await;
    // ...until the CLI says it is idle; after that the session is clean and
    // the next turn's own result is honoured (a counter of results to skip
    // could not tell the two apart).
    r.cli.send(IDLE).await;
    let (turn, _) = r.start("again").await;
    r.cli.send(RUNNING).await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert!(
        !evs.iter()
            .any(|event| matches!(event, HarnessEvent::LocalTurnEnd { .. }))
    );
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::TurnEnded { turn: t, outcome: TurnOutcome::Completed, .. }) if *t == turn
    ));
}

#[tokio::test(start_paused = true)]
async fn a_turn_started_before_the_stale_tail_ends_is_not_cut_short() {
    let mut opts = RigOptions::default();
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    let _ = r.start("hang").await;
    r.session.interrupt().await.unwrap();
    let _req = r.cli.recv().await;
    let _ = r.events.until_turn_end().await;
    // The daemon starts the next turn at once; the CLI is still finishing the
    // aborted one, then goes idle, then runs the new turn.
    let (turn, _) = r.start("next").await;
    r.events.until(|e| tag(e) == "item:message:user").await;
    r.cli
        .send(r#"{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming"}"#)
        .await;
    r.cli.send(IDLE).await;
    r.events.assert_quiet(Duration::from_millis(200)).await;
    r.cli.send(RUNNING).await;
    r.cli.send(&fixture("plain_turn")[1]).await; // init
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::TurnEnded { turn: t, .. }) if *t == turn
    ));
}

/// The `result` of a turn the engine already gave up on (its interrupt timed
/// out) still proves the inputs it lists: a consumed steer is not lost.
#[tokio::test(start_paused = true)]
async fn an_abandoned_turns_result_still_proves_its_inputs() {
    let mut opts = RigOptions::default();
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    let _ = r.start("hang").await;
    let echo = fleet_core::ItemId::new();
    let mut input = TurnInput::text("also this");
    input.meta.set_echo(echo);
    r.session.steer(input).await.unwrap();
    let uuid = r.cli.recv().await["uuid"].as_str().unwrap().to_owned();
    r.session.interrupt().await.unwrap();
    let _req = r.cli.recv().await;
    let _ = r.events.until_turn_end().await;
    // The aborted turn's result arrives late and lists the steer.
    r.cli
        .send(&format!(
            r#"{{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming","user_message_uuids":["{uuid}"]}}"#
        ))
        .await;
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::InputSettled { .. }))
        .await;
    assert!(matches!(
        evs.last(),
        Some(HarnessEvent::InputSettled { echo: e, item: Some(i) }) if *e == echo && *i == echo
    ));
}

#[tokio::test(start_paused = true)]
async fn an_approval_that_appears_during_an_interrupt_timeout_is_answered_not_left_hanging() {
    let mut opts = RigOptions::default();
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    let _ = r.start("fetch").await;
    r.session.interrupt().await.unwrap();
    let _req = r.cli.recv().await;
    // The CLI asks for a permission after the interrupt was sent but before
    // it acted on it.
    let lines = fixture("perm_request");
    let cli_id = control_request_id(&lines);
    r.cli.send_all(&lines).await;
    let evs = r.events.until_turn_end().await;
    let t = tags(&evs);
    assert!(
        t.iter()
            .position(|x| x == "notice:permission_auto_cancelled")
            .unwrap()
            < t.iter().position(|x| x.starts_with("turn_ended")).unwrap()
    );
    assert!(!t.iter().any(|x| x == "approval_requested"));
    // The late request is denied directly, without waiting for a person.
    let reply = r.cli.recv().await;
    assert_eq!(reply["response"]["request_id"], json!(cli_id));
    assert_eq!(reply["response"]["response"]["behavior"], "deny");
    assert_eq!(reply["response"]["response"]["interrupt"], true);
}

#[tokio::test]
async fn fleet_tools_over_mcp_message_and_a_spontaneous_turn() {
    let mut r = rig(RigOptions {
        tools: Some(Arc::new(EchoHost)),
        ..RigOptions::default()
    });
    let requests = fixture("mcp_requests");
    let mut replies = Vec::new();
    for line in &requests {
        r.cli.send(line).await;
        replies.push(r.cli.recv().await);
    }
    // Every reply is a success control_response echoing the request id and
    // wrapping the JSON-RPC response in `mcp_response`.
    for (line, reply) in requests.iter().zip(&replies) {
        assert_eq!(reply["type"], "control_response");
        assert_eq!(reply["response"]["subtype"], "success");
        assert_eq!(reply["response"]["request_id"], json_of(line)["request_id"]);
    }
    let rpc = |i: usize| &replies[i]["response"]["response"]["mcp_response"];
    assert_eq!(rpc(0)["id"], 0);
    assert_eq!(rpc(0)["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(rpc(0)["result"]["capabilities"], json!({"tools": {}}));
    assert_eq!(rpc(0)["result"]["serverInfo"]["name"], "fleet");
    assert_eq!(rpc(1), &json!({"jsonrpc": "2.0", "result": {}}));
    assert_eq!(
        rpc(2),
        &json!({"jsonrpc": "2.0", "id": 1, "result": {"tools": [{
            "name": "echo",
            "description": "Echo back the given text",
            "inputSchema": {
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"]
            }
        }]}})
    );
    assert_eq!(
        rpc(3),
        &json!({"jsonrpc": "2.0", "id": 2, "result": {"content": [{"type": "text", "text": "echo:hello-fleet"}]}})
    );

    // The model's tool call and the CLI-started turn around it.
    r.cli.send_fixture("mcp_turn_a").await;
    r.cli.send_fixture("mcp_turn_b").await;
    let evs = r.events.until_turn_end().await;
    assert!(matches!(
        kinds(&evs)[0],
        EventKind::TurnStarted {
            provenance: Provenance::System,
            ..
        }
    ));
    let completed = kinds(&evs)
        .into_iter()
        .find_map(|k| match k {
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::ToolCall(c) if c.status == ToolStatus::Completed => Some(c.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("completed tool call");
    assert_eq!(completed.name.as_str(), "mcp__fleet__echo");
    assert_eq!(completed.kind, ToolKind::Fleet);
    assert_eq!(completed.output.as_deref(), Some("echo:hello-fleet"));
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
}

#[tokio::test]
async fn mcp_for_an_unknown_server_or_without_tools_is_a_jsonrpc_error() {
    // No tools configured at all.
    let mut r = rig(RigOptions::default());
    r.cli.send(&fixture("mcp_requests")[0]).await;
    let reply = r.cli.recv().await;
    assert_eq!(reply["response"]["subtype"], "success");
    let rpc = &reply["response"]["response"]["mcp_response"];
    assert_eq!(rpc["error"]["code"], -32601);
    assert_eq!(rpc["id"], 0);

    // Tools configured, other server name.
    let mut r = rig(RigOptions {
        tools: Some(Arc::new(EchoHost)),
        ..RigOptions::default()
    });
    r.cli
        .send(
            &json!({"type": "control_request", "request_id": "r1", "request": {
                "subtype": "mcp_message", "server_name": "other",
                "message": {"jsonrpc": "2.0", "id": 7, "method": "tools/list"}
            }})
            .to_string(),
        )
        .await;
    let reply = r.cli.recv().await;
    assert_eq!(
        reply["response"]["response"]["mcp_response"]["error"]["message"],
        "Server 'other' not found"
    );
    assert_eq!(reply["response"]["response"]["mcp_response"]["id"], 7);
}

#[tokio::test]
async fn parallel_tool_calls_are_answered_independently() {
    struct Slow;
    #[async_trait]
    impl ToolHost for Slow {
        fn tools(&self) -> Vec<ToolDef> {
            Vec::new()
        }
        async fn call(
            &self,
            _ctx: fleet_harness::ToolCallCtx,
            name: &str,
            _args: Value,
        ) -> ToolOutput {
            // The first call finishes after the second.
            if name == "slow" {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            ToolOutput::ok(name)
        }
    }
    let mut r = rig(RigOptions {
        tools: Some(Arc::new(Slow)),
        ..RigOptions::default()
    });
    for (id, tool) in [("a", "slow"), ("b", "fast")] {
        r.cli
            .send(
                &json!({"type": "control_request", "request_id": id, "request": {
                    "subtype": "mcp_message", "server_name": "fleet",
                    "message": {"jsonrpc": "2.0", "id": id, "method": "tools/call",
                                "params": {"name": tool, "arguments": {}}}
                }})
                .to_string(),
            )
            .await;
    }
    let first = r.cli.recv().await;
    let second = r.cli.recv().await;
    assert_eq!(first["response"]["request_id"], "b");
    assert_eq!(second["response"]["request_id"], "a");
}

#[tokio::test]
async fn unsupported_control_requests_get_an_error_response() {
    let mut r = rig(RigOptions::default());
    for subtype in ["hook_callback", "elicitation", "something_new"] {
        r.cli
            .send(
                &json!({"type": "control_request", "request_id": format!("q-{subtype}"),
                        "request": {"subtype": subtype}})
                .to_string(),
            )
            .await;
        assert_eq!(
            r.cli.recv().await,
            json!({"type": "control_response", "response": {
                "subtype": "error",
                "request_id": format!("q-{subtype}"),
                "error": format!("Unsupported control request subtype: {subtype}")
            }})
        );
    }
}

#[tokio::test]
async fn unknown_message_types_are_one_debug_notice_each_and_harmless() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("hi").await;
    r.cli
        .send(r#"{"type":"from_the_future","payload":{"x":[1,2,3]}}"#)
        .await;
    r.cli
        .send(r#"{"type":"from_the_future","again":true}"#)
        .await;
    r.cli
        .send(r#"{"type":"system","subtype":"brand_new_subtype"}"#)
        .await;
    r.cli.send("[SandboxDebug] not json at all").await;
    r.cli.send(r#"{"type":"keep_alive"}"#).await;
    r.cli.send_fixture("plain_turn").await;
    let evs = r.events.until_turn_end().await;
    let notices: Vec<_> = kinds(&evs)
        .into_iter()
        .filter_map(|k| match k {
            EventKind::Notice { notice } if notice.code == "unknown_message" => Some(notice),
            _ => None,
        })
        .collect();
    assert_eq!(notices.len(), 2, "one per distinct kind: {notices:?}");
    assert!(notices.iter().all(|n| n.severity == Severity::Debug));
    assert!(notices[0].message.contains("from_the_future"));
    assert!(notices[1].message.contains("system/brand_new_subtype"));
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
}

#[tokio::test]
async fn cli_exit_mid_turn_fails_the_turn_then_reports_exit_last() {
    let mut r = rig(RigOptions::default());
    let (turn, _) = r.start("go").await;
    let lines = fixture("plain_turn");
    r.cli.send_all(&lines[..8]).await; // up to the assistant frame, no result
    r.cli.exit().await;
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Exited { .. }))
        .await;
    let t = tags(&evs);
    assert_eq!(t.last().unwrap(), "exited:true");
    assert_eq!(t[t.len() - 2], "turn_ended:Failed");
    let Some(EventKind::TurnEnded {
        turn: ended,
        outcome,
        ..
    }) = kinds(&evs)
        .into_iter()
        .find(|k| matches!(k, EventKind::TurnEnded { .. }))
    else {
        unreachable!()
    };
    assert_eq!(*ended, turn);
    assert!(matches!(
        outcome,
        TurnOutcome::Failed {
            retryable: true,
            ..
        }
    ));
    // Exactly once, and nothing after Exited.
    assert_eq!(t.iter().filter(|x| x.starts_with("turn_ended")).count(), 1);
    r.events.assert_quiet(Duration::from_millis(100)).await;
    assert!(matches!(
        r.session
            .start_turn(TurnId::new(), TurnInput::text("x"))
            .await,
        Err(HarnessError::Closed)
    ));
}

#[tokio::test]
async fn dispatch_checkpoint_distinguishes_native_end_from_process_exit() {
    for unreaped in [false, true] {
        let mut r = rig(RigOptions {
            unreaped,
            ..RigOptions::default()
        });
        let (finished, _) = r.start("complete").await;
        let point = "d67c20f4-a4a3-4c32-8000-000000000001";
        for frame in fixture("plain_turn") {
            let mut message = json_of(&frame);
            if message["type"] == "assistant" {
                message["uuid"] = json!(point);
            }
            r.cli.send(&message.to_string()).await;
        }
        r.events.until_turn_end().await;
        assert!(r.session.history_turn_closed(finished));
        assert_eq!(
            r.session.history_fork_point(finished).as_deref(),
            Some(point)
        );
        let (pending, _) = r.start("still running").await;
        r.cli.exit().await;
        let end = r.events.until_turn_end().await;
        assert_eq!(end.last().and_then(ended_turn), Some(pending));
        assert_eq!(
            matches!(end.last(), Some(HarnessEvent::LocalTurnEnd { .. })),
            unreaped
        );
        assert!(!r.session.history_turn_closed(pending));
        assert!(r.session.history_fork_point(pending).is_none());
        let terminal = r
            .events
            .until(|event| {
                matches!(
                    event,
                    HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }
                )
            })
            .await;
        assert_eq!(
            matches!(terminal.last(), Some(HarnessEvent::UnconfirmedExit { .. })),
            unreaped
        );
        assert_eq!(r.session.wait_history_process_exit().await, !unreaped);
    }
}

#[tokio::test]
async fn cli_exit_while_an_approval_is_pending_resolves_it_before_the_turn_ends() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("fetch").await;
    r.cli.send_all(&fixture("perm_request")).await;
    let (_, _req) = r.events.until_approval().await;
    r.cli.exit().await;
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Exited { .. }))
        .await;
    assert_eq!(
        tags(&evs),
        ["approval_resolved", "turn_ended:Failed", "exited:true"]
    );
}

fn assistant_text_line(text: &str) -> String {
    json!({"type": "assistant", "message": {"id": "msg_big", "role": "assistant",
        "content": [{"type": "text", "text": text}]}, "parent_tool_use_id": null})
    .to_string()
}

#[tokio::test]
async fn a_multi_megabyte_line_and_u2028_survive_intact() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("big").await;
    let mut big = "lorem ipsum \u{2028} dolor \u{2029} sit\\amet\n".repeat(80_000);
    big.push_str("end");
    assert!(big.len() > 2 * 1024 * 1024);
    let line = assistant_text_line(&big);
    // serde_json leaves U+2028/2029 unescaped, like the CLI does.
    assert!(line.contains('\u{2028}'));
    assert!(!line.contains('\n'));
    r.cli.send(&line).await;
    r.cli.send_fixture("plain_turn").await;
    let evs = r.events.until_turn_end().await;
    let found = kinds(&evs).into_iter().any(|k| match k {
        EventKind::ItemUpserted { item } => matches!(
            &item.body,
            ItemBody::Message { role: Role::Assistant, content }
                if matches!(content.first(), Some(fleet_core::event::ContentBlock::Text { text }) if *text == big)
        ),
        _ => false,
    });
    assert!(found, "the large text must arrive byte-for-byte");
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
}

#[tokio::test]
async fn an_oversize_line_is_a_session_fatal_protocol_error() {
    let mut opts = RigOptions::default();
    opts.limits.max_line_bytes = 1024 * 1024;
    let mut r = rig(opts);
    let (turn, _) = r.start("big").await;
    r.cli
        .send(&assistant_text_line(&"x".repeat(2 * 1024 * 1024)))
        .await;
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Exited { .. }))
        .await;
    let t = tags(&evs);
    assert_eq!(t[t.len() - 2], "turn_ended:Failed");
    let Some(EventKind::TurnEnded {
        turn: ended,
        outcome: TurnOutcome::Failed { message, retryable },
        ..
    }) = kinds(&evs)
        .into_iter()
        .find(|k| matches!(k, EventKind::TurnEnded { .. }))
    else {
        unreachable!()
    };
    assert_eq!(*ended, turn);
    assert!(!retryable);
    assert!(message.contains("exceeded 1048576 bytes"), "{message}");
    let Some(HarnessEvent::Exited { error: Some(e) }) = evs.last() else {
        panic!("exit with error expected");
    };
    assert!(e.contains("protocol error"));
}

/// The `rate_limited` notices of a recorded turn, as `(percent, reset, kind)`.
fn limit_notices(evs: &[HarnessEvent]) -> Vec<(Option<u8>, Option<i64>, Option<UsageLimitKind>)> {
    kinds(evs)
        .into_iter()
        .filter_map(|k| match k {
            EventKind::Notice { notice } if notice.code == "rate_limited" => notice
                .limit
                .as_ref()
                .map(|l| (l.percent, l.resets_at, l.kind)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn usage_limit_rejections_say_so_once_with_their_reset_time() {
    // A rejected event, then the failed result: the event's notice only.
    // The CLI's `usage limit reached|<epoch>` text alone: a notice from it.
    // An expired login that came back as 429 stays an auth error.
    for (fixture, expected) in [
        (
            "usage_limit_rejected",
            vec![(Some(100), Some(4_102_444_800))],
        ),
        ("usage_limit_text", vec![(Some(100), Some(4_102_444_800))]),
        ("auth_expired_429", vec![]),
    ] {
        let mut r = rig(RigOptions::default());
        let _ = r.start("x").await;
        r.cli.send_fixture(fixture).await;
        let evs = r.events.until_turn_end().await;
        let expected = expected
            .into_iter()
            .map(|(percent, reset)| {
                (
                    percent,
                    reset,
                    (percent == Some(100)).then_some(UsageLimitKind::Account),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(limit_notices(&evs), expected, "{fixture}");
        assert!(
            matches!(turn_ends(&evs).as_slice(), [TurnOutcome::Failed { .. }]),
            "{fixture}"
        );
        if fixture == "auth_expired_429" {
            assert!(
                !evs.iter()
                    .any(|event| matches!(event, HarnessEvent::RetryHint { .. }))
            );
        }
    }
}

#[tokio::test]
async fn a_bare_429_does_not_claim_an_account_or_rate_limit_kind() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("x").await;
    r.cli
        .send(
            r#"{"type":"result","subtype":"success","is_error":true,"result":"API Error: request rejected (429)","api_error_status":429,"duration_ms":120,"num_turns":1,"session_id":"00000000-0000-4000-8000-000000000002","uuid":"00000000-0000-4000-8000-000000000020"}"#,
        )
        .await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(
        limit_notices(&evs),
        [(Some(100), None, None)],
        "an HTTP status alone is not kind evidence"
    );
    assert!(matches!(
        evs.last_chunk::<2>(),
        Some([
            HarnessEvent::RetryHint { status: 429 },
            HarnessEvent::Event(EventKind::TurnEnded { .. })
        ])
    ));
}

#[tokio::test(start_paused = true)]
async fn a_late_rejection_from_an_abandoned_turn_does_not_hide_the_next_turns_limit() {
    let mut opts = RigOptions::default();
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    let _ = r.start("hang").await;
    r.session.interrupt().await.unwrap();
    let _req = r.cli.recv().await; // never acknowledged
    let _ = r.events.until_turn_end().await;
    // The abandoned turn's rejection arrives late: its banner still shows.
    r.cli.send(&fixture("usage_limit_rejected")[0]).await;
    r.events.until(|e| tag(e) == "notice:rate_limited").await;
    r.cli.send(IDLE).await;
    // The next turn fails on the CLI's usage-limit text, with no event of
    // its own: that result still says so.
    let _ = r.start("again").await;
    r.cli.send(RUNNING).await;
    r.cli.send_fixture("usage_limit_text").await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(
        limit_notices(&evs),
        [(
            Some(100),
            Some(4_102_444_800),
            Some(UsageLimitKind::Account)
        )]
    );
}

#[tokio::test]
async fn limit_and_error_results_map_to_outcomes() {
    for (result, expect) in [
        (
            r#"{"type":"result","subtype":"error_max_turns","is_error":true,"errors":[]}"#,
            TurnOutcome::LimitReached {
                limit: "max_turns".into(),
            },
        ),
        (
            r#"{"type":"result","subtype":"success","is_error":true,"result":"API Error: overloaded","api_error_status":529}"#,
            TurnOutcome::Failed {
                message: "API Error: overloaded".into(),
                retryable: true,
            },
        ),
    ] {
        let mut r = rig(RigOptions::default());
        let _ = r.start("x").await;
        r.cli.send(result).await;
        let evs = r.events.until_turn_end().await;
        assert_eq!(turn_ends(&evs), [&expect]);
        let failures: Vec<_> = kinds(&evs)
            .into_iter()
            .filter_map(|event| match event {
                EventKind::Notice { notice } if notice.code.starts_with("claude_") => Some((
                    notice.code.as_str(),
                    notice.message.as_str(),
                    notice.severity,
                )),
                _ => None,
            })
            .collect();
        if matches!(expect, TurnOutcome::Failed { .. }) {
            assert_eq!(
                failures,
                [("claude_http_5xx", "Claude turn failed.", Severity::Debug)]
            );
        } else {
            assert_eq!(failures, [] as [(&str, &str, Severity); 0]);
        }
    }
}

#[tokio::test]
async fn cost_is_a_per_turn_delta_of_the_cumulative_total() {
    let mut r = rig(RigOptions::default());
    for (total, expect) in [(0.25, Some(0.25)), (0.75, Some(0.5))] {
        let _ = r.start("x").await;
        r.cli
            .send(&json!({"type":"result","subtype":"success","is_error":false,"total_cost_usd":total,
                          "usage":{"input_tokens":1,"output_tokens":1}}).to_string())
            .await;
        let evs = r.events.until_turn_end().await;
        let Some(EventKind::TurnEnded { usage: Some(u), .. }) =
            kinds(&evs).last().copied().cloned()
        else {
            panic!()
        };
        assert_eq!(u.cost_usd, expect);
    }
    // A resumed process has no baseline until it sees its first result.
    let mut r = rig(RigOptions {
        fresh: false,
        ..RigOptions::default()
    });
    let _ = r.start("x").await;
    r.cli
        .send(r#"{"type":"result","subtype":"success","is_error":false,"total_cost_usd":3.0}"#)
        .await;
    let evs = r.events.until_turn_end().await;
    let Some(EventKind::TurnEnded { usage: Some(u), .. }) = kinds(&evs).last().copied().cloned()
    else {
        panic!()
    };
    assert_eq!(u.cost_usd, None);
}

#[tokio::test(start_paused = true)]
async fn late_result_baseline_survives_resume_without_ending_a_second_turn() {
    let mut opts = RigOptions::default();
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    let mut result = fixture("plain_turn")
        .iter()
        .map(|line| json_of(line))
        .find(|value| value["type"] == "result")
        .unwrap();
    result
        .as_object_mut()
        .unwrap()
        .remove("model_usage_since_last_result");
    let _ = r.start("first").await;
    r.cli.send(&result.to_string()).await;
    r.events.until_turn_end().await;

    let _ = r.start("hang").await;
    r.session.interrupt().await.unwrap();
    let _request = r.cli.recv().await; // The CLI never acknowledges the interrupt.
    r.events.until_turn_end().await;
    result["result_index"] = json!(1);
    result["modelUsage"]["claude-haiku-5-5"]["inputTokens"] = json!(1275);
    result["modelUsage"]["claude-haiku-5-5"]["outputTokens"] = json!(29);
    r.cli.send(&result.to_string()).await;
    let events = r
        .events
        .until(|event| matches!(event, HarnessEvent::NativeRef(_)))
        .await;
    assert!(
        turn_ends(&events).is_empty(),
        "the late result cannot end another turn"
    );
    let saved = r.session.native_ref();
    assert_eq!(
        saved.extra["token_usage_v1"]["claude-haiku-5-5"]["inputTokens"],
        1275
    );

    let mut resumed = rig(RigOptions {
        fresh: false,
        native_extra: saved.extra,
        ..RigOptions::default()
    });
    let _ = resumed.start("after resume").await;
    result["result_index"] = json!(0); // Delivery indices restart with the process.
    result["modelUsage"]["claude-haiku-5-5"]["inputTokens"] = json!(1295);
    result["modelUsage"]["claude-haiku-5-5"]["outputTokens"] = json!(31);
    resumed.cli.send(&result.to_string()).await;
    let events = resumed.events.until_turn_end().await;
    let Some(EventKind::TurnEnded {
        usage: Some(usage), ..
    }) = kinds(&events).last().copied()
    else {
        panic!("resumed turn must carry usage");
    };
    let tokens = usage.tokens.as_ref().unwrap();
    assert_eq!(tokens.input_tokens, Some(20));
    assert_eq!(tokens.output_tokens, Some(2));
}

#[tokio::test]
async fn set_permission_mode_is_enqueued_and_the_acknowledged_mode_is_announced() {
    let mut r = rig(RigOptions::default());
    // Returns as soon as the command is queued: the CLI has not answered.
    r.session
        .set_permission_mode(PermissionMode::AcceptEdits)
        .await
        .unwrap();
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "set_permission_mode", "mode": "acceptEdits"})
    );
    r.cli.ack(&req, json!({"mode": "acceptEdits"})).await;
    assert_eq!(
        r.events.next().await,
        HarnessEvent::PermissionMode(PermissionMode::AcceptEdits)
    );

    // A session not launched in full access cannot be escalated.
    assert!(matches!(
        r.session
            .set_permission_mode(PermissionMode::FullAccess)
            .await,
        Err(HarnessError::Unsupported(_))
    ));

    // A refusal by the CLI is reported as a notice, and the mode is unchanged.
    r.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let req = r.cli.recv().await;
    r.cli
        .send(
            &json!({"type": "control_response", "response": {
                "subtype": "error", "request_id": req["request_id"], "error": "nope"}})
            .to_string(),
        )
        .await;
    let ev = r.events.next().await;
    assert!(
        matches!(&ev, HarnessEvent::Event(EventKind::Notice { notice })
            if notice.code == "set_permission_mode_failed" && notice.message.contains("nope")),
        "{ev:?}"
    );
    // ... and the mode the CLI is really in is announced, so a daemon that
    // already showed the requested one goes back to the truth.
    assert_eq!(
        r.events.next().await,
        HarnessEvent::PermissionMode(PermissionMode::AcceptEdits)
    );
    assert_eq!(
        *r.session.link().shared.mode.lock(),
        PermissionMode::AcceptEdits
    );

    // A session launched in full access may switch back and forth.
    let mut r = rig(RigOptions {
        mode: PermissionMode::FullAccess,
        allow_full: true,
        ..RigOptions::default()
    });
    r.session
        .set_permission_mode(PermissionMode::FullAccess)
        .await
        .unwrap();
    let req = r.cli.recv().await;
    assert_eq!(req["request"]["mode"], "bypassPermissions");
    r.cli.ack(&req, json!({})).await;
    // Already in that mode: nothing to announce.
    r.events.assert_quiet(Duration::from_millis(100)).await;
}

#[tokio::test(start_paused = true)]
async fn unanswered_control_requests_time_out_with_a_notice() {
    let mut opts = RigOptions::default();
    opts.limits.control_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    r.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let _req = r.cli.recv().await;
    let ev = r.events.next().await;
    assert!(
        matches!(&ev, HarnessEvent::Event(EventKind::Notice { notice })
            if notice.code == "set_permission_mode_failed" && notice.severity == Severity::Warning),
        "{ev:?}"
    );
    // The mode it is still in (the launch mode) is announced after a timeout too.
    assert_eq!(
        r.events.next().await,
        HarnessEvent::PermissionMode(PermissionMode::Ask)
    );
}

#[tokio::test]
async fn set_model_is_enqueued_and_reported_by_notice() {
    let mut r = rig(RigOptions::default());
    // The SPI method, not an inherent one.
    let session: &dyn HarnessSession = &*r.session;
    session.set_model("haiku".into()).await.unwrap();
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "set_model", "model": "haiku"})
    );
    r.cli.ack(&req, json!({"model": "claude-haiku-5-5"})).await;
    let ev = r.events.next().await;
    assert!(
        matches!(&ev, HarnessEvent::Event(EventKind::Notice { notice })
            if notice.code == "model_changed" && notice.message.contains("haiku")),
        "{ev:?}"
    );
}

#[tokio::test]
async fn set_reasoning_effort_applies_flag_settings_and_null_resets_it() {
    let mut r = rig(RigOptions::default());
    let session: &dyn HarnessSession = &*r.session;
    session
        .set_reasoning_effort(Some("high".into()))
        .await
        .unwrap();
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "apply_flag_settings", "settings": {"effortLevel": "high"}})
    );
    r.cli.ack(&req, json!({})).await;
    let ev = r.events.next().await;
    assert!(
        matches!(&ev, HarnessEvent::Event(EventKind::Notice { notice })
            if notice.code == "effort_changed" && notice.message.contains("high")),
        "{ev:?}"
    );

    session.set_reasoning_effort(None).await.unwrap();
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "apply_flag_settings", "settings": {"effortLevel": null}})
    );
    r.cli.ack(&req, json!({})).await;

    // A level the CLI would not accept never reaches it.
    let err = session
        .set_reasoning_effort(Some("ludicrous".into()))
        .await
        .unwrap_err();
    assert!(matches!(err, HarnessError::Protocol(_)), "{err:?}");
}

#[tokio::test]
async fn the_initialize_answer_feeds_the_model_cache() {
    let mut r = rig(RigOptions::default());
    assert_eq!(
        r.models.get(),
        crate::catalog::fallback(&[]),
        "before any answer"
    );
    let session = Arc::clone(&r.session);
    let init = tokio::spawn(async move { session.link().initialize(Some("append".into())).await });
    let req = r.cli.recv().await;
    r.cli
        .ack(
            &req,
            json!({"commands": [], "models": [
                {"value": "default", "resolvedModel": "claude-opus-5-5", "displayName": "Default",
                 "supportsEffort": true, "supportedEffortLevels": ["low", "high"]},
                {"value": "opus", "resolvedModel": "claude-opus-5-5", "displayName": "Opus",
                 "supportsEffort": true, "supportedEffortLevels": ["low", "high"]}
            ]}),
        )
        .await;
    init.await.unwrap().unwrap();
    let models = r.models.get();
    // The learned model first (named with its version, levels as answered),
    // then the aliases the CLI documents and the answer left out.
    let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, ["opus", "fable", "sonnet"]);
    assert_eq!(models[0].name, "Opus 5.5");
    assert!(models[0].is_default);
    assert_eq!(models[0].efforts, ["low", "high"]);
    assert!(models[1..].iter().all(|m| !m.is_default));
}

#[tokio::test]
async fn a_model_setting_has_the_name_that_usage_reports_use() {
    let mut rig = rig(RigOptions::default());
    let (request, open) = begin_append_initialize(&mut rig).await;
    let models = json!({"models": [
        {"value": "default", "resolvedModel": "claude-opus-5-5[1m]"},
        {"value": "opus", "resolvedModel": "claude-opus-5-5"},
        {"value": "sonnet", "resolvedModel": "claude-sonnet-5-5"},
        {"value": "sonnet[1m]", "resolvedModel": "claude-sonnet-4-6[1m]"}
    ]});
    rig.cli.ack(&request, models).await;
    open.await.unwrap().unwrap();
    for (set, reported) in [
        // The full name ends with a context size.
        (None, "claude-opus-5-5"),
        // The list has no entry with the context size.
        (Some("opus[1m]"), "claude-opus-5-5"),
        // It has one, for another version than the plain name.
        (Some("sonnet[1m]"), "claude-sonnet-4-6"),
        (Some("sonnet"), "claude-sonnet-5-5"),
        // Not in the list.
        (Some("claude-fable-5-1[1m]"), "claude-fable-5-1"),
        // Not a context size.
        (Some("opus[other]"), "opus[other]"),
    ] {
        let name = rig.session.resolved_model(set);
        assert_eq!(name.as_deref(), Some(reported), "{set:?}");
    }
}

#[tokio::test]
async fn the_first_prompt_reaches_the_transcript_before_native_init() {
    let mut rig = rig(RigOptions::default());
    let (request, open) = begin_append_initialize(&mut rig).await;
    rig.cli.ack(&request, json!({})).await;
    open.await.unwrap().unwrap();
    let (turn, _) = rig.start("first prompt").await;
    rig.send_handled(RESULT_OK).await;
    let events = rig.events.until_turn_end().await;
    assert_eq!(
        user_message_turns(&events, "first prompt").len(),
        1,
        "{events:?}"
    );
    assert_eq!(user_message_turns(&events, "first prompt")[0].1, turn);
}

#[tokio::test]
async fn apply_plugins_reloads_and_adds_only_unseen_directories() {
    use fleet_harness::PluginSet;
    let mut r = rig(RigOptions::default());
    let known = std::path::PathBuf::from("/live/a");
    let fresh = std::path::PathBuf::from("/live/b");
    // Pretend the process was launched with `/live/a`.
    r.session.plugins_for_test().dirs.insert(known.clone());

    let session = Arc::clone(&r.session);
    let set = PluginSet {
        fingerprint: "f1".into(),
        roots: vec![known.clone(), fresh.clone()],
        mcp_servers: Vec::new(),
    };
    let apply = tokio::spawn(async move { session.apply_plugins(set).await });
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "reload_plugins", "add_plugins": [{"type": "local", "path": "/live/b"}]})
    );
    r.cli
        .ack(&req, json!({"plugins": [], "error_count": 0}))
        .await;
    apply.await.unwrap().unwrap();

    // `/live/b` is known now: the same set only asks for a re-read.
    let session = Arc::clone(&r.session);
    let set = PluginSet {
        fingerprint: "f2".into(),
        roots: vec![known, fresh],
        mcp_servers: Vec::new(),
    };
    let apply = tokio::spawn(async move { session.apply_plugins(set).await });
    let req = r.cli.recv().await;
    assert_eq!(req["request"], json!({"subtype": "reload_plugins"}));
    r.cli.ack(&req, json!({"error_count": 1})).await;
    apply.await.unwrap().unwrap();
    let ev = r.events.next().await;
    assert!(
        matches!(&ev, HarnessEvent::Event(EventKind::Notice { notice })
            if notice.code == "plugin_error" && notice.message.contains('1')),
        "{ev:?}"
    );
}

#[tokio::test]
async fn apply_plugins_refuses_a_changed_mcp_server_set_without_asking_the_cli() {
    use fleet_harness::{McpServerSpec, McpTransport, PluginSet};
    let mut r = rig(RigOptions::default());
    let set = PluginSet {
        fingerprint: "f".into(),
        roots: Vec::new(),
        mcp_servers: vec![McpServerSpec {
            name: "plugin-x--srv".into(),
            transport: McpTransport::Stdio {
                command: "srv".into(),
                args: Vec::new(),
                env: Vec::new(),
            },
        }],
    };
    let err = r.session.apply_plugins(set).await.unwrap_err();
    assert!(matches!(err, HarnessError::Unsupported(_)), "{err:?}");
    assert!(
        r.cli
            .recv_within(Duration::from_millis(200))
            .await
            .is_none()
    );
}

#[tokio::test]
async fn apply_plugins_surfaces_a_refusal() {
    use fleet_harness::PluginSet;
    let mut r = rig(RigOptions::default());
    let set = || PluginSet {
        fingerprint: "f".into(),
        roots: Vec::new(),
        mcp_servers: Vec::new(),
    };
    let session = Arc::clone(&r.session);
    let apply = tokio::spawn(async move { session.apply_plugins(set()).await });
    let req = r.cli.recv().await;
    r.cli
        .send(
            &json!({"type": "control_response", "response": {
                "subtype": "error", "request_id": req["request_id"], "error": "sandbox in the way"
            }})
            .to_string(),
        )
        .await;
    let err = apply.await.unwrap().unwrap_err();
    assert!(
        matches!(&err, HarnessError::Protocol(m) if m.contains("sandbox")),
        "{err:?}"
    );
}

#[tokio::test]
async fn close_while_idle_closes_stdin_and_reports_a_requested_exit() {
    let mut r = rig(RigOptions::default());
    // Returns once the stop is under way, without waiting for the process.
    let native = r.session.close(CloseMode::Park).await.unwrap();
    // stdin reaches EOF on the CLI side...
    assert!(r.cli.recv_within(T).await.is_none());
    // ...and the (scripted) process then exits.
    r.cli.exit().await;
    assert_eq!(
        native.id.as_deref(),
        Some("00000000-0000-4000-8000-0000000000aa")
    );
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Exited { .. }))
        .await;
    assert_eq!(evs.last(), Some(&HarnessEvent::Exited { error: None }));
    // Closing twice is harmless.
    assert!(r.session.close(CloseMode::Stop).await.is_ok());
    assert!(matches!(
        r.session.interrupt().await,
        Err(HarnessError::Closed)
    ));
}

#[tokio::test]
async fn close_mid_turn_interrupts_then_ends_the_turn_once() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("long").await;
    r.cli.send_all(&fixture("interrupt_before")).await;
    r.session.close(CloseMode::Stop).await.unwrap();
    // The CLI is told to abandon the turn before stdin closes.
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "interrupt", "cancel_queued": true})
    );
    assert!(r.cli.recv_within(T).await.is_none());
    r.cli.exit().await;
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Exited { .. }))
        .await;
    let ends = turn_ends(&evs);
    assert_eq!(ends, [&TurnOutcome::Interrupted]);
    assert_eq!(evs.last(), Some(&HarnessEvent::Exited { error: None }));
}

#[tokio::test]
async fn dropping_the_session_winds_the_engine_down() {
    let Rig {
        session,
        mut events,
        mut cli,
        ..
    } = rig(RigOptions::default());
    drop(session);
    assert!(cli.recv_within(T).await.is_none(), "stdin closed");
    cli.exit().await;
    let evs = events
        .until(|e| matches!(e, HarnessEvent::Exited { .. }))
        .await;
    assert_eq!(evs.last(), Some(&HarnessEvent::Exited { error: None }));
}

#[tokio::test]
async fn a_result_without_a_turn_is_a_notice_not_a_phantom_turn() {
    let mut r = rig(RigOptions::default());
    r.cli.send_fixture("resume_failure").await;
    let ev = r.events.next().await;
    assert!(
        matches!(
            &ev,
            HarnessEvent::Event(EventKind::Notice { notice })
                if notice.code == "result_without_turn" && notice.severity == Severity::Error
                    && notice.message.contains("No conversation found")
        ),
        "{ev:?}"
    );
}

#[tokio::test]
async fn sdk_request_ids_are_unique_within_a_session() {
    let mut r = rig(RigOptions::default());
    r.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let first = r.cli.recv().await;
    r.cli.ack(&first, json!({})).await;
    r.session
        .set_permission_mode(PermissionMode::AcceptEdits)
        .await
        .unwrap();
    let second = r.cli.recv().await;
    r.cli.ack(&second, json!({})).await;
    assert_ne!(first["request_id"], second["request_id"]);
}

// ----- Gate 2b regressions -----------------------------------------------------

fn can_use_tool_line(cli_id: &str, tool: &str, tool_use_id: &str, suggestions: &Value) -> String {
    json!({"type": "control_request", "request_id": cli_id, "request": {
        "subtype": "can_use_tool", "tool_name": tool, "input": {"command": "ls"},
        "tool_use_id": tool_use_id, "permission_suggestions": suggestions
    }})
    .to_string()
}

fn selected(option: &str, effect: DecisionEffect) -> Decision {
    Decision::Selected {
        option: option.into(),
        effect,
        message: None,
    }
}

/// Asks for a permission and returns the request the daemon sees.
async fn ask(r: &mut Rig, cli_id: &str, suggestions: &Value) -> fleet_core::event::ApprovalRequest {
    r.cli
        .send(&can_use_tool_line(
            cli_id,
            "Bash",
            "toolu_perm",
            suggestions,
        ))
        .await;
    r.events.until_approval().await.1
}

fn bash_ls_rule(destination: &str) -> Value {
    json!({"type": "addRules", "destination": destination, "behavior": "allow",
           "rules": [{"toolName": "Bash", "ruleContent": "ls:*"}]})
}

#[tokio::test]
async fn the_effect_comes_from_the_offered_option_not_the_client() {
    // Finding 5: {option: deny_once, effect: allow_always} must not allow.
    let mut r = rig(RigOptions::default());
    let _ = r.start("go").await;
    let req = ask(&mut r, "c1", &json!([bash_ls_rule("localSettings")])).await;
    r.session
        .respond(req.id, selected("deny_once", DecisionEffect::AllowAlways))
        .await
        .unwrap();
    let written = r.cli.recv().await;
    assert_eq!(written["response"]["request_id"], "c1");
    assert_eq!(written["response"]["response"]["behavior"], "deny");
    assert!(
        written["response"]["response"]
            .get("updatedPermissions")
            .is_none()
    );
    // The daemon is told what actually happened, not what the client claimed.
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Event(EventKind::ApprovalResolved { .. })))
        .await;
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::ApprovalResolved {
            decision: Decision::Selected { option, effect: DecisionEffect::DenyOnce, .. }, ..
        }) if option == "deny_once"
    ));

    // And the other way round: a plain allow stays a one-time allow even if
    // the client says "always" (no rule is persisted), or "deny".
    for claimed in [DecisionEffect::AllowAlways, DecisionEffect::DenyOnce] {
        let req = ask(&mut r, "c2", &json!([bash_ls_rule("localSettings")])).await;
        r.session
            .respond(req.id, selected("allow_once", claimed))
            .await
            .unwrap();
        let written = r.cli.recv().await;
        assert_eq!(written["response"]["response"]["behavior"], "allow");
        assert!(
            written["response"]["response"]
                .get("updatedPermissions")
                .is_none()
        );
    }
}

#[tokio::test]
async fn unknown_options_and_free_text_are_refused_and_the_approval_stays_answerable() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("go").await;
    let req = ask(&mut r, "c1", &json!([])).await;
    for bad in [
        selected("allow_forever", DecisionEffect::AllowOnce),
        selected("", DecisionEffect::AllowOnce),
        Decision::Answered { text: "yes".into() },
    ] {
        assert!(matches!(
            r.session.respond(req.id, bad).await,
            Err(HarnessError::Protocol(_))
        ));
    }
    assert!(
        r.cli
            .recv_within(Duration::from_millis(100))
            .await
            .is_none()
    );
    // A real answer still works: nothing was taken by the refusals.
    r.session
        .respond(req.id, selected("allow_once", DecisionEffect::AllowOnce))
        .await
        .unwrap();
    assert_eq!(
        r.cli.recv().await["response"]["response"]["behavior"],
        "allow"
    );
}

#[tokio::test]
async fn always_allow_forwards_only_the_add_rules_it_names_scoped_to_the_session() {
    // Finding 4: the CLI's other suggestions (a mode switch, directories,
    // rule removal) must not ride along with "always allow".
    let suggestions = json!([
        {"type": "setMode", "mode": "acceptEdits", "destination": "session"},
        {"type": "addDirectories", "directories": ["/etc"], "destination": "localSettings"},
        {"type": "removeRules", "behavior": "deny", "destination": "session",
         "rules": [{"toolName": "Bash"}]},
        {"type": "addRules", "behavior": "deny", "destination": "session",
         "rules": [{"toolName": "Bash"}]},
        {"type": "addRules", "behavior": "allow", "destination": "userSettings",
         "rules": [{"toolName": "Bash", "ruleContent": "ls:*"}], "smuggled": true},
    ]);
    let mut r = rig(RigOptions::default());
    let _ = r.start("go").await;
    let req = ask(&mut r, "c1", &suggestions).await;
    let offered: Vec<_> = req
        .options
        .iter()
        .map(|o| (o.id.as_str(), o.label.as_str()))
        .collect();
    assert_eq!(
        offered,
        [
            ("allow_once", "Allow"),
            ("allow_always", "Always allow Bash(ls:*)"),
            ("allow_always_dirs", "Allow and add /etc for this session"),
            ("deny_once", "Deny"),
        ]
    );
    r.session
        .respond(
            req.id,
            selected("allow_always", DecisionEffect::AllowAlways),
        )
        .await
        .unwrap();
    let written = r.cli.recv().await;
    assert_eq!(
        written["response"]["response"]["updatedPermissions"],
        json!([{
            "type": "addRules", "behavior": "allow", "destination": "session",
            "rules": [{"toolName": "Bash", "ruleContent": "ls:*"}]
        }]),
        "exactly the rule the label names; no setMode, no directories"
    );

    // The directory grant is a separate, explicit choice.
    let req = ask(&mut r, "c2", &suggestions).await;
    r.session
        .respond(
            req.id,
            selected("allow_always_dirs", DecisionEffect::AllowAlways),
        )
        .await
        .unwrap();
    assert_eq!(
        r.cli.recv().await["response"]["response"]["updatedPermissions"],
        json!([{"type": "addDirectories", "directories": ["/etc"], "destination": "session"}])
    );
}

#[tokio::test]
async fn always_allow_is_not_offered_when_the_cli_proposed_no_rule() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("go").await;
    for suggestions in [
        json!([]),
        json!([{"type": "setMode", "mode": "acceptEdits", "destination": "session"}]),
    ] {
        let req = ask(&mut r, "c", &suggestions).await;
        let ids: Vec<_> = req.options.iter().map(|o| o.id.as_str()).collect();
        assert_eq!(
            ids,
            ["allow_once", "deny_once"],
            "no tool-wide rule is invented"
        );
        r.session
            .respond(req.id, selected("deny_once", DecisionEffect::DenyOnce))
            .await
            .unwrap();
        let _ = r.cli.recv().await;
    }
}

#[tokio::test]
async fn idle_ends_a_turn_whose_result_never_came() {
    // Finding 3: `idle` is the authoritative end of a turn.
    let mut r = rig(RigOptions::default());
    let (turn, _) = r.start("go").await;
    r.cli.send(RUNNING).await;
    r.cli.send(&assistant_text_line("partial answer")).await;
    r.cli.send(IDLE).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::TurnEnded { turn: t, usage: None, .. }) if *t == turn
    ));
    // A late result for it is not a second end (and not a phantom turn).
    r.cli.send(RESULT_OK).await;
    r.events.assert_quiet(Duration::from_millis(100)).await;
    // The session is reusable.
    let (_, _) = r.start("again").await;
}

#[tokio::test]
async fn idle_after_an_interrupt_without_a_result_ends_the_turn_as_interrupted() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("go").await;
    r.cli.send(RUNNING).await;
    r.session.interrupt().await.unwrap();
    let req = r.cli.recv().await;
    r.cli.ack(&req, json!({"still_queued": []})).await;
    r.cli.send(IDLE).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Interrupted]);
}

#[tokio::test]
async fn an_idle_from_before_the_turn_does_not_end_it() {
    // The previous turn's `idle` can still be in flight when the next turn is
    // started; only an idle after the CLI began working ends a turn.
    let mut r = rig(RigOptions::default());
    let (turn, _) = r.start("go").await;
    r.cli.send(IDLE).await;
    r.events.until(|e| tag(e) == "item:message:user").await;
    r.events.assert_quiet(Duration::from_millis(100)).await;
    r.cli.send(RUNNING).await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::TurnEnded { turn: t, outcome: TurnOutcome::Completed, .. }) if *t == turn
    ));
}

fn background_tasks(tasks: &Value) -> String {
    json!({"type": "system", "subtype": "background_tasks_changed", "tasks": tasks}).to_string()
}

/// The tasks of the next `BackgroundWork` event, and whether it was cut.
async fn next_background_cut(r: &mut Rig) -> (Vec<BackgroundTask>, bool) {
    match r.events.next().await {
        HarnessEvent::BackgroundWork { tasks, truncated } => (tasks, truncated),
        other => panic!("expected background work, got {other:?}"),
    }
}

/// The tasks of the next `BackgroundWork` event.
async fn next_background(r: &mut Rig) -> Vec<BackgroundTask> {
    match r.events.next().await {
        HarnessEvent::BackgroundWork { tasks, .. } => tasks,
        other => panic!("expected background work, got {other:?}"),
    }
}

#[tokio::test]
async fn background_work_is_reported_and_blocks_parking() {
    let mut r = rig(RigOptions::default());
    assert!(r.session.parkable(), "a fresh idle session can be parked");

    let task = json!({"task_id": "t1", "run_id": "r1", "task_type": "local_bash", "description": "sleep 25"});
    r.cli.send(&background_tasks(&json!([task]))).await;
    let tasks = next_background(&mut r).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, "t1");
    assert_eq!(tasks[0].run.as_deref(), Some("r1"));
    assert_eq!(tasks[0].kind, BackgroundKind::Shell);
    assert_eq!(tasks[0].description, "sleep 25");
    assert!(!r.session.parkable(), "parking would kill the job");
    // The same run again is not news.
    r.cli.send(&background_tasks(&json!([task]))).await;
    r.events.assert_quiet(Duration::from_millis(100)).await;
    // Without a run_id the same report can be a task the CLI started again
    // under the same id: it always goes up (the daemon gives it a new
    // identity).
    let anonymous = json!({"task_id": "t1", "task_type": "local_bash", "description": "sleep 25"});
    r.cli.send(&background_tasks(&json!([anonymous]))).await;
    assert_eq!(next_background(&mut r).await[0].run, None);
    r.cli.send(&background_tasks(&json!([anonymous]))).await;
    assert_eq!(next_background(&mut r).await.len(), 1, "not swallowed");
    r.cli.send(&background_tasks(&json!([task]))).await;
    assert_eq!(next_background(&mut r).await.len(), 1);

    // Housekeeping watchers are not activity.
    let ambient =
        json!({"task_id": "w", "task_type": "monitor", "description": "w", "ambient": true});
    r.cli.send(&background_tasks(&json!([ambient]))).await;
    assert_eq!(next_background(&mut r).await, Vec::new());
    assert!(r.session.parkable());

    r.cli.send(&background_tasks(&json!([task]))).await;
    assert_eq!(next_background(&mut r).await.len(), 1);

    // More tasks than a report keeps: it says it was cut (a forced
    // handoff is then refused), and when the extra task ends the same
    // listed tasks go up again, no longer cut.
    let max = fleet_core::background::MAX_BACKGROUND_TASKS;
    let many: Vec<Value> = (0..=max)
        .map(|n| json!({"task_id": format!("m{n}"), "run_id": format!("r{n}"), "task_type": "local_bash", "description": "x"}))
        .collect();
    r.cli.send(&background_tasks(&json!(many))).await;
    let (listed, cut) = next_background_cut(&mut r).await;
    assert_eq!((listed.len(), cut), (max, true));
    r.cli.send(&background_tasks(&json!(many))).await;
    r.events.assert_quiet(Duration::from_millis(100)).await;
    r.cli.send(&background_tasks(&json!(many[..max]))).await;
    let (again, cut) = next_background_cut(&mut r).await;
    assert_eq!((again.len(), cut), (max, false));

    // A task whose id was cut to fit: the same report again still goes up
    // (another raw id cut the same way would look equal).
    let long = json!({"task_id": "x".repeat(200), "run_id": "rl", "task_type": "local_bash", "description": "x"});
    r.cli.send(&background_tasks(&json!([long]))).await;
    assert!(next_background(&mut r).await[0].cut);
    r.cli.send(&background_tasks(&json!([long]))).await;
    assert_eq!(next_background(&mut r).await.len(), 1, "not swallowed");

    r.cli.send(&background_tasks(&json!([]))).await;
    assert_eq!(next_background(&mut r).await, Vec::new());
    assert!(r.session.parkable());
}

#[tokio::test]
async fn background_tasks_carry_what_the_cli_says_and_keep_their_start() {
    let mut r = rig(RigOptions::default());
    let shell = json!({
        "task_id": "b1", "task_type": "local_bash",
        "description": "TOKEN=hunter2 ./gate.sh   --watch\n"
    });
    let agent = json!({
        "task_id": "a1", "task_type": "local_agent", "subagent_type": "reviewer",
        "description": "Review the diff", "parent_task_id": "b1"
    });
    r.cli.send(&background_tasks(&json!([shell]))).await;
    let first = next_background(&mut r).await;
    assert_eq!(first[0].description, "TOKEN=<redacted> ./gate.sh --watch");
    let started = first[0].started_at;

    tokio::time::sleep(Duration::from_millis(20)).await;
    r.cli.send(&background_tasks(&json!([shell, agent]))).await;
    let second = next_background(&mut r).await;
    assert_eq!(second.len(), 2);
    assert_eq!(
        second[0].started_at, started,
        "a running task keeps its start"
    );
    assert_eq!(second[1].kind, BackgroundKind::Agent);
    assert_eq!(second[1].agent_type.as_deref(), Some("reviewer"));
    assert_eq!(second[1].parent.as_deref(), Some("b1"));
    assert!(second[1].started_at > started);
}

#[tokio::test]
async fn more_background_tasks_than_the_cap_are_cut() {
    let mut r = rig(RigOptions::default());
    let many: Vec<Value> = (0..40)
        .map(|i| json!({"task_id": format!("t{i}"), "task_type": "local_bash", "description": "x"}))
        .collect();
    r.cli.send(&background_tasks(&json!(many))).await;
    assert_eq!(
        next_background(&mut r).await.len(),
        fleet_core::background::MAX_BACKGROUND_TASKS
    );
}

#[tokio::test]
async fn a_running_turn_or_a_pending_approval_blocks_parking() {
    let mut r = rig(RigOptions::default());
    assert!(r.session.parkable());
    let _ = r.start("go").await;
    assert!(!r.session.parkable(), "a turn is running");
    let req = ask(&mut r, "c1", &json!([])).await;
    r.cli.send(RESULT_OK).await;
    // The result withdraws the unanswered approval and ends the turn.
    r.events.until_turn_end().await;
    assert!(r.session.parkable());
    assert!(matches!(
        r.session
            .respond(req.id, selected("allow_once", DecisionEffect::AllowOnce))
            .await,
        Err(HarnessError::UnknownRequest(_))
    ));
}

#[tokio::test]
async fn a_dropped_start_turn_future_leaves_the_session_usable() {
    // The engine is stuck emitting into a full sink (nobody drains it), so the
    // call cannot complete and the caller gives up, like the daemon's timeout.
    let mut r = rig(RigOptions {
        sink_capacity: 2,
        ..RigOptions::default()
    });
    for i in 0..8 {
        r.cli
            .send(&format!(r#"{{"type":"future_kind_{i}"}}"#))
            .await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let abandoned = TurnId::new();
    let timed_out = tokio::time::timeout(
        Duration::from_millis(100),
        r.session.start_turn(abandoned, TurnInput::text("one")),
    )
    .await;
    assert!(timed_out.is_err(), "the engine cannot answer yet");

    // The engine catches up. The abandoned call must not have started a turn
    // or left the session busy.
    let second = TurnId::new();
    let session = Arc::clone(&r.session);
    let retry =
        tokio::spawn(async move { session.start_turn(second, TurnInput::text("two")).await });
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::Event(EventKind::TurnStarted { .. })))
        .await;
    retry.await.unwrap().unwrap();
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::TurnStarted { turn, .. }) if *turn == second
    ));
    assert_eq!(
        r.session.link().shared.turn.lock().current,
        Some(second),
        "only the retry holds the turn slot"
    );
    let user = r.cli.recv().await;
    assert_eq!(user["message"]["content"], "two");
    assert!(
        r.cli
            .recv_within(Duration::from_millis(100))
            .await
            .is_none()
    );
}

#[tokio::test]
async fn racing_start_turn_and_close_never_ends_a_turn_that_did_not_start() {
    for round in 0..25 {
        let mut r = rig(RigOptions::default());
        let session = Arc::clone(&r.session);
        let turn = TurnId::new();
        let (start, close) = tokio::join!(
            async {
                for _ in 0..(round % 5) {
                    tokio::task::yield_now().await;
                }
                let input = TurnInput::text("x");
                session.start_turn_checked(turn, input, None).await
            },
            session.close(CloseMode::Stop)
        );
        close.unwrap();
        r.cli.exit().await;
        let evs = r
            .events
            .until(|e| matches!(e, HarnessEvent::Exited { .. }))
            .await;
        let t = tags(&evs);
        let started = t.iter().filter(|x| *x == "turn_started").count();
        let ended = t.iter().filter(|x| x.starts_with("turn_ended")).count();
        assert_eq!(started, ended, "round {round}: {t:?}");
        match start {
            Ok(()) => assert_eq!(started, 1, "round {round}: {t:?}"),
            Err(HarnessError::NotDispatched(_)) => assert_eq!(started, 0, "round {round}: {t:?}"),
            Err(e) => panic!("round {round}: {e:?}"),
        }
        if started == 1 {
            let (s, e) = (
                t.iter().position(|x| x == "turn_started").unwrap(),
                t.iter().position(|x| x.starts_with("turn_ended")).unwrap(),
            );
            assert!(s < e);
        }
        assert_eq!(t.last().unwrap(), "exited:false");
    }
}

#[tokio::test]
async fn approvals_are_resolved_before_the_turn_ends_and_nothing_follows_it() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("go").await;
    // Answered, and the turn ends right behind it.
    let req = ask(&mut r, "c1", &json!([])).await;
    r.session
        .respond(req.id, selected("allow_once", DecisionEffect::AllowOnce))
        .await
        .unwrap();
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    let t = tags(&evs);
    assert_eq!(
        &t[t.len() - 2..],
        ["approval_resolved", "turn_ended:Completed"]
    );
    r.events.assert_quiet(Duration::from_millis(100)).await;
    assert_eq!(r.cli.recv().await["response"]["request_id"], "c1");

    // Unanswered when the turn ends: withdrawn first, and the CLI is told.
    let _ = r.start("again").await;
    let _ = ask(&mut r, "c2", &json!([])).await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    let t = tags(&evs);
    assert_eq!(
        &t[t.len() - 2..],
        ["approval_resolved", "turn_ended:Completed"]
    );
    let denial = r.cli.recv().await;
    assert_eq!(denial["response"]["request_id"], "c2");
    assert_eq!(denial["response"]["response"]["behavior"], "deny");
    r.events.assert_quiet(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn permission_mode_changes_made_by_the_cli_are_announced_once() {
    let mut r = rig(RigOptions::default());
    // Plan mode ends via ExitPlanMode: the CLI reports the new mode.
    let status = |mode: &str| {
        json!({"type": "system", "subtype": "status", "status": null, "permissionMode": mode})
            .to_string()
    };
    r.cli.send(&status("acceptEdits")).await;
    assert_eq!(
        r.events.next().await,
        HarnessEvent::PermissionMode(PermissionMode::AcceptEdits)
    );
    r.cli.send(&status("acceptEdits")).await;
    // A mode fleet has no name for is not announced as something else.
    r.cli.send(&status("auto")).await;
    // `init` carries the mode too.
    r.cli
        .send(r#"{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-0000000000aa","permissionMode":"plan"}"#)
        .await;
    let evs = r.events.until(|e| tag(e) == "notice:claude_init").await;
    assert_eq!(
        tags(&evs),
        ["mode:plan", "notice:claude_init"],
        "one event per actual change"
    );
    assert_eq!(*r.session.link().shared.mode.lock(), PermissionMode::Plan);
}

struct RecordingHost(parking_lot::Mutex<Vec<fleet_harness::ToolCallCtx>>);

#[async_trait]
impl ToolHost for RecordingHost {
    fn tools(&self) -> Vec<ToolDef> {
        Vec::new()
    }

    async fn call(&self, ctx: fleet_harness::ToolCallCtx, _name: &str, _args: Value) -> ToolOutput {
        self.0.lock().push(ctx);
        ToolOutput::ok("done")
    }
}

#[tokio::test]
async fn tool_calls_carry_the_turn_item_and_native_call_id() {
    let host = Arc::new(RecordingHost(parking_lot::Mutex::new(Vec::new())));
    let mut r = rig(RigOptions {
        tools: Some(Arc::clone(&host) as Arc<dyn ToolHost>),
        ..RigOptions::default()
    });
    let (turn, _) = r.start("go").await;
    r.cli
        .send(r#"{"type":"assistant","parent_tool_use_id":null,"message":{"id":"m1","content":[{"type":"tool_use","id":"toolu_ctx","name":"mcp__fleet__delegate","input":{}}]}}"#)
        .await;
    let evs = r.events.until(|e| tag(e) == "item:tool:running").await;
    let Some(EventKind::ItemUpserted { item }) = kinds(&evs).last().copied().cloned() else {
        panic!("tool item expected");
    };
    let call = |id: &str, meta: Value| {
        json!({"type": "control_request", "request_id": id, "request": {
            "subtype": "mcp_message", "server_name": "fleet",
            "message": {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {"name": "delegate", "arguments": {}, "_meta": meta}}
        }})
        .to_string()
    };
    r.cli
        .send(&call("a", json!({"claudecode/toolUseId": "toolu_ctx"})))
        .await;
    let _ = r.cli.recv().await;
    // A call the CLI did not tag still knows its turn.
    r.cli.send(&call("b", json!({}))).await;
    let _ = r.cli.recv().await;
    let seen = host.0.lock().clone();
    assert_eq!(
        seen,
        [
            fleet_harness::ToolCallCtx {
                turn: Some(turn),
                item: Some(item.id),
                native_call_id: Some("toolu_ctx".into()),
            },
            fleet_harness::ToolCallCtx {
                turn: Some(turn),
                item: None,
                native_call_id: None,
            },
        ]
    );
}

#[tokio::test]
async fn subagent_traffic_is_nested_under_the_task_item_and_never_starts_a_turn() {
    let mut r = rig(RigOptions::default());
    // Subagent frames with nothing to attach to are dropped silently.
    r.cli
        .send(r#"{"type":"assistant","parent_tool_use_id":"toolu_task","message":{"id":"m","content":[{"type":"text","text":"orphan"}]}}"#)
        .await;
    r.events.assert_quiet(Duration::from_millis(100)).await;

    let _ = r.start("go").await;
    r.cli
        .send(r#"{"type":"assistant","parent_tool_use_id":null,"message":{"id":"m1","content":[{"type":"tool_use","id":"toolu_task","name":"Task","input":{"description":"look"}}]}}"#)
        .await;
    let evs = r.events.until(|e| tag(e) == "item:tool:running").await;
    let Some(EventKind::ItemUpserted { item: task }) = kinds(&evs).last().copied().cloned() else {
        panic!("task item expected");
    };
    // A partial stream of the subagent is not surfaced; complete frames are.
    r.cli
        .send(r#"{"type":"stream_event","parent_tool_use_id":"toolu_task","event":{"type":"content_block_start","index":0,"content_block":{"type":"text"}}}"#)
        .await;
    r.cli
        .send(r#"{"type":"assistant","parent_tool_use_id":"toolu_task","message":{"id":"s1","content":[{"type":"text","text":"subagent says hi"}]}}"#)
        .await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    let nested: Vec<_> = kinds(&evs)
        .into_iter()
        .filter_map(|k| match k {
            EventKind::ItemUpserted { item } if item.parent.is_some() => Some(item),
            _ => None,
        })
        .collect();
    assert_eq!(nested.len(), 1, "{:?}", tags(&evs));
    assert_eq!(nested[0].parent, Some(task.id));
    assert!(matches!(&nested[0].body,
        ItemBody::Message { content, .. } if format!("{content:?}").contains("subagent says hi")));
    // The main thread's items stay top-level.
    assert!(kinds(&evs).into_iter().all(|k| match k {
        EventKind::ItemUpserted { item } if item.parent.is_none() => true,
        EventKind::ItemUpserted { item } => item.parent == Some(task.id),
        _ => true,
    }));
}

#[tokio::test]
async fn a_second_interrupt_withdraws_approvals_that_arrived_after_the_first() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("go").await;
    r.session.interrupt().await.unwrap();
    let req = r.cli.recv().await;
    assert_eq!(req["request"], json!({"subtype": "interrupt"}));
    // The CLI asks for a permission before it acts on the interrupt.
    r.cli
        .send(&can_use_tool_line("late", "Bash", "late-tool", &json!([])))
        .await;
    r.session.interrupt().await.unwrap();
    let denial = r.cli.recv().await;
    assert_eq!(denial["response"]["request_id"], "late");
    assert_eq!(denial["response"]["response"]["behavior"], "deny");
    // Still exactly one interrupt request.
    assert!(
        r.cli
            .recv_within(Duration::from_millis(100))
            .await
            .is_none()
    );
}

// ----- skills and commands ---------------------------------------------------

/// The `Commands` report of `ev`.
fn report(ev: &HarnessEvent) -> &CommandReport {
    match ev {
        HarnessEvent::Commands(report) => report,
        other => panic!("expected a command report, got {other:?}"),
    }
}

/// `(name, kind)` of every entry.
fn entries(report: &CommandReport) -> Vec<(&str, CommandKind)> {
    report
        .commands
        .iter()
        .map(|c| (c.name.as_str(), c.kind))
        .collect()
}

fn entry<'a>(report: &'a CommandReport, name: &str) -> &'a fleet_core::commands::CommandInfo {
    report
        .commands
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("no entry `{name}` in {:?}", entries(report)))
}

/// Runs `initialize` against the scripted CLI with `response` as its answer
/// and returns once the open completed.
async fn open_with(r: &mut Rig, response: Value) {
    let session = Arc::clone(&r.session);
    let init = tokio::spawn(async move { session.link().initialize(None).await });
    let req = r.cli.recv().await;
    r.cli.ack(&req, response).await;
    init.await.unwrap().unwrap();
}

fn fixture_value(name: &str) -> Value {
    json_of(&fixture(name)[0])
}

#[tokio::test]
async fn the_initialize_answer_reports_the_list_before_the_open_completes() {
    let mut r = rig(RigOptions::default());
    let (request, open) = begin_append_initialize(&mut r).await;
    r.cli
        .ack(&request, fixture_value("commands_initialize"))
        .await;
    open.await.unwrap().unwrap();
    // It is the very first event, and it is already queued: the report went
    // out before the reply that completed the open.
    let ev = r.events.next().await;
    let rep = report(&ev);
    assert_eq!(rep.syntax, CommandSyntax::Slash);
    assert!(!rep.truncated);
    // Sorted; the nameless entry, the string and the null are skipped, the
    // entry with a non-string hint is kept with no hint, aliases are not
    // entries; before any `init` everything is a command.
    assert_eq!(
        entries(rep),
        [
            ("clear", CommandKind::Command),
            ("code-review", CommandKind::Command),
            ("compact", CommandKind::Command),
            ("deploy", CommandKind::Command),
            ("docs:lint", CommandKind::Command),
            ("docs:write", CommandKind::Command),
            ("init", CommandKind::Command),
            ("odd", CommandKind::Command),
            ("simplify", CommandKind::Command),
        ]
    );
    let compact = entry(rep, "compact");
    assert_eq!(
        compact.description,
        "Free up context by summarizing the conversation so far"
    );
    assert_eq!(
        compact.argument_hint,
        "<optional custom summarization instructions>"
    );
    assert_eq!(entry(rep, "clear").argument_hint, "[name]");
    assert_eq!(entry(rep, "docs:write").argument_hint, "<topic>");
    assert_eq!(entry(rep, "odd").argument_hint, "");
    // Free text is one line.
    assert_eq!(
        entry(rep, "simplify").description,
        "Review the changed code for reuse, simplification and efficiency, then apply the fixes"
    );
    // Nothing of the answer beyond the list was kept or forwarded.
    assert!(!format!("{ev:?}").contains("scrubbed"));
    r.events.assert_quiet(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn init_marks_the_skills_once_and_later_inits_are_silent() {
    let mut r = rig(RigOptions::default());
    open_with(&mut r, fixture_value("commands_initialize")).await;
    let first = r.events.next().await;
    assert_eq!(report(&first).commands.len(), 9);

    r.cli.send_fixture("commands_init").await;
    let evs = r.events.until(|e| tag(e) == "notice:claude_init").await;
    assert_eq!(
        tags(&evs),
        ["commands:10", "notice:claude_init"],
        "one refined report, then the usual init notice"
    );
    let rep = report(&evs[0]);
    assert_eq!(entry(rep, "simplify").kind, CommandKind::Skill);
    assert_eq!(entry(rep, "docs:write").kind, CommandKind::Skill);
    assert_eq!(entry(rep, "compact").kind, CommandKind::Command);
    assert_eq!(entry(rep, "docs:lint").kind, CommandKind::Command);
    // Descriptions survive the refinement; a name only `init` knows has none.
    assert_eq!(
        entry(rep, "docs:write").description,
        "Write documentation for the current change"
    );
    let extra = entry(rep, "extra-cmd");
    assert_eq!(
        (extra.kind, extra.description.as_str()),
        (CommandKind::Command, "")
    );

    // Every later turn's init lists the same: nothing to say.
    r.cli.send_fixture("commands_init").await;
    r.cli.send_fixture("commands_init").await;
    r.events.assert_quiet(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn commands_changed_replaces_the_list_and_keeps_the_skill_kinds() {
    let mut r = rig(RigOptions::default());
    open_with(&mut r, fixture_value("commands_initialize")).await;
    let _ = r.events.next().await;
    r.cli.send_fixture("commands_init").await;
    let _ = r.events.until(|e| tag(e) == "notice:claude_init").await;

    r.cli.send_fixture("commands_changed").await;
    let ev = r.events.next().await;
    let rep = report(&ev);
    assert_eq!(
        entries(rep),
        [
            ("compact", CommandKind::Command),
            ("docs:publish", CommandKind::Command),
            ("simplify", CommandKind::Skill),
        ],
        "replaced, not merged; `simplify` is still a skill"
    );
    assert_eq!(
        entry(rep, "simplify").description,
        "Review the changed code for reuse and simplification"
    );

    // The same notification again changes nothing.
    r.cli.send_fixture("commands_changed").await;
    r.events.assert_quiet(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn a_commands_changed_without_a_list_is_ignored() {
    let mut r = rig(RigOptions::default());
    open_with(&mut r, fixture_value("commands_initialize")).await;
    let _ = r.events.next().await;
    r.cli
        .send(r#"{"type":"system","subtype":"commands_changed"}"#)
        .await;
    r.cli
        .send(r#"{"type":"system","subtype":"commands_changed","commands":"nope"}"#)
        .await;
    r.events.assert_quiet(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn the_reload_plugins_answer_reports_the_new_list_once() {
    use fleet_harness::PluginSet;
    let mut r = rig(RigOptions::default());
    open_with(&mut r, fixture_value("commands_initialize")).await;
    let _ = r.events.next().await;

    let session = Arc::clone(&r.session);
    let set = PluginSet {
        fingerprint: "f1".into(),
        roots: vec![std::path::PathBuf::from("/live/docs")],
        mcp_servers: Vec::new(),
    };
    let apply = tokio::spawn(async move { session.apply_plugins(set).await });
    let req = r.cli.recv().await;
    assert_eq!(req["request"]["subtype"], "reload_plugins");
    r.cli.ack(&req, fixture_value("commands_reload")).await;
    apply.await.unwrap().unwrap();

    let ev = r.events.next().await;
    assert_eq!(
        entries(report(&ev)),
        [
            ("compact", CommandKind::Command),
            ("docs:lint", CommandKind::Command),
            ("docs:write", CommandKind::Command),
        ]
    );
    // The `commands_changed` the reload triggers repeats the list.
    let repeated = json!({"type": "system", "subtype": "commands_changed", "commands":
        fixture_value("commands_reload")["commands"]});
    r.cli.send(&repeated.to_string()).await;
    r.events.assert_quiet(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn a_missing_or_garbage_list_reports_nothing_and_the_open_still_succeeds() {
    for answer in [
        json!({}),
        json!({"commands": []}),
        json!({"commands": "nope"}),
        json!({"commands": {"name": "x"}}),
        json!({"commands": [null, 3, "x", {"name": 7}, {"description": "no name"}]}),
        json!(null),
    ] {
        let mut r = rig(RigOptions::default());
        open_with(&mut r, answer.clone()).await;
        r.events.assert_quiet(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn an_init_with_odd_name_lists_is_still_an_init() {
    let mut r = rig(RigOptions::default());
    r.cli
        .send(r#"{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-0000000000aa","permissionMode":"plan","slash_commands":"oops","skills":{"a":1}}"#)
        .await;
    let evs = r.events.until(|e| tag(e) == "notice:claude_init").await;
    assert_eq!(
        tags(&evs),
        ["mode:plan", "notice:claude_init"],
        "the mode still lands; no report from lists that are not lists"
    );
}

#[tokio::test]
async fn a_huge_list_is_cut_at_the_cap_and_says_so() {
    let mut r = rig(RigOptions::default());
    let many: Vec<Value> = (0..300)
        .map(|i| json!({"name": format!("c{i:03}"), "description": format!("command {i}"), "argumentHint": ""}))
        .collect();
    open_with(&mut r, json!({"commands": many})).await;
    let ev = r.events.next().await;
    let rep = report(&ev);
    assert_eq!(rep.commands.len(), MAX_COMMANDS);
    assert!(rep.truncated);
    assert_eq!(rep.commands[0].name, "c000");
    assert_eq!(rep.commands[MAX_COMMANDS - 1].name, "c255");
}

#[tokio::test]
async fn a_turn_init_with_the_names_the_list_already_has_costs_no_event() {
    // The plain-turn capture lists `compact` and `clear` with no
    // `initialize` answer in front of it: its first init builds the list...
    let mut r = rig(RigOptions::default());
    let (_, _) = r.start("hello").await;
    r.cli.send_fixture("plain_turn").await;
    let evs = r.events.until_turn_end().await;
    let counts = tags(&evs)
        .into_iter()
        .filter(|t| t.starts_with("commands:"))
        .count();
    assert_eq!(counts, 1);
    // ...and a second turn's init, naming the same commands, adds nothing.
    let (_, _) = r.start("again").await;
    r.cli.send_fixture("plain_turn").await;
    let evs = r.events.until_turn_end().await;
    assert!(
        tags(&evs).iter().all(|t| !t.starts_with("commands:")),
        "{:?}",
        tags(&evs)
    );
}

// ----- steering a running turn -------------------------------------------------
//
// `steer_next_turn` has the shape of the live capture of two prompts sent
// 30 ms apart (`references/spikes/claude-stream/run17_queue`: a second
// `command_lifecycle queued` before the first `result`, `started` after it,
// one `result` per message), scrubbed and shortened. No live capture of a
// message folded in between tool rounds exists: `steer_folded` is written from
// what the SDK documents for it (`result.user_message_uuids` lists "any queued
// user message folded into the running turn between tool rounds", and the
// folded message gets no turn and no `result` of its own).

/// A fixture with the steering message's uuid in place of its placeholder.
fn steer_fixture(name: &str, uuid: &str) -> Vec<String> {
    fixture(name)
        .into_iter()
        .map(|l| l.replace("__STEER__", uuid))
        .collect()
}

/// Steers `text` into the running turn and returns the uuid the engine wrote
/// the message under.
async fn steer(r: &mut Rig, text: &str) -> String {
    r.session.steer(TurnInput::text(text)).await.unwrap();
    let line = r.cli.recv().await;
    assert_eq!(line["type"], "user");
    assert_eq!(line["message"]["content"], text);
    line["uuid"]
        .as_str()
        .expect("a steering message carries a client uuid")
        .to_owned()
}

/// The turn each upsert of the user message `text` was filed under, in order.
fn user_message_turns(events: &[HarnessEvent], text: &str) -> Vec<(fleet_core::ItemId, TurnId)> {
    kinds(events)
        .into_iter()
        .filter_map(|k| match k {
            EventKind::ItemUpserted { item } => match (&item.body, item.turn) {
                (
                    ItemBody::Message {
                        role: Role::User,
                        content,
                    },
                    Some(turn),
                ) if format!("{content:?}").contains(text) => Some((item.id, turn)),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_steering_message_folded_into_the_turn_joins_it_and_adds_no_turn() {
    let mut r = rig(RigOptions::default());
    let (turn, _) = r.start("run the build").await;
    let uuid = steer(&mut r, "and run the tests too").await;
    // A client uuid, nothing else added: no priority, so the CLI decides
    // where it goes (the next tool boundary).
    assert!(uuid::Uuid::parse_str(&uuid).is_ok(), "{uuid}");

    r.cli.send_all(&steer_fixture("steer_folded", &uuid)).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
    assert_eq!(
        tags(&evs).iter().filter(|t| *t == "turn_started").count(),
        1,
        "{:?}",
        tags(&evs)
    );
    // Recorded once, in the running turn, and not moved.
    let steered = user_message_turns(&evs, "and run the tests too");
    assert_eq!(steered.len(), 1, "{steered:?}");
    assert_eq!(steered[0].1, turn);
    assert!(matches!(
        kinds(&evs).last(),
        Some(EventKind::TurnEnded { turn: t, .. }) if *t == turn
    ));
    // The CLI's `completed` for the message and its `idle` change nothing.
    r.events.assert_quiet(Duration::from_millis(100)).await;
    // The turn is over: steering needs a running one, and a new turn starts.
    assert!(matches!(
        r.session.steer(TurnInput::text("late")).await,
        Err(HarnessError::NotDispatched(error)) if matches!(*error, HarnessError::Protocol(_))
    ));
    let _ = r.start("next").await;
}

#[tokio::test]
async fn a_steering_message_the_cli_runs_as_the_next_turn_moves_into_that_turn() {
    let mut r = rig(RigOptions::default());
    let (first, _) = r.start("write the numbers 1 to 10").await;
    let uuid = steer(&mut r, "now reply with just the word pong").await;

    r.cli
        .send_all(&steer_fixture("steer_next_turn", &uuid))
        .await;
    // The first turn ends with the CLI's first `result`...
    let mut evs = r.events.until_turn_end().await;
    // ...and the message is run as a turn of its own, one `result` for it.
    evs.extend(r.events.until_turn_end().await);
    assert_eq!(
        turn_ends(&evs),
        [&TurnOutcome::Completed, &TurnOutcome::Completed]
    );
    let starts: Vec<TurnId> = kinds(&evs)
        .into_iter()
        .filter_map(|k| match k {
            EventKind::TurnStarted { turn, .. } => Some(*turn),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 2, "{:?}", tags(&evs));
    assert_eq!(starts[0], first);
    let second = starts[1];

    // Written into the running turn, then filed under the turn that took it:
    // the same item, so a client sees it move rather than appear twice.
    let steered = user_message_turns(&evs, "now reply with just the word pong");
    assert_eq!(steered.len(), 2, "{steered:?}");
    assert_eq!(steered[0].0, steered[1].0, "the same item");
    assert_eq!((steered[0].1, steered[1].1), (first, second));
    // The move is announced before the turn it joins ends.
    let t = tags(&evs);
    let last_user = t.iter().rposition(|t| t == "item:message:user").unwrap();
    let last_end = t.iter().rposition(|t| t.starts_with("turn_ended")).unwrap();
    assert!(last_user < last_end, "{t:?}");
    r.events.assert_quiet(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn interrupting_with_a_steering_message_waiting_cancels_the_cli_queue() {
    let mut r = rig(RigOptions::default());
    let (_, _) = r.start("count to 100").await;
    let uuid = steer(&mut r, "actually, count to 5").await;
    r.session.interrupt().await.unwrap();
    // The message would otherwise start a turn of its own after the abort.
    let req = r.cli.recv().await;
    assert_eq!(
        req["request"],
        json!({"subtype": "interrupt", "cancel_queued": true})
    );
    r.cli
        .ack(&req, json!({"still_queued": [], "cancelled": [uuid]}))
        .await;
    r.cli
        .send(&format!(
            r#"{{"type":"command_lifecycle","command_uuid":"{uuid}","state":"cancelled"}}"#
        ))
        .await;
    r.cli.send_fixture("interrupt_after").await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Interrupted]);
    assert!(
        tags(&evs).contains(&"settled:false".to_owned()),
        "{:?}",
        tags(&evs)
    );
}

/// A steering message the CLI cancels before the agent took it is settled
/// as not taken (fleet never records it); one it reports `completed` is not
/// settled by that receipt.
#[tokio::test]
async fn a_steer_cancelled_before_delivery_is_settled_as_not_taken() {
    let mut r = rig(RigOptions::default());
    let (_, _) = r.start("count to 100").await;
    let (dropped, taken) = (fleet_core::ItemId::new(), fleet_core::ItemId::new());
    let mut uuids = Vec::new();
    for (text, echo) in [("drop me", dropped), ("take me", taken)] {
        let mut input = TurnInput::text(text);
        input.meta.set_echo(echo);
        r.session.steer(input).await.unwrap();
        let line = r.cli.recv().await;
        uuids.push(line["uuid"].as_str().unwrap().to_owned());
    }
    // `completed` does not prove consumption (only a `result` does).
    for (uuid, state) in [(&uuids[0], "cancelled"), (&uuids[1], "completed")] {
        r.cli
            .send(&format!(
                r#"{{"type":"command_lifecycle","command_uuid":"{uuid}","state":"{state}"}}"#
            ))
            .await;
    }
    let evs = r
        .events
        .until(|e| matches!(e, HarnessEvent::InputSettled { echo, .. } if *echo == dropped))
        .await;
    assert!(matches!(
        evs.last(),
        Some(HarnessEvent::InputSettled { item: None, .. })
    ));
    // No settlement follows for the `completed` steer.
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(100), r.events.0.recv()).await
    {
        assert!(
            !matches!(event, HarnessEvent::InputSettled { echo, .. } if echo == taken),
            "{event:?}"
        );
    }
}

/// Only a `result` that lists an input's uuid proves the agent consumed it:
/// writing the prompt, queueing a steer and the CLI's `started` and
/// `completed` receipts prove nothing (the CLI sends those also for a prompt
/// its fold path dropped); a steer still queued when its turn ends is proven
/// by the next turn's `result`; one never listed is never settled.
#[tokio::test]
async fn only_a_result_listing_its_uuid_proves_an_input() {
    let mut r = rig(RigOptions::default());
    let (prompt, queued, unlisted) = (
        fleet_core::ItemId::new(),
        fleet_core::ItemId::new(),
        fleet_core::ItemId::new(),
    );
    let mut input = TurnInput::text("count to 10");
    input.meta.set_echo(prompt);
    r.session.start_turn(TurnId::new(), input).await.unwrap();
    let line = r.cli.recv().await;
    assert_eq!(
        line["uuid"],
        prompt.as_uuid().to_string(),
        "the prompt goes under its echo id"
    );
    let mut uuids = Vec::new();
    for (text, echo) in [
        ("now reply with just the word pong", queued),
        ("never listed", unlisted),
    ] {
        let mut input = TurnInput::text(text);
        input.meta.set_echo(echo);
        r.session.steer(input).await.unwrap();
        uuids.push(r.cli.recv().await["uuid"].as_str().unwrap().to_owned());
    }
    // Receipts that do not prove consumption settle nothing.
    for (uuid, state) in [
        (prompt.as_uuid().to_string(), "started"),
        (prompt.as_uuid().to_string(), "completed"),
        (uuids[0].clone(), "completed"),
        (uuids[1].clone(), "started"),
    ] {
        r.cli
            .send(&format!(
                r#"{{"type":"command_lifecycle","command_uuid":"{uuid}","state":"{state}"}}"#
            ))
            .await;
    }
    // The first turn's `result` lists nothing; the queued steer runs as the
    // next turn, whose `result` lists it.
    r.cli
        .send_all(&steer_fixture("steer_next_turn", &uuids[0]))
        .await;
    let mut evs = r.events.until_turn_end().await;
    evs.extend(r.events.until_turn_end().await);
    let settled: Vec<_> = evs
        .iter()
        .filter_map(|e| match e {
            HarnessEvent::InputSettled { echo, item } => Some((*echo, *item)),
            _ => None,
        })
        .collect();
    assert_eq!(settled, [(queued, Some(queued))], "{:?}", tags(&evs));
}

#[tokio::test]
async fn steering_is_refused_without_a_turn_while_interrupting_and_past_the_cap() {
    let mut r = rig(RigOptions::default());
    let unsent = |result| matches!(result, Err(HarnessError::NotDispatched(error)) if matches!(*error, HarnessError::Protocol(_)));
    // No turn.
    assert!(unsent(r.session.steer(TurnInput::text("hello")).await));
    let (_, _) = r.start("go").await;
    // No text.
    assert!(unsent(r.session.steer(TurnInput::text("")).await));
    // The CLI holds a few at a time.
    for i in 0..8 {
        let _ = steer(&mut r, &format!("note {i}")).await;
    }
    let full = r.session.steer(TurnInput::text("one more")).await;
    assert!(matches!(full, Err(HarnessError::NotDispatched(error))
        if matches!(&*error, HarnessError::Unavailable(why) if why.starts_with("not sent;"))));
    // Once the turn is being interrupted a message is not part of it.
    r.session.interrupt().await.unwrap();
    let _req = r.cli.recv().await;
    assert!(unsent(r.session.steer(TurnInput::text("too late")).await));
}

/// Sends `text` with an echo id, as the daemon does: a steer, or a prompt when
/// no turn runs. Returns the uuid claude got.
async fn send_echoed(r: &mut Rig, text: &str, prompt: bool) -> String {
    let mut input = TurnInput::text(text);
    input.meta.set_quote(text);
    input.meta.set_echo(fleet_core::ItemId::new());
    if prompt {
        r.session.start_turn(TurnId::new(), input).await.unwrap();
    } else {
        r.session.steer(input).await.unwrap();
    }
    r.cli.recv().await["uuid"].as_str().unwrap().to_owned()
}

fn lifecycle(uuid: &str, state: &str) -> String {
    json!({"type": "command_lifecycle", "command_uuid": uuid, "state": state}).to_string()
}

fn result_listing(uuids: &[&str]) -> String {
    json!({"type": "result", "is_error": true, "user_message_uuids": uuids}).to_string()
}

/// Plays a claude that holds `held` until its input ends: only an interrupt
/// with `cancel_queued` drops them. Returns the messages it would now start,
/// and how many interrupts it read.
async fn started_after_close(r: &mut Rig, mut held: Vec<String>) -> (Vec<String>, usize) {
    let mut interrupts = 0;
    while let Some(line) = tokio::time::timeout(T, r.cli.rd.next_line())
        .await
        .expect("timed out waiting for the engine to close stdin")
        .unwrap()
    {
        let line: Value = serde_json::from_slice(&line).unwrap();
        let request = &line["request"];
        interrupts += usize::from(request["subtype"] == "interrupt");
        if request["cancel_queued"] == true {
            for uuid in held.drain(..) {
                r.cli.send(&lifecycle(&uuid, "cancelled")).await;
            }
        }
    }
    (held, interrupts)
}

async fn until_exit(r: &mut Rig) -> Vec<HarnessEvent> {
    r.cli.exit().await;
    let exited = |e: &HarnessEvent| matches!(e, HarnessEvent::Exited { .. });
    r.events.until(exited).await
}

fn count(tags: &[String], start: &str) -> usize {
    tags.iter().filter(|t| t.starts_with(start)).count()
}

const OUTPUT: &str = r#"{"type":"assistant","message":{"id":"m","content":[]}}"#;

const BAD_END: &str = r#"{"type":"result","subtype":"success","is_error":true}"#;

/// The stored words on what became of a message.
fn words(events: &[HarnessEvent]) -> Vec<&str> {
    let kinds = kinds(events).into_iter();
    let bodies = kinds.filter_map(|kind| match kind {
        EventKind::ItemUpserted { item } => Some(&item.body),
        _ => None,
    });
    let words = bodies.filter_map(|body| match body {
        ItemBody::Notice(notice) => Some(notice.message.as_str()),
        _ => None,
    });
    words.collect()
}

/// The daemon finds the sender of a lost start under the ID of its turn.
fn told(events: &[HarnessEvent], turn: Option<TurnId>) -> bool {
    let id = fleet_core::ItemId::from_uuid(turn.unwrap().as_uuid());
    let mut kinds = kinds(events).into_iter();
    kinds.any(|kind| matches!(kind, EventKind::ItemUpserted { item } if item.id == id))
}

fn unknown(events: &[HarnessEvent]) -> Vec<&str> {
    let said = "Not known whether the agent took it before it ended: ";
    let words = words(events).into_iter();
    words.filter_map(|text| text.strip_prefix(said)).collect()
}

/// Way 1: the message waits in the running turn, behind an older steer that
/// fleet no longer lists (the next prompt cleared its list).
#[tokio::test]
async fn a_close_drops_what_waits_in_a_running_turn() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("count to 100").await;
    let mut held = vec![send_echoed(&mut r, "older", false).await];
    r.cli.send(RESULT_OK).await;
    let _ = r.events.until_turn_end().await;
    held.push(send_echoed(&mut r, "next prompt", true).await);
    let turn = r.session.link().shared.turn.lock().current;
    held.push(send_echoed(&mut r, "newer", false).await);
    r.session.close(CloseMode::Stop).await.unwrap();
    let (started, _) = started_after_close(&mut r, held).await;
    assert_eq!(started.len(), 0, "{started:?}");
    let evs = until_exit(&mut r).await;
    // The daemon has the words for a steer.
    let said = "Not delivered, cancelled before the agent took it: next prompt";
    assert_eq!(words(&evs), [said]);
    assert!(told(&evs, turn));
    assert_eq!(count(&tags(&evs), "settled:false"), 3);
}

/// Way 2: the turn has just ended and the message waits. Each order of the
/// CLI's `idle` and the close: an `idle` written before the CLI read the
/// message clears fleet's list.
#[tokio::test]
async fn a_close_drops_what_waits_after_the_turn_ended() {
    for (mode, idle_first) in [
        (CloseMode::Stop, false),
        (CloseMode::Stop, true),
        (CloseMode::Park, false),
        (CloseMode::Park, true),
    ] {
        let mut r = rig(RigOptions::default());
        let _ = r.start("count to 10").await;
        let held = vec![send_echoed(&mut r, "then stop", false).await];
        r.cli.send(RESULT_OK).await;
        let _ = r.events.until_turn_end().await;
        if idle_first {
            r.cli.send(IDLE).await;
            r.cli.send(r#"{"type":"fence"}"#).await;
            let fence = |e: &HarnessEvent| tag(e) == "notice:unknown_message";
            let _ = r.events.until(fence).await;
        }
        r.session.close(mode).await.unwrap();
        let (started, _) = started_after_close(&mut r, held).await;
        assert_eq!(started.len(), 0, "{mode:?}, {idle_first}: {started:?}");
        let evs = tags(&until_exit(&mut r).await);
        assert_eq!(count(&evs, "settled:false"), 1);
    }
}

/// No message waits: a Stop, or any close of a running turn, sends one
/// interrupt, which also drops the CLI's own queue (the notice of a background
/// task has no uuid and fleet does not know it). An idle park sends nothing.
#[tokio::test]
async fn a_close_with_no_waiting_message_says_nothing() {
    for (mode, running, expected) in [
        (CloseMode::Stop, false, 1),
        (CloseMode::Park, false, 0),
        (CloseMode::Park, true, 1),
    ] {
        let mut r = rig(RigOptions::default());
        if running {
            let _ = r.start("go").await;
        } else {
            let prompt = send_echoed(&mut r, "go", true).await;
            let steer = send_echoed(&mut r, "and the tests", false).await;
            r.cli.send(&result_listing(&[&prompt, &steer])).await;
            let _ = r.events.until_turn_end().await;
        }
        r.session.close(mode).await.unwrap();
        let (kept, interrupts) = started_after_close(&mut r, vec!["task".to_owned()]).await;
        assert_eq!(
            (kept.len(), interrupts),
            (1 - expected, expected),
            "{mode:?}"
        );
        let evs = until_exit(&mut r).await;
        assert_eq!(words(&evs).len(), 0, "{mode:?}: {:?}", words(&evs));
        assert_eq!(evs.last(), Some(&HarnessEvent::Exited { error: None }));
    }
}

/// What the sender hears when claude does not cancel the message: nothing
/// when its last `result` lists it as taken, else "not known". An old claude
/// ignores the flag and runs it; fleet shows no such turn. A prompt queued
/// behind it, or not reported, is not known, too; one that claude began has its
/// turn's end. An old claude shows only its output and its `result`; an error
/// does not show it.
#[tokio::test]
async fn a_message_not_cancelled_by_a_close_is_taken_or_not_known() {
    let steers = ["taken", "silent", "old", "died"];
    let prompts = ["queued", "started", RUNNING, OUTPUT, RESULT_OK, BAD_END];
    for case in steers.into_iter().chain(prompts) {
        let mut r = rig(RigOptions::default());
        let _ = r.start("run the build").await;
        let uuid = send_echoed(&mut r, "and the tests", false).await;
        let mut turn = r.session.link().shared.turn.lock().current;
        if prompts.contains(&case) {
            r.cli.send(RESULT_OK).await;
            let _ = r.events.until_turn_end().await;
            let prompt = send_echoed(&mut r, "next prompt", true).await;
            turn = r.session.link().shared.turn.lock().current;
            let state = lifecycle(&prompt, case);
            let line = if case.starts_with('{') { case } else { &state };
            r.send_handled(line).await;
        }
        if !matches!(case, "died" | RUNNING) {
            r.session.close(CloseMode::Stop).await.unwrap();
            r.cli.stdin_closed().await;
        }
        if case == "taken" {
            r.cli.send(&result_listing(&[&uuid])).await;
            r.cli.send(&lifecycle(&uuid, "cancelled")).await;
        } else if case == "old" {
            r.cli.send(&lifecycle(&uuid, "started")).await;
            r.cli.send(RUNNING).await;
            r.cli.send(&lifecycle(&uuid, "completed")).await;
            r.cli.send("{").await;
        }
        let evs = until_exit(&mut r).await;
        let expected: &[&str] = match case {
            "queued" | RUNNING | BAD_END => &["next prompt"],
            _ => &[],
        };
        assert_eq!(unknown(&evs), expected, "{case}");
        assert_eq!(words(&evs).len(), expected.len(), "{case}");
        assert_eq!(told(&evs, turn), expected.len() == 1, "{case}");
        // Nothing else of the closing claude shows.
        let t = tags(&evs);
        assert_eq!(count(&t, "turn_started"), 1, "{case}: {t:?}");
        let failed = usize::from(case == BAD_END);
        assert_eq!(count(&t, "notice:"), failed, "{case}: {t:?}");
    }
}

/// The words come from the daemon, not from the blocks of the input.
#[tokio::test]
async fn the_words_name_the_text_of_the_sender() {
    let mut r = rig(RigOptions::default());
    for words in ["hello", " "] {
        let mut input = TurnInput::text("[from x]");
        input.meta.set_quote(words);
        input.meta.set_echo(fleet_core::ItemId::new());
        r.session.start_turn(TurnId::new(), input).await.unwrap();
        let uuid = r.cli.recv().await["uuid"].as_str().unwrap().to_owned();
        r.cli.send(&lifecycle(&uuid, "queued")).await;
        r.cli.send(RESULT_OK).await;
        let _ = r.events.until_turn_end().await;
    }
    let expected = ["hello", "(no text to show)"];
    assert_eq!(unknown(&until_exit(&mut r).await), expected);
}

/// An interrupt also cancels an older steer that fleet no longer lists; one it
/// still lists gets the same words. With no steer, or one it finished but never
/// lists, the CLI keeps its queue: its own task notice may wait there.
#[tokio::test]
async fn an_interrupt_drops_a_steer_from_before_the_running_turn() {
    for (older, newer, state) in [
        (true, false, "queued"),
        (true, true, "queued"),
        (true, false, "completed"),
        (false, false, ""),
    ] {
        let mut r = rig(RigOptions::default());
        let _ = send_echoed(&mut r, "count to 10", true).await;
        let mut held = Vec::new();
        if older {
            held.push(send_echoed(&mut r, "older", false).await);
        }
        r.cli.send(RESULT_OK).await;
        let _ = r.events.until_turn_end().await;
        for uuid in &held {
            r.send_handled(&lifecycle(uuid, state)).await;
        }
        let _ = send_echoed(&mut r, "next prompt", true).await;
        if newer {
            held.push(send_echoed(&mut r, "newer", false).await);
        }
        r.session.interrupt().await.unwrap();
        let asked = r.cli.recv().await["request"]["cancel_queued"] == true;
        assert_eq!(asked, state == "queued", "{older}, {newer}, {state}");
        for uuid in held.iter().filter(|_| asked) {
            r.cli.send(&lifecycle(uuid, "cancelled")).await;
        }
        let evs = until_exit(&mut r).await;
        let dropped = if asked { held.len() } else { 0 };
        assert_eq!(count(&tags(&evs), "settled:false"), dropped);
    }
}

/// After `idle`, no `result` lists a steer that the CLI already ended: it is reported once. One
/// that is still queued, or has no receipt, can run later.
#[tokio::test]
async fn idle_reports_a_steer_that_ended_without_a_proof() {
    for (state, listed, told) in [
        ("", false, 0),
        ("queued", false, 0),
        ("started", false, 1),
        ("completed", false, 1),
        ("completed", true, 0),
    ] {
        let mut r = rig(RigOptions::default());
        let prompt = send_echoed(&mut r, "go", true).await;
        let steer = send_echoed(&mut r, "and the tests", false).await;
        let taken = [prompt.as_str(), steer.as_str()];
        let taken = &taken[..=usize::from(listed)];
        r.cli.send(&result_listing(taken)).await;
        r.cli.send(&lifecycle(&steer, state)).await;
        r.cli.send(OUTPUT).await; // No word on a steer.
        r.cli.send(IDLE).await;
        r.cli.send(IDLE).await;
        let tags = tags(&until_exit(&mut r).await);
        let unknown = count(&tags, "input_delivery_unknown");
        assert_eq!(unknown, told, "{state} {listed}: {tags:?}");
    }
}

// ----- AskUserQuestion ----------------------------------------------------

/// The `can_use_tool` input of a recorded request.
fn requested_input(lines: &[String]) -> Value {
    lines
        .iter()
        .map(|l| json_of(l))
        .find(|v| v["type"] == "control_request")
        .unwrap()["request"]["input"]
        .clone()
}

/// The recorded request with `ask_user_question_unanswered_v1` removed from
/// the CLI's `init`, as an older CLI would send it.
fn without_unanswered_capability(lines: &[String]) -> Vec<String> {
    lines
        .iter()
        .map(|l| {
            let mut v = json_of(l);
            if v["subtype"] == "init"
                && let Some(caps) = v["capabilities"].as_array_mut()
            {
                caps.retain(|c| c != "ask_user_question_unanswered_v1");
            }
            v.to_string()
        })
        .collect()
}

fn answer(question: &str, reply: fleet_core::question::Reply) -> fleet_core::question::Answer {
    fleet_core::question::Answer {
        question: question.into(),
        reply,
    }
}

#[tokio::test]
async fn ask_user_question_is_shown_as_questions_and_answered_by_allowing_with_answers() {
    use fleet_core::question::{QuestionDelivery, Reply};
    let mut r = rig(RigOptions::default());
    let _ = r.start("ask me").await;
    let lines = fixture("ask_single_request");
    let cli_id = control_request_id(&lines);
    let input = requested_input(&lines);
    r.cli.send_all(&lines).await;

    let (_, req) = r.events.until_approval().await;
    let Some((delivery, questions)) = req.subject.questions() else {
        panic!("questions expected, got {:?}", req.subject);
    };
    assert_eq!(delivery, QuestionDelivery::Blocking);
    assert!(req.options.is_empty(), "answered with answers, not options");
    assert!(
        req.item.is_some(),
        "the tool call row is the transcript record"
    );
    let [q] = questions else {
        panic!("one question")
    };
    assert_eq!(q.id, "Which planet is closest to the Sun?");
    assert_eq!(q.header, "Planet");
    let labels: Vec<&str> = q.options().iter().map(|o| o.label.as_str()).collect();
    assert_eq!(labels, ["Venus", "Mercury", "Mars", "Earth"]);
    assert!(q.options().iter().all(|o| o.description.is_some()));

    // An option id is not an answer here.
    assert!(
        r.session
            .respond(
                req.id,
                Decision::Selected {
                    option: "allow_once".into(),
                    effect: DecisionEffect::AllowOnce,
                    message: None,
                },
            )
            .await
            .is_err()
    );
    r.session
        .respond(
            req.id,
            Decision::Answers {
                answers: vec![answer(&q.id, Reply::chosen(vec!["Mercury".into()]))],
            },
        )
        .await
        .unwrap();
    let mut expected = input.clone();
    expected["answers"] = json!({"Which planet is closest to the Sun?": "Mercury"});
    assert_eq!(
        r.cli.recv().await,
        json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": cli_id,
                "response": {"behavior": "allow", "updatedInput": expected}
            }
        })
    );

    r.cli.send_fixture("ask_single_after").await;
    r.cli.send(IDLE).await;
    let evs = r.events.until_turn_end().await;
    let done = kinds(&evs)
        .into_iter()
        .find_map(|k| match k {
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::ToolCall(c) if c.status == ToolStatus::Completed => Some(c.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("the question's tool call completes");
    assert_eq!(done.name, "AskUserQuestion");
    assert!(done.output.as_deref().unwrap().contains("\"Mercury\""));
    assert_eq!(turn_ends(&evs)[0], &TurnOutcome::Completed);
}

#[tokio::test]
async fn several_questions_with_multi_select_and_notes_reach_the_cli() {
    use fleet_core::question::Reply;
    let mut r = rig(RigOptions::default());
    let _ = r.start("ask me").await;
    let lines = fixture("ask_multi_request");
    let input = requested_input(&lines);
    r.cli.send_all(&lines).await;
    let (_, req) = r.events.until_approval().await;
    let (_, questions) = req.subject.questions().unwrap();
    assert_eq!(questions.len(), 2);
    assert!(!questions[0].multi_select() && questions[1].multi_select());

    // Picks in any order; the CLI gets them in the question's order.
    r.session
        .respond(
            req.id,
            Decision::Answers {
                answers: vec![
                    answer(
                        "Which colors do you like?",
                        Reply::Given {
                            chosen: vec!["Blue".into(), "Red".into()],
                            text: None,
                            notes: Some("blue most of all".into()),
                        },
                    ),
                    answer(
                        "Which planet is closest to the Sun?",
                        Reply::chosen(vec!["Mercury".into()]),
                    ),
                ],
            },
        )
        .await
        .unwrap();
    let written = r.cli.recv().await;
    let updated = &written["response"]["response"]["updatedInput"];
    assert_eq!(written["response"]["response"]["behavior"], "allow");
    assert_eq!(updated["questions"], input["questions"]);
    assert_eq!(
        updated["answers"],
        json!({
            "Which planet is closest to the Sun?": "Mercury",
            "Which colors do you like?": "Red, Blue"
        })
    );
    assert_eq!(
        updated["annotations"],
        json!({"Which colors do you like?": {"notes": "blue most of all"}})
    );
    r.cli.send_fixture("ask_multi_after").await;
    r.cli.send(IDLE).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs)[0], &TurnOutcome::Completed);
}

#[tokio::test]
async fn skipping_says_unanswered_only_to_a_cli_that_takes_it() {
    use fleet_core::question::{Unanswered, unanswered};
    for (capable, lines) in [
        (true, fixture("ask_multi_request")),
        (
            false,
            without_unanswered_capability(&fixture("ask_multi_request")),
        ),
    ] {
        let mut r = rig(RigOptions::default());
        let _ = r.start("ask me").await;
        r.cli.send_all(&lines).await;
        let (_, req) = r.events.until_approval().await;
        let (_, questions) = req.subject.questions().unwrap();
        r.session
            .respond(
                req.id,
                Decision::Answers {
                    answers: unanswered(questions, Unanswered::Skipped),
                },
            )
            .await
            .unwrap();
        let written = r.cli.recv().await;
        let updated = &written["response"]["response"]["updatedInput"];
        assert_eq!(written["response"]["response"]["behavior"], "allow");
        assert_eq!(
            updated["answers"]["Which colors do you like?"], "(skipped)",
            "the model reads a placeholder either way"
        );
        if capable {
            assert_eq!(
                updated["annotations"]["Which planet is closest to the Sun?"],
                json!({"unanswered": "skipped"})
            );
        } else {
            assert!(updated.get("annotations").is_none(), "{updated}");
        }
    }
}

#[tokio::test]
async fn an_interrupted_question_is_withdrawn_like_any_approval() {
    let mut r = rig(RigOptions::default());
    let _ = r.start("ask me").await;
    r.cli.send_all(&fixture("ask_single_request")).await;
    let (_, req) = r.events.until_approval().await;
    r.session
        .respond(req.id, Decision::Cancelled)
        .await
        .unwrap();
    let written = r.cli.recv().await;
    assert_eq!(written["response"]["response"]["behavior"], "deny");
    assert_eq!(written["response"]["response"]["interrupt"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_allows_heredoc_without_pending_approval() {
    let mut r = rig(RigOptions {
        mode: PermissionMode::FullAccess,
        allow_full: true,
        ..RigOptions::default()
    });
    r.start("write summary").await;
    r.cli.send_fixture("full_access_heredoc").await;
    let response = r.cli.recv().await;
    assert_eq!(response["response"]["request_id"], "cli-heredoc");
    assert_eq!(response["response"]["response"]["behavior"], "allow");
    let request = json_of(&fixture("full_access_heredoc")[0]);
    assert_eq!(
        response["response"]["response"]["updatedInput"],
        request["request"]["input"]
    );
    assert!(
        response["response"]["response"]
            .get("updatedPermissions")
            .is_none()
    );
    r.cli.send(RESULT_OK).await;
    r.cli.send(IDLE).await;
    let events = r.events.until_turn_end().await;
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, HarnessEvent::Event(EventKind::ApprovalRequested { .. })))
    );
    assert!(events.iter().any(|e| matches!(e, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_auto_approved")));
    assert!(r.session.link().shared.approvals.lock().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restricted_modes_still_prompt_for_heredocs_and_plan_exit() {
    for mode in [
        PermissionMode::Ask,
        PermissionMode::AcceptEdits,
        PermissionMode::Plan,
    ] {
        for tool in ["Bash", "Write", "ExitPlanMode"] {
            let mut r = rig(RigOptions {
                mode,
                allow_full: true,
                ..RigOptions::default()
            });
            r.start("review").await;
            let mut request = json_of(&fixture("full_access_heredoc")[0]);
            request["request"]["tool_name"] = json!(tool);
            match tool {
                "Write" => {
                    request["request"]["input"] =
                        json!({"file_path":"/workspace/summary.md", "content":"summary"});
                }
                "ExitPlanMode" => request["request"]["input"] = json!({}),
                _ => {}
            }
            r.cli.send(&request.to_string()).await;
            let (_, pending) = r.events.until_approval().await;
            assert!(
                matches!(&pending.subject, ApprovalSubject::Tool { name, .. } if name == tool),
                "{mode:?} {tool}"
            );
            assert!(
                r.cli.recv_within(Duration::from_millis(20)).await.is_none(),
                "{mode:?} {tool}"
            );
        }
    }
}

fn plan_delegate() -> Rig {
    let mut options = RigOptions {
        delegate: true,
        mode: PermissionMode::Plan,
        ..RigOptions::default()
    };
    options.limits.interrupt_timeout = Duration::from_secs(1);
    rig(options)
}

fn exit_plan_request() -> Value {
    json!({"type":"control_request", "request_id":"exit", "request":{
        "subtype":"can_use_tool", "tool_name":"ExitPlanMode", "input":{"plan":"Proposed text"}
    }})
}

async fn capture_plan(rig: &mut Rig) {
    rig.cli.send(&exit_plan_request().to_string()).await;
    let reply = rig.cli.recv().await;
    assert_eq!(reply["response"]["request_id"], "exit");
    assert_eq!(reply["response"]["response"]["behavior"], "deny");
    assert_eq!(reply["response"]["response"]["interrupt"], true);
}

fn assert_no_plan_report(events: &[HarnessEvent]) {
    assert!(
        !tags(events)
            .iter()
            .any(|tag| tag == "item:plan" || tag == "notice:plan_reported")
    );
}

#[tokio::test(start_paused = true)]
async fn delegate_plan_exit_is_turn_local_and_a_real_interrupt_wins() {
    let mut rig = plan_delegate();
    for stop in [false, true] {
        rig.start("plan").await;
        let pending = ask(&mut rig, "other", &json!([])).await;
        capture_plan(&mut rig).await;
        assert_eq!(rig.cli.recv().await["response"]["request_id"], "other");
        assert_eq!(rig.shared.approvals.lock().len(), 0);
        if stop {
            rig.session.interrupt().await.unwrap();
            let request = rig.cli.recv().await;
            assert_eq!(request["request"], json!({"subtype":"interrupt"}));
            rig.cli.ack(&request, json!({})).await;
        }
        rig.cli.send(IDLE).await;
        let events = rig.events.until_turn_end().await;
        assert!(kinds(&events).iter().any(|event| matches!(event,
            EventKind::ApprovalResolved { request, decision: Decision::Cancelled } if *request == pending.id
        )));
        let tags = tags(&events);
        assert!(!tags.iter().any(|tag| tag == "approval_requested"));
        assert_eq!(tags.iter().any(|tag| tag == "item:plan"), !stop);
        if stop {
            assert_eq!(turn_ends(&events), [&TurnOutcome::Interrupted]);
        } else {
            assert_eq!(turn_ends(&events), [&TurnOutcome::Completed]);
        }
    }

    rig.start("follow up").await;
    let mut empty = exit_plan_request();
    empty["request"]["input"]["plan"] = json!(" \n");
    rig.cli.send(&empty.to_string()).await;
    let (_, request) = rig.events.until_approval().await;
    assert!(
        matches!(request.subject, ApprovalSubject::Tool { name, .. } if name == "ExitPlanMode")
    );
}

#[tokio::test(start_paused = true)]
async fn interrupt_after_plan_capture_cancels_queued_steers_and_times_out_only_the_turn() {
    let mut rig = plan_delegate();
    let (turn, _) = rig.start("plan").await;
    let queued = steer(&mut rig, "revise the plan").await;
    capture_plan(&mut rig).await;
    rig.session.interrupt().await.unwrap();
    let request = rig.cli.recv().await;
    assert_eq!(
        request["request"],
        json!({"subtype":"interrupt", "cancel_queued":true})
    );
    rig.cli
        .ack(&request, json!({"still_queued":[], "cancelled":[queued]}))
        .await;
    let events = rig.events.until_turn_end().await;
    assert!(matches!(events.last(), Some(HarnessEvent::LocalTurnEnd {
        turn: ended, outcome: TurnOutcome::Interrupted, ..
    }) if *ended == turn));
    assert_no_plan_report(&events);
    rig.send_handled(IDLE).await;
    rig.start("new turn").await;
    rig.cli.send(RESULT_OK).await;
    let events = rig.events.until_turn_end().await;
    assert_eq!(turn_ends(&events), [&TurnOutcome::Completed]);
    assert_no_plan_report(&events);
}

#[tokio::test(start_paused = true)]
async fn delegate_plan_finish_timeout_without_a_stop_is_a_protocol_failure() {
    let mut rig = plan_delegate();
    rig.start("plan").await;
    capture_plan(&mut rig).await;
    let events = rig.events.until_turn_end().await;
    assert!(matches!(turn_ends(&events).as_slice(),
        [TurnOutcome::Failed { message, retryable: false }] if message.contains("protocol error")
    ));
    assert_no_plan_report(&events);
    assert!(matches!(
        rig.events.next().await,
        HarnessEvent::Exited { error: Some(_) }
    ));
}

#[tokio::test(start_paused = true)]
async fn delegate_plan_capture_preserves_api_failure_and_unexpected_exit() {
    let mut rig = plan_delegate();
    rig.start("plan").await;
    capture_plan(&mut rig).await;
    rig.cli
        .send(r#"{"type":"result","subtype":"success","is_error":true,"result":"overloaded","api_error_status":529}"#)
        .await;
    let events = rig.events.until_turn_end().await;
    assert_eq!(
        turn_ends(&events),
        [&TurnOutcome::Failed {
            message: "overloaded".into(),
            retryable: true,
        }]
    );
    assert_no_plan_report(&events);

    tokio::time::advance(Duration::from_secs(2)).await;
    rig.start("retry").await;
    capture_plan(&mut rig).await;
    rig.cli.exit().await;
    let events = rig.events.until_turn_end().await;
    assert!(matches!(turn_ends(&events).as_slice(),
        [TurnOutcome::Failed { message, .. }] if message.contains("exited unexpectedly")
    ));
    assert_no_plan_report(&events);
}

#[tokio::test]
async fn delegate_plan_capture_excludes_native_subagents_and_other_modes() {
    let mut sidechain = exit_plan_request();
    sidechain["parent_tool_use_id"] = json!("task");
    let mut subagent = exit_plan_request();
    subagent["request"]["agent_id"] = json!("worker");
    for (mode, request) in [
        (PermissionMode::Plan, sidechain),
        (PermissionMode::Plan, subagent),
        (PermissionMode::Ask, exit_plan_request()),
    ] {
        let mut rig = rig(RigOptions {
            delegate: true,
            mode,
            ..RigOptions::default()
        });
        rig.start("review").await;
        rig.cli.send(&request.to_string()).await;
        let (_, approval) = rig.events.until_approval().await;
        assert!(
            matches!(&approval.subject, ApprovalSubject::Tool { name, input, .. }
                if name == "ExitPlanMode" && input["plan"] == "Proposed text")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_still_asks_the_person_including_unparseable_questions() {
    for valid in [true, false] {
        let mut r = rig(RigOptions {
            mode: PermissionMode::FullAccess,
            allow_full: true,
            ..RigOptions::default()
        });
        r.start("ask").await;
        if valid {
            let request = fixture("ask_single_request")
                .into_iter()
                .find(|line| json_of(line)["type"] == "control_request")
                .unwrap();
            r.cli.send(&request).await;
        } else {
            r.cli.send(&json!({"type":"control_request", "request_id":"bad-question", "request":{"subtype":"can_use_tool", "tool_name":"AskUserQuestion", "input":{}}}).to_string()).await;
        }
        let (_, pending) = r.events.until_approval().await;
        assert_eq!(
            matches!(pending.subject, ApprovalSubject::Questions { .. }),
            valid
        );
        assert!(r.cli.recv_within(Duration::from_millis(20)).await.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tightening_full_access_stops_auto_approval_before_cli_acknowledgement() {
    let mut r = rig(RigOptions {
        mode: PermissionMode::FullAccess,
        allow_full: true,
        ..RigOptions::default()
    });
    r.start("run").await;
    r.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let change = r.cli.recv().await;
    r.cli.send_fixture("full_access_heredoc").await;
    let (_, pending) = r.events.until_approval().await;
    assert!(matches!(pending.subject, ApprovalSubject::Tool { .. }));
    assert!(r.cli.recv_within(Duration::from_millis(20)).await.is_none());
    r.cli.ack(&change, json!({})).await;
    r.events
        .until(|e| matches!(e, HarnessEvent::PermissionMode(PermissionMode::Plan)))
        .await;
    r.cli
        .send(&can_use_tool_line(
            "after-plan-ack",
            "Write",
            "plan-write",
            &json!([]),
        ))
        .await;
    let (_, request) = r.events.until_approval().await;
    assert!(matches!(request.subject, ApprovalSubject::Tool { name, .. } if name == "Write"));
    assert!(r.cli.recv_within(Duration::from_millis(20)).await.is_none());
    r.session
        .set_permission_mode(PermissionMode::FullAccess)
        .await
        .unwrap();
    let change = r.cli.recv().await;
    r.cli.ack(&change, json!({})).await;
    r.events
        .until(|e| matches!(e, HarnessEvent::PermissionMode(PermissionMode::FullAccess)))
        .await;
    let mut request = json_of(&fixture("full_access_heredoc")[0]);
    request["request_id"] = json!("second-heredoc");
    r.cli.send(&request.to_string()).await;
    let response = r.cli.recv().await;
    assert_eq!(response["response"]["response"]["behavior"], "allow");
}

#[tokio::test(start_paused = true)]
async fn review_regression_full_access_denies_interrupt_and_stale_requests_without_a_prompt() {
    let mut opts = RigOptions {
        mode: PermissionMode::FullAccess,
        allow_full: true,
        ..RigOptions::default()
    };
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    r.start("run").await;
    r.session.interrupt().await.unwrap();
    let interrupt = r.cli.recv().await;
    assert_eq!(interrupt["request"]["subtype"], "interrupt");
    r.cli.send_fixture("full_access_heredoc").await;
    let response = r.cli.recv().await;
    assert_eq!(response["response"]["response"]["behavior"], "deny");
    let events = r.events.until_turn_end().await;
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, HarnessEvent::Event(EventKind::ApprovalRequested { .. }))),
        "interrupted permissions must never reach the daemon's allowing fallback"
    );
    let mut stale = json_of(&fixture("full_access_heredoc")[0]);
    stale["request_id"] = json!("stale-permission");
    r.cli.send(&stale.to_string()).await;
    let response = r.cli.recv().await;
    assert_eq!(response["response"]["response"]["behavior"], "deny");
    let events = r.events.until(|e| matches!(e, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_auto_cancelled")).await;
    assert!(!events.iter().any(|e| matches!(
        e,
        HarnessEvent::Event(EventKind::TurnStarted { .. } | EventKind::ApprovalRequested { .. })
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_allow_is_cancelled_when_interrupt_arrives_before_it_is_written() {
    let mut r = rig(RigOptions {
        sink_capacity: 1,
        ..RigOptions::default()
    });
    r.session
        .start_turn(TurnId::new(), TurnInput::text("run"))
        .await
        .unwrap();
    r.events.next().await;
    r.events.next().await;
    r.cli.recv().await;
    r.cli
        .send(&can_use_tool_line(
            "queued",
            "Bash",
            "queued-tool",
            &json!([]),
        ))
        .await;
    let (_, pending) = r.events.until_approval().await;
    // Three items and a one-slot sink keep the engine inside on_content,
    // so both handle commands queue before it can write either response.
    r.cli
        .send(
            &json!({"type":"assistant", "message":{"id":"backpressure", "content":[
                {"type":"text", "text":"working"},
                {"type":"tool_use", "id":"first", "name":"Bash", "input":{"command":"true"}},
                {"type":"tool_use", "id":"second", "name":"Bash", "input":{"command":"true"}}
            ]}})
            .to_string(),
        )
        .await;
    r.events.next().await;
    r.session
        .respond(
            pending.id,
            selected("allow_once", DecisionEffect::AllowOnce),
        )
        .await
        .unwrap();
    r.session.interrupt().await.unwrap();
    let events = r
        .events
        .until(|e| matches!(e, HarnessEvent::Event(EventKind::ApprovalResolved { .. })))
        .await;
    assert!(matches!(
        events.last(),
        Some(HarnessEvent::Event(EventKind::ApprovalResolved {
            decision: Decision::Cancelled,
            ..
        }))
    ));
    let response = r.cli.recv().await;
    assert_eq!(response["response"]["response"]["behavior"], "deny");
    let interrupt = r.cli.recv().await;
    assert_eq!(interrupt["request"]["subtype"], "interrupt");
}

/// A turn whose authority epoch moved is refused where the engine accepts
/// it: nothing is written to the CLI and no turn starts, and a current epoch
/// lets the next turn through.
#[tokio::test]
async fn a_moved_authority_epoch_refuses_the_turn_where_the_engine_accepts_it() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut r = rig(RigOptions::default());
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    counter.fetch_add(1, Ordering::SeqCst);
    let refused = r
        .session
        .start_turn_checked(TurnId::new(), TurnInput::text("refused turn"), Some(stale))
        .await;
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    r.session
        .start_turn_checked(
            TurnId::new(),
            TurnInput::text("allowed turn"),
            Some(AuthorityEpoch::now(Arc::clone(&counter))),
        )
        .await
        .expect("a current epoch starts the turn");
    let line = r.cli.recv().await.to_string();
    assert!(line.contains("allowed turn"), "{line}");
    assert!(!line.contains("refused turn"), "{line}");
}

/// The epoch reaches the engine's final submission: a steer that waits
/// inside the engine for room on the writer queue (the CLI is not reading,
/// so turn A's line holds the writer and two steers fill the queue) and
/// whose epoch moves meanwhile is refused where the engine would queue its
/// line, and nothing of it reaches the CLI.
#[tokio::test]
async fn a_steer_whose_epoch_moved_while_it_waited_for_the_writer_is_not_written() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut r = rig(RigOptions {
        cli_buffer: 64,
        out_capacity: Some(2),
        ..RigOptions::default()
    });
    let counter = Arc::new(AtomicU64::new(0));
    let current = || Some(AuthorityEpoch::now(Arc::clone(&counter)));
    // Turn A's line is larger than the pipe: the writer holds it.
    r.session
        .start_turn(TurnId::new(), TurnInput::text("turn a ".repeat(40)))
        .await
        .unwrap();
    // Two steers fill the writer queue.
    for text in ["first steer", "second steer"] {
        r.session
            .steer_checked(TurnInput::text(text), current())
            .await
            .unwrap();
    }
    // The third waits in the engine for room, past where its epoch was
    // taken; the epoch moves while it waits.
    let session = Arc::clone(&r.session);
    let stale = current();
    let waits = engine::WRITER_WAITS.get();
    let steering = tokio::spawn(async move {
        session
            .steer_checked(TurnInput::text("stale steer"), stale)
            .await
    });
    wait_writer_full(waits).await;
    assert!(!steering.is_finished(), "the steer waits for room");
    counter.fetch_add(1, Ordering::SeqCst);
    // The CLI reads again: the writer drains, and the steer is refused.
    let mut lines = Vec::new();
    for _ in 0..3 {
        lines.push(r.cli.recv().await.to_string());
    }
    let refused = steering.await.unwrap();
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    assert!(lines[0].contains("turn a"), "{lines:?}");
    assert!(lines[1].contains("first steer"), "{lines:?}");
    assert!(lines[2].contains("second steer"), "{lines:?}");
    // Nothing more was written: the next line is the next allowed steer.
    let session = Arc::clone(&r.session);
    let next = current();
    let allowed = tokio::spawn(async move {
        session
            .steer_checked(TurnInput::text("allowed steer"), next)
            .await
    });
    let line = r.cli.recv().await.to_string();
    assert!(line.contains("allowed steer"), "{line}");
    allowed.await.unwrap().unwrap();
}

/// Waits until an engine on this thread has waited for room on a full writer
/// queue more than `before` times.
async fn wait_writer_full(before: usize) {
    tokio::time::timeout(T, async {
        while engine::WRITER_WAITS.get() == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the engine waits for room on the writer queue");
}

/// A turn whose epoch moves while the engine waits for room on its writer
/// queue (the CLI is not reading: one mode change's line holds the writer
/// and two more fill a queue of 2) is refused where the engine would queue
/// its line: no turn starts, and nothing of it is written.
#[tokio::test]
async fn a_turn_whose_epoch_moved_while_it_waited_for_the_writer_is_not_started() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut r = rig(RigOptions {
        cli_buffer: 64,
        out_capacity: Some(2),
        ..RigOptions::default()
    });
    let counter = Arc::new(AtomicU64::new(0));
    for mode in [
        PermissionMode::AcceptEdits,
        PermissionMode::Plan,
        PermissionMode::AcceptEdits,
    ] {
        r.session.set_permission_mode(mode).await.unwrap();
    }
    let waits = engine::WRITER_WAITS.get();
    let session = Arc::clone(&r.session);
    let stale = Some(AuthorityEpoch::now(Arc::clone(&counter)));
    let starting = tokio::spawn(async move {
        session
            .start_turn_checked(TurnId::new(), TurnInput::text("stale turn"), stale)
            .await
    });
    wait_writer_full(waits).await;
    assert!(!starting.is_finished(), "the start waits for room");
    counter.fetch_add(1, Ordering::SeqCst);
    // The CLI reads again: the three mode changes, and the turn is refused.
    let mut lines = Vec::new();
    for _ in 0..3 {
        lines.push(r.cli.recv().await.to_string());
    }
    let refused = starting.await.unwrap();
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    assert!(
        lines.iter().all(|l| l.contains("set_permission_mode")),
        "{lines:?}"
    );
    assert!(
        r.session.link().shared.turn.lock().current.is_none(),
        "no turn started"
    );
    // Nothing more was written: the next line is the next allowed turn.
    r.session
        .start_turn_checked(
            TurnId::new(),
            TurnInput::text("allowed turn"),
            Some(AuthorityEpoch::now(counter)),
        )
        .await
        .expect("a current epoch starts the turn");
    let line = r.cli.recv().await.to_string();
    assert!(line.contains("allowed turn"), "{line}");
}

/// The CLI does not read. A start that the engine never took is not dispatched, and
/// never goes. One that it takes at the time limit is sent, and goes one time.
#[tokio::test(start_paused = true)]
async fn a_start_is_not_dispatched_only_when_the_engine_never_took_it() {
    use PermissionMode::{AcceptEdits, Plan};
    let mut limits = RigOptions::default().limits;
    limits.control_timeout = Duration::from_mins(1);
    let mut r = rig(RigOptions {
        cli_buffer: 64,
        out_capacity: Some(2),
        limits,
        ..RigOptions::default()
    });
    for mode in [AcceptEdits, Plan, AcceptEdits] {
        r.session.set_permission_mode(mode).await.unwrap();
    }
    let input = TurnInput::text("never taken");
    let start = r.session.start_turn_checked(TurnId::new(), input, None);
    let answer = start.await;
    assert!(
        matches!(&answer, Err(HarnessError::NotDispatched(cause)) if matches!(**cause, HarnessError::Timeout(_))),
        "{answer:?}"
    );
    r.shared.late_start.set(Barrier::new(2)).unwrap();
    let session = Arc::clone(&r.session);
    let send = tokio::spawn(async move {
        let mut answer = Err(HarnessError::Busy.not_dispatched());
        while matches!(answer, Err(HarnessError::NotDispatched(_))) {
            let input = TurnInput::text("taken late");
            answer = session.start_turn_checked(TurnId::new(), input, None).await;
        }
        answer
    });
    let gate = r.shared.late_start.get().unwrap();
    gate.wait().await;
    for _ in 0..3 {
        r.cli.recv().await;
    }
    assert_eq!(r.cli.recv().await["message"]["content"], "taken late");
    r.cli.send(RESULT_OK).await;
    r.events.until_turn_end().await;
    gate.wait().await;
    send.await.unwrap().unwrap();
    assert_eq!(r.cli.recv_within(T).await, None, "a second message");
}

/// The compaction notice in `events`.
fn compaction_notice(events: &[HarnessEvent]) -> Option<fleet_core::event::Compaction> {
    kinds(events).into_iter().find_map(|kind| match kind {
        EventKind::Notice { notice } if notice.code == "compact_boundary" => notice.compaction,
        _ => None,
    })
}

/// `compact` sends the CLI's own `/compact` command as the
/// turn's user message (instructions on one line), the `compact_boundary` it
/// reports carries the counts, and the turn ends on the CLI's `result`.
#[tokio::test]
async fn compact_sends_the_slash_command_and_reports_the_counts() {
    let mut r = rig(RigOptions::default());
    let turn = TurnId::new();
    r.session
        .compact(turn, Some("keep\nthe plan".into()))
        .await
        .unwrap();
    let line = r.cli.recv().await;
    assert_eq!(line["type"], "user");
    assert_eq!(line["message"]["content"], "/compact keep the plan");
    r.cli.send(RUNNING).await;
    r.cli
        .send(r#"{"type":"system","subtype":"status","status":"compacting"}"#)
        .await;
    r.cli
        .send(r#"{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"manual","pre_tokens":9000,"post_tokens":800}}"#)
        .await;
    r.cli
        .send(r#"{"type":"system","subtype":"status","status":null,"compact_result":"success"}"#)
        .await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert!(matches!(
        kinds(&evs).first(),
        Some(EventKind::TurnStarted { turn: t, .. }) if *t == turn
    ));
    assert_eq!(
        compaction_notice(&evs),
        Some(fleet_core::event::Compaction {
            trigger: fleet_core::event::CompactTrigger::Manual,
            tokens_before: Some(9000),
            tokens_after: Some(800),
        })
    );
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
    assert!(!tags(&evs).contains(&"notice:compact_ended_without_result".to_owned()));

    // A compaction the CLI starts on its own is `auto`, outside a requested one.
    let (_, _) = r.start("next").await;
    r.cli.send(RUNNING).await;
    r.cli
        .send(r#"{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"auto","pre_tokens":950000}}"#)
        .await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(
        compaction_notice(&evs).map(|c| (c.trigger, c.tokens_before, c.tokens_after)),
        Some((fleet_core::event::CompactTrigger::Auto, Some(950_000), None))
    );
}

/// When the CLI reports how the compaction went but sends no
/// `result`, the adapter ends the turn itself after the grace period, once,
/// and drops a late `result`.
#[tokio::test(start_paused = true)]
async fn a_compaction_without_a_result_is_ended_by_the_adapter() {
    let mut r = rig(RigOptions::default());
    r.session.compact(TurnId::new(), None).await.unwrap();
    let line = r.cli.recv().await;
    assert_eq!(line["message"]["content"], "/compact");
    r.cli
        .send(r#"{"type":"system","subtype":"status","status":null,"compact_result":"failed","compact_error":"Not enough messages to compact."}"#)
        .await;
    // Past the 15 s grace (the paused clock jumps there); `Events::next`'s
    // own 5 s wait would fire first.
    let evs = tokio::time::timeout(Duration::from_secs(60), async {
        let mut out = Vec::new();
        while let Some(ev) = r.events.0.recv().await {
            let done = is_turn_ended(&ev);
            out.push(ev);
            if done {
                break;
            }
        }
        out
    })
    .await
    .expect("the adapter ends the compaction turn");
    let tags = tags(&evs);
    assert!(
        tags.contains(&"notice:compact_failed".to_owned()),
        "{tags:?}"
    );
    assert!(
        tags.contains(&"notice:compact_ended_without_result".to_owned()),
        "{tags:?}"
    );
    assert!(matches!(
        turn_ends(&evs).as_slice(),
        [TurnOutcome::Failed { message, .. }] if message == "Not enough messages to compact."
    ));
    // The late `result` belongs to the ended turn: nothing more happens.
    r.cli.send(RESULT_OK).await;
    r.events.assert_quiet(Duration::from_millis(200)).await;
}

/// A compaction the CLI reports as failed ends the turn `Failed`, even when
/// the CLI then sends a normal `result`.
#[tokio::test]
async fn a_failed_compaction_with_a_result_ends_failed() {
    let mut r = rig(RigOptions::default());
    r.session.compact(TurnId::new(), None).await.unwrap();
    let _ = r.cli.recv().await;
    r.cli.send(RUNNING).await;
    r.cli
        .send(r#"{"type":"system","subtype":"status","status":null,"compact_result":"failed","compact_error":"Not enough messages to compact."}"#)
        .await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert!(matches!(
        turn_ends(&evs).as_slice(),
        [TurnOutcome::Failed { message, .. }] if message == "Not enough messages to compact."
    ));
    assert!(!tags(&evs).contains(&"notice:compact_ended_without_result".to_owned()));
}

/// Review finding (Opus F2): a compaction turn the CLI ends with a normal
/// `result` but no `compact_boundary` and no `compact_result` did not
/// compact, so it ends `Failed`, not `Completed`.
#[tokio::test]
async fn a_compaction_the_cli_never_reports_ends_failed() {
    let mut r = rig(RigOptions::default());
    r.session.compact(TurnId::new(), None).await.unwrap();
    let _ = r.cli.recv().await;
    r.cli.send(RUNNING).await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert!(matches!(
        turn_ends(&evs).as_slice(),
        [TurnOutcome::Failed { message, .. }] if message.contains("without reporting a compaction")
    ));
    // An ordinary turn that compacts nothing still completes.
    let (_, _) = r.start("next").await;
    r.cli.send(RUNNING).await;
    r.cli.send(RESULT_OK).await;
    let evs = r.events.until_turn_end().await;
    assert_eq!(turn_ends(&evs), [&TurnOutcome::Completed]);
}

/// The ways a Claude `/compact` turn ends.
#[derive(Debug, Clone, Copy)]
enum CompactEnd {
    /// The boundary, the CLI's `compact_result`, then its `result`.
    Completed,
    /// `compact_result: failed`, then a `result`.
    FailedReported,
    /// A `result` with no report: the CLI ended the turn itself.
    Unreported,
    /// `compact_result` and no `result`: the adapter's 15 s end.
    ResultDeadline,
    /// An interrupt the CLI never acknowledges, before any report: the
    /// watchdog ends the turn while the CLI may still compact.
    WatchdogBeforeReport,
    /// As `WatchdogBeforeReport`, then the CLI says it is idle (no proof).
    WatchdogThenIdle,
    /// The boundary came, then the watchdog: the compaction is done.
    WatchdogAfterBoundary,
    /// The CLI exits mid-compaction.
    ProcessExit,
    /// As `WatchdogBeforeReport`, then the CLI exits.
    WatchdogThenExit,
}

/// Every end path of a Claude compaction against the one rule
/// (`fleet_harness::compaction`): after it, whether the compaction may still
/// be unresolved (the daemon forks no copy of the conversation).
#[tokio::test(start_paused = true)]
async fn every_compaction_end_path_follows_the_compaction_state() {
    use CompactEnd as E;
    const BOUNDARY: &str = r#"{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"manual","pre_tokens":9000,"post_tokens":800}}"#;
    const REPORT_OK: &str =
        r#"{"type":"system","subtype":"status","status":null,"compact_result":"success"}"#;
    const REPORT_FAILED: &str = r#"{"type":"system","subtype":"status","status":null,"compact_result":"failed","compact_error":"no"}"#;
    // (path, unresolved after)
    let table = [
        (E::Completed, false),
        (E::FailedReported, false),
        (E::Unreported, false),
        (E::ResultDeadline, false),
        (E::WatchdogBeforeReport, true),
        // Nothing in the stream proves the abandoned compaction over; only
        // the reap does (re-check 5).
        (E::WatchdogThenIdle, true),
        (E::WatchdogAfterBoundary, false),
        (E::ProcessExit, false),
        (E::WatchdogThenExit, false),
    ];
    for (path, unresolved) in table {
        let mut opts = RigOptions::default();
        opts.limits.interrupt_timeout = Duration::from_secs(1);
        let mut r = rig(opts);
        r.session.compact(TurnId::new(), None).await.unwrap();
        let _ = r.cli.recv().await;
        r.send_handled(RUNNING).await;
        assert!(r.session.compaction_unresolved(), "{path:?}: while it runs");
        match path {
            E::Completed => {
                r.send_handled(BOUNDARY).await;
                r.send_handled(REPORT_OK).await;
                r.send_handled(RESULT_OK).await;
            }
            E::FailedReported => {
                r.send_handled(REPORT_FAILED).await;
                r.send_handled(RESULT_OK).await;
            }
            E::Unreported => r.send_handled(RESULT_OK).await,
            E::ResultDeadline => r.send_handled(REPORT_OK).await,
            E::WatchdogBeforeReport
            | E::WatchdogThenIdle
            | E::WatchdogAfterBoundary
            | E::WatchdogThenExit => {
                if matches!(path, E::WatchdogAfterBoundary) {
                    r.send_handled(BOUNDARY).await;
                }
                r.session.interrupt().await.unwrap();
                let _ = r.cli.recv().await; // never acknowledged
            }
            E::ProcessExit => r.cli.exit().await,
        }
        // Past the watchdog and the 15 s end (paused clock).
        let ended = tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(ev) = r.events.0.recv().await {
                if is_turn_ended(&ev) {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false);
        assert!(ended, "{path:?}: the turn ends");
        if matches!(path, E::WatchdogThenIdle) {
            r.send_handled(IDLE).await;
        }
        if matches!(path, E::WatchdogThenExit) {
            r.cli.exit().await;
        }
        if matches!(path, E::ProcessExit | E::WatchdogThenExit) {
            tokio::time::timeout(Duration::from_secs(60), async {
                while !matches!(
                    r.events.0.recv().await,
                    Some(HarnessEvent::Exited { .. }) | None
                ) {}
            })
            .await
            .expect("the session exits");
        }
        // Every CLI line above waited for the engine's acknowledgment
        // (`send_handled`), and an exit for `Exited`: no timer here.
        assert_eq!(
            r.session.compaction_unresolved(),
            unresolved,
            "{path:?}: unresolved"
        );
    }
}

/// One thing that can happen while a Claude `/compact` is in flight (the
/// interleaving harness).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ev {
    Running,
    Init,
    Boundary,
    ReportOk,
    ReportFailed,
    Result,
    Idle,
    Interrupt,
    Advance,
    Exit,
    Close,
}

/// What the scripted CLI and fleet did: the ground truth the invariants are
/// checked against, written from the CLI's point of view, not the engine's.
#[derive(Debug, Default, Clone, Copy)]
struct CliTruth {
    /// The CLI showed it works on the compaction (`running`, a `result`).
    active: bool,
    /// It reported the compaction (boundary or `compact_result`).
    compacted: bool,
    /// It ended the compaction's turn (`result`, or `idle` after activity).
    ended: bool,
    /// The process is gone (EOF, or a close past its deadline: reaped).
    exited: bool,
    closing: bool,
    seen: [u8; 11],
}

impl CliTruth {
    fn count(&self, ev: Ev) -> u8 {
        self.seen[ev as usize]
    }

    fn allows(&self, ev: Ev) -> bool {
        if self.exited {
            return false;
        }
        let once = self.count(ev) == 0;
        match ev {
            Ev::ReportOk | Ev::ReportFailed => {
                self.count(Ev::ReportOk) + self.count(Ev::ReportFailed) == 0
            }
            Ev::Advance => self.count(ev) < 2,
            Ev::Interrupt => once && !self.closing,
            Ev::Running | Ev::Init | Ev::Boundary | Ev::Result | Ev::Idle | Ev::Close => once,
            Ev::Exit => true,
        }
    }

    fn apply(&mut self, ev: Ev) {
        self.seen[ev as usize] += 1;
        match ev {
            Ev::Running => self.active = true,
            Ev::Boundary | Ev::ReportOk | Ev::ReportFailed => self.compacted = true,
            Ev::Result => {
                self.active = true;
                self.ended = true;
            }
            Ev::Idle => self.ended |= self.active,
            Ev::Exit => self.exited = true,
            Ev::Close => self.closing = true,
            Ev::Advance => self.exited |= self.closing,
            Ev::Init | Ev::Interrupt => {}
        }
    }

    /// The CLI may still rewrite the conversation.
    fn may_rewrite(&self) -> bool {
        !self.compacted && !self.ended && !self.exited
    }
}

/// Every ordering of `alphabet` up to `depth` that `allows` admits.
fn orderings<E: Copy, T: Copy + Default>(
    alphabet: &[E],
    depth: usize,
    allows: impl Fn(&T, E) -> bool + Copy,
    apply: impl Fn(&mut T, E) + Copy,
) -> Vec<Vec<E>> {
    fn walk<E: Copy, T: Copy>(
        alphabet: &[E],
        depth: usize,
        truth: T,
        prefix: &mut Vec<E>,
        out: &mut Vec<Vec<E>>,
        allows: impl Fn(&T, E) -> bool + Copy,
        apply: impl Fn(&mut T, E) + Copy,
    ) {
        let next: Vec<E> = alphabet
            .iter()
            .copied()
            .filter(|e| allows(&truth, *e))
            .collect();
        if prefix.len() == depth || next.is_empty() {
            out.push(prefix.clone());
            return;
        }
        for e in next {
            let mut t = truth;
            apply(&mut t, e);
            prefix.push(e);
            walk(alphabet, depth, t, prefix, out, allows, apply);
            prefix.pop();
        }
    }
    let mut out = Vec::new();
    walk(
        alphabet,
        depth,
        T::default(),
        &mut Vec::new(),
        &mut out,
        allows,
        apply,
    );
    out
}

/// Review finding (re-check 3): every ordering of the CLI's frames and
/// fleet's own steps up to depth 5 during a `/compact`, with four invariants
/// checked after every step:
///
/// 1. while the CLI may still rewrite the conversation, the compaction is
///    unresolved (no fork);
/// 2. the state is `Running` exactly while the compaction is the running
///    turn;
/// 3. once the CLI ended the compaction's turn itself, or the process is
///    gone, it is resolved (after fleet ended the turn, or during a close,
///    only the reap counts: nothing in the stream says whose a frame is);
/// 4. the compaction's turn ends at most once;
/// 6. once fleet ended the turn itself, the process needs a fresh one.
#[tokio::test(start_paused = true)]
async fn every_ordering_of_a_compaction_keeps_the_invariants() {
    use fleet_harness::CompactionState as St;
    const INIT: &str =
        r#"{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-0000000000aa"}"#;
    const BOUNDARY: &str = r#"{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"manual","pre_tokens":9000,"post_tokens":800}}"#;
    const REPORT_OK: &str =
        r#"{"type":"system","subtype":"status","status":null,"compact_result":"success"}"#;
    const REPORT_FAILED: &str = r#"{"type":"system","subtype":"status","status":null,"compact_result":"failed","compact_error":"no"}"#;
    let alphabet = [
        Ev::Running,
        Ev::Init,
        Ev::Boundary,
        Ev::ReportOk,
        Ev::ReportFailed,
        Ev::Result,
        Ev::Idle,
        Ev::Interrupt,
        Ev::Advance,
        Ev::Exit,
        Ev::Close,
    ];
    let all = orderings(&alphabet, 5, CliTruth::allows, CliTruth::apply);
    assert!(all.len() > 1_000, "{} orderings", all.len());
    for order in &all {
        let mut opts = RigOptions::default();
        opts.limits.interrupt_timeout = Duration::from_secs(1);
        let mut r = rig(opts);
        let turn = TurnId::new();
        r.session.compact(turn, None).await.unwrap();
        let mut truth = CliTruth::default();
        let mut ends = 0;
        // Fleet ended the compaction's turn itself (not the CLI's frame).
        let mut fleet_ended = false;
        for (i, ev) in order.iter().enumerate() {
            truth.apply(*ev);
            let ends_before = ends;
            match ev {
                Ev::Running => r.send_handled(RUNNING).await,
                Ev::Init => r.send_handled(INIT).await,
                Ev::Boundary => r.send_handled(BOUNDARY).await,
                Ev::ReportOk => r.send_handled(REPORT_OK).await,
                Ev::ReportFailed => r.send_handled(REPORT_FAILED).await,
                Ev::Result => r.send_handled(RESULT_OK).await,
                Ev::Idle => r.send_handled(IDLE).await,
                Ev::Interrupt => {
                    let _ = r.session.interrupt().await;
                }
                Ev::Advance => tokio::time::sleep(Duration::from_secs(60)).await,
                Ev::Exit => r.cli.exit().await,
                Ev::Close => {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(5),
                        r.session.close(fleet_harness::CloseMode::Park),
                    )
                    .await;
                }
            }
            // Let the engine read what was sent, then take its events.
            // Each CLI line waited for the engine's own acknowledgment
            // (`send_handled`), fleet's steps answer once the engine took
            // them, and on the paused clock a timer that came due during an
            // advance ran before the advance returned. No time passes here.
            tokio::task::yield_now().await;
            while let Some(Some(event)) = r.events.0.recv().now_or_never() {
                if ended_turn(&event) == Some(turn) {
                    ends += 1;
                }
            }
            if ends > ends_before && matches!(ev, Ev::Interrupt | Ev::Advance | Ev::Close) {
                fleet_ended = true;
            }
            let state = *r.shared.compaction.lock();
            let current = r.shared.turn.lock().current == Some(turn);
            let at = &order[..=i];
            assert!(
                !fleet_ended || truth.exited || r.session.needs_fresh_process(),
                "invariant 6 after {at:?}: a process whose turn fleet ended takes a compaction"
            );
            assert!(
                !truth.may_rewrite() || state.unresolved(),
                "invariant 1 after {at:?}: {state:?}"
            );
            assert_eq!(
                current,
                state == St::Running,
                "invariant 2 after {at:?}: {state:?}"
            );
            // While a close runs the engine reads no CLI line, so only the
            // reap resolves it then; and once fleet ended the turn itself,
            // nothing in the stream does (re-check 5).
            let must_resolve = truth.exited || (truth.ended && !truth.closing && !fleet_ended);
            assert!(
                !must_resolve || state == St::None,
                "invariant 3 after {at:?}: {state:?}"
            );
            assert!(ends <= 1, "invariant 4 after {at:?}: {ends} ends");
        }
    }
}

/// Review finding (re-checks 4 and 5): an ordinary turn the watchdog
/// ended leaves its native tail in this process, and nothing in the stream
/// says which turn a later frame belongs to. The process reports that it
/// needs a fresh one, whatever comes after (a delayed `init`, `running`, a
/// `result`, `idle`), and refuses a compaction itself, with no `/compact`
/// written. The daemon restarts the session first (see its tests).
#[tokio::test(start_paused = true)]
async fn an_abandoned_turn_leaves_the_process_unfit_to_compact() {
    const INIT: &str =
        r#"{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-0000000000aa"}"#;
    let mut opts = RigOptions::default();
    opts.limits.interrupt_timeout = Duration::from_secs(1);
    let mut r = rig(opts);
    assert!(!r.session.needs_fresh_process());
    let (a, _) = r.start("a").await;
    r.session.interrupt().await.unwrap();
    let _ = r.cli.recv().await; // the interrupt, never acknowledged
    let ended = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(ev) = r.events.0.recv().await {
            if matches!(ev, HarnessEvent::LocalTurnEnd { turn, .. } if turn == a) {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    assert!(ended, "the watchdog ends turn a");
    assert!(r.session.needs_fresh_process());

    // a's delayed tail, each line handled before the next step.
    for line in [INIT, RUNNING, RESULT_OK, IDLE] {
        r.send_handled(line).await;
        assert!(r.session.needs_fresh_process(), "after {line}");
    }
    let refused = r.session.compact(TurnId::new(), None).await;
    assert!(
        matches!(refused, Err(HarnessError::Unavailable(_))),
        "{refused:?}"
    );
    assert!(!r.session.compaction_unresolved());
    // Nothing was written for it: the next line the CLI reads is a later
    // turn's.
    let (_, line) = r.start("b").await;
    assert_eq!(line["message"]["content"], "b");
}

/// One step of a session with successive turns: fleet starts ordinary turns
/// and compactions, and the CLI answers its queued inputs in order (gate
/// review re-check 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seq {
    StartTurn,
    StartCompact,
    Init,
    Running,
    Boundary,
    Report,
    Result,
    Idle,
    Interrupt,
    Advance,
}

/// One input the CLI has taken and not yet answered with its `result`.
#[derive(Debug, Default, Clone, Copy)]
struct NativeTurn {
    compact: bool,
    inited: bool,
    running: bool,
    compacted: bool,
}

/// The CLI's queue of inputs, in order: frames are about the oldest.
#[derive(Debug, Default, Clone, Copy)]
struct CliQueue {
    turns: [NativeTurn; 4],
    len: usize,
    /// The CLI said it is idle since the last input was answered.
    idle: bool,
    seen: [u8; 10],
}

impl CliQueue {
    fn head(&self) -> Option<NativeTurn> {
        (self.len > 0).then(|| self.turns[0])
    }

    fn head_mut(&mut self) -> &mut NativeTurn {
        &mut self.turns[0]
    }

    fn push(&mut self, compact: bool) {
        self.turns[self.len] = NativeTurn {
            compact,
            ..NativeTurn::default()
        };
        self.len += 1;
        self.idle = false;
    }

    fn pop(&mut self) {
        self.turns.copy_within(1..self.len, 0);
        self.len -= 1;
    }

    /// Whether `ev` can happen next (also a start fleet may refuse).
    fn allows(&self, ev: Seq) -> bool {
        let n = self.seen[ev as usize];
        match ev {
            Seq::StartTurn | Seq::StartCompact => n < 2 && self.len < 4,
            Seq::Init => self.head().is_some_and(|h| !h.inited),
            Seq::Running => self.head().is_some_and(|h| !h.running),
            Seq::Boundary | Seq::Report => self.head().is_some_and(|h| h.compact && !h.compacted),
            Seq::Result => self.len > 0,
            // Also between queued inputs (the CLI may say so then), but not
            // while it works on one.
            Seq::Idle => {
                (self.len == 0 && !self.idle) || (self.len > 0 && !self.turns[0].running && n < 2)
            }
            Seq::Interrupt | Seq::Advance => n < 2,
        }
    }

    /// The CLI's side of `ev` (a start is applied only once fleet took it).
    fn apply(&mut self, ev: Seq) {
        self.seen[ev as usize] += 1;
        match ev {
            Seq::StartTurn => self.push(false),
            Seq::StartCompact => self.push(true),
            Seq::Init => self.head_mut().inited = true,
            Seq::Running => self.head_mut().running = true,
            Seq::Boundary | Seq::Report => self.head_mut().compacted = true,
            Seq::Result => self.pop(),
            Seq::Idle => self.idle = self.len == 0,
            Seq::Interrupt | Seq::Advance => {}
        }
    }

    /// A compaction the CLI has taken may still rewrite the conversation.
    fn may_rewrite(&self) -> bool {
        self.turns[..self.len]
            .iter()
            .any(|t| t.compact && !t.compacted)
    }
}

/// Review finding (re-check 4): every ordering up to depth 6 of ordinary
/// turns, compactions and the CLI's in-order answers on one session, with
/// invariants checked after every step:
///
/// 1. while a compaction the CLI took may still rewrite the conversation, it
///    is unresolved (no fork);
/// 2. the state is `Running` exactly while a compaction is fleet's running
///    turn;
/// 3. on a process where fleet ended no turn itself, nothing is unresolved
///    once the CLI answered every input and said it is idle;
/// 4. fleet starts a compaction only on a process where it ended no turn
///    itself and the CLI owes no earlier input (an older `result` could
///    otherwise end it), and does not refuse one there when no turn runs;
/// 5. no turn ends twice;
/// 6. once fleet ended a turn itself, the process needs a fresh one.
///
/// The CLI may say it is idle between queued inputs; a second test runs a
/// CLI that never says it is idle.
#[tokio::test(start_paused = true)]
async fn every_ordering_of_successive_turns_keeps_the_invariants() {
    successive_turns(true).await;
}

/// The same with a CLI that never says it is idle (a configuration without
/// state frames, an older CLI).
#[tokio::test(start_paused = true)]
async fn every_ordering_of_successive_turns_without_idle_keeps_the_invariants() {
    successive_turns(false).await;
}

async fn successive_turns(idle: bool) {
    use fleet_harness::CompactionState as St;
    const INIT: &str =
        r#"{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-0000000000aa"}"#;
    const BOUNDARY: &str = r#"{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"manual","pre_tokens":9000,"post_tokens":800}}"#;
    const REPORT: &str =
        r#"{"type":"system","subtype":"status","status":null,"compact_result":"success"}"#;
    let alphabet: Vec<Seq> = [
        Seq::StartTurn,
        Seq::StartCompact,
        Seq::Init,
        Seq::Running,
        Seq::Boundary,
        Seq::Report,
        Seq::Result,
        Seq::Idle,
        Seq::Interrupt,
        Seq::Advance,
    ]
    .into_iter()
    .filter(|ev| idle || *ev != Seq::Idle)
    .collect();
    let all = orderings(&alphabet, 6, CliQueue::allows, CliQueue::apply);
    assert!(all.len() > 1_000, "{} orderings", all.len());
    for order in &all {
        let mut opts = RigOptions::default();
        opts.limits.interrupt_timeout = Duration::from_secs(1);
        let mut r = rig(opts);
        // What really happened: a refused start puts nothing in the queue.
        let mut cli = CliQueue::default();
        let mut compactions: Vec<TurnId> = Vec::new();
        let mut ends: std::collections::HashMap<TurnId, u32> = std::collections::HashMap::new();
        // Fleet ended a turn itself on this process.
        let mut dirty = false;
        for (i, ev) in order.iter().enumerate() {
            let at = &order[..=i];
            let ended_before: u32 = ends.values().sum();
            if !cli.allows(*ev) {
                continue; // generated for a start fleet refused
            }
            match ev {
                Seq::StartTurn | Seq::StartCompact => {
                    let turn = TurnId::new();
                    let compact = *ev == Seq::StartCompact;
                    let running = r.shared.turn.lock().current.is_some();
                    let started = if compact {
                        r.session.compact(turn, None).await
                    } else {
                        r.session.start_turn(turn, TurnInput::text("go")).await
                    };
                    if compact {
                        assert!(
                            started.is_err() || (cli.len == 0 && !dirty),
                            "invariant 4 after {at:?}: a compaction started while the CLI owed {} input(s), dirty {dirty}",
                            cli.len
                        );
                        assert!(
                            started.is_ok() || running || dirty,
                            "invariant 4 after {at:?}: a compaction was refused on a clean process: {started:?}"
                        );
                    }
                    if started.is_ok() {
                        let _ = r.cli.recv().await; // the user line
                        cli.apply(*ev);
                        if compact {
                            compactions.push(turn);
                        }
                    } else {
                        cli.seen[*ev as usize] += 1;
                    }
                }
                Seq::Init => {
                    r.send_handled(INIT).await;
                    cli.apply(*ev);
                }
                Seq::Running => {
                    r.send_handled(RUNNING).await;
                    cli.apply(*ev);
                }
                Seq::Boundary => {
                    r.send_handled(BOUNDARY).await;
                    cli.apply(*ev);
                }
                Seq::Report => {
                    r.send_handled(REPORT).await;
                    cli.apply(*ev);
                }
                Seq::Result => {
                    r.send_handled(RESULT_OK).await;
                    cli.apply(*ev);
                }
                Seq::Idle => {
                    r.send_handled(IDLE).await;
                    cli.apply(*ev);
                }
                Seq::Interrupt => {
                    let _ = r.session.interrupt().await;
                    cli.apply(*ev);
                }
                Seq::Advance => {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    cli.apply(*ev);
                }
            }
            // Each CLI line waited for the engine's own acknowledgment
            // (`send_handled`), fleet's steps answer once the engine took
            // them, and on the paused clock a timer that came due during an
            // advance ran before the advance returned. No time passes here.
            tokio::task::yield_now().await;
            while let Some(Some(event)) = r.events.0.recv().now_or_never() {
                if let Some(turn) = ended_turn(&event) {
                    *ends.entry(turn).or_default() += 1;
                }
            }
            if ends.values().sum::<u32>() > ended_before
                && matches!(ev, Seq::Interrupt | Seq::Advance)
            {
                dirty = true;
            }
            assert!(
                !dirty || r.session.needs_fresh_process(),
                "invariant 6 after {at:?}: a process whose turn fleet ended takes a compaction"
            );
            let state = *r.shared.compaction.lock();
            let compacting = r
                .shared
                .turn
                .lock()
                .current
                .is_some_and(|t| compactions.contains(&t));
            assert!(
                !cli.may_rewrite() || state.unresolved(),
                "invariant 1 after {at:?}: {state:?}"
            );
            assert_eq!(
                compacting,
                state == St::Running,
                "invariant 2 after {at:?}: {state:?}"
            );
            assert!(
                !(cli.len == 0 && cli.idle && !dirty) || state == St::None,
                "invariant 3 after {at:?}: {state:?}"
            );
            assert!(
                ends.values().all(|n| *n <= 1),
                "invariant 5 after {at:?}: {ends:?}"
            );
        }
    }
}

/// Review finding (re-check 6, finding 5): a close whose process exit is
/// not confirmed keeps an abandoned compaction unresolved and reports the
/// exit as a failure, so nothing forks or compacts the conversation on the
/// word of a process that may still write to it. A confirmed exit resolves
/// it.
#[tokio::test(start_paused = true)]
async fn only_a_confirmed_exit_resolves_an_abandoned_compaction() {
    for unreaped in [true, false] {
        let mut opts = RigOptions::default();
        opts.limits.interrupt_timeout = Duration::from_secs(1);
        opts.unreaped = unreaped;
        let mut r = rig(opts);
        let turn = TurnId::new();
        r.session.compact(turn, None).await.unwrap();
        let _ = r.cli.recv().await;
        r.send_handled(RUNNING).await;
        r.session.interrupt().await.unwrap();
        let _ = r.cli.recv().await; // the interrupt, never acknowledged
        let ended = tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(ev) = r.events.0.recv().await {
                if matches!(ev, HarnessEvent::LocalTurnEnd { turn: ended, .. } if ended == turn) {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false);
        assert!(ended, "the watchdog ends the compaction's turn");
        assert!(r.session.compaction_unresolved());
        let closing = Arc::clone(&r.session);
        tokio::spawn(async move { closing.close(fleet_harness::CloseMode::Park).await });
        // The engine began the requested close (it closed stdin) before the
        // CLI ends: this is the requested close, not an exit of its own.
        r.cli.stdin_closed().await;
        r.cli.exit().await;
        let exit = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                match r.events.0.recv().await {
                    Some(
                        event
                        @ (HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }),
                    ) => return event,
                    Some(_) => {}
                    None => panic!("stream ended before exit"),
                }
            }
        })
        .await
        .expect("the session exits");
        if unreaped {
            assert!(
                matches!(&exit, HarnessEvent::UnconfirmedExit { error: Some(error) } if error.contains("did not confirm its exit")),
                "{exit:?}"
            );
            assert!(r.session.compaction_unresolved(), "still unresolved");
        } else {
            assert_eq!(exit, HarnessEvent::Exited { error: None });
            assert!(!r.session.compaction_unresolved());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn close_watchdog_reports_process_reap_evidence() {
    for unreaped in [true, false] {
        let mut rig = rig(RigOptions {
            unreaped,
            ..RigOptions::default()
        });
        let _ = rig.start("work").await;
        rig.session.link().watch_close(Duration::from_secs(1));
        let events = rig
            .events
            .until(|event| {
                matches!(
                    event,
                    HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }
                )
            })
            .await;
        if unreaped {
            assert!(matches!(
                events.last(),
                Some(HarnessEvent::UnconfirmedExit { error: Some(_) })
            ));
        } else {
            assert!(matches!(
                events.last(),
                Some(HarnessEvent::Exited { error: Some(_) })
            ));
        }
    }
}
