//! Harness handoff contracts: the next unconditional
//! turn applies a queued handoff; a target that does not open keeps the old
//! harness (Q3 A); background work is refused without force and reported
//! with it (Q8 B); a handoff never raises authority (#182); a return resumes
//! the earlier conversation (Q7 B); cancel and conditional sends leave it.
//!
//! Two drivers: the fake harness as itself, and a second fake that reports
//! the Claude kind. Both record every open and every turn input.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use AcpFixtureResume::{AfterReply, Expire, Guarded, Resume, ResumeWithFork};
use async_trait::async_trait;
use fleet_core::event::{ContentBlock, EventKind, Item, ItemBody, Role, TurnInput};
use fleet_core::handoff::{HandoffFailure, TransitionOutcome};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
};
use fleet_core::{Change, SessionId, TurnId};
use fleet_daemon::bus::Delivery;
use fleet_daemon::ctx::{Caller, Evidence, RequestCtx, SessionCaller};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, SessionFilter};
use fleet_protocol::{HandoffChange, PageRequest};
use parking_lot::Mutex;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
const SELECT_ERROR: &str = "The agent did not confirm the select choice. Set the choice again.";
const ROUTE_ERROR: &str = "This route does not offer the requested select choice.";

#[tokio::test]
async fn hidden_interrupted_handoff_keeps_reopen_tab_guidance() {
    let rig = rig().await;
    let mut row = rig.create().await;
    rig.kernel.sessions.park(row.id).await.unwrap();
    row = rig.get(row.id).await;
    row.hidden = true;
    row.handoff = Some(Box::new(fleet_core::handoff::Handoff {
        applying: Some(fleet_core::ItemId::new()),
        ..Default::default()
    }));
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let error = rig.turn(row.id, "synthetic turn").await.unwrap_err();
    assert_eq!(error.code, fleet_protocol::error::ErrorCode::Conflict);
    assert!(error.message.contains("reopen its tab first"), "{error}");
    let error = rig
        .kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            row.id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, fleet_protocol::error::ErrorCode::Conflict);
    assert!(error.message.contains("reopen its tab first"), "{error}");
    assert_eq!(rig.get(row.id).await, row);
    rig.kernel.shutdown().await;
}

/// The close was accepted, but its end got lost. If the program is gone, the
/// Stop worked. This row takes the 10 s that Fleet waits for the end.
#[tokio::test]
async fn a_lost_end_is_a_failure_only_while_the_program_may_run() {
    use std::os::unix::process::CommandExt as _;

    let rig = rig().await;
    let start = || {
        let mut program = std::process::Command::new("sleep");
        program.arg("600").process_group(0).spawn().unwrap()
    };
    let (mut ended, mut running) = (start(), start());
    *rig.log.lost_exit.lock() = Some(ended.id());
    let stopped = rig.create().await.id;
    *rig.log.lost_exit.lock() = Some(running.id());
    let failed = rig.create().await.id;
    ended.kill().unwrap();
    ended.wait().unwrap();
    let sessions = &rig.kernel.sessions;
    let (stop, _) = tokio::join!(sessions.stop(stopped), sessions.stop(failed));
    let (state, left) = (rig.get(stopped).await.state, rig.get(failed).await.state);
    running.kill().unwrap();
    running.wait().unwrap();
    assert!(stop.is_ok(), "{stop:?}");
    assert_eq!(state, SessionState::Stopped);
    assert!(matches!(left, SessionState::Failed { .. }), "{left:?}");
    rig.turn(stopped, "hello again").await.unwrap();
    rig.kernel.shutdown().await;
}

/// As above for a helper: its parent can end it with its own tool.
#[tokio::test]
async fn a_parent_can_stop_a_helper_whose_end_got_lost() {
    use std::os::unix::process::CommandExt as _;

    let rig = rig().await;
    let parent = rig.create().await.id;
    let mut program = std::process::Command::new("sleep");
    let mut program = program.arg("600").process_group(0).spawn().unwrap();
    *rig.log.lost_exit.lock() = Some(program.id());
    let tools = rig.kernel.broker.tool_host(parent);
    let call =
        |name: &'static str, args| tools.call(fleet_harness::ToolCallCtx::default(), name, args);
    let work = serde_json::json!({
        "agent": "fake:chunks=9000,interval_ms=100", "prompt": "work",
    });
    let launched = call("fleet_delegate", work).await;
    assert!(!launched.is_error, "{}", launched.text);
    let launched: serde_json::Value = serde_json::from_str(&launched.text).unwrap();
    let helper: SessionId = serde_json::from_value(launched["delegate"].clone()).unwrap();
    rig.wait(helper, "the helper works", |row| row.state.is_busy())
        .await;
    program.kill().unwrap();
    program.wait().unwrap();
    let stop = serde_json::json!({"delegate": helper});
    let stopped = call("fleet_delegate_stop", stop).await;
    assert!(!stopped.is_error, "{}", stopped.text);
    let start = Instant::now();
    while rig.kernel.broker.tree_stats(parent).active != 0 {
        assert!(
            start.elapsed() < WAIT,
            "the parent still waits for its helper"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rig.kernel.shutdown().await;
}

type HistoryExitGate = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[derive(Debug, Clone)]
struct Open {
    kind: HarnessKind,
    native_subagents: fleet_harness::NativeSubagents,
    resume: Option<NativeRef>,
    model: Option<String>,
    mode: PermissionMode,
}

#[derive(Debug, Default)]
struct Log {
    record_routes: bool,
    safe_mentions: Arc<AtomicBool>,
    opens: Mutex<Vec<Open>>,
    inputs: Mutex<Vec<(HarnessKind, TurnInput)>>,
    /// The next turn start is definitely refused (nothing was sent).
    refuse_next: AtomicBool,
    /// The next opened session reports a standing model fault at open.
    model_fault_at_open: AtomicBool,
    /// Harness sessions open now, and the most ever open at once.
    live: AtomicUsize,
    max_live: AtomicUsize,
    /// Fleet tools come over the HTTP route (a token per harness), not in band.
    http_tools: AtomicBool,
    /// The Claude probe cannot take attached files.
    claude_no_attachments: AtomicBool,
    /// A harness close takes a second (a slow agent exit).
    slow_close: AtomicBool,
    unconfirmed_close: AtomicBool,
    /// The next session runs on this process. Its close is accepted, but no
    /// event says that it ended.
    lost_exit: Mutex<Option<u32>>,
    confirmed_history_exit: AtomicBool,
    history_exit_gate: Mutex<Option<HistoryExitGate>>,
    steer_input_gate: fleet_harness_acp::agents::SteerInputGate,
    select_update: tokio_util::sync::CancellationToken,
    report_history_pid: AtomicBool,
    /// A slow close is in progress.
    closing: AtomicBool,
    /// The Fake probe refuses to open.
    fake_fails: AtomicBool,
    history_limit: AtomicBool,
    open_error: Mutex<Option<HarnessError>>,
    exit_on_open: AtomicBool,
    /// The next open reports here and never answers.
    open_hangs: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    /// Each opened harness session's event sink, in open order.
    sinks: Mutex<Vec<EventSink>>,
}

/// A fake harness that reports `kind` and records what reaches it.
#[derive(Debug)]
struct Probe {
    kind: HarnessKind,
    inner: FakeDriver,
    log: Arc<Log>,
    fail_open: Arc<AtomicBool>,
}

#[derive(Debug)]
struct ProbeSession {
    kind: HarnessKind,
    safe_mentions: bool,
    lost_exit: Option<u32>,
    inner: Arc<dyn HarnessSession>,
    log: Arc<Log>,
}

pub(super) fn claude_mention_probe() -> (Arc<dyn HarnessDriver>, Arc<AtomicBool>) {
    let log = Arc::new(Log::default());
    let support = Arc::clone(&log.safe_mentions);
    (
        Arc::new(Probe {
            kind: HarnessKind::Claude,
            inner: FakeDriver::default(),
            log,
            fail_open: Arc::default(),
        }),
        support,
    )
}

pub(super) fn reference_recorder(
    kind: HarnessKind,
) -> (Arc<dyn HarnessDriver>, impl Fn() -> Vec<TurnInput>) {
    let log = Arc::new(Log {
        record_routes: true,
        ..Log::default()
    });
    let driver = Probe {
        kind,
        inner: FakeDriver::default(),
        log: Arc::clone(&log),
        fail_open: Arc::default(),
    };
    (Arc::new(driver), move || {
        log.inputs
            .lock()
            .iter()
            .map(|(_, input)| input.clone())
            .collect()
    })
}

#[async_trait]
impl HarnessDriver for Probe {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        let mut caps = self.inner.capabilities(agent);
        if self.log.http_tools.load(Ordering::Relaxed) {
            caps.in_band_tools = false;
            caps.mcp_http = true;
        }
        if self.kind == HarnessKind::Claude
            && self.log.claude_no_attachments.load(Ordering::Relaxed)
        {
            caps.attachments = false;
        }
        caps.fork |= self.kind == HarnessKind::Claude;
        caps.native_subagents = matches!(self.kind, HarnessKind::Codex | HarnessKind::Claude);
        caps
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.log.opens.lock().push(Open {
            kind: self.kind,
            native_subagents: spec.native_subagents,
            resume: spec.resume.clone(),
            model: spec.model.as_ref().map(ToString::to_string),
            mode: spec.permission_mode,
        });
        if self.kind == HarnessKind::Fake && self.log.history_limit.swap(false, Ordering::Relaxed) {
            return Err(HarnessError::HistoryUnavailable(
                "History search limit reached".into(),
            ));
        }
        if self.fail_open.load(Ordering::Relaxed)
            || (self.kind == HarnessKind::Fake && self.log.fake_fails.load(Ordering::Relaxed))
        {
            return Err(HarnessError::Unavailable("probe refuses to open".into()));
        }
        self.log.open_error.lock().take().map_or(Ok(()), Err)?;
        if self.log.exit_on_open.swap(false, Ordering::Relaxed) {
            let exit = fleet_harness::HarnessEvent::Exited { error: None };
            sink.send(exit).await.unwrap();
        }
        let hangs = self.log.open_hangs.lock().take();
        if let Some(entered) = hangs {
            entered.send(()).unwrap();
            std::future::pending::<()>().await;
        }
        let lost_exit = self.log.lost_exit.lock().take();
        if let Some((pid, bind)) = lost_exit.zip(spec.on_process.as_ref()) {
            bind(pid);
        }
        let mut spec = spec;
        // The inner fake is the Fake kind whatever this probe reports.
        spec.harness.kind = HarnessKind::Fake;
        self.log.sinks.lock().push(sink.clone());
        let inner = self.inner.open(spec, sink).await?;
        let now = self.log.live.fetch_add(1, Ordering::SeqCst) + 1;
        self.log.max_live.fetch_max(now, Ordering::SeqCst);
        Ok(Arc::new(ProbeSession {
            kind: self.kind,
            safe_mentions: self.log.safe_mentions.load(Ordering::Acquire),
            lost_exit,
            inner,
            log: Arc::clone(&self.log),
        }))
    }
}

#[async_trait]
impl HarnessSession for ProbeSession {
    async fn confirm_file_mention_support(&self) -> Result<(), HarnessError> {
        if self.safe_mentions {
            Ok(())
        } else {
            self.inner.confirm_file_mention_support().await
        }
    }

    fn native_ref(&self) -> NativeRef {
        self.inner.native_ref()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.log.inputs.lock().push((self.kind, input.clone()));
        if self.log.refuse_next.swap(false, Ordering::Relaxed) {
            return Err(HarnessError::Unavailable("probe refuses the turn".into()));
        }
        self.inner.start_turn(turn, input).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.inner.interrupt().await
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        if self.log.record_routes {
            self.log.inputs.lock().push((self.kind, input.clone()));
        }
        self.inner.steer(input).await
    }

    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        if self.kind == HarnessKind::Acp || self.log.record_routes {
            self.inner.history_fork_point(turn)
        } else {
            None
        }
    }

    fn latest_fork_is_at(&self, turn: TurnId, point: &str) -> bool {
        self.log.record_routes && self.inner.latest_fork_is_at(turn, point)
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    fn take_open_model_report(&self) -> Option<fleet_harness::HarnessEvent> {
        self.log
            .model_fault_at_open
            .swap(false, Ordering::SeqCst)
            .then(|| fleet_harness::HarnessEvent::ModelFault {
                origin: fleet_harness::ModelReportOrigin::Open,
                revision: 0,
                standing: true,
                running: Some("probe-model".into()),
                running_effort: None,
                reason: Some("probe".into()),
            })
    }

    async fn close(&self, mode: fleet_harness::CloseMode) -> Result<NativeRef, HarnessError> {
        self.log.live.fetch_sub(1, Ordering::SeqCst);
        if self.lost_exit.is_some() {
            return Ok(self.inner.native_ref());
        }
        if self.log.unconfirmed_close.swap(false, Ordering::AcqRel) {
            let sink = self.log.sinks.lock().last().unwrap().clone();
            sink.send(fleet_harness::HarnessEvent::UnconfirmedExit {
                error: Some("synthetic unconfirmed park".into()),
            })
            .await
            .unwrap();
        }
        if self.log.slow_close.load(Ordering::Relaxed) {
            self.log.closing.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.log.closing.store(false, Ordering::SeqCst);
        }
        self.inner.close(mode).await
    }

    async fn wait_history_process_exit(&self) -> bool {
        let gate = self.log.history_exit_gate.lock().take();
        if let Some((entered, release)) = gate {
            entered.send(()).unwrap();
            release.await.unwrap();
        }
        self.log.confirmed_history_exit.load(Ordering::Acquire)
    }

    fn os_pid(&self) -> Option<u32> {
        self.lost_exit.or_else(|| {
            (self.kind == HarnessKind::Claude
                && self.log.report_history_pid.load(Ordering::Acquire))
            .then(std::process::id)
        })
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    log: Arc<Log>,
    claude_fails: Arc<AtomicBool>,
    /// Whether the fake harness can resume (R) or not (N).
    fake_resumes: bool,
    /// Whether the Claude probe can resume.
    claude_resumes: bool,
    home: TempDir,
    cwd: TempDir,
}

#[derive(Clone, Copy)]
enum AcpFixtureResume {
    Resume,
    AfterReply,
    Guarded,
    Expire,
    ResumeWithFork,
    Steer,
    LoadOnly,
    Unsupported,
    /// Like `Unsupported`, but Fleet learns it only from the agent.
    SaysNo,
    WithoutClose,
}

async fn acp_lifecycle_rig(resume: AcpFixtureResume) -> Rig {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let log = Arc::new(Log::default());
    let claude_fails = Arc::new(AtomicBool::new(false));
    let kernel =
        open_acp_lifecycle_kernel(home.path(), cwd.path(), &log, &claude_fails, resume).await;
    Rig {
        kernel,
        log,
        claude_fails,
        fake_resumes: true,
        claude_resumes: true,
        home,
        cwd,
    }
}

async fn open_acp_lifecycle_kernel(
    home: &Path,
    cwd: &Path,
    log: &Arc<Log>,
    claude_fails: &Arc<AtomicBool>,
    resume: AcpFixtureResume,
) -> Arc<Kernel> {
    let (drivers, supervisor) = acp_lifecycle_drivers(cwd, log, claude_fails, resume);
    fleet_daemon::test_support::open(
        Paths::new(home),
        DaemonConfig::default(),
        drivers,
        supervisor,
    )
    .await
    .unwrap()
}

/// Starts the daemon again as `fleetd` does, with what its sweep found.
async fn reopen_acp_after_sweep(rig: &mut Rig, sweep: &fleet_proc::SweepReport) {
    let paths = Paths::new(rig.home.path());
    let instance = fleet_daemon::server::InstanceLock::acquire(&paths)
        .await
        .unwrap();
    let (drivers, supervisor) =
        acp_lifecycle_drivers(rig.cwd.path(), &rig.log, &rig.claude_fails, Resume);
    rig.kernel = Kernel::open_after_sweep(
        paths,
        DaemonConfig {
            vault_keys: fleet_daemon::secrets::sealed::VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        drivers,
        supervisor,
        fleet_daemon::endpoints::RoutingConfig::default(),
        sweep,
        &instance,
    )
    .await
    .unwrap();
}

fn acp_lifecycle_drivers(
    cwd: &Path,
    log: &Arc<Log>,
    claude_fails: &Arc<AtomicBool>,
    resume: AcpFixtureResume,
) -> (DriverRegistry, Supervisor) {
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};

    let script = r#"
        model=fast; effort=low; other=large
        [ ! -f "$2/lists-no-session" ] || set -- '{"sessionCapabilities":{"resume":{},"close":{},"list":{}}}' "$2"
        if [ -f "$2/select" ]; then scenario=$(cat "$2/select"); fi
        case "$scenario" in notified) model=slow ;; cold|learned) printf N >> "$2/order" ;; esac
        options() {
            [ -n "$scenario" ] && [ ! -f "$2/resume-was-sent" ] || return 0
            if [ "$scenario" = guard-missing ]; then
                printf ',"configOptions":[{"id":"other","name":"Other","type":"select","category":"model","currentValue":"tiny","options":[{"value":"tiny","name":"Tiny"}]}]'
                return
            fi
            if [ "$effort" = high ] && [ "$scenario" = gone ]; then printf ',"configOptions":[]'; return; fi
            if [ "$scenario" = notified ]; then printf ',"modes":{"currentModeId":"plan","availableModes":[{"id":"plan","name":"Plan"},{"id":"ask","name":"Ask"}]}'; fi
            if [ "$scenario" = private-mode ]; then printf ',"modes":{"currentModeId":"synthetic-open-marker","availableModes":[{"id":"synthetic-open-marker","name":"Fixture"}]}'; fi
            if [ "$scenario" = dup ] && [ "$effort" = high ]; then extra='{"id":"other","type":"select","name":"Copy","currentValue":"a","options":[{"value":"a","name":"A"}]},'; fi
            printf ',"configOptions":[%s{"id":"model","name":"Model","type":"select","category":"model","currentValue":"%s","options":[{"value":"fast","name":"Fast"}]},{"id":"effort","name":"Effort","type":"select","category":"thought_level","currentValue":"%s","options":[{"value":"high","name":"High"}]},{"id":"other","name":"Other","type":"select","category":"model","currentValue":"%s","options":[{"value":"tiny","name":"Tiny"}]}]' "$extra" "$model" "$effort" "$other"
        }
        while IFS= read -r line; do
            id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+|"[^"]+").*/\1/p')
            printf '%s\n' "$line" >> "$2/requests"
            case "$line" in
                *'"initialize"'*)
                    if [ -f "$2/block-initialize" ]; then
                        : > "$2/initialize-held"
                        while [ ! -f "$2/release-initialize" ]; do /bin/sleep 0.01; done
                    fi
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":%s,"authMethods":[{"id":"fixture-login","name":"Fixture login"}]}}\n' "$id" "$1" ;;
                *'"session/new"'*)
                    while [ -f "$2/block-new" ] && [ ! -f "$2/release-new" ]; do /bin/sleep 0.01; done
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"synthetic-acp-%s"%s}}\n' "$id" "$$" "$(options "$@")" ;;
                *'"session/set_mode"'*) printf M >> "$2/order"
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-acp-%s","update":{"sessionUpdate":"config_option_update","configOptions":[]}}}\n{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$$" "$id" ;;
                *'"session/set_config_option"'*)
                    case "$line" in
                        *'"configId":"model"'*'"value":"fast"'*) model=fast; printf B >> "$2/order" ;;
                        *'"configId":"effort"'*'"value":"high"'*) effort=high; printf E >> "$2/order" ;;
                        *'"configId":"other"'*'"value":"tiny"'*) [ "$scenario" = mismatch ] || other=tiny; printf S >> "$2/order" ;;
                    esac
                    update=
                    case "$scenario:$effort:$other" in
                        after-*:high:large)
                            values=$(scenario=${scenario#after-} options "$@")
                            update=$(printf '\n{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-acp-%s","update":{"sessionUpdate":"config_option_update"%s}}}' "$$" "$values") ;;
                    esac
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"_meta":{}%s}}%s\n' "$id" "$(options "$@")" "$update" ;;
                *'"session/resume"'*)
                    : > "$2/resume-was-sent"
                    if [ -f "$2/refuse-restore" ]; then
                        printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32603,"message":"synthetic provider detail"}}\n' "$id"
                    elif [ -f "$2/auth-restore" ]; then
                        printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32000,"message":"synthetic provider detail"}}\n' "$id"
                    elif [ -f "$2/malformed-open" ]; then
                        printf '{"jsonrpc":"2.0","id":%s,"result":"synthetic-open-marker"}\n' "$id"
                    else
                        printf '{"jsonrpc":"2.0","id":%s,"result":{"_meta":{}%s}}\n' "$id" "$(options "$@")"
                    fi ;;
                *'"session/list"'*) printf '{"jsonrpc":"2.0","id":%s,"result":{"sessions":[]}}\n' "$id" ;;
                *'"session/fork"'*)
                    printf 'fork\n' >> "$2/fork-was-sent"
                    if [ -f "$2/distinct-fork-child" ]; then child=synthetic-discarded; else child=synthetic-parked; fi
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$child" ;;
                *'"session/close"'*)
                    printf '%s\n' "$line" >> "$2/close-requests"
                    end='"result":{}'
                    [ ! -f "$2/refuse-close" ] || end='"error":{"code":-32603,"message":"synthetic"}'
                    printf '{"jsonrpc":"2.0","id":%s,%s}\n' "$id" "$end" ;;
                *'"session/load"'*)
                    : > "$2/load-was-sent"
                    printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
                *'"session/prompt"'*'"hold for guidance"'*)
                    original="$id"
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-acp-%s","update":{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact","description":"Compact"}]}}}\n' "$$" ;;
                *'"session/prompt"'*'"steer":true'*)
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$original"
                    while [ ! -f "$2/release-prompt" ]; do /bin/sleep 0.01; done
                    if [ -f "$2/refuse-guidance" ]; then
                        printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32000,"message":"refused","data":{"_meta":{"fleet":{"steerRefused":true,"reason":"late"}}}}}\n' "$id"
                    else
                        printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":true}}}}\n' "$id"
                    fi ;;
                *'"session/prompt"'*)
                    if [ -f "$2/select" ]; then printf P >> "$2/order"; fi
                    printf '%s\n' "$line" >> "$2/prompt-requests"
                    : > "$2/prompt-was-sent"
                    while [ -f "$2/block-prompt" ] && [ ! -f "$2/release-prompt" ]; do
                        [ ! -f "$2/crash" ] || exit 1; /bin/sleep 0.01
                    done
                    output=
                    case "$line" in *'older turn'*|*'ask then fail'*) printf '{"jsonrpc":"2.0","id":70,"method":"elicitation/create","params":{"sessionId":"synthetic-acp-%s","mode":"form","message":"%04097d","requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}}\n' "$$" 0; IFS= read -r reply ;; esac
                    case "$line" in
                        *'older turn'*) output='{"sessionUpdate":"tool_call","toolCallId":"older","title":"run"}' ;;
                        *'text then fail'*) output='{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"on it"}}' ;;
                        *'late then fail'*) output='{"sessionUpdate":"tool_call_update","toolCallId":"older","status":"completed"}' ;;
                    esac
                    [ -z "$output" ] || printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-acp-%s","update":%s}}\n' "$$" "$output"
                    case "$line" in *'then fail'*|*'only fail'*)
                        printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32603,"message":"failed"}}\n' "$id"
                        continue ;;
                    esac
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id" ;;
            esac
        done
    "#;
    let caps = match resume {
        Resume | AfterReply => r#"{"sessionCapabilities":{"resume":{},"close":{}}}"#,
        ResumeWithFork | Guarded | Expire => {
            r#"{"sessionCapabilities":{"resume":{},"close":{},"fork":{}}}"#
        }
        AcpFixtureResume::Steer => {
            r#"{"sessionCapabilities":{"resume":{},"close":{},"fork":{}},"_meta":{"fleet":{"steer":true}}}"#
        }
        AcpFixtureResume::LoadOnly => r#"{"loadSession":true,"sessionCapabilities":{"close":{}}}"#,
        AcpFixtureResume::Unsupported | AcpFixtureResume::SaysNo => {
            r#"{"sessionCapabilities":{"close":{}}}"#
        }
        AcpFixtureResume::WithoutClose => r#"{"sessionCapabilities":{"resume":{}}}"#,
    };
    let supervisor = Supervisor::new();
    let command = if cwd.join("missing-program-fixture").is_file() {
        cwd.join("synthetic-missing-agent")
    } else {
        "/bin/sh".into()
    };
    let mut agent = AcpAgentConfig::new("lifecycle-fixture", command)
        .permission_modes(vec![PermissionMode::Ask, PermissionMode::Plan])
        .args([
            "-c",
            script,
            "lifecycle-fixture",
            caps,
            cwd.to_str().unwrap(),
        ])
        .endpoint_mapping(fleet_harness_acp::EndpointEnvMapping::Claude);
    agent.known.resume &= !matches!(resume, AcpFixtureResume::Unsupported);
    agent.steer_input_gate = Arc::clone(&log.steer_input_gate);
    agent.require_model = matches!(resume, Guarded);
    agent.elicitation_form = true;
    agent.select_deadline = matches!(resume, Expire).then(tokio::time::Instant::now);
    if matches!(resume, AfterReply) {
        let update = log.select_update.clone();
        agent.select_update = Some(update.clone());
        agent.config_values_gate = Some(Arc::new(move |_| update.cancel()));
    }
    agent.compact_by_command = matches!(resume, AcpFixtureResume::Steer);
    let mut config = AcpDriverConfig::new().agent(agent);
    config.supervisor = Some(supervisor.clone());
    let drivers = DriverRegistry::new()
        .with(Arc::new(Probe {
            kind: HarnessKind::Fake,
            inner: FakeDriver::new(FakeConfig::default()),
            log: Arc::clone(log),
            fail_open: Arc::new(AtomicBool::new(false)),
        }))
        .with(Arc::new(Probe {
            kind: HarnessKind::Claude,
            inner: FakeDriver::new(FakeConfig::default()),
            log: Arc::clone(log),
            fail_open: Arc::clone(claude_fails),
        }))
        .with(Arc::new(AcpDriver::new(config)));
    (drivers, supervisor)
}

async fn select_case(mode: AcpFixtureResume, case: &str, order: &str, error: &str) {
    let rig = acp_lifecycle_rig(mode).await;
    std::fs::write(rig.cwd.path().join("select"), case).unwrap();
    let mut req = create_req(rig.cwd.path());
    req.harness = acp_fixture_harness();
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    req.model = (case == "notified").then(|| "fast".into());
    if case != "cold" {
        sessions.create(&ctx, req.clone()).await.unwrap();
    }
    req.model = None;
    sessions.force_reopen(case == "missing");
    let effort = matches!(case, "prompt" | "gone" | "dup") || matches!(mode, AfterReply);
    req.reasoning_effort = effort.then(|| "high".into());
    req.initial_prompt = (case != "resume").then(|| TurnInput::text("hello"));
    let value = if case == "learned" { "Tiny" } else { "tiny" };
    let choice = serde_json::from_value(serde_json::json!({"id":"other","value":value})).unwrap();
    req.select = Some(Box::new(fleet_core::capabilities::HarnessSelection::Acp(
        choice,
    )));
    let result = sessions.create(&ctx, req).await;
    if let Ok(row) = &result {
        rig.wait(row.id, case, |row| !row.state.is_busy()).await;
        if case == "fork" {
            rig.wait(row.id, case, |row| row.last_turn.is_some()).await;
            sessions.park(row.id).await.unwrap();
            let child = sessions.fork(&ctx, row.id).await;
            assert!(child.is_ok_and(|child| child.select.is_none()));
            for want in [Some(row.select.as_deref().unwrap()), None] {
                rig.claude_fails.store(want.is_some(), Ordering::Relaxed);
                rig.queue(row.id, CLAUDE, None, false).await.unwrap();
                assert_eq!(rig.turn(row.id, "go").await.is_err(), want.is_some());
                assert_eq!(rig.get(row.id).await.select.as_deref(), want);
            }
        }
        if case == "resume" {
            let scope = fleet_protocol::StopScope::Session;
            sessions.park(row.id).await.unwrap();
            let id = fleet_core::EndpointId::new();
            let profile = serde_json::from_value(serde_json::json!({"id":id,"api":"anthropic","name":"test","base_url":"http://127.0.0.1:9","via":"direct"})).unwrap();
            rig.kernel.deps.endpoints.put(profile).await.unwrap();
            assert!(sessions.update_endpoint(row.id, Some(id)).await.is_ok());
            assert_eq!(rig.get(row.id).await.endpoint, Some(id));
            assert!(sessions.resume(&ctx, row.id, scope).await.is_ok());
        }
    }
    let rows = sessions.list(SessionFilter::default(), PageRequest::default());
    let mut rows = rows.await.unwrap().items.into_iter();
    let lost = rows.find(|row| matches!(row.state, SessionState::Failed { .. }));
    let full = lost.map(|row| format!("{0}. The agent did not get the prompt. The chat of session {1} has it: `fleet session transcript {1} --all`.", error.trim_end_matches('.'), row.id));
    assert_eq!(full.is_none(), ["", ROUTE_ERROR].contains(&error), "{case}");
    let error = full.as_deref().unwrap_or(error);
    rig.kernel.shutdown().await;
    let sent = std::fs::read_to_string(rig.cwd.path().join("order")).unwrap_or_default();
    assert!(!matches!(mode, AfterReply) || rig.log.select_update.is_cancelled());
    assert_eq!(sent, order);
    assert!(case != "missing" || rig.cwd.path().join("resume-was-sent").exists());
    let failed = result.err().map(|err| (err.message, err.not_sent));
    assert_eq!(failed, (!error.is_empty()).then(|| (error.into(), true)));
}

#[tokio::test]
async fn acp_select_route_mismatch() {
    select_case(Resume, "cold", "", ROUTE_ERROR).await;
    select_case(Resume, "learned", "N", ROUTE_ERROR).await;
}

#[tokio::test]
async fn acp_select_initial_prompt() {
    select_case(Resume, "prompt", "ESP", "").await;
    select_case(Resume, "gone", "E", SELECT_ERROR).await;
    select_case(Resume, "notified", "MBM", SELECT_ERROR).await;
    select_case(Resume, "dup", "E", SELECT_ERROR).await;
    select_case(AfterReply, "after-gone", "E", SELECT_ERROR).await;
    select_case(AfterReply, "after-dup", "E", SELECT_ERROR).await;
}

#[tokio::test]
async fn acp_select_reply_mismatch() {
    select_case(Guarded, "guard", "SBP", "").await;
    select_case(Guarded, "guard-missing", "", SELECT_ERROR).await;
    select_case(Expire, "expire", "", "finish ACP provisional handoff").await;
    select_case(Resume, "mismatch", "S", SELECT_ERROR).await;
}

#[tokio::test]
async fn acp_select_resume() {
    select_case(Resume, "resume", "S", "").await;
    select_case(ResumeWithFork, "fork", "SP", "").await;
    select_case(Resume, "missing", "SP", "").await;
}

fn acp_fixture_harness() -> HarnessRef {
    let mut harness = HarnessRef::new(HarnessKind::Acp);
    harness.agent = Some("lifecycle-fixture".into());
    harness
}

async fn new_acp_before_life(
    rig: &Rig,
) -> (
    SessionId,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<Session, ServiceError>>,
) {
    std::fs::write(rig.cwd.path().join("block-new"), []).unwrap();
    let mut req = create_req(rig.cwd.path());
    req.harness = acp_fixture_harness();
    let kernel = Arc::clone(&rig.kernel);
    let create = tokio::spawn(async move {
        let mut ctx = RequestCtx::internal();
        ctx.meta = fleet_protocol::request::RequestMeta::idempotent("synthetic-acp-window");
        kernel.sessions.create(&ctx, req).await
    });
    let id: SessionId = tokio::time::timeout(WAIT, async {
        loop {
            let id = rig
                .kernel
                .deps
                .store
                .read(|conn| {
                    let operation = fleet_store::operations::by_idempotency_key(
                        conn,
                        "session.create:synthetic-acp-window",
                    )?;
                    Ok(operation.and_then(|operation| {
                        serde_json::from_value(operation.data["session"].clone()).ok()
                    }))
                })
                .await
                .unwrap();
            if let Some(id) = id {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let (inserted, release) = rig.kernel.sessions.reopen_opened_pause().arm(id);
    std::fs::write(rig.cwd.path().join("release-new"), []).unwrap();
    tokio::time::timeout(WAIT, inserted).await.unwrap().unwrap();
    let owner = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::broker_delivery::owner_snapshot(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert!(owner.key.life.is_none());
    (id, release, create)
}

async fn queue_acp_report(
    store: &fleet_store::Store,
    parent: SessionId,
    child: SessionId,
) -> fleet_store::broker_delivery::GenerationId {
    use fleet_core::Timestamp;
    use fleet_core::model::{Delegation, DelegationPhase, DelegationResult, DelegationStatus};
    use fleet_store::broker_delivery::{GenerationId, Write};
    let running = Delegation {
        parent,
        child,
        root: parent,
        depth: 1,
        generation: 1,
        status: DelegationStatus::Running,
        phase: DelegationPhase::Starting,
        description: "synthetic track".into(),
        created_at: Timestamp(1),
        updated_at: Timestamp(2),
        project: None,
        tool_item: None,
        reason: None,
        results: Vec::new(),
        notified: false,
        waiting_on: None,
        silent: false,
    };
    let report = GenerationId::from(&running);
    let settled = Delegation {
        status: DelegationStatus::Completed,
        phase: DelegationPhase::Idle,
        results: vec![DelegationResult {
            unconfirmed_children: Vec::new(),
            generation: 1,
            status: DelegationStatus::Completed,
            item: None,
            excerpt: "synthetic report".into(),
            reason: None,
            finished_at: Timestamp(2),
        }],
        ..running.clone()
    };
    store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::BrokerDelivery(Box::new(Write::Start(running))),
            fleet_store::WriteCmd::BrokerDelivery(Box::new(Write::Settle {
                operation: uuid::Uuid::now_v7(),
                record: settled,
                report: true,
            })),
        ]))
        .await
        .unwrap();
    report
}

#[tokio::test]
async fn acp_new_installs_life_before_person_retry_and_one_durable_report() {
    use fleet_store::broker_delivery::{acceptance_receipt, generation};

    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let child = rig.create().await.id;
    let (parent, release, creating) = new_acp_before_life(&rig).await;
    let error = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            parent,
            TurnInput::text("person retry"),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Conflict);
    let store = &rig.kernel.deps.store;
    let report = queue_acp_report(store, parent, child).await;
    assert!(
        store
            .read(move |conn| generation(conn, report))
            .await
            .unwrap()
            .unwrap()
            .accepted_by
            .is_none()
    );
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, creating)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let accepted = tokio::time::timeout(WAIT, async {
        loop {
            let accepted = store
                .read(move |conn| {
                    generation(conn, report)?
                        .and_then(|row| row.accepted_by)
                        .map_or(Ok(None), |operation| acceptance_receipt(conn, operation))
                })
                .await
                .unwrap();
            if let Some(accepted) = accepted {
                break accepted;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(accepted.reports, [report]);
    rig.wait(parent, "broker report turn ends", |row| {
        row.last_turn
            .as_ref()
            .is_some_and(|turn| turn.turn == accepted.target.turn)
    })
    .await;
    rig.turn(parent, "person retry").await.unwrap();
    let text = rig
        .items(parent)
        .await
        .into_iter()
        .filter_map(|item| match item.body {
            ItemBody::Message {
                role: Role::User,
                content,
            } => Some(content),
            _ => None,
        })
        .flatten()
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(
        text.matches("delegate synthetic track (").count(),
        1,
        "{text}"
    );
    assert_eq!(text.matches("person retry").count(), 1, "{text}");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_new_row_without_life_is_recoverable_after_restart() {
    acp_new_life_install_failure(true).await;
}

#[tokio::test]
async fn acp_new_failed_install_settles_the_checked_row() {
    acp_new_life_install_failure(false).await;
}

async fn acp_new_life_install_failure(crash_before_settlement: bool) {
    use fleet_store::broker_delivery::owner_snapshot;

    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let (id, release, creating) = new_acp_before_life(&rig).await;
    let before = rig.get(id).await;
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.busy_timeout(WAIT).unwrap();
    db.execute_batch("CREATE TRIGGER reject_fixture_life BEFORE UPDATE ON broker_delivery_turn_owners WHEN NEW.life_id IS NOT NULL BEGIN SELECT RAISE(ABORT, 'synthetic life install failure'); END;").unwrap();
    if crash_before_settlement {
        db.execute_batch("CREATE TRIGGER reject_fixture_failed_row BEFORE UPDATE ON sessions WHEN NEW.state = 'failed' BEGIN SELECT RAISE(ABORT, 'synthetic interruption before failure settlement'); END;").unwrap();
    }
    release.send(()).unwrap();
    assert!(
        tokio::time::timeout(WAIT, creating)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let failed = rig.get(id).await;
    if crash_before_settlement {
        assert_eq!(failed.state, SessionState::Starting);
    } else {
        assert!(matches!(failed.state, SessionState::Failed { .. }));
    }
    assert_eq!(failed.native, before.native);
    assert!(
        rig.kernel
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, id))
            .await
            .unwrap()
            .unwrap()
            .key
            .life
            .is_none()
    );
    rig.kernel.shutdown().await;
    if !crash_before_settlement {
        return;
    }
    db.execute_batch("DROP TRIGGER reject_fixture_life")
        .unwrap();
    db.execute_batch("DROP TRIGGER reject_fixture_failed_row")
        .unwrap();
    drop(db);
    let restarted = open_acp_lifecycle_kernel(
        rig.home.path(),
        rig.cwd.path(),
        &rig.log,
        &rig.claude_fails,
        AcpFixtureResume::Resume,
    )
    .await;
    restarted
        .sessions
        .resume(
            &RequestCtx::internal(),
            id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap();
    assert_eq!(
        restarted.sessions.get(id).await.unwrap().native.id,
        before.native.id
    );
    assert!(
        restarted
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, id))
            .await
            .unwrap()
            .unwrap()
            .key
            .life
            .is_some()
    );
    restarted.shutdown().await;
}

#[tokio::test]
async fn acp_new_starting_publication_failure_settles_the_checked_row() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let (id, release, creating) = new_acp_before_life(&rig).await;
    let before = rig.get(id).await;
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.busy_timeout(WAIT).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_fixture_starting BEFORE INSERT ON items
         WHEN instr(NEW.data, CAST('starting' AS BLOB)) != 0
          AND instr(NEW.data, CAST('failed' AS BLOB)) = 0
         BEGIN SELECT RAISE(ABORT, 'synthetic Starting publication failure'); END;",
    )
    .unwrap();
    release.send(()).unwrap();
    assert!(
        tokio::time::timeout(WAIT, creating)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let failed = rig.get(id).await;
    assert!(
        rig.kernel
            .deps
            .store
            .read(move |conn| { fleet_store::broker_delivery::owner_snapshot(conn, id) })
            .await
            .unwrap()
            .unwrap()
            .key
            .life
            .is_none()
    );
    assert!(matches!(failed.state, SessionState::Failed { .. }));
    assert_eq!(failed.native, before.native);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_new_publication_refusal_releases_the_direct_reservation() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.busy_timeout(WAIT).unwrap();
    db.execute_batch("CREATE TRIGGER reject_fixture_new BEFORE INSERT ON sessions BEGIN SELECT RAISE(ABORT, 'synthetic checked binding refusal'); END;").unwrap();
    assert!(
        rig.kernel
            .sessions
            .create(&RequestCtx::internal(), request)
            .await
            .is_err()
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM acp_new_reservations", [], |row| row
            .get::<_, u32>(
            0
        ))
        .unwrap(),
        0
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_live_close_reconciles_failed_actor_publication() {
    for row in [true, false] {
        Box::pin(acp_close_that_the_store_refuses(row)).await;
    }
}

/// `refuse_row`: the store refuses the row of the end each time. Else it refuses only the history
/// of the end, so that the second write saves the row.
async fn acp_close_that_the_store_refuses(refuse_row: bool) {
    use fleet_store::acp_lifecycle as state;

    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let row = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let id = row.id;
    let store = &rig.kernel.deps.store;
    let key = store
        .read(move |conn| state::binding(conn, id))
        .await
        .unwrap()
        .unwrap()
        .key;
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.busy_timeout(WAIT).unwrap();
    let write = if refuse_row {
        "UPDATE ON sessions WHEN NEW.state = 'stopped'"
    } else {
        "INSERT ON items WHEN instr(NEW.data, CAST('session_state' AS BLOB)) > 0"
    };
    db.execute_batch(&format!("CREATE TRIGGER reject_fixture_close BEFORE {write} BEGIN SELECT RAISE(ABORT, 'synthetic close publication refusal'); END;")).unwrap();
    assert!(rig.kernel.sessions.stop(id).await.is_err());
    let ended = rig.get(id).await.state == SessionState::Stopped;
    assert_eq!(ended, !refuse_row);
    let attempt = store
        .read(move |conn| state::operation(conn, &key))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        attempt.state,
        state::OperationState::Failed { settled: true, .. }
    ));
    assert_eq!(rig.get(id).await.native, row.native);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cancelled_rowless_acp_close_before_dispatch_keeps_the_previous_attempt() {
    use fleet_core::{OperationId, Timestamp};
    use fleet_store::{WriteCmd, acp_lifecycle as state};

    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let mut ctx = RequestCtx::internal();
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let id = rig.kernel.sessions.create(&ctx, request).await.unwrap().id;
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    rig.kernel.sessions.park(id).await.unwrap();
    let store = &rig.kernel.deps.store;
    let binding = store
        .read(move |conn| state::binding(conn, id))
        .await
        .unwrap()
        .unwrap();
    let key = binding.key;
    let previous = OperationId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change: state::OperationChange::Begin {
                    session: id,
                    generation: Some(binding.generation),
                    attempt: previous,
                    kind: state::OperationKind::Close,
                    reply_deadline: Some(Timestamp(i64::MAX)),
                },
            },
            WriteCmd::DeleteSession(id),
            WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change: state::OperationChange::FinishOrphanClose {
                    attempt: previous,
                    outcome: Err(state::OperationFailure {
                        reason: "synthetic confirmed reap".into(),
                        settled: true,
                    }),
                },
            },
        ]))
        .await
        .unwrap();
    let (reached, release) = rig
        .kernel
        .sessions
        .acp_retry_intent_committed_pause()
        .arm(id);
    let request = || fleet_protocol::RequestBody::AcpFences {
        after: None,
        retry: Some(previous),
    };
    {
        let retry = rig.kernel.handle(&ctx, request());
        tokio::pin!(retry);
        tokio::select! {
            result = &mut retry => panic!("retry returned before the gate: {result:?}"),
            reached = tokio::time::timeout(WAIT, reached) => reached.unwrap().unwrap(),
        }
        let current = store
            .read({
                let key = key.clone();
                move |conn| state::operation(conn, &key)
            })
            .await
            .unwrap()
            .unwrap();
        assert_ne!(current.attempt, previous);
        assert_eq!(current.state, state::OperationState::Pending);
    }
    drop(release);
    tokio::time::timeout(WAIT, async {
        loop {
            let current = store
                .read({
                    let key = key.clone();
                    move |conn| state::operation(conn, &key)
                })
                .await
                .unwrap()
                .unwrap();
            if current.attempt == previous {
                assert!(matches!(
                    current.state,
                    state::OperationState::Failed { settled: true, .. }
                ));
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("an unsent retry must not strand its new Pending attempt");
    assert!(!rig.cwd.path().join("close-requests").exists());
    rig.kernel.handle(&ctx, request()).await.unwrap();
    let closes = std::fs::read_to_string(rig.cwd.path().join("close-requests")).unwrap();
    assert_eq!(closes.lines().count(), 1);
    assert!(
        store
            .read(move |conn| state::operation(conn, &key))
            .await
            .unwrap()
            .is_none()
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_delegated_new_preserves_the_launch_receipt_or_settles_without_a_row() {
    use fleet_store::broker_delivery::owner_snapshot;

    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let parent = rig.create().await.id;
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::RequestBody::SetLimits {
                changes: vec![fleet_protocol::LimitChange {
                    key: "max_tree_concurrency".into(),
                    value: Some(1),
                }],
            },
        )
        .await
        .unwrap();
    let tools = rig.kernel.broker.tool_host(parent);
    let launch = |prompt: &'static str| {
        tools.call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate",
            serde_json::json!({"harness": "acp", "agent": "lifecycle-fixture", "prompt": prompt}),
        )
    };
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.busy_timeout(WAIT).unwrap();
    db.execute_batch("CREATE TRIGGER reject_fixture_launch BEFORE INSERT ON sessions WHEN NEW.parent_id IS NOT NULL BEGIN SELECT RAISE(ABORT, 'synthetic launch write failure'); END;").unwrap();
    let rejected = tokio::time::timeout(WAIT, launch("fail before publication"))
        .await
        .unwrap();
    assert!(rejected.is_error, "{}", rejected.text);
    let stats = rig.kernel.broker.tree_stats(parent);
    assert_eq!((stats.running, stats.active), (0, 0));
    let store = &rig.kernel.deps.store;
    let rejected_id = store.read(move |conn| {
        let children = conn.prepare("SELECT session_id FROM broker_delivery_owner_operations WHERE parent_id = ?1 AND kind = 'launch_grant' AND outcome = 'launch_failed_before_session'")?
            .query_map([parent.as_bytes()], |row| row.get::<_, uuid::Uuid>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(children.len(), 1);
        let id = SessionId::from_uuid(children[0]);
        assert!(fleet_store::sessions::get(conn, id)?.is_none());
        assert!(owner_snapshot(conn, id)?.is_none());
        assert!(fleet_store::acp_lifecycle::new_reservation(conn, id)?.is_none());
        Ok(id)
    }).await.unwrap();
    db.execute_batch("DROP TRIGGER reject_fixture_launch")
        .unwrap();
    drop(db);
    std::fs::write(rig.cwd.path().join("block-prompt"), []).unwrap();
    let launched = tokio::time::timeout(WAIT, launch("materialize exactly once"))
        .await
        .unwrap();
    assert!(!launched.is_error, "{}", launched.text);
    let result: serde_json::Value = serde_json::from_str(&launched.text).unwrap();
    let child: SessionId = serde_json::from_value(result["delegate"].clone()).unwrap();
    assert_ne!(child, rejected_id);
    store.read(move |conn| {
        let owner = owner_snapshot(conn, child)?.unwrap();
        let matched: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM broker_delivery_owner_operations WHERE session_id = ?1 AND parent_id = ?2 AND session_incarnation = ?3 AND parent_incarnation = ?4 AND reservation_id = ?5 AND generation = ?6 AND kind = 'launch_grant' AND outcome = 'materialized')",
            rusqlite::params![child.as_bytes(), parent.as_bytes(), owner.key.incarnation, owner.key.parent_incarnation, owner.key.reservation.map(|id| id.as_uuid()), owner.key.generation],
            |row| row.get(0),
        )?;
        assert!(matched, "the launched actor must own its admitted incarnation");
        assert!(fleet_store::acp_lifecycle::binding(conn, child)?.is_some());
        assert!(fleet_store::acp_lifecycle::new_reservation(conn, child)?.is_none());
        Ok(())
    }).await.unwrap();
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
    std::fs::write(rig.cwd.path().join("release-prompt"), []).unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_followup_survives_the_bounded_admission_wait() {
    use fleet_core::model::{DelegationStatus, DelegationWait};
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let create_holder = || async {
        let mut request = create_req(rig.cwd.path());
        request.harness.agent = Some("fake:resume=0".into());
        rig.kernel
            .sessions
            .create(&RequestCtx::internal(), request)
            .await
            .unwrap()
            .id
    };
    let parent = create_holder().await;
    let tools = rig.kernel.broker.tool_host(parent);
    let launched = tools.call(fleet_harness::ToolCallCtx::default(), "fleet_delegate",
        serde_json::json!({"harness":"acp","agent":"lifecycle-fixture","prompt":"first synthetic turn"})).await;
    assert!(!launched.is_error, "{}", launched.text);
    let child: SessionId = serde_json::from_value(
        serde_json::from_str::<serde_json::Value>(&launched.text).unwrap()["delegate"].clone(),
    )
    .unwrap();
    let record = || async {
        rig.kernel
            .broker
            .list(parent, PageRequest::default())
            .await
            .unwrap()
            .items
            .into_iter()
            .find(|record| record.child == child)
            .unwrap()
    };
    tokio::time::timeout(WAIT, async {
        while !record().await.status.is_terminal()
            || rig.get(child).await.state != SessionState::Idle
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    rig.kernel.sessions.park(child).await.unwrap();
    let blocker = create_holder().await;
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::RequestBody::SetLimits {
                changes: vec![fleet_protocol::LimitChange {
                    key: "max_live_sessions".into(),
                    value: Some(2),
                }],
            },
        )
        .await
        .unwrap();
    let queued = tools
        .call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_delegate_message",
            serde_json::json!({"delegate":child,"message":"synthetic deferred follow-up"}),
        )
        .await;
    assert!(!queued.is_error, "{}", queued.text);
    tokio::time::timeout(WAIT, async {
        while !matches!(
            record().await.waiting_on,
            Some(DelegationWait::LiveSessions)
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (expired, release) = rig.kernel.sessions.acp_admission_expired_pause().arm(child);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(41)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(2), expired)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rig.get(child).await.state, SessionState::Parked);
    assert!(
        !std::fs::read_to_string(rig.cwd.path().join("prompt-requests"))
            .unwrap()
            .contains("synthetic deferred follow-up")
    );
    release.send(()).unwrap();
    rig.kernel.sessions.stop(blocker).await.unwrap();
    let finished = tokio::time::timeout(WAIT, async {
        loop {
            let record = record().await;
            if record.generation == 2 && record.status.is_terminal() {
                break record;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(finished.status, DelegationStatus::Completed, "{finished:?}");
    let prompts = std::fs::read_to_string(rig.cwd.path().join("prompt-requests")).unwrap();
    assert_eq!(
        prompts
            .lines()
            .filter(|line| line.contains("synthetic deferred follow-up"))
            .count(),
        1
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_handoff_commit_guard_uses_the_fixed_refusal() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = rig.create().await.id;
    rig.turn(id, "seed the source").await.unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    let before = rig.get(id).await;
    let (reached, release) = rig.kernel.sessions.handoff_commit_pause().arm(id);
    let deny = Arc::new(AtomicBool::new(false));
    let sending = send_guarded(
        &rig,
        id,
        TurnInput::text("request handoff"),
        Some(switch_guard(&deny)),
    );
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    deny.store(true, Ordering::Release);
    release.send(()).unwrap();
    let error = sending.await.unwrap().unwrap_err();
    assert!(error.not_sent);
    assert_eq!(
        error.message,
        format!(
            "the harness handoff did not apply: {}",
            HandoffFailure::SignIn.message()
        )
    );
    assert_eq!(rig.get(id).await, before);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_fresh_handoff_commits_the_checked_binding_on_the_first_actor_write() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = rig.create().await.id;
    rig.turn(id, "seed the source").await.unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    let before = rig.get(id).await;
    let (reached, release) = rig.kernel.sessions.handoff_commit_pause().arm(id);
    let sending = send_guarded(&rig, id, TurnInput::text("apply the handoff"), None);
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    assert_eq!(rig.get(id).await, before);
    let store = &rig.kernel.deps.store;
    assert!(
        store
            .read(move |conn| fleet_store::acp_lifecycle::new_reservation(conn, id))
            .await
            .unwrap()
            .is_some()
    );
    release.send(()).unwrap();
    sending.await.unwrap().unwrap();
    let (row, binding, reservation) = store
        .read(move |conn| {
            Ok((
                fleet_store::sessions::get(conn, id)?,
                fleet_store::acp_lifecycle::binding(conn, id)?,
                fleet_store::acp_lifecycle::new_reservation(conn, id)?,
            ))
        })
        .await
        .unwrap();
    let row = row.unwrap();
    assert_eq!(row.harness, acp_fixture_harness());
    assert_eq!(
        row.native.id.as_deref(),
        Some(binding.unwrap().key.native_id.as_str())
    );
    assert!(reservation.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_handoff_return_checks_and_resumes_the_archived_binding() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = rig.create().await.id;
    rig.turn(id, "seed the source").await.unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    rig.turn(id, "move to ACP").await.unwrap();
    let first = rig.get(id).await;
    assert_eq!(first.harness, acp_fixture_harness());
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "return to Claude").await.unwrap();
    assert_eq!(rig.get(id).await.harness, CLAUDE);
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    let parked = rig.get(id).await;
    let store = &rig.kernel.deps.store;
    let earlier = parked
        .handoff
        .as_ref()
        .unwrap()
        .earlier_for(&acp_fixture_harness())
        .unwrap();
    let key = fleet_core::acp_lifecycle::NativeKey::for_ref(&earlier.native, None).unwrap();
    let left_at = earlier.left_at;
    let read_key = key.clone();
    assert!(
        store
            .read(
                move |conn| fleet_store::acp_lifecycle::archived_handoff_binding(
                    conn, id, left_at, &read_key
                )
            )
            .await
            .unwrap()
            .is_some()
    );
    rig.turn(id, "return to the same ACP conversation")
        .await
        .unwrap();
    assert_eq!(rig.get(id).await.native.id, first.native.id);
    assert!(
        store
            .read(move |conn| fleet_store::acp_lifecycle::binding(conn, id))
            .await
            .unwrap()
            .is_some_and(|binding| binding.key == key)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_handoff_return_without_archived_proof_keeps_the_row() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = rig.create().await.id;
    rig.turn(id, "seed the source").await.unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    let mut saved = rig.get(id).await;
    saved
        .handoff
        .get_or_insert_default()
        .earlier
        .push(fleet_core::handoff::EarlierConversation {
            harness: acp_fixture_harness(),
            native: NativeRef {
                id: Some("unproven-acp".into()),
                ..NativeRef::default()
            },
            endpoint: None,
            left_at: fleet_core::ItemId::new(),
        });
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(saved))
        .await
        .unwrap();
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    let before = rig.get(id).await;
    let items = rig.items(id).await;
    let refusal = rig
        .turn(id, "must not replay the source")
        .await
        .unwrap_err();
    assert_eq!(
        refusal.message,
        format!(
            "the harness handoff did not apply: {}",
            fleet_core::handoff::HandoffFailure::Resume.message()
        )
    );
    assert_eq!(rig.get(id).await, before);
    assert_eq!(rig.items(id).await, items);
    assert_eq!(rig.kernel.sessions.harness_identities(id).identities, []);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_handoff_return_does_not_take_another_sessions_live_wire_id() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = rig.create().await.id;
    rig.turn(id, "seed the source").await.unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    rig.turn(id, "start the conversation to archive")
        .await
        .unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "archive the ACP conversation").await.unwrap();
    rig.kernel.sessions.park(id).await.unwrap();
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let peer = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let peer_processes = rig.kernel.sessions.harness_identities(peer.id).identities;
    assert_eq!(peer_processes.len(), 1);
    let store = &rig.kernel.deps.store;
    let peer_id = peer.id;
    let binding = store
        .read(move |conn| fleet_store::acp_lifecycle::binding(conn, peer_id))
        .await
        .unwrap()
        .unwrap();
    let mut parked = rig.get(id).await;
    let earlier = parked
        .handoff
        .as_mut()
        .unwrap()
        .earlier
        .iter_mut()
        .find(|entry| entry.harness == peer.harness)
        .unwrap();
    let left_at = earlier.left_at;
    earlier.native = peer.native.clone();
    let mut stored_peer = peer.clone();
    stored_peer.native = NativeRef::default();
    store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::UpsertSession(parked),
            fleet_store::WriteCmd::UpsertSession(stored_peer),
        ]))
        .await
        .unwrap();
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.busy_timeout(WAIT).unwrap();
    db.execute(
        "UPDATE acp_archived_bindings SET native_id = ?3, generation = ?6 WHERE agent = ?1 AND store = ?2 AND session_id = ?4 AND left_at = ?5",
        rusqlite::params![binding.key.namespace.agent, binding.key.namespace.store.tag(), binding.key.native_id, id.as_bytes(), left_at.to_string(), binding.generation],
    ).unwrap();
    drop(db);
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    let before = rig.get(id).await;
    let items = rig.items(id).await;
    let error = rig
        .turn(id, "must not take another wire owner")
        .await
        .unwrap_err();
    assert!(
        error.harness_open,
        "the archived open must reach the wire guard: {error:?}"
    );
    assert!(
        error
            .message
            .starts_with("the harness handoff did not apply: ")
    );
    assert_eq!(rig.get(id).await, before);
    assert_eq!(rig.items(id).await, items);
    assert_eq!(
        rig.kernel.sessions.harness_identities(peer_id).identities,
        peer_processes
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_steer_records_late_acceptance() {
    check_acp_steer_history(true, None, None).await;
}

#[tokio::test]
async fn acp_steer_preserves_closed_history() {
    check_acp_steer_history(false, None, None).await;
}

#[tokio::test]
async fn acp_steer_refusal_keeps_history() {
    for flag in ["refuse-guidance", "block-prompt"] {
        check_acp_steer_history(false, Some(flag), None).await;
    }
}

#[tokio::test]
async fn acp_steer_input_precedes_next_send() {
    check_acp_steer_history(false, None, Some(SteerFollow::Send)).await;
}

#[tokio::test]
async fn acp_steer_input_precedes_compaction() {
    check_acp_steer_history(false, None, Some(SteerFollow::Compact)).await;
}

#[tokio::test]
async fn acp_steer_fails_history_when_input_settlement_times_out() {
    check_acp_steer_history(false, None, Some(SteerFollow::MissingSettlement)).await;
}

#[derive(Clone, Copy)]
enum SteerFollow {
    Send,
    Compact,
    MissingSettlement,
}

async fn check_acp_steer_history(late: bool, refusal: Option<&str>, follow: Option<SteerFollow>) {
    use fleet_core::source::{MessageSource, SentSource};
    use fleet_harness::spi::HANDLE_CALL_BUDGET;
    use tokio::{
        sync::oneshot::channel,
        time::{timeout, timeout_at},
    };

    let rig = acp_lifecycle_rig(AcpFixtureResume::Steer).await;
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let id = sessions.create(&ctx, request).await.unwrap().id;
    if let Some(flag) = refusal {
        std::fs::write(rig.cwd.path().join(flag), []).unwrap();
    }
    let local = refusal == Some("block-prompt");
    let text = if local { "start" } else { "hold for guidance" };
    let input = TurnInput::text(text);
    let turn = sessions.send_turn(&ctx, id, input).await.unwrap();
    let compact = matches!(follow, Some(SteerFollow::Compact));
    let missing_settlement = matches!(follow, Some(SteerFollow::MissingSettlement));
    if compact {
        let request = fleet_daemon::sessions::CompactRequest {
            instructions: None,
            confirm: false,
            provenance: fleet_core::event::Provenance::Human,
            guard: None,
        };
        assert!(sessions.compact(id, request).await.unwrap().1);
    }
    let source = SentSource::of(MessageSource::Gui);
    let input = TurnInput::text("guidance").with_source(source.clone());
    let release = || std::fs::write(rig.cwd.path().join("release-prompt"), []).unwrap();
    let sent = || std::fs::read_to_string(rig.cwd.path().join("prompt-requests"));
    let ended = |row: &Session| row.last_turn.as_ref().is_some_and(|end| end.turn == turn);
    if late {
        let error = sessions.steer(id, input).await.unwrap_err();
        assert_eq!(error.code, fleet_protocol::ErrorCode::Timeout);
        release();
    } else if local {
        let result = sessions.steer(id, TurnInput::default()).await;
        assert!(result.unwrap_err().not_sent);
        release();
        rig.wait(id, "original reply", ended).await;
    } else {
        let proof_deadline = tokio::time::Instant::now() + HANDLE_CALL_BUDGET;
        let (result, ()) = tokio::join!(sessions.steer(id, input), async {
            rig.wait(id, "original reply", ended).await;
            if follow.is_none() {
                release();
                return;
            }
            let limit = Duration::from_secs(1);
            let (entered, ack) = channel();
            let (publish, hold) = channel();
            *rig.log.steer_input_gate.lock() = Some((entered, hold));
            let (mut promoted, go) = sessions.turn_checks_pause().arm(id);
            release();
            timeout(limit, ack).await.unwrap().unwrap();
            let check = async {
                if missing_settlement {
                    assert!(
                        timeout_at(proof_deadline, &mut promoted).await.is_err(),
                        "next turn promoted before the steer call budget ended"
                    );
                    assert!(
                        !sent().is_ok_and(|log| log.contains("next prompt")),
                        "next prompt reached the peer before the steer call budget ended"
                    );
                    timeout(limit * 2, promoted).await.unwrap().unwrap();
                    publish.send(()).unwrap();
                } else {
                    let early = timeout(Duration::from_millis(200), &mut promoted).await;
                    assert!(early.is_err(), "next turn promoted before input settlement");
                    publish.send(()).unwrap();
                    timeout(limit, promoted).await.unwrap().unwrap();
                }
                go.send(()).unwrap();
            };
            let next = async {
                if !compact {
                    rig.turn(id, "next prompt").await.unwrap();
                }
            };
            tokio::join!(next, check);
        });
        if refusal.is_some() {
            assert!(result.unwrap_err().not_sent);
        } else {
            result.unwrap();
        }
    }
    let store = &rig.kernel.deps.store;
    if missing_settlement {
        let failed = store
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_history_pending
                    WHERE session_id = ?1 AND turn_id = ?2 AND write_failed = ?3)",
                    rusqlite::params![
                        id.as_bytes(),
                        turn.as_bytes(),
                        fleet_store::HistoryWriteFailure::Transcript as i64
                    ],
                    |row| row.get::<_, bool>(0),
                )?)
            })
            .await
            .unwrap();
        assert!(failed, "old checkpoint did not keep its transcript failure");
        assert!(sent().is_ok_and(|log| log.contains("next prompt")));
        rig.kernel.shutdown().await;
        return;
    }
    let mut ready = false;
    for _ in 0..100 {
        ready = if late {
            rig.items(id).await.iter().any(|item| item.source.as_ref() == Some(&source)
                && matches!(&item.body, ItemBody::Message { role: Role::User, content } if content == &TurnInput::text("guidance").content))
        } else {
            !store
                .read(move |conn| fleet_store::forks::turn_checkpoint(conn, id, turn))
                .await
                .unwrap()
        };
        ready &= !compact || sent().is_ok_and(|log| log.contains("/compact"));
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ready, "expected stored guidance or closed history");
    if refusal.is_some() {
        rig.turn(id, "next prompt").await.unwrap();
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_fork_cannot_attach_a_parked_owners_native_id() {
    use fleet_store::acp_lifecycle;

    let rig = acp_lifecycle_rig(AcpFixtureResume::ResumeWithFork).await;
    let mut owner = rig.create().await;
    rig.kernel.sessions.park(owner.id).await.unwrap();
    owner = rig.get(owner.id).await;
    owner.harness = acp_fixture_harness();
    owner.native.id = Some("synthetic-parked".into());
    let store = &rig.kernel.deps.store;
    store
        .write(fleet_store::WriteCmd::UpsertSession(owner.clone()))
        .await
        .unwrap();

    let ctx = RequestCtx::internal();
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let source = rig.kernel.sessions.create(&ctx, request).await.unwrap();
    let (settled, release) = rig.kernel.sessions.turn_idle_pause().arm(source.id);
    rig.turn(source.id, "synthetic fork boundary")
        .await
        .unwrap();
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    release.send(()).unwrap();

    let error = rig.kernel.sessions.fork(&ctx, source.id).await.unwrap_err();
    assert!(rig.cwd.path().join("fork-was-sent").is_file(), "{error:?}");
    assert!(
        error
            .message
            .contains(fleet_core::acp_lifecycle::BINDING_CONFLICT),
        "{error:?}"
    );
    assert!(!rig.cwd.path().join("close-requests").exists());
    assert_eq!(rig.get(owner.id).await, owner);

    let reservations = store.read(fleet_store::forks::reservations).await.unwrap();
    assert_eq!(reservations.len(), 1);
    let reservation = &reservations[0];
    assert_eq!(reservation.source.id, source.id);
    assert_eq!(
        reservation
            .native
            .as_ref()
            .and_then(|native| native.id.as_deref()),
        Some("synthetic-parked")
    );
    assert!(!reservation.acp_cleanup_owned);
    assert!(rig.kernel.sessions.get(reservation.child).await.is_err());
    let operation = store
        .read(move |conn| {
            let binding = acp_lifecycle::binding(conn, source.id)?.unwrap();
            acp_lifecycle::operation(conn, &binding.key)
        })
        .await
        .unwrap();
    assert!(
        operation.is_none(),
        "a settled refusal is not an active source intent"
    );
    rig.turn(source.id, "synthetic source remains live")
        .await
        .unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_fork_checks_the_caller_before_the_agent_gets_the_request() {
    for case in ["caller", "other session", "person", "source", "unchanged"] {
        Box::pin(acp_fork_while_the_agent_starts(case)).await;
    }
}

/// `case` names whose authority is lowered after Fleet admits the fork and
/// before the new agent process answers `initialize`. A person forks in the
/// cases "person" (another session is lowered) and "source".
async fn acp_fork_while_the_agent_starts(case: &str) {
    let rig = acp_lifecycle_rig(ResumeWithFork).await;
    let sessions = &rig.kernel.sessions;
    let mut ctx = RequestCtx::internal();
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    request.permission_mode = Some(PermissionMode::Ask);
    let id = sessions.create(&ctx, request).await.unwrap().id;
    let (settled, release) = sessions.turn_idle_pause().arm(id);
    rig.turn(id, "synthetic fork boundary").await.unwrap();
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    release.send(()).unwrap();

    let pid = std::process::id();
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    let identity = fleet_daemon::ctx::ProcessIdentity { pid, start_time };
    let credentials = &rig.kernel.deps.credentials;
    let _binding = credentials.bind_process(pid, start_time, id, PermissionMode::Ask);
    if !matches!(case, "person" | "source") {
        ctx.caller = Caller::Session(SessionCaller {
            session: Some(id),
            harness: Some(identity),
            evidence: Evidence::Tree,
        });
    }
    let file = |name: &str| rig.cwd.path().join(name);
    let forks_sent =
        || std::fs::read_to_string(file("fork-was-sent")).map_or(0, |log| log.lines().count());
    let fork = || {
        let body = fleet_protocol::RequestBody::ForkSession { id };
        rig.kernel.handle(&ctx, body)
    };
    std::fs::write(file("block-initialize"), b"").unwrap();
    let (result, ()) = tokio::join!(fork(), async {
        tokio::time::timeout(WAIT, async {
            while !file("initialize-held").is_file() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the fork starts its own agent process");
        match case {
            "caller" => credentials.lower_floor(identity, PermissionMode::Plan),
            "unchanged" => {}
            "source" => {
                let mode = Some(PermissionMode::Plan);
                let edit = sessions.update_settings(id, Change::Keep, Change::Keep, mode, None);
                edit.await.unwrap();
            }
            _ => sessions.lower_an_authority_floor(),
        }
        std::fs::write(file("release-initialize"), b"").unwrap();
    });
    if matches!(case, "person" | "unchanged") {
        assert!(result.is_ok(), "{case}: {result:?}");
        assert_eq!(forks_sent(), 1, "{case}");
    } else if case == "source" {
        let error = result.unwrap_err();
        assert!(error.message.contains("lower permission mode"), "{error}");
        let rows = sessions.list(SessionFilter::default(), PageRequest::default());
        let rows = rows.await.unwrap().items;
        assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), [id]);
    } else {
        let error = result.unwrap_err();
        assert_eq!(error.code, fleet_protocol::ErrorCode::Unauthorized);
        assert_eq!(forks_sent(), 0, "{case}: the agent got a refused fork");
        let store = &rig.kernel.deps.store;
        let left = store.read(fleet_store::forks::reservations).await.unwrap();
        assert_eq!(left.len(), 0, "{case}: {left:?}");
        // Only the caller that still has its authority can fork again.
        let again = fork().await;
        assert_eq!(again.is_ok(), case == "other session", "{again:?}");
        assert_eq!(forks_sent(), usize::from(again.is_ok()), "{case}");
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_failed_fork_transcript_restore_settles_the_exact_source_intent() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::ResumeWithFork).await;
    std::fs::write(rig.cwd.path().join("distinct-fork-child"), b"").unwrap();
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let source = sessions.create(&ctx, request).await.unwrap();
    let id = source.id;
    let (settled, release) = sessions.turn_idle_pause().arm(id);
    rig.turn(id, "synthetic fork boundary").await.unwrap();
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    release.send(()).unwrap();

    let (copied, restore) = sessions.fork_restore_pause().arm(id);
    let store = &rig.kernel.deps.store;
    let (result, ()) = tokio::join!(sessions.fork(&ctx, id), async {
        tokio::time::timeout(WAIT, copied).await.unwrap().unwrap();
        let reservations = store.read(fleet_store::forks::reservations).await.unwrap();
        assert_eq!(reservations.len(), 1);
        assert!(store.fork_committed(reservations[0].child).await.unwrap());
        drop(restore);
    });
    assert!(result.unwrap_err().message.contains("copied transcript"));
    let close = std::fs::read_to_string(rig.cwd.path().join("close-requests")).unwrap();
    assert_eq!(close.lines().count(), 1);
    assert!(close.contains("synthetic-discarded"));
    let operation = store
        .read(move |conn| {
            let binding = fleet_store::acp_lifecycle::binding(conn, id)?.unwrap();
            fleet_store::acp_lifecycle::operation(conn, &binding.key)
        })
        .await
        .unwrap();
    assert!(
        operation.is_none(),
        "confirmed discard must settle the source: {operation:?}"
    );
    sessions.park(id).await.unwrap();
    rig.turn(id, "synthetic resume").await.unwrap();
    assert_eq!(rig.get(id).await.native.id, source.native.id);
    assert!(rig.cwd.path().join("resume-was-sent").is_file());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_new_mode_refusal_settles_the_published_row() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    std::fs::write(rig.cwd.path().join("select"), "private-mode").unwrap();
    let bus = rig.kernel.bus();
    let mut events = bus.subscribe(SubscriptionFilter::default(), None).unwrap();
    let mut ctx = RequestCtx::internal();
    ctx.meta = fleet_protocol::request::RequestMeta::idempotent("synthetic-acp-mode-refusal");
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    request.permission_mode = Some(PermissionMode::Plan);
    request.endpoint = Some(acp_test_endpoint(&rig).await);
    let error = rig.kernel.sessions.create(&ctx, request).await.unwrap_err();
    let (saved, binding, intent) = rig
        .kernel
        .deps
        .store
        .read(|conn| {
            let operation = fleet_store::operations::by_idempotency_key(
                conn,
                "session.create:synthetic-acp-mode-refusal",
            )?
            .unwrap();
            let id: SessionId = serde_json::from_value(operation.data["session"].clone()).unwrap();
            let binding = fleet_store::acp_lifecycle::binding(conn, id)?.unwrap();
            let intent = fleet_store::acp_lifecycle::operation(conn, &binding.key)?;
            Ok((
                fleet_store::sessions::get(conn, id)?.unwrap(),
                binding,
                intent,
            ))
        })
        .await
        .unwrap();
    let SessionState::Failed { reason } = &saved.state else {
        panic!("expected a stored failed state: {:?}", saved.state);
    };
    let event_reason = tokio::time::timeout(WAIT, async {
        while let Some(delivery) = events.next().await {
            if let Delivery::Event(envelope) = delivery
                && let EventBody::SessionUpserted(row) = envelope.body.as_ref()
                && row.id == saved.id
                && let SessionState::Failed { reason } = &row.state
            {
                return reason.clone();
            }
        }
        panic!("event subscription ended");
    })
    .await
    .unwrap();
    for shown in [&error.message, reason, &event_reason] {
        assert!(!shown.contains("synthetic-open-marker"), "{shown}");
        assert!(shown.contains("permission mode Plan"), "{shown}");
    }
    assert_eq!(
        saved.native.id.as_deref(),
        Some(binding.key.native_id.as_str())
    );
    assert!(intent.is_none(), "{intent:?}");
    rig.kernel.shutdown().await;
}

async fn acp_test_endpoint(rig: &Rig) -> fleet_core::EndpointId {
    let id = fleet_core::EndpointId::new();
    let profile = serde_json::from_value(serde_json::json!({
        "id": id, "api": "anthropic", "name": "test",
        "base_url": "http://127.0.0.1:9", "via": "direct"
    }))
    .unwrap();
    rig.kernel.deps.endpoints.put(profile).await.unwrap();
    id
}

#[tokio::test]
async fn acp_deferred_plan_uses_fixed_text_for_a_malformed_routed_restore() {
    use fleet_core::plan::{IMPLEMENT, PendingPlan, PlanImplement};

    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    request.endpoint = Some(acp_test_endpoint(&rig).await);
    let sessions = &rig.kernel.sessions;
    let row = sessions.create(&RequestCtx::internal(), request).await;
    let id = row.unwrap().id;
    sessions.park(id).await.unwrap();
    let mut row = rig.get(id).await;
    let request = fleet_core::RequestId::new();
    row.pending_plan = Some(PendingPlan {
        request,
        turn: TurnId::new(),
        item: fleet_core::ItemId::new(),
        implementing: Some(PlanImplement {
            target: row.permission_mode,
            before: None,
            from_plan: false,
            attempt: 1,
        }),
        claim: None,
    });
    let store = &rig.kernel.deps.store;
    let write = fleet_store::WriteCmd::UpsertSession(row);
    store.write(write).await.unwrap();
    std::fs::write(rig.cwd.path().join("malformed-open"), []).unwrap();
    let decision = fleet_core::event::Decision::Selected {
        option: IMPLEMENT.into(),
        effect: fleet_core::event::DecisionEffect::AllowOnce,
        message: None,
    };
    let error = sessions.respond(id, request, decision).await.unwrap_err();
    assert!(!error.message.contains("synthetic-open-marker"), "{error}");
    assert!(error.message.contains("-32602"), "{error}");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_restore_fence_records_a_failure_class_without_provider_detail() {
    tempfile::keep_log_lines();
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let mut ctx = RequestCtx::internal();
    let id = parked_acp_fixture(&rig).await;
    std::fs::write(rig.cwd.path().join("refuse-restore"), []).unwrap();
    let trace = tempfile::NamedTempFile::new().unwrap();
    let _capture = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(trace.reopen().unwrap())
            .finish(),
    );
    let scope = fleet_protocol::StopScope::Session;
    let result = rig.kernel.sessions.resume(&ctx, id, scope).await;
    assert_eq!(
        result.unwrap_err().message,
        "The agent refused to open this session or sent a reply that Fleet could not read. Check the agent, then resume again."
    );
    let log = std::fs::read_to_string(trace.path()).unwrap();
    let refusal = format!("session={id} code=refused");
    assert!(log.contains(&refusal) && !log.contains("synthetic provider detail"));
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    let reason = "ACP restore did not receive a valid success reply";
    let reply = rig
        .kernel
        .handle(
            &ctx,
            fleet_protocol::RequestBody::AcpFences {
                after: None,
                retry: None,
            },
        )
        .await
        .unwrap();
    let fleet_protocol::ResponseBody::AcpFences(page) = reply else {
        panic!("expected ACP fences");
    };
    assert!(
        page.entries
            .iter()
            .any(|fence| fence.session == id && fence.reason == reason)
    );
    let reopen = rig
        .kernel
        .sessions
        .resume(&ctx, id, scope)
        .await
        .unwrap_err();
    assert!(reopen.message.contains(reason));
    assert!(!reopen.message.contains("synthetic provider detail"));
    rig.kernel.shutdown().await;
}

async fn parked_acp_fixture(rig: &Rig) -> SessionId {
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let sessions = &rig.kernel.sessions;
    let created = sessions.create(&RequestCtx::internal(), request).await;
    let id = created.unwrap().id;
    sessions.park(id).await.unwrap();
    id
}

#[tokio::test]
async fn acp_resume_projects_sign_in_and_preserves_missing_program_guidance() {
    let mut rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = parked_acp_fixture(&rig).await;
    std::fs::write(rig.cwd.path().join("auth-restore"), []).unwrap();
    let ctx = RequestCtx::internal();
    let scope = fleet_protocol::StopScope::Session;
    let result = rig.kernel.sessions.resume(&ctx, id, scope).await;
    let error = result.unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unauthorized);
    rig.kernel.shutdown().await;
    let (held, release) = rig.kernel.sessions.acp_recovery_pause().arm(id);
    std::fs::write(rig.cwd.path().join("missing-program-fixture"), []).unwrap();
    rig.kernel = open_acp_lifecycle_kernel(
        rig.home.path(),
        rig.cwd.path(),
        &rig.log,
        &rig.claude_fails,
        AcpFixtureResume::Resume,
    )
    .await;
    // The recovery has not cleared the first refusal when the resume runs.
    tokio::time::timeout(WAIT, held).await.unwrap().unwrap();
    let result = rig.kernel.sessions.resume(&ctx, id, scope).await;
    drop(release);
    let message = result.unwrap_err().message;
    assert!(
        message.contains("failed to launch") && message.contains("synthetic-missing-agent"),
        "{message}"
    );
    assert_eq!(
        error.message,
        "The agent needs you to sign in. Sign in with the agent's own program, then resume again."
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_session_reopens_after_sign_in_without_a_restart() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    std::fs::write(rig.cwd.path().join("lists-no-session"), []).unwrap();
    let id = parked_acp_fixture(&rig).await;
    let signed_out = rig.cwd.path().join("auth-restore");
    let ctx = RequestCtx::internal();
    let scope = fleet_protocol::StopScope::Session;
    let sessions = &rig.kernel.sessions;
    for by_message in [false, true] {
        std::fs::write(&signed_out, []).unwrap();
        let error = sessions.resume(&ctx, id, scope).await.unwrap_err();
        assert_eq!(error.code, fleet_protocol::ErrorCode::Unauthorized);
        std::fs::remove_file(&signed_out).unwrap();
        if by_message {
            rig.turn(id, "synthetic signed in").await.unwrap();
        } else {
            sessions.resume(&ctx, id, scope).await.unwrap();
            sessions.park(id).await.unwrap();
        }
    }
    sessions.park(id).await.unwrap();
    let resumed = sessions.resume(&ctx, id, scope).await.unwrap_err();
    let sent = sessions.send_turn(&ctx, id, TurnInput::text("hi")).await;
    for error in [resumed, sent.unwrap_err()].map(fleet_protocol::ProtoError::from) {
        let gone = "The agent does not list this conversation, so Fleet did not open it. Start a new session to go on.";
        assert_eq!(error, ServiceError::internal(gone).into());
    }
    rig.kernel.shutdown().await;
}

/// Writes the attempt that a daemon leaves when it crashes after its begin.
async fn begin_acp_attempt(
    store: &fleet_store::Store,
    id: SessionId,
    kind: fleet_store::acp_lifecycle::OperationKind,
) -> fleet_core::OperationId {
    use fleet_store::acp_lifecycle::{OperationChange, OperationKind, binding};

    let binding = store.read(move |conn| binding(conn, id)).await;
    let binding = binding.unwrap().unwrap();
    let attempt = fleet_core::OperationId::new();
    let change = OperationChange::Begin {
        session: id,
        generation: Some(binding.generation),
        attempt,
        kind,
        reply_deadline: (kind == OperationKind::Close).then_some(fleet_core::Timestamp(i64::MAX)),
    };
    let key = binding.key;
    let write = fleet_store::WriteCmd::ChangeAcpOperation { key, change };
    store.write(write).await.unwrap();
    attempt
}

/// Ends the daemon, then leaves `kind` open as a crash does.
async fn crash_in_acp_attempt(
    rig: &Rig,
    id: SessionId,
    kind: fleet_store::acp_lifecycle::OperationKind,
) -> fleet_core::OperationId {
    rig.kernel.shutdown().await;
    let db = Paths::new(rig.home.path()).db;
    let store = fleet_store::Store::open(db, fleet_store::StoreConfig::default()).unwrap();
    let attempt = begin_acp_attempt(&store, id, kind).await;
    store.close().await.unwrap();
    attempt
}

/// A sweep that cannot prove the processes of the earlier run gone.
fn unproven_sweep() -> fleet_proc::SweepReport {
    fleet_proc::SweepReport {
        registry_problem: Some("fixture: a process may still run".into()),
        ..fleet_proc::SweepReport::default()
    }
}

/// Fleet crashed while it reopened a session, or while it waited for the
/// answer to a Stop. The end of every process of that run is the proof. It is
/// known at the start (before the sweep of attempts), or later (after it).
#[tokio::test]
async fn a_crash_in_an_acp_reopen_or_stop_does_not_shut_the_conversation() {
    use fleet_store::acp_lifecycle::OperationKind::{Close, Restore};

    for (kind, gone_at_start) in [
        (Restore, true),
        (Restore, false),
        (Close, true),
        (Close, false),
    ] {
        let case = format!("{kind:?}, all gone at the start: {gone_at_start}");
        let mut rig = acp_lifecycle_rig(Resume).await;
        let id = parked_acp_fixture(&rig).await;
        crash_in_acp_attempt(&rig, id, kind).await;
        if gone_at_start {
            reopen_acp_after_sweep(&mut rig, &fleet_proc::SweepReport::default()).await;
        } else {
            reopen_acp_after_sweep(&mut rig, &unproven_sweep()).await;
            rig.kernel.sessions.sweep_abandoned_acp_for_test().await;
            let early = rig.turn(id, "too early").await;
            assert!(early.is_err(), "{case}: opened without proof");
            let gone = fleet_proc::SweepReport::default();
            rig.kernel.reconcile_leftover_owners(&gone).await.unwrap();
        }
        if kind == Close {
            let error = rig.turn(id, "before the Stop").await.unwrap_err();
            assert!(
                error.message.contains("Stop this session"),
                "{case}: {error}"
            );
            let stopped = rig.kernel.sessions.stop(id).await;
            assert!(stopped.is_ok(), "{case}: {stopped:?}");
        }
        let sent = rig.turn(id, "hello again").await;
        assert!(sent.is_ok(), "{case}: {sent:?}");
        let closes = std::fs::read_to_string(rig.cwd.path().join("close-requests"));
        assert_eq!(
            closes.unwrap_or_default().lines().count(),
            usize::from(kind == Close),
            "{case}: only the Stop asks the agent to close"
        );
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn the_end_of_an_earlier_run_settles_only_what_that_run_left() {
    use fleet_store::acp_lifecycle::{OperationKind, OperationState, operation_by_attempt};

    let mut rig = acp_lifecycle_rig(Resume).await;
    let forked = parked_acp_fixture(&rig).await;
    let current = parked_acp_fixture(&rig).await;
    let fork = crash_in_acp_attempt(&rig, forked, OperationKind::Fork).await;
    reopen_acp_after_sweep(&mut rig, &unproven_sweep()).await;
    let store = &rig.kernel.deps.store;
    let restore = begin_acp_attempt(store, current, OperationKind::Restore).await;
    let gone = fleet_proc::SweepReport::default();
    rig.kernel.reconcile_leftover_owners(&gone).await.unwrap();
    for (what, attempt) in [("a fork", fork), ("an attempt of this run", restore)] {
        let kept = store.read(move |conn| operation_by_attempt(conn, attempt));
        let kept = kept.await.unwrap();
        assert!(
            kept.is_some_and(|(_, record)| !matches!(
                record.operation.state,
                OperationState::Failed { settled: true, .. }
            )),
            "{what} was settled without its own proof"
        );
    }
    rig.kernel.shutdown().await;
}

/// A detach asks nothing of the agent: also a failed one with no proof does
/// not shut the conversation.
#[tokio::test]
async fn a_failed_acp_detach_does_not_shut_the_conversation() {
    use fleet_store::acp_lifecycle::{OperationKind, OperationState, operation_by_attempt};

    let rig = acp_lifecycle_rig(Resume).await;
    let id = parked_acp_fixture(&rig).await;
    let store = &rig.kernel.deps.store;
    let attempt = begin_acp_attempt(store, id, OperationKind::Detach).await;
    rig.kernel.sessions.sweep_abandoned_acp_for_test().await;
    let left = store.read(move |conn| operation_by_attempt(conn, attempt));
    let (_, left) = left.await.unwrap().unwrap();
    assert!(matches!(
        left.operation.state,
        OperationState::Failed { settled: false, .. }
    ));
    rig.turn(id, "hello again").await.unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_resume_shows_only_the_reasons_that_fleet_wrote() {
    let rig = rig().await;
    let id = parked_acp_fixture(&rig).await;
    let ctx = RequestCtx::internal();
    let scope = fleet_protocol::StopScope::Session;
    let unknown =
        "Fleet could not open this session; the cause is unknown. Resume again or start a new one.";
    let own = "plugins_failed: synthetic";
    let mut row = rig.get(id).await;
    let stop = serde_json::json!({"at": 1, "cause": "crash"});
    row.interrupted = serde_json::from_value(stop).unwrap();
    let write = fleet_store::WriteCmd::UpsertSession(row);
    rig.kernel.deps.store.write(write).await.unwrap();
    for (text, shown) in [(own, own), ("synthetic", unknown)] {
        *rig.log.open_error.lock() = Some(HarnessError::Protocol(text.into()));
        let result = rig.kernel.sessions.resume(&ctx, id, scope).await;
        assert!(result.unwrap_err().message.ends_with(shown), "{text}");
        let stored = rig.get(id).await.interrupted.unwrap().resume_error;
        assert!(stored.unwrap().ends_with(shown), "{text}");
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_restore_mode_refusal_settles_the_confirmed_restore() {
    use fleet_store::acp_lifecycle;
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let ctx = RequestCtx::internal();
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let id = rig.kernel.sessions.create(&ctx, request).await.unwrap().id;
    rig.kernel.sessions.park(id).await.unwrap();
    let mut row = rig.get(id).await;
    row.set_permission_mode(PermissionMode::Plan);
    let store = &rig.kernel.deps.store;
    store
        .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let scope = fleet_protocol::StopScope::Session;
    let error = rig
        .kernel
        .sessions
        .resume(&ctx, id, scope)
        .await
        .unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unsupported);
    assert!(rig.cwd.path().join("resume-was-sent").exists());
    let mut saved = rig.get(id).await;
    assert_eq!(saved.state, SessionState::Parked);
    assert_eq!(saved.native, row.native);
    let operation = store
        .read(move |conn| {
            let binding = acp_lifecycle::binding(conn, id)?.unwrap();
            acp_lifecycle::operation(conn, &binding.key)
        })
        .await
        .unwrap();
    assert!(operation.is_none(), "{operation:?}");
    saved.set_permission_mode(PermissionMode::Ask);
    store
        .write(fleet_store::WriteCmd::UpsertSession(saved))
        .await
        .unwrap();
    rig.kernel.sessions.resume(&ctx, id, scope).await.unwrap();
    assert_eq!(rig.get(id).await.native.id, row.native.id);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_fresh_reopen_does_not_write_over_a_newer_row_generation() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let mut row = rig.create().await;
    rig.kernel.sessions.park(row.id).await.unwrap();
    row = rig.get(row.id).await;
    let id = row.id;
    row.harness = acp_fixture_harness();
    row.native = NativeRef::default();
    let store = &rig.kernel.deps.store;
    store
        .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let (reached, release) = rig.kernel.sessions.cold_reopen_preparing_pause().arm(id);
    let kernel = rig.kernel.clone();
    let opening = tokio::spawn(async move {
        kernel
            .sessions
            .resume(
                &RequestCtx::internal(),
                id,
                fleet_protocol::StopScope::Session,
            )
            .await
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    row.title = "successor".into();
    store
        .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(opening.await.unwrap().is_err());
    assert_eq!(rig.get(id).await, row);
    assert!(
        store
            .read(move |conn| fleet_store::acp_lifecycle::new_reservation(conn, id))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(rig.kernel.sessions.harness_identities(id).identities, []);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_saved_id_without_resume_keeps_the_zero_turn_row() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Unsupported).await;
    let id = rig.create().await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    let mut before = rig.get(id).await;
    before.harness = acp_fixture_harness();
    before.native.id = Some("synthetic-saved".into());
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(before.clone()))
        .await
        .unwrap();
    let rejected = rig
        .kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap_err();
    assert_eq!(rejected.code, fleet_protocol::ErrorCode::Unsupported);
    assert_eq!(rig.get(id).await, before);
    assert_eq!(rig.kernel.sessions.harness_identities(id).identities, []);
    assert!(
        !rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::any(conn, id))
            .await
            .unwrap()
    );
    rig.kernel.shutdown().await;
}

/// Restarts the daemon on `row`, whose agent no longer runs. The new driver has
/// started no agent, and `requests` holds only what comes from now on.
async fn restart_acp(rig: &mut Rig, row: Session, resume: AcpFixtureResume) {
    let write = fleet_store::WriteCmd::UpsertSession(row);
    rig.kernel.deps.store.write(write).await.unwrap();
    rig.kernel.shutdown().await;
    std::fs::write(rig.cwd.path().join("requests"), []).unwrap();
    let (home, cwd) = (rig.home.path(), rig.cwd.path());
    rig.kernel = open_acp_lifecycle_kernel(home, cwd, &rig.log, &rig.claude_fails, resume).await;
}

#[tokio::test]
async fn a_restart_resumes_a_saved_acp_chat_before_any_new_session() {
    for crash in [false, true] {
        let mut rig = acp_lifecycle_rig(Resume).await;
        let id = parked_acp_fixture(&rig).await;
        let mut row = rig.get(id).await;
        let native = row.native.id.clone().unwrap();
        if crash {
            row.state = SessionState::Idle;
        }
        restart_acp(&mut rig, row, Resume).await;
        let row = rig.get(id).await;
        assert_eq!(row.state, SessionState::Parked, "crash: {crash}");
        let cause = crash.then_some(fleet_core::model::InterruptionCause::Crash);
        assert_eq!(row.interrupted.map(|record| record.cause), cause);
        rig.turn(id, "still there?").await.unwrap();
        let requests = std::fs::read_to_string(rig.cwd.path().join("requests")).unwrap();
        let mut sent = requests.lines();
        let resumed = sent.find(|line| line.contains(r#""session/resume""#));
        assert!(resumed.is_some_and(|line| line.contains(&native)));
        assert!(!requests.contains(r#""session/new""#));
        rig.kernel.shutdown().await;
    }
}

/// `owed`: the crash came before the context of a handoff to this agent went
/// out. The chat then waits with its debt; Fleet does not open it fresh.
/// `away`: after a clean restart, a handoff to a target that fails to open.
#[tokio::test]
async fn an_acp_agent_that_cannot_resume_says_so_and_the_chat_stays() {
    let owed = Some(fleet_core::ItemId::new());
    for (owed, away) in [(None, false), (owed, false), (None, true)] {
        let mut rig = acp_lifecycle_rig(AcpFixtureResume::SaysNo).await;
        let mut request = create_req(rig.cwd.path());
        request.harness = acp_fixture_harness();
        let ctx = RequestCtx::internal();
        let id = rig.kernel.sessions.create(&ctx, request).await.unwrap().id;
        rig.turn(id, "the first question").await.unwrap();
        rig.kernel.sessions.stop(id).await.unwrap();
        let mut row = rig.get(id).await;
        let native = row.native.id.clone();
        row.state = if away {
            SessionState::Parked
        } else {
            SessionState::Idle
        };
        row.handoff.get_or_insert_with(Default::default).due = owed;
        restart_acp(&mut rig, row, AcpFixtureResume::SaysNo).await;
        if away {
            rig.queue(id, CLAUDE, None, false).await.unwrap();
            rig.claude_fails.store(true, Ordering::Relaxed);
            assert!(rig.turn(id, "move").await.unwrap_err().not_sent);
            assert_eq!(rig.opens_of(HarnessKind::Claude).len(), 1);
        }
        for why in [
            "the agent supports neither session/load nor session/resume",
            "the ACP adapter cannot resume its saved native conversation",
        ] {
            let error = rig.turn(id, "still there?").await.unwrap_err();
            assert!(error.not_sent);
            assert_eq!(error.message, why);
            let row = rig.get(id).await;
            assert_eq!(row.state, SessionState::Parked);
            assert_eq!(row.native.id, native);
            assert_eq!(row.handoff.and_then(|handoff| handoff.due), owed);
            let requests = std::fs::read_to_string(rig.cwd.path().join("requests")).unwrap();
            assert_eq!(requests.lines().count(), 1, "one start, no session request");
        }
        let items = rig.items(id).await;
        assert!(format!("{items:?}").contains("the first question"));
        let moves = transitions(&items);
        assert_eq!(moves.len(), usize::from(away));
        assert!(moves.iter().all(|(_, to)| !to.rebuilt));
        rig.kernel.shutdown().await;
    }
}

/// The eviction asks before the actor reads the agent's answer from its events.
/// The chat has no saved ID, so the agent opens a new one, as for a new chat.
#[tokio::test]
async fn an_early_eviction_parks_only_an_acp_chat_that_can_resume() {
    for (resume, parks) in [(Resume, true), (AcpFixtureResume::SaysNo, false)] {
        let rig = acp_lifecycle_rig(resume).await;
        let sessions = &rig.kernel.sessions;
        let id = rig.create().await.id;
        sessions.park(id).await.unwrap();
        let mut row = rig.get(id).await;
        row.harness = acp_fixture_harness();
        row.native = NativeRef::default();
        let write = fleet_store::WriteCmd::UpsertSession(row);
        rig.kernel.deps.store.write(write).await.unwrap();
        let (held, release) = sessions.handoff_commit_pause().arm(id);
        let evict = async {
            tokio::time::timeout(WAIT, held).await.unwrap().unwrap();
            let mut park = Box::pin(sessions.park(id));
            assert!(futures::poll!(&mut park).is_pending(), "queued");
            release.send(()).unwrap();
            park.await
        };
        let ctx = RequestCtx::internal();
        let scope = fleet_protocol::StopScope::Session;
        let open = Box::pin(sessions.resume(&ctx, id, scope));
        let (_, parked) = tokio::join!(open, evict);
        assert_eq!(parked.is_ok(), parks, "{parked:?}");
        if !parks {
            rig.turn(id, "still there?").await.unwrap();
        }
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn acp_load_only_requires_existence_proof_and_keeps_the_row() {
    use fleet_store::broker_delivery::{acceptance_receipt, generation, owner_snapshot};

    let mut rig = acp_lifecycle_rig(AcpFixtureResume::LoadOnly).await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let scope = fleet_protocol::StopScope::Session;
    let child = rig.create().await.id;
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let id = sessions.create(&ctx, request).await.unwrap().id;
    sessions.stop(id).await.unwrap();
    let before = rig.get(id).await;
    assert_eq!(before.state, SessionState::Stopped);
    assert!(before.native.id.is_some());
    let store = &rig.kernel.deps.store;
    let binding = store
        .read(move |conn| fleet_store::acp_lifecycle::binding(conn, id))
        .await
        .unwrap()
        .unwrap();
    let (starting, release) = sessions.reopen_prepared_pause().arm(id);
    let reopening = {
        let kernel = Arc::clone(&rig.kernel);
        tokio::spawn(async move {
            kernel
                .sessions
                .resume(&RequestCtx::internal(), id, scope)
                .await
        })
    };
    tokio::time::timeout(WAIT, starting).await.unwrap().unwrap();
    assert_eq!(rig.get(id).await.state, SessionState::Starting);
    let report = queue_acp_report(store, id, child).await;
    release.send(()).unwrap();
    let error = tokio::time::timeout(WAIT, reopening)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unsupported);
    assert!(error.message.contains("native session existence checking"));
    let after = rig.get(id).await;
    assert_eq!(after.state, before.state);
    assert_eq!(after.native, before.native);
    assert!(!rig.cwd.path().join("load-was-sent").exists());
    let after_binding = store
        .read(move |conn| fleet_store::acp_lifecycle::binding(conn, id))
        .await
        .unwrap();
    assert_eq!(after_binding, Some(binding));
    let (owner, report_row) = store
        .read(move |conn| Ok((owner_snapshot(conn, id)?, generation(conn, report)?)))
        .await
        .unwrap();
    assert!(!owner.unwrap().slot_held);
    assert!(report_row.unwrap().accepted_by.is_none());

    rig.kernel.shutdown().await;
    rig.kernel = open_acp_lifecycle_kernel(
        rig.home.path(),
        rig.cwd.path(),
        &rig.log,
        &rig.claude_fails,
        AcpFixtureResume::Resume,
    )
    .await;
    let sessions = &rig.kernel.sessions;
    let store = &rig.kernel.deps.store;
    let (starting, release) = sessions.reopen_prepared_pause().arm(id);
    let retry = {
        let kernel = Arc::clone(&rig.kernel);
        tokio::spawn(async move {
            kernel
                .sessions
                .resume(&RequestCtx::internal(), id, scope)
                .await
        })
    };
    tokio::time::timeout(WAIT, starting).await.unwrap().unwrap();
    assert_eq!(rig.get(id).await.state, SessionState::Starting);
    assert!(!rig.cwd.path().join("resume-was-sent").exists());
    assert!(!rig.cwd.path().join("prompt-was-sent").exists());
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, retry)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(rig.cwd.path().join("resume-was-sent").exists());
    assert_eq!(rig.get(id).await.native.id, before.native.id);
    rig.turn(id, "person retries after restore").await.unwrap();
    let accepted = store
        .read(move |conn| {
            generation(conn, report)?
                .and_then(|row| row.accepted_by)
                .map_or(Ok(None), |operation| acceptance_receipt(conn, operation))
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(accepted.reports, [report]);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn acp_fresh_reopen_with_no_saved_id_commits_or_keeps_the_row() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = rig.create().await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    let mut previous = rig.get(id).await;
    previous.harness = acp_fixture_harness();
    previous.native = NativeRef::default();
    let store = &rig.kernel.deps.store;
    store
        .write(fleet_store::WriteCmd::UpsertSession(previous.clone()))
        .await
        .unwrap();
    rig.kernel.sessions.fail_next_handoff_commits(2);
    let ctx = RequestCtx::internal();
    let scope = fleet_protocol::StopScope::Session;
    assert!(rig.kernel.sessions.resume(&ctx, id, scope).await.is_err());
    let (row, binding, reservation) = store
        .read(move |conn| {
            Ok((
                fleet_store::sessions::get(conn, id)?,
                fleet_store::acp_lifecycle::binding(conn, id)?,
                fleet_store::acp_lifecycle::new_reservation(conn, id)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(row, Some(previous));
    assert!(binding.is_none());
    assert!(reservation.is_none());
    rig.kernel.sessions.resume(&ctx, id, scope).await.unwrap();
    let row = rig.get(id).await;
    assert_eq!(row.state, SessionState::Idle);
    assert!(row.native.id.is_some());
    rig.kernel.sessions.park(id).await.unwrap();
    rig.kernel.sessions.resume(&ctx, id, scope).await.unwrap();
    assert_eq!(rig.get(id).await.native.id, row.native.id);
    rig.kernel.shutdown().await;
}

/// Without its own conversation nothing starts: no empty one under the old name.
#[tokio::test]
async fn a_failed_acp_session_opens_only_its_own_conversation() {
    use fleet_core::acp_lifecycle::NAMESPACE_FIELD;

    let rig = acp_lifecycle_rig(AcpFixtureResume::Resume).await;
    let id = rig.create().await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    let mut row = rig.get(id).await;
    row.harness = acp_fixture_harness();
    let reason = "boom".into();
    row.state = SessionState::Failed { reason };
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Person;
    let foreign = NativeRef {
        id: Some("other-1".into()),
        extra: serde_json::json!({NAMESPACE_FIELD: {"agent": "other", "store": "primary"}}),
    };
    let opened = rig.kernel.sessions.stats().resumes;
    for native in [NativeRef::default(), foreign] {
        row.native = native;
        let write = fleet_store::WriteCmd::UpsertSession(row.clone());
        rig.kernel.deps.store.write(write).await.unwrap();
        let scope = fleet_protocol::StopScope::Session;
        let resume = fleet_protocol::RequestBody::ResumeSession { id, scope };
        let text = rig.kernel.handle(&ctx, resume).await.unwrap_err();
        assert!(text.message.ends_with("start a new session."), "{text:?}");
        assert_eq!(rig.get(id).await, row);
        assert_eq!(rig.kernel.sessions.stats().resumes, opened);
    }
    rig.kernel.shutdown().await;
}

const CLAUDE: HarnessRef = HarnessRef::new(HarnessKind::Claude);
const FAKE: HarnessRef = HarnessRef::new(HarnessKind::Fake);
const CODEX: HarnessRef = HarnessRef::new(HarnessKind::Codex);

async fn rig() -> Rig {
    rig_with(true).await
}

async fn rig_with(fake_resumes: bool) -> Rig {
    rig_both(fake_resumes, true).await
}

async fn rig_both(fake_resumes: bool, claude_resumes: bool) -> Rig {
    let log = Arc::new(Log::default());
    let claude_fails = Arc::new(AtomicBool::new(false));
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let kernel = open_kernel(
        home.path(),
        &log,
        &claude_fails,
        (fake_resumes, claude_resumes),
    )
    .await;
    Rig {
        kernel,
        log,
        claude_fails,
        fake_resumes,
        claude_resumes,
        home,
        cwd,
    }
}

async fn open_kernel(
    home: &Path,
    log: &Arc<Log>,
    claude_fails: &Arc<AtomicBool>,
    (fake_resumes, claude_resumes): (bool, bool),
) -> Arc<Kernel> {
    let probe = |kind, resume: bool, fail_open: &Arc<AtomicBool>| {
        Arc::new(Probe {
            kind,
            inner: FakeDriver::new(FakeConfig {
                resume,
                ..FakeConfig::default()
            }),
            log: Arc::clone(log),
            fail_open: Arc::clone(fail_open),
        })
    };
    let drivers = DriverRegistry::new()
        .with(probe(
            HarnessKind::Fake,
            fake_resumes,
            &Arc::new(AtomicBool::new(false)),
        ))
        .with(probe(HarnessKind::Claude, claude_resumes, claude_fails))
        .with(probe(HarnessKind::Acp, true, &Arc::default()))
        // A second target, for a retarget between two forced handoffs.
        .with(probe(
            HarnessKind::Codex,
            true,
            &Arc::new(AtomicBool::new(false)),
        ));
    fleet_daemon::test_support::open(
        Paths::new(home),
        DaemonConfig::default(),
        drivers,
        Supervisor::new(),
    )
    .await
    .expect("kernel opens")
}

fn create_req(cwd: &Path) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: FAKE,
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        reasoning_effort: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    }
}

impl Rig {
    async fn create(&self) -> Session {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), create_req(self.cwd.path()))
            .await
            .expect("create")
    }

    async fn get(&self, id: SessionId) -> Session {
        self.kernel.sessions.get(id).await.expect("get")
    }

    async fn queue(
        &self,
        id: SessionId,
        harness: HarnessRef,
        model: Option<&str>,
        force: bool,
    ) -> Result<Session, ServiceError> {
        // A force names the tasks the person was shown: here, the ones
        // running now (as a client that listed them sends).
        let covers = if force {
            Some(running_tokens(self, id).await)
        } else {
            None
        };
        self.kernel
            .sessions
            .queue_handoff(
                true,
                id,
                HandoffChange::Queue {
                    harness,
                    force,
                    covers,
                },
                model.map_or(Change::Keep, |m| Change::Set(m.into())),
                Change::Keep,
            )
            .await
    }

    /// Sends `text` and waits until that turn has ended.
    async fn turn(&self, id: SessionId, text: &str) -> Result<TurnId, ServiceError> {
        let turn = self
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await?;
        self.wait(id, "the turn ends", |s| {
            s.last_turn.as_ref().is_some_and(|l| l.turn == turn)
        })
        .await;
        // The live row can show the end before the turn's items are stored.
        let start = Instant::now();
        while !self.items(id).await.iter().any(|i| {
            i.turn == Some(turn)
                && matches!(
                    i.body,
                    ItemBody::Message {
                        role: Role::User,
                        ..
                    }
                )
        }) {
            assert!(start.elapsed() < WAIT, "the turn's items were never stored");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(turn)
    }

    async fn wait(&self, id: SessionId, what: &str, pred: impl Fn(&Session) -> bool) -> Session {
        let start = Instant::now();
        loop {
            let row = self.get(id).await;
            if pred(&row) {
                return row;
            }
            assert!(
                start.elapsed() < WAIT,
                "timed out waiting for {what}: {row:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn items(&self, id: SessionId) -> Vec<Item> {
        self.kernel
            .sessions
            .transcript(
                id,
                PageRequest {
                    limit: 500,
                    ..PageRequest::default()
                },
            )
            .await
            .expect("transcript")
            .items
    }

    fn last_input(&self, kind: HarnessKind) -> TurnInput {
        self.log
            .inputs
            .lock()
            .iter()
            .rev()
            .find(|(k, _)| *k == kind)
            .map(|(_, input)| input.clone())
            .expect("an input")
    }

    /// A daemon crash at an apply step: the kernel stops (parking the
    /// session), `edit` turns the stored row into that step's durable state,
    /// and a new kernel opens on the same home.
    async fn crash_at(&mut self, id: SessionId, edit: impl FnOnce(&mut Session)) {
        self.kernel.shutdown().await;
        {
            let store = fleet_store::Store::open(
                self.home.path().join("fleet.db"),
                fleet_store::StoreConfig::default(),
            )
            .unwrap();
            let mut row = store
                .read(move |c| fleet_store::sessions::get(c, id))
                .await
                .unwrap()
                .expect("the stored row");
            edit(&mut row);
            store
                .write(fleet_store::WriteCmd::UpsertSession(row))
                .await
                .unwrap();
            store.flush().await.unwrap();
        }
        self.log.live.store(0, Ordering::SeqCst);
        self.kernel = open_kernel(
            self.home.path(),
            &self.log,
            &self.claude_fails,
            (self.fake_resumes, self.claude_resumes),
        )
        .await;
    }

    fn opens_of(&self, kind: HarnessKind) -> Vec<Open> {
        self.log
            .opens
            .lock()
            .iter()
            .filter(|o| o.kind == kind)
            .cloned()
            .collect()
    }
}

fn text(block: &ContentBlock) -> &str {
    match block {
        ContentBlock::Text { text } => text,
        _ => "",
    }
}

fn transitions(items: &[Item]) -> Vec<(usize, &fleet_core::handoff::HarnessTransition)> {
    items
        .iter()
        .enumerate()
        .filter_map(|(ix, i)| match &i.body {
            ItemBody::HarnessTransition(t) => Some((ix, &**t)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn fork_uses_the_native_override_after_a_round_trip_handoff() {
    use fleet_core::capabilities::HarnessSelection::DisableNativeSubagents;

    let rig = rig().await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let mut request = create_req(rig.cwd.path());
    request.harness = CODEX;
    request.select = Some(Box::new(DisableNativeSubagents(false)));
    let source = sessions.create(&ctx, request).await.unwrap().id;
    rig.turn(source, "before handoff").await.unwrap();
    let before = rig.get(source).await;
    // The daemon settles the history just after the turn and refuses a fork until then.
    let fork_settled = || {
        Box::pin(crate::wait::wait_for(
            "fork of a settled history",
            || async {
                match sessions.fork(&ctx, source).await {
                    Ok(fork) => Some(fork),
                    Err(error) if error.message.contains("unsettled history") => None,
                    Err(error) => panic!("fork refused: {error}"),
                }
            },
        ))
    };
    let first = fork_settled().await;
    assert_eq!(
        first.select.as_deref(),
        Some(&DisableNativeSubagents(false))
    );

    let (admitted, release) = sessions.fork_admitted_pause().arm(source);
    let fork = sessions.fork(&ctx, source);
    tokio::pin!(fork);
    tokio::select! {
        result = &mut fork => panic!("fork finished before admission: {result:?}"),
        ready = admitted => { ready.unwrap(); }
    }
    rig.queue(source, FAKE, None, false).await.unwrap();
    rig.turn(source, "without native agents").await.unwrap();
    rig.queue(source, CODEX, None, false).await.unwrap();
    rig.turn(source, "back on codex").await.unwrap();
    let after = rig.get(source).await;
    assert_eq!(after.harness, CODEX);
    assert_eq!(after.native.id, before.native.id);
    assert!(after.select.is_none());
    fork_settled().await;
    release.send(()).unwrap();
    let child = fork.await.unwrap();
    assert_eq!(child.select, after.select);

    let mut request = create_req(rig.cwd.path());
    request.harness = CLAUDE;
    request.select = Some(Box::new(DisableNativeSubagents(true)));
    let id = sessions.create(&ctx, request).await.unwrap().id;
    rig.turn(id, "start on Claude").await.unwrap();
    rig.queue(id, acp_fixture_harness(), None, false)
        .await
        .unwrap();
    rig.turn(id, "move to ACP").await.unwrap();
    sessions.park(id).await.unwrap();
    let acp = rig.get(id).await;
    let forked = sessions.fork(&ctx, id).await.unwrap();
    let ctx = fleet_daemon::test_support::local_repair_ctx();
    let mut explicit = create_req(rig.cwd.path());
    explicit.harness = acp_fixture_harness();
    explicit.select.clone_from(&acp.select);
    let create = fleet_protocol::RequestBody::CreateSession(explicit);
    let denied = rig.kernel.handle(&ctx, create).await.unwrap_err();
    assert_eq!(denied.code, fleet_protocol::ErrorCode::Unsupported);
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    let turn = acp.last_turn.as_ref().unwrap().turn;
    let sql = "INSERT INTO session_dispatch_repair_fences VALUES (?1, ?2, zeroblob(16))";
    db.execute(sql, [id.as_bytes(), turn.as_bytes()]).unwrap();
    drop(db);
    let request = fleet_protocol::RequestBody::ForkFreshHistory { id };
    let result = rig.kernel.handle(&ctx, request).await.unwrap();
    let fleet_protocol::ResponseBody::Session(fresh) = result else {
        panic!("expected fresh fork");
    };
    assert_eq!(fresh.harness, acp.harness);
    assert_eq!(fresh.select, acp.select);
    let id = fresh.id;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "return to Claude").await.unwrap();
    let returned = rig.get(id).await;
    rig.kernel.shutdown().await;
    assert_eq!(acp.harness, acp_fixture_harness());
    let opens = rig.log.opens.lock();
    let launch = opens.last().unwrap();
    assert_eq!(launch.kind, HarnessKind::Claude);
    assert_eq!(
        launch.native_subagents,
        fleet_harness::NativeSubagents::Disabled
    );
    assert_eq!(acp.select.as_deref(), Some(&DisableNativeSubagents(true)));
    assert_eq!(forked.select, acp.select);
    assert_eq!(returned.select, acp.select);
}

/// D1, D19: the next turn parks the old harness, opens the new one fresh with
/// the context in front of the turn, commits the row, writes the transition
/// before the turn's items, and shows only the person's blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_next_turn_applies_a_queued_handoff() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    let before = rig.get(s.id).await;
    let queued = rig
        .queue(s.id, CLAUDE, Some("opus-test"), false)
        .await
        .unwrap();
    let pending = queued.handoff.as_ref().unwrap().pending.as_ref().unwrap();
    assert_eq!(
        (pending.harness.kind, pending.model.as_deref()),
        (HarnessKind::Claude, Some("opus-test"))
    );
    assert_eq!(queued.harness, FAKE, "the current harness keeps running");

    let turn = rig.turn(s.id, "hello there").await.unwrap();
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, CLAUDE);
    assert_eq!(row.model.as_deref(), Some("opus-test"));
    assert!(
        row.handoff
            .as_ref()
            .is_none_or(|h| h.pending.is_none() && h.due.is_none())
    );
    let earlier = &row.handoff.as_ref().unwrap().earlier;
    assert_eq!((earlier.len(), &earlier[0].harness), (1, &FAKE));
    assert_eq!(earlier[0].native, before.native);
    let open = rig.opens_of(HarnessKind::Claude).pop().unwrap();
    assert_eq!(
        (open.resume, open.model.as_deref()),
        (None, Some("opus-test"))
    );
    let input = rig.last_input(HarnessKind::Claude);
    assert!(text(&input.content[0]).starts_with("Fleet harness handoff. "));
    assert!(text(&input.content[0]).contains("User: the first question"));
    assert_eq!(text(input.content.last().unwrap()), "hello there");

    let items = rig.items(s.id).await;
    let found = transitions(&items);
    let [(at, t)] = found.as_slice() else {
        panic!("one transition: {found:?}")
    };
    assert_eq!(
        (&t.from, &t.to, &t.outcome),
        (&FAKE, &CLAUDE, &TransitionOutcome::Applied)
    );
    assert!(t.context_bytes > 0 && t.items_sent > 0 && !t.resumed);
    let user = items
        .iter()
        .position(|i| {
            i.turn == Some(turn)
                && matches!(
                    i.body,
                    ItemBody::Message {
                        role: Role::User,
                        ..
                    }
                )
        })
        .expect("the turn's user item");
    assert!(*at < user, "the transition comes before the turn");
    let ItemBody::Message { content, .. } = &items[user].body else {
        unreachable!()
    };
    assert_eq!(
        content,
        &vec![ContentBlock::Text {
            text: "hello there".into()
        }]
    );
}

#[tokio::test]
async fn a_transcript_gap_is_visible_in_the_handoff_prompt() {
    let rig = rig().await;
    let session = rig.create().await;
    rig.turn(session.id, "synthetic prior question")
        .await
        .unwrap();
    let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    db.execute(
        "INSERT INTO kv VALUES (?1, X'01')",
        [fleet_store::kv::transcript_gap_key(session.id)],
    )
    .unwrap();
    rig.queue(session.id, CLAUDE, Some("opus-test"), false)
        .await
        .unwrap();
    rig.turn(session.id, "continue").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert!(text(&input.content[0]).contains(
        "Fleet's transcript for this session is incomplete; some earlier items may be missing."
    ));
    assert!(text(&input.content[0]).contains("synthetic prior question"));
}

/// D2, Q3 A: a target that does not open refuses the turn, keeps the old
/// harness and its conversation, clears the pending record and writes a
/// failed transition with a fixed code; the next turn runs on the old harness.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_that_does_not_open_keeps_the_old_harness() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let before = rig.get(s.id).await;
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.claude_fails.store(true, Ordering::Relaxed);
    let refused = rig.turn(s.id, "go").await.expect_err("refused");
    assert!(refused.not_sent, "nothing was sent: {refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(
        (row.harness, row.native.clone()),
        (FAKE, before.native.clone())
    );
    assert!(
        row.handoff
            .as_ref()
            .is_none_or(|h| h.pending.is_none() && h.earlier.is_empty()),
        "{:?}",
        row.handoff
    );
    assert_eq!(row.state, SessionState::Parked);
    let items = rig.items(s.id).await;
    let found = transitions(&items);
    let [(_, t)] = found.as_slice() else {
        panic!("one transition: {found:?}")
    };
    assert_eq!(
        t.outcome,
        TransitionOutcome::Failed {
            code: HandoffFailure::Open
        }
    );
    assert!(
        !format!("{t:?}").contains("probe refuses"),
        "no raw error text"
    );
    rig.turn(s.id, "on the old harness").await.unwrap();
    assert_eq!(rig.get(s.id).await.harness, FAKE);
    assert_eq!(
        rig.opens_of(HarnessKind::Fake).last().unwrap().resume,
        Some(before.native)
    );
}

/// Q8 B: background work refuses a handoff without force, and the refusal
/// names it; with force the result shows it, the transition lists it and the
/// new harness reads it in the context.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_work_needs_force_and_is_reported() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "!background shell npm run dev")
        .await
        .unwrap();
    rig.wait(s.id, "background work", |r| !r.background.is_empty())
        .await;
    let refused = rig
        .queue(s.id, CLAUDE, None, false)
        .await
        .expect_err("refused");
    assert_eq!(refused.code, fleet_protocol::ErrorCode::Conflict);
    // How much work, never what it is (a description can hold credentials).
    assert!(
        refused
            .message
            .contains("1 background task of this session (1 shell)")
            && refused.message.contains("force")
            && !refused.message.contains("npm run dev"),
        "{}",
        refused.message
    );
    assert!(rig.get(s.id).await.handoff.is_none());

    let queued = rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    assert!(
        queued
            .handoff
            .as_ref()
            .unwrap()
            .pending
            .as_ref()
            .unwrap()
            .force
    );
    assert!(
        queued
            .background
            .iter()
            .any(|t| t.description == "npm run dev")
    );
    rig.turn(s.id, "carry on").await.unwrap();
    assert_eq!(rig.get(s.id).await.harness, CLAUDE);
    let items = rig.items(s.id).await;
    let (_, t) = transitions(&items).pop().unwrap();
    // The stored transition keeps exactly kind, short id and start time per
    // task: every field checked. On the wire and in the store it also has a
    // `description` for older clients, which is the kind's name only.
    let shown = &queued.background[0];
    assert_eq!(
        t.impacted,
        vec![fleet_core::handoff::StoppedTask {
            id: "bg-1".into(),
            kind: fleet_core::background::BackgroundKind::Shell,
            started_at: shown.started_at,
        }]
    );
    let stored = serde_json::to_value(&t.impacted[0]).unwrap();
    let mut keys: Vec<&String> = stored.as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(
        keys,
        ["description", "id", "kind", "started_at"],
        "{stored}"
    );
    assert_eq!(
        stored["description"], "shell",
        "never the task's text: {stored}"
    );
    assert!(
        t.impacted
            .iter()
            .any(|w| w.kind == fleet_core::background::BackgroundKind::Shell && w.id == "bg-1"),
        "{t:?}"
    );
    assert!(!format!("{t:?}").contains("npm run dev"), "{t:?}");
    // The new harness learns the stopped work by kind only (the command
    // line can carry credentials); the person's transition row names it.
    let context = rig.last_input(HarnessKind::Claude).content[0].clone();
    assert!(
        text(&context).contains("1 background tasks (1 shell)"),
        "{}",
        text(&context)
    );
    // The person's own message names the command in the history; the
    // preamble's work list does not.
    let context = text(&context);
    let preamble = context.split("Begin history.").next().unwrap_or_default();
    assert!(!preamble.contains("npm run dev"), "{context}");
}

/// #182: the new harness opens with fleet's authorized mode, never a mode a
/// harness report raised, and the committed row no longer carries the
/// raised one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_never_raises_authority() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.kernel.sessions.park(s.id).await.unwrap();
    let mut raised = rig.get(s.id).await;
    raised.permission_mode = PermissionMode::FullAccess;
    raised.authorized_mode = Some(PermissionMode::Ask);
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(raised))
        .await
        .unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "go").await.unwrap();
    let open = rig.opens_of(HarnessKind::Claude).pop().unwrap();
    assert_eq!(open.mode, PermissionMode::Ask);
    let row = rig.get(s.id).await;
    assert_eq!(
        (row.harness, row.permission_mode, row.authorized_mode),
        (CLAUDE, PermissionMode::Ask, None)
    );
}

/// Q7 B: a handoff back resumes the earlier conversation of that harness and
/// sends only the turns since it left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_resumes_the_earlier_conversation() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "before the first handoff").await.unwrap();
    let on_fake = rig.get(s.id).await.native;
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "on claude now").await.unwrap();
    rig.queue(s.id, FAKE, None, false).await.unwrap();
    // A return that Fleet ends itself keeps the earlier conversation.
    for leaves in [true, false] {
        *rig.log.open_error.lock() = Some(HarnessError::AuthorityChanged);
        let mut ctx = RequestCtx::internal();
        ctx.caller = Caller::Session(SessionCaller {
            session: Some(SessionId::new()),
            harness: None,
            evidence: Evidence::Credential,
        });
        let (log, cancel) = (Arc::clone(&rig.log), ctx.cancel.clone());
        let guard: fleet_daemon::reach::SendGuard = Arc::new(move || {
            let repeated = log.open_error.lock().is_none();
            if repeated && leaves {
                cancel.cancel();
            }
            let refused = (repeated && !leaves).then(|| ServiceError::conflict("no reach"));
            Box::pin(async move { refused.map_or(Ok(()), Err) })
        });
        let options = fleet_core::model::SendOptions::default();
        let (sessions, input) = (&rig.kernel.sessions, TurnInput::text("ended"));
        let sent = sessions.send_turn_with_options(&ctx, s.id, input, options, Some(guard));
        assert!(sent.await.unwrap_err().not_sent);
        let kept = rig.get(s.id).await.handoff.unwrap().earlier;
        assert_eq!(kept[0].native, on_fake, "leaves={leaves}");
        rig.queue(s.id, FAKE, None, false).await.unwrap();
    }
    rig.turn(s.id, "back on fake").await.unwrap();
    let row = rig.get(s.id).await;
    assert_eq!(
        (row.harness.clone(), row.native.clone()),
        (FAKE, on_fake.clone())
    );
    assert_eq!(
        rig.opens_of(HarnessKind::Fake).last().unwrap().resume,
        Some(on_fake)
    );
    let earlier = &row.handoff.as_ref().unwrap().earlier;
    assert_eq!(
        earlier.iter().map(|e| e.harness.kind).collect::<Vec<_>>(),
        [HarnessKind::Claude]
    );
    let context = rig.last_input(HarnessKind::Fake).content[0].clone();
    let context = text(&context);
    assert!(context.contains("You ran this session before"), "{context}");
    // Only the turns since the session left: no record line of the turn
    // before (the fake's echo repeats its input, indented, inside a reply).
    // The earlier handoff's context in front of that turn is fleet's text: a
    // marker, never replayed as the person's words.
    assert!(
        context.contains("\nUser: [Fleet message.]\n  on claude now\n"),
        "{context}"
    );
    assert!(
        !context.contains("\nUser: before the first handoff"),
        "{context}"
    );
    let items = rig.items(s.id).await;
    assert!(transitions(&items).last().unwrap().1.resumed);
}

/// Every other end of a return keeps the conversation for the next switch.
#[tokio::test]
async fn only_the_agents_own_answer_drops_the_earlier_conversation() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "first").await.unwrap();
    let saved = Some(rig.get(id).await.native);
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "away").await.unwrap();
    let earlier = async || {
        let handoff = rig.get(id).await.handoff?;
        handoff.earlier.first().map(|e| e.native.clone())
    };
    for end in [
        HarnessError::Timeout("synthetic"),
        HarnessError::Closed,
        HarnessError::Busy,
        HarnessError::Unavailable("synthetic".into()),
        HarnessError::Unsupported("synthetic"),
        HarnessError::Protocol("thread/resume: synthetic".into()),
        HarnessError::Auth("no rollout found for thread id synthetic".into()),
        HarnessError::Launch {
            program: "claude".into(),
            message: "exit code 1".into(),
        },
    ] {
        let end_text = format!("{end:?}");
        rig.queue(id, FAKE, None, false).await.unwrap();
        *rig.log.open_error.lock() = Some(end);
        rig.turn(id, "back").await.unwrap_err();
        assert_eq!(earlier().await, saved, "{end_text}");
    }
    // Fleet's own limit of 120 seconds. The clock stops only inside the open.
    rig.queue(id, FAKE, None, false).await.unwrap();
    let (entered, opening) = tokio::sync::oneshot::channel();
    *rig.log.open_hangs.lock() = Some(entered);
    let sending = send_guarded(&rig, id, TurnInput::text("back"), None);
    opening.await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(120)).await;
    tokio::time::resume();
    let error = sending.await.unwrap().unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Timeout);
    assert_eq!(earlier().await, saved);
    // The agent's own answer.
    rig.queue(id, FAKE, None, false).await.unwrap();
    let gone = "thread/resume: no rollout found for thread id synthetic";
    *rig.log.open_error.lock() = Some(HarnessError::Protocol(gone.into()));
    rig.turn(id, "back").await.unwrap_err();
    assert_eq!(earlier().await, None);
    rig.queue(id, FAKE, None, false).await.unwrap();
    rig.turn(id, "fresh").await.unwrap();
    let opens = rig.opens_of(HarnessKind::Fake);
    assert_eq!(opens.last().unwrap().resume, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_limit_keeps_the_return_thread() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "first").await.unwrap();
    let saved = rig.get(id).await.native;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "away").await.unwrap();
    rig.queue(id, FAKE, None, false).await.unwrap();
    rig.log.history_limit.store(true, Ordering::Relaxed);
    let error = rig.turn(id, "return").await.unwrap_err();
    rig.queue(id, FAKE, None, false).await.unwrap();
    rig.turn(id, "retry").await.unwrap();
    assert_eq!(
        rig.opens_of(HarnessKind::Fake).last().unwrap().resume,
        Some(saved)
    );
    let reply = fleet_mcp::FleetMcp::test_error_reply(error.clone().into());
    assert_eq!(reply.is_error, Some(true));
    let content = serde_json::to_value(reply.content).unwrap();
    let text = content[0]["text"].as_str().unwrap();
    assert!(!text.to_lowercase().contains("retry"), "{text}");
    assert!(text.contains("History search limit reached"), "{text}");
    assert!(text.contains("stays with Claude"), "{text}");
    assert!(text.contains("kept the Codex conversation"), "{text}");
    assert!(text.contains("same key"), "{text}");
    assert!(text.contains("ask for the switch again"), "{text}");
    assert!(error.not_sent && !error.code.is_transient());
    assert!(error.retry_after_ms.is_none() && error.holder.is_none());
    let direct = ServiceError::from(HarnessError::HistoryUnavailable("limit".into()));
    assert!(direct.code.is_transient());
    assert_eq!(direct.message, "limit");
}

/// D4, D10: a cancel (or picking the current harness) drops the record, and a
/// conditional send runs on the current harness and leaves it pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_and_conditional_sends_leave_the_harness() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let cancelled = rig
        .kernel
        .sessions
        .queue_handoff(
            true,
            s.id,
            HandoffChange::Cancel,
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    assert!(
        cancelled
            .handoff
            .as_ref()
            .is_none_or(|h| h.pending.is_none())
    );
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    assert!(
        rig.queue(s.id, FAKE, None, false)
            .await
            .unwrap()
            .handoff
            .is_none_or(|h| h.pending.is_none())
    );

    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let options = fleet_protocol::request::SendOptions {
        if_state: Some(vec![fleet_protocol::SessionStateKind::Idle]),
        ..fleet_protocol::request::SendOptions::default()
    };
    let turn = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            s.id,
            TurnInput::text("conditional"),
            options,
            None,
        )
        .await
        .unwrap();
    let row = rig
        .wait(s.id, "the conditional turn ends", |r| {
            r.last_turn.as_ref().is_some_and(|l| l.turn == turn)
        })
        .await;
    assert_eq!(row.harness, FAKE);
    assert!(
        row.handoff.as_ref().unwrap().pending.is_some(),
        "still pending"
    );
    assert!(rig.opens_of(HarnessKind::Claude).is_empty());
}

/// D6: the handoff stands once the new harness is open; a first turn it
/// definitely refuses keeps the context owed (`handoff.due`), and the next
/// turn carries it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_first_turn_keeps_the_context_owed() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    let refused = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), s.id, TurnInput::text("refused"))
        .await
        .expect_err("refused");
    assert!(
        refused.message.contains("probe refuses the turn"),
        "{refused:?}"
    );
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, CLAUDE, "the handoff stands");
    assert!(
        row.handoff.as_ref().unwrap().due.is_some(),
        "context still owed"
    );
    rig.turn(s.id, "second try").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert!(text(&input.content[0]).starts_with("Fleet harness handoff. "));
    assert!(text(&input.content[0]).contains("User: the first question"));
    assert_eq!(text(input.content.last().unwrap()), "second try");
    let row = rig.get(s.id).await;
    assert!(row.handoff.as_ref().is_none_or(|h| h.due.is_none()));
    let items = rig.items(s.id).await;
    let shown = items.iter().rev().find_map(|i| match &i.body {
        ItemBody::Message {
            role: Role::User,
            content,
        } => Some(content.clone()),
        _ => None,
    });
    assert_eq!(
        shown,
        Some(vec![ContentBlock::Text {
            text: "second try".into()
        }])
    );
}

const MARK: &str = "Fleet harness handoff. ";

fn user_text(items: &[Item], turn: TurnId) -> Vec<ContentBlock> {
    items
        .iter()
        .find_map(|i| match &i.body {
            ItemBody::Message {
                role: Role::User,
                content,
            } if i.turn == Some(turn) => Some(content.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the turn's user item {turn}: {items:#?}"))
}

/// Apply table, crash after step 3 (parked, `applying` recorded, the
/// handoff still pending): the next turn finishes the apply, with never two
/// live harnesses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_apply_finishes_on_the_next_turn() {
    let mut rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    let queued = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let pending = queued.handoff.unwrap().pending.unwrap().id;
    rig.crash_at(s.id, |row| {
        row.state = SessionState::Parked;
        row.handoff.as_mut().unwrap().applying = Some(pending);
    })
    .await;
    rig.turn(s.id, "go on").await.unwrap();
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, CLAUDE);
    assert!(
        row.handoff
            .as_ref()
            .is_none_or(|h| h.applying.is_none() && h.pending.is_none()),
        "{:?}",
        row.handoff
    );
    assert!(
        text(&rig.last_input(HarnessKind::Claude).content[0]).contains("User: the first question")
    );
    assert!(
        rig.log.max_live.load(Ordering::SeqCst) <= 1,
        "never two live harnesses"
    );
}

/// Apply table, W: an interrupted apply on an old harness that cannot
/// resume, whose handoff is no longer pending: the next turn reopens the
/// old harness fresh with the full-history context and a visible marker.
/// There is exactly one way back, and never two live harnesses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_apply_on_a_harness_that_cannot_resume_comes_back_rebuilt() {
    let mut rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    let queued = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let pending = queued.handoff.unwrap().pending.unwrap().id;
    rig.crash_at(s.id, |row| {
        row.state = SessionState::Parked;
        let state = row.handoff.as_mut().unwrap();
        state.applying = Some(pending);
        state.pending = None;
    })
    .await;
    let fake_opens = rig.opens_of(HarnessKind::Fake).len();
    let turn = rig.turn(s.id, "still there?").await.unwrap();
    let row = rig
        .wait(s.id, "the way back settles", |r| {
            r.handoff
                .as_ref()
                .is_none_or(|h| h.applying.is_none() && h.due.is_none() && h.due_sent.is_none())
        })
        .await;
    assert_eq!(row.harness, FAKE);
    let opens = rig.opens_of(HarnessKind::Fake);
    assert_eq!(opens.len(), fake_opens + 1, "one way back");
    assert_eq!(opens.last().unwrap().resume, None, "a fresh open");
    assert!(rig.opens_of(HarnessKind::Claude).is_empty());
    let input = rig.last_input(HarnessKind::Fake);
    assert!(text(&input.content[0]).starts_with(MARK));
    assert!(text(&input.content[0]).contains("User: the first question"));
    assert_eq!(text(input.content.last().unwrap()), "still there?");
    let items = rig.items(s.id).await;
    let found = transitions(&items);
    let [(_, t)] = found.as_slice() else {
        panic!("one transition: {found:?}")
    };
    assert!(t.rebuilt, "{t:?}");
    assert_eq!(
        t.outcome,
        TransitionOutcome::Failed {
            code: HandoffFailure::Interrupted
        }
    );
    assert_eq!(
        user_text(&items, turn),
        vec![ContentBlock::Text {
            text: "still there?".into()
        }]
    );
    assert!(
        rig.log.max_live.load(Ordering::SeqCst) <= 1,
        "never two live harnesses"
    );
}

/// Apply table, 4′–5′ (N): a target that does not open, from an old harness
/// that cannot resume, refuses the turn and marks the way back; the next turn
/// takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_open_on_a_harness_that_cannot_resume_comes_back_rebuilt() {
    let rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.claude_fails.store(true, Ordering::Relaxed);
    let refused = rig.turn(s.id, "go").await.expect_err("refused");
    assert!(refused.not_sent, "{refused:?}");
    let row = rig.get(s.id).await;
    let items = rig.items(s.id).await;
    let found = transitions(&items);
    let [(at, t)] = found.as_slice() else {
        panic!("one transition: {found:?}")
    };
    assert!(t.rebuilt && matches!(t.outcome, TransitionOutcome::Failed { .. }));
    let state = row.handoff.as_ref().unwrap();
    assert_eq!(
        (state.pending.is_none(), state.applying),
        (true, Some(items[*at].id)),
        "the next turn takes the way back"
    );
    let fake_opens = rig.opens_of(HarnessKind::Fake).len();
    rig.turn(s.id, "back again").await.unwrap();
    rig.wait(s.id, "the way back settles", |r| {
        r.handoff
            .as_ref()
            .is_none_or(|h| h.applying.is_none() && h.due.is_none())
    })
    .await;
    let opens = rig.opens_of(HarnessKind::Fake);
    assert_eq!(opens.len(), fake_opens + 1);
    assert_eq!(opens.last().unwrap().resume, None);
    assert!(
        text(&rig.last_input(HarnessKind::Fake).content[0]).contains("User: the first question")
    );
    assert_eq!(
        transitions(&rig.items(s.id).await).len(),
        1,
        "the marker is the failed transition"
    );
    assert!(rig.log.max_live.load(Ordering::SeqCst) <= 1);
}

/// Apply table, crash after step 3 (R): with the handoff no longer pending,
/// an old harness that can resume rolls back to its own conversation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_apply_rolls_back_to_a_harness_that_resumes() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let queued = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let pending = queued.handoff.unwrap().pending.unwrap().id;
    let native = rig.get(s.id).await.native;
    rig.crash_at(s.id, |row| {
        row.state = SessionState::Parked;
        let state = row.handoff.as_mut().unwrap();
        state.applying = Some(pending);
        state.pending = None;
    })
    .await;
    rig.turn(s.id, "again").await.unwrap();
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE);
    assert!(row.handoff.as_ref().is_none_or(|h| h.applying.is_none()));
    assert_eq!(
        rig.opens_of(HarnessKind::Fake).last().unwrap().resume,
        Some(native)
    );
    assert_eq!(transitions(&rig.items(s.id).await).len(), 0);
}

/// Apply table, crash after step 7: the context went out (`due_sent`) and
/// no send record proves it arrived. Delivery is unknown, so it is not sent
/// again (at most once per conversation); after a proof both records go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owed_context_is_sent_at_most_once() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "hello").await.unwrap();
    let row = rig
        .wait(s.id, "the proof clears the context", |r| {
            r.handoff
                .as_ref()
                .is_none_or(|h| h.due.is_none() && h.due_sent.is_none())
        })
        .await;
    assert_eq!(row.harness, CLAUDE);
    let items = rig.items(s.id).await;
    let transition = items[transitions(&items)[0].0].id;
    rig.crash_at(s.id, |row| {
        let state = row.handoff.get_or_insert_with(Default::default);
        state.due = Some(transition);
        state.due_sent = Some(fleet_core::ItemId::new());
    })
    .await;
    let mut notices = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    rig.turn(s.id, "next").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert_eq!(input.content.len(), 1, "not sent again: {input:?}");
    assert_eq!(text(&input.content[0]), "next");
    let warning = tokio::time::timeout(WAIT, async {
        loop {
            let Some(Delivery::Event(envelope)) = notices.next().await else {
                continue;
            };
            if let EventBody::Session { event, .. } = &*envelope.body
                && event.session == s.id
                && let EventKind::Notice { notice } = &event.kind
                && notice.code == "handoff_context_unconfirmed"
            {
                return notice.message.clone();
            }
        }
    })
    .await
    .expect("unknown delivery warns the person");
    assert!(warning.contains("not sent again"), "{warning}");
    let row = rig.get(s.id).await;
    assert!(
        row.handoff
            .as_ref()
            .is_none_or(|h| h.due.is_none() && h.due_sent.is_none())
    );
}

/// A read error never proves absence: a failed read of the owed context's
/// delivery proof refuses the turn (nothing sent) and keeps the debt, where
/// it once counted as "not delivered" and dropped it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreadable_delivery_proof_refuses_the_turn_and_keeps_the_debt() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "hello").await.unwrap();
    rig.wait(s.id, "the proof clears the context", |r| {
        r.handoff
            .as_ref()
            .is_none_or(|h| h.due.is_none() && h.due_sent.is_none())
    })
    .await;
    let items = rig.items(s.id).await;
    let transition = items[transitions(&items)[0].0].id;
    rig.crash_at(s.id, |row| {
        let state = row.handoff.get_or_insert_with(Default::default);
        state.due = Some(transition);
        state.due_sent = Some(fleet_core::ItemId::new());
    })
    .await;
    rig.kernel.sessions.fail_next_handoff_read();
    let refused = rig.turn(s.id, "next").await.expect_err("nothing proven");
    assert_eq!(
        (refused.code, refused.not_sent),
        (fleet_protocol::ErrorCode::Unavailable, true),
        "{refused:?}"
    );
    let row = rig.get(s.id).await;
    assert!(
        row.handoff
            .as_ref()
            .is_some_and(|h| h.due.is_some() && h.due_sent.is_some()),
        "the debt stays: {row:?}"
    );
}

/// A failed read of the work a handoff stopped refuses the turn: the owed
/// context never goes out without that list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreadable_stopped_list_refuses_the_turn() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "hello").await.unwrap();
    rig.wait(s.id, "the proof clears the context", |r| {
        r.handoff
            .as_ref()
            .is_none_or(|h| h.due.is_none() && h.due_sent.is_none())
    })
    .await;
    let items = rig.items(s.id).await;
    let transition = items[transitions(&items)[0].0].id;
    rig.crash_at(s.id, |row| {
        row.handoff.get_or_insert_with(Default::default).due = Some(transition);
    })
    .await;
    rig.kernel.sessions.fail_next_handoff_read();
    let refused = rig.turn(s.id, "next").await.expect_err("list unread");
    assert_eq!(
        (refused.code, refused.not_sent),
        (fleet_protocol::ErrorCode::Unavailable, true),
        "{refused:?}"
    );
    assert!(
        rig.get(s.id).await.handoff.is_some_and(|h| h.due.is_some()),
        "the debt stays"
    );
}

/// A working directory that cannot be read is not a working directory that
/// is gone: a stopped session's handoff refuses for a retry, not with "no
/// longer exists".
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreadable_working_directory_is_not_reported_gone() {
    use std::os::unix::fs::PermissionsExt as _;
    let rig = rig().await;
    let locked = rig.cwd.path().join("locked");
    let work = locked.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let s = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), create_req(&work))
        .await
        .unwrap();
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.stop(s.id).await.unwrap();
    rig.wait(s.id, "stopped", |r| r.state == SessionState::Stopped)
        .await;
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    // A user with root rights still reads a mode-000 folder: nothing to test.
    if std::fs::read_dir(&locked).is_ok() {
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipped: this user can read a mode-000 folder");
        return;
    }
    let handoff = rig.turn(s.id, "go").await;
    // The reopen of a stopped session (no handoff pending) checks it too.
    rig.queue(s.id, FAKE, None, false).await.unwrap();
    let reopen = rig.turn(s.id, "go").await;
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
    for (what, sent) in [("handoff", handoff), ("reopen", reopen)] {
        let refused = sent.expect_err("the directory could not be checked");
        assert_eq!(
            refused.code,
            fleet_protocol::ErrorCode::Unavailable,
            "{what}: {refused:?}"
        );
        assert!(
            refused.message.contains("could not be checked"),
            "{what}: {}",
            refused.message
        );
    }
}

/// A working directory under a regular file can never be reached ("not a
/// directory"): a stopped session's handoff says it is gone, not a retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_working_directory_under_a_file_is_gone() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let file = rig.cwd.path().join("a-file");
    std::fs::write(&file, b"x").unwrap();
    let under = file.join("work");
    rig.crash_at(s.id, move |row| {
        row.cwd = under;
        row.state = SessionState::Stopped;
    })
    .await;
    let refused = rig.turn(s.id, "next").await.expect_err("unreachable");
    assert_eq!(
        refused.code,
        fleet_protocol::ErrorCode::Conflict,
        "{refused:?}"
    );
    assert!(
        refused.message.contains("no longer exists"),
        "{}",
        refused.message
    );
}

/// A return whose cutoff item is gone fails closed: the apply fails, and
/// the old conversation never gets the full history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_whose_cutoff_is_gone_fails_closed() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "hello").await.unwrap();
    rig.crash_at(s.id, |row| {
        let state = row.handoff.as_mut().unwrap();
        state.earlier[0].left_at = fleet_core::ItemId::new();
    })
    .await;
    rig.queue(s.id, FAKE, None, false).await.unwrap();
    let fake_inputs = rig
        .log
        .inputs
        .lock()
        .iter()
        .filter(|(k, _)| *k == HarnessKind::Fake)
        .count();
    rig.turn(s.id, "back").await.expect_err("fails closed");
    assert_eq!(
        rig.log
            .inputs
            .lock()
            .iter()
            .filter(|(k, _)| *k == HarnessKind::Fake)
            .count(),
        fake_inputs,
        "nothing reached the old conversation"
    );
    let items = rig.items(s.id).await;
    let last = transitions(&items).pop().unwrap().1.clone();
    assert!(
        matches!(last.outcome, TransitionOutcome::Failed { .. }),
        "{last:?}"
    );
    assert_eq!(rig.get(s.id).await.harness, CLAUDE);
}

/// An earlier conversation with no native id is no return: the target opens
/// fresh and gets the full history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_earlier_entry_without_a_native_id_opens_fresh_with_full_history() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "hello").await.unwrap();
    rig.crash_at(s.id, |row| {
        row.handoff.as_mut().unwrap().earlier[0].native = NativeRef::default();
    })
    .await;
    rig.queue(s.id, FAKE, None, false).await.unwrap();
    rig.turn(s.id, "back").await.unwrap();
    assert_eq!(rig.opens_of(HarnessKind::Fake).last().unwrap().resume, None);
    let input = rig.last_input(HarnessKind::Fake);
    assert!(text(&input.content[0]).contains("User: the first question"));
    let items = rig.items(s.id).await;
    assert!(!transitions(&items).pop().unwrap().1.resumed);
}

/// Only the context turn's own user item shows its own blocks: a later item
/// that copies the context's opening words keeps its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_context_turns_user_item_is_rewritten() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "hello").await.unwrap();
    let copy = format!("{MARK}a copy of the opening words");
    let later = rig.turn(s.id, &copy).await.unwrap();
    assert_eq!(
        user_text(&rig.items(s.id).await, later),
        vec![ContentBlock::Text { text: copy }]
    );
}

/// Apply table, crash at step 5 (`Starting`, the old row) on an old harness
/// that cannot resume: the restart goes back to step 3 (parked), never
/// `Failed`, and the next turn takes the way back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_while_the_target_opens_goes_back_to_the_park() {
    let mut rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    let queued = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let pending = queued.handoff.unwrap().pending.unwrap().id;
    rig.crash_at(s.id, |row| {
        row.state = SessionState::Starting;
        let state = row.handoff.as_mut().unwrap();
        state.applying = Some(pending);
        state.pending = None;
    })
    .await;
    assert_eq!(
        rig.get(s.id).await.state,
        SessionState::Parked,
        "back to step 3"
    );
    rig.turn(s.id, "still there?").await.unwrap();
    assert_eq!(rig.opens_of(HarnessKind::Fake).last().unwrap().resume, None);
    assert!(
        text(&rig.last_input(HarnessKind::Fake).content[0]).contains("User: the first question")
    );
    assert!(rig.log.max_live.load(Ordering::SeqCst) <= 1);
}

/// Apply table, step 6: a commit (target row with its transition) that is
/// not stored dispatches nothing; the next stored row write carries both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_dispatches_nothing() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.fail_next_handoff_commits(2);
    let refused = rig.turn(s.id, "go").await.expect_err("not committed");
    assert!(refused.not_sent, "{refused:?}");
    assert!(
        rig.log
            .inputs
            .lock()
            .iter()
            .all(|(k, _)| *k != HarnessKind::Claude),
        "nothing reached the new harness"
    );
    // A later row write stores the target row with its transition, never
    // one without the other; nothing reached the new harness meanwhile.
    assert!(transitions(&rig.items(s.id).await).len() <= 1);
    rig.turn(s.id, "again").await.unwrap();
    assert_eq!(transitions(&rig.items(s.id).await).len(), 1);
    let input = rig.last_input(HarnessKind::Claude);
    assert!(text(&input.content[0]).contains("User: the first question"));
    assert_eq!(text(input.content.last().unwrap()), "again");
}

#[tokio::test]
async fn a_structured_file_with_an_at_sign_is_one_reference() {
    let rig = rig().await;
    let note = rig.cwd.path().join("notes@2.txt");
    std::fs::write(&note, b"synthetic").unwrap();
    let input = TurnInput::blocks(vec![ContentBlock::resource(format!(
        "file://{}",
        note.display()
    ))]);
    let mut request = create_req(rig.cwd.path());
    request.harness = CLAUDE;
    request.initial_prompt = Some(input);
    rig.log.safe_mentions.store(true, Ordering::Release);
    rig.kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .expect("one checked resource");
    assert_eq!(
        rig.last_input(HarnessKind::Claude).content,
        vec![ContentBlock::resource(format!(
            "file://{}",
            note.canonicalize().unwrap().display()
        ))]
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn history_with_literal_at_text_rides_the_first_turn() {
    let rig = rig().await;
    let session = rig.create().await.id;
    let quotation = "git@host:org/repo.git";
    rig.turn(session, quotation).await.unwrap();
    rig.queue(session, CLAUDE, None, false).await.unwrap();
    rig.turn(session, "continue").await.unwrap();
    assert!(text(&rig.last_input(HarnessKind::Claude).content[0]).contains(quotation));
    rig.turn(session, "once more").await.unwrap();
    assert_eq!(
        rig.last_input(HarnessKind::Claude),
        TurnInput::text("once more")
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn first_caller_turn_at_handoff_checks_the_reference_before_dispatch() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "first question").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    let before = rig.log.inputs.lock().len();
    let ctx = RequestCtx::internal();
    let send = |location: &Path| {
        let resource = format!("file://{}", location.display());
        rig.kernel.sessions.send_turn_with_options(
            &ctx,
            id,
            TurnInput::blocks(vec![ContentBlock::resource(resource)]),
            fleet_protocol::request::SendOptions::default(),
            None,
        )
    };
    let private = rig.home.path().join("private-note");
    std::fs::write(&private, b"fixture").unwrap();
    let refused = send(&private).await.expect_err("private reference");
    assert!(
        refused.not_sent && refused.message.contains("protected store"),
        "{refused:?}"
    );
    assert_eq!(rig.log.inputs.lock().len(), before);
    let ordinary = rig.cwd.path().join("note");
    std::fs::write(&ordinary, b"fixture").unwrap();
    send(&ordinary).await.expect("ordinary reference");
    assert_eq!(rig.log.inputs.lock().len(), before + 1);
    let input = rig.last_input(HarnessKind::Claude);
    assert!(input.content.contains(&ContentBlock::resource(format!(
        "file://{}",
        ordinary.canonicalize().unwrap().display()
    ))));
    rig.kernel.shutdown().await;
}

/// Apply table, step 7: when `due_sent` cannot be stored, the context is
/// not dispatched (a crash after it could send it twice); it stays owed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_send_record_dispatches_nothing() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.fail_next_handoff_write();
    let refused = rig.turn(s.id, "go").await.expect_err("not recorded");
    assert!(refused.not_sent, "{refused:?}");
    assert!(
        rig.log
            .inputs
            .lock()
            .iter()
            .all(|(k, _)| *k != HarnessKind::Claude)
    );
    let row = rig.get(s.id).await;
    let state = row.handoff.as_ref().unwrap();
    assert!(state.due.is_some() && state.due_sent.is_none(), "{state:?}");
    rig.turn(s.id, "again").await.unwrap();
    let carried: Vec<_> = rig
        .log
        .inputs
        .lock()
        .iter()
        .filter(|(k, i)| *k == HarnessKind::Claude && text(&i.content[0]).starts_with(MARK))
        .count()
        .to_string()
        .into_bytes();
    assert_eq!(carried, b"1", "sent once");
}

/// Peers share a project: a repository with one worktree.
async fn peer_worktree(rig: &Rig) -> fleet_core::WorktreeId {
    let source = rig.cwd.path().canonicalize().unwrap().join("src");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("README"), "hello\n").unwrap();
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["add", "."],
        &["commit", "-q", "-m", "initial"],
    ] {
        let out = std::process::Command::new("git")
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .current_dir(&source)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    }
    let ctx = RequestCtx::internal();
    let project = rig
        .kernel
        .projects
        .add(
            &ctx,
            None,
            fleet_core::model::ProjectSource::Local { path: source },
            None,
        )
        .await
        .unwrap();
    rig.kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await
        .unwrap()
        .worktree
        .id
}

/// Queued mail whose prompt ends with an error goes again only when the agent
/// sent no output since that prompt, also when the output is of the turn before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acp_mail_goes_again_only_after_an_error_without_output() {
    for (message, sends) in [
        ("text then fail", 1),
        ("late then fail", 1),
        ("ask then fail", 1),
        ("only fail", 2),
    ] {
        Box::pin(acp_mail_with_an_error(message, sends)).await;
    }
}

async fn acp_mail_with_an_error(message: &str, sends: usize) {
    let rig = acp_lifecycle_rig(Resume).await;
    let ctx = RequestCtx::internal();
    let worktree = Box::pin(peer_worktree(&rig)).await;
    let mut ids = Vec::new();
    for harness in [FAKE, acp_fixture_harness()] {
        let mut req = create_req(rig.cwd.path());
        (req.harness, req.cwd, req.worktree) = (harness, None, Some(worktree));
        req.permission_mode = Some(PermissionMode::Ask);
        let row = Box::pin(rig.kernel.sessions.create(&ctx, req)).await;
        ids.push(row.unwrap().id);
    }
    let (sender, peer) = (ids[0], ids[1]);
    let file = |name: &str| rig.cwd.path().join(name);
    let log = || std::fs::read_to_string(file("prompt-requests")).unwrap_or_default();
    std::fs::write(file("block-prompt"), []).unwrap();
    let sessions = &rig.kernel.sessions;
    let older = sessions.send_turn(&ctx, peer, TurnInput::text("older turn"));
    older.await.unwrap();
    rig.wait(peer, "the older prompt", |_| log().lines().count() == 1)
        .await;
    let args = serde_json::json!({"to": peer, "message": message, "next_turn": true});
    let host = rig.kernel.broker.tool_host(sender);
    let call = fleet_harness::ToolCallCtx::default();
    let out = host.call(call, "fleet_send_message", args).await;
    assert!(out.text.contains("queued"), "{}", out.text);
    std::fs::write(file("release-prompt"), []).unwrap();
    rig.wait(peer, "the error", |row| {
        use fleet_core::event::TurnOutcome::Failed;
        let end = row.last_turn.as_ref().map(|end| &end.outcome);
        !row.state.is_busy() && matches!(end, Some(Failed { .. }))
    })
    .await;
    rig.turn(peer, "the person asks").await.unwrap();
    assert_eq!(log().matches(message).count(), sends, "{}", log());
    // The same message to the idle session, after one that works: the sender hears of it, too.
    let mut last = None;
    for text in ["works", message] {
        // A row stays idle until the agent shows the turn: only a new last turn proves an end.
        let over = |row: &Session| {
            row.state == SessionState::Idle && row.last_turn.is_some() && row.last_turn != last
        };
        last = rig.wait(peer, "the end of the turn", over).await.last_turn;
        let args = serde_json::json!({"to": peer, "message": format!("direct {text}")});
        let call = fleet_harness::ToolCallCtx::default();
        let out = host.call(call, "fleet_send_message", args).await.text;
        assert!(out.contains("started_turn"), "{text}: {out}");
    }
    let start = Instant::now();
    let told = loop {
        let items = rig.items(sender).await.into_iter();
        let told = items.filter_map(|item| match item.body {
            ItemBody::Notice(notice) if notice.message.starts_with("Message to ") => {
                let look = notice
                    .message
                    .ends_with("Look into its chat before you send it again.");
                let words = notice.message.split(['(', ')']).nth(1)?;
                Some(format!("{}: {words}, look {look}", notice.code))
            }
            _ => None,
        });
        let told: Vec<_> = told.collect();
        if told.iter().any(|line| line.contains(": direct ")) {
            break told;
        }
        assert!(start.elapsed() < WAIT, "{message}: no notice");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // None for the message that works, and none for mail that goes again.
    let mut want = vec![format!("held_turn_not_sent: direct {message}, look false")];
    if sends == 1 {
        want = ["", "direct "]
            .map(|way| format!("delivery_unknown: {way}{message}, look true"))
            .to_vec();
    }
    assert_eq!(told, want, "{message}");
    rig.kernel.shutdown().await;
    let log = log();
    assert_eq!(log.lines().count(), 5, "{log}");
    // A refused message keeps its place: before the text of the person.
    let last = log.lines().nth(2).unwrap();
    assert!(last.find(message) < last.find("the person asks"), "{last}");
}

/// A held mail whose sender lost the right to reach the session is refused
/// at the dispatch; with a handoff context in front, the transcript still
/// shows only what was sent, never the refused mail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_held_mail_never_reaches_the_transcript() {
    let rig = rig().await;
    let ctx = RequestCtx::internal();
    let worktree = Box::pin(peer_worktree(&rig)).await;
    let in_worktree = || {
        let mut req = create_req(rig.cwd.path());
        req.cwd = None;
        req.worktree = Some(worktree);
        req.permission_mode = Some(PermissionMode::FullAccess);
        req
    };
    let sender = rig
        .kernel
        .sessions
        .create(&ctx, in_worktree())
        .await
        .unwrap();
    let peer = rig
        .kernel
        .sessions
        .create(&ctx, in_worktree())
        .await
        .unwrap();
    for id in [sender.id, peer.id] {
        rig.kernel
            .sessions
            .update_settings(
                id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::FullAccess),
                None,
            )
            .await
            .unwrap();
    }
    rig.turn(peer.id, "the first question").await.unwrap();
    rig.kernel.sessions.park(peer.id).await.unwrap();
    let out = rig
        .kernel
        .broker
        .tool_host(sender.id)
        .call(
            fleet_harness::ToolCallCtx::default(),
            "fleet_send_message",
            serde_json::json!({"to": peer.id, "message": "secret held mail", "wake": false}),
        )
        .await;
    assert!(!out.is_error, "{}", out.text);
    assert!(out.text.contains("held_until_next_turn"), "{}", out.text);
    rig.queue(peer.id, CLAUDE, None, false).await.unwrap();
    // The sender loses its reach after the rider was attached and checked,
    // before the dispatch: the checks run again and refuse the rider.
    let (reached, release) = rig.kernel.sessions.verdicts_pause().arm(peer.id);
    let kernel = Arc::clone(&rig.kernel);
    let id = peer.id;
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text("go"))
            .await
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    rig.kernel
        .sessions
        .update_settings(
            sender.id,
            Change::Keep,
            Change::Keep,
            Some(PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
    let _ = release.send(());
    let turn = sending.await.unwrap().unwrap();
    rig.wait(peer.id, "the turn ends", |r| {
        r.last_turn.as_ref().is_some_and(|l| l.turn == turn)
    })
    .await;
    let start = Instant::now();
    while !rig.items(peer.id).await.iter().any(|i| {
        i.turn == Some(turn)
            && matches!(
                i.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
    }) {
        assert!(start.elapsed() < WAIT, "the turn's items were never stored");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let input = rig.last_input(HarnessKind::Claude);
    assert!(
        input
            .content
            .iter()
            .all(|b| !text(b).contains("secret held mail")),
        "{input:?}"
    );
    assert_eq!(
        user_text(&rig.items(peer.id).await, turn),
        vec![ContentBlock::Text { text: "go".into() }]
    );
}

/// The retry of an owed context uses the open's rule: an earlier
/// conversation on another endpoint was not resumed, so the retry sends the
/// full history, not that conversation's tail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_retry_uses_the_opens_endpoint_rule() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    let first = rig
        .items(s.id)
        .await
        .iter()
        .find(|i| {
            matches!(
                i.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
        })
        .unwrap()
        .id;
    rig.crash_at(s.id, |row| {
        row.handoff
            .get_or_insert_with(Default::default)
            .earlier
            .push(fleet_core::handoff::EarlierConversation {
                harness: CLAUDE,
                native: NativeRef {
                    id: Some("claude-elsewhere".into()),
                    ..NativeRef::default()
                },
                endpoint: Some(fleet_core::EndpointId::new()),
                left_at: first,
            });
    })
    .await;
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("refused");
    rig.turn(s.id, "again").await.unwrap();
    assert_eq!(
        rig.opens_of(HarnessKind::Claude).last().unwrap().resume,
        None
    );
    let input = rig.last_input(HarnessKind::Claude);
    assert!(
        text(&input.content[0]).contains("User: the first question"),
        "{input:?}"
    );
    // The proof spends only a resumed conversation: the one on the other
    // endpoint was not resumed, so it stays.
    let row = rig
        .wait(s.id, "the proof", |r| {
            r.handoff.as_ref().is_none_or(|h| h.due.is_none())
        })
        .await;
    assert!(
        row.handoff.is_some_and(|h| h
            .earlier
            .iter()
            .any(|e| e.native.id.as_deref() == Some("claude-elsewhere"))),
        "the earlier conversation on another endpoint was dropped"
    );
}

/// A way back opened without a turn owes its context to the first turn,
/// whatever starts it: here a scheduled send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebuilt_reopen_gives_its_context_to_a_scheduled_first_turn() {
    let mut rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    let queued = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let pending = queued.handoff.unwrap().pending.unwrap().id;
    rig.crash_at(s.id, |row| {
        row.state = SessionState::Parked;
        let state = row.handoff.as_mut().unwrap();
        state.applying = Some(pending);
        state.pending = None;
    })
    .await;
    // A reopen with no turn takes the way back; the context stays owed.
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            s.id,
            fleet_protocol::request::StopScope::Session,
        )
        .await
        .unwrap();
    let opened = rig
        .wait(s.id, "the way back opens", |r| {
            r.state == SessionState::Idle
        })
        .await;
    assert!(opened.handoff.as_ref().is_some_and(|h| h.due.is_some()));
    assert_eq!(rig.opens_of(HarnessKind::Fake).last().unwrap().resume, None);
    let inputs = rig.log.inputs.lock().len();
    rig.kernel.start_scheduled_sends();
    let send = rig
        .kernel
        .scheduled
        .schedule(
            &RequestCtx::internal(),
            s.id,
            TurnInput::text("scheduled hello"),
            fleet_core::model::SendOptions::default(),
            fleet_core::Timestamp(fleet_core::Timestamp::now().as_millis() + 300),
            None,
        )
        .await
        .unwrap();
    let start = Instant::now();
    while rig.log.inputs.lock().len() == inputs {
        assert!(
            start.elapsed() < WAIT,
            "the scheduled send never ran: {:?}",
            rig.kernel.scheduled.get(send.id).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let input = rig.last_input(HarnessKind::Fake);
    assert!(
        text(&input.content[0]).contains("User: the first question"),
        "{input:?}"
    );
    assert_eq!(text(input.content.last().unwrap()), "scheduled hello");
}

/// The compaction slot the apply holds is free before the first turn's
/// checks and dispatch run (a guarded model check needs it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_turn_runs_without_the_compaction_slot() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let (reached, release) = rig.kernel.sessions.dispatch_pause().arm(s.id);
    let kernel = Arc::clone(&rig.kernel);
    let id = s.id;
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text("go"))
            .await
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    let held = rig.kernel.sessions.source_slot_held(s.id);
    let _ = release.send(());
    sending.await.unwrap().unwrap();
    assert!(
        !held,
        "the first turn ran while the apply still held the slot"
    );
}

/// Background work that starts after the turn's own check but before the
/// park is still caught at the park: without force, nothing is stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_that_starts_before_the_park_still_needs_force() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let (reached, release) = rig.kernel.sessions.handoff_park_pause().arm(s.id);
    let kernel = Arc::clone(&rig.kernel);
    let id = s.id;
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text("go"))
            .await
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    // A conditional send runs on the current harness and starts work.
    let started = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            s.id,
            TurnInput::text("!background shell npm run dev"),
            fleet_core::model::SendOptions {
                if_state: Some(vec![fleet_core::model::SessionStateKind::Idle]),
                steer: false,
            },
            None,
        )
        .await
        .unwrap();
    rig.wait(s.id, "the work runs", |r| {
        !r.background.is_empty() && r.last_turn.as_ref().is_some_and(|l| l.turn == started)
    })
    .await;
    let _ = release.send(());
    let refused = sending.await.unwrap().expect_err("refused at the park");
    assert!(refused.message.contains("background task"), "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE);
    assert!(row.handoff.as_ref().is_some_and(|h| h.pending.is_some()));
    assert!(rig.opens_of(HarnessKind::Claude).is_empty());
}

/// Rule B: with an open-model report waiting, a commit whose batch and
/// retry both fail leaves no target row without its transition in the
/// store, drops the report and dispatches nothing (fail closed).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_with_an_open_model_report_stores_no_bare_target_row() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.model_fault_at_open.store(true, Ordering::SeqCst);
    rig.kernel.sessions.fail_next_handoff_commits(2);
    let refused = rig.turn(s.id, "go").await.expect_err("not committed");
    assert!(refused.not_sent, "{refused:?}");
    assert!(
        rig.log
            .inputs
            .lock()
            .iter()
            .all(|(k, _)| *k != HarnessKind::Claude)
    );
    // What the store holds now, with the daemon still up (a crash here
    // must find no target row without its transition).
    let store = fleet_store::Store::open(
        rig.home.path().join("fleet.db"),
        fleet_store::StoreConfig::default(),
    )
    .unwrap();
    let id = s.id;
    let (harness, transition) = store
        .read(move |c| {
            let row = fleet_store::sessions::get(c, id)?.expect("the row");
            let items = fleet_store::items::page(
                c,
                id,
                &fleet_store::Page {
                    limit: 500,
                    ..fleet_store::Page::default()
                },
            )?;
            let transition = items
                .rows
                .iter()
                .any(|r| matches!(r.item.body, ItemBody::HarnessTransition(_)));
            Ok::<_, fleet_store::StoreError>((row.harness, transition))
        })
        .await
        .unwrap();
    assert!(
        harness == FAKE || transition,
        "the target row was stored without its transition: {harness:?}"
    );
    // Fail closed after the batch and its retry: the report was dropped,
    // not written to the target row.
    assert!(rig.get(s.id).await.model_hold.is_none());
}

/// Rule B, crash after the commit (`due` set) on a target that cannot
/// resume: the restart keeps it parked with its debt, never `Failed`, and
/// the next turn opens it fresh with the full history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_after_the_commit_keeps_a_target_that_cannot_resume() {
    let mut rig = rig_both(true, false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.turn(s.id, "hello").await.unwrap();
    let items = rig.items(s.id).await;
    let transition = items[transitions(&items)[0].0].id;
    rig.crash_at(s.id, |row| {
        row.state = SessionState::Idle;
        let state = row.handoff.get_or_insert_with(Default::default);
        state.due = Some(transition);
        state.due_sent = None;
    })
    .await;
    let row = rig.get(s.id).await;
    assert_eq!(row.state, SessionState::Parked, "parked with its debt");
    assert!(row.handoff.as_ref().is_some_and(|h| h.due.is_some()));
    rig.turn(s.id, "still there?").await.unwrap();
    assert_eq!(
        rig.opens_of(HarnessKind::Claude).last().unwrap().resume,
        None
    );
    let input = rig.last_input(HarnessKind::Claude);
    assert!(
        text(&input.content[0]).contains("User: the first question"),
        "{input:?}"
    );
    assert_eq!(text(input.content.last().unwrap()), "still there?");
}

/// Rule A: a plan's implementation is a turn start like any other and
/// carries the owed context.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_implementation_carries_the_owed_context() {
    let mut rig = rig().await;
    let mut req = create_req(rig.cwd.path());
    req.harness = HarnessRef {
        kind: HarnessKind::Fake,
        agent: Some("fake:plan=1".into()),
    };
    let s = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    rig.turn(s.id, "the first question").await.unwrap();
    rig.kernel
        .sessions
        .update_settings(
            s.id,
            Change::Keep,
            Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .unwrap();
    rig.turn(s.id, "plan it\n!plan \"# Clamp\\n\\n1. Clamp it\"")
        .await
        .unwrap();
    rig.wait(s.id, "the plan waits", |r| r.pending_plan.is_some())
        .await;
    rig.crash_at(s.id, |row| {
        row.handoff.get_or_insert_with(Default::default).due = Some(fleet_core::ItemId::new());
    })
    .await;
    let request = rig
        .wait(s.id, "the plan is offered again", |r| {
            r.pending_plan.is_some()
        })
        .await
        .pending_plan
        .unwrap()
        .request;
    let inputs = rig.log.inputs.lock().len();
    rig.kernel
        .sessions
        .respond(
            s.id,
            request,
            fleet_core::event::Decision::Selected {
                option: fleet_core::plan::IMPLEMENT.into(),
                effect: fleet_core::event::DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .await
        .unwrap();
    let start = Instant::now();
    while rig.log.inputs.lock().len() == inputs {
        assert!(start.elapsed() < WAIT, "the implementation never started");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let input = rig.last_input(HarnessKind::Fake);
    assert!(text(&input.content[0]).starts_with(MARK), "{input:?}");
    assert!(text(&input.content[0]).contains("User: the first question"));
}

/// The daemon decides who may stop background work: a caller that is not
/// the verified person is refused `force`, whatever the client sent; the
/// same request without force is allowed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_needs_the_person() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let refused = rig
        .kernel
        .sessions
        .queue_handoff_as(
            (false, false),
            s.id,
            HandoffChange::Queue {
                harness: CLAUDE,
                force: true,
                covers: None,
            },
            Change::Keep,
            Change::Keep,
            None,
        )
        .await
        .expect_err("no right to force");
    assert_eq!(
        refused.code,
        fleet_protocol::ErrorCode::Unauthorized,
        "{refused:?}"
    );
    assert!(rig.get(s.id).await.handoff.is_none(), "nothing queued");
    rig.kernel
        .sessions
        .queue_handoff_as(
            (false, false),
            s.id,
            HandoffChange::Queue {
                harness: CLAUDE,
                force: false,
                covers: None,
            },
            Change::Keep,
            Change::Keep,
            None,
        )
        .await
        .unwrap();
    // Naming the tasks (`covers`: the CLI's `--stop`, MCP's `stop_tasks`)
    // gives an agent no right to force either.
    start_work(&rig, s.id, 1).await;
    let named = rig
        .kernel
        .sessions
        .queue_handoff_as(
            (false, false),
            s.id,
            HandoffChange::Queue {
                harness: CLAUDE,
                force: true,
                covers: Some(running_tokens(&rig, s.id).await),
            },
            Change::Keep,
            Change::Keep,
            None,
        )
        .await
        .expect_err("naming the tasks gives no right to force");
    assert_eq!(
        named.code,
        fleet_protocol::ErrorCode::Unauthorized,
        "{named:?}"
    );
    let pending = rig.get(s.id).await.handoff.unwrap().pending.unwrap();
    assert!(!pending.force, "the agent's unforced queue stays as it was");
}

/// The person's force covers exactly the tasks they were shown when they
/// accepted it: a task first reported after consent refuses the park.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_covers_only_the_tasks_shown_at_consent() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    // A conditional send stays on this harness and starts work.
    let started = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            s.id,
            TurnInput::text("!background shell npm run dev"),
            fleet_core::model::SendOptions {
                if_state: Some(vec![fleet_core::model::SessionStateKind::Idle]),
                steer: false,
            },
            None,
        )
        .await
        .unwrap();
    rig.wait(s.id, "the work runs", |r| {
        !r.background.is_empty() && r.last_turn.as_ref().is_some_and(|l| l.turn == started)
    })
    .await;
    let refused = rig.turn(s.id, "go").await.expect_err("not covered");
    assert!(refused.message.contains("background task"), "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE);
    assert!(row.handoff.as_ref().is_some_and(|h| h.pending.is_some()));
    assert!(rig.opens_of(HarnessKind::Claude).is_empty());
}

/// A definitely refused turn that carried the owed context keeps it owed
/// (`due_sent` cleared), on every turn path: here a plan's implementation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_implementation_keeps_the_context_owed() {
    let mut rig = rig().await;
    let mut req = create_req(rig.cwd.path());
    req.harness = HarnessRef {
        kind: HarnessKind::Fake,
        agent: Some("fake:plan=1".into()),
    };
    let s = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), req)
        .await
        .unwrap();
    rig.turn(s.id, "the first question").await.unwrap();
    rig.kernel
        .sessions
        .update_settings(
            s.id,
            Change::Keep,
            Change::Keep,
            Some(PermissionMode::Plan),
            None,
        )
        .await
        .unwrap();
    rig.turn(s.id, "plan it\n!plan \"# Clamp\\n\\n1. Clamp it\"")
        .await
        .unwrap();
    rig.wait(s.id, "the plan waits", |r| r.pending_plan.is_some())
        .await;
    rig.crash_at(s.id, |row| {
        row.handoff.get_or_insert_with(Default::default).due = Some(fleet_core::ItemId::new());
    })
    .await;
    let request = rig
        .wait(s.id, "the plan is offered again", |r| {
            r.pending_plan.is_some()
        })
        .await
        .pending_plan
        .unwrap()
        .request;
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    let inputs = rig.log.inputs.lock().len();
    let _ = rig
        .kernel
        .sessions
        .respond(
            s.id,
            request,
            fleet_core::event::Decision::Selected {
                option: fleet_core::plan::IMPLEMENT.into(),
                effect: fleet_core::event::DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .await;
    let start = Instant::now();
    while rig.log.inputs.lock().len() == inputs {
        assert!(start.elapsed() < WAIT, "the implementation never started");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let row = rig
        .wait(s.id, "the refusal settles", |r| {
            r.handoff.as_ref().is_some_and(|h| h.due_sent.is_none())
                && r.state != SessionState::Starting
        })
        .await;
    assert!(
        row.handoff.as_ref().is_some_and(|h| h.due.is_some()),
        "still owed"
    );
    rig.turn(s.id, "next").await.unwrap();
    let input = rig.last_input(HarnessKind::Fake);
    assert!(
        text(&input.content[0]).starts_with(MARK),
        "carried again: {input:?}"
    );
}

/// A queued handoff does not hide an existing debt from a turn that stays
/// on the current harness.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_handoff_does_not_hide_the_debt_from_a_turn_that_stays() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.crash_at(s.id, |row| {
        row.handoff.get_or_insert_with(Default::default).due = Some(fleet_core::ItemId::new());
    })
    .await;
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let turn = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            s.id,
            TurnInput::text("still here"),
            fleet_core::model::SendOptions {
                if_state: Some(vec![
                    fleet_core::model::SessionStateKind::Idle,
                    fleet_core::model::SessionStateKind::Parked,
                ]),
                steer: false,
            },
            None,
        )
        .await
        .unwrap();
    rig.wait(s.id, "the turn ends", |r| {
        r.last_turn.as_ref().is_some_and(|l| l.turn == turn)
    })
    .await;
    assert_eq!(rig.get(s.id).await.harness, FAKE, "it stayed");
    let input = rig.last_input(HarnessKind::Fake);
    assert!(text(&input.content[0]).starts_with(MARK), "{input:?}");
    assert_eq!(text(input.content.last().unwrap()), "still here");
}

/// Rule B: one failed commit is retried once; the handoff applies and the
/// first turn carries the context.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_commit_failure_is_retried() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.fail_next_handoff_commits(1);
    rig.turn(s.id, "go").await.unwrap();
    assert_eq!(rig.get(s.id).await.harness, CLAUDE);
    assert_eq!(transitions(&rig.items(s.id).await).len(), 1);
    let input = rig.last_input(HarnessKind::Claude);
    assert!(text(&input.content[0]).contains("User: the first question"));
}

async fn plugin_session(rig: &Rig, harness: HarnessRef) -> Session {
    let mut req = create_req(rig.cwd.path());
    req.harness = harness;
    req.plugins = Some(vec![fleet_plugins::BUILTIN_PLUGIN_NAME.into()]);
    let sessions = &rig.kernel.sessions;
    sessions.create(&RequestCtx::internal(), req).await.unwrap()
}

fn no_applied(mut events: fleet_daemon::bus::Subscription) {
    use futures::FutureExt;
    while let Some(Some(Delivery::Event(event))) = events.next().now_or_never() {
        assert!(!matches!(event.body.as_ref(), EventBody::SessionPlugins(info) if !info.pending));
    }
}

#[tokio::test]
async fn exit_during_reopen_does_not_announce_applied_plugins() {
    let rig = rig().await;
    let id = plugin_session(&rig, CLAUDE).await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    let bus = rig.kernel.bus();
    let events = bus.subscribe(SubscriptionFilter::default(), None).unwrap();
    rig.log.exit_on_open.store(true, Ordering::Relaxed);
    let error = rig.turn(id, "go").await.unwrap_err();
    assert_eq!(error.message, "the harness exited during open");
    no_applied(events);
}

/// Rule B: after the commit and its retry both fail, the actor exits with
/// no Idle or settings write and nothing dispatched; the stored row stays
/// the old one (parked, applying). A settings edit afterwards finds no
/// target row without its transition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_failed_commits_stop_the_apply_and_keep_the_old_row() {
    let rig = rig().await;
    let s = plugin_session(&rig, FAKE).await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.fail_next_handoff_commits(2);
    let bus = rig.kernel.bus();
    let events = bus.subscribe(SubscriptionFilter::default(), None).unwrap();
    let refused = rig.turn(s.id, "go").await.expect_err("not committed");
    no_applied(events);
    assert!(refused.not_sent, "{refused:?}");
    let row = rig
        .wait(s.id, "the actor exits", |r| r.state == SessionState::Parked)
        .await;
    assert_eq!(row.harness, FAKE);
    assert!(
        row.handoff.as_ref().is_some_and(|h| h.applying.is_some()),
        "{:?}",
        row.handoff
    );
    rig.kernel
        .sessions
        .update_settings(
            s.id,
            Change::Set("fake-deep".into()),
            Change::Keep,
            None,
            None,
        )
        .await
        .unwrap();
    let store = fleet_store::Store::open(
        rig.home.path().join("fleet.db"),
        fleet_store::StoreConfig::default(),
    )
    .unwrap();
    let id = s.id;
    let harness = store
        .read(move |c| {
            Ok::<_, fleet_store::StoreError>(fleet_store::sessions::get(c, id)?.unwrap().harness)
        })
        .await
        .unwrap();
    assert_eq!(harness, FAKE, "no target row without its transition");
    assert_eq!(transitions(&rig.items(s.id).await).len(), 0);
    assert!(
        rig.log
            .inputs
            .lock()
            .iter()
            .all(|(k, _)| *k != HarnessKind::Claude)
    );
}

/// An actor that stops fail-closed clears a stale stored
/// question count (an earlier zero write was lost), also when its live count
/// is already zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fail_closed_stop_clears_a_stale_stored_question_count() {
    let rig = rig().await;
    let s = rig.create().await;
    let ask = r#"[{"id": "1", "prompt": "Backfill old rows?", "input": {"kind": "text"}}]"#;
    rig.turn(s.id, &format!("the first question\n!ask-async {ask}"))
        .await
        .unwrap();
    let id = s.id;
    let store = &rig.kernel.deps.store;
    let stored_count = || async move {
        store
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
            .unwrap()
            .map(|row| row.open_questions)
    };
    let started = Instant::now();
    while stored_count().await != Some(1) {
        assert!(started.elapsed() < Duration::from_secs(5), "never counted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // The handoff is queued while the counts still agree.
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    // Every row upsert that would zero the count is lost (skipped without an
    // error), so the stored count goes stale while the live count drops to
    // zero. A clear of the count alone (an update of `data` only) still lands.
    let db = rusqlite::Connection::open(rig.home.path().join("fleet.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE lost_zero (n INTEGER); INSERT INTO lost_zero VALUES (0); \
         CREATE TRIGGER lose_zero BEFORE UPDATE OF state ON sessions \
         WHEN json_extract(OLD.data, '$.open_questions') > 0 \
          AND json_extract(NEW.data, '$.open_questions') IS NULL \
         BEGIN UPDATE lost_zero SET n = n + 1; SELECT RAISE(IGNORE); END;",
    )
    .unwrap();
    // The question is dismissed: the live count is zero, the stored one stays.
    let pending = rig
        .kernel
        .sessions
        .detail(s.id)
        .await
        .unwrap()
        .pending_approvals;
    let (_, questions) = pending[0].subject.questions().unwrap();
    rig.kernel
        .sessions
        .respond(
            s.id,
            pending[0].id,
            fleet_core::event::Decision::Answers {
                answers: fleet_core::question::unanswered(
                    questions,
                    fleet_core::question::Unanswered::Dismissed,
                ),
            },
        )
        .await
        .unwrap();
    let started = Instant::now();
    while rig.kernel.sessions.get(s.id).await.unwrap().open_questions != 0 {
        assert!(started.elapsed() < Duration::from_secs(5), "never settled");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        stored_count().await,
        Some(1),
        "the stored count did not go stale"
    );
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.kernel.sessions.fail_next_handoff_settles(2);
    rig.turn(s.id, "go").await.expect_err("refused");
    let started = Instant::now();
    loop {
        let count = stored_count().await;
        if count == Some(0) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a fail-closed stop left a stale stored count: {count:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let lost: i64 = db
        .query_row("SELECT n FROM lost_zero", [], |row| row.get(0))
        .unwrap();
    assert!(
        lost > 0,
        "no zero write was lost: the test did not stage a stale count"
    );
}

/// A definite refusal survives failed marker cleanup. The actor exits
/// without publishing a cleared marker; the next turn after restart carries
/// the owed context without replaying the refused prompt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_that_cannot_be_saved_stops_the_actor() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.kernel.sessions.fail_next_handoff_settles(2);
    rig.turn(s.id, "go").await.expect_err("refused");
    let stored = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&stored);
    rig.crash_at(s.id, move |row| {
        *seen.lock() = row
            .handoff
            .as_ref()
            .map(|h| (h.due.is_some(), h.due_sent.is_some()));
    })
    .await;
    assert_eq!(
        *stored.lock(),
        Some((true, true)),
        "the stored row is the one written before the dispatch"
    );
    let before = rig
        .log
        .inputs
        .lock()
        .iter()
        .filter(|(k, _)| *k == HarnessKind::Claude)
        .count();
    rig.turn(s.id, "after the restart").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert_eq!(input.content.len(), 2, "context remains owed: {input:?}");
    assert!(text(&input.content[0]).contains("User: the first question"));
    assert_eq!(text(&input.content[1]), "after the restart");
    assert_eq!(
        rig.log
            .inputs
            .lock()
            .iter()
            .filter(|(k, _)| *k == HarnessKind::Claude)
            .count(),
        before + 1
    );
}

async fn queue_shown(
    rig: &Rig,
    id: SessionId,
    model: Option<&str>,
    covers: Option<Vec<fleet_core::ItemId>>,
) -> Result<Session, ServiceError> {
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            id,
            HandoffChange::Queue {
                harness: CLAUDE,
                force: true,
                covers,
            },
            model.map_or(Change::Keep, |m| Change::Set(m.into())),
            Change::Keep,
        )
        .await
}

/// The tokens a background refusal lists (`(token item_…)`).
fn listed_tokens(message: &str) -> Vec<fleet_core::ItemId> {
    message
        .split("(token ")
        .skip(1)
        .filter_map(|rest| rest.split(')').next()?.parse().ok())
        .collect()
}

/// The tokens of the session's running tasks, as a client shows them.
async fn running_tokens(rig: &Rig, id: SessionId) -> Vec<fleet_core::ItemId> {
    rig.get(id)
        .await
        .background
        .iter()
        .filter_map(|t| t.token)
        .collect()
}

/// Starts background work on the current harness with a conditional send
/// (it stays) and waits until the session lists `n` tasks.
async fn start_work(rig: &Rig, id: SessionId, n: usize) {
    let turn = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            id,
            TurnInput::text(format!("!background shell job-{n}")),
            fleet_core::model::SendOptions {
                if_state: Some(vec![fleet_core::model::SessionStateKind::Idle]),
                steer: false,
            },
            None,
        )
        .await
        .unwrap();
    rig.wait(id, "the work runs", |r| {
        r.background.len() == n && r.last_turn.as_ref().is_some_and(|l| l.turn == turn)
    })
    .await;
}

/// Starts `n` more background tasks in one conditional turn, and waits
/// until that turn has ended (its report has landed).
async fn start_many(rig: &Rig, id: SessionId, n: usize) {
    let text: Vec<String> = (1..=n)
        .map(|k| format!("!background shell many-{k}"))
        .collect();
    let turn = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            id,
            TurnInput::text(text.join("\n")),
            fleet_core::model::SendOptions {
                if_state: Some(vec![fleet_core::model::SessionStateKind::Idle]),
                steer: false,
            },
            None,
        )
        .await
        .unwrap();
    rig.wait(id, "the turn ends", |r| {
        r.last_turn.as_ref().is_some_and(|l| l.turn == turn)
    })
    .await;
}

/// A truncated report the harness already sent, still queued when the
/// park decides, refuses the force: the decision applies every queued
/// harness event first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_truncated_report_refuses_the_park() {
    const MAX: usize = fleet_core::background::MAX_BACKGROUND_TASKS;
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_many(&rig, s.id, MAX).await;
    let all = running_tokens(&rig, s.id).await;
    queue_shown(&rig, s.id, None, Some(all)).await.unwrap();
    let (reached, release) = rig.kernel.sessions.handoff_park_decide_pause().arm(s.id);
    let kernel = Arc::clone(&rig.kernel);
    let id = s.id;
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text("go"))
            .await
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    // The actor holds the park command; the harness reports a 17th task
    // (the same listed 16, cut) before the decision.
    let listed = rig.get(s.id).await.background;
    let sink = rig.log.sinks.lock().last().cloned().unwrap();
    sink.send(fleet_harness::HarnessEvent::BackgroundWork {
        tasks: listed,
        truncated: true,
    })
    .await
    .unwrap();
    let _ = release.send(());
    let refused = sending.await.unwrap().expect_err("refused at the park");
    assert!(
        refused
            .message
            .contains("more background tasks run than fleet can list"),
        "{}",
        refused.message
    );
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE);
    // Nothing of an attempt stays: no park mark, no stopped work.
    let state = row.handoff.unwrap();
    assert!(
        state.applying.is_none() && state.stopped.is_empty(),
        "{state:?}"
    );
    assert_eq!(stored_row(&rig, s.id).handoff.unwrap().applying, None);
}

/// A force without a list is an edit of a pending force: with none to
/// edit it is refused, even with no work running (never a fresh force that
/// brings a handoff back).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_force_without_a_pending_force_is_refused() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let refused = queue_shown(&rig, s.id, None, None)
        .await
        .expect_err("no pending force to edit");
    assert!(
        refused.message.contains("no longer pending"),
        "{}",
        refused.message
    );
    assert!(
        rig.get(s.id)
            .await
            .handoff
            .is_none_or(|h| h.pending.is_none())
    );
}

/// A client's edit of a pending force (a model pick, `covers: None`) that
/// arrives after a cancel is refused, and no force comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edit_after_a_cancel_brings_no_force_back() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    // The client reads a pending force (no work runs, so it names none).
    queue_shown(&rig, s.id, None, Some(Vec::new()))
        .await
        .unwrap();
    // A cancel lands before the client's edit.
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            s.id,
            HandoffChange::Cancel,
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    let refused = queue_shown(&rig, s.id, Some("opus"), None)
        .await
        .expect_err("the force it edits is gone");
    assert!(
        refused.message.contains("no longer pending"),
        "{}",
        refused.message
    );
    assert!(
        rig.get(s.id)
            .await
            .handoff
            .is_none_or(|h| h.pending.is_none()),
        "no force comes back"
    );
}

/// A full report's tasks are all named in the refusal, so a person who
/// names every token it lists covers all the work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_names_every_task_of_a_full_report() {
    const MAX: usize = fleet_core::background::MAX_BACKGROUND_TASKS;
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_many(&rig, s.id, MAX).await;
    let refused = queue_shown(&rig, s.id, None, Some(Vec::new()))
        .await
        .expect_err("names nothing");
    let listed = listed_tokens(&refused.message);
    assert_eq!(listed.len(), MAX, "{}", refused.message);
    let named = queue_shown(&rig, s.id, None, Some(listed)).await.unwrap();
    assert_eq!(named.handoff.unwrap().pending.unwrap().covers.len(), MAX);
}

/// More work runs than fleet can list (a report keeps
/// `MAX_BACKGROUND_TASKS`): a force that names every listed task is still
/// refused, at the queue and at the park, since a park stops all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_force_is_refused_while_more_work_runs_than_is_listed() {
    const MAX: usize = fleet_core::background::MAX_BACKGROUND_TASKS;
    const TRUNCATED: &str = "more background tasks run than fleet can list; stop some or wait";
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_many(&rig, s.id, MAX + 1).await;
    rig.wait(s.id, "the work runs", |r| r.background.len() == MAX)
        .await;
    let shown = running_tokens(&rig, s.id).await;
    assert_eq!(shown.len(), MAX);
    let refused = queue_shown(&rig, s.id, None, Some(shown))
        .await
        .expect_err("a task nobody was shown would stop");
    assert!(refused.message.contains(TRUNCATED), "{}", refused.message);
    assert!(
        rig.get(s.id)
            .await
            .handoff
            .is_none_or(|h| h.pending.is_none())
    );

    // At the park: the force named all `MAX` tasks while every task was
    // listed; one more then starts, and the list (the oldest kept) still
    // shows only the named ones.
    let rig = self::rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_many(&rig, s.id, MAX).await;
    rig.wait(s.id, "the work runs", |r| r.background.len() == MAX)
        .await;
    let all = running_tokens(&rig, s.id).await;
    queue_shown(&rig, s.id, None, Some(all.clone()))
        .await
        .unwrap();
    start_many(&rig, s.id, 1).await;
    assert_eq!(
        running_tokens(&rig, s.id).await,
        all,
        "the list is unchanged"
    );
    let at_park = rig.turn(s.id, "go").await.expect_err("refused at the park");
    assert!(at_park.message.contains(TRUNCATED), "{}", at_park.message);
    assert_eq!(rig.get(s.id).await.harness, FAKE);
}

/// Every change of the pending handoff bumps the record's revision, which a
/// client uses to drop a row that arrives late.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_handoff_edit_bumps_the_revision() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let rev = |row: &Session| row.handoff.as_ref().map_or(0, |h| h.rev);
    let queued = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let edited = rig
        .queue(s.id, CLAUDE, Some("opus-test"), false)
        .await
        .unwrap();
    let cancelled = rig.queue(s.id, FAKE, None, false).await.unwrap();
    assert!(rev(&queued) < rev(&edited) && rev(&edited) < rev(&cancelled));
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let before = rev(&rig.get(s.id).await);
    rig.turn(s.id, "go").await.unwrap();
    assert!(
        rev(&rig.get(s.id).await) > before,
        "the commit bumps it too"
    );
}

/// The person's accept covers exactly the tasks the dialog showed: a task
/// not among them (it started while they decided) refuses the request, and
/// a task that starts after the accept refuses the park.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_force_covers_exactly_the_tasks_shown() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let refused = queue_shown(&rig, s.id, None, Some(Vec::new()))
        .await
        .expect_err("a task the person was not shown");
    assert!(refused.message.contains("background task"), "{refused:?}");
    let shown: Vec<_> = rig
        .get(s.id)
        .await
        .background
        .iter()
        .filter_map(|t| t.token)
        .collect();
    queue_shown(&rig, s.id, None, Some(shown)).await.unwrap();
    start_work(&rig, s.id, 2).await;
    let at_park = rig.turn(s.id, "go").await.expect_err("not covered");
    assert!(at_park.message.contains("background task"), "{at_park:?}");
    assert_eq!(rig.get(s.id).await.harness, FAKE);
}

/// An edit of the pending model keeps the snapshot the person accepted: a
/// task started since is not covered, so the edit is refused until the
/// person accepts again, and the park refuses too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_model_edit_keeps_the_force_snapshot() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let shown = running_tokens(&rig, s.id).await;
    let accepted = queue_shown(&rig, s.id, None, Some(shown)).await.unwrap();
    let kept = accepted.handoff.unwrap().pending.unwrap().covers;
    start_work(&rig, s.id, 2).await;
    // The GUI's model edit sends the kept snapshot, which does not cover the
    // new task: it is refused, and the person must accept again.
    let refused = queue_shown(&rig, s.id, Some("opus-test"), Some(kept))
        .await
        .expect_err("new work needs a new yes");
    assert!(refused.message.contains("background task"), "{refused:?}");
    let pending = rig.get(s.id).await.handoff.unwrap().pending.unwrap();
    assert_eq!((pending.covers.len(), pending.model), (1, None));
    let at_park = rig.turn(s.id, "go").await.expect_err("not covered");
    assert!(at_park.message.contains("background task"), "{at_park:?}");
}

fn switch_guard(deny: &Arc<AtomicBool>) -> fleet_daemon::reach::SendGuard {
    let deny = Arc::clone(deny);
    Arc::new(move || {
        let deny = deny.load(Ordering::SeqCst);
        Box::pin(async move {
            if deny {
                Err(ServiceError::new(
                    fleet_protocol::ErrorCode::Unauthorized,
                    "no reach",
                ))
            } else {
                Ok(())
            }
        })
    })
}

/// A handoff edit checks the caller's reach where the row changes: a caller
/// without it changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_edit_rechecks_reach_where_the_row_changes() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let deny = Arc::new(AtomicBool::new(true));
    let refused = rig
        .kernel
        .sessions
        .queue_handoff_as(
            (false, false),
            s.id,
            HandoffChange::Queue {
                harness: CLAUDE,
                force: false,
                covers: None,
            },
            Change::Keep,
            Change::Keep,
            Some(switch_guard(&deny)),
        )
        .await
        .expect_err("no reach");
    assert_eq!(refused.code, fleet_protocol::ErrorCode::Unauthorized);
    assert!(
        rig.get(s.id)
            .await
            .handoff
            .is_none_or(|h| h.pending.is_none())
    );
}

/// The sender's reach is checked again right before the park: a sender that
/// lost it while the send waited parks nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_park_rechecks_the_senders_reach() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let deny = Arc::new(AtomicBool::new(false));
    let (reached, release) = rig.kernel.sessions.handoff_park_pause().arm(s.id);
    let kernel = Arc::clone(&rig.kernel);
    let guard = switch_guard(&deny);
    let id = s.id;
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn_with_options(
                &RequestCtx::internal(),
                id,
                TurnInput::text("go"),
                fleet_core::model::SendOptions::default(),
                Some(guard),
            )
            .await
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    deny.store(true, Ordering::SeqCst);
    let _ = release.send(());
    let refused = sending.await.unwrap().expect_err("reach lost");
    assert!(refused.not_sent, "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(
        (row.harness, row.state),
        (FAKE, SessionState::Idle),
        "not parked"
    );
    assert!(rig.opens_of(HarnessKind::Claude).is_empty());
}

/// A first turn the target refuses keeps the stopped work for the context
/// it carries again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_first_turn_keeps_the_stopped_work_in_the_context() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("refused");
    rig.turn(s.id, "again").await.unwrap();
    let context = rig.last_input(HarnessKind::Claude).content[0].clone();
    assert!(
        text(&context).contains("1 background tasks (1 shell)"),
        "{}",
        text(&context)
    );
}

/// A forced handoff whose target does not open records the work its park
/// stopped in the failed transition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_forced_handoff_lists_the_stopped_work() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    rig.claude_fails.store(true, Ordering::Relaxed);
    let refused = rig.turn(s.id, "go").await.expect_err("did not open");
    // The caller gets the fixed code's words, never the harness's own text.
    assert_eq!(
        refused.message, "the harness handoff did not apply: the new harness did not open",
        "{refused:?}"
    );
    let items = rig.items(s.id).await;
    let (_, t) = transitions(&items).pop().unwrap();
    assert!(matches!(t.outcome, TransitionOutcome::Failed { .. }));
    assert_eq!(t.impacted.len(), 1, "{t:?}");
}

/// A stopped session whose harness cannot resume still takes the person's
/// message that applies a pending handoff: the target opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_session_hands_off_without_resuming_the_old_harness() {
    let rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.stop(s.id).await.unwrap();
    rig.wait(s.id, "stopped", |r| r.state == SessionState::Stopped)
        .await;
    rig.turn(s.id, "go").await.unwrap();
    assert_eq!(rig.get(s.id).await.harness, CLAUDE);
}

#[tokio::test]
async fn cold_send_keeps_handoff_pending_when_the_source_checkpoint_is_unreconciled() {
    let mut rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "before the first handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "on the outgoing harness").await.unwrap();
    assert_eq!(rig.get(id).await.harness, CLAUDE);
    let codex = HarnessRef::new(HarnessKind::Codex);
    rig.queue(id, codex.clone(), None, false).await.unwrap();
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::BeginHistory(id, None))
        .await
        .unwrap();
    rig.crash_at(id, |_| {}).await;
    assert_eq!(
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_checkpoint(conn, id))
            .await
            .unwrap(),
        Some(None)
    );
    let mut events = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .unwrap();
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let (ended, release) = sessions.turn_idle_pause().arm(id);
    sessions
        .send_turn(&ctx, id, TurnInput::text("send on the current harness"))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, ended).await.unwrap().unwrap();
    let row = rig.get(id).await;
    assert_eq!(row.harness, CLAUDE);
    let handoff = row.handoff.unwrap();
    assert_eq!(handoff.pending.unwrap().harness, codex);
    assert!(handoff.applying.is_none());
    assert!(rig.opens_of(codex.kind).is_empty());
    wait_for_handoff_checkpoint_notice(&mut events).await;
    release.send(()).unwrap();
    sessions
        .send_turn(
            &ctx,
            id,
            TurnInput::text("apply the pending handoff after a clean turn"),
        )
        .await
        .unwrap();
    assert_eq!(rig.get(id).await.harness, codex);
}

async fn wait_for_handoff_checkpoint_notice(events: &mut fleet_daemon::bus::Subscription) {
    tokio::time::timeout(WAIT, async {
        while let Some(delivery) = events.next().await {
            if let fleet_daemon::bus::Delivery::Event(event) = delivery
                && let fleet_protocol::EventBody::Session { event, .. } = &*event.body
                && let fleet_core::EventKind::Notice { notice } = &event.kind
                && notice.code == "handoff_checkpoint_pending"
            {
                return;
            }
        }
        panic!("the notice stream closed");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn live_handoff_defers_before_marking_or_parking_the_source() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "before the first handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "on the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    sessions.park(id).await.unwrap();
    sessions
        .resume(
            &RequestCtx::internal(),
            id,
            fleet_protocol::request::StopScope::Session,
        )
        .await
        .unwrap();
    let codex = HarnessRef::new(HarnessKind::Codex);
    rig.queue(id, codex.clone(), None, false).await.unwrap();
    let mut events = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .unwrap();
    let (parking, release) = sessions.handoff_park_pause().arm(id);
    let (sent, ()) = tokio::join!(rig.turn(id, "do not park the source"), async {
        tokio::time::timeout(WAIT, parking).await.unwrap().unwrap();
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::BeginHistory(id, None))
            .await
            .unwrap();
        release.send(()).unwrap();
    });
    let turn = sent.unwrap();
    // `turn` returns once the live row names this turn as its last one; the
    // state leaves `Running` only after the turn's history-end writes.
    let row = rig
        .wait(id, "the turn leaves Running", |s| {
            s.state != SessionState::Running { turn }
        })
        .await;
    assert_eq!(row.state, SessionState::Idle);
    assert_eq!(row.harness, CLAUDE);
    let handoff = row.handoff.unwrap();
    assert_eq!(handoff.pending.unwrap().harness, codex);
    assert!(handoff.applying.is_none());
    assert!(rig.opens_of(codex.kind).is_empty());
    wait_for_handoff_checkpoint_notice(&mut events).await;
}

#[tokio::test]
async fn live_send_defers_handoff_when_checkpoint_lookup_fails() {
    assert_handoff_lookup_failure_defers("live preflight").await;
}

#[tokio::test]
async fn live_park_defers_handoff_when_checkpoint_lookup_fails() {
    assert_handoff_lookup_failure_defers("live park").await;
}

#[tokio::test]
async fn cold_send_defers_handoff_when_checkpoint_lookup_fails() {
    assert_handoff_lookup_failure_defers("cold").await;
}

async fn assert_handoff_lookup_failure_defers(site: &str) {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "before the first handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "on the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    if site == "cold" {
        sessions.park(id).await.unwrap();
    }
    let codex = HarnessRef::new(HarnessKind::Codex);
    rig.queue(id, codex.clone(), None, false).await.unwrap();
    let mut events = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .unwrap();
    let sent = if site == "live park" {
        let (parking, release) = sessions.handoff_park_pause().arm(id);
        let (sent, ()) = tokio::join!(rig.turn(id, site), async {
            tokio::time::timeout(WAIT, parking).await.unwrap().unwrap();
            sessions.fail_next_handoff_checkpoint_lookup();
            release.send(()).unwrap();
        });
        sent
    } else {
        sessions.fail_next_handoff_checkpoint_lookup();
        rig.turn(id, site).await
    };
    sent.unwrap_or_else(|error| panic!("{site}: {error}"));
    let row = rig.get(id).await;
    assert_eq!(row.harness, CLAUDE, "{site}");
    assert_eq!(
        row.handoff.unwrap().pending.unwrap().harness,
        codex,
        "{site}"
    );
    assert!(rig.opens_of(codex.kind).is_empty(), "{site}");
    wait_for_handoff_checkpoint_notice(&mut events).await;
}

#[tokio::test]
async fn adapter_unconfirmed_park_records_the_causal_checkpoint() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "before handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "on the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch(
        "CREATE TRIGGER reject_closing_turn BEFORE UPDATE ON turns WHEN NEW.ended_at IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'synthetic failed end write'); END;",
    ).unwrap();
    let turn = rig.turn(id, "keep this checkpoint open").await.unwrap();
    rig.log.unconfirmed_close.store(true, Ordering::Release);
    assert!(
        tokio::time::timeout(WAIT, sessions.park(id))
            .await
            .unwrap()
            .is_err()
    );
    let row = rig.get(id).await;
    assert!(matches!(row.state, SessionState::Failed { .. }));
    let attribution = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            use rusqlite::OptionalExtension as _;
            Ok(conn
                .query_row(
                    "SELECT turn_id FROM session_dispatch_failure WHERE session_id = ?1",
                    [id.as_uuid()],
                    |row| Ok(TurnId::from_uuid(row.get(0)?)),
                )
                .optional()?)
        })
        .await
        .unwrap();
    assert_eq!(attribution, Some(turn));
}

#[tokio::test]
async fn handoff_after_exit_reconciles_a_failed_native_end_write() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "before the first handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "on the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    sessions.park(id).await.unwrap();
    sessions
        .resume(&ctx, id, fleet_protocol::request::StopScope::Session)
        .await
        .unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch("CREATE TRIGGER reject_native_end BEFORE UPDATE ON turns WHEN NEW.ended_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'synthetic end write failure'); END;").unwrap();
    let (ended, release_end) = sessions.turn_idle_pause().arm(id);
    let (sent, failed_turn) = tokio::time::timeout(WAIT, async {
        tokio::join!(
            sessions.send_turn(&ctx, id, TurnInput::text("end to store")),
            async {
                ended.await.unwrap();
                let (pending, end) = rig
                    .kernel
                    .deps
                    .store
                    .read(move |conn| {
                        let pending = fleet_store::forks::pending_dispatch(conn, id)?.unwrap();
                        Ok((pending, fleet_store::turns::get(conn, id, pending.turn)?))
                    })
                    .await
                    .unwrap();
                assert!(!pending.process_exited);
                assert_eq!(end.unwrap().ended_at, None);
                release_end.send(()).unwrap();
                pending.turn
            }
        )
    })
    .await
    .unwrap();
    let turn = sent.unwrap();
    assert_eq!(turn, failed_turn);
    let read = || {
        rig.kernel.deps.store.read(move |conn| {
            Ok((
                fleet_store::forks::pending_dispatch(conn, id)?,
                fleet_store::turns::get(conn, id, turn)?,
            ))
        })
    };
    let codex = HarnessRef::new(HarnessKind::Codex);
    rig.queue(id, codex.clone(), None, false).await.unwrap();
    sqlite
        .execute_batch("DROP TRIGGER reject_native_end")
        .unwrap();
    let (done, release) = sessions.turn_idle_pause().arm(id);
    let (next, failed_class) = tokio::join!(
        rig.turn(id, "finish another turn before teardown"),
        async {
            tokio::time::timeout(WAIT, done).await.unwrap().unwrap();
            let evidence = rig.kernel.deps.store.read(move |conn| {
            use rusqlite::OptionalExtension as _;
            Ok(conn.query_row(
                "SELECT write_failed FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2",
                rusqlite::params![id.as_bytes(), turn.as_bytes()],
                |row| row.get::<_, u32>(0),
            ).optional()?)
        }).await.unwrap();
            release.send(()).unwrap();
            evidence
        }
    );
    assert_ne!(next.unwrap(), turn);
    assert_eq!(
        failed_class,
        Some(2),
        "the older end-write failure is still recoverable"
    );
    rig.log
        .confirmed_history_exit
        .store(true, Ordering::Release);
    let (proved, reconcile) = sessions.checkpoint_proof_pause().arm(id);
    let (parked, ()) = tokio::join!(sessions.park(id), async {
        tokio::time::timeout(WAIT, proved).await.unwrap().unwrap();
        let (pending, end) = read().await.unwrap();
        assert!(pending.unwrap().process_exited);
        assert!(matches!(
            end.unwrap().native_end,
            Some(fleet_store::NativeTurnEnd::Native { .. })
        ));
        reconcile.send(()).unwrap();
    });
    parked.unwrap();
    assert!(
        !rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_pending(conn, id))
            .await
            .unwrap()
    );
    assert_eq!(
        rig.get(id).await.handoff.unwrap().pending.unwrap().harness,
        codex
    );
    rig.turn(id, "apply the pending handoff").await.unwrap();
    assert_eq!(rig.get(id).await.harness, codex);
}

#[tokio::test]
async fn handoff_after_reopen_uses_proven_exit_for_the_turnless_marker() {
    handoff_after_reopen_uses_proven_exit(false).await;
}

#[tokio::test]
async fn handoff_after_failed_process_binding_uses_the_opening_nonce() {
    handoff_after_reopen_uses_proven_exit(true).await;
}

async fn handoff_after_reopen_uses_proven_exit(reject_binding: bool) {
    let rig = rig().await;
    rig.log.report_history_pid.store(true, Ordering::Release);
    let id = rig.create().await.id;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "use the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    sessions.park(id).await.unwrap();

    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    reject_reopen_marker(&sqlite);
    if reject_binding {
        sqlite
            .execute_batch(
                "CREATE TRIGGER reject_process_binding BEFORE UPDATE OF process_pid \
             ON session_history_pending WHEN NEW.process_pid IS NOT NULL \
             BEGIN SELECT RAISE(ABORT, 'synthetic process binding failure'); END;",
            )
            .unwrap();
    }
    let ctx = RequestCtx::internal();
    let codex = HarnessRef::new(HarnessKind::Codex);
    rig.queue(id, codex.clone(), None, false).await.unwrap();
    sessions
        .resume(&ctx, id, fleet_protocol::request::StopScope::Session)
        .await
        .unwrap();
    let store = &rig.kernel.deps.store;
    assert!(!turnless_exit_proven(store, id).await);
    rig.log
        .confirmed_history_exit
        .store(true, Ordering::Release);
    tokio::time::timeout(WAIT, sessions.park(id))
        .await
        .unwrap()
        .unwrap();
    let proved = turnless_exit_proven(store, id).await;
    rig.turn(id, "apply the pending handoff").await.unwrap();
    assert_eq!(rig.get(id).await.harness, codex);
    assert!(
        proved,
        "the outgoing actor proved exit for the turnless marker"
    );
}

#[tokio::test]
async fn close_reports_an_unmatched_turnless_exit_proof() {
    let rig = rig().await;
    rig.log.report_history_pid.store(true, Ordering::Release);
    let id = rig.create().await.id;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "use the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    sessions.park(id).await.unwrap();

    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    reject_reopen_marker(&sqlite);
    sessions
        .resume(
            &RequestCtx::internal(),
            id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap();
    rig.log
        .confirmed_history_exit
        .store(true, Ordering::Release);
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *rig.log.history_exit_gate.lock() = Some((entered, released));
    let (result, ()) = tokio::join!(sessions.park(id), async {
        tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
        assert_eq!(
            sqlite
                .execute(
                    "UPDATE session_history_pending SET process_start_time = zeroblob(8) \
             WHERE session_id = ?1 AND turn_id IS NULL AND process_pid IS NOT NULL",
                    [id.as_bytes()],
                )
                .unwrap(),
            1
        );
        release.send(()).unwrap();
    });
    let error = result.expect_err("an unmatched proof must not acknowledge the close");
    assert!(error.message.contains("exit proof"), "{error:?}");
    assert!(!turnless_exit_proven(&rig.kernel.deps.store, id).await);
}

// A park reports a refused turnless exit proof, and the next send resumes the parked session.
#[tokio::test]
async fn park_with_a_refused_turnless_exit_proof_keeps_the_session_resumable() {
    park_with_a_refused_turnless_exit_proof(false, false).await;
}

// A park with a refused turnless exit proof settles the turn checkpoint.
#[tokio::test]
async fn park_with_a_refused_turnless_exit_proof_settles_the_turn_checkpoint() {
    assert_eq!(
        park_with_a_refused_turnless_exit_proof(true, false).await,
        None
    );
}

// A park whose turnless exit proof fails until the store recovers settles the turn and the marker.
#[tokio::test]
async fn park_with_a_transient_turnless_exit_proof_settles_the_turn_and_the_marker() {
    assert_eq!(
        park_with_a_refused_turnless_exit_proof(true, true).await,
        None
    );
}

// An exit inside a handoff close counts the proof budget from the close start: one inline try.
#[tokio::test]
async fn an_exit_inside_a_handoff_close_counts_the_proof_budget_from_the_close_start() {
    let rig = rig().await;
    let (sqlite, source) = bound_marker_source(&rig).await;
    let sessions = &rig.kernel.sessions;
    let id = rig.create().await.id;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "use the outgoing harness").await.unwrap();
    rig.queue(id, FAKE, None, false).await.unwrap();
    let (reached, release) = sessions.handoff_final_drain_pause().arm(id);
    let sending = send_guarded(&rig, id, TurnInput::text("go"), None);
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    copy_marker_with_a_failing_proof(&sqlite, source, id);
    let (second_try, release_second) = sessions.checkpoint_retry_pause().arm(id);
    let sink = rig.log.sinks.lock().last().unwrap().clone();
    sink.send(fleet_harness::HarnessEvent::Exited { error: None })
        .await
        .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    tokio::time::resume();
    release.send(()).unwrap();
    // A second inline try waits at the retry pause.
    let one_try = tokio::select! {
        result = tokio::time::timeout(WAIT, sending) => { result.unwrap().unwrap().ok(); true }
        _ = second_try => false,
    };
    let _ = release_second.send(());
    assert!(one_try, "the proof made a second inline try");
}

/// The last look before a handoff parks also finds an end that waits beside the
/// stream, so nothing closes an agent that already ended.
#[tokio::test]
async fn a_handoff_finds_the_end_beside_the_stream() {
    let rig = rig().await;
    let sessions = &rig.kernel.sessions;
    let id = rig.create().await.id;
    rig.turn(id, "before the handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    let (reached, release) = sessions.handoff_final_drain_pause().arm(id);
    let sending = send_guarded(&rig, id, TurnInput::text("go"), None);
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    let sink = rig.log.sinks.lock().last().unwrap().clone();
    sink.end(Some(fleet_harness::HarnessEvent::Exited {
        error: Some("synthetic agent exit".into()),
    }));
    release.send(()).unwrap();
    let sent = tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    let refused = sent.unwrap_err();
    let reason = "the agent stopped before the handoff could park it";
    assert!(refused.message.contains(reason), "{refused:?}");
    rig.wait(id, "parked", |row| row.state == SessionState::Parked)
        .await;
    assert_eq!(rig.opens_of(HarnessKind::Claude).len(), 0);
}

/// A handoff needs a clean park of the old agent, also of an ACP agent.
#[tokio::test]
async fn an_acp_handoff_park_with_an_error_fails() {
    let rig = rig().await;
    let sessions = &rig.kernel.sessions;
    let mut request = create_req(rig.cwd.path());
    request.harness = HarnessRef::new(HarnessKind::Acp);
    let ctx = RequestCtx::internal();
    let id = sessions.create(&ctx, request).await.unwrap().id;
    rig.turn(id, "before the handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.log.unconfirmed_close.store(true, Ordering::Release);
    rig.turn(id, "go").await.unwrap_err();
    let reason = "the old harness did not park for the harness handoff".into();
    assert_eq!(rig.get(id).await.state, SessionState::Failed { reason });
    assert_eq!(rig.opens_of(HarnessKind::Claude).len(), 0);
}

// An exit with no close starts the proof budget after the process exit wait: two inline tries.
#[tokio::test]
async fn an_exit_with_no_close_starts_the_proof_budget_after_the_exit_wait() {
    let rig = rig().await;
    let (sqlite, id) = claude_session_with_a_failing_marker_proof(&rig).await;
    let (second_try, release_second) = rig.kernel.sessions.checkpoint_retry_pause().arm(id);
    // The terminal transition's store write waits on this lock; the live row already shows it.
    // On a failure `sqlite` drops before `rig` (reverse order), which rolls back and frees it.
    sqlite.execute_batch("BEGIN IMMEDIATE").unwrap();
    let sink = rig.log.sinks.lock().last().unwrap().clone();
    sink.send(fleet_harness::HarnessEvent::Exited { error: None })
        .await
        .unwrap();
    rig.wait(id, "parked", |row| row.state == SessionState::Parked)
        .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    tokio::time::resume();
    sqlite.execute_batch("COMMIT").unwrap();
    let second = tokio::time::timeout(WAIT, second_try).await;
    let _ = release_second.send(());
    assert!(second.is_ok(), "the proof made no second inline try");
}

// A refused close leaves no proof budget start: a later exit with no close makes two inline tries.
#[tokio::test]
async fn a_refused_close_leaves_no_proof_budget_start() {
    let rig = rig().await;
    let (_sqlite, id) = claude_session_with_a_failing_marker_proof(&rig).await;
    let sink = rig.log.sinks.lock().last().unwrap().clone();
    sink.send(fleet_harness::HarnessEvent::BackgroundWork {
        tasks: vec![fleet_core::background::BackgroundTask::new(
            "late",
            fleet_core::background::BackgroundKind::Shell,
            "x",
        )],
        truncated: false,
    })
    .await
    .unwrap();
    rig.wait(id, "background work", |row| !row.background.is_empty())
        .await;
    let refused = rig.kernel.sessions.park(id).await;
    assert!(refused.is_err(), "background work refuses the park");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    tokio::time::resume();
    let (second_try, release_second) = rig.kernel.sessions.checkpoint_retry_pause().arm(id);
    sink.send(fleet_harness::HarnessEvent::Exited { error: None })
        .await
        .unwrap();
    let second = tokio::time::timeout(WAIT, second_try).await;
    let _ = release_second.send(());
    assert!(second.is_ok(), "the refused close lowered the inline tries");
}

// A live Claude session whose bound marker proof fails transiently, and a store connection.
async fn claude_session_with_a_failing_marker_proof(
    rig: &Rig,
) -> (rusqlite::Connection, SessionId) {
    let (sqlite, source) = bound_marker_source(rig).await;
    let id = rig.create().await.id;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "use the outgoing harness").await.unwrap();
    copy_marker_with_a_failing_proof(&sqlite, source, id);
    (sqlite, id)
}

// Another session's failed reopen marker gives this process's marker binding.
async fn bound_marker_source(rig: &Rig) -> (rusqlite::Connection, SessionId) {
    rig.log.report_history_pid.store(true, Ordering::Release);
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    let source = rig.create().await.id;
    rig.queue(source, CLAUDE, None, false).await.unwrap();
    rig.turn(source, "use the outgoing harness").await.unwrap();
    rig.kernel.sessions.park(source).await.unwrap();
    reject_reopen_marker(&sqlite);
    rig.turn(source, "bind a failed marker").await.unwrap();
    sqlite
        .execute_batch("DROP TRIGGER reject_reopen_marker;")
        .unwrap();
    rig.log
        .confirmed_history_exit
        .store(true, Ordering::Release);
    (sqlite, source)
}

// Copies the bound marker of `from` to `to`; each marker proof write then fails transiently.
fn copy_marker_with_a_failing_proof(sqlite: &rusqlite::Connection, from: SessionId, to: SessionId) {
    sqlite
        .execute(
            "CREATE TEMP TABLE marker AS SELECT * FROM session_history_pending \
             WHERE session_id = ?1 AND turn_id IS NULL",
            [from.as_bytes()],
        )
        .unwrap();
    sqlite
        .execute("UPDATE temp.marker SET session_id = ?1", [to.as_bytes()])
        .unwrap();
    sqlite.execute_batch("INSERT OR IGNORE INTO main.session_history_pending SELECT * FROM temp.marker; CREATE TRIGGER fail_marker_proof BEFORE UPDATE OF process_exited ON session_history_pending WHEN OLD.turn_id IS NULL BEGIN SELECT json('synthetic proof write failure'); END;").unwrap();
}

// Parks a session whose turnless exit proof is refused (or, when `transient`, fails until a
// trigger is dropped); returns the pending dispatch turn after the park.
async fn park_with_a_refused_turnless_exit_proof(
    drop_before_exit: bool,
    transient: bool,
) -> Option<TurnId> {
    let rig = rig().await;
    rig.log.report_history_pid.store(true, Ordering::Release);
    let id = rig.create().await.id;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "use the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    sessions.park(id).await.unwrap();

    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    reject_reopen_marker(&sqlite);
    sqlite.execute_batch("CREATE TRIGGER reject_native_end BEFORE UPDATE ON turns WHEN NEW.ended_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'synthetic end write failure'); END;").unwrap();
    let (ended, release_end) = sessions.turn_idle_pause().arm(id);
    let (owned, failed) = tokio::join!(rig.turn(id, "own a turn before the park"), async {
        tokio::time::timeout(WAIT, ended).await.unwrap().unwrap();
        let failed = rig.kernel.deps.store.read(move |conn| {
            let pending = fleet_store::forks::pending_dispatch(conn, id)?.unwrap();
            Ok((
                pending.turn,
                pending.process_exited,
                conn.query_row(
                    "SELECT write_failed FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2",
                    rusqlite::params![id.as_bytes(), pending.turn.as_bytes()],
                    |row| row.get::<_, u32>(0),
                )?,
            ))
        });
        let failed = failed.await.unwrap();
        release_end.send(()).unwrap();
        failed
    });
    let owned = owned.unwrap();
    assert!(
        failed.0 == owned && !failed.1 && failed.2 != 0,
        "{failed:?}"
    );
    rig.log
        .confirmed_history_exit
        .store(true, Ordering::Release);
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *rig.log.history_exit_gate.lock() = Some((entered, released));
    let drop_end_trigger = || {
        sqlite
            .execute_batch("DROP TRIGGER reject_native_end;")
            .unwrap();
    };
    if drop_before_exit {
        drop_end_trigger();
    }
    let (result, ()) = tokio::join!(sessions.park(id), async {
        tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
        if transient {
            sqlite.execute_batch("CREATE TRIGGER fail_marker_proof BEFORE UPDATE OF process_exited ON session_history_pending WHEN OLD.turn_id IS NULL BEGIN SELECT json('synthetic proof write failure'); END;").unwrap();
        } else {
            assert_eq!(
                sqlite
                    .execute(
                        "UPDATE session_history_pending SET process_start_time = zeroblob(8) \
             WHERE session_id = ?1 AND turn_id IS NULL AND process_pid IS NOT NULL",
                        [id.as_bytes()],
                    )
                    .unwrap(),
                1
            );
        }
        release.send(()).unwrap();
    });
    if !drop_before_exit {
        drop_end_trigger();
    }
    let proven = || turnless_exit_proven(&rig.kernel.deps.store, id);
    assert!(!proven().await);
    if transient {
        sqlite
            .execute_batch("DROP TRIGGER fail_marker_proof;")
            .unwrap();
        let settled = tokio::time::timeout(WAIT, async {
            while !proven().await {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        assert!(settled.await.is_ok(), "the marker proof retry settles");
    }
    assert_eq!(rig.get(id).await.state, SessionState::Parked);
    let pending = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::forks::pending_dispatch(conn, id))
        .await
        .unwrap()
        .map(|checkpoint| checkpoint.turn);
    let next = rig.turn(id, "resume after the park").await;
    assert!(
        next.is_ok(),
        "the next send after the park ({result:?}): {next:?}"
    );
    assert!(result.is_err(), "the park reports the refused proof");
    pending
}

#[tokio::test]
async fn handoff_waits_for_a_durable_turnless_exit_after_writer_timeout() {
    use fleet_store::{WriteCmd, forks};
    use tokio::sync::oneshot;

    let rig = rig().await;
    rig.log.report_history_pid.store(true, Ordering::Release);
    let id = rig.create().await.id;
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "use the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    sessions.park(id).await.unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    reject_reopen_marker(&sqlite);
    let ctx = RequestCtx::internal();
    let codex = HarnessRef::new(HarnessKind::Codex);
    rig.queue(id, codex.clone(), None, false).await.unwrap();
    sessions
        .resume(&ctx, id, fleet_protocol::StopScope::Session)
        .await
        .unwrap();

    let (exiting, exit_entered) = oneshot::channel();
    let (release_exit, exit_release) = oneshot::channel();
    *rig.log.history_exit_gate.lock() = Some((exiting, exit_release));
    rig.log
        .confirmed_history_exit
        .store(true, Ordering::Release);
    let (retry_entered, release_retry) = sessions.checkpoint_retry_pause().arm(id);
    let mut park = Box::pin(sessions.park(id));
    tokio::select! {
        result = &mut park => panic!("close before exit proof: {result:?}"),
        result = tokio::time::timeout(WAIT, exit_entered) => result.unwrap().unwrap(),
    }

    let store = &rig.kernel.deps.store;
    let (enter_writer, writer_entered) = oneshot::channel();
    let enter_writer = std::sync::Mutex::new(Some(enter_writer));
    let (release_writer, writer_release) = std::sync::mpsc::channel();
    let writer_release = std::sync::Mutex::new(writer_release);
    let writer_store = store.clone();
    let writer = tokio::spawn(async move {
        writer_store
            .write_if(WriteCmd::Batch(Vec::new()), move || {
                enter_writer
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .send(())
                    .unwrap();
                writer_release.lock().unwrap().recv_timeout(WAIT).is_ok()
            })
            .await
    });
    tokio::time::timeout(WAIT, writer_entered)
        .await
        .unwrap()
        .unwrap();
    for _ in 0..store.stats().queue_capacity {
        store.try_write_nowait(WriteCmd::Batch(Vec::new())).unwrap();
    }

    tokio::time::pause();
    release_exit.send(()).unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::select! {
        biased;
        result = &mut park => panic!("close acknowledged before exit proof committed: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(1), retry_entered) => result.unwrap().unwrap(),
    }
    tokio::time::resume();
    release_writer.send(()).unwrap();
    tokio::time::timeout(WAIT, writer)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!turnless_exit_proven(store, id).await);
    assert!(
        store
            .read(move |conn| forks::handoff_history_pending(conn, id))
            .await
            .unwrap()
    );
    release_retry.send(()).unwrap();
    tokio::time::timeout(WAIT, park).await.unwrap().unwrap();
    assert!(turnless_exit_proven(store, id).await);
    rig.turn(id, "apply once proof is durable").await.unwrap();
    assert_eq!(rig.get(id).await.harness, codex);
}

fn reject_reopen_marker(sqlite: &rusqlite::Connection) {
    sqlite.execute_batch("CREATE TRIGGER reject_reopen_marker BEFORE INSERT ON session_history_pending WHEN NEW.turn_id IS NULL AND NEW.write_failed = 0 BEGIN SELECT RAISE(ABORT, 'synthetic checkpoint failure'); END;").unwrap();
}

async fn turnless_exit_proven(store: &fleet_store::Store, id: SessionId) -> bool {
    store.read(move |conn| {
        Ok(conn.query_row(
            "SELECT process_exited FROM session_history_pending WHERE session_id = ?1 AND turn_id IS NULL AND write_failed != 0",
            [id.as_bytes()],
            |row| row.get(0),
        )?)
    }).await.unwrap()
}

#[tokio::test]
async fn acp_replacement_exit_does_not_prove_the_parked_process_exited() {
    use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};

    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let exit_flag = cwd.path().join("exit-on-close");
    let script = r#"
        next=0
        while IFS= read -r line; do
            id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+|"[^"]+").*/\1/p')
            case "$line" in
                *'"initialize"'*)
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"resume":{},"close":{}}}}}\n' "$id" ;;
                *'"session/new"'*)
                    next=$((next + 1))
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"conversation-%s-%s"}}\n' "$id" "$$" "$next" ;;
                *'"session/resume"'*) printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
                *'"session/close"'*)
                    if [ -f "$1" ]; then exit 0; fi
                    printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
            esac
        done
    "#;
    let supervisor = Supervisor::new();
    let mut config = AcpDriverConfig::new().agent(
        AcpAgentConfig::new("checkpoint-fixture", "/bin/sh")
            .args([
                "-c",
                script,
                "checkpoint-fixture",
                exit_flag.to_str().unwrap(),
            ])
            .max_sessions_per_process(2)
            .with_test_request_window(1, 1024),
    );
    config.supervisor = Some(supervisor.clone());
    let driver = Arc::new(AcpDriver::new(config));
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(driver.clone()),
        supervisor,
    )
    .await
    .unwrap();
    let sessions = &kernel.sessions;
    let ctx = RequestCtx::internal();
    let create = || async {
        let mut req = create_req(cwd.path());
        req.harness = HarnessRef::new(HarnessKind::Acp);
        sessions.create(&ctx, req).await.unwrap().id
    };
    let identity = |id| {
        let ids = sessions.harness_identities(id).identities;
        assert_eq!(ids.len(), 1);
        ids[0]
    };
    let id = create().await;
    sessions.park(id).await.unwrap();
    let sqlite = rusqlite::Connection::open(Paths::new(home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    reject_reopen_marker(&sqlite);
    sessions
        .resume(&ctx, id, fleet_protocol::StopScope::Session)
        .await
        .unwrap();
    let owner = identity(id);
    let peer = create().await;
    assert_eq!(identity(peer), owner);
    sessions.park(id).await.unwrap();
    let store = &kernel.deps.store;
    assert!(!turnless_exit_proven(store, id).await);
    sqlite
        .execute_batch("DROP TRIGGER reject_reopen_marker")
        .unwrap();
    sessions
        .resume(&ctx, id, fleet_protocol::StopScope::Session)
        .await
        .unwrap();
    assert_ne!(identity(id), owner);
    std::fs::write(&exit_flag, []).unwrap();
    let stopped = tokio::time::timeout(WAIT, sessions.stop(id)).await.unwrap();
    let error = stopped.unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unavailable);
    assert!(error.message.contains("retry Stop"), "{error:?}");
    assert_eq!(identity(peer), owner);
    assert!(!turnless_exit_proven(store, id).await);
    assert!(
        tokio::time::timeout(WAIT, sessions.stop(peer))
            .await
            .unwrap()
            .is_err()
    );
    tokio::time::timeout(WAIT, async {
        while fleet_proc::process_start_time(owner.pid) == Some(owner.start_time) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    std::fs::remove_file(&exit_flag).unwrap();
    tokio::time::timeout(WAIT, sessions.stop(id))
        .await
        .unwrap()
        .unwrap();
    let state = sessions.get(id).await.unwrap().state;
    assert!(matches!(state, SessionState::Failed { .. }), "{state:?}");
    driver.shutdown().await;
}

#[tokio::test]
async fn handoff_after_crash_repairs_the_exact_end_but_keeps_the_fork_fence() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "before the first handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "on the outgoing harness").await.unwrap();
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let sqlite = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
    sqlite.busy_timeout(WAIT).unwrap();
    sqlite.execute_batch("CREATE TRIGGER reject_end_before_crash BEFORE UPDATE ON turns WHEN NEW.ended_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'synthetic end write failure'); END;").unwrap();
    let (ended, release_end) = sessions.turn_idle_pause().arm(id);
    let (turn, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(
            sessions.send_turn(&ctx, id, TurnInput::text("finish before exit")),
            async {
                ended.await.unwrap();
                release_end.send(()).unwrap();
            }
        )
    })
    .await
    .unwrap();
    let turn = turn.unwrap();
    let codex = HarnessRef::new(HarnessKind::Codex);
    let (proved, reconcile) = sessions.checkpoint_proof_pause().arm(id);
    let image = TempDir::new().unwrap();
    let path = Paths::new(image.path()).db;
    let (parked, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(sessions.park(id), async {
            proved.await.unwrap();
            sqlite
                .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
                .unwrap();
            reconcile.send(()).unwrap();
        })
    })
    .await
    .unwrap();
    parked.unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER reject_end_before_crash")
        .unwrap();
    {
        let store = fleet_store::Store::open(&path, fleet_store::StoreConfig::default()).unwrap();
        let checkpoint = store
            .read(move |conn| fleet_store::forks::pending_dispatch(conn, id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint.turn, turn);
        assert!(!checkpoint.process_exited);
        let proof_targets = store
            .read(move |conn| fleet_store::dispatch_repair::restart_proof_targets(conn, id))
            .await
            .unwrap();
        store
            .write(fleet_store::WriteCmd::Batch(
                proof_targets
                    .into_iter()
                    .map(|stamp| {
                        fleet_store::WriteCmd::ConfirmRestartHistoryExit(
                            stamp,
                            fleet_core::RequestId::new(),
                        )
                    })
                    .collect(),
            ))
            .await
            .unwrap();
    }
    let restarted = open_kernel(
        image.path(),
        &rig.log,
        &rig.claude_fails,
        (rig.fake_resumes, rig.claude_resumes),
    )
    .await;
    let record = restarted.deps.store.read(move |conn| {
        let record = fleet_store::turns::get(conn, id, turn)?.unwrap();
        let complete: bool = conn.query_row("SELECT transcript_complete FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2", rusqlite::params![id.as_bytes(), turn.as_bytes()], |row| row.get(0))?;
        Ok((record, complete))
    }).await.unwrap();
    assert_eq!(
        record.0.outcome,
        Some(fleet_core::event::TurnOutcome::Completed)
    );
    assert!(
        record.1,
        "recovery restores the only missing transcript record"
    );
    assert_eq!(
        restarted.sessions.fork(&ctx, id).await.unwrap_err().code,
        fleet_protocol::ErrorCode::Conflict
    );
    let restarted_rig = Rig {
        kernel: restarted,
        home: image,
        ..rig
    };
    restarted_rig
        .queue(id, codex.clone(), None, false)
        .await
        .unwrap();
    let mut events = restarted_rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .unwrap();
    let next = restarted_rig
        .kernel
        .sessions
        .send_turn(
            &ctx,
            id,
            TurnInput::text("handoff from the recovered transcript"),
        )
        .await
        .unwrap();
    assert_eq!(restarted_rig.get(id).await.harness, codex);
    tokio::time::timeout(WAIT, async {
        loop {
            let Some(delivery) = events.next().await else {
                panic!("the notice stream closed")
            };
            if let fleet_daemon::bus::Delivery::Event(event) = delivery
                && let fleet_protocol::EventBody::Session { event, .. } = &*event.body
            {
                match &event.kind {
                    fleet_core::EventKind::Notice { notice } => {
                        assert_ne!(notice.code, "handoff_transcript_gap");
                    }
                    fleet_core::EventKind::TurnEnded { turn, .. } if *turn == next => return,
                    _ => {}
                }
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handoff_reports_an_incomplete_transcript_after_exit() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.turn(id, "before the first handoff").await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    rig.turn(id, "source conversation").await.unwrap();
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    sessions.park(id).await.unwrap();

    let turn = TurnId::new();
    let store = &rig.kernel.deps.store;
    store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::MarkHistoryWriteFailed(
                id,
                Some(turn),
                fleet_store::HistoryWriteFailure::Transcript,
            ),
            fleet_store::WriteCmd::ConfirmHistoryExit(id, turn),
        ]))
        .await
        .unwrap();
    assert_eq!(
        sessions.fork(&ctx, id).await.unwrap_err().code,
        fleet_protocol::ErrorCode::Conflict
    );
    let codex = HarnessRef::new(HarnessKind::Codex);
    rig.queue(id, codex.clone(), None, false).await.unwrap();
    let mut events = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .unwrap();
    rig.turn(id, "handoff replays Fleet history").await.unwrap();
    assert_eq!(rig.get(id).await.harness, codex);
    tokio::time::timeout(WAIT, async {
        while let Some(delivery) = events.next().await {
            if let fleet_daemon::bus::Delivery::Event(event) = delivery
                && let fleet_protocol::EventBody::Session { event, .. } = &*event.body
                && let fleet_core::EventKind::Notice { notice } = &event.kind
                && notice.code == "handoff_transcript_gap"
            {
                assert!(notice.message.contains(&turn.to_string()));
                return;
            }
        }
        panic!("the notice stream closed");
    })
    .await
    .unwrap();
    assert!(
        store
            .read(move |conn| fleet_store::forks::turn_checkpoint(conn, id, turn))
            .await
            .unwrap()
    );
}

/// A force names the tasks it stops (`covers`): one that names none is
/// refused while work runs, and the refusal lists each task's label and
/// token, so the person confirms by naming them. An edit of the same forced
/// target without `covers` keeps the list it accepted, so newer work
/// refuses it until the person names that task too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_force_that_names_no_tasks_is_refused_while_work_runs() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let refused = queue_shown(&rig, s.id, None, Some(Vec::new()))
        .await
        .expect_err("a force that names no task never stops one");
    let first = running_tokens(&rig, s.id).await;
    assert!(
        refused.message.contains(&format!("(token {})", first[0])),
        "{}",
        refused.message
    );
    assert!(
        rig.get(s.id)
            .await
            .handoff
            .is_none_or(|h| h.pending.is_none())
    );
    let named = queue_shown(&rig, s.id, None, Some(first)).await.unwrap();
    assert_eq!(named.handoff.unwrap().pending.unwrap().covers.len(), 1);
    start_work(&rig, s.id, 2).await;
    let edit = queue_shown(&rig, s.id, Some("opus"), None)
        .await
        .expect_err("the edit keeps the list; the new task is not named");
    assert!(edit.message.contains("--stop <token>"), "{}", edit.message);
    // A new force replaces the list: naming exactly the tokens the refusal
    // listed must cover every running task, not only the new one.
    let listed = listed_tokens(&edit.message);
    let again = queue_shown(&rig, s.id, None, Some(listed)).await.unwrap();
    assert_eq!(again.handoff.unwrap().pending.unwrap().covers.len(), 2);
    rig.turn(s.id, "go").await.unwrap();
    assert_eq!(rig.get(s.id).await.harness, CLAUDE);
}

/// A retarget (another forced target) never takes the earlier list, and
/// the daemon never adds the running tasks: with a task the person was not
/// shown, it is refused until they name that task's token too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retarget_never_widens_the_force() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let shown = running_tokens(&rig, s.id).await;
    queue_shown(&rig, s.id, None, Some(shown.clone()))
        .await
        .unwrap();
    start_work(&rig, s.id, 2).await;
    let retarget = |covers| {
        rig.kernel.sessions.queue_handoff(
            true,
            s.id,
            HandoffChange::Queue {
                harness: CODEX,
                force: true,
                covers,
            },
            Change::Keep,
            Change::Keep,
        )
    };
    // Without a list, a retarget is no edit of a pending force to that
    // target: refused; with an empty list, the work refuses it.
    let bare = retarget(None).await.expect_err("no force to edit");
    assert!(
        bare.message.contains("no longer pending"),
        "{}",
        bare.message
    );
    let unnamed = retarget(Some(Vec::new())).await.expect_err("names nothing");
    assert!(
        unnamed.message.contains("2 background tasks"),
        "{}",
        unnamed.message
    );
    let old = retarget(Some(shown))
        .await
        .expect_err("the new task is not named");
    assert!(old.message.contains("1 background task"), "{}", old.message);
    // Still the first force, unchanged.
    let pending = rig.get(s.id).await.handoff.unwrap().pending.unwrap();
    assert_eq!((pending.harness, pending.covers.len()), (CLAUDE, 1));
    let all = running_tokens(&rig, s.id).await;
    let confirmed = retarget(Some(all)).await.unwrap();
    let pending = confirmed.handoff.unwrap().pending.unwrap();
    assert_eq!((pending.harness, pending.covers.len()), (CODEX, 2));
}

/// The proof that the target took its context (step 8) is published only
/// once stored: when its batch fails twice the actor exits without showing
/// the context as delivered, and after a restart the row still owes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unsaved_context_proof_is_never_published() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.fail_next_handoff_settles(2);
    let kernel = Arc::clone(&rig.kernel);
    let id = s.id;
    let sending = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn_with_options(
                &RequestCtx::internal(),
                id,
                TurnInput::text("go"),
                fleet_core::model::SendOptions::default(),
                None,
            )
            .await
    });
    let start = Instant::now();
    while rig
        .log
        .inputs
        .lock()
        .iter()
        .all(|(k, _)| *k != HarnessKind::Claude)
    {
        assert!(start.elapsed() < WAIT, "the target never took the turn");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Long enough for the settle (and, unfixed, its publish) to land.
    let watch = Instant::now();
    while watch.elapsed() < Duration::from_secs(1) {
        let row = rig.get(s.id).await;
        assert!(
            row.handoff.as_ref().is_some_and(|h| h.due.is_some()),
            "an unsaved proof was published: {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    sending.abort();
    let stored = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&stored);
    rig.crash_at(s.id, move |row| {
        *seen.lock() = Some(row.handoff.as_ref().is_some_and(|h| h.due.is_some()));
    })
    .await;
    assert_eq!(
        *stored.lock(),
        Some(true),
        "the stored row still owes the context"
    );
}

/// A target that fails closed (its commit failed twice) loses the fleet
/// tools granted at its open: no `session_ended` follows that exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_closed_target_loses_its_tool_route() {
    let rig = rig().await;
    rig.log.http_tools.store(true, Ordering::Relaxed);
    let routes = rig.kernel.broker.routes();
    routes.set_endpoint("http://127.0.0.1:1/s/mcp");
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    assert_eq!(routes.len(), 1, "the live harness has its route");
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.fail_next_handoff_commits(2);
    rig.log.slow_close.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("the commit failed");
    // Revoked before the reply, not after the close (up to its timeout).
    assert!(routes.is_empty(), "the target's route outlived the reply");
}

#[tokio::test]
async fn cold_handoff_attachment_preflight_preserves_unsupported() {
    let rig = rig().await;
    let session = rig.create().await;
    rig.turn(session.id, "warm up").await.unwrap();
    rig.queue(session.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.park(session.id).await.unwrap();
    let before = rig.get(session.id).await;
    rig.log.claude_no_attachments.store(true, Ordering::Relaxed);
    let file = rig.home.path().join("synthetic-note.txt");
    std::fs::write(&file, "synthetic note").unwrap();
    let mut input = TurnInput::text("apply handoff");
    input
        .attachments
        .push(fleet_core::attachment::AttachmentRequest::new(&file));
    let refusal = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            session.id,
            input,
            fleet_core::model::SendOptions::default(),
            None,
        )
        .await
        .unwrap_err();
    assert!(refusal.not_sent);
    assert_eq!(refusal.code, fleet_protocol::ErrorCode::Unsupported);
    assert_eq!(
        refusal.message,
        "this session's agent cannot take attached files"
    );
    assert_eq!(rig.get(session.id).await, before);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cold_handoff_attachment_limit_preserves_the_interrupted_row() {
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    let queued = rig.queue(id, CLAUDE, None, false).await.unwrap();
    let mut before = rig.get(id).await;
    let handoff = before.handoff.as_mut().unwrap();
    handoff.applying = queued.handoff.unwrap().pending.map(|pending| pending.id);
    handoff.pending = None;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(before.clone()))
        .await
        .unwrap();

    let mut input = TurnInput::text("send after interrupted handoff");
    for index in 0..11 {
        input
            .attachments
            .push(fleet_core::attachment::AttachmentRequest::new(
                rig.cwd.path().join(format!("synthetic-{index}.txt")),
            ));
    }
    let refusal = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            id,
            input,
            fleet_core::model::SendOptions::default(),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, fleet_protocol::ErrorCode::InvalidRequest);
    assert_eq!(
        refusal.message,
        "11 files attached; a message can carry at most 10"
    );
    assert!(refusal.not_sent);
    assert_eq!(rig.get(id).await, before);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn run3_cold_handoff_send_hides_the_first_read_diagnostic() {
    const DETAIL: &str = "synthetic-unreadable-state";
    let rig = rig().await;
    let id = rig.create().await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    let prior = rig.get(id).await;
    let store = &rig.kernel.deps.store;
    {
        let db = rusqlite::Connection::open(Paths::new(rig.home.path()).db).unwrap();
        db.busy_timeout(WAIT).unwrap();
        assert_eq!(
            db.execute(
                "UPDATE sessions SET data = json_set(data, '$.state.state', ?2) WHERE id = ?1",
                rusqlite::params![id.as_bytes(), DETAIL]
            )
            .unwrap(),
            1
        );
    }
    let diagnostic = store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap_err()
        .to_string();
    let table = "corrupt row: a row in the table `sessions` is unreadable";
    assert_eq!(diagnostic, table);
    let refusal = rig.turn(id, "apply handoff").await.unwrap_err();
    store
        .write(fleet_store::WriteCmd::UpsertSession(prior))
        .await
        .unwrap();
    assert_eq!(refusal.code, fleet_protocol::ErrorCode::Internal);
    assert_eq!(refusal.message, "the session could not be read; retry");
    let shown = format!("{refusal:?}");
    assert!(!shown.contains(DETAIL) && !shown.contains(table));
    assert!(refusal.not_sent);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn run3_cold_handoff_staged_upload_hiding_matches_apply_and_read_errors() {
    use fleet_core::attachment::AttachmentRequest;
    use fleet_core::model::{SendOptions, SessionStateKind};
    use fleet_protocol::ErrorCode;

    let rig = rig().await;
    let id = rig.create().await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    let paths = Paths::new(rig.home.path());
    let store = fleet_daemon::attachments::Attachments::new(&paths);
    let live = store.stage(id, "live.txt".into(), b"hi".to_vec());
    let live = live.await.unwrap();
    let (miss, ctx) = (live.path.with_file_name("gone.txt"), RequestCtx::internal());
    let send = |opts| {
        let inp = TurnInput::text("send").with_attachments([AttachmentRequest::new(&miss)]);
        let s = &rig.kernel.sessions;
        s.send_turn_with_options(&ctx, id, inp, opts, None)
    };
    let e1 = send(SendOptions::default()).await.unwrap_err();
    let msg1 = "an attachment could not be read; check its file and retry";
    assert!(e1.not_sent && e1.code == ErrorCode::InvalidRequest && e1.message == msg1);
    let cond = SendOptions {
        if_state: Some(vec![SessionStateKind::Parked]),
        steer: false,
    };
    let e2 = send(cond).await.unwrap_err();
    let msg2 = "staged upload gone: gone.txt";
    assert!(e2.not_sent && e2.code == ErrorCode::InvalidRequest && e2.message == msg2);
    let prior = rig.get(id).await;
    {
        let db = rusqlite::Connection::open(paths.db).unwrap();
        db.busy_timeout(WAIT).unwrap();
        let sql = "UPDATE sessions SET data = json_set(data, '$.state.state', ?2) WHERE id = ?1";
        let args = rusqlite::params![id.as_bytes(), "bad"];
        assert_eq!(db.execute(sql, args).unwrap(), 1);
    }
    let e3 = send(SendOptions::default()).await.unwrap_err();
    let cmd = fleet_store::WriteCmd::UpsertSession(prior);
    rig.kernel.deps.store.write(cmd).await.unwrap();
    let msg3 = "the session could not be read; retry";
    assert!(e3.not_sent && e3.code == ErrorCode::Internal && e3.message == msg3);
    rig.kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn run3_cold_handoff_send_classifies_cwd_only_directory_errors() {
    use fleet_protocol::ErrorCode;

    let rig = rig().await;
    let id = rig.create().await.id;
    rig.kernel.sessions.park(id).await.unwrap();
    rig.queue(id, CLAUDE, None, false).await.unwrap();
    let mut row = rig.get(id).await;
    assert!(row.worktree_id.is_none());
    let missing = rig.cwd.path().join("synthetic-missing-directory");
    let looping = rig.cwd.path().join("synthetic-looping-directory");
    std::os::unix::fs::symlink(&looping, &looping).unwrap();
    for (cwd, code, message) in [
        (
            missing,
            ErrorCode::Conflict,
            "the working directory no longer exists",
        ),
        (
            looping,
            ErrorCode::Unavailable,
            "the working directory could not be checked; retry",
        ),
    ] {
        row.cwd = cwd;
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(row.clone()))
            .await
            .unwrap();
        let refusal = rig.turn(id, "apply handoff").await.unwrap_err();
        assert_eq!(refusal.code, code);
        assert_eq!(refusal.message, message);
        assert!(refusal.not_sent);
        assert_eq!(rig.get(id).await, row);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cold_handoff_return_preflight_on_resume_hides_the_working_directory() {
    let mut rig = rig().await;
    let session = rig.create().await;
    rig.turn(session.id, "warm up").await.unwrap();
    let queued = rig.queue(session.id, CLAUDE, None, false).await.unwrap();
    let pending = queued.handoff.unwrap().pending.unwrap().id;
    let missing = rig.home.path().join("synthetic-missing-directory");
    rig.crash_at(session.id, |row| {
        row.state = SessionState::Parked;
        row.cwd = missing;
        let state = row.handoff.as_mut().unwrap();
        state.applying = Some(pending);
        state.pending = None;
    })
    .await;
    let mut expected = rig.get(session.id).await;
    let refusal = rig
        .kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            session.id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap_err();
    assert!(refusal.not_sent);
    assert_eq!(refusal.message, "the working directory no longer exists");
    expected.interrupted.as_mut().unwrap().resume_error = Some(refusal.message);
    assert_eq!(rig.get(session.id).await, expected);
    rig.kernel.shutdown().await;
}

/// A turn whose files the target cannot take is refused before the park:
/// the old harness stays live and nothing opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_attachments_are_refused_before_the_park() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.claude_no_attachments.store(true, Ordering::Relaxed);
    let file = rig.home.path().join("note.txt");
    std::fs::write(&file, "x").unwrap();
    let mut input = TurnInput::text("go");
    input
        .attachments
        .push(fleet_core::attachment::AttachmentRequest::new(&file));
    let refused = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            s.id,
            input,
            fleet_core::model::SendOptions::default(),
            None,
        )
        .await
        .expect_err("the target takes no files");
    assert!(refused.not_sent, "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(
        (row.harness, row.state),
        (FAKE, SessionState::Idle),
        "not parked"
    );
    assert!(rig.opens_of(HarnessKind::Claude).is_empty());
}

fn send_guarded(
    rig: &Rig,
    id: SessionId,
    input: TurnInput,
    guard: Option<fleet_daemon::reach::SendGuard>,
) -> tokio::task::JoinHandle<Result<TurnId, ServiceError>> {
    let kernel = Arc::clone(&rig.kernel);
    tokio::spawn(async move {
        kernel
            .sessions
            .send_turn_with_options(
                &RequestCtx::internal(),
                id,
                input,
                fleet_core::model::SendOptions::default(),
                guard,
            )
            .await
    })
}

/// The park checks the sender's reach after it applied the queued harness
/// events: the check sees what the drain applied. Here reach depends on the
/// row (no background work), and the report that changes it is queued
/// while the actor holds the park command; checked before the drain, it
/// would pass and the park would meet the work instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_park_checks_reach_after_the_queued_events() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let opens = rig.log.opens.lock().len();
    let kernel = Arc::clone(&rig.kernel);
    let id = s.id;
    // A live row read (no actor call): safe inside the actor's check.
    let guard: fleet_daemon::reach::SendGuard = Arc::new(move || {
        let kernel = Arc::clone(&kernel);
        Box::pin(async move {
            if kernel.sessions.get(id).await?.background.is_empty() {
                Ok(())
            } else {
                Err(ServiceError::new(
                    fleet_protocol::ErrorCode::Unauthorized,
                    "no reach with background work",
                ))
            }
        })
    });
    let (reached, release) = rig.kernel.sessions.handoff_park_decide_pause().arm(s.id);
    let sending = send_guarded(&rig, s.id, TurnInput::text("go"), Some(guard));
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    let sink = rig.log.sinks.lock().last().cloned().unwrap();
    sink.send(fleet_harness::HarnessEvent::BackgroundWork {
        tasks: vec![fleet_core::background::BackgroundTask::new(
            "late",
            fleet_core::background::BackgroundKind::Shell,
            "x",
        )],
        truncated: false,
    })
    .await
    .unwrap();
    let _ = release.send(());
    let refused = sending.await.unwrap().expect_err("no reach at the park");
    // Refused at the park itself (definitely not sent), not by a later
    // check after the park met the work.
    assert!(refused.not_sent, "{refused:?}");
    assert_eq!(
        refused.code,
        fleet_protocol::ErrorCode::Unauthorized,
        "{refused:?}"
    );
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE);
    assert!(
        row.handoff
            .is_some_and(|h| h.pending.is_some() && h.applying.is_none())
    );
    assert_eq!(
        rig.log.opens.lock().len(),
        opens,
        "nothing parked or opened"
    );
}

/// Reach lost while the park mark is written (after the turn's park
/// checked it) parks nothing: the close checks reach again after its drain,
/// before the harness closes, and clears the mark. Here reach depends on
/// the row: it is gone once the row carries the park mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_close_checks_reach_again_after_the_park_mark() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let opens = rig.log.opens.lock().len();
    let kernel = Arc::clone(&rig.kernel);
    let id = s.id;
    // A live row read (no actor call): safe inside the actor's check.
    let guard: fleet_daemon::reach::SendGuard = Arc::new(move || {
        let kernel = Arc::clone(&kernel);
        Box::pin(async move {
            let marked = kernel
                .sessions
                .get(id)
                .await?
                .handoff
                .is_some_and(|h| h.applying.is_some());
            if marked {
                Err(ServiceError::new(
                    fleet_protocol::ErrorCode::Unauthorized,
                    "no reach after the mark",
                ))
            } else {
                Ok(())
            }
        })
    });
    let refused = send_guarded(&rig, s.id, TurnInput::text("go"), Some(guard))
        .await
        .unwrap()
        .expect_err("no reach at the close");
    assert_eq!(
        refused.code,
        fleet_protocol::ErrorCode::Unauthorized,
        "{refused:?}"
    );
    assert!(refused.not_sent, "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE);
    let state = row.handoff.unwrap();
    assert!(
        state.pending.is_some() && state.applying.is_none(),
        "{state:?}"
    );
    assert_eq!(stored_row(&rig, s.id).handoff.unwrap().applying, None);
    assert_eq!(
        rig.log.opens.lock().len(),
        opens,
        "nothing parked or opened"
    );
}

/// The close's reach verdict holds only for the inputs it read: a mode
/// report that the final drain applies (here queued while the close checks
/// reach) refuses the park, to be tried again, and clears the mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mode_report_in_the_final_drain_refuses_the_park() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let opens = rig.log.opens.lock().len();
    let kernel = Arc::clone(&rig.kernel);
    let sink = rig.log.sinks.lock().last().cloned().unwrap();
    let id = s.id;
    // Allows; once the row has the park mark (the close's check), the
    // harness reports a new mode, which only the final drain can apply.
    let guard: fleet_daemon::reach::SendGuard = Arc::new(move || {
        let kernel = Arc::clone(&kernel);
        let sink = sink.clone();
        Box::pin(async move {
            let marked = kernel
                .sessions
                .get(id)
                .await?
                .handoff
                .is_some_and(|h| h.applying.is_some());
            if marked {
                let _ = sink
                    .send(fleet_harness::HarnessEvent::PermissionMode(
                        fleet_core::model::PermissionMode::AcceptEdits,
                    ))
                    .await;
            }
            Ok(())
        })
    });
    let refused = send_guarded(&rig, s.id, TurnInput::text("go"), Some(guard))
        .await
        .unwrap()
        .expect_err("the mode changed after the reach verdict");
    assert_eq!(
        refused.code,
        fleet_protocol::ErrorCode::Unavailable,
        "{refused:?}"
    );
    assert!(refused.not_sent, "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE);
    let state = row.handoff.unwrap();
    assert!(
        state.pending.is_some() && state.applying.is_none(),
        "{state:?}"
    );
    assert_eq!(stored_row(&rig, s.id).handoff.unwrap().applying, None);
    assert_eq!(
        rig.log.opens.lock().len(),
        opens,
        "nothing parked or opened"
    );
}

/// Two harness tasks whose raw ids differ but cut to one listed id list as
/// one, even with equal run ids: the report is marked truncated, so a force
/// that names the listed token is refused (it would stop the hidden one).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn colliding_task_ids_refuse_a_force() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let long = |tail: &str, run: &str| {
        let mut task = fleet_core::background::BackgroundTask::new(
            format!("{}{tail}", "a".repeat(200)),
            fleet_core::background::BackgroundKind::Shell,
            "x",
        );
        task.run = Some(run.into());
        task
    };
    let sink = rig.log.sinks.lock().last().cloned().unwrap();
    sink.send(fleet_harness::HarnessEvent::BackgroundWork {
        tasks: vec![long("1", "r1"), long("2", "r1")],
        truncated: false,
    })
    .await
    .unwrap();
    rig.wait(s.id, "the work runs", |r| r.background.len() == 1)
        .await;
    let listed = running_tokens(&rig, s.id).await;
    let refused = queue_shown(&rig, s.id, None, Some(listed))
        .await
        .expect_err("a hidden task would stop");
    assert!(
        refused
            .message
            .contains("more background tasks run than fleet can list"),
        "{}",
        refused.message
    );
}

/// A force without `covers` keeps the list of the pending force it read,
/// only if that record is still the pending one at the serialized edit: a
/// cancel in between withdrew the consent, so the force is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_list_is_refused_after_a_cancel_in_between() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let shown = running_tokens(&rig, s.id).await;
    queue_shown(&rig, s.id, None, Some(shown)).await.unwrap();
    let (reached, release) = rig.kernel.sessions.handoff_inherit_pause().arm(s.id);
    let kernel = Arc::clone(&rig.kernel);
    let id = s.id;
    // A model edit of the same forced target, without `covers`.
    let editing = tokio::spawn(async move {
        kernel
            .sessions
            .queue_handoff(
                true,
                id,
                HandoffChange::Queue {
                    harness: CLAUDE,
                    force: true,
                    covers: None,
                },
                Change::Set("opus".into()),
                Change::Keep,
            )
            .await
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            s.id,
            HandoffChange::Cancel,
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    let _ = release.send(());
    let refused = editing
        .await
        .unwrap()
        .expect_err("the consent it kept was withdrawn");
    assert!(
        refused
            .message
            .contains("changed since this request read it"),
        "{}",
        refused.message
    );
    assert!(
        rig.get(s.id)
            .await
            .handoff
            .is_none_or(|h| h.pending.is_none()),
        "no force stays"
    );
}

/// A floor lowered after the close's reach verdict (a sender's sticky
/// floor), with the session's own autonomy unchanged, refuses the park:
/// the close checks the verdict's authority snapshot after its final drain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_floor_lowered_before_the_final_drain_refuses_the_park() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let opens = rig.log.opens.lock().len();
    let autonomy = rig.get(s.id).await.permission_mode;
    let (reached, release) = rig.kernel.sessions.handoff_final_drain_pause().arm(s.id);
    let allow = Arc::new(AtomicBool::new(false));
    let sending = send_guarded(
        &rig,
        s.id,
        TurnInput::text("go"),
        Some(switch_guard(&allow)),
    );
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    rig.kernel.sessions.lower_an_authority_floor();
    let _ = release.send(());
    let refused = sending
        .await
        .unwrap()
        .expect_err("the reach verdict is stale");
    assert_eq!(
        refused.code,
        fleet_protocol::ErrorCode::Unavailable,
        "{refused:?}"
    );
    assert!(refused.not_sent, "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!((row.harness, row.permission_mode), (FAKE, autonomy));
    let state = row.handoff.unwrap();
    assert!(
        state.pending.is_some() && state.applying.is_none(),
        "{state:?}"
    );
    assert_eq!(stored_row(&rig, s.id).handoff.unwrap().applying, None);
    assert_eq!(
        rig.log.opens.lock().len(),
        opens,
        "nothing parked or opened"
    );
}

/// A sender that loses reach while the target opens commits nothing: the
/// row keeps the old harness and the handoff stays queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_handoff_rechecks_reach_at_the_commit() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.kernel.sessions.park(s.id).await.unwrap();
    rig.wait(s.id, "parked", |r| r.state == SessionState::Parked)
        .await;
    let deny = Arc::new(AtomicBool::new(false));
    let (reached, release) = rig.kernel.sessions.handoff_commit_pause().arm(s.id);
    let sending = send_guarded(&rig, s.id, TurnInput::text("go"), Some(switch_guard(&deny)));
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    deny.store(true, Ordering::SeqCst);
    let _ = release.send(());
    let refused = sending.await.unwrap().expect_err("reach lost");
    assert!(refused.not_sent, "{refused:?}");
    let row = rig
        .wait(s.id, "closed", |r| r.state == SessionState::Parked)
        .await;
    assert_eq!(row.harness, FAKE, "nothing committed");
    assert!(
        row.handoff.is_some_and(|h| h.pending.is_some()),
        "still queued"
    );
}

/// The park rechecks the target's attachment support for the handoff it
/// parks for, in the actor's order: a change after the send's check parks
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_park_rechecks_the_targets_attachment_support() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let file = rig.home.path().join("note.txt");
    std::fs::write(&file, "x").unwrap();
    let mut input = TurnInput::text("go");
    input
        .attachments
        .push(fleet_core::attachment::AttachmentRequest::new(&file));
    let (reached, release) = rig.kernel.sessions.handoff_park_pause().arm(s.id);
    let sending = send_guarded(&rig, s.id, input, None);
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    rig.log.claude_no_attachments.store(true, Ordering::Relaxed);
    let _ = release.send(());
    let refused = sending
        .await
        .unwrap()
        .expect_err("the target takes no files now");
    assert!(refused.not_sent, "{refused:?}");
    let row = rig.get(s.id).await;
    assert_eq!(
        (row.harness, row.state),
        (FAKE, SessionState::Idle),
        "not parked"
    );
    assert!(rig.opens_of(HarnessKind::Claude).is_empty());
}

/// A forced park's notice names the stopped work as the transition does,
/// never by its description.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forced_park_notice_has_no_task_description() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .expect("subscribe");
    rig.turn(s.id, "go").await.unwrap();
    let mut notices = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_millis(300), sub.next()).await
    {
        if let fleet_daemon::bus::Delivery::Event(j) = delivery
            && let fleet_protocol::EventBody::Session { event, .. } = &*j.body
            && let fleet_core::EventKind::Notice { notice } = &event.kind
            && notice.code == "background_work_ended"
        {
            notices.push(notice.message.clone());
        }
    }
    assert!(!notices.is_empty(), "the park says the work stopped");
    for message in &notices {
        assert!(!message.contains("job-1"), "{message}");
        assert!(message.contains("shell bg-1"), "{message}");
    }
}

/// A handoff edit the store refused never stays live: the next send does
/// not apply a handoff the caller was told failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_edit_the_store_refused_never_stays_live() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.kernel.sessions.fail_next_handoff_edit();
    rig.queue(s.id, CLAUDE, None, false)
        .await
        .expect_err("the write failed");
    assert!(
        rig.get(s.id)
            .await
            .handoff
            .is_none_or(|h| h.pending.is_none())
    );
    rig.turn(s.id, "go").await.unwrap();
    assert_eq!(rig.get(s.id).await.harness, FAKE);
}

/// After a restart the owed context still names the work the handoff
/// stopped: it comes from the stored transition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_the_stopped_work_in_the_owed_context() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("refused");
    rig.crash_at(s.id, |_| {}).await;
    rig.turn(s.id, "again").await.unwrap();
    let context = rig.last_input(HarnessKind::Claude).content[0].clone();
    assert!(
        text(&context).contains("1 background tasks (1 shell)"),
        "{}",
        text(&context)
    );
}

/// A forced apply whose context cannot be built records a failed
/// transition that still lists the work its park stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_context_build_keeps_the_stopped_work() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    rig.kernel.sessions.fail_next_handoff_context();
    rig.turn(s.id, "go").await.expect_err("no context");
    let items = rig.items(s.id).await;
    let (_, t) = transitions(&items).pop().unwrap();
    assert!(
        matches!(t.outcome, TransitionOutcome::Failed { .. }),
        "{t:?}"
    );
    assert_eq!(t.impacted.len(), 1, "{t:?}");
}

/// A sender refused at the commit leaves the stored row with the work its
/// park stopped: the next apply still lists it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_keeps_the_stopped_work_for_the_next_apply() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    let deny = Arc::new(AtomicBool::new(false));
    let (reached, release) = rig.kernel.sessions.handoff_commit_pause().arm(s.id);
    let sending = send_guarded(&rig, s.id, TurnInput::text("go"), Some(switch_guard(&deny)));
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    deny.store(true, Ordering::SeqCst);
    let _ = release.send(());
    sending.await.unwrap().expect_err("reach lost");
    rig.wait(s.id, "closed", |r| r.state == SessionState::Parked)
        .await;
    rig.turn(s.id, "go again").await.unwrap();
    let items = rig.items(s.id).await;
    let (_, t) = transitions(&items).pop().unwrap();
    assert_eq!(t.outcome, TransitionOutcome::Applied, "{t:?}");
    assert_eq!(t.impacted.len(), 1, "{t:?}");
}

/// While a cold handoff's target opens, the store marks the apply and reads
/// show the stored row (the old harness), not the uncommitted target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_handoff_is_marked_and_hidden_until_its_commit() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let pending = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let pending = pending.handoff.unwrap().pending.unwrap().id;
    rig.kernel.sessions.stop(s.id).await.unwrap();
    rig.wait(s.id, "stopped", |r| r.state == SessionState::Stopped)
        .await;
    let (reached, release) = rig.kernel.sessions.handoff_commit_pause().arm(s.id);
    let sending = send_guarded(&rig, s.id, TurnInput::text("go"), None);
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    assert_eq!(
        rig.get(s.id).await.harness,
        FAKE,
        "a read shows the stored row"
    );
    let store = fleet_store::Store::open(
        rig.home.path().join("fleet.db"),
        fleet_store::StoreConfig::default(),
    )
    .unwrap();
    let id = s.id;
    let stored = store
        .read(move |c| {
            Ok::<_, fleet_store::StoreError>(fleet_store::sessions::get(c, id)?.unwrap())
        })
        .await
        .unwrap();
    assert_eq!(
        stored.handoff.and_then(|h| h.applying),
        Some(pending),
        "a crash now leaves an interrupted apply"
    );
    let _ = release.send(());
    sending.await.unwrap().unwrap();
    assert_eq!(rig.get(s.id).await.harness, CLAUDE);
}

/// The way back after a failed apply cancels only that attempt: a handoff
/// queued after it stays queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_way_back_keeps_a_newer_queued_handoff() {
    let rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.claude_fails.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("did not open");
    rig.claude_fails.store(false, Ordering::Relaxed);
    let newer = rig.queue(s.id, CLAUDE, Some("opus"), false).await.unwrap();
    let newer = newer.handoff.unwrap().pending.unwrap().id;
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            s.id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap();
    let row = rig
        .wait(s.id, "back", |r| r.state == SessionState::Idle)
        .await;
    assert_eq!(row.harness, FAKE);
    assert_eq!(
        row.handoff.and_then(|h| h.pending).map(|p| p.id),
        Some(newer)
    );
}

/// An owed context that cannot be read refuses the turn and stays owed: the
/// next turn carries it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreadable_owed_context_refuses_the_turn_and_stays_owed() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("refused");
    rig.kernel.sessions.fail_next_handoff_context();
    let refused = rig
        .turn(s.id, "again")
        .await
        .expect_err("no history, no turn");
    assert!(refused.not_sent, "{refused:?}");
    rig.turn(s.id, "third").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert!(
        text(&input.content[0]).contains("User: the first question"),
        "{input:?}"
    );
}

fn stored_row(rig: &Rig, id: SessionId) -> Session {
    let store = fleet_store::Store::open(
        rig.home.path().join("fleet.db"),
        fleet_store::StoreConfig::default(),
    )
    .unwrap();
    futures::executor::block_on(store.read(move |c| {
        Ok::<_, fleet_store::StoreError>(fleet_store::sessions::get(c, id)?.unwrap())
    }))
    .unwrap()
}

/// An owed context rebuilt for a target that cannot resume carries the full
/// history: the open was fresh, whatever earlier conversation the row lists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owed_context_for_a_fresh_target_has_the_full_history() {
    let mut rig = rig_both(true, false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    let first = rig
        .items(s.id)
        .await
        .into_iter()
        .find(|i| {
            matches!(
                i.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                }
            )
        })
        .unwrap()
        .id;
    rig.crash_at(s.id, move |row| {
        row.handoff
            .get_or_insert_with(Default::default)
            .earlier
            .push(fleet_core::handoff::EarlierConversation {
                harness: CLAUDE,
                native: NativeRef {
                    id: Some("claude-old".into()),
                    ..NativeRef::default()
                },
                endpoint: None,
                left_at: first,
            });
    })
    .await;
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("refused");
    rig.turn(s.id, "again").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert!(
        text(&input.content[0]).contains("User: the first question"),
        "{input:?}"
    );
}

/// While its own apply is in flight (`applying` names it), the pending
/// record is not replaced; a cancel still goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_record_in_apply_is_not_replaced() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.crash_at(s.id, |row| {
        let state = row.handoff.as_mut().unwrap();
        state.applying = state.pending.as_ref().map(|p| p.id);
    })
    .await;
    let refused = rig
        .queue(s.id, CLAUDE, Some("opus"), false)
        .await
        .expect_err("being applied");
    assert!(
        refused.message.contains("being applied"),
        "{}",
        refused.message
    );
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            s.id,
            HandoffChange::Cancel,
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
}

/// A rollback to an old harness that can resume tells the work the
/// interrupted park stopped (kind, short id, start time) in a notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_tells_the_work_the_interrupted_park_stopped() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.crash_at(s.id, |row| {
        let state = row.handoff.as_mut().unwrap();
        state.applying = state.pending.as_ref().map(|p| p.id);
        state.stopped = vec![fleet_core::handoff::StoppedTask {
            id: "bg-1".into(),
            kind: fleet_core::background::BackgroundKind::Shell,
            started_at: fleet_core::Timestamp(0),
        }];
    })
    .await;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::SubscriptionFilter::default(), None)
        .expect("subscribe");
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            s.id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .unwrap();
    let mut told = None;
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_millis(500), sub.next()).await
    {
        if let fleet_daemon::bus::Delivery::Event(j) = delivery
            && let fleet_protocol::EventBody::Session { event, .. } = &*j.body
            && let fleet_core::EventKind::Notice { notice } = &event.kind
            && notice.code == "handoff_interrupted"
        {
            told = Some(notice.message.clone());
        }
    }
    let told = told.expect("a notice names the stopped work");
    assert!(told.contains("shell bg-1"), "{told}");
    let row = rig.get(s.id).await;
    assert!(
        row.handoff
            .is_some_and(|h| h.applying.is_none() && h.stopped.is_empty())
    );
}

/// A stopped target that cannot resume, with its context still owed, opens
/// fresh: never a native resume it would refuse.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owed_target_that_cannot_resume_opens_fresh() {
    let rig = rig_both(true, false).await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("refused");
    rig.kernel.sessions.stop(s.id).await.unwrap();
    rig.wait(s.id, "stopped", |r| r.state == SessionState::Stopped)
        .await;
    assert!(
        rig.get(s.id).await.native.id.is_some(),
        "the stopped row keeps its id"
    );
    rig.turn(s.id, "again").await.unwrap();
    assert_eq!(
        rig.opens_of(HarnessKind::Claude).last().unwrap().resume,
        None
    );
}

/// Until the commit, a session's detail shows neither the target row nor
/// the target's capabilities.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_detail_shows_no_target_capabilities_before_the_commit() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let (reached, release) = rig.kernel.sessions.handoff_commit_pause().arm(s.id);
    let sending = send_guarded(&rig, s.id, TurnInput::text("go"), None);
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    let detail = rig.kernel.sessions.detail(s.id).await.unwrap();
    assert_eq!(detail.session.harness, FAKE);
    assert!(detail.capabilities.is_none(), "{:?}", detail.capabilities);
    let _ = release.send(());
    sending.await.unwrap().unwrap();
}

/// The park stores its mark (and the stopped list) before it closes the old
/// harness: while the close runs, the store already names the apply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_park_mark_is_stored_before_the_close() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let pending = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let pending = pending.handoff.unwrap().pending.unwrap().id;
    rig.log.slow_close.store(true, Ordering::Relaxed);
    let sending = send_guarded(&rig, s.id, TurnInput::text("go"), None);
    let start = Instant::now();
    while !rig.log.closing.load(Ordering::SeqCst) {
        assert!(start.elapsed() < WAIT, "the close never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let stored = stored_row(&rig, s.id);
    assert_eq!(stored.handoff.and_then(|h| h.applying), Some(pending));
    sending.await.unwrap().unwrap();
}

/// A cancelled interrupted attempt keeps its stopped work until a turn
/// tells it: a new queue waits for that, never takes the work as its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_interrupted_attempt_tells_its_work_before_a_new_queue() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.crash_at(s.id, |row| {
        let state = row.handoff.as_mut().unwrap();
        state.applying = state.pending.as_ref().map(|p| p.id);
        state.stopped = vec![fleet_core::handoff::StoppedTask {
            id: "bg-1".into(),
            kind: fleet_core::background::BackgroundKind::Shell,
            started_at: fleet_core::Timestamp(0),
        }];
    })
    .await;
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            s.id,
            HandoffChange::Cancel,
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    let refused = rig
        .queue(s.id, CLAUDE, None, false)
        .await
        .expect_err("the stopped work is not told yet");
    assert!(
        refused.message.contains("send a message first"),
        "{}",
        refused.message
    );
    rig.turn(s.id, "back").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
}

/// A way back that a request started rechecks that sender's reach before
/// its commit: a sender who lost it commits nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_requested_way_back_rechecks_reach_at_the_commit() {
    let rig = rig_with(false).await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.claude_fails.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("did not open");
    let applying = rig.get(s.id).await.handoff.and_then(|h| h.applying);
    assert!(applying.is_some(), "the way back is owed");
    let deny = Arc::new(AtomicBool::new(false));
    let (reached, release) = rig.kernel.sessions.handoff_commit_pause().arm(s.id);
    let sending = send_guarded(
        &rig,
        s.id,
        TurnInput::text("back"),
        Some(switch_guard(&deny)),
    );
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    deny.store(true, Ordering::SeqCst);
    let _ = release.send(());
    let refused = sending.await.unwrap().expect_err("reach lost");
    assert!(refused.not_sent, "{refused:?}");
    let row = rig
        .wait(s.id, "closed", |r| r.state == SessionState::Parked)
        .await;
    assert_eq!(
        row.handoff.and_then(|h| h.applying),
        applying,
        "nothing committed"
    );
}

/// An owed context whose return point is gone refuses the turn and keeps
/// the debt: never a turn without the history it owes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_return_point_refuses_the_turn_and_keeps_the_debt() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.turn(s.id, "go").await.expect_err("refused");
    rig.crash_at(s.id, |row| {
        let native = row.native.clone();
        let endpoint = row.endpoint;
        row.handoff
            .as_mut()
            .unwrap()
            .earlier
            .push(fleet_core::handoff::EarlierConversation {
                harness: CLAUDE,
                native,
                endpoint,
                left_at: fleet_core::ItemId::new(),
            });
    })
    .await;
    let before = rig.log.inputs.lock().len();
    let refused = rig.turn(s.id, "again").await.expect_err("no return point");
    assert!(refused.not_sent, "{refused:?}");
    assert_eq!(rig.log.inputs.lock().len(), before, "nothing was sent");
    assert!(
        rig.get(s.id).await.handoff.is_some_and(|h| h.due.is_some()),
        "still owed"
    );
}

async fn conditional(rig: &Rig, id: SessionId, text: &str) {
    rig.kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            id,
            TurnInput::text(text),
            fleet_core::model::SendOptions {
                if_state: Some(vec![fleet_core::model::SessionStateKind::Idle]),
                steer: false,
            },
            None,
        )
        .await
        .unwrap();
}

/// The force covers the tasks the person was shown by identity: a task
/// that later reuses a shown id (the harness's set cleared in between) is
/// new work, and the park refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reused_task_id_never_inherits_the_force() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let shown = rig.get(s.id).await.background[0].clone();
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    conditional(&rig, s.id, "!background clear").await;
    rig.wait(s.id, "the set clears", |r| {
        r.background.is_empty() && r.state == SessionState::Idle
    })
    .await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    conditional(&rig, s.id, "!background shell job-new").await;
    let row = rig
        .wait(s.id, "the id comes back", |r| {
            r.background.len() == 1 && r.state == SessionState::Idle
        })
        .await;
    let reused = &row.background[0];
    assert_eq!(reused.id, shown.id, "the harness reused the id");
    assert_ne!(reused.started_at, shown.started_at);
    rig.turn(s.id, "go")
        .await
        .expect_err("new work, never shown");
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE, "not handed off");
    assert_eq!(row.background.len(), 1, "the new task still runs");
}

/// A refused context send whose cleared marker the store would not take
/// (both writes) never shows a row the store lacks, and the next open in
/// the same daemon still sends the context: the refusal was definite.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unsaved_refusal_keeps_the_context_owed() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.kernel.sessions.fail_next_handoff_settles(2);
    rig.turn(s.id, "go").await.expect_err("refused");
    let row = rig.get(s.id).await;
    assert!(
        row.handoff.as_ref().is_some_and(|h| h.due_sent.is_some()),
        "a read shows what the store holds: {:?}",
        row.handoff
    );
    rig.turn(s.id, "again").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert!(
        text(&input.content[0]).contains("User: the first question"),
        "the owed context went with the next turn: {input:?}"
    );
}

/// A rollback whose reopen fails leaves the interrupted attempt as it was:
/// its stopped work keeps its owner, and a new handoff cannot take it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_rollback_reopen_keeps_the_stopped_work_with_its_attempt() {
    let mut rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    let queued = rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    let attempt = queued.handoff.unwrap().pending.unwrap().id;
    rig.crash_at(s.id, |row| {
        let state = row.handoff.as_mut().unwrap();
        state.applying = state.pending.as_ref().map(|p| p.id);
        state.stopped = vec![fleet_core::handoff::StoppedTask {
            id: "bg-1".into(),
            kind: fleet_core::background::BackgroundKind::Shell,
            started_at: fleet_core::Timestamp(0),
        }];
    })
    .await;
    rig.log.fake_fails.store(true, Ordering::Relaxed);
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            s.id,
            fleet_protocol::StopScope::Session,
        )
        .await
        .expect_err("the reopen fails");
    rig.log.fake_fails.store(false, Ordering::Relaxed);
    let stored = stored_row(&rig, s.id).handoff.unwrap();
    assert_eq!(
        stored.applying,
        Some(attempt),
        "the attempt still owns its work"
    );
    assert_eq!(stored.stopped.len(), 1);
    rig.kernel
        .sessions
        .queue_handoff(
            true,
            s.id,
            HandoffChange::Cancel,
            Change::Keep,
            Change::Keep,
        )
        .await
        .unwrap();
    let refused = rig
        .queue(s.id, CLAUDE, Some("opus"), false)
        .await
        .expect_err("a new handoff cannot take the untold work");
    assert!(
        refused.message.contains("send a message first"),
        "{}",
        refused.message
    );
}

/// Consent is by token from the moment the tasks are shown: a task that is
/// replaced between display and queue (the same id again, a new task) is
/// not covered, so the queue is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_replaced_between_display_and_queue_is_not_covered() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let shown: Vec<_> = rig
        .get(s.id)
        .await
        .background
        .iter()
        .filter_map(|t| t.token)
        .collect();
    assert_eq!(shown.len(), 1, "the daemon issued a token");
    conditional(&rig, s.id, "!background clear").await;
    rig.wait(s.id, "the set clears", |r| {
        r.background.is_empty() && r.state == SessionState::Idle
    })
    .await;
    conditional(&rig, s.id, "!background shell job-new").await;
    let row = rig
        .wait(s.id, "the id comes back", |r| {
            r.background.len() == 1 && r.state == SessionState::Idle
        })
        .await;
    assert_ne!(
        row.background[0].token,
        Some(shown[0]),
        "a new task, a new token"
    );
    let refused = queue_shown(&rig, s.id, None, Some(shown))
        .await
        .expect_err("the shown task is gone; the running one was never shown");
    assert!(refused.message.contains("background task"), "{refused:?}");
}

/// The exact refusal End clears the sent marker without consuming the debt.
/// A retry that cannot store its marker sends nothing, and the next open
/// sends the same owed context exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_retry_keeps_the_refusal_evidence() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "the first question").await.unwrap();
    rig.queue(s.id, CLAUDE, None, false).await.unwrap();
    rig.log.refuse_next.store(true, Ordering::Relaxed);
    rig.kernel.sessions.fail_next_handoff_settles(2);
    rig.turn(s.id, "go").await.expect_err("refused");
    let debt = stored_row(&rig, s.id).handoff.unwrap().due.unwrap();
    let claude_inputs = || {
        rig.log
            .inputs
            .lock()
            .iter()
            .filter(|(kind, _)| *kind == HarnessKind::Claude)
            .count()
    };
    let before_retry = claude_inputs();
    rig.kernel.sessions.fail_next_handoff_write();
    rig.turn(s.id, "again")
        .await
        .expect_err("the marker was not stored");
    let handoff = stored_row(&rig, s.id).handoff.unwrap();
    assert_eq!(handoff.due_sent, None, "the exact End cleared the marker");
    assert_eq!(handoff.due, Some(debt), "the same context is still owed");
    assert_eq!(
        claude_inputs(),
        before_retry,
        "the failed retry sent nothing"
    );
    rig.kernel.sessions.halt_actors().await;
    rig.turn(s.id, "third").await.unwrap();
    let input = rig.last_input(HarnessKind::Claude);
    assert_eq!(claude_inputs(), before_retry + 1);
    assert_eq!(input.content.len(), 2, "one context and one prompt");
    assert_eq!(
        text(&input.content[0])
            .matches("User: the first question")
            .count(),
        1,
        "the next open sent the owed context exactly once"
    );
    assert_eq!(text(&input.content[1]), "third");
}

/// A harness that clears a task and starts another under the same id in ONE
/// update reports a new run: the task gets a new token, and the forced park
/// refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_recreated_in_one_update_never_inherits_the_force() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    start_work(&rig, s.id, 1).await;
    let shown = rig.get(s.id).await.background[0].clone();
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    conditional(&rig, s.id, "!background clear\n!background shell job-new").await;
    let row = rig
        .wait(s.id, "the replacement runs", |r| {
            r.background.len() == 1
                && r.background[0].run != shown.run
                && r.state == SessionState::Idle
        })
        .await;
    let replaced = &row.background[0];
    assert_eq!(replaced.id, shown.id, "the same id, in one update");
    assert_ne!(replaced.token, shown.token, "a new run, a new token");
    rig.turn(s.id, "go")
        .await
        .expect_err("new work, never shown");
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE, "not handed off");
    assert_eq!(row.background.len(), 1, "the new task still runs");
}

/// A task with no run identity (a harness that gives none) never carries its
/// token: recreated under the same id in one update, it is new work, and the
/// forced park refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_without_a_run_never_carries_the_force() {
    let rig = rig().await;
    let s = rig.create().await;
    rig.turn(s.id, "warm up").await.unwrap();
    conditional(&rig, s.id, "!background-norun shell job-1").await;
    let shown = rig
        .wait(s.id, "the work runs", |r| {
            r.background.len() == 1 && r.state == SessionState::Idle
        })
        .await
        .background[0]
        .clone();
    assert_eq!(shown.run, None);
    rig.queue(s.id, CLAUDE, None, true).await.unwrap();
    conditional(
        &rig,
        s.id,
        "!background clear\n!background-norun shell job-1",
    )
    .await;
    let row = rig
        .wait(s.id, "the replacement runs", |r| {
            r.background.len() == 1
                && r.background[0].token != shown.token
                && r.state == SessionState::Idle
        })
        .await;
    let replaced = &row.background[0];
    assert_eq!(
        (replaced.id.as_str(), replaced.run.as_deref()),
        (shown.id.as_str(), None),
        "the same id, no run, in one update"
    );
    rig.turn(s.id, "go")
        .await
        .expect_err("no reliable identity: not covered");
    let row = rig.get(s.id).await;
    assert_eq!(row.harness, FAKE, "not handed off");
    assert_eq!(row.background.len(), 1, "the new task still runs");
}

/// The real ACP adapter: its program crashes in a turn while a Stop is taken.
#[tokio::test]
async fn a_person_resumes_a_failed_session_in_its_conversation_without_a_second_turn() {
    let rig = acp_lifecycle_rig(AcpFixtureResume::WithoutClose).await;
    let file = |name| rig.cwd.path().join(name);
    std::fs::write(file("block-prompt"), []).unwrap();
    let mut request = create_req(rig.cwd.path());
    request.harness = acp_fixture_harness();
    let (sessions, ctx) = (&rig.kernel.sessions, RequestCtx::internal());
    let row = sessions.create(&ctx, request).await.unwrap();
    let id = row.id;
    let sent = sessions.send_turn(&ctx, id, TurnInput::text("crash")).await;
    sent.unwrap();
    let start = Instant::now();
    let until = async |done: &dyn Fn() -> bool| {
        while !done() {
            assert!(start.elapsed() < WAIT, "the agent program");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    until(&|| file("prompt-was-sent").exists()).await;
    let (accepted, read) = sessions.close_pauses().job_closing.arm(id);
    let _ = tokio::join!(sessions.stop(id), async {
        accepted.await.unwrap();
        std::fs::write(file("crash"), []).unwrap();
        until(&|| rig.kernel.deps.supervisor.live_count() == 0).await;
        read.send(()).unwrap();
    });
    assert!(matches!(
        rig.get(id).await.state,
        SessionState::Failed { .. }
    ));

    std::fs::remove_file(file("crash")).unwrap();
    let scope = fleet_protocol::request::StopScope::Session;
    let resume = fleet_protocol::RequestBody::ResumeSession { id, scope };
    let mut ctx = ctx;
    ctx.caller = Caller::Person;
    rig.kernel.handle(&ctx, resume).await.unwrap();
    let open = rig.get(id).await;
    assert_eq!(
        (open.state, open.native.id),
        (SessionState::Idle, row.native.id)
    );
    let prompts = || std::fs::read_to_string(file("prompt-requests")).unwrap();
    assert_eq!(prompts().lines().count(), 1, "no turn runs again");
    std::fs::remove_file(file("block-prompt")).unwrap();
    rig.turn(id, "go on").await.unwrap();
    assert_eq!(prompts().lines().count(), 2);
    rig.kernel.shutdown().await;
}

/// Keeps the writer of the store busy until the sender answers.
async fn hold_writer(store: &fleet_store::Store) -> std::sync::mpsc::Sender<()> {
    let (entered, held) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (entered, released) = (Mutex::new(Some(entered)), Mutex::new(released));
    let store = store.clone();
    tokio::spawn(async move {
        let hold = move || {
            entered.lock().take().unwrap().send(()).unwrap();
            released.lock().recv_timeout(WAIT).is_ok()
        };
        let nothing = fleet_store::WriteCmd::Batch(Vec::new());
        store.write_if(nothing, hold).await
    });
    tokio::time::timeout(WAIT, held).await.unwrap().unwrap();
    release
}

/// The last write of an ended session can still wait in the queue of the store.
#[tokio::test]
async fn a_change_of_a_closed_session_waits_for_the_writes_before_it() {
    for case in ["title", "stop", "message"] {
        let message = case == "message";
        let rig = rig().await;
        let (sessions, store) = (&rig.kernel.sessions, &rig.kernel.deps.store);
        let mut row = rig.create().await;
        sessions.park(row.id).await.unwrap();
        let reason = "boom".into();
        row.state = SessionState::Failed { reason };
        if message {
            // The park of a healthy session, when its write comes late.
            row.state = SessionState::Idle;
            let idle = fleet_store::WriteCmd::UpsertSession(row.clone());
            store.write(idle).await.unwrap();
            row.state = SessionState::Parked;
        }
        let release = hold_writer(store).await;
        let last = fleet_store::WriteCmd::UpsertSession(row.clone());
        store.write_nowait(last).await.unwrap();
        let change = async {
            if case == "stop" {
                return sessions.stop(row.id).await;
            }
            if message {
                let (ctx, input) = (RequestCtx::internal(), TurnInput::text("go on"));
                let from = fleet_core::event::Provenance::System;
                let sent = sessions.send_turn_as(&ctx, row.id, input, from).await;
                return sent.map(drop);
            }
            row.title = "new".into();
            let title = Some(row.title.clone());
            sessions.update(row.id, title, None, None).await.map(drop)
        };
        let mut change = Box::pin(change);
        let waits = async {
            while store.stats().queue_depth < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            changed = &mut change => panic!("{case} did not wait: {changed:?}"),
            () = waits => release.send(()).unwrap(),
        }
        change.await.unwrap();
        if message {
            continue;
        }
        let now = rig.get(row.id).await;
        assert_eq!((now.state, now.title), (row.state, row.title));
    }
}

/// The real ACP adapter: a Stop asks again for the close of a failed session.
#[tokio::test]
async fn a_second_stop_keeps_the_first_failure() {
    use fleet_core::{OperationId, Timestamp};
    use fleet_protocol::StopScope;
    use fleet_store::{WriteCmd, acp_lifecycle as state};

    for refused in [false, true] {
        let rig = acp_lifecycle_rig(Resume).await;
        let (sessions, store) = (&rig.kernel.sessions, &rig.kernel.deps.store);
        let mut ctx = RequestCtx::internal();
        let mut request = create_req(rig.cwd.path());
        request.harness = acp_fixture_harness();
        let id = sessions.create(&ctx, request).await.unwrap().id;
        sessions.park(id).await.unwrap();
        let mut row = rig.get(id).await;
        let reason = "boom".into();
        row.state = SessionState::Failed { reason };
        let binding = store.read(move |conn| state::binding(conn, id)).await;
        let key = binding.unwrap().unwrap().key;
        let attempt = OperationId::new();
        let change = state::OperationChange::Begin {
            session: id,
            generation: None,
            attempt,
            kind: state::OperationKind::Close,
            reply_deadline: Some(Timestamp(i64::MAX)),
        };
        let failure = state::OperationFailure {
            reason: "not confirmed".into(),
            settled: true,
        };
        let failed = WriteCmd::Batch(vec![
            WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change,
            },
            WriteCmd::FinishAcpClose {
                key: key.clone(),
                attempt,
                row: row.clone(),
                outcome: Err(failure),
            },
            WriteCmd::SetDispatchFailure(id, Some(TurnId::new())),
        ]);
        store.write(failed).await.unwrap();
        if refused {
            std::fs::write(rig.cwd.path().join("refuse-close"), []).unwrap();
        }
        ctx.caller = Caller::Person;
        let early = sessions.resume(&ctx, id, StopScope::Session).await;
        let once = "not confirmed. Stop this session, then resume it. \
                    If that does not help, restart Fleet.";
        assert_eq!(early.unwrap_err().message, once);
        let stopped = sessions.stop(id).await;
        let retried = "ACP native close retry was not confirmed";
        assert_eq!(stopped.is_err_and(|e| e.message.contains(retried)), refused);
        let closes = std::fs::read_to_string(rig.cwd.path().join("close-requests"));
        assert_eq!(closes.unwrap().lines().count(), 1, "refused: {refused}");
        assert_eq!(rig.get(id).await.state, row.state, "refused: {refused}");
        let count = "SELECT count(*) FROM session_dispatch_failure WHERE session_id = ?1";
        let marks = store.read(move |conn| {
            let repair: i64 = conn.query_row(count, [id.as_bytes()], |row| row.get(0))?;
            let failed = |state| matches!(state, state::OperationState::Failed { .. });
            let left = state::operation(conn, &key)?;
            let left = left.map(|op| (op.attempt != attempt, failed(op.state)));
            Ok((left, repair))
        });
        // No repair parks it later. The refusal belongs to the new attempt.
        let left = refused.then_some((true, true));
        assert_eq!(marks.await.unwrap(), (left, 0));

        let opened = sessions.resume(&ctx, id, StopScope::Session).await;
        assert_eq!(opened.is_err(), refused, "{opened:?}");
        if !refused {
            let open = rig.get(id).await;
            let own = (SessionState::Idle, row.native.id);
            assert_eq!((open.state, open.native.id), own);
        }
        rig.kernel.shutdown().await;
    }
}
