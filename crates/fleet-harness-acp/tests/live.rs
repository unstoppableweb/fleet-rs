//! Opt-in smoke test for the installed `agy` and the person's keyring sign-in.

use std::{path::Path, sync::Arc, time::Duration};

use fleet_core::event::{EventKind, ItemBody, TurnInput, TurnOutcome};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode};
use fleet_core::{SessionId, TurnId};
use fleet_harness::sink::{EventStream, HarnessEvent, channel};
use fleet_harness::{
    ChosenSettings, CloseMode, HarnessDriver, HarnessError, HarnessSession, SessionSpec,
};
use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};
use fleet_proc::Supervisor;
use parking_lot::Mutex;
use tokio::time::timeout;

const MODEL: &str = "gemini-3.8-flash";
const EFFORT: &str = "low";
const SIGN_IN: &str = "agy needs authentication; sign in to Antigravity before running this test";
const CLOSE_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Open,
    Resume,
    Load,
}

impl Stage {
    fn name(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Resume => "resume",
            Self::Load => "load",
        }
    }

    fn methods(self) -> &'static [&'static str] {
        match self {
            Self::Open => &["session/new"],
            Self::Resume => &["session/list", "session/resume"],
            Self::Load => &["session/list", "session/load"],
        }
    }
}

fn safe_error(message: &str, fallback: &'static str) -> &'static str {
    let message = message.to_ascii_lowercase();
    if message.contains("authentication")
        || message.contains("login required")
        || message.contains("not logged in")
        || message.contains("not authenticated")
    {
        SIGN_IN
    } else {
        fallback
    }
}

fn checked<T>(result: Result<T, HarnessError>, fallback: &'static str) -> Result<T, &'static str> {
    result.map_err(|error| safe_error(&error.to_string(), fallback))
}

async fn turn(
    session: &dyn HarnessSession,
    events: &mut EventStream,
    stage: &str,
) -> Result<(), &'static str> {
    let wanted = ChosenSettings::asked(Some(MODEL.into()), Some(EFFORT.into()));
    let confirmed = checked(
        session
            .choose_settings(Some(MODEL.into()), Some(EFFORT.into()))
            .await,
        "agy did not confirm the requested model and effort; no prompt sent",
    )?;
    if confirmed != wanted || !session.confirms_settings() {
        return Err("agy did not confirm the requested model and effort; no prompt sent");
    }

    let turn = TurnId::new();
    checked(
        session
            .start_turn(turn, TurnInput::text("Reply with OK"))
            .await,
        "agy refused the prompt or did not re-confirm the model and effort",
    )?;
    eprintln!("{stage}: sent one prompt on {MODEL} ({EFFORT})");

    while let Some(event) = events.recv().await {
        match event {
            HarnessEvent::Event(EventKind::TurnEnded {
                turn: ended,
                outcome,
                usage,
            }) if ended == turn => {
                if let Some(tokens) = usage.and_then(|usage| usage.tokens) {
                    eprintln!(
                        "{stage}: input={:?} output={:?} cache_read={:?} cache_write={:?} reasoning={:?}",
                        tokens.input_tokens,
                        tokens.output_tokens,
                        tokens.cache_read_tokens,
                        tokens.cache_write_tokens,
                        tokens.reasoning_tokens,
                    );
                } else {
                    eprintln!("{stage}: no token usage reported");
                }
                return match outcome {
                    TurnOutcome::Completed => {
                        eprintln!("{stage}: completed");
                        Ok(())
                    }
                    TurnOutcome::Failed { message, .. } => {
                        Err(safe_error(&message, "agy failed the turn"))
                    }
                    _ => Err("agy did not complete the turn"),
                };
            }
            HarnessEvent::Event(EventKind::ItemUpserted { item })
                if matches!(item.body, ItemBody::ToolCall(_)) =>
            {
                return Err("agy unexpectedly tried to use a tool");
            }
            HarnessEvent::Event(EventKind::ApprovalRequested { .. }) => {
                return Err("agy unexpectedly requested an approval or form");
            }
            HarnessEvent::Exited { error } | HarnessEvent::UnconfirmedExit { error } => {
                return Err(safe_error(
                    error.as_deref().unwrap_or_default(),
                    "agy exited before the turn ended",
                ));
            }
            _ => {}
        }
    }
    Err("agy event stream ended before the turn completed")
}

async fn run_session(
    driver: &AcpDriver,
    spec: SessionSpec,
    stage: Stage,
    methods: &Mutex<Vec<&'static str>>,
    close_mode: CloseMode,
) -> Result<NativeRef, &'static str> {
    let resume = spec.resume.as_ref().and_then(|native| native.id.clone());
    let (sink, mut events) = channel(128);
    let session = checked(
        driver.open(spec, sink).await,
        "could not open the agy session",
    )?;
    let opened_id = session.native_ref().id;
    let observed = std::mem::take(&mut *methods.lock());
    let result = if observed != stage.methods() {
        eprintln!(
            "{}: expected {:?}; sent {observed:?}",
            stage.name(),
            stage.methods()
        );
        Err("unexpected ACP session method sequence")
    } else if opened_id.is_none() || (resume.is_some() && opened_id != resume) {
        Err("agy did not report the expected native session")
    } else {
        timeout(
            Duration::from_secs(90),
            turn(session.as_ref(), &mut events, stage.name()),
        )
        .await
        .unwrap_or(Err("timed out running the agy turn"))
    };

    let closed = timeout(CLOSE_TIMEOUT, async {
        let mode = if result.is_ok() {
            close_mode
        } else {
            CloseMode::Stop
        };
        checked(session.close(mode).await, "could not close the agy session")?;
        wait_for_close(&mut events, mode).await
    })
    .await;
    result?;
    closed.map_err(|_| "timed out closing the agy session")??;
    Ok(session.native_ref())
}

async fn wait_for_close(events: &mut EventStream, mode: CloseMode) -> Result<(), &'static str> {
    while let Some(event) = events.recv().await {
        match event {
            HarnessEvent::Exited { error } => {
                return error.map_or(Ok(()), |error| {
                    Err(safe_error(&error, "agy session exited with an error"))
                });
            }
            HarnessEvent::UnconfirmedExit { error: None } if mode == CloseMode::Park => {
                return Ok(());
            }
            HarnessEvent::UnconfirmedExit { error } => {
                return Err(error
                    .as_deref()
                    .map_or("agy session did not confirm exit", |error| {
                        safe_error(error, "agy session exited with an error")
                    }));
            }
            _ => {}
        }
    }
    Err("agy session did not report exit")
}

#[tokio::test]
#[ignore = "live target is opt-in"]
async fn a_clean_park_accepts_an_unconfirmed_exit() {
    let (sink, mut events) = channel(1);
    sink.send(HarnessEvent::UnconfirmedExit { error: None })
        .await
        .unwrap();
    drop(sink);
    assert_eq!(wait_for_close(&mut events, CloseMode::Park).await, Ok(()));
}

async fn stop_driver(driver: &AcpDriver, supervisor: &Supervisor) {
    let stopped = timeout(CLOSE_TIMEOUT, async {
        driver.shutdown().await;
        while supervisor.live_count() != 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if stopped.is_err() {
        for child in supervisor.children() {
            eprintln!(
                "unreaped child: pid={} ppid={} command=agy acp --gemini-dir <scratch> --app-data-dir antigravity-cli --disable-telemetry",
                child.pid,
                std::process::id()
            );
        }
        panic!("timed out waiting for the agy connection and child to stop");
    }
}

async fn run_case(mut agent: AcpAgentConfig, cwd: &Path, stage: Stage) -> Result<(), &'static str> {
    let methods = Arc::new(Mutex::new(Vec::new()));
    let agent_id = agent.id.clone();
    agent.live_session_methods = Some(Arc::clone(&methods));
    agent.require_effort = true;
    agent.force_session_load = stage == Stage::Load;
    let supervisor = Supervisor::new();
    let driver = AcpDriver::new(
        AcpDriverConfig::new()
            .agent(agent)
            .supervisor(supervisor.clone()),
    );
    let session_id = SessionId::new();
    let spec = || {
        let mut spec = SessionSpec::new(session_id, HarnessKind::Acp, cwd.to_path_buf());
        spec.permission_mode = PermissionMode::Ask;
        spec.model = Some(MODEL.into());
        spec.reasoning_effort = Some(EFFORT.into());
        spec
    };
    let result = async {
        let close_mode = if stage == Stage::Open {
            CloseMode::Stop
        } else {
            CloseMode::Park
        };
        let native = run_session(&driver, spec(), Stage::Open, &methods, close_mode).await?;
        if stage == Stage::Open {
            return Ok(());
        }
        let caps = driver
            .advertised_caps(&agent_id)
            .ok_or("agy did not report ACP capabilities")?;
        if stage == Stage::Resume && !caps.resume {
            return Err("agy did not advertise session/resume");
        }
        if stage == Stage::Load && !caps.load_session {
            return Err("agy did not advertise session/load");
        }
        if !caps.list || native.extra["prompted"] != true {
            return Err("the opened session cannot be checked with session/list");
        }
        let mut restored = spec();
        restored.resume = Some(native);
        run_session(&driver, restored, stage, &methods, CloseMode::Stop).await?;
        Ok(())
    }
    .await;
    stop_driver(&driver, &supervisor).await;

    result?;
    if supervisor.spawned_total() != 1 {
        return Err("the smoke case must use exactly one child");
    }
    eprintln!("{}: child reaped", stage.name());
    Ok(())
}

#[expect(clippy::expect_used, reason = "shared test helper")]
async fn run_live(stage: Stage) {
    if std::env::var("FLEET_LIVE_TESTS").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEET_LIVE_TESTS=1 to run agy");
        return;
    }

    let scratch = tempfile::tempdir().expect("create a private scratch directory");
    let home = scratch.path().join("gemini");
    let cwd = scratch.path().join("work");
    std::fs::create_dir(&home).expect("create scratch gemini directory");
    std::fs::create_dir(&cwd).expect("create scratch working directory");
    let agent = AcpAgentConfig::antigravity(
        "agy",
        scratch.path(),
        home.to_str().expect("scratch path must be UTF-8"),
        None,
        false,
    );
    run_case(agent, &cwd, stage)
        .await
        .expect("agy live smoke failed");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs signed-in agy; set FLEET_LIVE_TESTS=1"]
async fn agy_open() {
    run_live(Stage::Open).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs signed-in agy; set FLEET_LIVE_TESTS=1"]
async fn agy_resume() {
    run_live(Stage::Resume).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs signed-in agy; set FLEET_LIVE_TESTS=1"]
async fn agy_load() {
    run_live(Stage::Load).await;
}
