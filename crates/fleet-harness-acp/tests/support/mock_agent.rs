//! A scriptable ACP agent for tests, built on the same SDK's agent side.
//!
//! Run as a subprocess by `tests/driver.rs` (cargo exposes it to integration
//! tests as `CARGO_BIN_EXE_fleet-acp-mock-agent`). Behaviour is chosen by the
//! prompt text:
//!
//! | prompt | behaviour |
//! |---|---|
//! | `pong` | chunks `po`, `ng`, `end_turn` |
//! | `tool` | `tool_call` + `in_progress` update + `completed` update, then `done` |
//! | `ask` | `tool_call` + `session/request_permission`; replies `allowed`, `denied` or `perm:cancelled` |
//! | `askbig` | like `ask` with a 1 MiB tool title and a 64 KiB option label; replies `picked:<option>` or `perm:cancelled` |
//! | `askmany` | like `askbig` with 100 options |
//! | `askdup` | `tool_call`, then a request whose two options share one id; replies `dup:<outcome>` |
//! | `cancelask` | `tool_call`, waits for `session/cancel`, then asks permission for it; replies `afterinterrupt:<outcome>` and stops `cancelled` |
//! | `askhuge` | `tool_call`, then a request with a 5 MiB title; replies `huge:<outcome>` or `huge:error` |
//! | `longid` | `tool_call` with a 300-byte id, then a request for it; replies `longid:<outcome>` |
//! | `replythenask` | `tool_call`, answers the prompt, then asks permission for that tool; logs `late-after-reply <outcome>` |
//! | `askunannounced` | `session/request_permission` for a tool call it never announced; replies `unannounced:<outcome>` (`selected:<id>` or `cancelled`) |
//! | `askflood:<n>:<KiB>` | n announced tool calls, then n permission requests at once (raw input of KiB each); after all are answered, replies `cancelled:<a> refused:<b> other:<c>` and stops `cancelled` |
//! | `lateask` | `tool_call` `t5`, then waits for `session/cancel`; the session's next prompt first asks permission for `t5` and replies `late:<outcome>` |
//! | `slow` | streams `.` every 20 ms until `session/cancel`, then stop reason `cancelled` |
//! | `crash` | exits the process with status 17 |
//! | `crashpath` | writes `failed at $HOME/secret/x` to stderr, then exits 17 |
//! | `failpath` | answers the prompt with the error `bad $HOME/secret/y` |
//! | `authfail` | answers the prompt with "authentication required" |
//! | `mcp` | replies with the `mcpServers` the session was created with (JSON) |
//! | `meta` | replies with the `_meta` of the `session/new` / `session/load` request (JSON) |
//! | `mode` / `model` | replies with the current mode / model |
//! | `flood` | 3000 distinct `tool_call` updates as fast as possible, then `flooded` |
//! | `env:A,B` | replies with `A=<value\|unset>;B=...` as seen by the agent process |
//! | `askdiff` | announces an edit with diff `aaaa`, then asks permission with the diff changed to `bbbb` (same length); logs `permission <outcome>`, replies `diff:<outcome>` |
//! | `askrenamed` | announces `ExitPlanMode`, then asks about it twice, each request renaming it `write_file`; replies `renamed:<outcome>:<outcome>` |
//! | `askwithdrawn` | asks, then withdraws the request (`$/cancel_request`); logs `withdrew` and `permission <outcome>` |
//! | `askreplayed` | asks about a tool call that already completed; replies `replayed:<outcome>` |
//! | `asklocated` | asks about `Edit file` whose target is only its location; replies `located:<outcome>` |
//! | `askchanged` | announces `Write file`, then asks permission with the title changed to `Write other file`; replies `changed:<outcome>` |
//! | `modeswitch` | sends `current_mode_update` -> `bypassPermissions` (or `MOCK_SWITCH_TO`), then `switched` |
//! | `unknown` | sends a `session/update` variant no client knows, then `ok` |
//! | `usage` | `usage_update` + per-turn usage in the response |
//! | `steer-first` / `steer-next` | first result has no usage; second has total usage |
//! | `steer-cancel-first` / `steer-cancel-next` | both wait for cancel; the first finishes last |
//! | `/compact` | a `usage_update`, no text, and `end_turn` |
//! | `plan` | a plan update |
//! | `commands` | an `available_commands_update` with one command (`fmt`), replacing the list |
//! | `hugecommands` | an `available_commands_update` with 3000 commands |
//! | anything else | `echo: <prompt>` |
//!
//! Environment switches: `MOCK_MENU_TEXT=<text>` (the text is in the names of
//! commands, models and selects), `MOCK_COMMANDS=1` (send an
//! `available_commands_update` of three commands before the `session/new` or
//! `session/load` response, so the client must stage it), `MOCK_EARLY_UPDATE=1` (send an update before the
//! `session/new` response), `MOCK_NO_HTTP_MCP=1`, `MOCK_AUTH=1` (require
//! `authenticate`), `MOCK_MODES=1`, `MOCK_MODELS=1`, `MOCK_EFFORTS=1`, `MOCK_LOG=<file>`
//! (append `close`/`cancel`/`set_*`/`resume`/`fork` calls), `MOCK_NO_RESUME=1`
//! (no `session/load`), `MOCK_RESUME=1` (advertise `session/resume`),
//! `MOCK_AUTH_MESSAGE=<text>` (`session/new` returns auth-required with this text),
//! `MOCK_FORK=1` (advertise `session/fork`), `MOCK_SYSTEM_PROMPT=1`
//! (advertise `_meta.antigravity.systemPrompt.append`; `MOCK_SYSTEM_PROMPT_KEY`
//! replaces the key), `MOCK_ADDITIONAL_DIRS=1` (advertise
//! `additionalDirectories`; non-empty ones of `session/new`, `load` and
//! `resume` are logged to `MOCK_LOG` as `dirs <method> <json>`),
//! `MOCK_CONFIG_MODES=1` (the mode as a `mode` config option, no `modes`),
//! `MOCK_CONFIG_MODE_STUCK=1` (a mode `set_config_option` reply keeps the old
//! mode),
//! `MOCK_CONFIG_MODE_REPLY=missing|boolean` (a mode reply without the option,
//! or with it as a boolean), `MOCK_LOAD_REPLAY=<n>` (replay `n`
//! history chunks before answering `session/load`), `MOCK_START_MODE=<id>`
//! (the mode new/restored sessions start in), `MOCK_MODE_IDS=a,b` (the modes
//! on offer), `MOCK_SET_MODE_FAILS=1`, `MOCK_SET_MODE_SLOW=<id>` (answer a
//! `set_mode` to that mode after one second), `MOCK_SET_MODE_SLOW_FAIL=<id>`
//! (fail it after one second), `MOCK_ASK_ALWAYS=1` (`ask` also offers an
//! `always` allow), `MOCK_ASK_TOOL_NAME=<name>` (`ask` names its tool),
//! `MOCK_ASK_DENY_ONLY=1` (`ask` offers only `deny`), `MOCK_LOAD_MODE=<id>`
//! (a `current_mode_update` during `session/load`), `MOCK_ASK_RENAME=<name>`
//! (`ask`'s request renames its tool), `MOCK_ASK_MOVE=1` (`asklocated`'s
//! request moves its target),
//! `MOCK_SET_CONFIG_FAILS=1` (every
//! `session/set_config_option` fails), `MOCK_MODEL_STUCK=1` (a model change
//! is acknowledged, but the reply keeps the old model), `MOCK_CONFIG_DELAY_MS=<n>`
//! (a config change takes, and is answered, only after `n` ms),
//! `MOCK_EFFORT_MOVES_MODEL=1` (an effort change also puts the model back on `fast`),
//! `MOCK_EFFORT_MODELS=a,b` (only these models have an effort selector),
//! `MOCK_CONFIG_DELAY_FIRST_MS=<n>` (only the first config change is slow),
//! `MOCK_LOAD_MODEL=<id>` (a `session/load` resets the session to that model),
//! `MOCK_PERSIST_MODEL_FILE=<file>` (retain the mock native model across processes).
//!
//! `MOCK_REPLAY=<file>` replaces all of the above: the agent plays back a
//! recorded wire exchange (see [`replay`]).

use std::collections::HashMap;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    AgentCapabilities, AuthMethod, AuthMethodAgent, AuthenticateRequest, AuthenticateResponse,
    AvailableCommand, AvailableCommandInput, AvailableCommandsUpdate, CancelNotification,
    CloseSessionRequest, CloseSessionResponse, ContentBlock, ContentChunk, CurrentModeUpdate, Diff,
    ForkSessionRequest, ForkSessionResponse, Implementation, InitializeRequest, InitializeResponse,
    LoadSessionRequest, LoadSessionResponse, McpCapabilities, NewSessionRequest,
    NewSessionResponse, PermissionOption, PermissionOptionKind, Plan, PlanEntry, PlanEntryPriority,
    PlanEntryStatus, PromptRequest, PromptResponse, RequestPermissionOutcome,
    RequestPermissionRequest, ResumeSessionRequest, ResumeSessionResponse,
    SessionAdditionalDirectoriesCapabilities, SessionCapabilities, SessionCloseCapabilities,
    SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectOption,
    SessionForkCapabilities, SessionId, SessionMode, SessionModeState, SessionNotification,
    SessionResumeCapabilities, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse, StopReason,
    ToolCall, ToolCallContent, ToolCallLocation, ToolCallStatus, ToolCallUpdate,
    ToolCallUpdateFields, ToolKind, UnstructuredCommandInput, Usage, UsageUpdate,
};
use agent_client_protocol::v1::schema::{
    ListSessionsRequest, ListSessionsResponse, SessionListCapabilities,
};
use agent_client_protocol::{Agent, ByteStreams, Result, UntypedMessage};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio_util::compat::{TokioAsyncReadCompatExt as _, TokioAsyncWriteCompatExt as _};
use tokio_util::sync::CancellationToken;

/// Whether a `set_config_option` was already handled.
static FIRST_CONFIG_SEEN: AtomicBool = AtomicBool::new(false);

fn flag(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|v| v == "1")
}

fn log(line: &str) {
    if let Some(path) = std::env::var_os("MOCK_LOG")
        && let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
    {
        let _ = writeln!(file, "{line}");
    }
}

#[derive(Default)]
struct Session {
    token: CancellationToken,
    steer: Option<Arc<SteerScript>>,
    mcp: serde_json::Value,
    meta: serde_json::Value,
    mode: String,
    model: String,
    effort: String,
    /// A tool call of an ended turn to ask permission for at the next prompt.
    late: Option<String>,
}

#[derive(Default)]
struct SteerScript {
    token: CancellationToken,
    second_arrived: Notify,
    first_reply_sent: Notify,
}

#[derive(Default)]
struct State {
    next: AtomicU64,
    authed: AtomicBool,
    sessions: Mutex<HashMap<String, Session>>,
    release_late_prompts: CancellationToken,
}

/// A tool-call id unique in this process: ACP ids are unique within a
/// session, and fleet drops updates for ids of ended turns.
fn tool_id(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!("{prefix}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

#[derive(
    Clone, Debug, serde::Deserialize, serde::Serialize, agent_client_protocol::JsonRpcRequest,
)]
#[request(
    method = "session/request_permission",
    response = agent_client_protocol::v1::schema::RequestPermissionResponse
)]
#[serde(transparent)]
struct RawPermissionRequest(serde_json::Value);

fn outcome_name(outcome: &RequestPermissionOutcome) -> String {
    match outcome {
        RequestPermissionOutcome::Selected(sel) => format!("selected:{}", sel.option_id.0),
        _ => "cancelled".to_owned(),
    }
}

fn log_dirs(method: &str, dirs: &[std::path::PathBuf]) {
    if !dirs.is_empty() {
        log(&format!(
            "dirs {method} {}",
            serde_json::to_string(dirs).unwrap_or_default()
        ));
    }
}

fn chunk(text: &str) -> SessionUpdate {
    SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::from(text)))
}

fn notify(
    cx: &agent_client_protocol::v1::ConnectionTo<agent_client_protocol::Client>,
    id: &SessionId,
    update: SessionUpdate,
) -> Result<()> {
    cx.send_notification(SessionNotification::new(id.clone(), update))
}

/// The commands `MOCK_COMMANDS=1` announces: one with an argument hint, one
/// whose name carries a slash, one plain.
fn mock_commands() -> SessionUpdate {
    if let Ok(value) = std::env::var("MOCK_MENU_TEXT") {
        let hint = UnstructuredCommandInput::new(format!("<{value}>"));
        return SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(vec![
            AvailableCommand::new(format!("run-{value}"), "Run"),
            AvailableCommand::new("review", format!("Review {value} now"))
                .input(AvailableCommandInput::Unstructured(hint)),
        ]));
    }
    SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(vec![
        AvailableCommand::new("compact", "Summarize the conversation").input(
            AvailableCommandInput::Unstructured(UnstructuredCommandInput::new("[instructions]")),
        ),
        AvailableCommand::new("/init", "Set up project instructions"),
        AvailableCommand::new("review", "Review the diff"),
    ]))
}

fn start_mode() -> String {
    std::env::var("MOCK_START_MODE").unwrap_or_else(|_| "default".to_owned())
}

fn mode_state(current: &str) -> SessionModeState {
    let ids = std::env::var("MOCK_MODE_IDS")
        .unwrap_or_else(|_| "default,acceptEdits,plan,bypassPermissions".to_owned());
    SessionModeState::new(
        current.to_owned(),
        ids.split(',')
            .map(|m| SessionMode::new(m.to_owned(), m.to_owned()))
            .collect(),
    )
}

fn model_option(current: &str) -> SessionConfigOption {
    let mut models = vec![
        SessionConfigSelectOption::new("fast", "Fast"),
        SessionConfigSelectOption::new("smart", "Smart"),
    ];
    if let Ok(value) = std::env::var("MOCK_MENU_TEXT") {
        for id in ["a", "b"] {
            models.push(SessionConfigSelectOption::new(
                format!("{id}-{value}"),
                format!("Model {value}"),
            ));
        }
    }
    SessionConfigOption::select("model", "Model", current.to_owned(), models)
        .category(SessionConfigOptionCategory::Model)
}

fn config_options(model: &str, effort: &str, mode: &str) -> Vec<SessionConfigOption> {
    let mut options = vec![model_option(model)];
    if let Ok(value) = std::env::var("MOCK_SELECT_VALUE") {
        let text = std::env::var("MOCK_MENU_TEXT").unwrap_or_default();
        options.push(
            SessionConfigOption::select(
                "compaction_model",
                format!("Compaction model{text}"),
                std::env::var("MOCK_SELECT_CURRENT").unwrap_or_else(|_| "unavailable".into()),
                vec![SessionConfigSelectOption::new(
                    value,
                    format!("Compact{text}"),
                )],
            )
            .category(SessionConfigOptionCategory::Model),
        );
    }
    if flag("MOCK_CONFIG_MODES") {
        let ids = std::env::var("MOCK_MODE_IDS")
            .unwrap_or_else(|_| "default,acceptEdits,plan,bypassPermissions".to_owned());
        options.push(
            SessionConfigOption::select(
                "mode",
                "Mode",
                mode.to_owned(),
                ids.split(',')
                    .map(|m| SessionConfigSelectOption::new(m.to_owned(), m.to_owned()))
                    .collect::<Vec<_>>(),
            )
            .category(SessionConfigOptionCategory::Mode),
        );
    }
    // `MOCK_EFFORT_MODELS=a,b`: only these models have an effort selector.
    let effort_applies = std::env::var("MOCK_EFFORT_MODELS")
        .map_or(true, |models| models.split(',').any(|m| m == model));
    if flag("MOCK_EFFORTS") && effort_applies {
        options.push(
            SessionConfigOption::select(
                "effort",
                "Effort",
                effort.to_owned(),
                vec![
                    SessionConfigSelectOption::new("low", "Low"),
                    SessionConfigSelectOption::new("high", "High"),
                ],
            )
            .category(SessionConfigOptionCategory::ThoughtLevel),
        );
    }
    options
}

/// Applies a `set_config_option` to its session; the options after it.
fn config_change(
    state: &State,
    req: &SetSessionConfigOptionRequest,
) -> Result<Vec<SessionConfigOption>> {
    let value = serde_json::to_value(&req.value).unwrap_or_default();
    let selected = value
        .get("value")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("fast")
        .to_owned();
    if let Some(s) = state.sessions.lock().get_mut(req.session_id.0.as_ref()) {
        match req.config_id.to_string().as_str() {
            "effort" => {
                s.effort = selected;
                if flag("MOCK_EFFORT_MOVES_MODEL") {
                    s.model = "fast".into();
                }
            }
            // `MOCK_CONFIG_MODE_STUCK=1`: the reply keeps the
            // old mode, as an agent that refused the switch.
            "mode" if flag("MOCK_CONFIG_MODE_STUCK") => {}
            "mode" => s.mode = selected,
            _ if flag("MOCK_MODEL_STUCK") => {}
            _ => {
                s.model = selected;
                if let Some(path) = std::env::var_os("MOCK_PERSIST_MODEL_FILE") {
                    std::fs::write(path, &s.model).map_err(|_| {
                        agent_client_protocol::Error::new(-32603, "could not persist mock model")
                    })?;
                }
            }
        }
        Ok(config_options(&s.model, &s.effort, &s.mode))
    } else {
        Ok(config_options("fast", "low", &start_mode()))
    }
}

fn work_path(name: &str) -> String {
    if cfg!(windows) {
        format!("C:/work/{name}")
    } else {
        format!("/work/{name}")
    }
}

#[cfg(windows)]
fn check_session_identity_child(expected: &str) -> ! {
    let ok = if expected == "shared" {
        std::env::var_os("FLEET_SESSION_ID").is_none()
            && std::env::var_os("FLEET_SESSION_CREDENTIAL").is_none()
    } else {
        let expected_cred = format!("{expected}.{}", "0".repeat(64));
        std::env::var("FLEET_SESSION_ID").as_deref() == Ok(expected)
            && std::env::var("FLEET_SESSION_HOME").as_deref() == Ok("probe-home")
            && std::env::var("FLEET_SESSION_CREDENTIAL").as_deref() == Ok(expected_cred.as_str())
    };
    std::process::exit(i32::from(!ok));
}

#[tokio::main]
async fn main() -> Result<()> {
    #[cfg(windows)]
    {
        let mut args = std::env::args().skip(1);
        if args.next().as_deref() == Some("--check-session-identity")
            && let Some(expected) = args.next()
        {
            check_session_identity_child(&expected);
        }
    }
    if flag("MOCK_RI_ENDPOINT") {
        let args: Vec<_> = std::env::args_os().skip(1).collect();
        let base = std::env::var_os("RI_OPENAI_BASE_URL");
        let bearer = std::env::var_os("RI_OPENAI_BEARER_TOKEN");
        if args
            .iter()
            .any(|arg| arg.to_string_lossy().contains("synthetic-ri-bearer"))
        {
            log("ri endpoint in argv");
        } else if base.as_deref() == Some("http://127.0.0.1:1/v1".as_ref())
            && bearer.as_deref() == Some("synthetic-ri-bearer".as_ref())
        {
            log("ri typed endpoint");
        } else if base.is_none() && bearer.is_none() {
            log("ri no endpoint");
        }
        if let [command, workspace_flag, workspace, state_flag, state] = args.as_slice() {
            let workspace = std::path::Path::new(workspace);
            let state = std::path::Path::new(state);
            if command == "acp"
                && workspace_flag == "--workspace"
                && state_flag == "--state-dir"
                && workspace.is_absolute()
                && workspace.ends_with("a workspace")
                && state.is_absolute()
                && state.is_dir()
                && !state.starts_with(workspace)
            {
                log("ri launch paths");
            }
        }
    }
    if let Some(path) = std::env::var_os("MOCK_REPLAY") {
        replay(std::path::Path::new(&path));
    }
    let state = Arc::new(State::default());
    if let Ok(address) = std::env::var("MOCK_LATE_PROMPT_GATE") {
        let release = state.release_late_prompts.clone();
        tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;

            let Ok(mut gate) = tokio::net::TcpStream::connect(address).await else {
                panic!("could not connect the late-prompt fixture gate");
            };
            assert!(matches!(gate.read_u8().await, Ok(1)));
            release.cancel();
        });
    }
    let (s_init, s_auth, s_new, s_load, s_prompt, s_cancel, s_close, s_mode, s_cfg) = (
        Arc::clone(&state),
        Arc::clone(&state),
        Arc::clone(&state),
        Arc::clone(&state),
        Arc::clone(&state),
        Arc::clone(&state),
        Arc::clone(&state),
        Arc::clone(&state),
        Arc::clone(&state),
    );
    let _ = s_init;
    let (s_resume, s_fork) = (Arc::clone(&state), Arc::clone(&state));

    Agent
        .v1()
        .name("fleet-acp-mock-agent")
        .on_receive_request(
            async move |req: InitializeRequest, responder, _cx| {
                if flag("MOCK_INIT_ERROR") {
                    return responder.respond_with_error(agent_client_protocol::Error::new(
                        -32603,
                        std::env::var("MOCK_ROUTE_VALUE")
                            .unwrap_or_else(|_| panic!("route fixture")),
                    ));
                }
                let mut sessions = SessionCapabilities::new();
                if !flag("MOCK_NO_CLOSE") {
                    sessions = sessions.close(SessionCloseCapabilities::new());
                }
                if flag("MOCK_RESUME") {
                    sessions = sessions.resume(SessionResumeCapabilities::new());
                }
                if flag("MOCK_ENDLESS_LIST") {
                    sessions = sessions.list(SessionListCapabilities::new());
                }
                if flag("MOCK_FORK") {
                    sessions = sessions.fork(SessionForkCapabilities::new());
                }
                if flag("MOCK_ADDITIONAL_DIRS") {
                    sessions = sessions
                        .additional_directories(SessionAdditionalDirectoriesCapabilities::new());
                }
                let mut caps = AgentCapabilities::new()
                    .prompt_capabilities(
                        agent_client_protocol::v1::schema::PromptCapabilities::new()
                            .image(flag("MOCK_IMAGE_INPUT")),
                    )
                    .load_session(!flag("MOCK_NO_RESUME"))
                    .mcp_capabilities(McpCapabilities::new().http(!flag("MOCK_NO_HTTP_MCP")))
                    .session_capabilities(sessions);
                if flag("MOCK_SYSTEM_PROMPT") {
                    // `agy`'s advertisement of a system-prompt append.
                    // `MOCK_SYSTEM_PROMPT_KEY` replaces the vendor key.
                    let key = std::env::var("MOCK_SYSTEM_PROMPT_KEY")
                        .unwrap_or_else(|_| "antigravity".to_owned());
                    let mut meta = serde_json::Map::new();
                    meta.insert(key, serde_json::json!({"systemPrompt": {"append": true}}));
                    caps = caps.meta(meta);
                }
                let mut response = InitializeResponse::new(req.protocol_version)
                    .agent_capabilities(caps)
                    .agent_info(Implementation::new("fleet-acp-mock-agent", "0.0.1"));
                if flag("MOCK_AUTH") {
                    response = response.auth_methods(vec![AuthMethod::Agent(
                        AuthMethodAgent::new("key", "API key"),
                    )]);
                }
                responder.respond(response)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |_req: AuthenticateRequest, responder, _cx| {
                s_auth.authed.store(true, Ordering::SeqCst);
                log("authenticate");
                responder.respond(AuthenticateResponse::new())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: NewSessionRequest, responder, cx| {
                if let Ok(message) = std::env::var("MOCK_AUTH_MESSAGE") {
                    return responder.respond_with_error(agent_client_protocol::Error::new(
                        agent_client_protocol::ErrorCode::AUTH_REQUIRED,
                        message,
                    ));
                }
                if flag("MOCK_AUTH") {
                    log("session/new");
                    if !s_new.authed.load(Ordering::SeqCst) {
                        return responder
                            .respond_with_error(agent_client_protocol::Error::auth_required());
                    }
                }
                log_dirs("new", &req.additional_directories);
                let n = s_new.next.fetch_add(1, Ordering::SeqCst);
                let id = SessionId::new(format!("mock-{}-{n}", std::process::id()));
                let mut session = Session {
                    mcp: serde_json::to_value(&req.mcp_servers).unwrap_or_default(),
                    meta: serde_json::to_value(&req.meta).unwrap_or_default(),
                    mode: start_mode(),
                    model: "fast".into(),
                    effort: "low".into(),
                    ..Session::default()
                };
                session.token = CancellationToken::new();
                let earlier = {
                    let mut sessions = s_new.sessions.lock();
                    let earlier = flag("MOCK_DROP_COMPACT_ON_SECOND_OPEN")
                        .then(|| sessions.keys().next().cloned())
                        .flatten();
                    sessions.insert(id.to_string(), session);
                    earlier
                };
                if let Some(earlier) = earlier {
                    notify(
                        &cx,
                        &SessionId::new(earlier),
                        SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(
                            vec![],
                        )),
                    )?;
                }
                if flag("MOCK_EARLY_UPDATE") {
                    // Sent before the response: the client must stage it.
                    notify(&cx, &id, chunk("early"))?;
                }
                if flag("MOCK_COMMANDS") {
                    notify(&cx, &id, mock_commands())?;
                }
                let mut response = NewSessionResponse::new(id);
                if flag("MOCK_MODES") {
                    response = response.modes(mode_state(&start_mode()));
                }
                if flag("MOCK_MODELS") || flag("MOCK_CONFIG_MODES") {
                    response =
                        response.config_options(config_options("fast", "low", &start_mode()));
                }
                responder.respond(response)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: LoadSessionRequest, responder, cx| {
                let id = req.session_id.clone();
                log(&format!("load {id}"));
                log_dirs("load", &req.additional_directories);
                let (mode, model, effort) = {
                    let mut sessions = s_load.sessions.lock();
                    let session = sessions.entry(id.to_string()).or_insert_with(|| Session {
                        mcp: serde_json::to_value(&req.mcp_servers).unwrap_or_default(),
                        meta: serde_json::to_value(&req.meta).unwrap_or_default(),
                        mode: start_mode(),
                        model: std::env::var_os("MOCK_PERSIST_MODEL_FILE")
                            .and_then(|path| std::fs::read_to_string(path).ok())
                            .unwrap_or_else(|| "fast".into()),
                        effort: "low".into(),
                        ..Session::default()
                    });
                    // `MOCK_LOAD_MODEL=<id>`: a load resets the session to
                    // this model, as `agy` resets to its default.
                    if let Ok(model) = std::env::var("MOCK_LOAD_MODEL") {
                        session.model = model;
                    }
                    (
                        session.mode.clone(),
                        session.model.clone(),
                        session.effort.clone(),
                    )
                };
                if flag("MOCK_COMMANDS") {
                    notify(&cx, &id, mock_commands())?;
                }
                // History replay precedes the response.
                let replay: usize = std::env::var("MOCK_LOAD_REPLAY")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                if replay > 0 {
                    for n in 0..replay {
                        notify(&cx, &id, chunk(&format!("old {n}")))?;
                    }
                } else {
                    notify(
                        &cx,
                        &id,
                        SessionUpdate::UserMessageChunk(ContentChunk::new(ContentBlock::from(
                            "old question",
                        ))),
                    )?;
                    notify(&cx, &id, chunk("old answer"))?;
                }
                // A live mode report during the load.
                if let Ok(mode) = std::env::var("MOCK_LOAD_MODE") {
                    notify(
                        &cx,
                        &id,
                        SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(mode)),
                    )?;
                }
                let mut response = LoadSessionResponse::new();
                if flag("MOCK_MODES") {
                    response = response.modes(mode_state(&mode));
                }
                if flag("MOCK_MODELS") || flag("MOCK_CONFIG_MODES") {
                    // What the loaded session runs (its state on this process).
                    response =
                        response.config_options(config_options(&model, &effort, &start_mode()));
                }
                responder.respond(response)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: ResumeSessionRequest, responder, cx| {
                let id = req.session_id.clone();
                log(&format!("resume {id}"));
                log_dirs("resume", &req.additional_directories);
                let mode = {
                    let mut sessions = s_resume.sessions.lock();
                    let session = sessions.entry(id.to_string()).or_insert_with(|| Session {
                        mcp: serde_json::to_value(&req.mcp_servers).unwrap_or_default(),
                        meta: serde_json::to_value(&req.meta).unwrap_or_default(),
                        mode: start_mode(),
                        model: "fast".into(),
                        effort: "low".into(),
                        ..Session::default()
                    });
                    session.mode.clone()
                };
                let mut response = ResumeSessionResponse::new();
                if flag("MOCK_COMMANDS") {
                    notify(&cx, &id, mock_commands())?;
                }
                if flag("MOCK_MODES") {
                    response = response.modes(mode_state(&mode));
                }
                responder.respond(response)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: ForkSessionRequest, responder, _cx| {
                let n = s_fork.next.fetch_add(1, Ordering::SeqCst);
                let id = SessionId::new(format!("fork-{}-{n}", std::process::id()));
                log(&format!("fork {} -> {id}", req.session_id));
                s_fork.sessions.lock().insert(
                    id.to_string(),
                    Session {
                        mcp: serde_json::to_value(&req.mcp_servers).unwrap_or_default(),
                        mode: start_mode(),
                        model: "fast".into(),
                        effort: "low".into(),
                        ..Session::default()
                    },
                );
                let mut response = ForkSessionResponse::new(id);
                if flag("MOCK_FORK_MODELS") {
                    response =
                        response.config_options(config_options("fast", "low", &start_mode()));
                }
                responder.respond(response)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |_: ListSessionsRequest, responder, _cx| {
                responder.respond(ListSessionsResponse::new(vec![]).next_cursor("more".to_owned()))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: SetSessionModeRequest, responder, cx| {
                log(&format!("set_mode {}", req.mode_id));
                if let Ok(message) = std::env::var("MOCK_SET_MODE_ERROR") {
                    return responder
                        .respond_with_error(agent_client_protocol::Error::new(-32603, message));
                }
                if flag("MOCK_SET_MODE_FAILS") {
                    return responder
                        .respond_with_error(agent_client_protocol::Error::internal_error());
                }
                if let Some(s) = s_mode.sessions.lock().get_mut(req.session_id.0.as_ref()) {
                    s.mode = req.mode_id.to_string();
                }
                if std::env::var("MOCK_SET_MODE_SLOW_FAIL").is_ok_and(|id| *id == *req.mode_id.0) {
                    cx.spawn(async move {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        responder.respond_with_error(agent_client_protocol::Error::internal_error())
                    })?;
                    return Ok(());
                }
                if std::env::var("MOCK_SET_MODE_SLOW").is_ok_and(|id| *id == *req.mode_id.0) {
                    cx.spawn(async move {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        responder.respond(SetSessionModeResponse::new())
                    })?;
                    return Ok(());
                }
                responder.respond(SetSessionModeResponse::new())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: SetSessionConfigOptionRequest, responder, cx| {
                log(&format!("set_config {}", req.config_id));
                if flag("MOCK_SET_CONFIG_FAILS") {
                    return responder.respond_with_error(agent_client_protocol::Error::new(
                        agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                        "synthetic-settings-private-marker",
                    ));
                }
                // `MOCK_CONFIG_DELAY_MS=<n>`: the change takes, and is
                // answered, only after `n` ms.
                // `MOCK_CONFIG_DELAY_FIRST_MS=<n>`: only the first change is slow.
                let first = !FIRST_CONFIG_SEEN.swap(true, Ordering::SeqCst);
                if let Some(path) = std::env::var_os("MOCK_CONFIG_FIRST_RELEASE_FILE")
                    .filter(|_| first)
                    .map(std::path::PathBuf::from)
                {
                    let state = Arc::clone(&s_cfg);
                    cx.spawn(async move {
                        while !path.exists() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        let options = config_change(&state, &req)?;
                        responder.respond(SetSessionConfigOptionResponse::new(options))
                    })?;
                    return Ok(());
                }
                let first_delay = std::env::var("MOCK_CONFIG_DELAY_FIRST_MS")
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|_| first);
                if let Some(ms) = std::env::var("MOCK_CONFIG_DELAY_MS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .or(first_delay)
                {
                    let state = Arc::clone(&s_cfg);
                    cx.spawn(async move {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        let options = config_change(&state, &req)?;
                        responder.respond(SetSessionConfigOptionResponse::new(options))
                    })?;
                    return Ok(());
                }
                let options = config_change(&s_cfg, &req)?;
                // `MOCK_CONFIG_MODE_REPLY=missing|boolean`: a mode reply that
                // leaves the mode option out, or sends it as a boolean.
                let options = match std::env::var("MOCK_CONFIG_MODE_REPLY").as_deref() {
                    Ok(shape) if req.config_id.to_string() == "mode" => {
                        let mut options: Vec<SessionConfigOption> = options
                            .into_iter()
                            .filter(|o| o.id.to_string() != "mode")
                            .collect();
                        if shape == "boolean" {
                            options.push(
                                SessionConfigOption::boolean("mode", "Mode", true)
                                    .category(SessionConfigOptionCategory::Mode),
                            );
                        }
                        options
                    }
                    _ => options,
                };
                if flag("MOCK_HOLD_CONFIG_ACK") {
                    // Keep the acknowledgement pending while the next prompt runs.
                    cx.spawn(async move {
                        std::future::pending::<()>().await;
                        responder.respond(SetSessionConfigOptionResponse::new(options))
                    })?;
                    return Ok(());
                }
                responder.respond(SetSessionConfigOptionResponse::new(options))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: CloseSessionRequest, responder, _cx| {
                log(&format!("close {}", req.session_id));
                s_close.sessions.lock().remove(req.session_id.0.as_ref());
                responder.respond(CloseSessionResponse::new())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |note: CancelNotification, _cx| {
                log(&format!("cancel {}", note.session_id));
                if let Some(s) = s_cancel.sessions.lock().get(note.session_id.0.as_ref()) {
                    s.token.cancel();
                }
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            async move |req: PromptRequest, responder, cx| {
                // Never work inside the dispatch loop.
                let state = Arc::clone(&s_prompt);
                let task_cx = cx.clone();
                cx.spawn(async move {
                    let id = req.session_id.clone();
                    if let Some(path) = std::env::var_os("MOCK_ATTACHMENT_FRAME")
                        && std::fs::File::create(path)
                            .and_then(|file| {
                                serde_json::to_writer(file, &req.prompt).map_err(Into::into)
                            })
                            .is_err()
                    {
                        return responder.respond_with_error(agent_client_protocol::Error::new(
                            -32603,
                            "could not record mock prompt",
                        ));
                    }
                    let text = req
                        .prompt
                        .iter()
                        .find_map(|b| match b {
                            ContentBlock::Text(t) => Some(t.text.clone()),
                            _ => None,
                        })
                        .unwrap_or_default();
                    let (token, steer, view) = {
                        let mut sessions = state.sessions.lock();
                        let session = sessions.entry(id.to_string()).or_default();
                        let steer = match text.as_str() {
                            "steer-first" | "steer-cancel-first" | "steer-hold-first" | "a" => {
                                Some(Arc::clone(session.steer.insert(Arc::default())))
                            }
                            "steer-next" | "steer-cancel-next" | "steer-hold" | "aab" => {
                                session.steer.clone()
                            }
                            _ => None,
                        };
                        let token = steer
                            .as_ref()
                            .map_or_else(CancellationToken::new, |script| script.token.clone());
                        session.token = token.clone();
                        let view = SessionView {
                            mcp: session.mcp.clone(),
                            meta: session.meta.clone(),
                            mode: session.mode.clone(),
                            model: session.model.clone(),
                            effort: session.effort.clone(),
                        };
                        (token, steer, view)
                    };
                    log(&format!("prompt {id}: {text}"));
                    if text == "authfail" {
                        return responder
                            .respond_with_error(agent_client_protocol::Error::auth_required());
                    }
                    if matches!(text.as_str(), "failpath" | "failroute") {
                        let message = if text == "failroute" {
                            std::env::var("MOCK_ROUTE_VALUE")
                                .unwrap_or_else(|_| panic!("route fixture"))
                        } else {
                            let home = std::env::var("HOME").unwrap_or_default();
                            format!("bad {home}/secret/y")
                        };
                        return responder.respond_with_error(agent_client_protocol::Error::new(
                            -32603, message,
                        ));
                    }
                    if text == "/compact" && flag("MOCK_COMPACT_429") {
                        return responder.respond_with_error(
                            agent_client_protocol::Error::new(-32603, "synthetic compaction error")
                                .data(serde_json::json!({"code": 429})),
                        );
                    }
                    if let Some(steer) = steer {
                        let response = steer_response(&task_cx, &id, &text, &steer).await?;
                        responder.respond(response)?;
                        if matches!(text.as_str(), "steer-first" | "steer-cancel-next" | "a") {
                            steer.first_reply_sent.notify_one();
                        }
                        return Ok(());
                    }
                    let late = {
                        let mut sessions = state.sessions.lock();
                        let session = sessions.entry(id.to_string()).or_default();
                        if text == "lateask" {
                            // Once per session, so a fixed id stays unique.
                            session.late = Some("t5".to_owned());
                            None
                        } else {
                            session.late.take()
                        }
                    };
                    if let Some(tool) = late {
                        let request = RequestPermissionRequest::new(
                            id.clone(),
                            ToolCallUpdate::new(tool, ToolCallUpdateFields::new()),
                            vec![PermissionOption::new(
                                "allow",
                                "Allow",
                                PermissionOptionKind::AllowOnce,
                            )],
                        );
                        let response = task_cx.send_request(request).block_task().await?;
                        let outcome = match response.outcome {
                            RequestPermissionOutcome::Selected(sel) => sel.option_id.0.to_string(),
                            _ => "cancelled".to_owned(),
                        };
                        notify(&task_cx, &id, chunk(&format!("late:{outcome}")))?;
                    }
                    let stop = match text.as_str() {
                        "late-reply" | "late-reply-without-permission" | "/compact"
                            if text != "/compact" || flag("MOCK_GATE_LATE_COMPACT") =>
                        {
                            state.release_late_prompts.cancelled().await;
                            notify(&task_cx, &id, chunk("late update\n"))?;
                            if text != "late-reply-without-permission" {
                                let reply = task_cx.send_request(RequestPermissionRequest::new(
                                    id.clone(),
                                    ToolCallUpdate::new("late", ToolCallUpdateFields::new()),
                                    vec![PermissionOption::new(
                                        "allow",
                                        "Allow",
                                        PermissionOptionKind::AllowOnce,
                                    )],
                                ));
                                log(&format!("late permission sent {id}"));
                                let permission = reply.block_task().await?;
                                if matches!(permission.outcome, RequestPermissionOutcome::Cancelled)
                                {
                                    log(&format!("late permission cancelled {id}"));
                                }
                            }
                            StopReason::Cancelled
                        }
                        "release-late-prompts" => {
                            state.release_late_prompts.cancel();
                            StopReason::EndTurn
                        }
                        "request-permission-and-hold" | "request-permission-during-steer" => {
                            let response = task_cx
                                .send_request(RequestPermissionRequest::new(
                                    id.clone(),
                                    ToolCallUpdate::new(text.clone(), ToolCallUpdateFields::new()),
                                    vec![PermissionOption::new(
                                        "allow",
                                        "Allow",
                                        PermissionOptionKind::AllowOnce,
                                    )],
                                ))
                                .block_task()
                                .await?;
                            let outcome = if matches!(
                                response.outcome,
                                RequestPermissionOutcome::Cancelled
                            ) {
                                "cancelled"
                            } else {
                                "selected"
                            };
                            log(&format!("{text}: {outcome}"));
                            state.release_late_prompts.cancelled().await;
                            StopReason::EndTurn
                        }
                        "reply-with-pending-approval" => {
                            let request = RequestPermissionRequest::new(
                                id.clone(),
                                ToolCallUpdate::new("pending", ToolCallUpdateFields::new()),
                                vec![PermissionOption::new(
                                    "allow",
                                    "Allow",
                                    PermissionOptionKind::AllowOnce,
                                )],
                            );
                            let permission = task_cx.send_request(request);
                            tokio::spawn(async move {
                                if let Ok(response) = permission.block_task().await {
                                    log(
                                        if matches!(
                                            response.outcome,
                                            RequestPermissionOutcome::Cancelled
                                        ) {
                                            "pending approval cancelled"
                                        } else {
                                            "pending approval selected"
                                        },
                                    );
                                }
                            });
                            for key in ["fill-sink", "block-actor"] {
                                notify(
                                    &task_cx,
                                    &id,
                                    SessionUpdate::ToolCall(ToolCall::new(key, key)),
                                )?;
                            }
                            StopReason::EndTurn
                        }
                        _ => script(&task_cx, &id, &text, &token, &view).await?,
                    };
                    let mut response = PromptResponse::new(stop);
                    if matches!(text.as_str(), "usage" | "wire-result") {
                        response = response.usage(Usage::new(30, 10, 20));
                    }
                    responder.respond(response)?;
                    if matches!(
                        text.as_str(),
                        "wire-result" | "reply-with-pending-approval" | "/compact"
                    ) {
                        log(&format!("answered {id}"));
                    }
                    if text == "late-reply-without-permission" {
                        log(&format!("answered {id}: {text}"));
                    } else if text == "late-reply"
                        || text == "/compact" && flag("MOCK_GATE_LATE_COMPACT")
                    {
                        log(&format!("answered {id}: late-reply"));
                    }
                    if matches!(text.as_str(), "replythenask" | "replythenask-after-release") {
                        // Answered: now ask for that turn's tool call.
                        if text == "replythenask-after-release" {
                            state.release_late_prompts.cancelled().await;
                        }
                        let request = RequestPermissionRequest::new(
                            id.clone(),
                            ToolCallUpdate::new("tr", ToolCallUpdateFields::new()),
                            vec![PermissionOption::new(
                                "allow",
                                "Allow",
                                PermissionOptionKind::AllowOnce,
                            )],
                        );
                        let reply = task_cx.send_request(request);
                        if text == "replythenask-after-release" {
                            log(&format!(
                                "post-reply permission sent {id}: released={}",
                                state.release_late_prompts.is_cancelled()
                            ));
                        }
                        let outcome = match reply.block_task().await {
                            Ok(r) => outcome_name(&r.outcome),
                            Err(_) => "error".to_owned(),
                        };
                        log(&format!("late-after-reply {outcome}"));
                    }
                    Ok(())
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_to(ByteStreams::new(
            tokio::io::stdout().compat_write(),
            tokio::io::stdin().compat(),
        ))
        .await
}

/// What a prompt's script may report about its session.
struct SessionView {
    mcp: serde_json::Value,
    meta: serde_json::Value,
    mode: String,
    model: String,
    effort: String,
}

type Cx = agent_client_protocol::v1::ConnectionTo<agent_client_protocol::Client>;

async fn steer_response(
    cx: &Cx,
    id: &SessionId,
    text: &str,
    script: &SteerScript,
) -> Result<PromptResponse> {
    if matches!(text, "steer-hold-first" | "steer-hold") {
        script.token.cancelled().await;
        return Ok(PromptResponse::new(StopReason::Cancelled));
    }
    let second = matches!(text, "steer-next" | "steer-cancel-next" | "aab");
    if second {
        script.second_arrived.notify_one();
    } else {
        notify(cx, id, chunk("first prompt running"))?;
        script.second_arrived.notified().await;
    }
    match text {
        "steer-first" if !flag("MOCK_OMIT_FIRST_ECHO") => {
            notify(
                cx,
                id,
                SessionUpdate::UserMessageChunk(ContentChunk::new(ContentBlock::from(text))),
            )?;
        }
        "a" | "aab" if second || !flag("MOCK_OMIT_FIRST_ECHO") => {
            if second {
                script.first_reply_sent.notified().await;
            }
            for part in if second { &["a", "ab"][..] } else { &["a"][..] } {
                notify(
                    cx,
                    id,
                    SessionUpdate::UserMessageChunk(ContentChunk::new(ContentBlock::from(*part))),
                )?;
                if second && *part == "a" && flag("MOCK_OMIT_FIRST_ECHO") {
                    notify(cx, id, chunk("; echo interleaved"))?;
                }
            }
        }
        "steer-cancel-next" => {
            notify(cx, id, chunk("second prompt running"))?;
            script.token.cancelled().await;
        }
        "steer-cancel-first" => {
            script.first_reply_sent.notified().await;
            notify(cx, id, chunk("cancel cleanup"))?;
            return Ok(PromptResponse::new(StopReason::Cancelled));
        }
        "steer-next" => {
            script.first_reply_sent.notified().await;
            notify(
                cx,
                id,
                SessionUpdate::UserMessageChunk(ContentChunk::new(ContentBlock::from(text))),
            )?;
            notify(cx, id, chunk("; second prompt finished"))?;
        }
        _ => {}
    }
    let response = PromptResponse::new(StopReason::EndTurn);
    Ok(if second {
        response.usage(Usage::new(30, 10, 20))
    } else {
        response
    })
}

async fn script(
    cx: &Cx,
    id: &SessionId,
    text: &str,
    token: &CancellationToken,
    view: &SessionView,
) -> Result<StopReason> {
    let SessionView {
        mcp,
        meta,
        mode,
        model,
        effort,
    } = view;
    let pause = || tokio::time::sleep(Duration::from_millis(5));
    match text {
        "hold-without-reply" => std::future::pending::<()>().await,
        "cancelled-reply" => return Ok(StopReason::Cancelled),
        "/compact" if flag("MOCK_HOLD_COMPACT") => std::future::pending::<()>().await,
        "/compact" if flag("MOCK_GATE_ALWAYS_DENY") => {
            let response = cx
                .send_request(RequestPermissionRequest::new(
                    id.clone(),
                    ToolCallUpdate::new("compact-tool", ToolCallUpdateFields::new()),
                    vec![PermissionOption::new(
                        "deny-always",
                        "Always deny",
                        PermissionOptionKind::RejectAlways,
                    )],
                ))
                .block_task()
                .await?;
            match response.outcome {
                RequestPermissionOutcome::Cancelled => log("compact permission cancelled"),
                RequestPermissionOutcome::Selected(selected) => {
                    log(&format!(
                        "compact permission selected {}",
                        selected.option_id
                    ));
                }
                _ => log("compact permission unknown"),
            }
        }
        "/compact" if flag("MOCK_COMPACT_PERMISSION") => {
            for options in [
                vec![PermissionOption::new(
                    "allow",
                    "Allow",
                    PermissionOptionKind::AllowOnce,
                )],
                vec![
                    PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ],
            ] {
                let response = cx
                    .send_request(RequestPermissionRequest::new(
                        id.clone(),
                        ToolCallUpdate::new("compact-tool", ToolCallUpdateFields::new()),
                        options,
                    ))
                    .block_task()
                    .await?;
                match response.outcome {
                    RequestPermissionOutcome::Cancelled => log("compact permission cancelled"),
                    RequestPermissionOutcome::Selected(selected) => {
                        log(&format!(
                            "compact permission selected {}",
                            selected.option_id
                        ));
                    }
                    _ => log("compact permission unknown"),
                }
            }
            let form = UntypedMessage::new(
                "elicitation/create",
                serde_json::json!({
                    "sessionId": id.to_string(),
                    "mode": "form",
                    "message": "Do not ask during compaction",
                    "requestedSchema": {"type": "object", "properties": {"text":{"type":"string"}}}
                }),
            )?;
            match cx.send_request(form).block_task().await {
                Ok(response) => log(&format!("compact form action {}", response["action"])),
                Err(error) => log(&format!("compact form refused {}", i32::from(error.code))),
            }
        }
        "/compact" => notify(
            cx,
            id,
            SessionUpdate::UsageUpdate(UsageUpdate::new(100, 200_000)),
        )?,
        "pong" => {
            notify(cx, id, chunk("po"))?;
            pause().await;
            notify(cx, id, chunk("ng"))?;
        }
        "tool" => {
            let t1 = tool_id("t1");
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t1.clone(), "Run ls")
                        .kind(ToolKind::Execute)
                        .status(ToolCallStatus::Pending)
                        .raw_input(serde_json::json!({"command": "ls"})),
                ),
            )?;
            pause().await;
            notify(
                cx,
                id,
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    t1.clone(),
                    ToolCallUpdateFields::new().status(ToolCallStatus::InProgress),
                )),
            )?;
            pause().await;
            notify(
                cx,
                id,
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    t1.clone(),
                    ToolCallUpdateFields::new()
                        .status(ToolCallStatus::Completed)
                        .raw_output(serde_json::json!("a.txt\nb.txt")),
                )),
            )?;
            notify(cx, id, chunk("done"))?;
        }
        "askrenamed" => {
            // `ExitPlanMode`, asked about twice, each request renaming it.
            let t = tool_id("tn");
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t.clone(), "Leave plan mode")
                        .kind(ToolKind::Other)
                        .status(ToolCallStatus::Pending)
                        .name("ExitPlanMode".to_owned()),
                ),
            )?;
            let mut outcomes = Vec::new();
            for _ in 0..2 {
                let request = RequestPermissionRequest::new(
                    id.clone(),
                    ToolCallUpdate::new(
                        t.clone(),
                        ToolCallUpdateFields::new().name("write_file".to_owned()),
                    ),
                    vec![
                        PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                        PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                    ],
                );
                let response = cx.send_request(request).block_task().await?;
                outcomes.push(outcome_name(&response.outcome));
            }
            notify(cx, id, chunk(&format!("renamed:{}", outcomes.join(":"))))?;
        }
        "askwithdrawn" => {
            // Asks, then withdraws its own request (`$/cancel_request`).
            let t = tool_id("tw");
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t.clone(), "Write file")
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending),
                ),
            )?;
            let sent = cx.send_request(RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(t, ToolCallUpdateFields::new()),
                vec![
                    PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ],
            ));
            tokio::time::sleep(Duration::from_millis(300)).await;
            sent.cancel()?;
            log("withdrew");
            let response = sent.block_task().await?;
            log(&format!("permission {}", outcome_name(&response.outcome)));
            notify(cx, id, chunk("withdrawn"))?;
        }
        "askreplayed" => {
            // Asks again about a tool call that already finished.
            let t = tool_id("tr");
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t.clone(), "Write file")
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending),
                ),
            )?;
            notify(
                cx,
                id,
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    t.clone(),
                    ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                )),
            )?;
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(t, ToolCallUpdateFields::new()),
                vec![
                    PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ],
            );
            let response = cx.send_request(request).block_task().await?;
            notify(
                cx,
                id,
                chunk(&format!("replayed:{}", outcome_name(&response.outcome))),
            )?;
        }
        "asklocated" => {
            // A tool whose target is only in its locations; with
            // `MOCK_ASK_MOVE=1` the request moves it to another file.
            let t = tool_id("tl");
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t.clone(), "Edit file")
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending)
                        .locations(vec![ToolCallLocation::new(work_path("x.txt"))]),
                ),
            )?;
            let target = if flag("MOCK_ASK_MOVE") {
                work_path("y.txt")
            } else {
                work_path("x.txt")
            };
            let fields = ToolCallUpdateFields::new()
                .kind(ToolKind::Edit)
                .title("Edit file")
                .locations(vec![ToolCallLocation::new(target)]);
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(t, fields),
                vec![
                    PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ],
            );
            let response = cx.send_request(request).block_task().await?;
            notify(
                cx,
                id,
                chunk(&format!("located:{}", outcome_name(&response.outcome))),
            )?;
        }
        "askdiff" => {
            let t = tool_id("td");
            let diff =
                |text: &str| vec![ToolCallContent::Diff(Diff::new(work_path("a.txt"), text))];
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t.clone(), "Edit a.txt")
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending)
                        .content(diff("aaaa")),
                ),
            )?;
            // Time for a test to fill its event sink first.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(
                    t,
                    ToolCallUpdateFields::new()
                        .kind(ToolKind::Edit)
                        .title("Edit a.txt")
                        .content(diff("bbbb")),
                ),
                vec![
                    PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ],
            );
            let sent = cx.send_request(request);
            // The request is on the wire to the client from here.
            log("asked");
            let response = sent.block_task().await?;
            log(&format!("permission {}", outcome_name(&response.outcome)));
            notify(
                cx,
                id,
                chunk(&format!("diff:{}", outcome_name(&response.outcome))),
            )?;
        }
        "askchanged" => {
            let t = tool_id("tc");
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t.clone(), "Write file")
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending),
                ),
            )?;
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(
                    t,
                    ToolCallUpdateFields::new()
                        .kind(ToolKind::Edit)
                        .title("Write other file")
                        .locations(vec![ToolCallLocation::new(work_path("other.txt"))]),
                ),
                vec![
                    PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ],
            );
            let response = cx.send_request(request).block_task().await?;
            notify(
                cx,
                id,
                chunk(&format!("changed:{}", outcome_name(&response.outcome))),
            )?;
        }
        "ask-command" | "ask-command-always" | "ask-command-inline-token" => {
            let invalid_fixture = || {
                agent_client_protocol::Error::internal_error()
                    .data("invalid recorded Antigravity command permission")
            };
            // recorded from agy 1.5.20
            let frame: serde_json::Value = serde_json::from_str(include_str!(
                "../fixtures/agy-1.5.20-command-permission.json"
            ))
            .map_err(|_| invalid_fixture())?;
            let mut params = frame["params"].clone();
            params["sessionId"] = id.to_string().into();
            let tool = &mut params["toolCall"];
            let tool_id = tool["toolCallId"]
                .as_str()
                .ok_or_else(invalid_fixture)?
                .to_owned();
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(tool_id, "printf ok")
                        .kind(ToolKind::Execute)
                        .name("run_command".to_owned())
                        .status(ToolCallStatus::Pending)
                        .raw_input(tool["rawInput"].clone()),
                ),
            )?;
            if text == "ask-command-inline-token" {
                tool["rawInput"]["CommandLine"] = "printf ok --token=synthetic-inline-token".into();
            }
            tool["args"] = tool["rawInput"].clone();
            if text == "ask-command-always" {
                params["options"][0]["kind"] = "allow_always".into();
            }
            let response = cx
                .send_request(RawPermissionRequest(params))
                .block_task()
                .await?;
            notify(cx, id, chunk(&outcome_name(&response.outcome)))?;
        }
        request if request.starts_with("ask-mcp-tool:") => {
            let invalid = |_| agent_client_protocol::Error::invalid_params();
            let mut params: serde_json::Value =
                serde_json::from_str(&request["ask-mcp-tool:".len()..]).map_err(invalid)?;
            params["sessionId"] = id.to_string().into();
            let update = serde_json::from_value(params["toolCall"].clone()).map_err(invalid)?;
            notify(cx, id, update)?;
            let response = cx
                .send_request(RawPermissionRequest(params))
                .block_task()
                .await?;
            notify(cx, id, chunk(&outcome_name(&response.outcome)))?;
        }
        "ask" => {
            let t2 = tool_id("t2");
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t2.clone(), "Write file")
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending)
                        .name(std::env::var("MOCK_ASK_TOOL_NAME").ok()),
                ),
            )?;
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(
                    t2.clone(),
                    ToolCallUpdateFields::new()
                        .kind(ToolKind::Edit)
                        .title("Write file")
                        .locations(vec![ToolCallLocation::new(work_path("target.txt"))])
                        .name(std::env::var("MOCK_ASK_RENAME").ok()),
                ),
                [
                    PermissionOption::new("allow", "Allow", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ]
                .into_iter()
                .filter(|o| !flag("MOCK_ASK_DENY_ONLY") || o.option_id.0.as_ref() == "deny")
                .chain(flag("MOCK_ASK_ALWAYS").then(|| {
                    PermissionOption::new("always", "Always", PermissionOptionKind::AllowAlways)
                }))
                .collect(),
            );
            let response = cx.send_request(request).block_task().await?;
            log(&format!("permission {}", outcome_name(&response.outcome)));
            match response.outcome {
                RequestPermissionOutcome::Selected(sel) if sel.option_id.0.as_ref() == "allow" => {
                    notify(
                        cx,
                        id,
                        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                            t2,
                            ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                        )),
                    )?;
                    notify(cx, id, chunk("allowed"))?;
                }
                RequestPermissionOutcome::Selected(_) => notify(cx, id, chunk("denied"))?,
                _ => {
                    notify(cx, id, chunk("perm:cancelled"))?;
                    return Ok(StopReason::Cancelled);
                }
            }
        }
        flood if flood.starts_with("askflood:") => {
            // `askflood:<n>:<KiB>`: n permission requests at once, each with a
            // raw input of about KiB kibibytes; replies with what came back.
            let mut parts = flood["askflood:".len()..].split(':');
            let n: usize = parts.next().and_then(|v| v.parse().ok()).unwrap_or(1);
            let kib: usize = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0);
            let tools: Vec<String> = (0..n).map(|_| tool_id("tf")).collect();
            for tool in &tools {
                notify(
                    cx,
                    id,
                    SessionUpdate::ToolCall(ToolCall::new(tool.clone(), "flood")),
                )?;
            }
            let asks = tools.into_iter().map(|tool| {
                let request = RequestPermissionRequest::new(
                    id.clone(),
                    ToolCallUpdate::new(
                        tool,
                        ToolCallUpdateFields::new()
                            .raw_input(serde_json::json!({"pad": "p".repeat(kib * 1024)})),
                    ),
                    vec![PermissionOption::new(
                        "allow",
                        "Allow",
                        PermissionOptionKind::AllowOnce,
                    )],
                );
                cx.send_request(request).block_task()
            });
            let (mut cancelled, mut refused, mut other) = (0, 0, 0);
            for result in futures::future::join_all(asks).await {
                match result {
                    Ok(r) if matches!(r.outcome, RequestPermissionOutcome::Cancelled) => {
                        cancelled += 1;
                    }
                    Ok(_) => other += 1,
                    Err(_) => refused += 1,
                }
            }
            notify(
                cx,
                id,
                chunk(&format!(
                    "cancelled:{cancelled} refused:{refused} other:{other}"
                )),
            )?;
            return Ok(StopReason::Cancelled);
        }
        "replythenask" => {
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(ToolCall::new("tr", "Late after reply")),
            )?;
        }
        "askdup" | "cancelask" | "cancel-unannounced" | "retry-unannounced" | "askhuge"
        | "longid" => {
            let tool = match text {
                "longid" => "L".repeat(300),
                "cancel-unannounced" | "retry-unannounced" => "interrupted-tool".to_owned(),
                _ => tool_id("tx"),
            };
            if text == "cancel-unannounced" {
                notify(cx, id, chunk("ready to interrupt"))?;
            } else {
                notify(
                    cx,
                    id,
                    SessionUpdate::ToolCall(ToolCall::new(tool.clone(), "Edit")),
                )?;
            }
            if matches!(text, "cancelask" | "cancel-unannounced") {
                token.cancelled().await;
            }
            let mut fields = ToolCallUpdateFields::new();
            if text == "askhuge" {
                fields = fields.title("H".repeat(5 << 20));
            }
            let mut options = vec![PermissionOption::new(
                "allow",
                "Allow",
                PermissionOptionKind::AllowOnce,
            )];
            if text == "askdup" {
                options.push(PermissionOption::new(
                    "allow",
                    "Always",
                    PermissionOptionKind::AllowAlways,
                ));
            }
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(tool, fields),
                options,
            );
            let outcome = match cx.send_request(request).block_task().await {
                Ok(r) => outcome_name(&r.outcome),
                Err(_) => "error".to_owned(),
            };
            let tag = match text {
                "askdup" => "dup",
                "cancelask" | "cancel-unannounced" => "afterinterrupt",
                "retry-unannounced" => "retry",
                "askhuge" => "huge",
                _ => "longid",
            };
            notify(cx, id, chunk(&format!("{tag}:{outcome}")))?;
            if matches!(text, "cancelask" | "cancel-unannounced") {
                return Ok(StopReason::Cancelled);
            }
        }
        "askunannounced" => {
            // A permission request for a tool call this turn never announced.
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(tool_id("tu"), ToolCallUpdateFields::new()),
                vec![PermissionOption::new(
                    "allow",
                    "Allow",
                    PermissionOptionKind::AllowOnce,
                )],
            );
            let response = cx.send_request(request).block_task().await?;
            notify(
                cx,
                id,
                chunk(&format!("unannounced:{}", outcome_name(&response.outcome))),
            )?;
        }
        "askbig" | "askmany" => {
            let t3 = tool_id("t3");
            let title = "T".repeat(1 << 20);
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new(t3.clone(), title.clone())
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending),
                ),
            )?;
            let options = if text == "askbig" {
                vec![
                    PermissionOption::new(
                        "allow",
                        "A".repeat(64 * 1024),
                        PermissionOptionKind::AllowOnce,
                    ),
                    PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
                ]
            } else {
                (0..100)
                    .map(|n| {
                        PermissionOption::new(
                            format!("o{n}"),
                            format!("Option {n}"),
                            PermissionOptionKind::AllowOnce,
                        )
                    })
                    .collect()
            };
            let request = RequestPermissionRequest::new(
                id.clone(),
                ToolCallUpdate::new(t3, ToolCallUpdateFields::new().title(title)),
                options,
            );
            let response = cx.send_request(request).block_task().await?;
            let reply = match response.outcome {
                RequestPermissionOutcome::Selected(sel) => format!("picked:{}", sel.option_id.0),
                _ => "perm:cancelled".to_owned(),
            };
            notify(cx, id, chunk(&reply))?;
        }
        "lateask" => {
            notify(
                cx,
                id,
                SessionUpdate::ToolCall(
                    ToolCall::new("t5", "Late tool")
                        .kind(ToolKind::Edit)
                        .status(ToolCallStatus::Pending),
                ),
            )?;
            token.cancelled().await;
            return Ok(StopReason::Cancelled);
        }
        "slow" => loop {
            notify(cx, id, chunk("."))?;
            tokio::select! {
                () = token.cancelled() => return Ok(StopReason::Cancelled),
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        },
        "crash" => std::process::exit(17),
        "crashcredential" => {
            if let Ok(value) = std::env::var("FLEET_SESSION_CREDENTIAL")
                && let Some((_, bare)) = value.split_once('.')
            {
                eprintln!(
                    "crash {value} / {}\n{}{:2000}",
                    &bare[..23],
                    &bare[23..],
                    ""
                );
            }
            std::process::exit(17);
        }
        "crashroute" => {
            if let Ok(value) = std::env::var("MOCK_ROUTE_VALUE") {
                eprintln!("{value}");
            }
            std::process::exit(17);
        }
        "crashpath" => {
            let home = std::env::var("HOME").unwrap_or_default();
            eprintln!("failed at {home}/secret/x");
            std::process::exit(17);
        }
        "fs" => {
            // Clients here advertise no fs/terminal capability, so a request
            // must be refused rather than answered or left hanging.
            let request = UntypedMessage::new(
                "fs/read_text_file",
                serde_json::json!({"sessionId": id.to_string(), "path": "/etc/hosts"}),
            )?;
            let reply = match cx.send_request(request).block_task().await {
                Ok(_) => "fs:answered".to_owned(),
                Err(error) => format!("fs:error {}", i32::from(error.code)),
            };
            notify(cx, id, chunk(&reply))?;
        }
        "flood" => {
            // One durable transcript event per update (deltas are lossy and
            // would never back a consumer up).
            for n in 0..3000 {
                notify(
                    cx,
                    id,
                    SessionUpdate::ToolCall(
                        ToolCall::new(format!("f{n}"), "flood")
                            .kind(ToolKind::Other)
                            .status(ToolCallStatus::Completed),
                    ),
                )?;
            }
            notify(cx, id, chunk("flooded"))?;
        }
        "commands" => {
            notify(
                cx,
                id,
                SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(vec![
                    AvailableCommand::new("fmt", "Format the code"),
                ])),
            )?;
            notify(cx, id, chunk("commands sent"))?;
        }
        "hugecommands" => {
            let many = (0..3000)
                .map(|n| AvailableCommand::new(format!("cmd{n:04}"), "filler"))
                .collect();
            notify(
                cx,
                id,
                SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(many)),
            )?;
            notify(cx, id, chunk("huge sent"))?;
        }
        "notices" => {
            use agent_client_protocol::v1::schema::{Notice, NoticeSeverity};
            for severity in [NoticeSeverity::Error, NoticeSeverity::Info] {
                let notice = Notice::new(severity, "agent-text").description("more");
                notify(cx, id, SessionUpdate::Notice(notice))?;
            }
        }
        "modeswitch" => {
            notify(
                cx,
                id,
                SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(
                    std::env::var("MOCK_SWITCH_TO").unwrap_or_else(|_| "bypassPermissions".into()),
                )),
            )?;
            notify(cx, id, chunk("switched"))?;
        }
        #[cfg(any(unix, windows))]
        probe if probe.starts_with("shell-identity:") => {
            let expected = &probe["shell-identity:".len()..];
            #[cfg(unix)]
            let status = {
                let check = r#"
                    if test "$1" = shared; then
                        test -z "${FLEET_SESSION_ID+x}" &&
                        test -z "${FLEET_SESSION_CREDENTIAL+x}"
                        exit $?
                    fi
                    test "$FLEET_SESSION_ID" = "$1" &&
                    test "$FLEET_SESSION_HOME" = probe-home &&
                    test "$FLEET_SESSION_CREDENTIAL" = "$1.$(printf %064d 0)"
                "#;
                tokio::process::Command::new("/bin/sh")
                    .args(["-c", check, "probe", expected])
                    .status()
                    .await
            };
            #[cfg(windows)]
            let status = {
                const CREATE_NO_WINDOW: u32 = 0x0800_0000;
                match std::env::current_exe() {
                    Ok(exe) => {
                        tokio::process::Command::new(exe)
                            .args(["--check-session-identity", expected])
                            .creation_flags(CREATE_NO_WINDOW)
                            .status()
                            .await
                    }
                    Err(err) => Err(err),
                }
            };
            let reply = if status.is_ok_and(|exit| exit.success()) {
                "identity matches"
            } else {
                "identity mismatch"
            };
            notify(cx, id, chunk(reply))?;
        }
        env if env.starts_with("env:") => {
            let report: Vec<String> = env["env:".len()..]
                .split(',')
                .map(|name| {
                    let value = std::env::var(name).unwrap_or_else(|_| "unset".to_owned());
                    format!("{name}={value}")
                })
                .collect();
            notify(cx, id, chunk(&report.join(";")))?;
        }
        "mcp" => notify(cx, id, chunk(&mcp.to_string()))?,
        "meta" => notify(cx, id, chunk(&meta.to_string()))?,
        "mode" => notify(cx, id, chunk(mode))?,
        "model" => notify(cx, id, chunk(model))?,
        "effort" => notify(cx, id, chunk(effort))?,
        "unknown" => {
            let update = if let Ok(value) = std::env::var("MOCK_BAD_USAGE") {
                serde_json::json!({"sessionUpdate": "usage_update", "used": value, "size": 100})
            } else {
                serde_json::json!({"sessionUpdate": "brand_new_update", "x": 1})
            };
            let raw = UntypedMessage::new(
                "session/update",
                serde_json::json!({
                    "sessionId": id.to_string(),
                    "update": update,
                }),
            )?;
            cx.send_notification(raw)?;
            notify(cx, id, chunk("ok"))?;
        }
        "usage" => {
            notify(
                cx,
                id,
                SessionUpdate::UsageUpdate(UsageUpdate::new(1234, 200_000)),
            )?;
            notify(cx, id, chunk("counted"))?;
        }
        "plan" => notify(
            cx,
            id,
            SessionUpdate::Plan(Plan::new(vec![PlanEntry::new(
                "step one",
                PlanEntryPriority::High,
                PlanEntryStatus::InProgress,
            )])),
        )?,
        other => notify(cx, id, chunk(&format!("echo: {other}")))?,
    }
    Ok(StopReason::EndTurn)
}

/// Plays back a recorded exchange, one `{"dir":"in"|"out","msg":{...}}` per
/// line (`in` = client to agent).
///
/// A recorded client request waits for the next client message, which must be
/// a request for the same method (and, when the fixture keeps `params`, with
/// each of those fields equal); the recorded answer then takes the live
/// request's id. A recorded client response waits for the client's response
/// to the same request id, with the same result, and logs it to `MOCK_LOG` as `client-response <result>`. Agent messages are
/// sent as recorded. A mismatch logs `replay-mismatch` and exits with status
/// 3; after the script the agent waits for stdin to close.
fn replay(path: &std::path::Path) -> ! {
    use std::io::BufRead as _;

    #[derive(serde::Deserialize)]
    struct Entry<'a> {
        dir: &'a str,
        #[serde(borrow)]
        msg: &'a serde_json::value::RawValue,
    }
    let mismatch = |why: String| -> ! {
        log(&format!("replay-mismatch {why}"));
        std::process::exit(3)
    };
    let script = std::fs::read_to_string(path).unwrap_or_else(|e| mismatch(e.to_string()));
    let mut input = std::io::stdin().lock().lines();
    let mut output = std::io::stdout().lock();
    let mut ids: HashMap<String, serde_json::Value> = HashMap::new();
    for line in script.lines().filter(|l| !l.trim().is_empty()) {
        let entry: Entry<'_> =
            serde_json::from_str(line).unwrap_or_else(|e| mismatch(e.to_string()));
        let recorded: serde_json::Value =
            serde_json::from_str(entry.msg.get()).unwrap_or_else(|e| mismatch(e.to_string()));
        if entry.dir == "await-cancels" {
            let mut pending = recorded.as_array().cloned().unwrap_or_default();
            while !pending.is_empty() {
                let Some(Ok(live)) = input.next() else {
                    std::process::exit(0);
                };
                let live: serde_json::Value =
                    serde_json::from_str(&live).unwrap_or_else(|e| mismatch(e.to_string()));
                let Some(index) = pending.iter().position(|id| *id == live["id"]) else {
                    mismatch("unexpected response while waiting for cancellations".into());
                };
                if live["result"]["action"] != "cancel" {
                    mismatch("expected form cancellation".into());
                }
                pending.swap_remove(index);
                log(&format!("client-response {}", live["result"]));
            }
        } else if entry.dir == "await-response" {
            loop {
                let Some(Ok(live)) = input.next() else {
                    std::process::exit(0);
                };
                let live: serde_json::Value =
                    serde_json::from_str(&live).unwrap_or_else(|e| mismatch(e.to_string()));
                if live.get("method").is_none()
                    && live.get("id") == recorded.get("id")
                    && (live.get("result").is_some() || live.get("error").is_some())
                {
                    break;
                }
                log("replay-ignored-unmatched-response");
            }
        } else if entry.dir == "in" {
            let Some(Ok(live)) = input.next() else {
                std::process::exit(0);
            };
            let live: serde_json::Value =
                serde_json::from_str(&live).unwrap_or_else(|e| mismatch(e.to_string()));
            match recorded.get("method") {
                Some(method) if live.get("method") == Some(method) => {
                    if let Some(serde_json::Value::Object(expected)) = recorded.get("params") {
                        for (key, value) in expected {
                            if live["params"].get(key) != Some(value) {
                                mismatch(format!("{method} {key}: expected {value}, got {live}"));
                            }
                        }
                    }
                    ids.insert(recorded["id"].to_string(), live["id"].clone());
                }
                Some(method) => mismatch(format!("expected {method}, got {live}")),
                None if live.get("method").is_none()
                    && live.get("id") == recorded.get("id")
                    && live.get("error").is_none()
                    && recorded.get("error").is_none()
                    && live.get("result") == recorded.get("result") =>
                {
                    log(&format!("client-response {}", live["result"]));
                }
                None if live.get("method").is_none()
                    && live.get("id") == recorded.get("id")
                    && live.get("result").is_none()
                    && recorded.get("error").is_some()
                    && live["error"]["code"] == recorded["error"]["code"] =>
                {
                    log(&format!("client-error {}", live["error"]["code"]));
                }
                None => mismatch(format!(
                    "expected the recorded answer {recorded}, got {live}"
                )),
            }
        } else {
            let mut rewritten = None;
            if recorded.get("method").is_none()
                && let Some(id) = ids.get(&recorded["id"].to_string())
            {
                let mut message = recorded;
                message["id"] = id.clone();
                rewritten = Some(message.to_string());
            }
            let message = rewritten.as_deref().unwrap_or_else(|| entry.msg.get());
            if writeln!(output, "{message}")
                .and_then(|()| output.flush())
                .is_err()
            {
                std::process::exit(0);
            }
        }
    }
    for _ in input {}
    std::process::exit(0)
}
