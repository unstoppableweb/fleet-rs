use std::io::Read as _;
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_core::mcp_servers::MAX_MANAGED_MCP_LINE;
use fleet_protocol::request::BackgroundCommand;
use fleet_protocol::request::{ExtensionAction as Action, RunExtension};
use fleet_protocol::response::ExtensionOutcome as Ext;
use fleet_protocol::response::{BackgroundJob, JobStatus};
use fleet_protocol::{CallSessionMcpTool, ErrorCode, MAX_FRAME_LEN, RequestBody, ResponseBody};
use serde_json::Value;

use crate::{cli::RunCommand, ctx::Ctx, out};

async fn connect_tool_client(ctx: &Ctx) -> Result<fleet_client::Client> {
    if ctx.spawn.no_start {
        return ctx.client().await;
    }
    #[cfg(windows)]
    {
        connect_tool_client_with_clock(ctx, &crate::ctx::RealClock, ctx.spawn.timeout).await
    }
    #[cfg(not(windows))]
    {
        ctx.running_client()
            .await?
            .context("fleet daemon is not running")
    }
}

#[cfg(windows)]
async fn connect_tool_client_with_clock<C: crate::ctx::ProbeClock>(
    ctx: &Ctx,
    clock: &C,
    budget: std::time::Duration,
) -> Result<fleet_client::Client> {
    let res = ctx
        .running_client_with_clock_for(clock, &Ctx::connect_options(), budget)
        .await;
    tool_connect_result(ctx, res, Ctx::fallback_classify_deadline()).await
}

#[cfg(all(test, windows))]
async fn connect_tool_client_with_virtual_clock(
    ctx: &Ctx,
    budget: std::time::Duration,
) -> Result<fleet_client::Client> {
    let clock = crate::ctx::VirtualClock::with_io_timeout(std::time::Duration::from_secs(3));
    connect_tool_client_with_clock(ctx, &clock, budget).await
}

#[cfg(all(test, windows))]
async fn connect_tool_client_with_hook(
    ctx: &Ctx,
    budget: std::time::Duration,
    on_retryable: impl FnMut(&fleet_client::ClientError),
) -> Result<fleet_client::Client> {
    let res = ctx
        .running_client_with_hook(&Ctx::connect_options(), budget, on_retryable)
        .await;
    tool_connect_result(ctx, res, Ctx::fallback_classify_deadline()).await
}

#[cfg(windows)]
async fn tool_connect_result(
    ctx: &Ctx,
    running: Result<Option<fleet_client::Client>>,
    fallback_deadline: tokio::time::Instant,
) -> Result<fleet_client::Client> {
    match running {
        Ok(Some(client)) => Ok(client),
        Ok(None) => bail!("fleet daemon is not running"),
        Err(err) if Ctx::is_outdated_discovery_error(&err) => ctx
            .classify_starting_fallback("fleet run tool", fallback_deadline)
            .await?
            .context("fleet daemon is not running"),
        Err(err) => Err(err),
    }
}

fn input_bytes(arguments: String, limit: usize) -> Result<Vec<u8>> {
    let mut input = arguments.into_bytes();
    if input == b"-" {
        input.clear();
        let stdin = std::io::stdin();
        #[cfg(unix)]
        let stdin = std::fs::File::from(std::os::fd::AsFd::as_fd(&stdin).try_clone_to_owned()?);
        stdin
            .take(limit as u64 + 1)
            .read_to_end(&mut input)
            .context("read stdin")?;
        anyhow::ensure!(input.len() <= limit, "stdin exceeds the limit");
    } else {
        anyhow::ensure!(input.len() <= limit, "input exceeds the limit");
    }
    Ok(input)
}

pub(crate) async fn tool(ctx: &Ctx, command: RunCommand) -> Result<ExitCode> {
    let (name, arguments) = match command {
        RunCommand::Ext {
            session,
            extension,
            tool,
            arguments,
        } => {
            let request = extension_input(session, extension, tool, arguments);
            return Ok(run_extension(ctx, request).await);
        }
        RunCommand::Gh { command } => return Ok(github(ctx, command).await),
        RunCommand::Mcp { server: None, .. } => return list_mcp(ctx).await,
        RunCommand::Mcp {
            server: Some(server),
            tool,
            arguments,
        } => {
            return call_mcp(ctx, server, tool.context("missing tool name")?, arguments).await;
        }
        RunCommand::Tool { name, arguments } => (name, arguments),
        RunCommand::BackgroundCmd {
            get,
            stop,
            timeout,
            argv,
        } => {
            let command = match (get, stop) {
                (Some(id), _) => BackgroundCommand::Get(id),
                (_, Some(id)) => BackgroundCommand::Stop(id),
                _ => start_command(argv, timeout)?,
            };
            return background(ctx, command).await;
        }
    };
    let input = input_bytes(arguments, MAX_FRAME_LEN)?;
    let args: Value = serde_json::from_slice(&input).context("parse tool arguments")?;
    if !args.is_object() {
        bail!("tool arguments must be a JSON object");
    }
    let client = connect_tool_client(ctx).await?;
    let ResponseBody::ToolResult { text, is_error } =
        client.request(RequestBody::RunTool { name, args }).await?
    else {
        bail!("unexpected response to run_tool");
    };
    let output: Value = serde_json::from_str(&text).context("parse tool result")?;
    if is_error && !ctx.json {
        bail!(
            "{}",
            output["error"]["message"]
                .as_str()
                .unwrap_or("Fleet tool failed")
        );
    }
    out::json(&output)?;
    Ok(if is_error {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

fn extension_input(
    session: Option<String>,
    extension: Option<String>,
    tool: Option<String>,
    arguments: Option<String>,
) -> Option<RunExtension> {
    let session = session.map(|id| id.parse()).transpose().ok()?;
    let action = match (extension, tool, arguments) {
        (None, None, None) => Action::List,
        (Some(extension), None, None) => Action::Tools { extension },
        (Some(extension), Some(tool), Some(arguments)) => {
            let bytes = input_bytes(arguments, fleet_protocol::extension::MAX_FRAME).ok()?;
            Action::Call {
                extension,
                tool,
                arguments: serde_json::from_slice(&bytes).ok()?,
            }
        }
        _ => return None,
    };
    Some(RunExtension { session, action })
}

pub(crate) fn extension_note(json: bool, code: u8, message: &str) -> ExitCode {
    if json {
        out::json_note(&serde_json::json!({"code":code,"message":message}).to_string());
    } else {
        out::note(message);
    }
    ExitCode::from(code)
}

async fn extension_reply(ctx: &Ctx, request: RunExtension) -> Ext {
    let Ok(Some(client)) = ctx.running_client().await else {
        return Ext::Unavailable;
    };
    if !client.manifest().serves_method("run_extension") {
        return Ext::Unavailable;
    }
    let call = matches!(request.action, Action::Call { .. });
    let list = matches!(request.action, Action::List);
    let client = client.with_timeout(Some(std::time::Duration::from_secs(65)));
    let lost = if call { Ext::Unknown } else { Ext::Unavailable };
    let reply = client.request(RequestBody::RunExtension(request)).await;
    let Ok(ResponseBody::ExtensionOutcome(answer)) = reply else {
        return lost;
    };
    match answer {
        Ext::Extensions { .. } if !list => lost,
        Ext::Tools { .. } if call || list => lost,
        Ext::Result { .. }
        | Ext::StateNotSaved
        | Ext::StateTooLarge
        | Ext::StateUnreadable
        | Ext::Unknown
        | Ext::ReplyBusy
        | Ext::NotReleased
            if !call =>
        {
            lost
        }
        _ => answer,
    }
}

async fn run_extension(ctx: &Ctx, request: Option<RunExtension>) -> ExitCode {
    use crate::cli::{EXT_USAGE, EXT_WARNING};

    let Some(request) = request else {
        return extension_note(ctx.json, 2, EXT_USAGE);
    };
    let warning = match &request.action {
        Action::Call { extension, .. } | Action::Tools { extension }
            if extension == "checklist" =>
        {
            "This version of Fleet cannot run the checklist or save a list."
        }
        _ => EXT_WARNING,
    };
    extension_note(ctx.json, 0, warning);
    let answer = extension_reply(ctx, request).await;
    let code = u8::from(matches!(answer, Ext::Result { is_error: true, .. }));
    let failure = "Cannot write extension output. Do not repeat the call.";
    extension_output(ctx.json, answer, code)
        .unwrap_or_else(|_| extension_note(ctx.json, code, failure))
}

fn extension_output(json: bool, answer: Ext, status: u8) -> std::io::Result<ExitCode> {
    use crate::cli::EXT_USAGE;
    use crate::render::terminal_safe;
    use serde_json::json;

    let (code, message) = match answer {
        Ext::StateUnreadable => (3, "Fleet cannot read the saved list. The tool did not run."),
        Ext::StateNotSaved => (1, "Fleet did not save the change. Try again."),
        Ext::StateTooLarge => (
            1,
            "The list exceeds 1 MiB or a part exceeds 128 KiB. Fleet kept the previous list. Shorten the edit and try again.",
        ),
        Ext::InvalidInput => (2, EXT_USAGE),
        Ext::Unavailable => (3, "Extension unavailable. The tool did not run."),
        Ext::Busy => (3, "Busy, try again."),
        Ext::SessionBusy => (3, "Busy, try again. This session has two waiting calls."),
        Ext::EarlierWorker => (3, "An earlier worker may still be running."),
        Ext::StartFailed => (3, "The extension worker could not start."),
        Ext::ComponentRefused => (3, "The extension worker refused the component."),
        Ext::Refused {
            outside_input: true,
        } => (
            4,
            "Fleet refuses extension calls in chats marked as having outside input. Ask the person to start a new chat in the Fleet app.",
        ),
        Ext::Refused { .. } => (4, "Extension tool call refused."),
        Ext::MissingSession => (4, "A person must specify --session."),
        Ext::SessionOverride => (4, "An agent cannot specify --session."),
        Ext::Unknown => (5, "The tool may have run. Do not repeat the call."),
        Ext::NotReleased => (
            5,
            "The call may have run. The answer was not released. Do not repeat the call.",
        ),
        Ext::ReplyBusy => (
            5,
            "The call may have run. The answer could not be checked. Do not repeat the call.",
        ),
        Ext::Extensions {
            extensions,
            temporary,
        } => {
            if json {
                out::json(&json!({"extensions":extensions,"temporary":temporary}))?;
            } else {
                for name in extensions {
                    out::line(&terminal_safe(&name))?;
                }
            }
            return Ok(ExitCode::SUCCESS);
        }
        Ext::Tools { tools, temporary } => {
            if json {
                out::json(&json!({"tools":tools,"temporary":temporary}))?;
            } else {
                for tool in tools {
                    let schema = Value::Object(tool.input_schema);
                    let line = format!("{} {} {schema}", tool.name, tool.description);
                    out::line(&terminal_safe(&line))?;
                }
            }
            return Ok(ExitCode::SUCCESS);
        }
        Ext::Result {
            text,
            is_error,
            temporary,
        } => {
            if json {
                out::json(&json!({"text":text,"is_error":is_error,"temporary":temporary}))?;
            } else {
                out::line(&terminal_safe(&text))?;
            }
            return Ok(ExitCode::from(status));
        }
    };
    Ok(extension_note(json, code, message))
}

fn start_command(argv: Vec<String>, timeout: std::time::Duration) -> Result<BackgroundCommand> {
    Ok(BackgroundCommand::Start {
        argv,
        cwd: std::env::current_dir().context("read the working directory")?,
        path: std::env::var("PATH").ok(),
        timeout: Some(timeout),
    })
}

async fn background(ctx: &Ctx, command: BackgroundCommand) -> Result<ExitCode> {
    use fleet_client::ClientError::{Disconnected, Timeout};

    let starts = matches!(command, BackgroundCommand::Start { .. });
    let stops = matches!(command, BackgroundCommand::Stop(_));
    let client = connect_tool_client(ctx).await?;
    match client
        .request(RequestBody::BackgroundCommand(command))
        .await
    {
        Ok(ResponseBody::BackgroundJob(job)) if stops && job.status == JobStatus::Running => {
            if ctx.json {
                let mut reply = serde_json::to_value(&job)?;
                reply["stop_requested"] = true.into();
                out::json(&reply)?;
            } else {
                out::line(&format!("{} Stop requested", job.id))?;
            }
            Ok(ExitCode::SUCCESS)
        }
        Ok(ResponseBody::BackgroundJob(job)) => print_job(ctx, job),
        Err(error @ (Disconnected(_) | Timeout { .. })) if starts => {
            let words =
                "Result unknown. The job may have started. Do not retry. Inspect the worktree.";
            Err(crate::coded(crate::code_of(&error), anyhow::anyhow!(words)))
        }
        Err(error) => Err(error.into()),
        Ok(_) => bail!("unexpected response to background_command"),
    }
}

pub(super) fn print_job(ctx: &Ctx, job: BackgroundJob) -> Result<ExitCode> {
    if ctx.json {
        out::json(&job)?;
        return Ok(ExitCode::SUCCESS);
    }
    out::line(&format!("{} {}", job.id, job.status))?;
    for (name, tail, cut) in [
        ("stdout", job.stdout, job.stdout_cut),
        ("stderr", job.stderr, job.stderr_cut),
    ] {
        if cut || !tail.is_empty() {
            let suffix = if cut { " (truncated)" } else { "" };
            out::line(&format!("{name}{suffix}: {tail:?}"))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn github(ctx: &Ctx, command: crate::cli::GhCommand) -> ExitCode {
    use crate::cli::{GhCommand, GhPrCommand};
    use fleet_core::pull_request::{
        EXTERNAL_ROOT_GITHUB_REFUSAL, PR_VIEW_FIELDS, github_repo_parts,
    };
    use fleet_protocol::response::GithubRead;

    let GhCommand::Pr {
        command: GhPrCommand::View { number, repo, json },
    } = command;
    if github_repo_parts(&repo).is_none() {
        out::note("Specify a repository as OWNER/REPO.");
        return ExitCode::from(2);
    }
    let mut fields = Vec::new();
    for name in json.split(',').map(str::trim) {
        if !PR_VIEW_FIELDS.contains(&name) {
            out::note(&format!(
                "Unknown field. Available fields: {}",
                PR_VIEW_FIELDS.join(", ")
            ));
            return ExitCode::from(2);
        }
        if !fields.iter().any(|field| field == name) {
            fields.push(name.to_owned());
        }
    }
    let request = async {
        let client = ctx.running_client().await.ok()??;
        Some(
            client
                .request(RequestBody::GithubPrView {
                    repo,
                    number,
                    fields,
                })
                .await,
        )
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(65), request).await;
    let read = match result {
        Ok(Some(Ok(ResponseBody::GithubRead(read)))) => read,
        Ok(Some(Err(fleet_client::ClientError::Daemon(error))))
            if error.code == ErrorCode::Unauthorized
                && error.message == EXTERNAL_ROOT_GITHUB_REFUSAL =>
        {
            out::note(EXTERNAL_ROOT_GITHUB_REFUSAL);
            return ExitCode::from(70);
        }
        _ => {
            out::note(
                "Cannot read the pull request. Check the running daemon, local access and GitHub account.\nFor session callers: This works only in Claude sessions now. Support for Codex and ACP sessions comes later.",
            );
            return ExitCode::from(70);
        }
    };
    match read {
        GithubRead::View { login, fields } => {
            if fields
                .get("headRefOid")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
                || out::json(&fields).is_err()
            {
                out::note("Cannot return the pull request data.");
                return ExitCode::from(70);
            }
            out::note(&format!("GitHub account: {login}"));
            ExitCode::SUCCESS
        }
        GithubRead::Quota { retry_at } => {
            out::note(&format!("GitHub quota stop. Retry at {}.", retry_at.utc()));
            ExitCode::from(75)
        }
        GithubRead::HeadChanged => {
            out::note("The pull request head changed or the checks refer to a different head.");
            ExitCode::from(76)
        }
    }
}

async fn connect_mcp_client(ctx: &Ctx, unavailable: &'static str) -> Result<fleet_client::Client> {
    if ctx.spawn.no_start {
        return match ctx.client().await {
            Err(error)
                if !matches!(
                    error.downcast_ref::<fleet_client::ClientError>(),
                    Some(fleet_client::ClientError::StartDisabled(_))
                ) =>
            {
                Err(anyhow::anyhow!(unavailable))
            }
            result => result,
        };
    }
    ctx.running_client()
        .await
        .ok()
        .flatten()
        .context(unavailable)
}

async fn call_mcp(
    ctx: &Ctx,
    server: String,
    tool: String,
    input: Option<String>,
) -> Result<ExitCode> {
    let input = input_bytes(
        input.unwrap_or_else(|| "{}".into()),
        MAX_MANAGED_MCP_LINE.min(MAX_FRAME_LEN),
    )?;
    let Ok(Value::Object(arguments)) = serde_json::from_slice(&input) else {
        bail!("tool arguments must be a JSON object");
    };
    let body = RequestBody::CallSessionMcpTool(CallSessionMcpTool {
        server: server.parse()?,
        tool,
        arguments,
    });
    let client = connect_mcp_client(ctx, "unavailable: cannot call managed MCP tool").await?;
    let client = client.with_timeout(Some(std::time::Duration::from_secs(75)));
    let answer = client.request(body).await;
    let code = answer.as_ref().err().and_then(crate::code_of);
    let show = || match answer {
        Ok(ResponseBody::SessionMcpToolResult(result)) => {
            out::json(&result)?;
            Ok(if result.is_error == Some(true) {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            })
        }
        Err(fleet_client::ClientError::Timeout { .. }) => {
            bail!("managed MCP call timed out. The tool may have run.")
        }
        Err(error) => match error.code() {
            Some(ErrorCode::InvalidRequest) => bail!("invalid managed MCP payload"),
            Some(ErrorCode::Unauthorized) => {
                bail!("refused: this session cannot call this managed MCP tool")
            }
            Some(ErrorCode::Unsupported) => {
                bail!("unsupported: managed MCP calls require a stdio server")
            }
            Some(ErrorCode::ResourceExhausted) => bail!("unavailable: too many active requests"),
            Some(ErrorCode::Timeout) => bail!("managed MCP call timed out. The tool may have run."),
            _ => bail!("unavailable: cannot call managed MCP tool"),
        },
        _ => bail!("unavailable: cannot call managed MCP tool"),
    };
    show().map_err(|error| crate::coded(code, error))
}

async fn list_mcp(ctx: &Ctx) -> Result<ExitCode> {
    let request = async {
        let client =
            connect_mcp_client(ctx, "unavailable: cannot list managed MCP servers").await?;
        Ok::<_, anyhow::Error>(client.request(RequestBody::ListSessionMcpServers).await)
    };
    let answer = tokio::time::timeout(std::time::Duration::from_secs(5), request).await;
    let code = match &answer {
        Ok(Ok(Err(error))) => crate::code_of(error),
        Err(_) => Some(ErrorCode::Timeout),
        _ => None,
    };
    let show = || match answer {
        Ok(Ok(Ok(ResponseBody::SessionMcpServers(list))))
            if list.servers.len() <= fleet_core::plugins::MAX_ENABLED_MCP_SERVERS =>
        {
            out::json(&list)?;
            Ok(ExitCode::SUCCESS)
        }
        Ok(Ok(Err(error))) if error.code() == Some(fleet_protocol::ErrorCode::Unauthorized) => {
            bail!("refused: this session cannot list managed MCP servers")
        }
        Ok(Err(error)) => Err(error),
        _ => bail!("unavailable: cannot list managed MCP servers"),
    };
    show().map_err(|error| crate::coded(code, error))
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use crate::ctx::tests::{accept_one_mock_pipe, setup_bound_mock_home, write_private};
    use fleet_client::{ClientError, Paths, SpawnOptions};
    use std::time::Duration;

    #[tokio::test(flavor = "current_thread")]
    async fn windows_tool_client_waits_on_outdated_discovery_without_spawning() {
        let home = fleet_test_tempdir::tempdir().unwrap();
        let dp = fleet_daemon::config::Paths::new(home.path());
        let lock = fleet_daemon::server::InstanceLock::acquire(&dp)
            .await
            .unwrap();
        let ctx = Ctx {
            paths: Paths::new(home.path()),
            json: false,
            spawn: SpawnOptions {
                fleetd_bin: Some(home.path().join("missing-fleetd")),
                timeout: Duration::from_secs(3),
                ..SpawnOptions::default()
            },
        };
        let (cur, old) = (std::process::id(), u32::from(std::process::id() == 1) + 1);
        let disc = serde_json::json!({"pid": old, "started_at": 0, "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT, "socket": r"\\.\pipe\fleetd-000000000000cafe"});
        write_private(&ctx.paths.discovery, disc.to_string().as_bytes()).unwrap();
        let virtual_budget = Duration::from_millis(200);
        let starting_err = connect_tool_client_with_virtual_clock(&ctx, virtual_budget)
            .await
            .unwrap_err();
        let msg = starting_err.to_string();
        assert!(
            msg.contains("still starting") && msg.contains(&cur.to_string()),
            "{msg}"
        );
        // Bound lock reports verified starting PID even without starting.json.
        std::fs::remove_file(ctx.paths.run_dir.join("starting.json")).unwrap();
        let no_marker_err = connect_tool_client_with_virtual_clock(&ctx, virtual_budget)
            .await
            .unwrap_err();
        assert!(
            no_marker_err.to_string().contains("still starting")
                && no_marker_err.to_string().contains(&cur.to_string()),
            "{no_marker_err}"
        );
        let id_err = tool_connect_result(
            &ctx,
            Err(anyhow::Error::new(ClientError::ServerIdentity("id".into()))),
            tokio::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            id_err.downcast_ref::<ClientError>(),
            Some(ClientError::ServerIdentity(_))
        ));
        drop(lock);
        // Daemon exiting before fallback maps outdated error to "not running".
        let exited_err = tool_connect_result(
            &ctx,
            Err(anyhow::Error::new(ClientError::Io {
                context: "verify discovery pid".into(),
                source: fleet_core::win_ipc_acl::outdated_pipe_server_pid(old, cur),
            })),
            tokio::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(
            exited_err.to_string().contains("not running"),
            "{exited_err}"
        );
        let not_run = connect_tool_client(&ctx).await.unwrap_err();
        assert!(not_run.to_string().contains("not running"), "{not_run}");

        // Discovery catch-up mid-wait connects cleanly without spawning.
        let home2 = fleet_test_tempdir::tempdir().unwrap();
        let pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}70010002"));
        let inst = fleet_protocol::Nonce([0x44; 32]);
        let (ctx2, lf, dir_h) = setup_bound_mock_home(
            home2.path(),
            &pipe,
            b"tok-tool",
            inst,
            old,
            std::path::Path::new(r"\\.\pipe\fleetd-000000000000cafe"),
        )
        .unwrap();
        let good_disc = serde_json::json!({"pid": cur, "started_at": 0, "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT, "socket": pipe});
        let srv = tokio::spawn(accept_one_mock_pipe(
            pipe,
            b"tok-tool".to_vec(),
            inst,
            false,
        ));
        let disc_path = ctx2.paths.discovery.clone();
        let good_bytes = good_disc.to_string().into_bytes();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let mut seen_tx = Some(seen_tx);
        let updater = tokio::spawn(async move {
            seen_rx.await.unwrap();
            write_private(&disc_path, &good_bytes).unwrap();
        });
        let client = connect_tool_client_with_hook(&ctx2, ctx2.spawn.timeout, |err| {
            if err.is_outdated_discovery()
                && let Some(tx) = seen_tx.take()
            {
                let _ = tx.send(());
            }
        })
        .await
        .unwrap();
        assert!(
            seen_tx.is_none(),
            "retry branch must observe outdated discovery before catch-up"
        );
        assert_eq!(client.daemon().pid, cur);
        drop(client);
        updater.await.unwrap();
        srv.await.unwrap().unwrap();
        drop((lf, dir_h));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn windows_tool_client_connects_within_final_500ms_of_budget() {
        let home = fleet_test_tempdir::tempdir().unwrap();
        let (cur, old) = (std::process::id(), u32::from(std::process::id() == 1) + 1);
        let pipe = std::path::PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}70010003"));
        let inst = fleet_protocol::Nonce([0x45; 32]);
        let (ctx, lf, dir_h) = setup_bound_mock_home(
            home.path(),
            &pipe,
            b"tok-tool-late",
            inst,
            old,
            std::path::Path::new(r"\\.\pipe\fleetd-000000000000cafe"),
        )
        .unwrap();
        let good_disc = serde_json::json!({
            "pid": cur,
            "started_at": 0,
            "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT,
            "socket": pipe,
        });
        let srv = tokio::spawn(accept_one_mock_pipe(
            pipe,
            b"tok-tool-late".to_vec(),
            inst,
            false,
        ));
        let disc_path = ctx.paths.discovery.clone();
        let good_bytes = good_disc.to_string().into_bytes();
        let budget = Duration::from_secs(2);
        let started = tokio::time::Instant::now();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let mut seen_tx = Some(seen_tx);
        let updater = tokio::spawn(async move {
            seen_rx.await.unwrap();
            tokio::time::sleep_until(started + Duration::from_millis(1600)).await;
            write_private(&disc_path, &good_bytes).unwrap();
        });
        let client = connect_tool_client_with_hook(&ctx, budget, |err| {
            if err.is_outdated_discovery()
                && let Some(tx) = seen_tx.take()
            {
                let _ = tx.send(());
            }
        })
        .await
        .unwrap();
        assert!(
            seen_tx.is_none(),
            "retry branch must observe outdated discovery before late readiness"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(1500),
            "connection completed before final 500ms interval: {:?}",
            started.elapsed()
        );
        assert_eq!(client.daemon().pid, cur);
        drop(client);
        updater.await.unwrap();
        srv.await.unwrap().unwrap();
        drop((lf, dir_h));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn windows_no_start_mcp_client_bounds_outdated_discovery_wait() {
        use fleet_core::win_ipc_acl as acl;

        let home = fleet_test_tempdir::tempdir().unwrap();
        let cli = <crate::cli::Cli as clap::Parser>::parse_from([
            "fleet",
            "--no-start",
            "--home",
            home.path().to_str().unwrap(),
            "run",
            "mcp",
        ]);
        let ctx = Ctx::new(&cli);
        acl::ensure_private_dir(&ctx.paths.home).unwrap();
        acl::ensure_private_dir(&ctx.paths.run_dir).unwrap();
        let old = u32::from(std::process::id() == 1) + 1;
        let disc = serde_json::json!({"pid": old, "started_at": 0, "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT,
            "socket": r"\\.\pipe\fleetd-000000000000cafe"});
        write_private(&ctx.paths.discovery, disc.to_string().as_bytes()).unwrap();
        let lock = acl::open_private_file(&ctx.paths.run_dir.join("fleetd.lock"), true).unwrap();
        assert!(acl::try_lock_range(&lock, acl::INSTANCE_MARKER_OFFSET, 1, true).unwrap());
        let unavail = "unavailable: cannot list managed MCP servers";
        let started = tokio::time::Instant::now();
        let held = tokio::time::timeout(Duration::from_secs(5), connect_mcp_client(&ctx, unavail))
            .await
            .expect("no-start MCP connect must finish within 5s")
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(held.to_string(), unavail);
        drop(lock);
        let disabled =
            tokio::time::timeout(Duration::from_secs(5), connect_mcp_client(&ctx, unavail))
                .await
                .expect("no-start MCP connect without lock must finish within 5s")
                .unwrap_err();
        assert!(matches!(
            disabled.downcast_ref::<ClientError>(),
            Some(ClientError::StartDisabled(_))
        ));
    }
}
