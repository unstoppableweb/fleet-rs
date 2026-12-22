use std::io::Read as _;
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_core::mcp_servers::MAX_MANAGED_MCP_LINE;
use fleet_protocol::{CallSessionMcpTool, ErrorCode, MAX_FRAME_LEN, RequestBody, ResponseBody};
use serde_json::Value;

use crate::{cli::RunCommand, ctx::Ctx, out};

#[cfg(windows)]
async fn connect_tool_client(ctx: &Ctx) -> Result<fleet_client::Client> {
    connect_tool_client_with_clock(ctx, &crate::ctx::RealClock, ctx.spawn.timeout).await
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
    tool_connect_result(ctx, res).await
}

#[cfg(all(test, windows))]
async fn connect_tool_client_with_virtual_clock(
    ctx: &Ctx,
    budget: std::time::Duration,
) -> Result<fleet_client::Client> {
    let clock = crate::ctx::VirtualClock::with_io_timeout(std::time::Duration::from_secs(3));
    connect_tool_client_with_clock(ctx, &clock, budget).await
}

#[cfg(windows)]
async fn tool_connect_result(
    ctx: &Ctx,
    running: Result<Option<fleet_client::Client>>,
) -> Result<fleet_client::Client> {
    match running {
        Ok(Some(client)) => Ok(client),
        Ok(None) => bail!("fleet daemon is not running"),
        Err(err) if Ctx::is_outdated_discovery_error(&err) => {
            if let Some(pid) = ctx.starting_pid_async().await {
                bail!(
                    "fleetd is still starting (pid {pid}); retry `fleet run tool` once startup finishes"
                );
            }
            Err(err)
        }
        Err(err) => Err(err),
    }
}

fn input_bytes(arguments: String, limit: usize) -> Result<Vec<u8>> {
    let mut input = arguments.into_bytes();
    if input == b"-" {
        input.clear();
        let mut stdin = std::io::stdin().take(limit as u64 + 1);
        stdin.read_to_end(&mut input).context("read stdin")?;
        anyhow::ensure!(input.len() <= limit, "stdin exceeds the limit");
    } else {
        anyhow::ensure!(input.len() <= limit, "input exceeds the limit");
    }
    Ok(input)
}

pub(crate) async fn tool(ctx: &Ctx, command: RunCommand) -> Result<ExitCode> {
    let (name, arguments) = match command {
        RunCommand::Mcp { server: None, .. } => return list_mcp(ctx).await,
        RunCommand::Mcp {
            server: Some(server),
            tool,
            arguments,
        } => {
            return call_mcp(ctx, server, tool.context("missing tool name")?, arguments).await;
        }
        RunCommand::Tool { name, arguments } => (name, arguments),
    };
    let input = input_bytes(arguments, MAX_FRAME_LEN)?;
    let args: Value = serde_json::from_slice(&input).context("parse tool arguments")?;
    if !args.is_object() {
        bail!("tool arguments must be a JSON object");
    }
    #[cfg(windows)]
    let client = connect_tool_client(ctx).await?;
    #[cfg(not(windows))]
    let client = ctx
        .running_client()
        .await?
        .context("fleet daemon is not running")?;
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
    let Ok(Some(client)) = ctx.running_client().await else {
        bail!("unavailable: cannot call managed MCP tool");
    };
    let client = client.with_timeout(Some(std::time::Duration::from_secs(75)));
    match client.request(body).await {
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
    }
}

async fn list_mcp(ctx: &Ctx) -> Result<ExitCode> {
    let request = async {
        let Ok(Some(client)) = ctx.running_client().await else {
            return None;
        };
        Some(client.request(RequestBody::ListSessionMcpServers).await)
    };
    match tokio::time::timeout(std::time::Duration::from_secs(5), request).await {
        Ok(Some(Ok(ResponseBody::SessionMcpServers(list))))
            if list.servers.len() <= fleet_core::plugins::MAX_ENABLED_MCP_SERVERS =>
        {
            out::json(&list)?;
            Ok(ExitCode::SUCCESS)
        }
        Ok(Some(Err(error))) if error.code() == Some(fleet_protocol::ErrorCode::Unauthorized) => {
            bail!("refused: this session cannot list managed MCP servers")
        }
        _ => bail!("unavailable: cannot list managed MCP servers"),
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use fleet_client::{ClientError, Paths, SpawnOptions};
    use std::io::Write as _;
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
        let mut f = fleet_core::win_ipc_acl::create_private_file_new(&ctx.paths.discovery).unwrap();
        f.write_all(disc.to_string().as_bytes()).unwrap();
        drop(f);
        let virtual_budget = Duration::from_millis(200);
        let starting_err = connect_tool_client_with_virtual_clock(&ctx, virtual_budget)
            .await
            .unwrap_err();
        let msg = starting_err.to_string();
        assert!(
            msg.contains("still starting") && msg.contains(&cur.to_string()),
            "{msg}"
        );
        let id_err = tool_connect_result(
            &ctx,
            Err(anyhow::Error::new(ClientError::ServerIdentity("id".into()))),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            id_err.downcast_ref::<ClientError>(),
            Some(ClientError::ServerIdentity(_))
        ));
        std::fs::remove_file(ctx.paths.run_dir.join("starting.json")).unwrap();
        let raw_err = connect_tool_client_with_virtual_clock(&ctx, virtual_budget)
            .await
            .unwrap_err();
        assert!(Ctx::is_outdated_discovery_error(&raw_err));
        drop(lock);
        let not_run = connect_tool_client(&ctx).await.unwrap_err();
        assert!(not_run.to_string().contains("not running"), "{not_run}");
    }
}
