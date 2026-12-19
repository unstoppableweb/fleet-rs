use std::io::Read as _;
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_core::mcp_servers::MAX_MANAGED_MCP_LINE;
use fleet_protocol::{CallSessionMcpTool, ErrorCode, MAX_FRAME_LEN, RequestBody, ResponseBody};
use serde_json::Value;

use crate::{cli::RunCommand, ctx::Ctx, out};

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
