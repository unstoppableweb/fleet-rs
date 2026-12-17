use std::io::Read as _;
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_protocol::{MAX_FRAME_LEN, RequestBody, ResponseBody};
use serde_json::Value;

use crate::{cli::RunCommand, ctx::Ctx, out};

pub(crate) async fn tool(ctx: &Ctx, command: RunCommand) -> Result<ExitCode> {
    let RunCommand::Tool { name, arguments } = command else {
        return list_mcp(ctx).await;
    };
    let mut input = arguments.into_bytes();
    if input == b"-" {
        input.clear();
        let mut stdin = std::io::stdin().take(MAX_FRAME_LEN as u64 + 1);
        stdin.read_to_end(&mut input).context("read stdin")?;
        anyhow::ensure!(input.len() <= MAX_FRAME_LEN, "stdin exceeds the limit");
    }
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
