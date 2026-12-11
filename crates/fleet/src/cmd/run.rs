use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_protocol::{RequestBody, ResponseBody};
use serde_json::Value;

use crate::{cli::RunCommand, ctx::Ctx, out};

pub(crate) async fn tool(ctx: &Ctx, command: RunCommand) -> Result<ExitCode> {
    let RunCommand::Tool { name, arguments } = command;
    let args: Value = serde_json::from_str(&super::session::prompt_text(arguments)?)
        .context("parse tool arguments")?;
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
