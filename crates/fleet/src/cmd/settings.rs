//! `fleet daemon settings [show]` and `fleet daemon settings set`.

use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_client::Client;
use fleet_protocol::handshake::feature::SCHEDULED_SENDS_USAGE_RESUME;
use fleet_protocol::{OnRestartInfo, UsageResumeInfo};
use serde::Serialize;

use crate::cli::SettingsCommand;
use crate::ctx::Ctx;
use crate::out::{json, line};

pub(crate) async fn run(ctx: &Ctx, command: Option<SettingsCommand>) -> Result<ExitCode> {
    let client = ctx.client().await?;
    super::interrupted::require_feature(&client)?;
    let usage = client.manifest().has_feature(SCHEDULED_SENDS_USAGE_RESUME);
    let (on_restart, usage_resume) = match command.unwrap_or(SettingsCommand::Show) {
        SettingsCommand::Show => (
            client.on_restart().await.context("read daemon settings")?,
            read_usage(&client, usage).await?,
        ),
        SettingsCommand::Set(set) => {
            if set.auto_resume_usage_limit.is_some() && !usage {
                bail!(
                    "this older fleetd has no usage-limit auto-resume; it works after the person restarts Fleet"
                );
            }
            let on_restart = match set.on_restart {
                Some(choice) => client
                    .set_on_restart(choice.stored())
                    .await
                    .context("set daemon settings")?,
                None => client.on_restart().await.context("read daemon settings")?,
            };
            let usage_resume = match set.auto_resume_usage_limit {
                Some(switch) => Some(
                    client
                        .set_usage_resume(switch.stored())
                        .await
                        .context("set daemon settings")?,
                ),
                None => read_usage(&client, usage).await?,
            };
            (on_restart, usage_resume)
        }
    };
    print(ctx, on_restart, usage_resume)?;
    Ok(ExitCode::SUCCESS)
}

async fn read_usage(client: &Client, supported: bool) -> Result<Option<UsageResumeInfo>> {
    if !supported {
        return Ok(None);
    }
    Ok(Some(
        client
            .usage_resume()
            .await
            .context("read daemon settings")?,
    ))
}

fn print(
    ctx: &Ctx,
    info: OnRestartInfo,
    usage_resume: Option<UsageResumeInfo>,
) -> std::io::Result<()> {
    let source = |stored: bool| if stored { "stored" } else { "default" };
    if ctx.json {
        return json(&SettingsView {
            on_restart: info.on_restart,
            stored: info.stored,
            auto_resume_usage_limit: usage_resume.map(|u| u.enabled),
            auto_resume_usage_limit_stored: usage_resume.map(|u| u.stored),
        });
    }
    let choice = info.on_restart.as_str().replace('_', "-");
    line(&format!("on-restart: {choice} ({})", source(info.stored)))?;
    line("applies: next fleetd start")?;
    if let Some(usage) = usage_resume {
        let state = if usage.enabled { "on" } else { "off" };
        line(&format!(
            "auto-resume-usage-limit: {state} ({})",
            source(usage.stored)
        ))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct SettingsView {
    on_restart: fleet_core::model::OnRestart,
    stored: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    auto_resume_usage_limit: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auto_resume_usage_limit_stored: Option<bool>,
}
