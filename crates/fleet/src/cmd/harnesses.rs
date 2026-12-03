//! `fleet harnesses`, `fleet harnesses show <harness>` and
//! `fleet harnesses set <harness> --setting-sources ...`.

use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_client::Client;
use fleet_core::Capabilities;
use fleet_core::capabilities::ModelInfo;
use fleet_core::model::HarnessKind;
use fleet_core::setting_sources::{SettingSource, SettingSources};
use fleet_protocol::{ClaudeSettingSources, HarnessInfo, SettingSourcesOrigin};
use serde::Serialize;

use crate::cli::{HarnessArg, HarnessesCommand, SettingSourcesArg};
use crate::ctx::Ctx;
use crate::out::{Table, json, line, note};

/// `fleet harnesses show --json`: the harness as listed, and its settings.
#[derive(Serialize)]
struct Shown<'a> {
    harness: &'a HarnessInfo,
    /// Claude only.
    #[serde(skip_serializing_if = "Option::is_none")]
    setting_sources: Option<ClaudeSettingSources>,
}

pub(crate) async fn run(ctx: &Ctx, command: Option<HarnessesCommand>) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command {
        None => {
            let harnesses = client.list_harnesses().await?;
            if ctx.json {
                json(&harnesses)?;
            } else {
                table(&harnesses).print("no harnesses registered")?;
            }
        }
        Some(HarnessesCommand::Show { harness }) => show(ctx, &client, harness).await?,
        Some(HarnessesCommand::Set {
            harness,
            setting_sources,
        }) => {
            // Clap requires at least one setting; there is only one so far.
            let Some(sources) = setting_sources else {
                bail!("nothing to set: pass --setting-sources");
            };
            let kind = HarnessKind::from(harness);
            if kind != HarnessKind::Claude {
                bail!(
                    "{} has no setting sources: only Claude Code reads settings files",
                    family(kind)
                );
            }
            let info = client
                .set_claude_setting_sources(sources.stored())
                .await
                .context("set the Claude setting sources")?;
            if ctx.json {
                json(&info)?;
            } else {
                for text in describe(info) {
                    line(&text)?;
                }
            }
            if sources == SettingSourcesArg::Default {
                note("forgot the stored choice: config.toml applies again (else none)");
            }
            note(
                "applies to Claude sessions started or resumed from now on; \
                 agents already running keep theirs until they next start",
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn show(ctx: &Ctx, client: &Client, harness: HarnessArg) -> Result<()> {
    let kind = HarnessKind::from(harness);
    let harnesses = client.list_harnesses().await?;
    let Some(info) = harnesses.iter().find(|h| h.kind == kind) else {
        bail!(
            "this fleetd does not run {} (see `fleet harnesses`)",
            family(kind)
        );
    };
    let setting_sources = if kind == HarnessKind::Claude {
        match client.claude_setting_sources().await {
            Ok(sources) => Some(sources),
            Err(e) => {
                note(&format!(
                    "setting sources: not reported by this fleetd ({e})"
                ));
                None
            }
        }
    } else {
        None
    };
    if ctx.json {
        return Ok(json(&Shown {
            harness: info,
            setting_sources,
        })?);
    }
    for text in details(info) {
        line(&text)?;
    }
    if let Some(sources) = setting_sources {
        for text in describe(sources) {
            line(&text)?;
        }
    }
    Ok(())
}

/// What a harness can do and run, for `show`.
fn details(info: &HarnessInfo) -> Vec<String> {
    let mut lines = vec![
        format!("harness:         {}", family(info.kind)),
        format!("features:        {}", features(&info.capabilities)),
    ];
    let model_lines = |models: &[ModelInfo], indent: &str| -> Vec<String> {
        models
            .iter()
            .map(|m| {
                let mut text = format!("{indent}{}", m.id);
                if m.is_default {
                    text.push_str(" (default)");
                }
                if !m.efforts.is_empty() {
                    let efforts: Vec<&str> = m
                        .efforts
                        .iter()
                        .map(compact_str::CompactString::as_str)
                        .collect();
                    text.push_str("  efforts: ");
                    text.push_str(&efforts.join(","));
                }
                text
            })
            .collect()
    };
    if !info.models.is_empty() {
        lines.push("models:".to_owned());
        lines.extend(model_lines(&info.models, "  "));
    }
    for agent in &info.agents {
        let default = info.default_agent.as_deref() == Some(agent.id.as_str());
        lines.push(format!(
            "agent:           {} ({}){}",
            agent.id,
            agent.display_name,
            if default { ", default" } else { "" }
        ));
        lines.extend(model_lines(&agent.models, "  "));
    }
    lines
}

/// `project, local`, or `none`.
fn sources_text(sources: SettingSources) -> String {
    if sources.is_empty() {
        "none".to_owned()
    } else {
        sources
            .iter()
            .map(SettingSource::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// The Claude setting sources, as `show` and `set` print them.
fn describe(info: ClaudeSettingSources) -> Vec<String> {
    let origin = match info.origin {
        SettingSourcesOrigin::Stored => "stored in fleetd (overrides config.toml)",
        SettingSourcesOrigin::Config => "config.toml [claude] setting_sources",
        SettingSourcesOrigin::Default => "default (nothing chosen, config.toml does not set it)",
        SettingSourcesOrigin::Unknown => "unknown to this fleet",
    };
    let config = info
        .config
        .map_or_else(|| "not set".to_owned(), sources_text);
    let mut lines = vec![
        format!("setting sources: {}", sources_text(info.sources)),
        format!("  from:          {origin}"),
        format!("  config.toml:   {config}"),
    ];
    if !info.sources.project {
        lines.push(
            "  note: without `project`, Claude agents ignore the repository's CLAUDE.md, \
             .claude/skills and .claude/settings.json"
                .to_owned(),
        );
    }
    lines
}

fn family(kind: HarnessKind) -> &'static str {
    match kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    }
}

/// Short list of what a harness can do, for the table.
fn features(caps: &Capabilities) -> String {
    let flags = [
        (caps.resume, "resume"),
        (caps.fork, "fork"),
        (caps.steer_mid_turn, "steer"),
        (caps.in_band_tools, "tools"),
        (caps.mcp_http, "mcp-http"),
        (caps.plugins, "plugins"),
        (caps.endpoint_routing, "endpoints"),
        (caps.model_select, "model"),
        (caps.reasoning_effort, "effort"),
        (caps.speed, "speed"),
    ];
    let names: Vec<&str> = flags
        .iter()
        .filter_map(|(on, name)| on.then_some(*name))
        .collect();
    if names.is_empty() {
        "-".into()
    } else {
        names.join(",")
    }
}

/// The model ids, with the effort levels of the first that has any
/// (`opus,sonnet,haiku  efforts: low,medium,high`), or `-`.
fn models(models: &[ModelInfo]) -> String {
    if models.is_empty() {
        return "-".into();
    }
    let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
    let efforts = models.iter().find(|m| !m.efforts.is_empty()).map(|m| {
        m.efforts
            .iter()
            .map(compact_str::CompactString::as_str)
            .collect::<Vec<_>>()
            .join(",")
    });
    match efforts {
        Some(levels) => format!("{}  efforts: {levels}", ids.join(",")),
        None => ids.join(","),
    }
}

fn table(harnesses: &[HarnessInfo]) -> Table {
    let mut table = Table::new(&["HARNESS", "AGENT", "NAME", "DEFAULT", "FEATURES", "MODELS"]);
    for harness in harnesses {
        let kind = family(harness.kind);
        if harness.agents.is_empty() {
            table.row(vec![
                kind.into(),
                "-".into(),
                "-".into(),
                String::new(),
                features(&harness.capabilities),
                models(&harness.models),
            ]);
        }
        for agent in &harness.agents {
            let default = harness.default_agent.as_deref() == Some(agent.id.as_str());
            table.row(vec![
                kind.into(),
                agent.id.clone(),
                agent.unavailable_reason.as_ref().map_or_else(
                    || agent.display_name.clone(),
                    |reason| format!("{} (unavailable: {reason})", agent.display_name),
                ),
                if default { "yes".into() } else { String::new() },
                features(&agent.capabilities),
                models(&agent.models),
            ]);
        }
    }
    table
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<crate::cli::Cli, clap::Error> {
        use clap::Parser as _;
        crate::cli::Cli::try_parse_from(std::iter::once("fleet").chain(args.iter().copied()))
    }

    fn harnesses(args: &[&str]) -> Option<HarnessesCommand> {
        match parse(args).unwrap().command {
            crate::cli::Command::Harnesses { command } => command,
            other => panic!("expected `fleet harnesses`, got {other:?}"),
        }
    }

    fn set(args: &[&str]) -> (HarnessArg, Option<SettingSourcesArg>) {
        match harnesses(args) {
            Some(HarnessesCommand::Set {
                harness,
                setting_sources,
            }) => (harness, setting_sources),
            other => panic!("expected `harnesses set`, got {other:?}"),
        }
    }

    #[test]
    fn show_and_set_name_the_harness() {
        assert!(harnesses(&["harnesses"]).is_none(), "the bare list stays");
        assert!(matches!(
            harnesses(&["harnesses", "show", "claude"]),
            Some(HarnessesCommand::Show {
                harness: HarnessArg::Claude
            })
        ));
        assert!(
            parse(&["harnesses", "show"]).is_err(),
            "the harness is required"
        );
        let (harness, sources) = set(&[
            "harnesses",
            "set",
            "claude",
            "--setting-sources",
            "local,project",
        ]);
        assert!(matches!(harness, HarnessArg::Claude));
        assert_eq!(
            sources,
            Some(SettingSourcesArg::Set("project,local".parse().unwrap()))
        );
        assert_eq!(
            set(&["harnesses", "set", "claude", "--setting-sources", "none"]).1,
            Some(SettingSourcesArg::Set(SettingSources::NONE))
        );
        assert_eq!(
            set(&["harnesses", "set", "claude", "--setting-sources", "default"]).1,
            Some(SettingSourcesArg::Default)
        );
        assert_eq!(SettingSourcesArg::Default.stored(), None);
        // Codex parses (it is refused at run time, with the reason).
        assert!(matches!(
            set(&["harnesses", "set", "codex", "--setting-sources", "project"]).0,
            HarnessArg::Codex
        ));
        assert!(
            parse(&["harnesses", "set", "claude"]).is_err(),
            "a setting is required"
        );
        assert!(parse(&["harnesses", "set", "claude", "--setting-sources", "team"]).is_err());
        assert!(
            parse(&["harnesses", "setting-sources"]).is_err(),
            "the old spelling is gone"
        );
    }

    #[test]
    fn setting_sources_say_what_is_loaded_where_it_comes_from_and_the_cost_of_none() {
        let stored = describe(ClaudeSettingSources {
            sources: "project,local".parse().unwrap(),
            origin: SettingSourcesOrigin::Stored,
            config: None,
        });
        assert_eq!(
            stored,
            [
                "setting sources: project, local",
                "  from:          stored in fleetd (overrides config.toml)",
                "  config.toml:   not set",
            ]
        );
        let default = describe(ClaudeSettingSources {
            sources: SettingSources::NONE,
            origin: SettingSourcesOrigin::Default,
            config: None,
        });
        assert_eq!(default[0], "setting sources: none");
        assert!(default[3].contains("ignore the repository's CLAUDE.md"));
        let config = describe(ClaudeSettingSources {
            sources: "user".parse().unwrap(),
            origin: SettingSourcesOrigin::Config,
            config: Some("user".parse().unwrap()),
        });
        assert_eq!(
            config[1],
            "  from:          config.toml [claude] setting_sources"
        );
        assert_eq!(config[2], "  config.toml:   user");
    }
}
