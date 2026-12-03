//! `fleet daemon limits [show]` and `fleet daemon limits set --<limit> ...`.

use std::process::ExitCode;

use anyhow::{Context as _, Result};
use fleet_core::limits::{LimitApplies, LimitSetting, format_value};
use fleet_protocol::{LimitInfo, LimitOrigin, LimitsInfo};

use crate::cli::LimitsCommand;
use crate::ctx::Ctx;
use crate::out::{Table, json, note};

pub(crate) async fn run(ctx: &Ctx, command: Option<LimitsCommand>) -> Result<ExitCode> {
    let client = ctx.client().await?;
    match command.unwrap_or(LimitsCommand::Show) {
        LimitsCommand::Show => {
            let info = client.limits().await.context("read the limits")?;
            if ctx.json {
                json(&info)?;
            } else {
                table(&info.limits).print("this fleetd reports no limits")?;
                for text in &info.notes {
                    note(&format!("note: {text}"));
                }
                note(
                    "change one with `fleet daemon limits set --<limit> VALUE`; \
                     `reset` forgets a stored value",
                );
            }
        }
        LimitsCommand::Set(set) => {
            let settings = set.settings();
            let info = client
                .set_limits(settings.iter().copied())
                .await
                .context("set the limits")?;
            if ctx.json {
                json(&info)?;
            } else {
                let changed: Vec<LimitInfo> = changed(&info, &settings);
                table(&changed).print("nothing changed")?;
                for text in after_set(&changed) {
                    note(&text);
                }
                for text in &info.notes {
                    note(&format!("note: {text}"));
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// The entries of the limits `settings` named, in the daemon's order.
fn changed(info: &LimitsInfo, settings: &[LimitSetting]) -> Vec<LimitInfo> {
    info.limits
        .iter()
        .filter(|l| settings.iter().any(|s| s.key().as_str() == l.key))
        .cloned()
        .collect()
}

/// What to say after a change: when it applies.
fn after_set(changed: &[LimitInfo]) -> Vec<String> {
    let mut out = Vec::new();
    if changed.iter().any(|l| l.applies == LimitApplies::Live) {
        out.push(
            "applies now to the next admission or check; work already running is not stopped"
                .to_owned(),
        );
    }
    let pending: Vec<&str> = changed
        .iter()
        .filter(|l| l.running.is_some())
        .map(|l| l.key.as_str())
        .collect();
    if !pending.is_empty() {
        out.push(format!(
            "{} applies when fleetd next starts (`fleet daemon restart`)",
            pending.join(", ")
        ));
    }
    out
}

fn origin(origin: LimitOrigin) -> &'static str {
    match origin {
        LimitOrigin::Stored => "stored",
        LimitOrigin::Config => "config.toml",
        LimitOrigin::Default => "default",
        LimitOrigin::Unknown => "fleetd",
    }
}

/// The value, and what runs instead until the next start.
fn value(info: &LimitInfo) -> String {
    let shown = format_value(info.unit, info.value);
    match info.running {
        Some(running) => format!(
            "{shown} (running {} until restart)",
            format_value(info.unit, running)
        ),
        None => shown,
    }
}

fn applies(applies: LimitApplies) -> &'static str {
    match applies {
        LimitApplies::Live => "now",
        LimitApplies::Restart => "at restart",
        LimitApplies::Unknown => "-",
    }
}

fn table(limits: &[LimitInfo]) -> Table {
    let mut table = Table::new(&["LIMIT", "VALUE", "FROM", "DEFAULT", "RANGE", "APPLIES"]);
    for l in limits {
        table.row(vec![
            l.key.to_string(),
            value(l),
            origin(l.origin).to_owned(),
            format_value(l.unit, l.default),
            format!(
                "{} - {}",
                format_value(l.unit, l.min),
                format_value(l.unit, l.max)
            ),
            applies(l.applies).to_owned(),
        ]);
    }
    table
}

#[cfg(test)]
mod tests {
    use fleet_core::limits::{LimitKey, LimitUnit};

    use super::*;
    use crate::cli::{DaemonCommand, LimitsSet};

    fn parse(args: &[&str]) -> Result<crate::cli::Cli, clap::Error> {
        use clap::Parser as _;
        crate::cli::Cli::try_parse_from(std::iter::once("fleet").chain(args.iter().copied()))
    }

    fn limits(args: &[&str]) -> Option<LimitsCommand> {
        match parse(args).unwrap().command {
            crate::cli::Command::Daemon {
                command: DaemonCommand::Limits { command },
            } => command,
            other => panic!("expected `fleet daemon limits`, got {other:?}"),
        }
    }

    fn set(args: &[&str]) -> LimitsSet {
        let mut full = vec!["daemon", "limits", "set"];
        full.extend_from_slice(args);
        match limits(&full) {
            Some(LimitsCommand::Set(set)) => *set,
            other => panic!("expected `limits set`, got {other:?}"),
        }
    }

    #[test]
    fn show_is_the_default_and_set_takes_values_units_and_default() {
        assert!(limits(&["daemon", "limits"]).is_none(), "bare = show");
        assert!(matches!(
            limits(&["daemon", "limits", "show"]),
            Some(LimitsCommand::Show)
        ));
        let settings = set(&[
            "--max-tree-concurrency",
            "128",
            "--max-prompt-bytes",
            "256KiB",
            "--notice-quiet",
            "reset",
            "--idle-park-after",
            "1h",
        ])
        .settings();
        let shown: Vec<(LimitKey, Option<u64>)> =
            settings.iter().map(|s| (s.key(), s.value())).collect();
        assert_eq!(
            shown,
            [
                (LimitKey::MaxTreeConcurrency, Some(128)),
                (LimitKey::MaxPromptBytes, Some(256 * 1024)),
                (LimitKey::NoticeQuiet, None),
                (LimitKey::IdleParkAfter, Some(3600)),
            ]
        );
        // Nothing to set, or not a number: refused before anything is sent.
        // The bounds are fleetd's: a value outside this build's still goes
        // out, and fleetd answers whether it takes it.
        assert!(parse(&["daemon", "limits", "set"]).is_err());
        assert_eq!(
            set(&["--max-tree-concurrency", "5000"]).settings(),
            [LimitSetting::Set(LimitKey::MaxTreeConcurrency, 5000)]
        );
        assert_eq!(
            set(&["--max-tree-concurrency", "default"]).settings(),
            [LimitSetting::Reset(LimitKey::MaxTreeConcurrency)],
            "`default` is an alias of `reset`"
        );
        // The ceiling itself, and a concurrency above the live-session cap
        // in the same call, are accepted: no combination is refused.
        let both = set(&["--max-tree-concurrency", "1024", "--max-live-sessions", "8"]).settings();
        assert_eq!(both.len(), 2);
        assert!(parse(&["daemon", "limits", "set", "--max-delegation-depth", "deep"]).is_err());
    }

    #[test]
    fn every_limit_has_a_flag_named_as_in_config_toml() {
        for key in LimitKey::ALL {
            let flag = format!("--{}", key.flag());
            let settings = set(&[flag.as_str(), "reset"]).settings();
            assert_eq!(settings, [LimitSetting::Reset(key)], "{flag}");
        }
    }

    fn entry(key: LimitKey, value: u64, running: Option<u64>) -> LimitInfo {
        let spec = key.spec();
        LimitInfo {
            key: key.as_str().into(),
            value,
            origin: LimitOrigin::Stored,
            config: None,
            default: spec.default,
            min: spec.min,
            max: spec.max,
            unit: spec.unit,
            applies: spec.applies,
            running,
        }
    }

    #[test]
    fn values_show_their_unit_and_what_waits_for_a_restart() {
        assert_eq!(
            value(&entry(LimitKey::MaxQueuedBytes, 128 * 1024 * 1024, None)),
            "128 MiB"
        );
        assert_eq!(
            value(&entry(LimitKey::MaxStarting, 32, Some(16))),
            "32 (running 16 until restart)"
        );
        let said = after_set(&[
            entry(LimitKey::MaxTreeConcurrency, 8, None),
            entry(LimitKey::MaxStarting, 32, Some(16)),
        ]);
        assert_eq!(said.len(), 2);
        assert!(said[1].starts_with("max_starting applies when fleetd next starts"));
        assert_eq!(format_value(LimitUnit::Millis, 750), "750 ms");
    }
}
