//! The ferric build environment for fleet-run agents.

use std::ffi::OsStr;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

use anyhow::{Context as _, ensure};
use fleet_daemon::config::{AgentBuild, FerricInstall};
use fleet_harness::agent_build::{OLD_SLOT_PREFIX, STALE_VARS, valid_path_entry};
use serde::Deserialize;
use tokio::process::Command;

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AgentsSection {
    pub(crate) build: BuildSection,
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct BuildSection {
    enabled: bool,
    ferric_home: Option<PathBuf>,
    incremental: bool,
    jobs: Option<u32>,
    slots: Option<u32>,
}

impl Default for BuildSection {
    fn default() -> Self {
        Self {
            enabled: true,
            ferric_home: None,
            incremental: false,
            jobs: None,
            slots: None,
        }
    }
}

pub(crate) async fn prepare(
    home: &Path,
    cfg: &BuildSection,
) -> (AgentBuild, Vec<(String, Option<String>)>) {
    for (key, value) in [("jobs", cfg.jobs), ("slots", cfg.slots)] {
        if value.is_some() {
            tracing::warn!(
                "[agents.build] {key} is deprecated and ignored. Configure ferric instead."
            );
        }
    }
    if !cfg.enabled {
        return (AgentBuild::Disabled, Vec::new());
    }

    let ferric_home = cfg
        .ferric_home
        .clone()
        .or_else(|| std::env::var_os("FERRIC_HOME").map(PathBuf::from))
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".ferric")))
        .unwrap_or_default();
    match prepare_env(home, &ferric_home, cfg.incremental).await {
        Ok(prepared) => prepared,
        Err(error) => {
            let error = AgentBuild::refusal(&ferric_home, &format!("{error:#}"));
            tracing::error!(%error, "agent session opens are disabled");
            (AgentBuild::Unavailable(error), Vec::new())
        }
    }
}

async fn prepare_env(
    home: &Path,
    ferric_home: &Path,
    incremental: bool,
) -> anyhow::Result<(AgentBuild, Vec<(String, Option<String>)>)> {
    let expected_home = ferric_home
        .to_str()
        .filter(|path| !path.chars().any(char::is_control) && !path.contains(':'))
        .filter(|_| ferric_home.is_absolute())
        .context("ferric home must be an absolute UTF-8 path usable in PATH")?;
    let bin = ferric_home.join("bin");
    ensure!(valid_path_entry(&bin), "invalid ferric bin path");
    let install = FerricInstall::inspect(ferric_home)?;
    let daemon_path = std::env::var_os("PATH").unwrap_or_default();
    let daemon_path = std::env::join_paths(
        std::env::split_paths(&daemon_path).filter(|entry| valid_path_entry(entry)),
    )?;
    install.verify()?;
    let output = invoke(ferric_home, &daemon_path, &["env"]).await?;
    install.verify()?;
    let doctor = invoke(ferric_home, &daemon_path, &["doctor", "--json"]).await?;
    ensure!(output.status.success(), "ferric env did not succeed");
    let Env {
        home: reported_home,
        path,
        jobs,
    } = parse_env(std::str::from_utf8(&output.stdout)?)?;
    ensure!(
        reported_home == expected_home,
        "ferric env returned a different home"
    );
    check_doctor(&doctor.stdout)?;
    ensure!(doctor.status.success(), "ferric doctor did not succeed");
    install.verify()?;

    let entries = std::env::split_paths(&path).collect::<Vec<_>>();
    ensure!(
        entries.iter().all(|entry| valid_path_entry(entry)),
        "ferric PATH has an empty, relative, or old build-guard entry"
    );
    let path = std::env::join_paths(
        std::iter::once(bin.clone()).chain(entries.into_iter().filter(|entry| entry != &bin)),
    )?
    .into_string()
    .map_err(|_| anyhow::anyhow!("PATH is not UTF-8"))?;
    let file = home.join("claude-env.sh");
    write_claude_env(home, &file, expected_home, &path, jobs, incremental)?;
    let mut env = vec![
        ("FERRIC_HOME".to_owned(), Some(reported_home)),
        ("PATH".to_owned(), Some(path)),
        (
            "CARGO_BUILD_JOBS".to_owned(),
            jobs.map(|jobs| jobs.to_string()),
        ),
        (
            "CLAUDE_ENV_FILE".to_owned(),
            Some(
                file.to_str()
                    .context("Claude env file path is not UTF-8")?
                    .to_owned(),
            ),
        ),
    ];
    if !incremental {
        env.push(("CARGO_INCREMENTAL".to_owned(), Some("0".to_owned())));
    }
    for &name in STALE_VARS {
        env.push((name.to_owned(), None));
    }
    env.extend(std::env::vars_os().filter_map(|(name, _)| {
        let name = name.into_string().ok()?;
        name.starts_with(OLD_SLOT_PREFIX).then_some((name, None))
    }));
    Ok((AgentBuild::Ferric(install), env))
}

async fn invoke(home: &Path, path: &OsStr, args: &[&str]) -> anyhow::Result<Output> {
    let output = Command::new(home.join("bin/ferric"))
        .args(args)
        .env("FERRIC_HOME", home)
        .env("PATH", path)
        .kill_on_drop(true)
        .output();
    tokio::time::timeout(Duration::from_secs(10), output)
        .await
        .with_context(|| format!("ferric {} timed out", args.join(" ")))?
        .with_context(|| format!("cannot run ferric {}", args.join(" ")))
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Health {
    Ok,
    Warn,
    Fail,
}

#[derive(Deserialize)]
struct Check {
    name: String,
    status: Health,
}

fn check_doctor(stdout: &[u8]) -> anyhow::Result<()> {
    let checks: Vec<Check> = serde_json::from_slice(stdout)
        .map_err(|_| anyhow::anyhow!("ferric doctor did not return a valid report"))?;
    ensure!(
        !checks
            .iter()
            .any(|check| matches!(check.status, Health::Fail)),
        "ferric doctor reported a failed check"
    );
    for name in ["shim", "pools"] {
        ensure!(
            checks.iter().any(|check| check.name == name),
            "ferric doctor report is missing the {name} check"
        );
    }
    Ok(())
}

struct Env {
    home: String,
    path: String,
    jobs: Option<u32>,
}

fn parse_env(text: &str) -> anyhow::Result<Env> {
    let mut home = None;
    let mut path = None;
    let mut jobs = None;
    for line in text.lines() {
        if line.trim_start().starts_with('#') {
            continue;
        }
        let (name, value) = line
            .strip_prefix("export ")
            .and_then(|line| line.split_once('='))
            .context("invalid ferric env export")?;
        let value = value
            .strip_prefix('\'')
            .and_then(|value| value.strip_suffix('\''))
            .context("ferric env value must be single-quoted")?;
        ensure!(
            !value.chars().any(char::is_control)
                && !value.split(r"'\''").any(|part| part.contains('\'')),
            "invalid ferric env quoting or control character"
        );
        let value = value.replace(r"'\''", "'");
        match name {
            "FERRIC_HOME" if home.is_none() => home = Some(value),
            "PATH" if path.is_none() => path = Some(value),
            "CARGO_BUILD_JOBS" if jobs.is_none() => {
                jobs = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|jobs| jobs.to_string() == value && *jobs > 0)
                        .context("invalid ferric CARGO_BUILD_JOBS")?,
                );
            }
            _ => anyhow::bail!("unexpected or duplicate ferric env export"),
        }
    }
    Ok(Env {
        home: home.context("ferric env did not export FERRIC_HOME")?,
        path: path.context("ferric env did not export PATH")?,
        jobs,
    })
}

fn write_claude_env(
    home: &Path,
    file: &Path,
    ferric_home: &str,
    path: &str,
    jobs: Option<u32>,
    incremental: bool,
) -> anyhow::Result<()> {
    let ferric_home = ferric_home.replace('\'', r"'\''");
    let path = path.replace('\'', r"'\''");
    let mut tmp = tempfile::NamedTempFile::new_in(home).context("create Claude env file")?;
    writeln!(
        tmp,
        "export FERRIC_HOME='{ferric_home}'\nexport PATH='{path}'"
    )?;
    if let Some(jobs) = jobs {
        writeln!(tmp, "export CARGO_BUILD_JOBS='{jobs}'")?;
    } else {
        writeln!(tmp, "unset CARGO_BUILD_JOBS")?;
    }
    if !incremental {
        writeln!(tmp, "export CARGO_INCREMENTAL='0'")?;
    }
    writeln!(tmp, "unset {}", STALE_VARS.join(" "))?;
    writeln!(tmp, "unset \"${{!{OLD_SLOT_PREFIX}@}}\"")?;
    tmp.as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o400))?;
    tmp.persist(file).context("replace Claude env file")?;
    Ok(())
}
