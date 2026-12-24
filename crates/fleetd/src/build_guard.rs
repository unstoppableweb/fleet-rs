//! The ferric build environment for fleet-run agents.

use std::collections::BTreeSet;
#[cfg(unix)]
use std::ffi::OsStr;
#[cfg(unix)]
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::{Output, Stdio};
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use anyhow::{Context as _, ensure};
use fleet_daemon::config::AgentBuild;
#[cfg(unix)]
use fleet_daemon::config::FerricInstall;
use fleet_daemon::endpoints::RoutingConfig;
#[cfg(unix)]
use fleet_daemon::endpoints::startup_env_names;
use fleet_harness::agent_build::{OLD_SLOT_PREFIX, OLD_SLOT_VARS, retired_path_edit};
#[cfg(unix)]
use fleet_harness::agent_build::{STALE_VARS, valid_path_entry};
use serde::Deserialize;
#[cfg(unix)]
use tokio::io::{AsyncRead, AsyncReadExt as _};
#[cfg(unix)]
use tokio::process::Command;

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AgentsSection {
    pub(crate) build: BuildSection,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct BuildSection {
    enabled: bool,
    ferric_home: Option<PathBuf>,
    incremental: bool,
    prune_sweep: Option<bool>,
    jobs: Option<u32>,
    slots: Option<u32>,
}

#[cfg_attr(
    not(unix),
    expect(
        clippy::unused_async,
        reason = "matches the Unix async signature while non-Unix ferric build guard is unimplemented"
    )
)]
pub(crate) async fn prepare(
    paths: &fleet_daemon::Paths,
    cfg: &BuildSection,
    routing: &RoutingConfig,
) -> anyhow::Result<(AgentBuild, Vec<(String, Option<String>)>)> {
    for (key, value) in [("jobs", cfg.jobs), ("slots", cfg.slots)] {
        if value.is_some() {
            tracing::warn!(
                "[agents.build] {key} is deprecated and ignored. Configure ferric instead."
            );
        }
    }
    let retired_slots: BTreeSet<_> = OLD_SLOT_VARS
        .iter()
        .map(|&name| name.to_owned())
        .chain(std::env::vars_os().filter_map(|(name, _)| {
            let name = name.into_string().ok()?;
            name.starts_with(OLD_SLOT_PREFIX).then_some(name)
        }))
        .collect();
    let (build, mut env) = if cfg.enabled {
        #[cfg(unix)]
        {
            let (blocked, policy_complete) = startup_env_names(paths.db.clone(), routing).await?;
            match prepare_env(paths, cfg, &blocked, policy_complete, &retired_slots).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    let error = AgentBuild::refusal(&error.to_string());
                    tracing::error!(%error, "agent session opens are disabled");
                    (AgentBuild::Unavailable(error), Vec::new())
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (paths, routing, &cfg.ferric_home, cfg.incremental);
            let _ = cfg.prune_sweep;
            let error = AgentBuild::refusal("ferric build guard is not supported on this platform");
            tracing::error!(%error, "agent session opens are disabled");
            (AgentBuild::Unavailable(error), Vec::new())
        }
    } else {
        let mut env: Vec<_> = std::env::var_os("PATH")
            .and_then(|path| retired_path_edit(&path))
            .into_iter()
            .collect();
        if std::env::var_os("CLAUDE_ENV_FILE").is_some_and(|file| {
            let file = Path::new(&file);
            file.ends_with("build-guard/claude-env.sh")
                || file
                    .canonicalize()
                    .is_ok_and(|file| file.ends_with("build-guard/claude-env.sh"))
        }) {
            env.push(("CLAUDE_ENV_FILE".to_owned(), None));
        }
        (AgentBuild::Disabled, env)
    };
    env.extend(retired_slots.into_iter().map(|name| (name, None)));
    Ok((build, env))
}

#[cfg(unix)]
async fn prepare_env(
    paths: &fleet_daemon::Paths,
    cfg: &BuildSection,
    blocked: &BTreeSet<String>,
    policy_complete: bool,
    retired_slots: &BTreeSet<String>,
) -> anyhow::Result<(AgentBuild, Vec<(String, Option<String>)>)> {
    for name in ["FERRIC_HOME", "PATH"] {
        ensure!(
            !blocked.contains(name),
            "{name} cannot be used for ferric startup"
        );
    }
    let ferric_home = cfg
        .ferric_home
        .clone()
        .or_else(|| {
            if policy_complete {
                std::env::var_os("FERRIC_HOME").map(PathBuf::from)
            } else {
                None
            }
        })
        .or_else(|| {
            (!blocked.contains("HOME"))
                .then_some("HOME")
                .and_then(std::env::var_os)
                .map(|home| PathBuf::from(home).join(".ferric"))
        })
        .unwrap_or_default();
    let expected_home = ferric_home
        .to_str()
        .filter(|path| !path.chars().any(char::is_control) && !path.contains(':'))
        .filter(|_| ferric_home.is_absolute())
        .context("ferric home must be an absolute UTF-8 path usable in PATH")?;
    let bin = ferric_home.join("bin");
    ensure!(valid_path_entry(&bin), "invalid ferric bin path");
    let install = FerricInstall::inspect(&ferric_home)?;
    let daemon_path = std::env::var_os("PATH").unwrap_or_default();
    let daemon_path = std::env::join_paths(
        std::env::split_paths(&daemon_path).filter(|entry| valid_path_entry(entry)),
    )?;
    install.verify()?;
    let output = invoke(
        &ferric_home,
        &daemon_path,
        blocked,
        policy_complete,
        &["env"],
    )
    .await?;
    install.verify()?;
    let doctor = invoke(
        &ferric_home,
        &daemon_path,
        blocked,
        policy_complete,
        &["doctor", "--json"],
    )
    .await?;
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
    )?;
    let path = fleet_proc::harness_path(&path)
        .unwrap_or(path)
        .into_string()
        .map_err(|_| anyhow::anyhow!("PATH is not UTF-8"))?;
    let mut env = Vec::new();
    if !cfg.incremental {
        env.push(("CARGO_INCREMENTAL".to_owned(), Some("0".to_owned())));
    }
    if let Some(sweep) = cfg.prune_sweep {
        let value = if sweep { "1" } else { "0" };
        env.push(("FERRIC_PRUNE_SWEEP".to_owned(), Some(value.to_owned())));
    }
    let file = paths.home.join("claude-env.sh");
    write_claude_env(
        &paths.home,
        &file,
        expected_home,
        &path,
        jobs,
        &env,
        retired_slots,
    )?;
    env.extend([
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
    ]);
    for &name in STALE_VARS {
        env.push((name.to_owned(), None));
    }
    Ok((AgentBuild::Ferric(install), env))
}

#[cfg(unix)]
async fn invoke(
    home: &Path,
    path: &OsStr,
    blocked: &BTreeSet<String>,
    policy_complete: bool,
    args: &[&str],
) -> anyhow::Result<Output> {
    let output = async {
        let locale: &[&str] = if policy_complete {
            &["LC_ALL", "LC_CTYPE"]
        } else {
            &[]
        };
        let doctor: &[&str] = if policy_complete && args == ["doctor", "--json"] {
            &["FERRIC_REAL_CARGO", "FERRIC_KACHE"]
        } else {
            &[]
        };
        let allowed = ["HOME", "TMPDIR", "LANG"]
            .into_iter()
            .chain(locale.iter().copied())
            .chain(doctor.iter().copied())
            .filter(|name| !blocked.contains(*name))
            .filter_map(|name| std::env::var_os(name).map(|value| (name, value)));
        let mut child = Command::new(home.join("bin/ferric"))
            .args(args)
            .env_clear()
            .envs(allowed)
            .env("FERRIC_HOME", home)
            .env("PATH", path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("cannot start ferric {}", args.join(" ")))?;
        let stdout = child.stdout.take().context("cannot read probe stdout")?;
        let stderr = child.stderr.take().context("cannot read probe stderr")?;
        let (stdout, stderr, status) =
            tokio::try_join!(read_probe(stdout), read_probe(stderr), async {
                child.wait().await.context("cannot wait for probe")
            },)
            .map_err(|error| anyhow::anyhow!("ferric {}: {error}", args.join(" ")))?;
        Ok(Output {
            status,
            stdout,
            stderr,
        })
    };
    tokio::time::timeout(Duration::from_secs(10), output)
        .await
        .with_context(|| format!("ferric {} timed out", args.join(" ")))?
}

#[cfg(unix)]
async fn read_probe(stream: impl AsyncRead + Unpin) -> anyhow::Result<Vec<u8>> {
    const LIMIT: usize = 64 * 1024;
    let mut bytes = Vec::new();
    stream
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(bytes.len() <= LIMIT, "probe output exceeds 64 KiB");
    Ok(bytes)
}

#[cfg(unix)]
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Health {
    Ok,
    Warn,
    Fail,
}

#[cfg(unix)]
#[derive(Deserialize)]
struct Check {
    name: String,
    status: Health,
}

#[cfg(unix)]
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

#[cfg(unix)]
struct Env {
    home: String,
    path: String,
    jobs: Option<u32>,
}

#[cfg(unix)]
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

#[cfg(unix)]
fn write_claude_env(
    home: &Path,
    file: &Path,
    ferric_home: &str,
    path: &str,
    jobs: Option<u32>,
    overrides: &[(String, Option<String>)],
    retired_slots: &BTreeSet<String>,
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
    for (name, value) in overrides {
        if let Some(value) = value {
            writeln!(tmp, "export {name}='{value}'")?;
        }
    }
    write!(tmp, "unset {}", STALE_VARS.join(" "))?;
    for name in retired_slots {
        if name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            write!(tmp, " {name}")?;
        }
    }
    tmp.as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o400))?;
    tmp.persist(file).context("replace Claude env file")?;
    Ok(())
}
