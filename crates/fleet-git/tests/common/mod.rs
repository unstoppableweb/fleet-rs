//! Shared fixtures: real git repositories in temp dirs, isolated from the
//! user's git configuration.
#![allow(
    dead_code,
    unreachable_pub,
    reason = "each test binary uses a different subset of this shared module"
)]

use std::path::{Path, PathBuf};
use std::process::Command;
#[cfg(unix)]
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail};
use fleet_git::{GitRunner, Priority, RunnerConfig, mirror};
use tempfile::TempDir;

/// Canonicalizes `path`, stripping Windows verbatim prefixes (`\\?\`).
pub fn canon(path: &Path) -> Result<PathBuf> {
    let canon = path.canonicalize()?;
    #[cfg(windows)]
    if let Some(s) = canon.to_str() {
        return Ok(PathBuf::from(fleet_core::win_fs::strip_verbatim(s)));
    }
    Ok(canon)
}

/// Runs plain git (never through `GitRunner`) with an isolated config.
pub fn git(dir: &Path, args: &[&str]) -> Result<String> {
    #[cfg(windows)]
    let null_path = "nul";
    #[cfg(not(windows))]
    let null_path = "/dev/null";
    let mut cmd = Command::new("git");
    cmd.args([
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@t",
        "-c",
        "commit.gpgsign=false",
        "-c",
        "init.defaultBranch=main",
        "-c",
        &format!("core.hooksPath={null_path}"),
    ]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.args(["-c", "core.longpaths=true"])
            .creation_flags(CREATE_NO_WINDOW);
    }
    let out = cmd
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", null_path)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .with_context(|| format!("spawn git {args:?}"))?;
    if !out.status.success() {
        bail!(
            "git {args:?} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

pub fn test_runner() -> GitRunner {
    test_runner_with(|_| {})
}

pub fn test_runner_with(f: impl FnOnce(&mut RunnerConfig)) -> GitRunner {
    let mut cfg = RunnerConfig {
        isolate_config: true,
        ..RunnerConfig::default()
    };
    f(&mut cfg);
    GitRunner::new(cfg)
}

/// A source repository with `files` files in one commit on `branch`.
pub fn make_source(dir: &Path, branch: &str, files: usize) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    git(dir, &["init", "-q", "-b", branch])?;
    for i in 0..files {
        let sub = dir.join(format!("d{}", i % 7));
        std::fs::create_dir_all(&sub)?;
        std::fs::write(sub.join(format!("f{i}.txt")), format!("file {i}\n"))?;
    }
    std::fs::write(dir.join("README"), "hello\n")?;
    git(dir, &["add", "."])?;
    git(dir, &["commit", "-q", "-m", "initial"])?;
    Ok(())
}

pub fn commit_file(dir: &Path, name: &str) -> Result<()> {
    std::fs::write(dir.join(name), name)?;
    git(dir, &["add", name])?;
    git(dir, &["commit", "-q", "-m", name])?;
    Ok(())
}

pub struct Fixture {
    pub tmp: TempDir,
    /// Canonical temp root (git stores real paths; `/var` -> `/private/var` on macOS).
    pub root: PathBuf,
    pub source: PathBuf,
    pub mirror: PathBuf,
    pub default_branch: String,
    pub runner: GitRunner,
}

impl Fixture {
    pub fn path(&self, rel: &str) -> PathBuf {
        self.root.join(rel)
    }

    pub async fn prune(&self) -> Result<()> {
        self.runner
            .run_mut(
                &self.mirror,
                fleet_git::GitCall::new(["worktree", "prune"])
                    .git_dir(&self.mirror)
                    .priority(Priority::Interactive),
            )
            .await?;
        Ok(())
    }
}

/// Source repo (`main`) cloned into a mirror through `clone_mirror`.
pub async fn fixture_with(files: usize, runner: GitRunner) -> Result<Fixture> {
    let tmp = tempfile::tempdir()?;
    // Canonical so paths compare equal to what git/FSEvents report.
    let root = canon(tmp.path())?;
    let source = root.join("source");
    make_source(&source, "main", files)?;
    let mirror = root.join("repos").join("p.git");
    let out = mirror::clone_mirror(&runner, source.to_str().context("utf8")?, &mirror).await?;
    Ok(Fixture {
        tmp,
        root,
        source,
        mirror,
        default_branch: out.default_branch.to_string(),
        runner,
    })
}

pub async fn fixture() -> Result<Fixture> {
    fixture_with(3, test_runner()).await
}

/// Adds worktree `<tmp>/wt/<name>` on branch `fleet/<name>` from origin/main.
pub async fn add_wt(fx: &Fixture, name: &str) -> Result<PathBuf> {
    let path = fx.path("wt").join(name);
    let base = mirror::default_base_ref(
        &fx.runner,
        &fx.mirror,
        &fx.default_branch,
        Priority::Interactive,
    )
    .await?;
    fleet_git::worktree::add(
        &fx.runner,
        &fx.mirror,
        &path,
        &format!("fleet/{name}"),
        &base,
        Priority::Interactive,
    )
    .await?;
    Ok(path)
}

/// Writes an executable shell script named `fakegit` and returns its path.
///
/// macOS checks a freshly written executable on its first `exec`, which took
/// 0.2-2.3 s under load (about 15 ms after that). The script is run once here
/// with a warm-up argument that exits at once, so that check is paid before a
/// test starts its timed call rather than inside the deadline it measures.
#[cfg(unix)]
pub fn fake_git(dir: &Path, body: &str) -> Result<PathBuf> {
    use std::os::unix::fs::PermissionsExt as _;
    let path = dir.join("fakegit");
    std::fs::write(
        &path,
        format!("#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\n{body}\n"),
    )?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
    warm_up(&path)?;
    Ok(path)
}

/// Runs a script once with the warm-up argument, retrying while another test's
/// fork still holds it open for writing: Linux answers ETXTBSY (errno 26) until
/// that child has exec'd, and the script is never written again afterwards.
#[cfg(unix)]
pub fn warm_up(path: &Path) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        match std::process::Command::new(path).arg("__warm_up__").status() {
            Err(e) if e.raw_os_error() == Some(26) => {
                if Instant::now() >= deadline {
                    bail!("{} stayed busy (ETXTBSY) for 120 s", path.display());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            status => {
                status?;
                return Ok(());
            }
        }
    }
}
