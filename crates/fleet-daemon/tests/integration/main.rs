//! The fleet-daemon integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

mod attach;
mod attachments;
mod branch_follow;
// Uses Unix process and socket test helpers.
#[cfg(unix)]
mod broker;
mod canopy;
// Shares helpers from the Unix-only plugins module.
#[cfg(unix)]
mod catalog_events;
mod commands;
#[path = "../common/mod.rs"]
mod common;
mod compact;
mod diff_stats;
#[path = "../common/ipc.rs"]
mod ipc;
// Uses Unix shell and socket test helpers.
#[cfg(unix)]
mod endpoints;
mod github;
// Uses Unix shell and process test helpers.
#[cfg(unix)]
mod handoff;
// Uses Unix symlink and permission test helpers.
#[cfg(unix)]
mod import;
mod interrupted;
mod limits;
// Uses Unix shell script test helpers.
#[cfg(unix)]
mod model_catalog;
// Uses Unix permission and symlink test helpers.
#[cfg(unix)]
mod plugins;
mod projects_worktrees;
mod remote_gate;
mod remote_state;
mod session_rows;
// One of every request, from the protocol's own test catalog.
#[path = "../../../fleet-protocol/tests/common/mod.rs"]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "fixed sample values that always parse (the protocol tests' own module)"
)]
mod protocol_samples;
mod reach;
mod real_watcher;
mod reorder;
mod reorder_persistence;
// Uses Unix symlink and permission test helpers.
#[cfg(unix)]
mod reuse;
mod scheduled_sends;
mod send_records;
mod server;
mod session_tools;
// Uses Unix socket, shell, and permission test helpers.
#[cfg(unix)]
mod sessions;
mod setting_sources;
mod settings;
mod shutdown_resume;
// The fixture sets Unix permissions.
#[cfg(unix)]
#[path = "../../../fleet/tests/fixtures/steer_agent.rs"]
mod steer_agent;
mod tabs_transcripts;
mod turn_outcomes;
#[path = "../common/wait.rs"]
mod wait;
mod waits;
mod worktree_groups;
mod worktree_labels;

use ::tempfile as test_tempdir;

pub(crate) fn git_cmd() -> std::process::Command {
    let null = if cfg!(windows) { "nul" } else { "/dev/null" };
    let mut cmd = std::process::Command::new("git");
    #[cfg(windows)]
    std::os::windows::process::CommandExt::creation_flags(&mut cmd, 0x0800_0000);
    cmd.args(["-c", &format!("core.hooksPath={null}")])
        .env("GIT_CONFIG_GLOBAL", null)
        .env("GIT_CONFIG_NOSYSTEM", "1");
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_PREFIX",
        "GIT_NAMESPACE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

use std::path::Path;
use std::time::{Duration, Instant};

pub(crate) fn file_url(path: &Path) -> common::TestResult<String> {
    path.to_str()
        .and_then(fleet_core::file_uri::try_path_to_literal_uri)
        .ok_or_else(|| path.display().to_string().into())
}

pub(crate) fn git_arg(arg: &str) -> String {
    let win = |r: &&str| cfg!(windows) && r.as_bytes().get(1) == Some(&b':');
    arg.strip_prefix(r"\\?\")
        .filter(win)
        .map_or_else(|| arg.to_owned(), |r| r.replace('\\', "/"))
}

pub(crate) fn git_path(path: &Path) -> String {
    let s = git_arg(&path.to_string_lossy());
    cfg!(windows).then(|| s.replace('\\', "/")).unwrap_or(s)
}

pub(crate) fn assert_msg(msg: &str, u: &str, w: &str) {
    assert!(msg.contains(if cfg!(windows) { w } else { u }), "{msg}");
}

#[cfg(unix)]
pub(crate) fn link_dir(target: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}
#[cfg(windows)]
pub(crate) fn link_dir(target: &Path, link: &Path) -> std::io::Result<()> {
    fleet_core::win_fs::create_ntfs_junction(link, target)
}

pub(crate) fn unlink_dir(link: &Path) -> std::io::Result<()> {
    cfg!(windows)
        .then(|| std::fs::remove_dir(link))
        .unwrap_or_else(|| std::fs::remove_file(link))
}

#[cfg(unix)]
pub(crate) fn dangling_dir_link(link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink("nowhere", link)
}
#[cfg(windows)]
pub(crate) fn dangling_dir_link(link: &Path) -> std::io::Result<()> {
    let nowhere = link.with_extension("nowhere");
    std::fs::create_dir(&nowhere)?;
    fleet_core::win_fs::create_ntfs_junction(link, &nowhere)?;
    std::fs::remove_dir(&nowhere)
}

pub(crate) async fn remove_dir_all_retry(path: &Path) -> std::io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match std::fs::remove_dir_all(path) {
            Ok(()) => return Ok(()),
            Err(e) if cfg!(windows) && e.raw_os_error() == Some(32) => {
                let rem = deadline.checked_duration_since(Instant::now()).ok_or(e)?;
                tokio::time::sleep(rem.min(Duration::from_millis(25))).await;
            }
            Err(e) => return Err(e),
        }
    }
}

#[test]
fn test_helpers_handle_spaces_and_unopenable_git_log() -> common::TestResult {
    let dir = test_tempdir::tempdir()?;
    let space = dir.path().join("space dir");
    let got = fleet_core::file_uri::parse_unencoded_local_file_url(&file_url(&space)?);
    assert_eq!(got.as_deref(), Some(space.as_path()));
    let gl = common::GitLog::install(dir.path())?;
    std::fs::remove_file(&gl.log)?;
    std::fs::create_dir(&gl.log)?;
    let mut cmd = std::process::Command::new(&gl.wrapper);
    #[cfg(windows)]
    std::os::windows::process::CommandExt::creation_flags(&mut cmd, 0x0800_0000);
    let out = cmd.arg("--version").output()?;
    assert!(!out.status.success() && !out.stderr.is_empty(), "{out:?}");
    Ok(())
}
