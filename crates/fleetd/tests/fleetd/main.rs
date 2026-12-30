use ::fleet_test_tempdir as test_tempdir;
#[cfg(unix)]
#[expect(clippy::unwrap_used, clippy::expect_used, reason = "tests")]
mod unix;
#[cfg(windows)]
pub(crate) static FLEETD_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
#[cfg(windows)]
pub(crate) const WIN_PREVIEW: (&str, &str) = ("FLEET_WINDOWS_DAEMON_PREVIEW", "1");
#[cfg(windows)]
pub(crate) fn preview_fleetd(bin: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut c = std::process::Command::new(bin);
    c.env(WIN_PREVIEW.0, WIN_PREVIEW.1);
    c
}
#[cfg(windows)]
#[test]
fn windows_daemon_requires_preview_env() {
    use std::{ffi::OsStr, os::windows::process::CommandExt as _, process::Command};
    let (tmp, k) = (test_tempdir::tempdir().unwrap(), WIN_PREVIEW.0);
    let run = |args: &[&OsStr], v: Option<&str>| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_fleetd"));
        c.args(args).env_remove(k).envs(v.map(|v| (k, v)));
        c.creation_flags(0x0800_0000).output().unwrap()
    };
    for (dir, val) in [("unset", None), ("zero", Some("0"))] {
        let h = tmp.path().join(dir);
        let out = run(&["--home".as_ref(), h.as_os_str()], val);
        assert!(!out.status.success() && !h.exists());
        assert_eq!(out.stderr, b"Fleet's daemon isn't ready for Windows yet.\n");
    }
    assert!(run(&["--help".as_ref()], None).status.success());
    assert!(run(&["--version".as_ref()], None).status.success());
}
#[cfg(windows)]
mod win_agents_job;
#[cfg(windows)]
mod win_job_fallback;
