use ::fleet_test_tempdir as test_tempdir;
#[cfg(unix)]
#[expect(clippy::unwrap_used, clippy::expect_used, reason = "tests")]
mod unix;
#[cfg(windows)]
pub(crate) static FLEETD_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
#[cfg(windows)]
pub(crate) const WIN_PREVIEW: (&str, &str) = include!("preview_env.rs");
#[cfg(windows)]
pub(crate) fn preview_fleetd(bin: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut c = std::process::Command::new(bin);
    c.env(WIN_PREVIEW.0, WIN_PREVIEW.1);
    c
}
#[cfg(windows)]
#[test]
fn windows_daemon_requires_preview_env() {
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};
    use std::{ffi::OsStr, io::Read as _, time};
    let (tmp, k, n) = (test_tempdir::tempdir().unwrap(), WIN_PREVIEW.0, Stdio::null);
    let run = |args: &[&OsStr], v: Option<&str>| {
        let (mut c, mut err) = (Command::new(env!("CARGO_BIN_EXE_fleetd")), vec![]);
        c.args(args).env_remove(k).envs(v.map(|v| (k, v)));
        c.stdin(n()).stdout(n()).stderr(Stdio::piped());
        let mut ch = c.creation_flags(0x0800_0000).spawn().unwrap();
        let dead = time::Instant::now() + time::Duration::from_secs(5);
        let st = loop {
            if let Some(st) = ch.try_wait().unwrap() {
                break st;
            }
            if time::Instant::now() >= dead {
                let _ = (ch.kill(), ch.wait());
                panic!("fleetd did not exit within 5s for {args:?}");
            }
            std::thread::sleep(time::Duration::from_millis(10));
        };
        ch.stderr.take().unwrap().read_to_end(&mut err).unwrap();
        (st, err)
    };
    for (dir, val) in [("unset", None), ("zero", Some("0"))] {
        let h = tmp.path().join(dir);
        let (st, err) = run(&["--home".as_ref(), h.as_os_str()], val);
        assert!(!st.success() && !h.exists());
        assert_eq!(err, b"Fleet's daemon isn't ready for Windows yet.\n");
    }
    assert!(run(&["--help".as_ref()], None).0.success());
    assert!(run(&["--version".as_ref()], None).0.success());
}
#[cfg(windows)]
mod win_agents_job;
#[cfg(windows)]
mod win_job_fallback;
