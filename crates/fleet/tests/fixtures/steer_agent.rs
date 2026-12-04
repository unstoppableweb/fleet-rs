use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

#[expect(
    clippy::unwrap_used,
    reason = "fixture setup must report an error and panic"
)]
pub(super) fn install_steering_fixture(binary: &Path) {
    std::fs::write(binary, include_str!("steer-agent.py")).unwrap();
    std::fs::set_permissions(binary, std::fs::Permissions::from_mode(0o755)).unwrap();
    // Pay macOS's first-exec check before the adapter's initialize deadline.
    let mut command = Command::new(binary);
    command.env_clear().arg("__warm_up__").stdin(Stdio::null());
    if let Some(path) = std::env::var_os("PATH") {
        command.env("PATH", path);
    }
    let mut retries = 10;
    let status = loop {
        match command.status() {
            Err(error) if error.kind() == ErrorKind::ExecutableFileBusy && retries > 0 => {
                retries -= 1;
                thread::sleep(Duration::from_millis(10));
            }
            result => break result,
        }
    };
    assert!(status.unwrap().success());
}
