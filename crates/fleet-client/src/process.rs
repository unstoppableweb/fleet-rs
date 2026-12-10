//! Waiting for a daemon process to exit.

use std::time::Duration;

#[cfg(unix)]
use rustix::process::{Pid, test_kill_process};
#[cfg(unix)]
use tokio::time::Instant;

use crate::error::{ClientError, Result};

/// Polls until process `pid` no longer exists.
#[cfg(unix)]
pub(crate) async fn wait_for_exit(pid: u32, timeout: Duration) -> Result<()> {
    let Some(pid) = i32::try_from(pid).ok().and_then(Pid::from_raw) else {
        return Ok(());
    };
    let deadline = Instant::now() + timeout;
    let mut delay = Duration::from_millis(10);
    loop {
        // Anything but "no such process" means alive (or alive but not ours
        // to signal, still exiting).
        if test_kill_process(pid) == Err(rustix::io::Errno::SRCH) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(ClientError::Timeout {
                method: "daemon exit",
                after: timeout,
            });
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_millis(100));
    }
}

/// Polls until process `pid` no longer exists.
#[cfg(not(unix))]
#[expect(
    clippy::unused_async,
    reason = "matches the Unix async signature while non-Unix exit waits are unimplemented"
)]
pub(crate) async fn wait_for_exit(_pid: u32, _timeout: Duration) -> Result<()> {
    Err(ClientError::io(
        "wait for daemon exit",
        std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "waiting for daemon exit is not implemented on this platform",
        ),
    ))
}
