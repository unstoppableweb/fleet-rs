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

#[cfg(windows)]
mod win {
    use std::os::windows::io::{AsRawHandle as _, BorrowedHandle};
    use windows_sys::Win32::Foundation::WAIT_OBJECT_0;
    use windows_sys::Win32::System::Threading::WaitForSingleObject;

    use super::{ClientError, Duration, Result};

    pub(crate) fn is_handle_exited(h: BorrowedHandle<'_>) -> bool {
        // SAFETY: `h` is a valid open process handle with `SYNCHRONIZE`.
        unsafe { WaitForSingleObject(h.as_raw_handle().cast(), 0) == WAIT_OBJECT_0 }
    }
    async fn wait_until_deadline(
        dl: tokio::time::Instant,
        timeout: Duration,
        mut done: impl FnMut() -> bool,
    ) -> Result<()> {
        let mut delay = Duration::from_millis(10);
        while !done() {
            let now = tokio::time::Instant::now();
            if now >= dl {
                return Err(ClientError::Timeout {
                    method: "daemon exit",
                    after: timeout,
                });
            }
            tokio::time::sleep_until((now + delay).min(dl)).await;
            delay = (delay * 2).min(Duration::from_millis(100));
        }
        Ok(())
    }
    pub(crate) async fn wait_for_exit_handle_until(
        h: BorrowedHandle<'_>,
        dl: tokio::time::Instant,
        timeout: Duration,
    ) -> Result<()> {
        wait_until_deadline(dl, timeout, || is_handle_exited(h)).await
    }
    #[cfg(test)]
    pub(crate) async fn wait_for_exit_handle(h: BorrowedHandle<'_>, t: Duration) -> Result<()> {
        wait_for_exit_handle_until(h, tokio::time::Instant::now() + t, t).await
    }
    #[cfg(test)]
    mod tests {
        use super::*;
        use std::os::windows::io::AsHandle as _;
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        #[tokio::test]
        async fn wait_for_exit_handle_signals_on_exited_child_and_times_out_on_live() {
            use windows_sys::Win32::System::Threading::GetCurrentProcess;
            fn is_send<T: Send>(v: T) -> T {
                v
            }
            // SAFETY: `GetCurrentProcess` pseudo-handle is valid for the process lifetime.
            let cur = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().cast()) };
            let f = is_send(wait_for_exit_handle(cur, Duration::from_millis(25)));
            assert!(matches!(f.await.unwrap_err(), ClientError::Timeout { .. }));
            let mut cmd = Command::new(std::env::current_exe().unwrap());
            cmd.args(["--exact", "nonexistent_noop_test_name"])
                .creation_flags(0x0800_0000);
            let mut child = cmd
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let _ = child.wait().unwrap();
            wait_for_exit_handle(child.as_handle(), Duration::from_secs(1))
                .await
                .unwrap();
        }
    }
}
#[cfg(all(windows, test))]
pub(crate) use win::wait_for_exit_handle;
#[cfg(windows)]
pub(crate) use win::{is_handle_exited, wait_for_exit_handle_until};

/// Polls until process `pid` no longer exists.
#[cfg(not(any(unix, windows)))]
#[expect(
    clippy::unused_async,
    reason = "matches the async signature while exit waits are unimplemented"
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
