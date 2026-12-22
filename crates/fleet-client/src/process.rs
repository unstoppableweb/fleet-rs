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
    use std::os::windows::io::{AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle};
    use windows_sys::Win32::Foundation::{ERROR_INVALID_PARAMETER, GetLastError, WAIT_OBJECT_0};
    use windows_sys::Win32::System::Threading::{OpenProcess, WaitForSingleObject};

    use super::{ClientError, Duration, Result};

    fn open_proc(pid: u32) -> std::result::Result<OwnedHandle, u32> {
        if pid == 0 {
            return Err(ERROR_INVALID_PARAMETER);
        }
        // SAFETY: `OpenProcess` (`QUERY_LIMITED | SYNCHRONIZE` = 0x0010_1000) returns null or handle.
        let raw = unsafe { OpenProcess(0x0010_1000, 0, pid) };
        if raw.is_null() {
            // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
            return Err(unsafe { GetLastError() });
        }
        // SAFETY: `raw` is a fresh non-null handle returned by `OpenProcess`.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
    }
    pub(crate) fn is_alive(pid: u32) -> bool {
        match open_proc(pid) {
            // SAFETY: `h` is a valid process handle with `SYNCHRONIZE`.
            Ok(h) => unsafe { WaitForSingleObject(h.as_raw_handle().cast(), 0) != WAIT_OBJECT_0 },
            Err(err) => err != ERROR_INVALID_PARAMETER,
        }
    }
    pub(crate) fn open_exit_handle(pid: u32) -> Option<OwnedHandle> {
        open_proc(pid).ok()
    }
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
    pub(crate) async fn wait_for_exit_until(
        pid: u32,
        dl: tokio::time::Instant,
        timeout: Duration,
    ) -> Result<()> {
        if pid == 0 {
            return Ok(());
        }
        wait_until_deadline(dl, timeout, || !is_alive(pid)).await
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
pub(crate) use win::{
    is_handle_exited, open_exit_handle, wait_for_exit_handle_until, wait_for_exit_until,
};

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
