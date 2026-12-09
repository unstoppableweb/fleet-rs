//! Waiting for a daemon process to exit.

use std::time::Duration;

#[cfg(unix)]
use rustix::process::{Pid, test_kill_process};
#[cfg(any(unix, windows))]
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

/// Whether Windows process `pid` is still running (fails conservative on
/// `ERROR_ACCESS_DENIED`).
#[cfg(windows)]
pub(crate) fn is_alive(pid: u32) -> bool {
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use windows_sys::Win32::Foundation::{ERROR_INVALID_PARAMETER, GetLastError, WAIT_OBJECT_0};
    use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
    use windows_sys::Win32::System::Threading::{
        OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
    };

    if pid == 0 {
        return false;
    }
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
    if raw.is_null() {
        // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
        let err = unsafe { GetLastError() };
        // `ERROR_INVALID_PARAMETER` means no process with this PID exists;
        // `ERROR_ACCESS_DENIED` and other errors conservatively report alive.
        return err != ERROR_INVALID_PARAMETER;
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    // SAFETY: `handle` is a valid process handle with `SYNCHRONIZE`.
    let wait = unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), 0) };
    // `WAIT_OBJECT_0` means the process has already exited; `WAIT_TIMEOUT` means still running.
    wait != WAIT_OBJECT_0
}

/// Polls until Windows process `pid` exits.
#[cfg(windows)]
pub(crate) async fn wait_for_exit(pid: u32, timeout: Duration) -> Result<()> {
    if pid == 0 {
        return Ok(());
    }
    let deadline = Instant::now() + timeout;
    let mut delay = Duration::from_millis(10);
    loop {
        if !is_alive(pid) {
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
