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

#[cfg(windows)]
use std::os::windows::io::{AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle};
#[cfg(windows)]
use windows_sys::Win32::Foundation::{ERROR_INVALID_PARAMETER, GetLastError, WAIT_OBJECT_0};
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
#[cfg(windows)]
use windows_sys::Win32::System::Threading::{
    OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
};

#[cfg(windows)]
fn open_proc(pid: u32) -> std::result::Result<OwnedHandle, u32> {
    if pid == 0 {
        return Err(ERROR_INVALID_PARAMETER);
    }
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
    if raw.is_null() {
        // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
        return Err(unsafe { GetLastError() });
    }
    // SAFETY: `raw` is a fresh non-null handle returned by `OpenProcess`.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
}

/// Whether Windows process `pid` is still running (fails conservative on `ERROR_ACCESS_DENIED`).
#[cfg(windows)]
pub(crate) fn is_alive(pid: u32) -> bool {
    match open_proc(pid) {
        // SAFETY: `h` is a valid process handle with `SYNCHRONIZE`.
        Ok(h) => unsafe { WaitForSingleObject(h.as_raw_handle().cast(), 0) != WAIT_OBJECT_0 },
        Err(err) => err != ERROR_INVALID_PARAMETER,
    }
}

/// Opens a process handle with `SYNCHRONIZE` rights for handle-pinned exit waits.
#[cfg(windows)]
pub(crate) fn open_exit_handle(pid: u32) -> Option<OwnedHandle> {
    open_proc(pid).ok()
}

#[cfg(windows)]
async fn wait_until(timeout: Duration, mut done: impl FnMut() -> bool) -> Result<()> {
    let (deadline, mut delay) = (Instant::now() + timeout, Duration::from_millis(10));
    while !done() {
        if Instant::now() >= deadline {
            return Err(ClientError::Timeout {
                method: "daemon exit",
                after: timeout,
            });
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_millis(100));
    }
    Ok(())
}

/// Polls until the process pinned by `handle` exits (`WAIT_OBJECT_0`), avoiding PID reuse.
#[cfg(windows)]
pub(crate) async fn wait_for_exit_handle(h: BorrowedHandle<'_>, timeout: Duration) -> Result<()> {
    // SAFETY: `h` is a valid open process handle with `SYNCHRONIZE`.
    wait_until(timeout, || unsafe {
        WaitForSingleObject(h.as_raw_handle().cast(), 0) == WAIT_OBJECT_0
    })
    .await
}

/// Polls until Windows process `pid` exits.
#[cfg(windows)]
pub(crate) async fn wait_for_exit(pid: u32, timeout: Duration) -> Result<()> {
    if pid == 0 {
        return Ok(());
    }
    wait_until(timeout, || !is_alive(pid)).await
}

#[cfg(all(test, windows))]
mod tests {
    use std::os::windows::io::AsHandle as _;
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    use super::*;

    #[tokio::test]
    async fn wait_for_exit_handle_signals_on_exited_child_and_times_out_on_live() {
        use windows_sys::Win32::System::Threading::GetCurrentProcess;
        // SAFETY: `GetCurrentProcess` pseudo-handle is valid for the process lifetime.
        let cur = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().cast()) };
        let err = wait_for_exit_handle(cur, Duration::from_millis(25))
            .await
            .unwrap_err();
        assert!(matches!(err, ClientError::Timeout { .. }));
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "nonexistent_noop_test_name"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .spawn()
            .unwrap();
        let _ = child.wait().unwrap();
        wait_for_exit_handle(child.as_handle(), Duration::from_secs(1))
            .await
            .unwrap();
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
