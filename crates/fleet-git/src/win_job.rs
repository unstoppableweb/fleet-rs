//! Per-invocation Windows Job Object containment for `git.exe` subprocesses.
//!
//! Fleet attempts to attach each Git process to a Windows Job Object. Cleanup
//! terminates the processes assigned to the Job Object when attachment succeeds.

#![expect(
    unsafe_code,
    reason = "Win32 Job Object FFI for containing git.exe and its child helpers"
)]

use std::ffi::c_void;
use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::ptr;

const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;
const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
const INVALID_HANDLE_VALUE: *mut c_void = ptr::without_provenance_mut(usize::MAX);

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct JobObjectBasicLimitInformation {
    per_process_user_time_limit: i64,
    per_job_user_time_limit: i64,
    limit_flags: u32,
    minimum_working_set_size: usize,
    maximum_working_set_size: usize,
    active_process_limit: u32,
    affinity: usize,
    priority_class: u32,
    scheduling_class: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct JobObjectExtendedLimitInformation {
    basic_limit_information: JobObjectBasicLimitInformation,
    /// Matches Win32 `IO_COUNTERS` (six `u64` counters).
    io_info: [u64; 6],
    process_memory_limit: usize,
    job_memory_limit: usize,
    peak_process_memory_used: usize,
    peak_job_memory_used: usize,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateJobObjectW(lp_job_attributes: *const c_void, lp_name: *const u16) -> *mut c_void;
    fn SetInformationJobObject(
        h_job: *mut c_void,
        job_object_information_class: i32,
        lp_job_object_information: *const c_void,
        cb_job_object_information_length: u32,
    ) -> i32;
    fn AssignProcessToJobObject(h_job: *mut c_void, h_process: *mut c_void) -> i32;
    fn TerminateJobObject(h_job: *mut c_void, u_exit_code: u32) -> i32;
}

/// Unnamed Win32 Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
#[derive(Debug)]
pub(crate) struct WinJob {
    handle: OwnedHandle,
}

impl WinJob {
    /// Creates a job with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and assigns
    /// `process_handle` to it.
    pub(crate) fn attach(process_handle: *mut c_void) -> io::Result<Self> {
        if process_handle.is_null() || process_handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid process handle",
            ));
        }
        // SAFETY: Both arguments are optional null pointers; returns null on
        // failure or a fresh owned kernel handle.
        let raw = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `CreateJobObjectW` succeeded and returned a non-null owned handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw) };

        let mut info = JobObjectExtendedLimitInformation::default();
        info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let len = u32::try_from(size_of::<JobObjectExtendedLimitInformation>()).unwrap_or(0);
        // SAFETY: `handle` is a valid job handle and `info` is a properly sized
        // `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` struct matching class 9.
        let ok = unsafe {
            SetInformationJobObject(
                handle.as_raw_handle(),
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                (&raw const info).cast(),
                len,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `handle` is a valid job handle and `process_handle` is a live
        // process handle owned by the caller's `Child`.
        let ok = unsafe { AssignProcessToJobObject(handle.as_raw_handle(), process_handle) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { handle })
    }

    /// Terminates every process assigned to this job.
    pub(crate) fn terminate(&self) {
        // SAFETY: `self.handle` is a valid job handle with terminate access.
        let _ = unsafe { TerminateJobObject(self.handle.as_raw_handle(), 1) };
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead as _, Read as _, Write as _};
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    use super::*;

    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const HELPER_ENV: &str = "FLEET_GIT_WIN_JOB_HELPER";

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn OpenProcess(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            dw_process_id: u32,
        ) -> *mut c_void;
        fn WaitForSingleObject(h_handle: *mut c_void, dw_milliseconds: u32) -> u32;
    }

    fn open_sync_handle(pid: u32) -> Option<OwnedHandle> {
        const SYNCHRONIZE: u32 = 0x0010_0000;
        // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
        let raw = unsafe { OpenProcess(SYNCHRONIZE, 0, pid) };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return None;
        }
        // SAFETY: `raw` is a valid non-null owned process handle returned by `OpenProcess`.
        Some(unsafe { OwnedHandle::from_raw_handle(raw) })
    }

    fn wait_handle_dead(handle: &OwnedHandle, timeout_ms: u32) -> bool {
        const WAIT_OBJECT_0: u32 = 0;
        // SAFETY: `handle` has `SYNCHRONIZE` access.
        unsafe { WaitForSingleObject(handle.as_raw_handle(), timeout_ms) == WAIT_OBJECT_0 }
    }

    #[test]
    fn job_object_terminates_child_and_grandchild_together() {
        if let Ok(role) = std::env::var(HELPER_ENV) {
            if role == "parent" {
                // Wait for the test harness to attach this process to the Job
                // Object before spawning the grandchild.
                let mut go = [0u8; 1];
                if io::stdin().read_exact(&mut go).is_err() {
                    return;
                }
                let exe = std::env::current_exe().unwrap();
                let mut child = Command::new(exe)
                    .args([
                        "--exact",
                        "win_job::tests::job_object_terminates_child_and_grandchild_together",
                        "--nocapture",
                    ])
                    .env(HELPER_ENV, "grandchild")
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .creation_flags(CREATE_NO_WINDOW)
                    .spawn()
                    .unwrap();
                let mut out = io::stdout();
                writeln!(out, "{}", child.id()).unwrap();
                out.flush().unwrap();
                let _ = child.wait();
            } else if role == "grandchild" {
                loop {
                    std::thread::park();
                }
            }
            return;
        }

        let exe = std::env::current_exe().unwrap();
        let mut child = Command::new(exe)
            .args([
                "--exact",
                "win_job::tests::job_object_terminates_child_and_grandchild_together",
                "--nocapture",
            ])
            .env(HELPER_ENV, "parent")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .unwrap();
        let job = WinJob::attach(child.as_raw_handle()).expect("attach child to job");
        {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(b"g").unwrap();
            stdin.flush().unwrap();
        }
        let stdout = child.stdout.take().unwrap();
        let mut reader = io::BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "helper exited before printing grandchild pid");
            if let Ok(pid) = line.trim().parse::<u32>() {
                let grandchild =
                    open_sync_handle(pid).expect("grandchild process must be alive before kill");
                assert!(
                    !wait_handle_dead(&grandchild, 0),
                    "grandchild pid {pid} exited before WinJob::terminate"
                );
                job.terminate();
                let _ = child.wait();
                assert!(
                    wait_handle_dead(&grandchild, 5_000),
                    "grandchild pid {pid} survived WinJob::terminate"
                );
                break;
            }
        }
    }
}
