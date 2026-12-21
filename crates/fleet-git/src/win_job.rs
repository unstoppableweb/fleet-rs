//! Per-invocation Windows Job Object containment for `git.exe` subprocesses.
//!
//! Fleet spawns each Git process suspended, assigns it to a Windows Job Object,
//! and resumes its primary thread only after assignment succeeds. Cleanup
//! terminates every process in the Job Object.

#![expect(
    unsafe_code,
    reason = "Win32 Job Object, thread resume, and file disposition FFI for git.exe containment"
)]

use std::ffi::c_void;
use std::io;
use std::mem::{offset_of, size_of};
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::ptr;

const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;
const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
const INVALID_HANDLE_VALUE: *mut c_void = ptr::without_provenance_mut(usize::MAX);
const TH32CS_SNAPTHREAD: u32 = 0x0000_0004;
const THREAD_SUSPEND_RESUME: u32 = 0x0002;
const THREAD_QUERY_LIMITED_INFORMATION: u32 = 0x0800;
const FILE_DISPOSITION_INFO_EX: i32 = 21;
const FILE_BASIC_INFO_CLASS: i32 = 0;
const FILE_DISPOSITION_DELETE_POSIX_IGNORE_READONLY: u32 = 0x0000_0001 | 0x0000_0002 | 0x0000_0010;

#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(crate) struct FileBasicInfo {
    pub(crate) creation_time: i64,
    pub(crate) last_access_time: i64,
    pub(crate) last_write_time: i64,
    pub(crate) change_time: i64,
    pub(crate) file_attributes: u32,
}

const _: () = assert!(
    size_of::<FileBasicInfo>() == 40
        && offset_of!(FileBasicInfo, creation_time) == 0
        && offset_of!(FileBasicInfo, last_write_time) == 16
        && offset_of!(FileBasicInfo, change_time) == 24
        && offset_of!(FileBasicInfo, file_attributes) == 32
);

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct ThreadEntry32 {
    dw_size: u32,
    cnt_usage: u32,
    th32_thread_id: u32,
    th32_owner_process_id: u32,
    tp_base_pri: i32,
    tp_delta_pri: i32,
    dw_flags: u32,
}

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
    fn CreateToolhelp32Snapshot(dw_flags: u32, th32_process_id: u32) -> *mut c_void;
    fn Thread32First(h_snapshot: *mut c_void, lpte: *mut ThreadEntry32) -> i32;
    fn Thread32Next(h_snapshot: *mut c_void, lpte: *mut ThreadEntry32) -> i32;
    fn OpenThread(dw_desired_access: u32, b_inherit_handle: i32, dw_thread_id: u32) -> *mut c_void;
    fn GetProcessIdOfThread(thread: *mut c_void) -> u32;
    fn ResumeThread(h_thread: *mut c_void) -> u32;
    fn SetFileInformationByHandle(
        h_file: *mut c_void,
        file_information_class: i32,
        lp_file_information: *const c_void,
        dw_buffer_size: u32,
    ) -> i32;
    fn GetFileInformationByHandleEx(
        h_file: *mut c_void,
        file_information_class: i32,
        lp_file_information: *mut c_void,
        dw_buffer_size: u32,
    ) -> i32;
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

/// Resumes the suspended primary thread of `pid` while the caller owns the
/// child process handle so `pid` cannot be recycled.
pub(crate) fn resume_suspended_process(pid: u32) -> io::Result<()> {
    // SAFETY: `CreateToolhelp32Snapshot` takes integer flags and returns
    // `INVALID_HANDLE_VALUE` or a fresh owned snapshot handle.
    let snap_raw = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snap_raw.is_null() || snap_raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `snap_raw` is a valid owned handle returned by Toolhelp32.
    let snap = unsafe { OwnedHandle::from_raw_handle(snap_raw) };

    let struct_size = u32::try_from(size_of::<ThreadEntry32>())
        .map_err(|_| io::Error::other("THREADENTRY32 size overflow"))?;
    let min_size = offset_of!(ThreadEntry32, th32_owner_process_id) + size_of::<u32>();
    let mut entry = ThreadEntry32 {
        dw_size: struct_size,
        ..Default::default()
    };

    // SAFETY: `snap` is a valid Toolhelp32 handle and `entry.dw_size` is set.
    let mut ok = unsafe { Thread32First(snap.as_raw_handle(), &raw mut entry) };
    let mut resumed = 0usize;
    while ok != 0 {
        if usize::try_from(entry.dw_size).unwrap_or(0) >= min_size
            && entry.th32_owner_process_id == pid
        {
            let flags = THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION;
            // SAFETY: `OpenThread` returns null or an owned thread handle;
            // `GetProcessIdOfThread` verifies ownership by `pid`.
            let Some(thread) = (unsafe {
                let raw = OpenThread(flags, 0, entry.th32_thread_id);
                (!raw.is_null())
                    .then(|| OwnedHandle::from_raw_handle(raw))
                    .filter(|t| GetProcessIdOfThread(t.as_raw_handle()) == pid)
            }) else {
                entry.dw_size = struct_size;
                // SAFETY: `snap` and `entry` remain valid for the iteration.
                ok = unsafe { Thread32Next(snap.as_raw_handle(), &raw mut entry) };
                continue;
            };
            // SAFETY: `thread` is a valid thread handle with `THREAD_SUSPEND_RESUME`.
            let prev = unsafe { ResumeThread(thread.as_raw_handle()) };
            if prev == u32::MAX {
                return Err(io::Error::last_os_error());
            }
            if prev > 0 {
                resumed += 1;
            }
        }
        entry.dw_size = struct_size;
        // SAFETY: `snap` and `entry` remain valid for the iteration.
        ok = unsafe { Thread32Next(snap.as_raw_handle(), &raw mut entry) };
    }

    if resumed == 0 {
        return Err(io::Error::other(
            "suspended child process has no suspended primary thread to resume",
        ));
    }
    Ok(())
}

/// Unlinks a file handle opened with `DELETE` access without clearing the
/// underlying inode's `FILE_ATTRIBUTE_READONLY` bit on surviving hard links.
pub(crate) fn unlink_readonly_file(file: &std::fs::File) -> io::Result<()> {
    let flags = FILE_DISPOSITION_DELETE_POSIX_IGNORE_READONLY;
    let len = u32::try_from(size_of::<u32>()).unwrap_or(4);
    // SAFETY: `file` is valid and `flags` matches `FILE_DISPOSITION_INFO_EX`.
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FILE_DISPOSITION_INFO_EX,
            (&raw const flags).cast(),
            len,
        )
    };
    if ok != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Queries Win32 `FILE_BASIC_INFO` (creation, write, and change stamps plus
/// file attributes) for an open file or directory handle.
pub(crate) fn file_basic_info(file: &std::fs::File) -> io::Result<FileBasicInfo> {
    let mut info = FileBasicInfo::default();
    let len = u32::try_from(size_of::<FileBasicInfo>()).unwrap_or(0);
    // SAFETY: `file` owns a valid handle and `info` matches `FILE_BASIC_INFO`
    // (class 0) in size and alignment.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FILE_BASIC_INFO_CLASS,
            (&raw mut info).cast(),
            len,
        )
    };
    if ok != 0 {
        Ok(info)
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead as _, Write as _};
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
        const CREATE_SUSPENDED: u32 = 0x0000_0004;
        if let Ok(role) = std::env::var(HELPER_ENV) {
            if role == "parent" {
                // Spawn the grandchild immediately on startup; suspended spawn
                // plus mandatory job assignment before resume keeps it inside
                // the job without any handshake delay.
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
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW)
            .spawn()
            .unwrap();
        let job = WinJob::attach(child.as_raw_handle()).expect("attach child to job");
        resume_suspended_process(child.id()).expect("resume suspended child");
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
