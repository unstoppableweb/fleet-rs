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
use std::os::windows::io::{AsRawHandle, FromRawHandle as _, OwnedHandle};
use std::ptr;
use std::sync::OnceLock;

const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;
const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
const INVALID_HANDLE_VALUE: *mut c_void = ptr::without_provenance_mut(usize::MAX);
const THREAD_SUSPEND_RESUME: u32 = 0x0002;
const STATUS_NO_MORE_ENTRIES: i32 = 0x8000_001A_u32.cast_signed();
const STATUS_ACCESS_DENIED: i32 = 0xC000_0022_u32.cast_signed();
const STATUS_INVALID_HANDLE: i32 = 0xC000_0008_u32.cast_signed();
const FILE_DISPOSITION_INFO_EX: i32 = 21;
const FILE_BASIC_INFO_CLASS: i32 = 0;
const FILE_DISPOSITION_DELETE_POSIX_IGNORE_READONLY: u32 = 0x0000_0001 | 0x0000_0002 | 0x0000_0010;

type NtGetNextThreadFn = unsafe extern "system" fn(
    process_handle: *mut c_void,
    thread_handle: *mut c_void,
    desired_access: u32,
    handle_attributes: u32,
    flags: u32,
    new_thread_handle: *mut *mut c_void,
) -> i32;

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
    fn GetModuleHandleW(lp_module_name: *const u16) -> *mut c_void;
    fn GetProcAddress(h_module: *mut c_void, lp_proc_name: *const u8) -> *const c_void;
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

fn nt_get_next_thread() -> io::Result<NtGetNextThreadFn> {
    static PROC: OnceLock<Option<NtGetNextThreadFn>> = OnceLock::new();
    PROC.get_or_init(|| {
        const NTDLL_W: &[u16] = &[
            b'n' as u16,
            b't' as u16,
            b'd' as u16,
            b'l' as u16,
            b'l' as u16,
            b'.' as u16,
            b'd' as u16,
            b'l' as u16,
            b'l' as u16,
            0,
        ];
        // SAFETY: `NTDLL_W` is a NUL-terminated UTF-16 module name; `ntdll.dll`
        // stays mapped for the lifetime of the process.
        let module = unsafe { GetModuleHandleW(NTDLL_W.as_ptr()) };
        if module.is_null() {
            return None;
        }
        // SAFETY: `module` is a loaded module handle and the symbol name is NUL-terminated ASCII.
        let sym = unsafe { GetProcAddress(module, c"NtGetNextThread".as_ptr().cast()) };
        if sym.is_null() {
            return None;
        }
        // SAFETY: `NtGetNextThread` in `ntdll.dll` uses the `stdcall`/`system` ABI matching `NtGetNextThreadFn`.
        Some(unsafe { std::mem::transmute::<*const c_void, NtGetNextThreadFn>(sym) })
    })
    .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "NtGetNextThread unavailable"))
}

fn ntstatus_to_io_error(status: i32) -> io::Error {
    match status {
        STATUS_ACCESS_DENIED => io::Error::from(io::ErrorKind::PermissionDenied),
        STATUS_INVALID_HANDLE => io::Error::from(io::ErrorKind::InvalidInput),
        _ => io::Error::other(format!("NTSTATUS 0x{:08x}", status.cast_unsigned())),
    }
}

fn enumerate_process_threads(process_handle: *mut c_void) -> io::Result<Vec<OwnedHandle>> {
    #[cfg(test)]
    if tests::FAIL_THREAD_ENUM
        .try_with(|flag| flag.swap(false, std::sync::atomic::Ordering::AcqRel))
        .unwrap_or(false)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "injected thread enumeration error",
        ));
    }
    if process_handle.is_null() || process_handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid process handle",
        ));
    }
    let next_thread = nt_get_next_thread()?;
    let mut threads: Vec<OwnedHandle> = Vec::with_capacity(2);
    loop {
        let mut next_raw: *mut c_void = ptr::null_mut();
        let prev_raw = threads
            .last()
            .map_or(ptr::null_mut(), AsRawHandle::as_raw_handle);
        // SAFETY: `process_handle` is an owned child process handle, `prev_raw`
        // is either null or a valid thread handle returned by an earlier iteration,
        // and `next_raw` is valid writable storage for the next handle.
        let status = unsafe {
            next_thread(
                process_handle,
                prev_raw,
                THREAD_SUSPEND_RESUME,
                0,
                0,
                &raw mut next_raw,
            )
        };
        if status == STATUS_NO_MORE_ENTRIES {
            break;
        }
        if status < 0 {
            return Err(ntstatus_to_io_error(status));
        }
        if next_raw.is_null() || next_raw == INVALID_HANDLE_VALUE {
            return Err(io::Error::other("NtGetNextThread returned invalid handle"));
        }
        // SAFETY: `NtGetNextThread` succeeded and returned a fresh owned handle.
        threads.push(unsafe { OwnedHandle::from_raw_handle(next_raw) });
    }
    Ok(threads)
}

fn validate_resume_counts(started: usize, still_suspended: bool) -> io::Result<()> {
    if still_suspended {
        return Err(io::Error::other(
            "suspended child primary thread remained suspended after resume",
        ));
    }
    if started == 0 {
        return Err(io::Error::other(
            "suspended child process has no suspended primary thread to resume",
        ));
    }
    Ok(())
}

/// Resumes the suspended primary thread of `process_handle` using per-process
/// handle enumeration and verifies that its suspend count drops to zero.
#[cfg(test)]
pub(crate) fn resume_suspended_process(process_handle: *mut c_void) -> io::Result<()> {
    resume_suspended_process_tracking(process_handle, &mut false)
}

/// Resumes the suspended primary thread of `process_handle`, setting
/// `resumed_any_thread` only after the first `ResumeThread` call is made.
pub(crate) fn resume_suspended_process_tracking(
    process_handle: *mut c_void,
    resumed_any_thread: &mut bool,
) -> io::Result<()> {
    let threads = enumerate_process_threads(process_handle)?;
    let mut started = 0usize;
    let mut still_suspended = false;
    for thread in &threads {
        // SAFETY: `thread` is a valid thread handle with `THREAD_SUSPEND_RESUME`.
        let prev = unsafe { ResumeThread(thread.as_raw_handle()) };
        *resumed_any_thread = true;
        if prev == u32::MAX {
            return Err(io::Error::last_os_error());
        }
        match prev {
            0 => {}
            1 => started += 1,
            _ => still_suspended = true,
        }
    }
    validate_resume_counts(started, still_suspended)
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
pub(crate) fn set_file_basic_info(file: &std::fs::File, info: &FileBasicInfo) -> io::Result<()> {
    let len = u32::try_from(size_of::<FileBasicInfo>()).unwrap_or(0);
    // SAFETY: `file` owns a valid handle with write-attributes access and `info`
    // matches `FILE_BASIC_INFO` (class 0) in size and alignment.
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FILE_BASIC_INFO_CLASS,
            ptr::from_ref(info).cast(),
            len,
        )
    };
    if ok != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::io::{BufRead as _, Write as _};
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    tokio::task_local! {
        pub(crate) static FAIL_THREAD_ENUM: Arc<AtomicBool>;
    }

    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const HELPER_ENV: &str = "FLEET_GIT_WIN_JOB_HELPER";
    const MAX_HELPER_STDOUT_BYTES: u64 = 4096;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn OpenProcess(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            dw_process_id: u32,
        ) -> *mut c_void;
        fn SuspendThread(h_thread: *mut c_void) -> u32;
        fn WaitForSingleObject(h_handle: *mut c_void, dw_milliseconds: u32) -> u32;
    }

    pub(crate) fn open_sync_handle(pid: u32) -> Option<OwnedHandle> {
        const SYNCHRONIZE: u32 = 0x0010_0000;
        // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
        let raw = unsafe { OpenProcess(SYNCHRONIZE, 0, pid) };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return None;
        }
        // SAFETY: `raw` is a valid non-null owned process handle returned by `OpenProcess`.
        Some(unsafe { OwnedHandle::from_raw_handle(raw) })
    }

    pub(crate) fn wait_handle_dead(handle: &OwnedHandle, timeout_ms: u32) -> bool {
        wait_raw_handle_dead(handle.as_raw_handle(), timeout_ms)
    }

    pub(crate) fn wait_raw_handle_dead(handle: *mut c_void, timeout_ms: u32) -> bool {
        const WAIT_OBJECT_0: u32 = 0;
        // SAFETY: `handle` is a valid kernel handle with `SYNCHRONIZE` access.
        unsafe { WaitForSingleObject(handle, timeout_ms) == WAIT_OBJECT_0 }
    }

    fn read_pid_line_bounded<R: io::Read>(reader: R, max_bytes: u64) -> io::Result<Option<u32>> {
        let mut bounded = io::BufReader::new(reader.take(max_bytes));
        let mut line = String::new();
        loop {
            line.clear();
            let n = bounded.read_line(&mut line)?;
            if n == 0 {
                return Ok(None);
            }
            if let Ok(pid) = line.trim().parse::<u32>() {
                return Ok(Some(pid));
            }
        }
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
        resume_suspended_process(child.as_raw_handle()).expect("resume suspended child");
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            let _ = tx.send(read_pid_line_bounded(stdout, MAX_HELPER_STDOUT_BYTES));
        });
        let pid = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("timed out reading grandchild pid from helper")
            .expect("read error from helper stdout")
            .expect("helper exited before printing grandchild pid");
        let grandchild =
            open_sync_handle(pid).expect("grandchild process must be alive before kill");
        assert!(
            !wait_handle_dead(&grandchild, 0),
            "grandchild pid {pid} exited before WinJob::terminate"
        );
        job.terminate();
        assert!(
            wait_raw_handle_dead(child.as_raw_handle(), 5_000),
            "parent helper survived WinJob::terminate"
        );
        assert!(
            child.try_wait().unwrap().is_some(),
            "parent helper exit status must be ready after handle signal"
        );
        assert!(
            wait_handle_dead(&grandchild, 5_000),
            "grandchild pid {pid} survived WinJob::terminate"
        );
        let _ = reader.join();
    }

    #[test]
    fn resume_suspended_process_proves_primary_thread_started() {
        const CREATE_SUSPENDED: u32 = 0x0000_0004;
        let exe = std::env::current_exe().unwrap();
        let mut child = Command::new(exe)
            .args(["--list"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW)
            .spawn()
            .unwrap();
        let job = WinJob::attach(child.as_raw_handle()).expect("attach child to job");
        let threads = enumerate_process_threads(child.as_raw_handle()).expect("enumerate threads");
        assert_eq!(
            threads.len(),
            1,
            "suspended child should have one primary thread"
        );
        // Add a second suspension count so one ResumeThread drops 2 -> 1 without starting execution.
        // SAFETY: `threads[0]` is a valid thread handle with `THREAD_SUSPEND_RESUME`.
        let prev_suspend = unsafe { SuspendThread(threads[0].as_raw_handle()) };
        assert_eq!(prev_suspend, 1);

        let err = resume_suspended_process(child.as_raw_handle())
            .expect_err("primary thread still suspended at count 1 must fail");
        assert!(
            err.to_string().contains("remained suspended"),
            "unexpected error: {err}"
        );
        assert!(
            !wait_raw_handle_dead(child.as_raw_handle(), 0),
            "child must still be suspended before second resume"
        );

        // Second resume drops 1 -> 0 and starts the primary thread.
        resume_suspended_process(child.as_raw_handle()).expect("second resume must start child");
        assert!(
            wait_raw_handle_dead(child.as_raw_handle(), 5_000),
            "resumed child did not exit within deadline"
        );
        assert!(child.try_wait().unwrap().is_some());
        drop(job);

        // An already-running process has suspend count 0 and must not report started.
        let mut running = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "win_job::tests::job_object_terminates_child_and_grandchild_together",
            ])
            .env(HELPER_ENV, "grandchild")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .unwrap();
        let running_job = WinJob::attach(running.as_raw_handle()).expect("attach running child");
        let err = resume_suspended_process(running.as_raw_handle())
            .expect_err("unsuspended child must fail primary-thread resume check");
        assert!(
            err.to_string().contains("no suspended primary thread"),
            "unexpected error: {err}"
        );
        running_job.terminate();
        assert!(wait_raw_handle_dead(running.as_raw_handle(), 5_000));
        let _ = running.try_wait();
    }

    #[test]
    fn bounded_stdout_read_stops_at_byte_cap() {
        let noisy = std::io::repeat(b'x');
        assert_eq!(
            read_pid_line_bounded(noisy, MAX_HELPER_STDOUT_BYTES).unwrap(),
            None
        );
    }
}
