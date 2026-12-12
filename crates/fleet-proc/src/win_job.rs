//! Windows child process supervision via Job Objects and suspended launch.
//!
//! Each supervised child is resolved to a native executable path (rejecting
//! `.cmd`/`.bat` batch scripts), spawned suspended via [`std::process::Command`]
//! with `CREATE_NO_WINDOW` and `CREATE_NEW_PROCESS_GROUP` (synchronizing handle
//! inheritance on Rust's standard process-creation lock), assigned to an
//! optional outer Job Object and a per-child Job Object with
//! `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, and only then resumed. Any failure
//! before resume terminates the suspended process fail-closed.
//!
//! When an [`OrphanRegistry`](crate::OrphanRegistry) is configured, the Job
//! Object is named `Local\fleetd-job-<scope16>-<pid>-<start_time>` so a
//! restarted daemon can inspect surviving descendants via `OpenJobObjectW`
//! (`ERROR_FILE_NOT_FOUND` proves the job and all its members are gone).
//!
//! Exit notification uses `RegisterWaitForSingleObject` (`WT_EXECUTEONLYONCE`),
//! which reports exit without polling, and unregisters waits on a dedicated OS
//! cleanup thread so reaping never stalls behind Tokio's shared blocking pool.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString, c_void};
use std::io;
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{
    AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, IntoRawHandle, OwnedHandle,
};
use std::os::windows::process::{CommandExt as _, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, mpsc};

use sha2::{Digest, Sha256};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::Notify;
use windows_sys::Win32::Foundation::{
    ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_MORE_DATA, FILETIME, GetLastError, HANDLE,
    INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_BASIC_PROCESS_ID_LIST, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectBasicProcessIdList, JobObjectExtendedLimitInformation, OpenJobObjectW,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Threading::{
    CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, CREATE_SUSPENDED, GetExitCodeProcess,
    GetProcessTimes, INFINITE, OpenThread, RegisterWaitForSingleObject, ResumeThread,
    THREAD_SUSPEND_RESUME, TerminateProcess, UnregisterWaitEx, WT_EXECUTEINWAITTHREAD,
    WT_EXECUTEONLYONCE,
};

use crate::gate::Gate;
use crate::identity::StartTime;
use crate::reaper::{Leader, Spawned};
use crate::spec::{EnvBase, EnvOp, EnvPolicy, SpawnSpec, StdioMode};

/// Win32 `JOB_OBJECT_QUERY` access right from `winnt.h`.
const JOB_OBJECT_QUERY: u32 = 0x0004;

/// Owned handle to a Windows Job Object.
#[derive(Debug)]
pub(crate) struct JobHandle(OwnedHandle);

impl JobHandle {
    /// Creates a new Job Object configured with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
    ///
    /// When `name` is `Some`, fails closed with [`io::ErrorKind::AlreadyExists`]
    /// if a job with that name already exists.
    pub(crate) fn create(name: Option<&str>) -> io::Result<Self> {
        let wide_name = name.map(encode_wide_nul_str).transpose()?;
        let name_ptr = wide_name.as_ref().map_or(ptr::null(), Vec::as_ptr);

        // Passing a null security descriptor uses the calling token's default
        // DACL, and the `Local\` object prefix isolates named jobs to the
        // current user's logon session.
        // SAFETY: `name_ptr` is either null or a valid NUL-terminated UTF-16
        // string for the duration of the call; default security attributes are
        // requested via a null pointer.
        let raw = unsafe { CreateJobObjectW(ptr::null(), name_ptr) };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // Read `GetLastError` immediately before any other call can overwrite it.
        // SAFETY: `GetLastError` reads thread-local Win32 error state.
        let last_err = unsafe { GetLastError() };
        // SAFETY: `CreateJobObjectW` returned a fresh non-null owned job handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };

        if name.is_some() && last_err == ERROR_ALREADY_EXISTS {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "named job object already exists",
            ));
        }

        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let limits_len = u32::try_from(size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>())
            .map_err(|_| io::Error::other("job limit struct size overflow"))?;
        // SAFETY: `handle` is a valid job handle and `limits` points to a
        // properly initialized `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` of length
        // `limits_len` bytes.
        let ok = unsafe {
            SetInformationJobObject(
                handle.as_raw_handle().cast(),
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                limits_len,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(handle))
    }

    /// Assigns `process` to this Job Object.
    pub(crate) fn assign_process(&self, process: BorrowedHandle<'_>) -> io::Result<()> {
        assign_handle_to_job(self.0.as_handle(), process)
    }

    /// Terminates every process in this Job Object with `exit_code`.
    pub(crate) fn terminate(&self, exit_code: u32) -> io::Result<()> {
        // SAFETY: `self.0` is a valid owned Job Object handle.
        let ok = unsafe { TerminateJobObject(self.0.as_raw_handle().cast(), exit_code) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Lists live process ids currently assigned to a Job Object handle.
    #[cfg(test)]
    pub(crate) fn query_handle_process_ids(job: BorrowedHandle<'_>) -> Option<Vec<u32>> {
        query_job_process_ids(job.as_raw_handle().cast())
    }

    /// Consumes this wrapper and returns its underlying `OwnedHandle`.
    #[cfg(test)]
    pub(crate) fn into_owned_handle(self) -> OwnedHandle {
        self.0
    }
}

fn assign_handle_to_job(job: BorrowedHandle<'_>, process: BorrowedHandle<'_>) -> io::Result<()> {
    // SAFETY: Both handles are valid kernel handles borrowed for the call.
    let ok = unsafe {
        AssignProcessToJobObject(job.as_raw_handle().cast(), process.as_raw_handle().cast())
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Deterministic 16-hex-char scope hash derived from an orphan registry path,
/// used to namespace per-child Job Object names across daemon restarts.
pub(crate) fn job_scope_hex(path: &Path) -> String {
    let normalized = normalize_scope_path(path);
    let digest = Sha256::digest(normalized.as_bytes());
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&digest[..8]);
    format!("{:016x}", u64::from_be_bytes(prefix))
}

fn normalize_scope_path(path: &Path) -> String {
    let canonical = match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => {
            std::fs::canonicalize(parent).map_or_else(|_| path.to_path_buf(), |p| p.join(name))
        }
        _ => std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()),
    };
    let text = canonical.to_string_lossy();
    let stripped = text.strip_prefix(r"\\?\UNC\").map_or_else(
        || text.strip_prefix(r"\\?\").unwrap_or(&text).to_owned(),
        |rest| format!(r"\\{rest}"),
    );
    stripped.to_ascii_lowercase()
}

/// Canonical named Job Object path for one supervised child.
pub(crate) fn job_object_name(scope_hex: &str, pgid: u32, start_time: StartTime) -> String {
    format!(r"Local\fleetd-job-{scope_hex}-{pgid}-{start_time}")
}

/// Queries live process ids in the named Job Object for `(scope_hex, pgid, start_time)`.
///
/// - `Some(vec![])` when `OpenJobObjectW` returns `ERROR_FILE_NOT_FOUND` (the
///   job and every member process are provably gone).
/// - `Some(pids)` when the job exists and its complete process list was read.
/// - `None` when `start_time` is missing or the job could not be queried
///   completely (fail-closed).
pub(crate) fn query_named_job_members(
    scope_hex: &str,
    pgid: u32,
    start_time: Option<StartTime>,
) -> Option<Vec<u32>> {
    let start_time = start_time?;
    let name = job_object_name(scope_hex, pgid, start_time);
    let wide = encode_wide_nul_str(&name).ok()?;
    // SAFETY: `wide` is a valid NUL-terminated UTF-16 string for this call.
    let raw = unsafe { OpenJobObjectW(JOB_OBJECT_QUERY, 0, wide.as_ptr()) };
    if raw.is_null() {
        // SAFETY: Reads thread-local Win32 error set by `OpenJobObjectW`.
        let err = unsafe { GetLastError() };
        return (err == ERROR_FILE_NOT_FOUND).then(Vec::new);
    }
    // SAFETY: `OpenJobObjectW` returned a fresh non-null owned job handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    query_job_process_ids(handle.as_raw_handle().cast())
}

fn query_job_process_ids(job: HANDLE) -> Option<Vec<u32>> {
    const MAX_CAP: usize = 65_536;
    let header_bytes = offset_of!(JOBOBJECT_BASIC_PROCESS_ID_LIST, ProcessIdList);
    let mut cap: usize = 64;

    for _ in 0..5 {
        let total_bytes = header_bytes.checked_add(cap.checked_mul(size_of::<usize>())?)?;
        let words = total_bytes.div_ceil(size_of::<usize>());
        let buf_len = u32::try_from(words.checked_mul(size_of::<usize>())?).ok()?;
        let mut buf: Vec<usize> = vec![0; words];
        let mut returned: u32 = 0;

        // SAFETY: `buf` is aligned to `align_of::<usize>()` (matching
        // `JOBOBJECT_BASIC_PROCESS_ID_LIST`), writable for `buf_len` bytes, and
        // `returned` is a valid local `u32`.
        let ok = unsafe {
            QueryInformationJobObject(
                job,
                JobObjectBasicProcessIdList,
                buf.as_mut_ptr().cast(),
                buf_len,
                &raw mut returned,
            )
        };
        if ok == 0 {
            // SAFETY: Reads thread-local Win32 error set by `QueryInformationJobObject`.
            let err = unsafe { GetLastError() };
            if err != ERROR_MORE_DATA {
                return None;
            }
            // SAFETY: `buf` is at least `size_of::<JOBOBJECT_BASIC_PROCESS_ID_LIST>()`
            // bytes and properly aligned; `QueryInformationJobObject` writes the
            // header count even on `ERROR_MORE_DATA`.
            let header = unsafe { &*buf.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>() };
            let needed = usize::try_from(header.NumberOfAssignedProcesses).ok()?;
            cap = cap.saturating_mul(2).max(needed.saturating_add(16));
            if cap > MAX_CAP {
                return None;
            }
            continue;
        }

        // SAFETY: `QueryInformationJobObject` succeeded and initialized the
        // `JOBOBJECT_BASIC_PROCESS_ID_LIST` header at the start of `buf`.
        let header = unsafe { &*buf.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>() };
        let assigned = usize::try_from(header.NumberOfAssignedProcesses).ok()?;
        let listed = usize::try_from(header.NumberOfProcessIdsInList).ok()?;
        if listed < assigned {
            cap = cap.saturating_mul(2).max(assigned.saturating_add(16));
            if cap > MAX_CAP {
                return None;
            }
            continue;
        }
        let needed_bytes = header_bytes.checked_add(listed.checked_mul(size_of::<usize>())?)?;
        let returned_bytes = usize::try_from(returned).ok()?;
        if returned_bytes < needed_bytes || needed_bytes > usize::try_from(buf_len).ok()? {
            return None;
        }

        let list_base = buf.as_ptr().cast::<u8>();
        let mut pids = Vec::with_capacity(listed);
        for idx in 0..listed {
            let offset = header_bytes + idx * size_of::<usize>();
            // SAFETY: `offset + size_of::<usize>() <= needed_bytes <= returned_bytes`
            // and `needed_bytes <= buf_len`.
            let raw_pid = unsafe { ptr::read_unaligned(list_base.add(offset).cast::<usize>()) };
            if let Ok(pid) = u32::try_from(raw_pid)
                && pid != 0
            {
                pids.push(pid);
            }
        }
        return Some(pids);
    }
    None
}

/// Reads a process's creation time (`FILETIME` in 100-ns ticks since 1601-01-01 UTC).
pub(crate) fn process_creation_time(process: BorrowedHandle<'_>) -> io::Result<StartTime> {
    let mut creation = MaybeUninit::<FILETIME>::zeroed();
    let mut exit = MaybeUninit::<FILETIME>::zeroed();
    let mut kernel = MaybeUninit::<FILETIME>::zeroed();
    let mut user = MaybeUninit::<FILETIME>::zeroed();
    // SAFETY: `process` is a valid process handle with at least
    // `PROCESS_QUERY_LIMITED_INFORMATION`, and all four `FILETIME` pointers
    // refer to valid stack locals.
    let ok = unsafe {
        GetProcessTimes(
            process.as_raw_handle().cast(),
            creation.as_mut_ptr(),
            exit.as_mut_ptr(),
            kernel.as_mut_ptr(),
            user.as_mut_ptr(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetProcessTimes` initialized `creation` on success.
    let creation = unsafe { creation.assume_init() };
    Ok((u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime))
}

/// A started and resumed Windows child whose stdio pipes have not yet been
/// wrapped for Tokio or registered with the wait thread pool.
pub(crate) struct WindowsRawChild {
    pid: u32,
    start_time: StartTime,
    process: OwnedHandle,
    job: Arc<JobHandle>,
    stdin: Option<std::process::ChildStdin>,
    stdout: Option<std::process::ChildStdout>,
    stderr: Option<std::process::ChildStderr>,
}

/// Spawns `spec` suspended via [`std::process::Command`], assigns it to any
/// `outer_job` and a per-child Job Object, captures its creation time, and
/// resumes its primary thread.
///
/// Using [`std::process::Command`] synchronizes child stdio handle inheritance
/// under Rust's standard `CREATE_PROCESS_LOCK` so concurrent `std`/`tokio`
/// process launches in the same process cannot inherit this child's pipe ends.
///
/// Any failure before resume terminates the suspended process fail-closed.
pub(crate) fn start(
    spec: &SpawnSpec,
    removals: Option<&BTreeSet<String>>,
    protected_env: &[&str],
    job_scope: Option<&str>,
    outer_job: Option<BorrowedHandle<'_>>,
) -> io::Result<WindowsRawChild> {
    let resolved_env = resolve_env(&spec.env, removals, protected_env)?;
    let resolved_program = resolve_program(
        &spec.program,
        spec.cwd.as_deref(),
        resolved_env.path.as_deref(),
    )?;

    let mut cmd = Command::new(&resolved_program);
    cmd.args(&spec.args);
    if let Some(dir) = &spec.cwd {
        cmd.current_dir(dir);
    }
    if let Some(entries) = resolved_env.entries {
        cmd.env_clear();
        for (k, v) in entries.into_values() {
            cmd.env(k, v);
        }
    }
    cmd.stdin(match spec.stdin {
        StdioMode::Piped => Stdio::piped(),
        StdioMode::Null => Stdio::null(),
    });
    cmd.stdout(match spec.stdout {
        StdioMode::Piped => Stdio::piped(),
        StdioMode::Null => Stdio::null(),
    });
    cmd.stderr(match spec.stderr {
        StdioMode::Piped => Stdio::piped(),
        StdioMode::Null => Stdio::null(),
    });
    cmd.creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP);

    let mut child = cmd.spawn()?;
    let pid = child.id();
    let parent_stdin = child.stdin.take();
    let parent_stdout = child.stdout.take();
    let parent_stderr = match spec.stderr {
        StdioMode::Piped => {
            let Some(stderr) = child.stderr.take() else {
                let _ = child.kill();
                return Err(io::Error::other("spawned child missing piped stderr"));
            };
            Some(stderr)
        }
        StdioMode::Null => None,
    };

    // Transfer `hProcess` immediately into a pre-resume guard that terminates
    // the suspended process on any error before resume.
    // SAFETY: `child.into_raw_handle()` transfers ownership of the valid
    // Windows process handle created by `Command::spawn`.
    let raw_process = unsafe { OwnedHandle::from_raw_handle(child.into_raw_handle()) };
    let suspended = SuspendedChild {
        process: Some(raw_process),
    };

    let start_time = process_creation_time(suspended.process_handle()?)?;
    if let Some(outer) = outer_job {
        assign_handle_to_job(outer, suspended.process_handle()?)?;
    }
    let job_name = job_scope.map(|scope| job_object_name(scope, pid, start_time));
    let job = Arc::new(JobHandle::create(job_name.as_deref())?);
    job.assign_process(suspended.process_handle()?)?;

    resume_suspended_process(pid)?;
    let process = suspended.disarm()?;

    Ok(WindowsRawChild {
        pid,
        start_time,
        process,
        job,
        stdin: parent_stdin,
        stdout: parent_stdout,
        stderr: parent_stderr,
    })
}

/// Resumes the suspended primary thread of `pid` while the caller still owns
/// `hProcess` (guaranteeing `pid` cannot be recycled).
fn resume_suspended_process(pid: u32) -> io::Result<()> {
    // SAFETY: `CreateToolhelp32Snapshot` takes integer flags and returns either
    // `INVALID_HANDLE_VALUE` or a fresh owned snapshot handle.
    let snap_raw = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snap_raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `snap_raw` is a valid owned handle returned by Toolhelp32.
    let snap = unsafe { OwnedHandle::from_raw_handle(snap_raw.cast()) };

    let struct_size = u32::try_from(size_of::<THREADENTRY32>())
        .map_err(|_| io::Error::other("THREADENTRY32 size overflow"))?;
    let min_size = offset_of!(THREADENTRY32, th32OwnerProcessID) + size_of::<u32>();
    let mut entry = THREADENTRY32 {
        dwSize: struct_size,
        ..Default::default()
    };

    // SAFETY: `snap` is a valid Toolhelp32 handle and `entry.dwSize` is set.
    let mut ok = unsafe { Thread32First(snap.as_raw_handle().cast(), &raw mut entry) };
    let mut resumed = 0usize;
    while ok != 0 {
        if usize::try_from(entry.dwSize).unwrap_or(0) >= min_size && entry.th32OwnerProcessID == pid
        {
            // SAFETY: `OpenThread` takes integer access rights and thread id
            // and returns null or a fresh owned thread handle.
            let raw_thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
            if raw_thread.is_null() {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `raw_thread` is a valid non-null owned thread handle.
            let thread = unsafe { OwnedHandle::from_raw_handle(raw_thread.cast()) };
            // SAFETY: `thread` is a valid thread handle with `THREAD_SUSPEND_RESUME`.
            let prev = unsafe { ResumeThread(thread.as_raw_handle().cast()) };
            if prev == u32::MAX {
                return Err(io::Error::last_os_error());
            }
            if prev > 0 {
                resumed += 1;
            }
        }
        entry.dwSize = struct_size;
        // SAFETY: `snap` and `entry` remain valid for the iteration.
        ok = unsafe { Thread32Next(snap.as_raw_handle().cast(), &raw mut entry) };
    }

    if resumed == 0 {
        return Err(io::Error::other(
            "suspended child process has no suspended primary thread to resume",
        ));
    }
    Ok(())
}

/// Wraps a started Windows child's stdio pipes for Tokio and registers for exit
/// notification via `RegisterWaitForSingleObject`.
pub(crate) fn register(raw: WindowsRawChild) -> io::Result<Spawned> {
    let WindowsRawChild {
        pid,
        start_time,
        process,
        job,
        stdin,
        stdout,
        stderr,
    } = raw;

    let pipes =
        (|| -> io::Result<(Option<ChildStdin>, Option<ChildStdout>, Option<ChildStderr>)> {
            let stdin = stdin.map(ChildStdin::from_std).transpose()?;
            let stdout = stdout.map(ChildStdout::from_std).transpose()?;
            let stderr = stderr.map(ChildStderr::from_std).transpose()?;
            Ok((stdin, stdout, stderr))
        })();

    let (stdin, stdout, stderr) = match pipes {
        Ok(pipes) => pipes,
        Err(error) => {
            let _ = job.terminate(1);
            return Err(error);
        }
    };

    let gate = Arc::new(Gate::with_job(pid, Arc::clone(&job)));
    let leader = match WindowsLeader::new(process, Arc::clone(&gate)) {
        Ok(leader) => leader,
        Err(error) => {
            gate.sweep_and_close();
            return Err(error);
        }
    };

    Ok(Spawned {
        pid,
        start_time,
        gate,
        leader: Leader::Windows(leader),
        stdin,
        stdout,
        stderr,
    })
}

/// Fail-closed pre-resume guard: terminates a suspended process if dropped
/// before [`Self::disarm`].
struct SuspendedChild {
    process: Option<OwnedHandle>,
}

impl SuspendedChild {
    fn process_handle(&self) -> io::Result<BorrowedHandle<'_>> {
        self.process
            .as_ref()
            .map(AsHandle::as_handle)
            .ok_or_else(|| io::Error::other("suspended process handle missing"))
    }

    fn disarm(mut self) -> io::Result<OwnedHandle> {
        self.process
            .take()
            .ok_or_else(|| io::Error::other("suspended process handle missing"))
    }
}

impl Drop for SuspendedChild {
    fn drop(&mut self) {
        if let Some(process) = self.process.take() {
            // SAFETY: `process` is a valid owned handle to our suspended child.
            let _ = unsafe { TerminateProcess(process.as_raw_handle().cast(), 1) };
        }
    }
}

/// Shared notification state bridged from the Win32 wait thread pool callback
/// into Tokio's async executor.
struct ExitSignal {
    done: AtomicBool,
    notify: Notify,
}

impl ExitSignal {
    fn new() -> Self {
        Self {
            done: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    async fn wait(&self) {
        while !self.done.load(Ordering::Acquire) {
            let notified = self.notify.notified();
            if self.done.load(Ordering::Acquire) {
                break;
            }
            notified.await;
        }
    }
}

/// Owned handle returned by `RegisterWaitForSingleObject`.
struct WaitHandle(HANDLE);

// SAFETY: A Win32 wait registration handle is a kernel/thread-pool handle valid
// across threads and exclusively owned by `ProcessWait`, which unregisters it
// synchronously in `Drop`.
unsafe impl Send for WaitHandle {}
// SAFETY: `ProcessWait` never mutates or shares the wait handle concurrently.
unsafe impl Sync for WaitHandle {}

/// RAII registration for `RegisterWaitForSingleObject`.
///
/// Field drop order matters: `Drop::drop` runs `UnregisterWaitEx(...,
/// INVALID_HANDLE_VALUE)` (waiting for any in-flight callback to finish) before
/// `_signal` and `_process` are dropped. Retaining an `Arc<OwnedHandle>` to the
/// process guarantees the kernel handle remains open until unregistration
/// completes even when `Drop` runs on the dedicated cleanup thread.
struct ProcessWait {
    wait_handle: WaitHandle,
    _signal: Arc<ExitSignal>,
    _process: Arc<OwnedHandle>,
}

impl ProcessWait {
    fn register(process: Arc<OwnedHandle>, signal: Arc<ExitSignal>) -> io::Result<Self> {
        let mut wait_handle: HANDLE = ptr::null_mut();
        let context: *const ExitSignal = Arc::as_ptr(&signal);
        // SAFETY: `_process` keeps `process` open and `_signal` keeps `context`
        // valid until `UnregisterWaitEx(..., INVALID_HANDLE_VALUE)` completes
        // in `Drop`.
        let ok = unsafe {
            RegisterWaitForSingleObject(
                &raw mut wait_handle,
                process.as_raw_handle().cast(),
                Some(on_process_exit),
                context.cast(),
                INFINITE,
                WT_EXECUTEINWAITTHREAD | WT_EXECUTEONLYONCE,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            wait_handle: WaitHandle(wait_handle),
            _signal: signal,
            _process: process,
        })
    }
}

impl Drop for ProcessWait {
    fn drop(&mut self) {
        if !self.wait_handle.0.is_null() {
            // SAFETY: `wait_handle` came from `RegisterWaitForSingleObject` and
            // is unregistered once here. Passing `INVALID_HANDLE_VALUE` blocks
            // until any in-flight `on_process_exit` callback returns; the
            // callback only sets an atomic and notifies waiters, so it cannot
            // deadlock.
            let _ = unsafe { UnregisterWaitEx(self.wait_handle.0, INVALID_HANDLE_VALUE) };
            self.wait_handle.0 = ptr::null_mut();
        }
    }
}

struct WaitCleanupReq {
    wait: ProcessWait,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

/// Dedicated OS thread for `UnregisterWaitEx(..., INVALID_HANDLE_VALUE)` so
/// leader reaping never contends with Tokio's shared blocking pool (which
/// Windows `ChildStderr` reads also occupy).
///
/// The channel is unbounded because sending from [`WindowsLeader::wait`] or
/// `Drop` must never block a Tokio async worker thread, and queue depth is
/// naturally bounded 1:1 by the number of exited children whose wait
/// unregistration is in flight.
fn wait_cleanup_sender() -> Option<&'static mpsc::Sender<WaitCleanupReq>> {
    static SENDER: OnceLock<Option<mpsc::Sender<WaitCleanupReq>>> = OnceLock::new();
    SENDER
        .get_or_init(|| {
            let (tx, rx) = mpsc::channel::<WaitCleanupReq>();
            let spawned = std::thread::Builder::new()
                .name("fleet-proc-wait-cleanup".to_owned())
                .spawn(move || {
                    while let Ok(req) = rx.recv() {
                        drop(req.wait);
                        if let Some(done) = req.done {
                            let _ = done.send(());
                        }
                    }
                });
            match spawned {
                Ok(_) => Some(tx),
                Err(error) => {
                    tracing::warn!(%error, "failed to start Windows wait cleanup thread");
                    None
                }
            }
        })
        .as_ref()
}

/// Win32 thread-pool wait callback for child process exit.
///
/// # Safety
///
/// `context` must point to a live [`ExitSignal`] owned by the [`ProcessWait`]
/// whose registration triggered this callback.
unsafe extern "system" fn on_process_exit(context: *mut c_void, _timed_out: bool) {
    if context.is_null() {
        return;
    }
    // SAFETY: `ProcessWait` keeps `Arc<ExitSignal>` alive until
    // `UnregisterWaitEx(..., INVALID_HANDLE_VALUE)` completes, guaranteeing
    // `context` is valid and non-dangling for the entire callback.
    let signal = unsafe { &*context.cast::<ExitSignal>() };
    signal.done.store(true, Ordering::Release);
    signal.notify.notify_waiters();
}

/// Windows child leader waiter backed by `RegisterWaitForSingleObject` and a
/// per-child Job Object.
///
/// Field drop order is critical: `wait` MUST drop before `process` so
/// `UnregisterWaitEx` completes before `CloseHandle(process)`.
pub(crate) struct WindowsLeader {
    wait: Option<ProcessWait>,
    process: Option<Arc<OwnedHandle>>,
    gate: Arc<Gate>,
    signal: Arc<ExitSignal>,
    status: Option<io::Result<ExitStatus>>,
    cleanup_rx: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl WindowsLeader {
    fn new(process: OwnedHandle, gate: Arc<Gate>) -> io::Result<Self> {
        let process = Arc::new(process);
        let signal = Arc::new(ExitSignal::new());
        let wait = ProcessWait::register(Arc::clone(&process), Arc::clone(&signal))?;
        Ok(Self {
            wait: Some(wait),
            process: Some(process),
            gate,
            signal,
            status: None,
            cleanup_rx: None,
        })
    }

    /// Waits for the leader process to exit, sweeps its Job Object immediately,
    /// closes its [`Gate`], unregisters its Win32 wait off Tokio's blocking
    /// pool, and returns its Windows exit status. Cancel-safe.
    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.signal.wait().await;
        if self.status.is_none() {
            // Sweep any surviving descendants in the Job Object and close the
            // gate immediately so descendants release stdio pipes before wait
            // cleanup.
            self.gate.sweep_and_close();
            let Some(process) = self.process.take() else {
                return Err(io::Error::other("the leader was already reaped"));
            };
            let mut code: u32 = 0;
            // SAFETY: `process` is a valid owned handle to the exited child and
            // `code` is a valid stack local.
            let ok = unsafe { GetExitCodeProcess(process.as_raw_handle().cast(), &raw mut code) };
            let status_result = if ok == 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(ExitStatus::from_raw(code))
            };
            self.status = Some(status_result);
            // Drop our `Arc<OwnedHandle>` clone before unregistering so the
            // cleanup thread closes the final OS process handle as soon as
            // `UnregisterWaitEx` finishes.
            drop(process);
            if let Some(wait) = self.wait.take() {
                if let Some(sender) = wait_cleanup_sender() {
                    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                    if let Err(mpsc::SendError(req)) = sender.send(WaitCleanupReq {
                        wait,
                        done: Some(done_tx),
                    }) {
                        drop(req.wait);
                    } else {
                        self.cleanup_rx = Some(done_rx);
                    }
                } else {
                    drop(wait);
                }
            }
        }
        if let Some(rx) = self.cleanup_rx.as_mut() {
            let _ = rx.await;
            self.cleanup_rx = None;
        }
        self.status
            .take()
            .unwrap_or_else(|| Err(io::Error::other("the leader was already reaped")))
    }
}

impl Drop for WindowsLeader {
    fn drop(&mut self) {
        let wait = self.wait.take();
        let process = self.process.take();
        if process.is_some() {
            // Runtime teardown before the child exited: terminate the Job Object
            // and close the gate before unregistering the wait and closing the
            // process handle.
            self.gate.sweep_and_close();
        }
        // Drop our `Arc` clone; `ProcessWait` keeps the handle alive until
        // `UnregisterWaitEx` completes on the dedicated cleanup thread.
        drop(process);
        if let Some(wait) = wait {
            if let Some(sender) = wait_cleanup_sender() {
                if let Err(mpsc::SendError(req)) = sender.send(WaitCleanupReq { wait, done: None })
                {
                    drop(req.wait);
                }
            } else {
                drop(wait);
            }
        }
    }
}

fn encode_wide_nul_str(s: &str) -> io::Result<Vec<u16>> {
    encode_wide_nul_os(OsStr::new(s))
}

fn encode_wide_nul_os(s: &OsStr) -> io::Result<Vec<u16>> {
    let mut out = Vec::with_capacity(s.len() + 1);
    for unit in s.encode_wide() {
        if unit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "string contains embedded NUL",
            ));
        }
        out.push(unit);
    }
    out.push(0);
    Ok(out)
}

/// Case-insensitive Windows environment key for deduplication.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct WinEnvKey(Vec<u16>);

impl WinEnvKey {
    fn from_wide(units: &[u16]) -> Self {
        let mut folded = Vec::with_capacity(units.len());
        for decoded in std::char::decode_utf16(units.iter().copied()) {
            match decoded {
                Ok(ch) => {
                    for upper in ch.to_uppercase() {
                        let mut buf = [0u16; 2];
                        folded.extend_from_slice(upper.encode_utf16(&mut buf));
                    }
                }
                Err(unpaired) => folded.push(unpaired.unpaired_surrogate()),
            }
        }
        Self(folded)
    }

    fn from_os(s: &OsStr) -> Self {
        let units: Vec<u16> = s.encode_wide().collect();
        Self::from_wide(&units)
    }
}

/// Effective Windows environment entries plus the child's resolved `PATH`.
struct ResolvedEnv {
    entries: Option<BTreeMap<WinEnvKey, (OsString, OsString)>>,
    path: Option<OsString>,
}

/// Resolves the effective child environment map and extracts the effective
/// child `PATH` for explicit program resolution.
fn resolve_env(
    policy: &EnvPolicy,
    removals: Option<&BTreeSet<String>>,
    protected_env: &[&str],
) -> io::Result<ResolvedEnv> {
    let has_removals = removals.is_some_and(|r| !r.is_empty());
    if matches!(policy.base(), EnvBase::Inherit) && policy.ops().is_empty() && !has_removals {
        return Ok(ResolvedEnv {
            entries: None,
            path: std::env::var_os("PATH"),
        });
    }

    let mut entries: BTreeMap<WinEnvKey, (OsString, OsString)> = BTreeMap::new();
    match policy.base() {
        EnvBase::Inherit => {
            for (k, v) in std::env::vars_os() {
                if let Err(error) = insert_env_entry(&mut entries, &k, &v, true) {
                    tracing::debug!(%error, "skipping malformed inherited Windows environment entry");
                }
            }
        }
        EnvBase::Clean => {}
        EnvBase::Allowlist(names) => {
            for name in names {
                if let Some(val) = std::env::var_os(name) {
                    insert_env_entry(&mut entries, name, &val, false)?;
                }
            }
        }
    }

    for op in policy.ops() {
        match op {
            EnvOp::Set(k, v) => insert_env_entry(&mut entries, k, v, false)?,
            EnvOp::Remove(k) => {
                let units = validate_env_key(k, false)?;
                entries.remove(&WinEnvKey::from_wide(&units));
            }
        }
    }

    if let Some(removals) = removals {
        let protected: Vec<WinEnvKey> = protected_env
            .iter()
            .map(|name| WinEnvKey::from_os(OsStr::new(name)))
            .collect();
        for name in removals {
            let key = WinEnvKey::from_os(OsStr::new(name));
            if !protected.contains(&key) {
                entries.remove(&key);
            }
        }
    }

    let path = entries
        .get(&WinEnvKey::from_os(OsStr::new("PATH")))
        .map(|(_, val)| val.clone());

    Ok(ResolvedEnv {
        entries: Some(entries),
        path,
    })
}

fn batch_script_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "batch scripts (.cmd/.bat) are not supported by direct Windows supervision",
    )
}

/// Returns `true` if `path`'s final filename resolves to a `.cmd` or `.bat`
/// script after accounting for Windows trailing dots/spaces and NTFS ADS
/// suffixes.
fn is_batch_path(path: &Path) -> bool {
    let Some(file_name) = path.file_name() else {
        return false;
    };
    let units: Vec<u16> = file_name.encode_wide().collect();
    let base = match units.iter().position(|&u| u == u16::from(b':')) {
        Some(idx) => &units[..idx],
        None => &units[..],
    };
    let trimmed_end = base
        .iter()
        .rposition(|&u| u != u16::from(b'.') && u != u16::from(b' '))
        .map_or(0, |idx| idx + 1);
    let trimmed = &base[..trimmed_end];
    ends_with_ascii_ignore_case(trimmed, b".cmd") || ends_with_ascii_ignore_case(trimmed, b".bat")
}

fn ends_with_ascii_ignore_case(units: &[u16], suffix: &[u8]) -> bool {
    if units.len() < suffix.len() {
        return false;
    }
    let tail = &units[units.len() - suffix.len()..];
    tail.iter()
        .zip(suffix.iter())
        .all(|(&u, &b)| u8::try_from(u).is_ok_and(|c| c.eq_ignore_ascii_case(&b)))
}

/// Resolves `program` to a concrete absolute native executable path.
///
/// Rejects `.cmd` and `.bat` targets (explicit or resolved via `PATH`) with
/// [`io::ErrorKind::InvalidInput`]. Bare names (no path separators or drive
/// prefix) search strictly the effective child `PATH` — never the parent's
/// current working directory, `spec.cwd`, or the calling executable's
/// directory.
fn resolve_program(
    program: &OsStr,
    cwd: Option<&Path>,
    child_path: Option<&OsStr>,
) -> io::Result<PathBuf> {
    let units: Vec<u16> = program.encode_wide().collect();
    if units.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "program path is empty",
        ));
    }
    if units.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "program path contains embedded NUL",
        ));
    }
    if units.contains(&u16::from(b'"')) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "program path contains quote character",
        ));
    }
    if is_batch_path(Path::new(program)) {
        return Err(batch_script_error());
    }

    let has_path_component = units
        .iter()
        .any(|&u| u == u16::from(b'\\') || u == u16::from(b'/') || u == u16::from(b':'));
    if has_path_component {
        let path = Path::new(program);
        let base = if path.is_relative() && !units.contains(&u16::from(b':')) {
            if let Some(dir) = cwd {
                dir.join(path)
            } else {
                path.to_path_buf()
            }
        } else {
            path.to_path_buf()
        };
        if let Some(found) = find_native_executable_at(&base) {
            return finalize_resolved_program(&found);
        }
        if has_batch_executable_at(&base) {
            return Err(batch_script_error());
        }
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "program executable not found",
        ));
    }

    let Some(path_val) = child_path else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "bare program cannot be resolved without PATH",
        ));
    };
    let mut saw_batch = false;
    for dir in std::env::split_paths(path_val) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join(program);
        if let Some(found) = find_native_executable_at(&candidate) {
            return finalize_resolved_program(&found);
        }
        if has_batch_executable_at(&candidate) {
            saw_batch = true;
        }
    }
    if saw_batch {
        return Err(batch_script_error());
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "program executable not found on PATH",
    ))
}

fn finalize_resolved_program(found: &Path) -> io::Result<PathBuf> {
    if is_batch_path(found) || std::fs::canonicalize(found).is_ok_and(|p| is_batch_path(&p)) {
        return Err(batch_script_error());
    }
    std::path::absolute(found)
}

fn find_native_executable_at(candidate: &Path) -> Option<PathBuf> {
    if candidate.extension().is_some() {
        if !is_batch_path(candidate) && candidate.is_file() {
            return Some(candidate.to_path_buf());
        }
        for ext in [".exe", ".com"] {
            let with_ext = append_os_suffix(candidate, ext);
            if with_ext.is_file() {
                return Some(with_ext);
            }
        }
        return None;
    }
    for ext in [".exe", ".com"] {
        let with_ext = append_os_suffix(candidate, ext);
        if with_ext.is_file() {
            return Some(with_ext);
        }
    }
    (!is_batch_path(candidate) && candidate.is_file()).then(|| candidate.to_path_buf())
}

fn has_batch_executable_at(candidate: &Path) -> bool {
    if is_batch_path(candidate) && candidate.is_file() {
        return true;
    }
    [".cmd", ".bat"]
        .into_iter()
        .any(|ext| append_os_suffix(candidate, ext).is_file())
}

fn append_os_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut raw = path.as_os_str().to_os_string();
    raw.push(suffix);
    PathBuf::from(raw)
}

fn validate_env_key(key: &OsStr, allow_leading_eq: bool) -> io::Result<Vec<u16>> {
    let units: Vec<u16> = key.encode_wide().collect();
    if units.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "environment variable name is empty",
        ));
    }
    for (idx, &unit) in units.iter().enumerate() {
        if unit == 0 || (unit == u16::from(b'=') && !(allow_leading_eq && idx == 0)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "environment variable name contains invalid character",
            ));
        }
    }
    Ok(units)
}

fn insert_env_entry(
    entries: &mut BTreeMap<WinEnvKey, (OsString, OsString)>,
    key: &OsStr,
    value: &OsStr,
    allow_leading_eq: bool,
) -> io::Result<()> {
    let key_units = validate_env_key(key, allow_leading_eq)?;
    let val_units: Vec<u16> = value.encode_wide().collect();
    if val_units.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "environment variable value contains embedded NUL",
        ));
    }
    entries.insert(
        WinEnvKey::from_wide(&key_units),
        (key.to_os_string(), value.to_os_string()),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_resolution_is_case_insensitive_and_respects_protected_removals() {
        let policy = EnvPolicy::clean()
            .set("Path", r"C:\old")
            .set("PATH", r"C:\new")
            .set("KeepMe", "yes")
            .set("DropMe", "no");
        let removals = BTreeSet::from(["keepme".to_owned(), "DROPME".to_owned()]);
        let resolved = resolve_env(&policy, Some(&removals), &["KEEPME"]).unwrap();
        assert_eq!(resolved.path, Some(OsString::from(r"C:\new")));
        let entries = resolved
            .entries
            .expect("clean policy builds an explicit map");
        let parsed: Vec<(String, String)> = entries
            .into_values()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.to_string_lossy().into_owned(),
                )
            })
            .collect();
        assert_eq!(
            parsed,
            vec![
                ("KeepMe".to_owned(), "yes".to_owned()),
                ("PATH".to_owned(), r"C:\new".to_owned()),
            ]
        );
    }

    #[test]
    fn batch_path_detection_handles_case_trailing_dots_spaces_and_ads() {
        assert!(is_batch_path(Path::new(r"C:\tools\shim.cmd")));
        assert!(is_batch_path(Path::new(r"C:\tools\SHIM.CMD")));
        assert!(is_batch_path(Path::new(r"C:\tools\shim.bat")));
        assert!(is_batch_path(Path::new(r"C:\tools\shim.BaT")));
        assert!(is_batch_path(Path::new(r"C:\tools\shim.cmd.")));
        assert!(is_batch_path(Path::new(r"C:\tools\shim.bat . ")));
        assert!(is_batch_path(Path::new(r"C:\tools\shim.cmd::$DATA")));
        assert!(!is_batch_path(Path::new(r"C:\tools\shim.cmd.exe")));
        assert!(!is_batch_path(Path::new(r"C:\Windows\System32\cmd.exe")));
        assert!(!is_batch_path(Path::new(r"C:\tools\tool")));
    }

    #[test]
    fn resolve_program_rejects_batch_targets_and_prefers_native_on_path() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let cmd_path = dir1.path().join("shim.cmd");
        let bat_path = dir1.path().join("other.BAT");
        let exe_path = dir2.path().join("shim.exe");
        std::fs::write(&cmd_path, "@echo off\r\n").unwrap();
        std::fs::write(&bat_path, "@echo off\r\n").unwrap();
        std::fs::write(&exe_path, b"not-executed").unwrap();

        // Explicit `.cmd` and `.bat` paths (including trailing dots) fail closed.
        for raw in [
            cmd_path.as_os_str().to_os_string(),
            bat_path.as_os_str().to_os_string(),
            OsString::from(format!("{}.", cmd_path.display())),
        ] {
            let err = resolve_program(&raw, None, None).expect_err("batch target must fail");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "for {raw:?}");
        }

        // Bare name on PATH resolving ONLY to `.cmd`/`.bat` fails with InvalidInput.
        let path_only_batch = std::env::join_paths([dir1.path()]).unwrap();
        let err = resolve_program(OsStr::new("shim"), None, Some(&path_only_batch))
            .expect_err("PATH-only .cmd must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let err = resolve_program(OsStr::new("other"), None, Some(&path_only_batch))
            .expect_err("PATH-only .bat must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let err = resolve_program(OsStr::new("shim.cmd"), None, Some(&path_only_batch))
            .expect_err("explicit bare .cmd must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        // When PATH has both dir1\shim.cmd and dir2\shim.exe, native .exe wins.
        let path_both = std::env::join_paths([dir1.path(), dir2.path()]).unwrap();
        let found = resolve_program(OsStr::new("shim"), None, Some(&path_both))
            .expect("native .exe on PATH should win over .cmd");
        assert_eq!(found, std::path::absolute(&exe_path).unwrap());
    }

    #[test]
    fn job_scope_hex_normalizes_verbatim_prefix_and_case() {
        let dir = tempfile::tempdir().unwrap();
        let lower = dir.path().join("children.json");
        let verbatim = Path::new(&format!(r"\\?\{}", lower.display())).to_path_buf();
        let upper = Path::new(&lower.to_string_lossy().to_ascii_uppercase()).to_path_buf();
        let a = job_scope_hex(&lower);
        let b = job_scope_hex(&verbatim);
        let c = job_scope_hex(&upper);
        assert_eq!(a.len(), 16);
        assert_eq!(a, b);
        assert_eq!(a, c);
    }

    #[test]
    fn duplicate_named_job_fails_closed() {
        let name = format!(
            r"Local\fleetd-job-test-dup-{}-{}",
            std::process::id(),
            crate::identity::process_start_time(std::process::id()).unwrap_or(0)
        );
        let first = JobHandle::create(Some(&name)).expect("create first named job");
        let err = JobHandle::create(Some(&name)).expect_err("duplicate name must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        drop(first);
    }
}
