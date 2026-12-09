//! Windows child process supervision via Job Objects and `CreateProcessW`.
//!
//! Each supervised child is spawned suspended with `CREATE_NO_WINDOW`,
//! `CREATE_NEW_PROCESS_GROUP`, and `EXTENDED_STARTUPINFO_PRESENT`
//! (`PROC_THREAD_ATTRIBUTE_HANDLE_LIST` limiting inherited handles strictly to
//! stdio, plus optional `PROC_THREAD_ATTRIBUTE_JOB_LIST` for an outer job).
//! Before `ResumeThread`, the supervisor captures `(pid, creation_time)`,
//! creates a per-child Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`,
//! and assigns the child to it. Any failure before resume terminates the
//! suspended process fail-closed.
//!
//! When an [`OrphanRegistry`](crate::OrphanRegistry) is configured, the Job
//! Object is named `Local\fleetd-job-<scope16>-<pid>-<start_time>` so a
//! restarted daemon can inspect surviving descendants via `OpenJobObjectW`
//! (`ERROR_FILE_NOT_FOUND` proves the job and all its members are gone).
//!
//! Exit notification uses `RegisterWaitForSingleObject` (`WT_EXECUTEONLYONCE`),
//! which reports exit without polling.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString, c_void};
use std::io;
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sha2::{Digest, Sha256};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::Notify;
use windows_sys::Win32::Foundation::{
    ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_INSUFFICIENT_BUFFER, ERROR_MORE_DATA,
    FILETIME, GetLastError, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE,
    SetHandleInformation,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_GENERIC_READ, FILE_GENERIC_WRITE, FILE_SHARE_READ,
    FILE_SHARE_WRITE, OPEN_EXISTING,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_BASIC_PROCESS_ID_LIST, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectBasicProcessIdList, JobObjectExtendedLimitInformation, OpenJobObjectW,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Pipes::CreatePipe;
use windows_sys::Win32::System::Threading::{
    CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT,
    CreateProcessW, DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT,
    GetExitCodeProcess, GetProcessTimes, INFINITE, InitializeProcThreadAttributeList,
    LPPROC_THREAD_ATTRIBUTE_LIST, PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
    PROC_THREAD_ATTRIBUTE_JOB_LIST, PROCESS_INFORMATION, RegisterWaitForSingleObject, ResumeThread,
    STARTF_USESTDHANDLES, STARTUPINFOEXW, STARTUPINFOW, TerminateProcess, UnregisterWaitEx,
    UpdateProcThreadAttribute, WT_EXECUTEINWAITTHREAD, WT_EXECUTEONLYONCE,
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
        // SAFETY: Both handles are valid kernel handles borrowed for the call.
        let ok = unsafe {
            AssignProcessToJobObject(
                self.0.as_raw_handle().cast(),
                process.as_raw_handle().cast(),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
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
    stdin: Option<OwnedHandle>,
    stdout: Option<OwnedHandle>,
    stderr: OwnedHandle,
}

/// Spawns `spec` suspended, assigns it to a per-child Job Object (and optional
/// `outer_job`), captures its creation time, and resumes its primary thread.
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
    let app_name = encode_wide_nul_os(resolved_program.as_os_str())?;
    let mut cmd_line = build_command_line(&spec.program, &spec.args)?;
    let cwd_wide = spec
        .cwd
        .as_deref()
        .map(|p| encode_wide_nul_os(p.as_os_str()))
        .transpose()?;
    let env_block = resolved_env.block;

    let (parent_stdin, child_stdin) = match spec.stdin {
        StdioMode::Piped => {
            let (parent, child) = create_pipe(true)?;
            (Some(parent), child)
        }
        StdioMode::Null => (None, open_nul(true)?),
    };
    let (parent_stdout, child_stdout) = match spec.stdout {
        StdioMode::Piped => {
            let (parent, child) = create_pipe(false)?;
            (Some(parent), child)
        }
        StdioMode::Null => (None, open_nul(false)?),
    };
    let (parent_stderr, child_stderr) = create_pipe(false)?;

    let mut inherit_handles: Vec<HANDLE> = Vec::with_capacity(3);
    for h in [
        child_stdin.as_raw_handle().cast::<c_void>(),
        child_stdout.as_raw_handle().cast::<c_void>(),
        child_stderr.as_raw_handle().cast::<c_void>(),
    ] {
        if !inherit_handles.contains(&h) {
            inherit_handles.push(h);
        }
    }
    let outer_jobs: [HANDLE; 1] = [outer_job.map_or(ptr::null_mut(), |h| h.as_raw_handle().cast())];
    let attr_count = if outer_job.is_some() { 2 } else { 1 };
    let mut attr_list = AttributeList::new(attr_count)?;
    // SAFETY: `inherit_handles` stays alive and unmodified until `attr_list` is
    // dropped after `CreateProcessW` returns.
    unsafe {
        attr_list.update(
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
            inherit_handles.as_ptr().cast(),
            size_of_val(inherit_handles.as_slice()),
        )?;
    }
    if outer_job.is_some() {
        // SAFETY: `outer_jobs` stays alive and unmodified until `attr_list` is
        // dropped after `CreateProcessW` returns.
        unsafe {
            attr_list.update(
                PROC_THREAD_ATTRIBUTE_JOB_LIST as usize,
                outer_jobs.as_ptr().cast(),
                size_of::<HANDLE>(),
            )?;
        }
    }

    let startup = STARTUPINFOEXW {
        StartupInfo: STARTUPINFOW {
            cb: u32::try_from(size_of::<STARTUPINFOEXW>())
                .map_err(|_| io::Error::other("STARTUPINFOEXW size overflow"))?,
            dwFlags: STARTF_USESTDHANDLES,
            hStdInput: child_stdin.as_raw_handle().cast(),
            hStdOutput: child_stdout.as_raw_handle().cast(),
            hStdError: child_stderr.as_raw_handle().cast(),
            ..Default::default()
        },
        lpAttributeList: attr_list.as_ptr(),
    };

    let mut flags = CREATE_SUSPENDED
        | EXTENDED_STARTUPINFO_PRESENT
        | CREATE_NO_WINDOW
        | CREATE_NEW_PROCESS_GROUP;
    let env_ptr = if let Some(block) = &env_block {
        flags |= CREATE_UNICODE_ENVIRONMENT;
        block.as_ptr().cast::<c_void>()
    } else {
        ptr::null()
    };
    let cwd_ptr = cwd_wide.as_ref().map_or(ptr::null(), Vec::as_ptr);

    let mut proc_info = PROCESS_INFORMATION::default();
    // SAFETY: All pointers (`app_name`, `cmd_line`, `env_ptr`, `cwd_ptr`,
    // `startup`, `proc_info`) and every buffer referenced by `attr_list`
    // (`inherit_handles`, `outer_jobs`) remain valid for the duration of
    // `CreateProcessW`.
    let created = unsafe {
        CreateProcessW(
            app_name.as_ptr(),
            cmd_line.as_mut_ptr(),
            ptr::null(),
            ptr::null(),
            1, // bInheritHandles: restricted strictly to PROC_THREAD_ATTRIBUTE_HANDLE_LIST
            flags,
            env_ptr,
            cwd_ptr,
            &raw const startup.StartupInfo,
            &raw mut proc_info,
        )
    };
    // Drop the attribute list and child stdio ends immediately so the parent
    // never keeps the child's pipe ends open.
    drop(attr_list);
    drop(child_stdin);
    drop(child_stdout);
    drop(child_stderr);

    if created == 0 {
        return Err(io::Error::last_os_error());
    }

    // Wrap both returned handles immediately in a pre-resume guard that
    // terminates the suspended process on any error path before `ResumeThread`.
    // SAFETY: `CreateProcessW` succeeded and returned fresh owned handles.
    let suspended = unsafe {
        SuspendedChild {
            process: Some(OwnedHandle::from_raw_handle(proc_info.hProcess.cast())),
            thread: Some(OwnedHandle::from_raw_handle(proc_info.hThread.cast())),
        }
    };
    let pid = proc_info.dwProcessId;
    let start_time = process_creation_time(suspended.process_handle()?)?;
    let job_name = job_scope.map(|scope| job_object_name(scope, pid, start_time));
    let job = Arc::new(JobHandle::create(job_name.as_deref())?);
    job.assign_process(suspended.process_handle()?)?;

    // SAFETY: `thread_handle` is the valid suspended primary thread from
    // `CreateProcessW`.
    let prev_suspend_count =
        unsafe { ResumeThread(suspended.thread_handle()?.as_raw_handle().cast()) };
    if prev_suspend_count == u32::MAX {
        return Err(io::Error::last_os_error());
    }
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
            let stdin = stdin
                .map(|h| ChildStdin::from_std(std::process::ChildStdin::from(h)))
                .transpose()?;
            let stdout = stdout
                .map(|h| ChildStdout::from_std(std::process::ChildStdout::from(h)))
                .transpose()?;
            let stderr = Some(ChildStderr::from_std(std::process::ChildStderr::from(
                stderr,
            ))?);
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
    thread: Option<OwnedHandle>,
}

impl SuspendedChild {
    fn process_handle(&self) -> io::Result<BorrowedHandle<'_>> {
        self.process
            .as_ref()
            .map(AsHandle::as_handle)
            .ok_or_else(|| io::Error::other("suspended process handle missing"))
    }

    fn thread_handle(&self) -> io::Result<BorrowedHandle<'_>> {
        self.thread
            .as_ref()
            .map(AsHandle::as_handle)
            .ok_or_else(|| io::Error::other("suspended thread handle missing"))
    }

    fn disarm(mut self) -> io::Result<OwnedHandle> {
        // Close the primary thread handle now; the process keeps running.
        self.thread = None;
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
/// completes even when `Drop` runs asynchronously on a blocking pool thread.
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
        })
    }

    /// Waits for the leader process to exit, sweeps its Job Object, closes its
    /// [`Gate`], and returns its Windows exit status. Cancel-safe.
    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.signal.wait().await;
        // Unregister the thread-pool wait off Tokio's async worker threads so
        // `UnregisterWaitEx(..., INVALID_HANDLE_VALUE)` never blocks the runtime.
        if let Some(wait) = self.wait.take() {
            let _ = tokio::task::spawn_blocking(move || drop(wait)).await;
        }
        // Sweep any surviving descendants in the Job Object and close the gate.
        self.gate.sweep_and_close();
        let Some(process) = self.process.take() else {
            return Err(io::Error::other("the leader was already reaped"));
        };
        let mut code: u32 = 0;
        // SAFETY: `process` is a valid owned handle to the exited child and
        // `code` is a valid stack local.
        let ok = unsafe { GetExitCodeProcess(process.as_raw_handle().cast(), &raw mut code) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(ExitStatus::from_raw(code))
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
        if let Some(wait) = wait {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || {
                    drop(wait);
                    drop(process);
                });
            } else {
                drop(wait);
                drop(process);
            }
        }
    }
}

/// RAII wrapper around a Win32 `PROC_THREAD_ATTRIBUTE_LIST`.
struct AttributeList {
    buf: Vec<usize>,
}

impl AttributeList {
    fn new(attribute_count: u32) -> io::Result<Self> {
        let mut size: usize = 0;
        // SAFETY: Querying the required byte count with a null buffer.
        let ok = unsafe {
            InitializeProcThreadAttributeList(ptr::null_mut(), attribute_count, 0, &raw mut size)
        };
        if ok == 0 {
            // SAFETY: Reads thread-local Win32 error set by the query call.
            let err = unsafe { GetLastError() };
            if err != ERROR_INSUFFICIENT_BUFFER {
                return Err(io::Error::from_raw_os_error(
                    i32::try_from(err).unwrap_or(0),
                ));
            }
        }
        if size == 0 {
            return Err(io::Error::other(
                "InitializeProcThreadAttributeList returned zero size",
            ));
        }
        let words = size.div_ceil(size_of::<usize>());
        let mut buf = vec![0usize; words];
        let mut actual_size = words * size_of::<usize>();
        // SAFETY: `buf` is properly aligned and at least `size` bytes long.
        let ok = unsafe {
            InitializeProcThreadAttributeList(
                buf.as_mut_ptr().cast(),
                attribute_count,
                0,
                &raw mut actual_size,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { buf })
    }

    /// Adds one attribute to the list.
    ///
    /// # Safety
    ///
    /// `value` must point to `size` bytes that remain valid and immovable until
    /// this `AttributeList` is dropped.
    unsafe fn update(
        &mut self,
        attribute: usize,
        value: *const c_void,
        size: usize,
    ) -> io::Result<()> {
        // SAFETY: `self.buf` holds an initialized `PROC_THREAD_ATTRIBUTE_LIST`;
        // the caller guarantees `value` stays valid until `Drop`.
        let ok = unsafe {
            UpdateProcThreadAttribute(
                self.as_ptr(),
                0,
                attribute,
                value,
                size,
                ptr::null_mut(),
                ptr::null(),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn as_ptr(&self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.buf.as_ptr().cast_mut().cast()
    }
}

impl Drop for AttributeList {
    fn drop(&mut self) {
        // SAFETY: `self.buf` was initialized by `InitializeProcThreadAttributeList`.
        unsafe { DeleteProcThreadAttributeList(self.as_ptr()) };
    }
}

/// Creates a unidirectional anonymous pipe with neither end initially
/// inheritable, then marks only the child end inheritable.
fn create_pipe(child_is_read: bool) -> io::Result<(OwnedHandle, OwnedHandle)> {
    let mut read_raw: HANDLE = ptr::null_mut();
    let mut write_raw: HANDLE = ptr::null_mut();
    // SAFETY: Null security attributes create non-inheritable handles; both
    // output pointers refer to stack locals.
    let ok = unsafe { CreatePipe(&raw mut read_raw, &raw mut write_raw, ptr::null(), 0) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreatePipe` succeeded and returned two fresh owned handles.
    let read_h = unsafe { OwnedHandle::from_raw_handle(read_raw.cast()) };
    // SAFETY: `CreatePipe` succeeded and returned two fresh owned handles.
    let write_h = unsafe { OwnedHandle::from_raw_handle(write_raw.cast()) };

    let (parent, child) = if child_is_read {
        (write_h, read_h)
    } else {
        (read_h, write_h)
    };
    set_inheritable(child.as_handle())?;
    Ok((parent, child))
}

/// Opens `\\.\NUL` and marks the handle inheritable for the child's stdio.
fn open_nul(for_read: bool) -> io::Result<OwnedHandle> {
    let path = encode_wide_nul_str(r"\\.\NUL")?;
    let access = if for_read {
        FILE_GENERIC_READ
    } else {
        FILE_GENERIC_WRITE
    };
    // SAFETY: `path` is a NUL-terminated UTF-16 device path; null security
    // attributes open a non-inheritable handle which we promote below.
    let raw = unsafe {
        CreateFileW(
            path.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            ptr::null(),
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned a valid owned handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    set_inheritable(handle.as_handle())?;
    Ok(handle)
}

fn set_inheritable(handle: BorrowedHandle<'_>) -> io::Result<()> {
    // SAFETY: `handle` is a valid kernel handle borrowed for the call.
    let ok = unsafe {
        SetHandleInformation(
            handle.as_raw_handle().cast(),
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAG_INHERIT,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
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

/// Formats a Windows `CreateProcessW` command line following MSDN
/// `CommandLineToArgvW` quoting rules.
pub(crate) fn build_command_line(program: &OsStr, args: &[OsString]) -> io::Result<Vec<u16>> {
    let prog_units: Vec<u16> = program.encode_wide().collect();
    if prog_units.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "program path is empty",
        ));
    }
    if prog_units.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "program path contains embedded NUL",
        ));
    }
    if prog_units.contains(&(u16::from(b'"'))) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "program path contains quote character",
        ));
    }

    let mut cmd = Vec::with_capacity(prog_units.len() + 16);
    // Quote argv[0] unconditionally (matching Rust std): CreateProcessW scans
    // for the closing quote without treating backslashes as escapes.
    cmd.push(u16::from(b'"'));
    cmd.extend_from_slice(&prog_units);
    cmd.push(u16::from(b'"'));

    for arg in args {
        cmd.push(u16::from(b' '));
        append_quoted_arg(&mut cmd, arg)?;
    }
    cmd.push(0);
    Ok(cmd)
}

fn append_quoted_arg(cmd: &mut Vec<u16>, arg: &OsStr) -> io::Result<()> {
    let units: Vec<u16> = arg.encode_wide().collect();
    if units.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "argument contains embedded NUL",
        ));
    }
    let needs_quotes = units.is_empty()
        || units
            .iter()
            .any(|&u| u == u16::from(b' ') || u == u16::from(b'\t') || u == u16::from(b'"'));
    if !needs_quotes {
        cmd.extend_from_slice(&units);
        return Ok(());
    }

    cmd.push(u16::from(b'"'));
    let mut backslashes = 0usize;
    for unit in units {
        if unit == u16::from(b'\\') {
            backslashes += 1;
        } else if unit == u16::from(b'"') {
            for _ in 0..=backslashes * 2 {
                cmd.push(u16::from(b'\\'));
            }
            cmd.push(u16::from(b'"'));
            backslashes = 0;
        } else {
            for _ in 0..backslashes {
                cmd.push(u16::from(b'\\'));
            }
            backslashes = 0;
            cmd.push(unit);
        }
    }
    for _ in 0..backslashes * 2 {
        cmd.push(u16::from(b'\\'));
    }
    cmd.push(u16::from(b'"'));
    Ok(())
}

/// Case-insensitive Windows environment key for deduplication and sorted
/// `CREATE_UNICODE_ENVIRONMENT` block output.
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

/// Effective Windows environment block plus the child's resolved `PATH` value.
struct ResolvedEnv {
    block: Option<Vec<u16>>,
    path: Option<OsString>,
}

/// Builds a sorted UTF-16 `CREATE_UNICODE_ENVIRONMENT` block and extracts the
/// effective child `PATH` for explicit `lpApplicationName` resolution.
fn resolve_env(
    policy: &EnvPolicy,
    removals: Option<&BTreeSet<String>>,
    protected_env: &[&str],
) -> io::Result<ResolvedEnv> {
    let has_removals = removals.is_some_and(|r| !r.is_empty());
    if matches!(policy.base(), EnvBase::Inherit) && policy.ops().is_empty() && !has_removals {
        return Ok(ResolvedEnv {
            block: None,
            path: std::env::var_os("PATH"),
        });
    }

    let mut entries: BTreeMap<WinEnvKey, (Vec<u16>, Vec<u16>)> = BTreeMap::new();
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
        .map(|(_, val)| OsString::from_wide(val));

    let mut block = Vec::new();
    for (k, v) in entries.into_values() {
        block.extend_from_slice(&k);
        block.push(u16::from(b'='));
        block.extend_from_slice(&v);
        block.push(0);
    }
    if block.is_empty() {
        block.push(0);
    }
    block.push(0);
    Ok(ResolvedEnv {
        block: Some(block),
        path,
    })
}

/// Resolves `program` to a concrete executable path to pass as
/// `lpApplicationName` to `CreateProcessW`.
///
/// Bare names (no path separators or drive prefix) search strictly the
/// effective child `PATH` — never the parent's current working directory,
/// `spec.cwd`, or the calling executable's directory.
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
        return find_executable_at(&base).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "program executable not found")
        });
    }

    let Some(path_val) = child_path else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "bare program cannot be resolved without PATH",
        ));
    };
    for dir in std::env::split_paths(path_val) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        if let Some(found) = find_executable_at(&dir.join(program)) {
            return Ok(found);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "program executable not found on PATH",
    ))
}

fn find_executable_at(candidate: &Path) -> Option<PathBuf> {
    if candidate.extension().is_some() {
        if candidate.is_file() {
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
    candidate.is_file().then(|| candidate.to_path_buf())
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
    entries: &mut BTreeMap<WinEnvKey, (Vec<u16>, Vec<u16>)>,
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
    entries.insert(WinEnvKey::from_wide(&key_units), (key_units, val_units));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_wide_nul(units: &[u16]) -> String {
        let end = units.iter().position(|&u| u == 0).unwrap_or(units.len());
        String::from_utf16_lossy(&units[..end])
    }

    fn decode_env_block(units: &[u16]) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut start = 0;
        while start < units.len() && units[start] != 0 {
            let rel_end = units[start..]
                .iter()
                .position(|&u| u == 0)
                .unwrap_or(units.len() - start);
            let entry = String::from_utf16_lossy(&units[start..start + rel_end]);
            let split = entry.find('=').unwrap_or(entry.len());
            out.push((entry[..split].to_owned(), entry[split + 1..].to_owned()));
            start += rel_end + 1;
        }
        out
    }

    #[test]
    fn command_line_quotes_spaces_empty_quotes_and_backslashes() {
        let raw = build_command_line(
            OsStr::new(r"C:\Program Files\App\tool.exe"),
            &[
                OsString::from("plain"),
                OsString::from(""),
                OsString::from("two words"),
                OsString::from(r#"say "hi""#),
                OsString::from(r"trailing\"),
                OsString::from(r#"esc\"quote"#),
            ],
        )
        .unwrap();
        let got = decode_wide_nul(&raw);
        assert_eq!(
            got,
            r#""C:\Program Files\App\tool.exe" plain "" "two words" "say \"hi\"" trailing\ "esc\\\"quote""#
        );
    }

    #[test]
    fn command_line_rejects_empty_program_quotes_and_nuls() {
        assert!(build_command_line(OsStr::new(""), &[]).is_err());
        assert!(build_command_line(OsStr::new(r#"bad"prog"#), &[]).is_err());
        assert!(build_command_line(OsStr::new("bad\0prog"), &[]).is_err());
        assert!(build_command_line(OsStr::new("ok"), &[OsString::from("a\0b")]).is_err());
    }

    #[test]
    fn env_block_is_case_insensitive_and_respects_protected_removals() {
        let policy = EnvPolicy::clean()
            .set("Path", r"C:\old")
            .set("PATH", r"C:\new")
            .set("KeepMe", "yes")
            .set("DropMe", "no");
        let removals = BTreeSet::from(["keepme".to_owned(), "DROPME".to_owned()]);
        let resolved = resolve_env(&policy, Some(&removals), &["KEEPME"]).unwrap();
        assert_eq!(resolved.path, Some(OsString::from(r"C:\new")));
        let block = resolved
            .block
            .expect("clean policy builds an explicit block");
        let parsed = decode_env_block(&block);
        assert_eq!(
            parsed,
            vec![
                ("KeepMe".to_owned(), "yes".to_owned()),
                ("PATH".to_owned(), r"C:\new".to_owned()),
            ]
        );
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
