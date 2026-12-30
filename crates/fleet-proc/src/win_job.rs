//! Windows child process supervision via Job Objects and suspended launch.
//!
//! Each supervised child is resolved to a native executable path (rejecting
//! `.cmd`/`.bat` batch scripts), spawned suspended via [`std::process::Command`]
//! with `CREATE_NO_WINDOW` and `CREATE_NEW_PROCESS_GROUP` (synchronizing handle
//! inheritance on Rust's standard process-creation lock), assigned to an
//! optional outer Job Object and an anonymous non-inheritable Job Object with
//! `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, and only then resumed. Any failure
//! before resume terminates the suspended process fail-closed.
//!
//! Exit notification uses `RegisterWaitForSingleObject` (`WT_EXECUTEONLYONCE`),
//! which reports exit without polling; unregistration uses non-blocking
//! `UnregisterWaitEx(h, ev)` with a lazy OS cleanup thread and bounded fallback.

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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};

use parking_lot::Mutex;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::Notify;
use windows_sys::Win32::Foundation::{FILETIME, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
    SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Threading::{
    CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, CREATE_SUSPENDED, GetExitCodeProcess,
    GetProcessIdOfThread, GetProcessTimes, INFINITE, OpenThread, RegisterWaitForSingleObject,
    ResumeThread, THREAD_QUERY_LIMITED_INFORMATION, THREAD_SUSPEND_RESUME, TerminateProcess,
    UnregisterWaitEx, WT_EXECUTEINWAITTHREAD, WT_EXECUTEONLYONCE,
};
use windows_sys::Win32::{
    Foundation as wf, Security as ws,
    Storage::FileSystem::SYNCHRONIZE,
    System::{Diagnostics::ToolHelp as wth, JobObjects as wj, Threading as wt},
};

use crate::gate::Gate;
use crate::holders as hl;
use crate::identity::StartTime;
use crate::reaper::{Leader, Spawned};
use crate::spec::{EnvBase, EnvOp, EnvPolicy, SpawnSpec, StdioMode};

const JOB_OBJECT_QUERY: u32 = 0x0004;
/// Owned handle to a Windows Job Object.
#[derive(Debug)]
pub(crate) struct JobHandle(OwnedHandle);

impl JobHandle {
    pub(crate) fn create() -> io::Result<Self> {
        // SAFETY: Null attributes/name create an anonymous, non-inheritable job.
        let raw = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `CreateJobObjectW` returned a fresh non-null owned job handle.
        Self::configure(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
    }

    pub(crate) fn create_agents_job() -> io::Result<Self> {
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for the current process.
        let cur = unsafe { BorrowedHandle::borrow_raw(wt::GetCurrentProcess().cast()) };
        let (p, s) = (std::process::id(), process_creation_time(cur)?);
        Self::create_named(&format!(r"Local\fleet-agents-v1-{p}-{s}"))
    }
    pub(crate) fn create_named(name: &str) -> io::Result<Self> {
        if name.is_empty() || name.contains('\0') {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "bad job name"));
        }
        let (_own, sid) = hl::user_sid()?;
        // SAFETY: `sid` is a valid Win32 SID owned by `own`; builds a protected owner-only ACL.
        let slen = usize::try_from(unsafe { ws::GetLengthSid(sid) }).unwrap_or(0);
        let bytes = size_of::<ws::ACL>() + size_of::<ws::ACCESS_ALLOWED_ACE>() - 4 + slen;
        let mut buf = vec![0u32; bytes.div_ceil(4)];
        let alen = u32::try_from(buf.len() * 4).unwrap_or(0);
        let mut sd = MaybeUninit::<ws::SECURITY_DESCRIPTOR>::zeroed();
        let (acl, sdp) = (buf.as_mut_ptr().cast(), sd.as_mut_ptr().cast());
        let p = ws::SE_DACL_PROTECTED;
        let w: Vec<u16> = OsStr::new(name).encode_wide().chain([0]).collect();
        // SAFETY: `acl`/`sdp`/`sid` are valid live pointers; `w` is NUL-terminated.
        let (job, err) = unsafe {
            if ws::InitializeAcl(acl, alen, 2) == 0
                || ws::AddAccessAllowedAce(acl, 2, JOB_OBJECT_QUERY, sid) == 0
                || ws::InitializeSecurityDescriptor(sdp, 1) == 0
                || ws::SetSecurityDescriptorDacl(sdp, 1, acl, 0) == 0
                || ws::SetSecurityDescriptorControl(sdp, p, p) == 0
            {
                return Err(io::Error::last_os_error());
            }
            let sa = ws::SECURITY_ATTRIBUTES {
                nLength: u32::try_from(size_of::<ws::SECURITY_ATTRIBUTES>()).unwrap_or(0),
                lpSecurityDescriptor: sdp,
                bInheritHandle: 0,
            };
            wf::SetLastError(0);
            let raw = CreateJobObjectW(&raw const sa, w.as_ptr());
            let err = wf::GetLastError();
            if raw.is_null() {
                return Err(io::Error::from_raw_os_error(err.cast_signed()));
            }
            (OwnedHandle::from_raw_handle(raw.cast()), err)
        };
        if err == wf::ERROR_ALREADY_EXISTS {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "job exists"));
        }
        Self::configure(job)
    }

    fn configure(handle: OwnedHandle) -> io::Result<Self> {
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

/// Outcome of checking whether a process belongs to any live daemon agents Job Object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentsJobCheck {
    InJob,
    Clear,
    Unclear {
        fleetd_pid: Option<u32>,
        reason: &'static str,
    },
}
fn open_agents_job(pid: u32, st: StartTime) -> Result<OwnedHandle, u32> {
    let s = format!("Local\\fleet-agents-v1-{pid}-{st}\0");
    let w: Vec<u16> = s.encode_utf16().collect();
    // SAFETY: `w` is NUL-terminated; non-null `OpenJobObjectW` result is a fresh owned handle.
    unsafe {
        wf::SetLastError(0);
        let raw = wj::OpenJobObjectW(JOB_OBJECT_QUERY, 0, w.as_ptr());
        (!raw.is_null())
            .then(|| OwnedHandle::from_raw_handle(raw.cast()))
            .ok_or_else(|| wf::GetLastError())
    }
}
/// Returns whether the named agents Job Object for `(pid, start_time)` exists for query.
#[must_use]
pub fn agents_job_exists(pid: u32, start_time: StartTime) -> bool {
    open_agents_job(pid, start_time).is_ok()
}
fn snap_ok(saw: bool, err: u32) -> Result<(), &'static str> {
    match (saw, err == wf::ERROR_NO_MORE_FILES) {
        (false, _) => Err("empty process snapshot"),
        (true, true) => Ok(()),
        (true, false) => Err("process snapshot failed"),
    }
}
fn missing_job(pid: u32, ok: bool, is_fd: bool, no_img: bool) -> Option<AgentsJobCheck> {
    let reason = if is_fd {
        "older or other-session fleetd"
    } else {
        "unreadable process image"
    };
    let fleetd_pid = Some(pid);
    (is_fd || (no_img && ok)).then_some(AgentsJobCheck::Unclear { fleetd_pid, reason })
}
/// Checks whether `target` (or current process) belongs to a live same-user daemon agents Job
/// Object. Pass only your own PID in `exclude_pid` (check your own job by handle).
#[must_use]
pub fn check_process_in_any_agents_job(
    target: Option<BorrowedHandle<'_>>,
    exclude_pid: Option<u32>,
) -> AgentsJobCheck {
    scan_agents_jobs(target, exclude_pid, false)
}
fn scan_agents_jobs(
    target: Option<BorrowedHandle<'_>>,
    exclude_pid: Option<u32>,
    no_tok: bool,
) -> AgentsJobCheck {
    let unc = |fleetd_pid, reason| AgentsJobCheck::Unclear { fleetd_pid, reason };
    let run = || -> Result<AgentsJobCheck, &'static str> {
        // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle.
        let cur = unsafe { wt::GetCurrentProcess() };
        let tgt = target.map_or(cur, |h| h.as_raw_handle().cast());
        let own = hl::user_sid().map_err(|_| "current token unavailable")?.0;
        let sz = u32::try_from(size_of::<wth::PROCESSENTRY32W>()).unwrap_or(0);
        // SAFETY: Snapshot returns a valid handle or invalid sentinel; `ent` is plain data.
        let (snap, mut ent, mut ok) = unsafe {
            let r = CreateToolhelp32Snapshot(wth::TH32CS_SNAPPROCESS, 0);
            if r.is_null() || r == INVALID_HANDLE_VALUE {
                return Err("process snapshot failed");
            }
            let s = OwnedHandle::from_raw_handle(r.cast());
            let mut ent: wth::PROCESSENTRY32W = MaybeUninit::zeroed().assume_init();
            ent.dwSize = sz;
            let ok = wth::Process32FirstW(s.as_raw_handle().cast(), &raw mut ent);
            (s, ent, ok)
        };
        let inspect = |pid: u32, fd: bool| -> Option<AgentsJobCheck> {
            let (mut sync, acc) = (true, wt::PROCESS_QUERY_LIMITED_INFORMATION);
            // SAFETY: `OpenProcess` returns null or an owned handle for `pid`.
            let proc_h = unsafe {
                let mut raw = wt::OpenProcess(acc | SYNCHRONIZE, 0, pid);
                if raw.is_null() && wf::GetLastError() == wf::ERROR_ACCESS_DENIED {
                    (sync, raw) = (false, wt::OpenProcess(acc, 0, pid));
                }
                if raw.is_null() {
                    let fail = fd && wf::GetLastError() != wf::ERROR_INVALID_PARAMETER;
                    return fail.then(|| unc(Some(pid), "unreadable fleetd"));
                }
                OwnedHandle::from_raw_handle(raw.cast())
            };
            let (bh, mut c) = (proc_h.as_handle(), 0u32);
            let h = bh.as_raw_handle().cast();
            // SAFETY: `bh` is a valid process handle (`SYNCHRONIZE` if `sync`, query always).
            let mut alive = || unsafe {
                if sync {
                    wt::WaitForSingleObject(h, 0) != wf::WAIT_OBJECT_0
                } else {
                    !(GetExitCodeProcess(h, &raw mut c) != 0 && c != 259)
                }
            };
            let same = (!no_tok).then(|| hl::same_sid(&own, bh)).flatten();
            if same == Some(false) {
                return None;
            }
            let Ok(st) = process_creation_time(bh) else {
                return alive().then(|| unc(Some(pid), "unreadable process start time"));
            };
            let mut job = open_agents_job(pid, st);
            if matches!(job, Err(wf::ERROR_FILE_NOT_FOUND)) {
                let p = hl::query_process_image_path(bh);
                let n = p.as_deref().and_then(Path::file_name);
                let is_fd = n.is_some_and(|x| x.eq_ignore_ascii_case("fleetd.exe"));
                if is_fd && alive() {
                    std::thread::sleep(std::time::Duration::from_millis(25));
                    job = open_agents_job(pid, st);
                }
                if matches!(job, Err(wf::ERROR_FILE_NOT_FOUND)) {
                    let ok = fd || same == Some(true);
                    return alive()
                        .then(|| missing_job(pid, ok, is_fd, p.is_none()))
                        .flatten();
                }
            }
            match job {
                Ok(jh) => {
                    let mut in_j = 0i32;
                    // SAFETY: `tgt` and `jh` are valid handles; `jh` drops right after query.
                    let q = unsafe {
                        wj::IsProcessInJob(tgt, jh.as_raw_handle().cast(), &raw mut in_j)
                    };
                    drop(jh);
                    match (q != 0, in_j != 0) {
                        (false, _) => Some(unc(Some(pid), "job query failed")),
                        (true, true) => Some(AgentsJobCheck::InJob),
                        (true, false) => None,
                    }
                }
                Err(_) => Some(unc(Some(pid), "unreadable fleetd job")),
            }
        };
        let (mut first, mut saw_any) = (None, false);
        let eq = |(&c, &b): (&u16, &u8)| u8::try_from(c).is_ok_and(|x| x.eq_ignore_ascii_case(&b));
        while ok != 0 {
            saw_any = true;
            let (pid, exe) = (ent.th32ProcessID, &ent.szExeFile);
            let fd = exe[10] == 0 && exe[..10].iter().zip(b"fleetd.exe").all(eq);
            if pid != 0 && Some(pid) != exclude_pid {
                match inspect(pid, fd) {
                    Some(AgentsJobCheck::InJob) => return Ok(AgentsJobCheck::InJob),
                    Some(u) => first = first.or(Some(u)),
                    None => {}
                }
            }
            ent.dwSize = sz;
            // SAFETY: `snap` and `ent` remain valid across iteration.
            ok = unsafe { wth::Process32NextW(snap.as_raw_handle().cast(), &raw mut ent) };
        }
        // SAFETY: Reads thread-local error set by `Process32FirstW`/`Process32NextW`.
        snap_ok(saw_any, unsafe { wf::GetLastError() })?;
        Ok(first.unwrap_or(AgentsJobCheck::Clear))
    };
    run().unwrap_or_else(|r| unc(None, r))
}

#[cfg(test)]
fn query_job_process_ids(job: HANDLE) -> Option<Vec<u32>> {
    use windows_sys::Win32::Foundation::{ERROR_MORE_DATA, GetLastError};
    use windows_sys::Win32::System::JobObjects::{
        JOBOBJECT_BASIC_PROCESS_ID_LIST, JobObjectBasicProcessIdList, QueryInformationJobObject,
    };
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

/// A started, suspended Windows child whose stdio pipes await Tokio wrapping
/// and wait thread-pool registration.
pub(crate) struct WindowsRawChild {
    pid: u32,
    suspended: SuspendedChild,
    job: Arc<JobHandle>,
    stdin: Option<std::process::ChildStdin>,
    stdout: Option<std::process::ChildStdout>,
    stderr: Option<std::process::ChildStderr>,
}

/// Spawns `spec` suspended via [`std::process::Command`] and assigns it to any
/// `outer_job` and an anonymous per-child Job Object.
///
/// The child remains suspended until [`register`] finishes pipe wrapping and
/// exit-wait registration. Using [`std::process::Command`] synchronizes child
/// stdio handle inheritance under Rust's standard `CREATE_PROCESS_LOCK` so
/// concurrent `std`/`tokio` process launches in the same process cannot inherit
/// this child's pipe ends.
///
/// Any failure before resume terminates the suspended process fail-closed.
pub(crate) fn start(
    spec: &SpawnSpec,
    removals: Option<&BTreeSet<String>>,
    protected_env: &[&str],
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

    if let Some(outer) = outer_job {
        assign_handle_to_job(outer, suspended.process_handle()?)?;
    }
    let job = Arc::new(JobHandle::create()?);
    job.assign_process(suspended.process_handle()?)?;

    Ok(WindowsRawChild {
        pid,
        suspended,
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
            let flags = THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION;
            // SAFETY: `OpenThread` returns null or owned handle; `GetProcessIdOfThread` queries it.
            let Some(thread) = (unsafe {
                let r = OpenThread(flags, 0, entry.th32ThreadID);
                (!r.is_null())
                    .then(|| OwnedHandle::from_raw_handle(r.cast()))
                    .filter(|t| GetProcessIdOfThread(t.as_raw_handle().cast()) == pid)
            }) else {
                entry.dwSize = struct_size;
                // SAFETY: `snap` and `entry` remain valid for the iteration.
                ok = unsafe { Thread32Next(snap.as_raw_handle().cast(), &raw mut entry) };
                continue;
            };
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

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RegisterFailStage {
    PipeWrap,
    LeaderNew,
    Resume,
}

#[cfg(test)]
thread_local! {
    static FAIL_REGISTER_STAGE: std::cell::Cell<Option<RegisterFailStage>> =
        const { std::cell::Cell::new(None) };
    static LAST_REGISTER_FAIL_PID: std::cell::Cell<Option<u32>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_register_fail_stage(stage: Option<RegisterFailStage>) {
    FAIL_REGISTER_STAGE.with(|cell| cell.set(stage));
    LAST_REGISTER_FAIL_PID.with(|cell| cell.set(None));
}

#[cfg(test)]
pub(crate) fn last_register_fail_pid() -> Option<u32> {
    LAST_REGISTER_FAIL_PID.with(std::cell::Cell::get)
}

#[cfg(test)]
fn take_register_fail_stage(expected: RegisterFailStage, pid: u32) -> io::Result<()> {
    let hit = FAIL_REGISTER_STAGE.with(|cell| {
        if cell.get() == Some(expected) {
            cell.set(None);
            true
        } else {
            false
        }
    });
    if hit {
        LAST_REGISTER_FAIL_PID.with(|cell| cell.set(Some(pid)));
        // Hold the registration failure point open so a prematurely resumed
        // child would have ample time to execute before termination.
        std::thread::sleep(std::time::Duration::from_millis(150));
        return Err(io::Error::other(format!(
            "injected Windows register error at {expected:?}"
        )));
    }
    Ok(())
}

/// Wraps a suspended Windows child's stdio pipes for Tokio, registers for exit
/// notification via `RegisterWaitForSingleObject`, and resumes its primary
/// thread last. Any failure before resume terminates the suspended child.
pub(crate) fn register(raw: WindowsRawChild) -> io::Result<Spawned> {
    let WindowsRawChild {
        pid,
        suspended,
        job,
        stdin,
        stdout,
        stderr,
    } = raw;

    let pipes =
        (|| -> io::Result<(Option<ChildStdin>, Option<ChildStdout>, Option<ChildStderr>)> {
            #[cfg(test)]
            take_register_fail_stage(RegisterFailStage::PipeWrap, pid)?;
            let stdin = stdin.map(ChildStdin::from_std).transpose()?;
            let stdout = stdout.map(ChildStdout::from_std).transpose()?;
            let stderr = stderr.map(ChildStderr::from_std).transpose()?;
            Ok((stdin, stdout, stderr))
        })();

    let (stdin, stdout, stderr) = match pipes {
        Ok(pipes) => pipes,
        Err(error) => {
            let _ = job.terminate(1);
            drop(suspended);
            return Err(error);
        }
    };

    let gate = Arc::new(Gate::with_job(pid, Arc::clone(&job)));
    let process = match suspended.disarm() {
        Ok(process) => process,
        Err(error) => {
            gate.sweep_and_close();
            return Err(error);
        }
    };
    let leader = {
        #[cfg(test)]
        let injected = take_register_fail_stage(RegisterFailStage::LeaderNew, pid);
        #[cfg(not(test))]
        let injected: io::Result<()> = Ok(());
        match injected.and_then(|()| WindowsLeader::new(process, Arc::clone(&gate))) {
            Ok(leader) => leader,
            Err(error) => {
                gate.sweep_and_close();
                return Err(error);
            }
        }
    };

    let resumed = {
        #[cfg(test)]
        let injected = take_register_fail_stage(RegisterFailStage::Resume, pid);
        #[cfg(not(test))]
        let injected: io::Result<()> = Ok(());
        injected.and_then(|()| resume_suspended_process(pid))
    };
    if let Err(error) = resumed {
        drop(leader);
        return Err(error);
    }

    Ok(Spawned {
        pid,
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
// across threads and exclusively owned by `ProcessWait`, which takes it once in
// `unregister_with` and moves pending state into `PendingWait` or `PARKED_WAITS`.
unsafe impl Send for WaitHandle {}
// SAFETY: `ProcessWait` never mutates or shares the wait handle concurrently.
unsafe impl Sync for WaitHandle {}

/// RAII registration for `RegisterWaitForSingleObject`.
///
/// `unregister` (explicit or in `Drop`) runs non-blocking `UnregisterWaitEx(h, ev)`;
/// `PendingWait` frees state only after `ev` is observed signaled and parks on drop.
struct ProcessWait {
    wait_handle: WaitHandle,
    signal: Arc<ExitSignal>,
    process: Arc<OwnedHandle>,
}

impl ProcessWait {
    fn register(process: Arc<OwnedHandle>, signal: Arc<ExitSignal>) -> io::Result<Self> {
        let mut wait_handle: HANDLE = ptr::null_mut();
        let context: *const ExitSignal = Arc::as_ptr(&signal);
        // SAFETY: `ProcessWait` owns `wait_handle`, `process`, and `signal`;
        // `PendingWait` frees `context` and `process` only after `ev` is observed
        // signaled in `free_after_signal`, and otherwise parks them in `PARKED_WAITS`.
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
            signal,
            process,
        })
    }
}

const MAX_ACTIVE_WAITS: usize = 63;
const MAX_PARKED_WAITS: usize = 64;
const FALLBACK_WAIT_MS: u32 = 5_000;
type ParkedWait = (Option<OwnedHandle>, Arc<ExitSignal>, Arc<OwnedHandle>);
// Retains unconfirmed wait state for the process lifetime (capped at
// `MAX_PARKED_WAITS`; excess is leaked via `mem::forget`) to prevent callback UAF.
static PARKED_WAITS: Mutex<Vec<ParkedWait>> = Mutex::new(Vec::new());
static LEAKED_WAITS: AtomicUsize = AtomicUsize::new(0);

fn park_wait_with<T>(st: &Mutex<Vec<T>>, lk: &AtomicUsize, v: T, n: usize, e: Option<&io::Error>) {
    let mut guard = st.lock();
    let leaked = if guard.len() >= n {
        std::mem::forget(v);
        lk.fetch_add(1, Ordering::Relaxed) + 1
    } else {
        guard.push(v);
        0
    };
    let parked = guard.len();
    drop(guard);
    if leaked > 0 {
        tracing::error!(error = ?e, parked, leaked, cap = n, "parked wait cap reached; leaking");
    } else {
        tracing::warn!(error = ?e, parked, cap = n, "parking wait state");
    }
}

fn park_global(item: ParkedWait, err: Option<&io::Error>) {
    park_wait_with(&PARKED_WAITS, &LEAKED_WAITS, item, MAX_PARKED_WAITS, err);
}

fn is_signaled(ev: HANDLE) -> bool {
    // SAFETY: `ev` is owned by `PendingWait`; 0 ms poll proves Windows signaled
    // completion before releasing event, signal, and process.
    unsafe { wt::WaitForSingleObject(ev, 0) == wf::WAIT_OBJECT_0 }
}

struct PendingWait(Option<(OwnedHandle, Arc<ExitSignal>, Arc<OwnedHandle>)>);

impl PendingWait {
    fn new(ev: OwnedHandle, sig: Arc<ExitSignal>, proc: Arc<OwnedHandle>) -> Self {
        Self(Some((ev, sig, proc)))
    }
    fn event(&self) -> HANDLE {
        self.0
            .as_ref()
            .map_or(ptr::null_mut(), |(e, _, _)| e.as_raw_handle().cast())
    }
    fn free_after_signal(mut self) {
        let Some((ev, sig, proc)) = self.0.take() else {
            return;
        };
        if !is_signaled(ev.as_raw_handle().cast()) {
            let e = io::Error::other("wait completion event not signaled");
            park_global((Some(ev), sig, proc), Some(&e));
        }
    }
}

impl Drop for PendingWait {
    fn drop(&mut self) {
        if let Some((ev, sig, proc)) = self.0.take() {
            park_global((Some(ev), sig, proc), None);
        }
    }
}

fn manual_event() -> io::Result<OwnedHandle> {
    // SAFETY: Creates a new manual-reset event; `OwnedHandle` owns it (no callback).
    unsafe {
        let raw = wt::CreateEventW(ptr::null(), 1, 0, ptr::null());
        (!raw.is_null())
            .then(|| OwnedHandle::from_raw_handle(raw.cast()))
            .ok_or_else(io::Error::last_os_error)
    }
}

fn finish_pending(mut p: PendingWait, done: Option<tokio::sync::oneshot::Sender<()>>) -> bool {
    if let Some(cur) = wait_cleanup_sender(None) {
        match send_with_respawn(&cur, WaitCleanupReq { wait: p, done }, wait_cleanup_sender) {
            Ok(wake) => {
                // SAFETY: `Arc<OwnedHandle>` owns `wake` across `SetEvent` (no wait callback).
                if unsafe { wt::SetEvent(wake.as_raw_handle().cast()) } != 0 {
                    return true;
                }
                let err = io::Error::last_os_error();
                tracing::warn!(error = %err, "cleanup wake failed");
                return false;
            }
            Err(w) => p = w,
        }
    }
    // SAFETY: `p` owns its event; bounded 5 s wait frees only on `WAIT_OBJECT_0`.
    if unsafe { wt::WaitForSingleObject(p.event(), FALLBACK_WAIT_MS) } == wf::WAIT_OBJECT_0 {
        p.free_after_signal();
    }
    false
}

impl ProcessWait {
    fn unregister_with(
        &mut self,
        mk_ev: impl FnOnce() -> io::Result<OwnedHandle>,
        unreg: impl FnOnce(HANDLE, HANDLE) -> io::Result<()>,
    ) -> Option<PendingWait> {
        let h = std::mem::replace(&mut self.wait_handle.0, ptr::null_mut());
        (!h.is_null()).then_some(())?;
        let (sig, proc) = (Arc::clone(&self.signal), Arc::clone(&self.process));
        let ev = match mk_ev() {
            Ok(ev) => ev,
            Err(e) => {
                park_global((None, sig, proc), Some(&e));
                return None;
            }
        };
        let p = PendingWait::new(ev, sig, proc);
        match unreg(h, p.event()) {
            Ok(()) if is_signaled(p.event()) => (p.free_after_signal(), None).1,
            Ok(()) => Some(p),
            Err(e) if e.raw_os_error() == Some(wf::ERROR_IO_PENDING.cast_signed()) => Some(p),
            Err(e) => {
                tracing::warn!(error = %e, "UnregisterWaitEx failed; parking wait");
                None
            }
        }
    }
    fn unregister(&mut self) -> Option<PendingWait> {
        self.unregister_with(manual_event, |h, ev| {
            // SAFETY: `ProcessWait` owns single-use `h`; `PendingWait` owns `ev` until signaled/parked.
            (unsafe { UnregisterWaitEx(h, ev) } != 0)
                .then_some(())
                .ok_or_else(io::Error::last_os_error)
        })
    }
}

impl Drop for ProcessWait {
    fn drop(&mut self) {
        if let Some(p) = self.unregister() {
            finish_pending(p, None);
        }
    }
}

struct WaitCleanupReq<W = PendingWait> {
    wait: W,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

type CleanupSender<W = PendingWait> = Arc<(mpsc::Sender<WaitCleanupReq<W>>, Arc<OwnedHandle>)>;

// Up to 63 active WaitForMultipleObjects events (64 minus wake); excess items
// finish if signaled (else park); items left on failure/unwind park on drop.
fn run_wait_cleanup<W>(
    rx: mpsc::Receiver<WaitCleanupReq<W>>,
    wake: HANDLE,
    ev_of: impl Fn(&W) -> HANDLE,
    finish: impl Fn(W),
) {
    let mut act = Vec::<WaitCleanupReq<W>>::new();
    let mut hs = Vec::with_capacity(MAX_ACTIVE_WAITS + 1);
    'outer: loop {
        for pass in 0..2 {
            loop {
                match rx.try_recv() {
                    Ok(r) if act.len() < MAX_ACTIVE_WAITS => act.push(r),
                    Ok(r) => finish(r.wait),
                    Err(_) => break,
                }
            }
            if pass == 0 {
                if act.is_empty() {
                    let Ok(r) = rx.recv() else { break 'outer };
                    act.push(r);
                }
                // SAFETY: Caller owns `wake` (`Arc<OwnedHandle>`) for loop (no callback); reset.
                if unsafe { wt::ResetEvent(wake) } == 0 {
                    let err = io::Error::last_os_error();
                    tracing::error!(error = %err, "cleanup reset failed");
                    break 'outer;
                }
            }
        }
        hs.clear();
        hs.push(wake);
        hs.extend(act.iter().map(|r| ev_of(&r.wait)));
        let n = u32::try_from(hs.len()).unwrap_or(u32::MAX);
        // SAFETY: Caller owns `wake`; `act` owns items until signaled (else parked on drop).
        let rc = unsafe { wt::WaitForMultipleObjects(n, hs.as_ptr(), 0, INFINITE) };
        let d = rc.wrapping_sub(wf::WAIT_OBJECT_0) as usize;
        if d == 0 {
            continue;
        }
        if (1..=act.len()).contains(&d) {
            let r = act.swap_remove(d - 1);
            finish(r.wait);
            let _ = r.done.map(|c| c.send(()));
        } else {
            let err = io::Error::last_os_error();
            tracing::error!(error = %err, rc, "cleanup wait failed");
            break 'outer;
        }
    }
    drop(rx);
}

/// Lazily spawned OS thread for `UnregisterWaitEx` completion events so
/// leader reaping never contends with Tokio's shared blocking pool (which
/// Windows `ChildStderr` reads also occupy).
///
/// The channel is unbounded because sending from [`WindowsLeader::wait`] or
/// `Drop` must never block a Tokio async worker thread, and queue depth is
/// naturally bounded 1:1 by the number of exited children whose wait
/// unregistration is in flight.
fn wait_cleanup_sender(dead: Option<&CleanupSender>) -> Option<CleanupSender> {
    static SENDER: Mutex<Option<CleanupSender>> = Mutex::new(None);
    let stale = |c: &CleanupSender| dead.is_some_and(|d| Arc::ptr_eq(c, d));
    get_or_spawn_cleanup(&SENDER, stale, || {
        let wake = Arc::new(manual_event()?);
        let wt_ev = Arc::clone(&wake);
        let (tx, rx) = mpsc::channel::<WaitCleanupReq>();
        std::thread::Builder::new()
            .name("fleet-proc-wait-cleanup".into())
            .spawn(move || {
                let w = wt_ev.as_raw_handle().cast();
                run_wait_cleanup(rx, w, PendingWait::event, PendingWait::free_after_signal);
            })
            .map(|_| Arc::new((tx, wake)))
    })
}

fn get_or_spawn_cleanup<T: Clone>(
    slot: &Mutex<Option<T>>,
    stale: impl FnOnce(&T) -> bool,
    spawn: impl FnOnce() -> io::Result<T>,
) -> Option<T> {
    let mut g = slot.lock();
    if g.as_ref().is_none_or(stale) {
        *g = spawn()
            .inspect_err(|e| tracing::warn!(error = %e, "cleanup thread failed"))
            .ok();
    }
    g.clone()
}

fn send_with_respawn<W>(
    cur: &CleanupSender<W>,
    req: WaitCleanupReq<W>,
    respawn: impl FnOnce(Option<&CleanupSender<W>>) -> Option<CleanupSender<W>>,
) -> Result<Arc<OwnedHandle>, W> {
    match cur.0.send(req) {
        Ok(()) => Ok(Arc::clone(&cur.1)),
        Err(mpsc::SendError(r)) => match respawn(Some(cur)) {
            Some(n) => n.0.send(r).map(|()| Arc::clone(&n.1)).map_err(|e| e.0.wait),
            None => Err(r.wait),
        },
    }
}

/// Win32 thread-pool wait callback for child process exit.
///
/// # Safety
///
/// `context` must point to a live [`ExitSignal`] kept alive by [`ProcessWait`],
/// [`PendingWait`], or `PARKED_WAITS` until the completion event is signaled.
unsafe extern "system" fn on_process_exit(context: *mut c_void, _timed_out: bool) {
    if context.is_null() {
        return;
    }
    // SAFETY: `ProcessWait`, `PendingWait`, or `PARKED_WAITS` (or `mem::forget`
    // at cap) keeps `signal` and `process` alive until the completion event is
    // observed signaled in `PendingWait::free_after_signal`.
    let signal = unsafe { &*context.cast::<ExitSignal>() };
    signal.done.store(true, Ordering::Release);
    signal.notify.notify_waiters();
}

/// Windows child leader waiter backed by `RegisterWaitForSingleObject` and a
/// per-child Job Object.
///
/// `ProcessWait`, `PendingWait`, and `PARKED_WAITS` hold their own `Arc` to the
/// process handle so `CloseHandle` never runs before the wait completion event fires.
pub(crate) struct WindowsLeader {
    wait: Option<ProcessWait>,
    process: Option<Arc<OwnedHandle>>,
    gate: Arc<Gate>,
    drain_job: Option<Arc<JobHandle>>,
    signal: Arc<ExitSignal>,
    status: Option<io::Result<ExitStatus>>,
    cleanup_rx: Option<(tokio::sync::oneshot::Receiver<()>, tokio::time::Instant)>,
}

impl WindowsLeader {
    pub(crate) fn new(process: OwnedHandle, gate: Arc<Gate>) -> io::Result<Self> {
        let process = Arc::new(process);
        let signal = Arc::new(ExitSignal::new());
        let wait = ProcessWait::register(Arc::clone(&process), Arc::clone(&signal))?;
        Ok(Self {
            wait: Some(wait),
            process: Some(process),
            gate,
            drain_job: None,
            signal,
            status: None,
            cleanup_rx: None,
        })
    }

    /// Releases the swept Job Object handle once post-exit stderr drain ends.
    pub(crate) fn release_drain_job(&mut self) {
        self.drain_job = None;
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
            self.drain_job = self.gate.sweep_and_close();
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
            // final OS process handle closes as soon as completion is observed
            // (inline or on the cleanup thread, unless parked on failure).
            drop(process);
            if let Some(mut wait) = self.wait.take()
                && let Some(p) = wait.unregister()
            {
                let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                if finish_pending(p, Some(done_tx)) {
                    let wait = std::time::Duration::from_millis(u64::from(FALLBACK_WAIT_MS));
                    self.cleanup_rx = Some((done_rx, tokio::time::Instant::now() + wait));
                }
            }
        }
        if let Some((rx, dl)) = self.cleanup_rx.as_mut() {
            if tokio::time::timeout_at(*dl, rx).await.is_err() {
                tracing::warn!(timeout_ms = FALLBACK_WAIT_MS, "wait cleanup timed out");
            }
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
            let _ = self.gate.sweep_and_close();
        }
        self.drain_job = None;
        // Drop our `Arc` clone; `ProcessWait` and `PendingWait` keep the handle
        // alive until the completion event is observed signaled (or parked).
        drop(process);
        drop(wait);
    }
}

const LOCALE_NAME_INVARIANT: [u16; 1] = [0];
const LCMAP_UPPERCASE: u32 = 0x0000_0200;
const CSTR_LESS_THAN: i32 = 1;
const CSTR_EQUAL: i32 = 2;
const CSTR_GREATER_THAN: i32 = 3;

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CompareStringOrdinal(
        lp_string1: *const u16,
        cch_count1: i32,
        lp_string2: *const u16,
        cch_count2: i32,
        b_ignore_case: i32,
    ) -> i32;

    fn LCMapStringEx(
        lp_locale_name: *const u16,
        dw_map_flags: u32,
        lp_src_str: *const u16,
        cch_src: i32,
        lp_dest_str: *mut u16,
        cch_dest: i32,
        lp_version_information: *const c_void,
        lp_reserved: *const c_void,
        sort_handle: isize,
    ) -> i32;
}

/// Folds one UTF-16 code unit using the Windows invariant uppercase table.
///
/// Matches Windows ordinal environment-key lookup (`CompareStringOrdinal` with
/// `bIgnoreCase = TRUE` and `GetEnvironmentVariableW`): ASCII letters fold to
/// uppercase, surrogates stay unchanged, and non-ASCII BMP code units use the
/// OS single-unit uppercase mapping.
fn fold_win_env_unit(unit: u16) -> u16 {
    if let Ok(byte) = u8::try_from(unit)
        && byte.is_ascii()
    {
        return u16::from(byte.to_ascii_uppercase());
    }
    if (0xD800..=0xDFFF).contains(&unit) {
        return unit;
    }
    let mut out = 0u16;
    // SAFETY: `LOCALE_NAME_INVARIANT` is NUL-terminated (`L""`), `&raw const unit`
    // and `&raw mut out` each point to one valid UTF-16 code unit, and the
    // optional version, reserved, and sort-handle parameters are null or zero.
    let written = unsafe {
        LCMapStringEx(
            LOCALE_NAME_INVARIANT.as_ptr(),
            LCMAP_UPPERCASE,
            &raw const unit,
            1,
            &raw mut out,
            1,
            ptr::null(),
            ptr::null(),
            0,
        )
    };
    if written == 1 { out } else { unit }
}

fn fold_win_env_wide(units: &[u16]) -> Vec<u16> {
    units.iter().copied().map(fold_win_env_unit).collect()
}

fn compare_win_env_wide(a: &[u16], b: &[u16]) -> std::cmp::Ordering {
    if let (Ok(len_a), Ok(len_b)) = (i32::try_from(a.len()), i32::try_from(b.len())) {
        let ptr_a = if a.is_empty() {
            LOCALE_NAME_INVARIANT.as_ptr()
        } else {
            a.as_ptr()
        };
        let ptr_b = if b.is_empty() {
            LOCALE_NAME_INVARIANT.as_ptr()
        } else {
            b.as_ptr()
        };
        // SAFETY: `ptr_a` and `ptr_b` point to at least `len_a` and `len_b`
        // readable UTF-16 code units respectively (using a valid static pointer
        // when a slice is empty).
        match unsafe { CompareStringOrdinal(ptr_a, len_a, ptr_b, len_b, 1) } {
            CSTR_LESS_THAN => return std::cmp::Ordering::Less,
            CSTR_EQUAL => return std::cmp::Ordering::Equal,
            CSTR_GREATER_THAN => return std::cmp::Ordering::Greater,
            _ => {}
        }
    }
    fold_win_env_wide(a).cmp(&fold_win_env_wide(b))
}

/// Compares two Windows environment variable names using ordinal
/// case-insensitive matching (`CompareStringOrdinal` with `bIgnoreCase = TRUE`).
#[must_use]
pub fn windows_env_key_cmp(a: &OsStr, b: &OsStr) -> std::cmp::Ordering {
    let a_units: Vec<u16> = a.encode_wide().collect();
    let b_units: Vec<u16> = b.encode_wide().collect();
    compare_win_env_wide(&a_units, &b_units)
}

/// Reports whether two Windows environment variable names are equal under
/// ordinal case-insensitive matching (`CompareStringOrdinal` with
/// `bIgnoreCase = TRUE`).
#[must_use]
pub fn windows_env_key_eq(a: &OsStr, b: &OsStr) -> bool {
    windows_env_key_cmp(a, b) == std::cmp::Ordering::Equal
}

/// Folds a Windows environment variable name into canonical UTF-16 code units
/// matching ordinal case-insensitive comparison.
#[must_use]
pub fn windows_env_key_fold(name: &OsStr) -> Vec<u16> {
    let units: Vec<u16> = name.encode_wide().collect();
    fold_win_env_wide(&units)
}

/// Case-insensitive Windows environment key shared across launch policy
/// canonicalization and process environment resolution.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WinEnvKey(Vec<u16>);

impl WinEnvKey {
    /// Builds a folded key from UTF-16 code units, retaining surrogates verbatim.
    #[must_use]
    pub fn from_wide(units: &[u16]) -> Self {
        Self(fold_win_env_wide(units))
    }

    /// Builds a folded key from an OS string.
    #[must_use]
    pub fn from_os(s: &OsStr) -> Self {
        Self(windows_env_key_fold(s))
    }

    /// Builds a folded key from a UTF-8 variable name.
    #[must_use]
    pub fn from_name(s: &str) -> Self {
        Self::from_os(OsStr::new(s))
    }

    /// Whether this folded key starts with `prefix`.
    #[must_use]
    pub fn starts_with(&self, prefix: &Self) -> bool {
        self.0.starts_with(&prefix.0)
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

/// Extracts `path`'s final filename as UTF-16 code units after stripping any
/// NTFS ADS suffix (`:...`) and trailing Windows dots or spaces.
fn normalized_file_name_units(path: &Path) -> Option<Vec<u16>> {
    let file_name = path.file_name()?;
    let units: Vec<u16> = file_name.encode_wide().collect();
    let base = match units.iter().position(|&u| u == u16::from(b':')) {
        Some(idx) => &units[..idx],
        None => &units[..],
    };
    let trimmed_end = base
        .iter()
        .rposition(|&u| u != u16::from(b'.') && u != u16::from(b' '))
        .map_or(0, |idx| idx + 1);
    Some(base[..trimmed_end].to_vec())
}

/// Returns `true` if `path`'s final filename resolves to a `.cmd` or `.bat`
/// script after accounting for Windows trailing dots/spaces and NTFS ADS
/// suffixes.
fn is_batch_path(path: &Path) -> bool {
    let Some(trimmed) = normalized_file_name_units(path) else {
        return false;
    };
    ends_with_ascii_ignore_case(&trimmed, b".cmd") || ends_with_ascii_ignore_case(&trimmed, b".bat")
}

/// Returns `true` if `path`'s final filename carries an explicit `.exe` or
/// `.com` extension after stripping NTFS ADS and trailing dots/spaces.
fn has_explicit_native_extension(path: &Path) -> bool {
    let Some(trimmed) = normalized_file_name_units(path) else {
        return false;
    };
    ends_with_ascii_ignore_case(&trimmed, b".exe") || ends_with_ascii_ignore_case(&trimmed, b".com")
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

fn reject_bad_windows_path(p: &Path, reject_vol: bool) -> io::Result<()> {
    let b = p.as_os_str().as_encoded_bytes();
    let sep = |c: u8| c == b'\\' || c == b'/';
    let has_share = |r: &[u8]| {
        let mut it = r.split(|&c| sep(c));
        it.next().is_some_and(|s| !s.is_empty()) && it.next().is_some_and(|s| !s.is_empty())
    };
    let tail = (b.len() >= 4
        && sep(b[0])
        && ((sep(b[1]) && matches!(b[2], b'?' | b'.')) || &b[1..3] == b"??")
        && sep(b[3]))
    .then(|| &b[4..]);
    let bad = if let Some(t) = tail {
        (reject_vol
            && t.get(..7)
                .is_some_and(|h| h.eq_ignore_ascii_case(b"volume{")))
            || (t.get(..3).is_some_and(|h| h.eq_ignore_ascii_case(b"unc"))
                && t.get(3).is_none_or(|&c| sep(c))
                && !has_share(t.get(4..).unwrap_or(b"")))
    } else {
        b.len() >= 2 && sep(b[0]) && sep(b[1]) && !has_share(&b[2..])
    };
    (!bad)
        .then_some(())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "unsupported Windows path"))
}

fn anchor_to_cwd(path: &Path, cwd: Option<&Path>) -> io::Result<PathBuf> {
    anchor_path(path, cwd, true)
}

fn anchor_path(path: &Path, cwd: Option<&Path>, reject_vol: bool) -> io::Result<PathBuf> {
    use std::path::{Component::Prefix, Prefix as P};
    reject_bad_windows_path(path, reject_vol)?;
    let Some(dir) = cwd else {
        return Ok(path.to_path_buf());
    };
    let inv = |m| io::Error::new(io::ErrorKind::InvalidInput, m);
    reject_bad_windows_path(dir, true)?;
    let mut wide = path.as_os_str().encode_wide();
    let sep = |u: u16| u == u16::from(b'\\') || u == u16::from(b'/');
    let [u0, u1, u2, u3] = [wide.next(), wide.next(), wide.next(), wide.next()];
    if u0.is_some_and(sep) && u1 == Some(u16::from(b'?')) && u2 == u1 && u3.is_some_and(sep) {
        return Ok(path.to_path_buf());
    }
    if u0.is_some_and(sep) && !u1.is_some_and(sep) {
        let root = std::path::absolute(dir).ok().and_then(|abs| {
            let Prefix(p) = abs.components().next()? else {
                return None;
            };
            match p.kind() {
                P::Disk(d) | P::VerbatimDisk(d) => {
                    Some(OsString::from(format!("{}:", char::from(d))))
                }
                P::UNC(s, sh) | P::VerbatimUNC(s, sh) if !s.is_empty() && !sh.is_empty() => {
                    let mut r = OsString::from(r"\\");
                    for x in [s, OsStr::new(r"\"), sh] {
                        r.push(x);
                    }
                    Some(r)
                }
                _ => None,
            }
        });
        return root.map_or_else(
            || Err(inv("working directory prefix is not supported")),
            |mut r| Ok((r.push(path.as_os_str()), PathBuf::from(r)).1),
        );
    }
    if path.is_relative() && !path.as_os_str().encode_wide().any(|u| u == u16::from(b':')) {
        Ok(dir.join(path))
    } else {
        Ok(path.to_path_buf())
    }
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

    if let Some(dir) = cwd {
        reject_bad_windows_path(dir, true)?;
    }

    let has_path_component = units
        .iter()
        .any(|&u| u == u16::from(b'\\') || u == u16::from(b'/') || u == u16::from(b':'));
    if has_path_component {
        let base = anchor_to_cwd(Path::new(program), cwd)?;
        if let Some(found) = find_native_executable_at(&base, true) {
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

    let Some(path_val) =
        child_path.filter(|p| std::env::split_paths(p).any(|d| !d.as_os_str().is_empty()))
    else {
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
        let base = match anchor_path(&dir, cwd, false) {
            Ok(base) => base,
            Err(error) => {
                tracing::debug!(entry = %dir.display(), %error, "skipping refused PATH entry");
                continue;
            }
        };
        let candidate = base.join(program);
        if let Some(found) = find_native_executable_at(&candidate, false) {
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

fn find_native_executable_at(candidate: &Path, allow_extensionless: bool) -> Option<PathBuf> {
    if has_explicit_native_extension(candidate) {
        return (!is_batch_path(candidate) && candidate.is_file()).then(|| candidate.to_path_buf());
    }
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
    (allow_extensionless && !is_batch_path(candidate) && candidate.is_file())
        .then(|| candidate.to_path_buf())
}

fn has_batch_executable_at(candidate: &Path) -> bool {
    if is_batch_path(candidate) && candidate.is_file() {
        return true;
    }
    if has_explicit_native_extension(candidate) {
        return false;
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
    fn env_resolution_keeps_sharp_s_and_ss_distinct_while_folding_ascii_and_bmp_case() {
        let policy = EnvPolicy::clean()
            .set("APP_SS", "session-ss")
            .set("APP_\u{00df}", "config-sharp-s")
            .set("app_key", "config-lower")
            .set("APP_KEY", "session-upper")
            .set("APP_\u{00e9}", "config-e")
            .set("app_\u{00c9}", "session-e");
        let resolved = resolve_env(&policy, None, &[]).unwrap();
        let entries = resolved.entries.expect("resolved entries");
        assert_eq!(
            entries
                .get(&WinEnvKey::from_name("APP_SS"))
                .map(|(_, v)| v.as_os_str()),
            Some(OsStr::new("session-ss"))
        );
        assert_eq!(
            entries
                .get(&WinEnvKey::from_name("APP_\u{00df}"))
                .map(|(_, v)| v.as_os_str()),
            Some(OsStr::new("config-sharp-s"))
        );
        assert_eq!(
            entries
                .get(&WinEnvKey::from_name("APP_KEY"))
                .map(|(_, v)| v.as_os_str()),
            Some(OsStr::new("session-upper"))
        );
        assert_eq!(
            entries
                .get(&WinEnvKey::from_name("APP_\u{00e9}"))
                .map(|(_, v)| v.as_os_str()),
            Some(OsStr::new("session-e"))
        );
        assert_ne!(
            WinEnvKey::from_name("OPENAI_KEY"),
            WinEnvKey::from_name("OPENAI_\u{212a}EY")
        );
        assert_ne!(
            WinEnvKey::from_name("SHELL"),
            WinEnvKey::from_name("\u{017f}hell")
        );
        assert_ne!(
            WinEnvKey::from_name("WINDIR"),
            WinEnvKey::from_name("W\u{0131}NDIR")
        );
        assert_eq!(
            WinEnvKey::from_name("APP_\u{1f80}"),
            WinEnvKey::from_name("APP_\u{1f88}")
        );
        assert_ne!(
            WinEnvKey::from_name("APP_\u{00b5}"),
            WinEnvKey::from_name("APP_\u{039c}")
        );
        assert_ne!(
            WinEnvKey::from_name("APP_\u{10428}"),
            WinEnvKey::from_name("APP_\u{10400}")
        );
    }

    #[test]
    fn windows_env_key_helpers_match_compare_string_ordinal_across_all_u16() {
        use std::os::windows::ffi::OsStringExt as _;

        // Independent Win32 CompareStringOrdinal oracle (explicit cchCount = 1,
        // never falling back to `fold_win_env_wide`).
        let oracle_cmp = |a: u16, b: u16| -> std::cmp::Ordering {
            // SAFETY: `&raw const a` and `&raw const b` each point to one
            // valid readable UTF-16 code unit for `cchCount = 1`.
            match unsafe { CompareStringOrdinal(&raw const a, 1, &raw const b, 1, 1) } {
                CSTR_LESS_THAN => std::cmp::Ordering::Less,
                CSTR_EQUAL => std::cmp::Ordering::Equal,
                CSTR_GREATER_THAN => std::cmp::Ordering::Greater,
                other => panic!(
                    "CompareStringOrdinal returned unexpected code {other} for {a:#06x} vs {b:#06x}"
                ),
            }
        };

        let mut units: Vec<u16> = (0u16..=u16::MAX).collect();
        units.sort_by(|&a, &b| oracle_cmp(a, b));

        for pair in units.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let expected = oracle_cmp(a, b);
            assert_ne!(
                expected,
                std::cmp::Ordering::Greater,
                "CompareStringOrdinal order not monotonic for {a:#06x} vs {b:#06x}"
            );
            let oa = OsString::from_wide(&[a]);
            let ob = OsString::from_wide(&[b]);
            let fa = windows_env_key_fold(&oa);
            let fb = windows_env_key_fold(&ob);
            assert_eq!(
                windows_env_key_eq(&oa, &ob),
                expected == std::cmp::Ordering::Equal,
                "eq mismatch for {a:#06x} vs {b:#06x}"
            );
            assert_eq!(
                windows_env_key_cmp(&oa, &ob),
                expected,
                "cmp mismatch for {a:#06x} vs {b:#06x}"
            );
            assert_eq!(
                fa.cmp(&fb),
                expected,
                "fold order mismatch for {a:#06x} ({fa:?}) vs {b:#06x} ({fb:?})"
            );
            assert_eq!(
                windows_env_key_fold(&OsString::from_wide(&fa)),
                fa,
                "fold not idempotent for {a:#06x} ({fa:?})"
            );
        }
        let last = OsString::from_wide(&[*units.last().unwrap()]);
        let last_folded = windows_env_key_fold(&last);
        assert_eq!(
            windows_env_key_fold(&OsString::from_wide(&last_folded)),
            last_folded
        );

        for (a, b, expected_eq) in [
            ("", "", true),
            ("", "a", false),
            ("a", "", false),
            ("Path", "PATH", true),
            ("APP_\u{1f80}", "APP_\u{1f88}", true),
            ("APP_\u{00e9}", "app_\u{00c9}", true),
            ("APP_\u{01c6}", "APP_\u{01c4}", true),
            ("APP_SS", "APP_\u{00df}", false),
            ("APP_\u{00b5}", "APP_\u{039c}", false),
            ("APP_\u{01c5}", "APP_\u{01c4}", false),
            ("OPENAI_KEY", "OPENAI_\u{212a}EY", false),
            ("SHELL", "\u{017f}hell", false),
            ("WINDIR", "W\u{0131}NDIR", false),
            ("APP_\u{10428}", "APP_\u{10400}", false),
        ] {
            let oa = OsStr::new(a);
            let ob = OsStr::new(b);
            let fa = windows_env_key_fold(oa);
            let fb = windows_env_key_fold(ob);
            assert_eq!(windows_env_key_eq(oa, ob), expected_eq, "{a:?} vs {b:?}");
            assert_eq!(fa == fb, expected_eq, "fold eq for {a:?} vs {b:?}");
            assert_eq!(
                windows_env_key_cmp(oa, ob),
                fa.cmp(&fb),
                "cmp vs fold order for {a:?} vs {b:?}"
            );
        }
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

        // Extensionless POSIX shim in dir1 must not shadow dir2\shim.exe or hide .cmd.
        std::fs::write(dir1.path().join("shim"), "#!/bin/sh\n").unwrap();
        let err = resolve_program(OsStr::new("shim"), None, Some(&path_only_batch)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let path_both = std::env::join_paths([dir1.path(), dir2.path()]).unwrap();
        let found = resolve_program(OsStr::new("shim"), None, Some(&path_both))
            .expect("native .exe on PATH should win over .cmd");
        assert_eq!(found, std::path::absolute(&exe_path).unwrap());

        // Relative PATH resolves against `spec.cwd`, not fleetd's CWD.
        let rel = dir2.path().join("rel_bin");
        std::fs::create_dir(&rel).unwrap();
        let rel_exe = rel.join("tool.exe");
        std::fs::write(&rel_exe, b"not-executed").unwrap();
        let (t, p) = (OsStr::new("tool"), Some(OsStr::new("rel_bin")));
        assert_eq!(
            resolve_program(t, Some(dir2.path()), p).unwrap(),
            std::path::absolute(&rel_exe).unwrap()
        );
        assert_eq!(
            resolve_program(t, Some(dir1.path()), p).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn wait_cleanup_nonblocking_bounded_and_recovers_sender() {
        use tokio::sync::oneshot::{channel as one, error::TryRecvError::Empty};
        type Slow = (
            OwnedHandle,
            mpsc::Sender<()>,
            mpsc::Receiver<()>,
            Arc<AtomicBool>,
        );
        fn req<W>(wait: W, done: Option<tokio::sync::oneshot::Sender<()>>) -> WaitCleanupReq<W> {
            WaitCleanupReq { wait, done }
        }
        struct TestWait(ProcessWait);
        impl Drop for TestWait {
            fn drop(&mut self) {
                self.0.wait_handle.0 = ptr::null_mut();
            }
        }
        let mk = || manual_event().unwrap();
        let set = |h: HANDLE| {
            // SAFETY: Test owns `h` via `OwnedHandle` across `SetEvent` (no callback).
            assert_ne!(unsafe { wt::SetEvent(h) }, 0);
        };
        let mk_pw = |sig: &Arc<ExitSignal>| {
            TestWait(ProcessWait {
                wait_handle: WaitHandle(ptr::dangling_mut()),
                signal: Arc::clone(sig),
                process: Arc::new(mk()),
            })
        };
        let ns = || Arc::new(ExitSignal::new());
        let mk_p = |e, s: &Arc<ExitSignal>| PendingWait::new(e, Arc::clone(s), Arc::new(mk()));
        let (sig, calls) = (Arc::new(ExitSignal::new()), std::cell::Cell::new(0usize));
        let mut pw = mk_pw(&sig);
        let io_p = wf::ERROR_IO_PENDING.cast_signed();
        let pend = pw.0.unregister_with(manual_event, |_, _| {
            calls.set(calls.get() + 1);
            Err(io::Error::from_raw_os_error(io_p))
        });
        assert!(pend.is_some() && pw.0.wait_handle.0.is_null());
        drop((pw, pend));
        assert!(calls.get() == 1 && Arc::strong_count(&sig) >= 2);
        let (s_un, s_ok) = (Arc::new(ExitSignal::new()), Arc::new(ExitSignal::new()));
        let (mut pw_un, mut pw_ok) = (mk_pw(&s_un), mk_pw(&s_ok));
        let me = manual_event;
        let p_un = pw_un.0.unregister_with(me, |_, _| Ok(()));
        assert!(p_un.is_some() && (drop((pw_un, p_un)), Arc::strong_count(&s_un) >= 2).1);
        let p_ok = pw_ok.0.unregister_with(me, |_, ev| (set(ev), Ok(())).1);
        assert!(p_ok.is_none() && (drop(pw_ok), Arc::strong_count(&s_ok) == 1).1);
        let (s_ev, s_er) = (ns(), ns());
        let (mut pw_ev, mut pw_er) = (mk_pw(&s_ev), mk_pw(&s_er));
        let (w1, w2) = (&mut pw_ev.0, &mut pw_er.0);
        let p_ev = w1.unregister_with(|| Err(io::Error::other("e")), |_, _| panic!());
        let p_er = w2.unregister_with(me, |_, _| Err(io::Error::other("e")));
        assert!(p_ev.is_none() && w1.wait_handle.0.is_null() && Arc::strong_count(&s_ev) >= 2);
        assert!(p_er.is_none() && w2.wait_handle.0.is_null() && Arc::strong_count(&s_er) >= 2);
        let s_ns = Arc::new(ExitSignal::new());
        mk_p(mk(), &s_ns).free_after_signal();
        assert!(Arc::strong_count(&s_ns) >= 2);
        let (store, leaks) = (Mutex::new(Vec::new()), AtomicUsize::new(0));
        let (err, s_pk) = (io::Error::other("e"), Arc::new(ExitSignal::new()));
        (0..4).for_each(|_| park_wait_with(&store, &leaks, Arc::clone(&s_pk), 2, Some(&err)));
        let got_pk = (
            store.lock().len(),
            leaks.load(Ordering::Relaxed),
            Arc::strong_count(&s_pk),
        );
        assert_eq!(got_pk, (2, 2, 5));
        let ((tx_d, rx_d), (d_tx, d_rx), s_dr) =
            (mpsc::channel(), one(), Arc::new(ExitSignal::new()));
        tx_d.send(req(mk_p(mk(), &s_dr), Some(d_tx))).unwrap();
        drop(rx_d);
        assert!(d_rx.blocking_recv().is_err() && Arc::strong_count(&s_dr) >= 2);
        let ((tx_f, rx_f), (f_tx, f_rx), s_fl) =
            (mpsc::channel(), one(), Arc::new(ExitSignal::new()));
        tx_f.send(req(mk_p(mk(), &s_fl), Some(f_tx))).unwrap();
        run_wait_cleanup(
            rx_f,
            ptr::null_mut(),
            PendingWait::event,
            PendingWait::free_after_signal,
        );
        assert!(f_rx.blocking_recv().is_err() && Arc::strong_count(&s_fl) >= 2);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let t5 = std::time::Duration::from_secs(5);
        let tm = |r| {
            rt.block_on(async { tokio::time::timeout(t5, r).await })
                .unwrap()
        };
        let (wake, (tx, rx)) = (Arc::new(mk()), mpsc::channel());
        let (w_raw, w_t) = (wake.as_raw_handle().cast(), Arc::clone(&wake));
        let h = std::thread::spawn(move || {
            let w = w_t.as_raw_handle().cast();
            run_wait_cleanup(rx, w, PendingWait::event, PendingWait::free_after_signal);
        });
        let (ea, eb) = (mk(), mk());
        let [ha, hb] = [&ea, &eb].map(|e| e.as_raw_handle().cast());
        let (sa, sb, (db_tx, db_rx)) = (
            Arc::new(ExitSignal::new()),
            Arc::new(ExitSignal::new()),
            one(),
        );
        tx.send(req(mk_p(ea, &sa), None)).unwrap();
        tx.send(req(mk_p(eb, &sb), Some(db_tx))).unwrap();
        set(w_raw);
        set(hb);
        let got = (
            tm(db_rx).is_ok(),
            Arc::strong_count(&sb),
            Arc::strong_count(&sa),
        );
        let mut live = Vec::new();
        for _ in 1..MAX_ACTIVE_WAITS {
            let e = mk();
            live.push(e.as_raw_handle().cast());
            tx.send(req(mk_p(e, &ns()), None)).unwrap();
        }
        let ((es, eu), (ss, su), (ds, du)) = ((mk(), mk()), (ns(), ns()), (one(), one()));
        set(es.as_raw_handle().cast());
        tx.send(req(mk_p(es, &ss), Some(ds.0))).unwrap();
        tx.send(req(mk_p(eu, &su), Some(du.0))).unwrap();
        set(w_raw);
        assert!(tm(ds.1).is_err() && tm(du.1).is_err());
        assert!(Arc::strong_count(&ss) == 1 && Arc::strong_count(&su) >= 2);
        live.into_iter().for_each(set);
        drop((set(ha), tx));
        h.join().unwrap();
        assert!(got == (true, 1, 2) && Arc::strong_count(&sa) == 1);
        let (ws, (tx_s, rx_s)) = (Arc::new(mk()), mpsc::channel());
        let (ws_raw, ws_t) = (ws.as_raw_handle().cast(), Arc::clone(&ws));
        let hs = std::thread::spawn(move || {
            let ev = |s: &Slow| s.0.as_raw_handle().cast();
            let fin = |s: Slow| (s.1.send(()), s.2.recv(), s.3.store(true, Ordering::Release)).2;
            run_wait_cleanup(rx_s, ws_t.as_raw_handle().cast(), ev, fin);
        });
        let (ec, (dc_tx, mut dc_rx)) = (mk(), one());
        let hc = ec.as_raw_handle().cast();
        let ((e_tx, e_rx), (r_tx, r_rx), dr) = (
            mpsc::channel(),
            mpsc::channel(),
            Arc::new(AtomicBool::new(false)),
        );
        tx_s.send(req((ec, e_tx, r_rx, Arc::clone(&dr)), Some(dc_tx)))
            .unwrap();
        set(ws_raw);
        set(hc);
        let _ = e_rx.recv_timeout(t5);
        let before = dc_rx.try_recv();
        let _ = r_tx.send(());
        let after = tm(dc_rx);
        drop(tx_s);
        hs.join().unwrap();
        assert!(before == Err(Empty) && after.is_ok() && dr.load(Ordering::Acquire));
        let (slot, n) = (Mutex::new(None), std::cell::Cell::new(0));
        let kept = std::cell::RefCell::new(None);
        let get = |d: Option<&CleanupSender<u32>>, live: Option<bool>| {
            let st = |c: &CleanupSender<u32>| d.is_some_and(|x| Arc::ptr_eq(c, x));
            get_or_spawn_cleanup(&slot, st, || {
                let (live, ch) = (live.ok_or_else(|| io::Error::other("x"))?, mpsc::channel());
                n.set(n.get() + 1);
                *kept.borrow_mut() = live.then_some(ch.1);
                Ok(Arc::new((ch.0, Arc::new(mk()))))
            })
        };
        assert!(get(None, None).is_none());
        let s1 = get(None, Some(false)).unwrap();
        let ok = send_with_respawn(&s1, req(7, None), |d| get(d, Some(true))).is_ok();
        let s2 = get(Some(&s1), None).unwrap();
        assert!(ok && !Arc::ptr_eq(&s1, &s2) && Arc::ptr_eq(&get(None, None).unwrap(), &s2));
        assert!(n.get() == 2 && kept.borrow_mut().take().unwrap().try_recv().unwrap().wait == 7);
        let fb = send_with_respawn(&s2, req(9, None), |d| get(d, Some(false)));
        assert!(fb.unwrap_err() == 9 && n.get() == 3);
        rt.block_on(async {
            tokio::time::pause();
            let ((_tx, rx), sig, t0) = (one(), ns(), tokio::time::Instant::now());
            sig.done.store(true, Ordering::Release);
            let lim = std::time::Duration::from_millis(FALLBACK_WAIT_MS.into());
            let mut l = WindowsLeader {
                wait: None,
                process: None,
                gate: Arc::new(Gate::with_job(0, Arc::new(JobHandle::create().unwrap()))),
                drain_job: None,
                signal: sig,
                status: Some(Ok(ExitStatus::from_raw(0))),
                cleanup_rx: Some((rx, t0 + lim)),
            };
            assert!(tokio::time::timeout(t5 / 50, l.wait()).await.is_err());
            assert!(l.wait().await.unwrap().code() == Some(0) && l.cleanup_rx.is_none());
            assert!(t0.elapsed() >= lim && t0.elapsed() < lim + t5 / 50);
        });
    }

    #[test]
    fn resolve_program_does_not_append_suffixes_to_explicit_native_extensions() {
        let dir = tempfile::tempdir().unwrap();
        let ri_exe = dir.path().join("ri.exe");
        let ri_com = dir.path().join("tool.COM");
        std::fs::write(dir.path().join("ri.exe.exe"), b"sibling-exe").unwrap();
        std::fs::write(dir.path().join("ri.exe.com"), b"sibling-com").unwrap();
        std::fs::write(dir.path().join("ri.exe.cmd"), b"@echo off\r\n").unwrap();
        std::fs::write(dir.path().join("tool.COM.exe"), b"sibling-com-exe").unwrap();
        std::fs::write(dir.path().join("tool.COM.bat"), b"@echo off\r\n").unwrap();

        for missing in [
            ri_exe.as_os_str().to_os_string(),
            OsString::from(format!("{}.", ri_exe.display())),
            OsString::from(format!("{} . ", ri_exe.display())),
            OsString::from(format!("{}:stream", ri_exe.display())),
            ri_com.as_os_str().to_os_string(),
            OsString::from(format!("{}.", ri_com.display())),
        ] {
            let err = resolve_program(&missing, None, None)
                .expect_err("explicit native path must not append suffixes");
            assert_eq!(err.kind(), io::ErrorKind::NotFound, "for {missing:?}");
        }

        // Version-dotted stems and extensionless paths still probe native suffixes.
        let versioned = dir.path().join("tool3.12");
        let versioned_exe = dir.path().join("tool3.12.exe");
        std::fs::write(&versioned_exe, b"versioned-exe").unwrap();
        assert_eq!(
            resolve_program(versioned.as_os_str(), None, None).unwrap(),
            std::path::absolute(&versioned_exe).unwrap()
        );
        let bare = dir.path().join("runner");
        let bare_exe = dir.path().join("runner.exe");
        std::fs::write(&bare_exe, b"bare-exe").unwrap();
        assert_eq!(
            resolve_program(bare.as_os_str(), None, None).unwrap(),
            std::path::absolute(&bare_exe).unwrap()
        );
    }

    #[test]
    fn resolve_program_anchors_drive_root_paths_to_cwd_prefix() {
        use std::path::{Component::Prefix, Prefix as P};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("app.exe");
        std::fs::write(&exe, b"x").unwrap();
        let ad = std::path::absolute(dir.path()).unwrap();
        let ae = std::path::absolute(&exe).unwrap();
        let (c, root) = (ad.components().next(), ad.ancestors().last().unwrap());
        let q = |p: P<'_>| matches!(p, P::Disk(b'Q') | P::VerbatimDisk(b'Q'));
        let alt = ['Q', 'R'][usize::from(matches!(c, Some(Prefix(p)) if q(p.kind())))];
        let other = PathBuf::from(format!("{alt}:\\work"));
        let [rd, re] = [&ad, &ae].map(|p| Path::new(r"\").join(p.strip_prefix(root).unwrap()));
        let (rd, re) = (rd.as_os_str(), re.as_os_str());
        let nf = |r: io::Result<PathBuf>| r.unwrap_err().kind() == io::ErrorKind::NotFound;
        assert_eq!(resolve_program(re, Some(&ad), None).unwrap(), ae);
        assert!(nf(resolve_program(re, Some(&other), None)));
        assert_eq!(
            resolve_program(OsStr::new("app"), Some(&ad), Some(rd)).unwrap(),
            ae
        );
        assert!(nf(resolve_program(
            OsStr::new("app"),
            Some(&other),
            Some(rd)
        )));
        for (p, c, want) in [
            (r"\t\a.exe", r"\\?\D:\w", r"D:\t\a.exe"),
            (r"\t", r"\\srv\sh\w", r"\\srv\sh\t"),
            (r"\\srv\sh\a.exe", r"Q:\w", r"\\srv\sh\a.exe"),
            ("//srv/sh/a.exe", r"Q:\w", "//srv/sh/a.exe"),
            (r"\\.\pipe\a", r"Q:\w", r"\\.\pipe\a"),
            (r"\\?\D:\a", r"Q:\w", r"\\?\D:\a"),
            (r"\??\D:\a.exe", r"Q:\w", r"\??\D:\a.exe"),
            (r"\??\D:\bin", r"Q:\w", r"\??\D:\bin"),
        ] {
            assert_eq!(
                anchor_to_cwd(Path::new(p), Some(Path::new(c))).unwrap(),
                PathBuf::from(want)
            );
        }
        for raw in [
            r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\w",
            r"\??\Volume{01234567-89ab-cdef-0123-456789abcdef}\w",
            r"/??/volume{01234567-89ab-cdef-0123-456789abcdef}/w",
            r"\\server",
            r"\\server\",
            r"\\?\UNC\server",
            r"\\?\UNC\server\",
            r"\\.\UNC\server",
        ] {
            let bc = Path::new(raw);
            for r in [
                resolve_program(re, Some(bc), None),
                resolve_program(OsStr::new("app"), Some(bc), None),
                anchor_to_cwd(bc, None),
            ] {
                assert_eq!(r.unwrap_err().kind(), io::ErrorKind::InvalidInput, "{raw}");
            }
        }
        let app = OsStr::new("app");
        for ep in [None, Some(OsStr::new("")), Some(OsStr::new(";;"))] {
            assert!(nf(resolve_program(app, Some(&ad), ep)));
        }
        let mixed = std::env::join_paths([Path::new(r"\\server\"), ad.as_path()]).unwrap();
        assert_eq!(resolve_program(app, Some(&ad), Some(&mixed)).unwrap(), ae);
        let bad_only = std::env::join_paths([r"\\server\", r"\\?\UNC\server"]).unwrap();
        assert!(nf(resolve_program(app, Some(&ad), Some(&bad_only))));
        let out = Command::new("mountvol")
            .args([root.as_os_str(), OsStr::new("/L")])
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            .unwrap();
        let vs = String::from_utf8(out.stdout).unwrap();
        assert!(out.status.success() && vs.trim().starts_with(r"\\?\Volume{"));
        let bd = tempfile::tempdir().unwrap();
        let vdir = Path::new(vs.trim()).join(ad.strip_prefix(root).unwrap());
        std::fs::write(bd.path().join("app.exe"), b"y").unwrap();
        let vp = std::env::join_paths([vdir.as_path(), bd.path()]).unwrap();
        assert_eq!(
            resolve_program(app, Some(&ad), Some(&vp)).unwrap(),
            vdir.join("app.exe")
        );
    }

    #[test]
    fn agents_job_scan_helper() {
        if std::env::var_os("FLEET_WIN_JOB_WAIT").is_some() {
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut Vec::new());
        }
    }
    fn spawn_scan_waiter(bin: &Path) -> std::process::Child {
        let mut c = Command::new(bin);
        c.args(["--exact", "win_job::tests::agents_job_scan_helper"]);
        c.env("FLEET_WIN_JOB_WAIT", "1");
        c.stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        c.creation_flags(CREATE_NO_WINDOW).spawn().unwrap()
    }

    #[test]
    fn agents_job_scan_checks_named_job_when_token_unreadable() {
        let mut ch = spawn_scan_waiter(&std::env::current_exe().unwrap());
        let (pid, st) = (ch.id(), process_creation_time(ch.as_handle()).unwrap());
        let job = JobHandle::create_named(&format!(r"Local\fleet-agents-v1-{pid}-{st}")).unwrap();
        job.assign_process(ch.as_handle()).unwrap();
        let got = scan_agents_jobs(Some(ch.as_handle()), None, true);
        let _ = (ch.kill(), ch.wait());
        drop(job);
        assert_eq!(got, AgentsJobCheck::InJob);
    }

    #[test]
    fn agents_job_scan_marks_fleetd_without_visible_job_unclear() {
        let dir = tempfile::tempdir().unwrap();
        let fake = dir.path().join("fleetd.exe");
        std::fs::copy(std::env::current_exe().unwrap(), &fake).unwrap();
        let mut ch = spawn_scan_waiter(&fake);
        let want = AgentsJobCheck::Unclear {
            fleetd_pid: Some(ch.id()),
            reason: "older or other-session fleetd",
        };
        let (g1, g2) = (
            scan_agents_jobs(None, None, false),
            scan_agents_jobs(None, None, true),
        );
        let _ = (ch.kill(), ch.wait());
        assert_eq!((g1, g2), (want, want));
    }

    #[test]
    fn agents_job_scan_treats_empty_snapshot_and_unreadable_image_as_unclear() {
        let e = wf::ERROR_NO_MORE_FILES;
        assert_eq!(snap_ok(false, e), Err("empty process snapshot"));
        assert_eq!(snap_ok(true, e), Ok(()));
        let u = |reason| {
            Some(AgentsJobCheck::Unclear {
                fleetd_pid: Some(7),
                reason,
            })
        };
        assert_eq!(
            missing_job(7, true, false, true),
            u("unreadable process image")
        );
        assert_eq!(missing_job(7, false, false, true), None);
        assert_eq!(
            missing_job(7, true, true, false),
            u("older or other-session fleetd")
        );
        assert_eq!(
            missing_job(7, false, true, false),
            u("older or other-session fleetd")
        );
    }
}
