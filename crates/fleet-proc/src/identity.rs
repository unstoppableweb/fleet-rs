//! Process identity: `(pid, start time)` so a recycled pid is never mistaken
//! for the process we recorded.
//!
//! Start time is an opaque `u64` that is only comparable on the same host and
//! boot:
//!
//! - Linux: field 22 of `/proc/<pid>/stat` (`starttime`, clock ticks since
//!   boot). Pure safe code; `rustix` has no API for it.
//! - macOS: `proc_pidinfo(PROC_PIDTBSDINFO)` → `pbi_start_tvsec/tvusec`,
//!   encoded as microseconds since the epoch. If that is refused,
//!   `KERN_PROC_PID` supplies `kp_proc.p_starttime` in the same encoding.
//!   Parent pids come from `KERN_PROC_PID`, which is readable across users.
//! - Linux parent pids come from field 4 of `/proc/<pid>/stat`.
//! - Windows: `GetProcessTimes` creation time (`FILETIME` 100-ns ticks since
//!   1601-01-01 UTC). Parent pids come from handle-pinned `NtQueryInformationProcess(ProcessBasicInformation)` with a
//!   `creation_time(parent) <= creation_time(child)` check to reject recycled
//!   parent pids.
//! - Other targets: `None` (the orphan sweep then refuses to kill, which is
//!   the safe failure mode).
//!
//! The same module enumerates the members of a process group
//! (`group_members`, crate-internal): Linux scans `/proc/*/stat`, macOS
//! calls `proc_listpids(PROC_PGRP_ONLY, ..)`. The orphan sweep uses it to find
//! grandchildren whose group leader has already exited.

/// Opaque process start time. See the module docs for the per-OS encoding.
pub type StartTime = u64;

/// Start time of `pid`, or `None` if the process does not exist or the
/// platform cannot report it.
#[must_use]
pub fn process_start_time(pid: u32) -> Option<StartTime> {
    imp::start_time(pid)
}

/// Start time and exit state from the same process observation.
/// The boolean is true if the process exited.
#[cfg(any(target_os = "macos", windows))]
#[must_use]
pub fn process_start_time_and_exit(pid: u32) -> Option<(StartTime, bool)> {
    imp::start_time_and_exit(pid)
}

/// The wall-clock second that `start` names, in seconds since the Unix
/// epoch and cut to the whole second, as `ps -o lstart=` shows it. `None`
/// when it cannot be worked out. Reads only.
#[must_use]
pub fn start_time_unix_secs(start: StartTime) -> Option<i64> {
    imp::start_unix_secs(start)
}

/// Whether a process with `pid` exists: `Some(false)` only when the system
/// says there is none, `None` when it cannot tell. Unlike
/// [`process_start_time`], a failed read is never taken for an absent
/// process. Reads only; sends no signal.
#[must_use]
pub fn process_exists(pid: u32) -> Option<bool> {
    imp::exists(pid)
}

/// Parent process id of `pid`, or `None` if it cannot be read.
///
/// On Windows this walks a pinned handle via `NtQueryInformationProcess(ProcessBasicInformation)` and enforces
/// `creation_time(parent) <= creation_time(child)` to prevent PID-reuse
/// misattribution. Prefer [`parent_pid_async`] inside async Tokio tasks.
#[must_use]
pub fn parent_pid(pid: u32) -> Option<u32> {
    imp::parent_pid(pid)
}

/// Async version of [`parent_pid`] that offloads blocking OS queries (such as
/// Windows `NtQueryInformationProcess(ProcessBasicInformation)`) onto Tokio's blocking pool.
pub async fn parent_pid_async(pid: u32) -> Option<u32> {
    tokio::task::spawn_blocking(move || parent_pid(pid))
        .await
        .ok()
        .flatten()
}

/// Unix session id of `pid`, or `None` if it cannot be read.
#[must_use]
#[cfg(target_os = "linux")]
pub fn session_id(pid: u32) -> Option<u32> {
    let pid = i32::try_from(pid).ok()?;
    if pid == 0 {
        return None;
    }
    // SAFETY: getsid takes an integer process ID and does not take pointers.
    #[expect(unsafe_code, reason = "Read the raw session ID")]
    let raw = unsafe { libc::getsid(pid) };
    session_id_from_raw(raw)
}

#[cfg(any(target_os = "linux", test))]
fn session_id_from_raw(raw: i32) -> Option<u32> {
    u32::try_from(raw).ok().filter(|sid| *sid > 0)
}

/// Unix session id of `pid`, or `None` if it cannot be read.
#[must_use]
#[cfg(all(unix, not(target_os = "linux")))]
pub fn session_id(pid: u32) -> Option<u32> {
    let pid = rustix::process::Pid::from_raw(i32::try_from(pid).ok()?)?;
    let sid = rustix::process::getsid(Some(pid)).ok()?;
    u32::try_from(sid.as_raw_nonzero().get()).ok()
}

/// Session ids are unavailable on non-Unix targets.
#[must_use]
#[cfg(not(unix))]
pub fn session_id(_pid: u32) -> Option<u32> {
    None
}

/// Parse `starttime` (field 22) out of the contents of `/proc/<pid>/stat`.
///
/// The second field (`comm`) is parenthesised and may itself contain spaces
/// and parentheses, so fields are counted from after the *last* `)`.
#[must_use]
pub fn parse_proc_stat_starttime(stat: &str) -> Option<u64> {
    let rest = &stat[stat.rfind(')')? + 1..];
    // `rest` begins at field 3 (state); starttime is field 22 => index 19.
    rest.split_ascii_whitespace().nth(19)?.parse().ok()
}

/// Parse the boot time (`btime`, seconds since the Unix epoch) out of the
/// contents of `/proc/stat`.
#[cfg(any(target_os = "linux", test))]
fn parse_proc_stat_btime(stat: &str) -> Option<i64> {
    stat.lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .trim()
        .parse()
        .ok()
}

/// Parse `ppid` (field 4) out of `/proc/<pid>/stat` after its final `)`.
#[cfg(any(target_os = "linux", test))]
#[must_use]
pub(crate) fn parse_proc_stat_ppid(stat: &str) -> Option<u32> {
    let rest = &stat[stat.rfind(')')? + 1..];
    // `rest` begins at field 3 (state), so `ppid` is index 1.
    rest.split_ascii_whitespace().nth(1)?.parse().ok()
}

/// Parse `pgrp` (field 5) out of the contents of `/proc/<pid>/stat`.
///
/// Fields are counted from after the last `)`; `rest` begins at field 3
/// (state), so `pgrp` is index 2.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn parse_proc_stat_pgrp(stat: &str) -> Option<u32> {
    let rest = &stat[stat.rfind(')')? + 1..];
    rest.split_ascii_whitespace().nth(2)?.parse().ok()
}

/// Process group id of `pid`, zombies included (`getpgid` answers `ESRCH`
/// for a zombie on macOS). One query for one process: no process-table scan.
/// `None` if it cannot be read.
#[cfg(unix)]
pub(crate) fn process_group(pid: u32) -> Option<u32> {
    imp::process_group(pid)
}

/// Whether `pid` is a zombie (exited, not yet reaped by its parent):
/// `Some(true)` for a zombie, `Some(false)` for a running process, `None`
/// when no such process exists or its state cannot be read. Reads only;
/// sends no signal. One per-pid query (no process-table scan).
#[must_use]
pub fn process_is_zombie(pid: u32) -> Option<bool> {
    imp::zombie(pid)
}

/// Linux: whether a process is a zombie, from its main thread's `stat`
/// state and, only when that says zombie, its thread count. A zombie main
/// thread with other threads still running is not an exited process
/// (`Some(false)`); an unreadable count proves nothing (`None`). Pure.
#[cfg_attr(
    not(target_os = "linux"),
    allow(dead_code, reason = "Linux reads only")
)]
fn zombie_from(state: &str, threads: impl FnOnce() -> Option<u32>) -> Option<bool> {
    if !matches!(state, "Z" | "X" | "x") {
        return Some(false);
    }
    match threads() {
        Some(n) if n <= 1 => Some(true),
        Some(_) => Some(false),
        None => None,
    }
}

/// Pids currently in process group `pgid` (zombies included), as a
/// snapshot. `None` when the list is not complete: the enumeration failed, or
/// a process could not be read for a reason other than having exited (so it
/// might be a member). Callers treat `None` as "unknown", never as "none".
/// Always `None` on platforms that cannot enumerate.
pub(crate) fn group_members(pgid: u32) -> Option<Vec<u32>> {
    imp::group_members(pgid)
}

#[cfg(target_os = "linux")]
mod imp {
    pub(super) fn group_members(pgid: u32) -> Option<Vec<u32>> {
        let mut members = Vec::new();
        for entry in std::fs::read_dir("/proc").ok()? {
            let entry = entry.ok()?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<u32>().ok())
            else {
                continue; // not a process directory
            };
            let stat = match std::fs::read(entry.path().join("stat")) {
                Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
                // Exited between the listing and the read: not a member.
                Err(error)
                    if error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error()) =>
                {
                    continue;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                // Unreadable for another reason: it might be a member.
                Err(_) => return None,
            };
            if super::parse_proc_stat_pgrp(&stat)? == pgid {
                members.push(pid);
            }
        }
        Some(members)
    }

    /// Boot time plus the start in clock ticks, cut to the second, as procps
    /// works out `lstart`.
    pub(super) fn start_unix_secs(start: u64) -> Option<i64> {
        let ticks = rustix::param::clock_ticks_per_second();
        let boot = super::parse_proc_stat_btime(&std::fs::read_to_string("/proc/stat").ok()?)?;
        boot.checked_add(i64::try_from(start.checked_div(ticks)?).ok()?)
    }

    pub(super) fn start_time(pid: u32) -> Option<u64> {
        let stat = read_stat(std::path::Path::new(&format!("/proc/{pid}/stat")))?;
        super::parse_proc_stat_starttime(&stat)
    }

    pub(super) fn process_group(pid: u32) -> Option<u32> {
        let stat = read_stat(std::path::Path::new(&format!("/proc/{pid}/stat")))?;
        super::parse_proc_stat_pgrp(&stat)
    }

    pub(super) fn zombie(pid: u32) -> Option<bool> {
        // The state is the first field after the name's closing `)`.
        let stat = read_stat(std::path::Path::new(&format!("/proc/{pid}/stat")))?;
        let state = stat.rsplit_once(')')?.1.split_ascii_whitespace().next()?;
        let threads = || {
            let status = read_stat(std::path::Path::new(&format!("/proc/{pid}/status")))?;
            status
                .lines()
                .find_map(|line| line.strip_prefix("Threads:"))?
                .trim()
                .parse()
                .ok()
        };
        super::zombie_from(state, threads)
    }

    pub(super) fn exists(pid: u32) -> Option<bool> {
        match std::fs::metadata(format!("/proc/{pid}")) {
            Ok(_) => Some(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Some(false),
            Err(_) => None,
        }
    }

    pub(super) fn parent_pid(pid: u32) -> Option<u32> {
        let stat = read_stat(std::path::Path::new(&format!("/proc/{pid}/stat")))?;
        super::parse_proc_stat_ppid(&stat)
    }

    /// Reads a `stat` file whatever bytes the process name holds: `comm` is
    /// not necessarily UTF-8, and the numeric fields after its closing `)`
    /// survive a lossy decode unchanged.
    fn read_stat(path: &std::path::Path) -> Option<String> {
        std::fs::read(path)
            .ok()
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use std::mem::{MaybeUninit, offset_of, size_of};

    // Prefix layouts from Darwin's <sys/proc.h> and <sys/sysctl.h>. They are
    // used only to calculate byte offsets in the sysctl result; the result is
    // read as bytes, not transmuted into these structs.
    #[repr(C)]
    union ProcStart {
        queue_links: [*mut libc::c_void; 2],
        start_time: libc::timeval,
    }

    #[repr(C)]
    struct ExternProc {
        p_un: ProcStart,
        p_vmspace: *mut libc::c_void,
        p_sigacts: *mut libc::c_void,
        p_flag: libc::c_int,
        p_stat: libc::c_char,
        p_pid: libc::pid_t,
        p_oppid: libc::pid_t,
        p_dupfd: libc::c_int,
        user_stack: *mut libc::c_void,
        exit_thread: *mut libc::c_void,
        p_debugger: libc::c_int,
        sigwait: libc::c_int,
        p_estcpu: libc::c_uint,
        p_cpticks: libc::c_int,
        p_pctcpu: libc::c_uint,
        p_wchan: *mut libc::c_void,
        p_wmesg: *mut libc::c_char,
        p_swtime: libc::c_uint,
        p_slptime: libc::c_uint,
        p_realtimer: libc::itimerval,
        p_rtime: libc::timeval,
        p_uticks: u64,
        p_sticks: u64,
        p_iticks: u64,
        p_traceflag: libc::c_int,
        p_tracep: *mut libc::c_void,
        p_siglist: libc::c_int,
        p_textvp: *mut libc::c_void,
        p_holdcnt: libc::c_int,
        p_sigmask: libc::sigset_t,
        p_sigignore: libc::sigset_t,
        p_sigcatch: libc::sigset_t,
        p_priority: u8,
        p_usrpri: u8,
        p_nice: libc::c_char,
        p_comm: [libc::c_char; libc::MAXCOMLEN + 1],
        p_pgrp: *mut libc::c_void,
        p_addr: *mut libc::c_void,
        p_xstat: u16,
        p_acflag: u16,
        p_ru: *mut libc::c_void,
    }

    #[repr(C)]
    struct PCred {
        _lock: [libc::c_char; 72],
        _ucred: *mut libc::c_void,
        _ruid: libc::uid_t,
        _svuid: libc::uid_t,
        _rgid: libc::gid_t,
        _svgid: libc::gid_t,
        _refcnt: libc::c_int,
    }

    #[repr(C)]
    struct Ucred {
        _refcnt: i32,
        _uid: libc::uid_t,
        _ngroups: libc::c_short,
        _groups: [libc::gid_t; 16],
    }

    #[repr(C)]
    struct Vmspace {
        _dummy: i32,
        _dummy2: *mut libc::c_char,
        _dummy3: [i32; 5],
        _dummy4: [*mut libc::c_char; 3],
    }

    #[repr(C)]
    struct EprocPrefix {
        _paddr: *mut libc::c_void,
        _sess: *mut libc::c_void,
        _pcred: PCred,
        _ucred: Ucred,
        _vmspace: Vmspace,
        parent_pid: libc::pid_t,
    }

    #[repr(C)]
    struct KinfoProcPrefix {
        _proc: ExternProc,
        eproc: EprocPrefix,
    }

    /// `PROC_PGRP_ONLY` from `<sys/proc_info.h>` (not exported by the `libc` crate).
    const PROC_PGRP_ONLY: u32 = 2;

    pub(super) fn group_members(pgid: u32) -> Option<Vec<u32>> {
        // The group can gain members between the size query and the fill, so
        // retry with headroom until the buffer was not completely used.
        for _ in 0..4 {
            // SAFETY: a null buffer with size 0 asks only for the byte count
            // needed; nothing is written and no pointer is retained.
            let needed =
                unsafe { libc::proc_listpids(PROC_PGRP_ONLY, pgid, std::ptr::null_mut(), 0) };
            let needed = usize::try_from(needed).ok()?;
            let slots = needed / size_of::<libc::pid_t>() + 16;
            let mut pids: Vec<libc::pid_t> = vec![0; slots];
            let bytes = i32::try_from(slots * size_of::<libc::pid_t>()).ok()?;
            // SAFETY: `pids` is a valid, writable allocation of exactly
            // `bytes` bytes of plain integers; `proc_listpids` writes at most
            // `bytes` bytes and retains no pointer past the call.
            let written = unsafe {
                libc::proc_listpids(PROC_PGRP_ONLY, pgid, pids.as_mut_ptr().cast(), bytes)
            };
            let written = usize::try_from(written).ok()?;
            let count = written / size_of::<libc::pid_t>();
            if count < slots {
                return Some(
                    pids[..count]
                        .iter()
                        .filter_map(|p| u32::try_from(*p).ok())
                        .filter(|p| *p != 0)
                        .collect(),
                );
            }
        }
        // The group kept growing past every buffer: incomplete.
        None
    }

    /// `proc_pidinfo`'s `arg` for `PROC_PIDTBSDINFO` that also finds a
    /// zombie (see [`process_group`]).
    const ZOMBIES_TOO: u64 = 1;

    fn bsd_info(pid: u32) -> Option<libc::proc_bsdinfo> {
        bsd_info_with(pid, 0)
    }

    fn bsd_info_with(pid: u32, arg: u64) -> Option<libc::proc_bsdinfo> {
        let pid = i32::try_from(pid).ok()?;
        let size = i32::try_from(size_of::<libc::proc_bsdinfo>()).ok()?;
        let mut info = MaybeUninit::<libc::proc_bsdinfo>::zeroed();
        // SAFETY: `info` is a valid, writable buffer of exactly `size` bytes
        // (a zero-initialised plain-data C struct), and `proc_pidinfo` writes
        // at most `size` bytes into it; it retains no pointer past the call.
        let written = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                arg,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if written != size {
            // 0 => no such process / not permitted; short count => unusable.
            return None;
        }
        // SAFETY: the buffer started zero-initialised (a valid bit pattern
        // for this all-integer struct) and the kernel filled it completely
        // (`written == size`).
        Some(unsafe { info.assume_init() })
    }

    fn kinfo_proc_bytes(pid: libc::pid_t) -> Option<Vec<u8>> {
        let mut mib = [libc::CTL_KERN, libc::KERN_PROC, libc::KERN_PROC_PID, pid];
        let mib_len = libc::c_uint::try_from(mib.len()).ok()?;
        let mut len = 0;
        // SAFETY: `mib` is a valid four-element sysctl name. A null output
        // buffer requests the required length, written to valid `len`.
        let result = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                mib_len,
                std::ptr::null_mut(),
                &raw mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        let required = offset_of!(KinfoProcPrefix, eproc)
            .checked_add(offset_of!(EprocPrefix, parent_pid))?
            .checked_add(size_of::<libc::pid_t>())?;
        if result != 0 || len < required {
            return None;
        }

        let mut bytes = Vec::new();
        bytes.try_reserve_exact(len).ok()?;
        bytes.resize(len, 0);
        let mut written = bytes.len();
        // SAFETY: `bytes` owns `written` writable bytes for this call; sysctl
        // is given that capacity and cannot retain the pointer afterward.
        let result = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                mib_len,
                bytes.as_mut_ptr().cast(),
                &raw mut written,
                std::ptr::null_mut(),
                0,
            )
        };
        if result != 0 || written < required || written > bytes.len() {
            return None;
        }
        bytes.truncate(written);
        Some(bytes)
    }

    fn start_time_from_kinfo(bytes: &[u8]) -> Option<u64> {
        let offset = offset_of!(KinfoProcPrefix, _proc)
            .checked_add(offset_of!(ExternProc, p_un))?
            .checked_add(offset_of!(ProcStart, start_time))?;
        let timeval_end = offset.checked_add(size_of::<libc::timeval>())?;
        let timeval = bytes.get(offset..timeval_end)?;
        let sec_start = offset_of!(libc::timeval, tv_sec);
        let sec_end = sec_start.checked_add(size_of::<libc::time_t>())?;
        let usec_start = offset_of!(libc::timeval, tv_usec);
        let usec_end = usec_start.checked_add(size_of::<libc::suseconds_t>())?;
        let sec_bytes: [u8; size_of::<libc::time_t>()] =
            timeval.get(sec_start..sec_end)?.try_into().ok()?;
        let usec_bytes: [u8; size_of::<libc::suseconds_t>()] =
            timeval.get(usec_start..usec_end)?.try_into().ok()?;
        let seconds = u64::try_from(libc::time_t::from_ne_bytes(sec_bytes)).ok()?;
        let micros = u64::try_from(libc::suseconds_t::from_ne_bytes(usec_bytes)).ok()?;
        (micros < 1_000_000).then(|| seconds.checked_mul(1_000_000)?.checked_add(micros))?
    }

    /// One pid-hash lookup in the kernel, zombies included. XNU
    /// (`bsd/kern/proc_info.c`, `proc_pidinfo`): for `PROC_PIDTBSDINFO` a
    /// nonzero `arg` sets `findzomb`, so a pid that `proc_find` misses is
    /// looked up with `proc_find_zombref`, which is `phash_find_locked` (the
    /// pid hash), and `proc_pidbsdinfo` fills `pbi_pgid` from `p_pgrpid` for
    /// a zombie too. `KERN_PROC_PID` is not used: `sysctl_prochandle`
    /// answers it with `proc_iterate` over every process and zombie.
    pub(super) fn process_group(pid: u32) -> Option<u32> {
        bsd_info_with(pid, ZOMBIES_TOO).map(|info| info.pbi_pgid)
    }

    pub(super) fn zombie(pid: u32) -> Option<bool> {
        short_info(pid)
            .ok()
            .map(|info| info.pbsi_status == libc::SZOMB)
    }

    /// The start is microseconds since the epoch.
    pub(super) fn start_unix_secs(start: u64) -> Option<i64> {
        i64::try_from(start / 1_000_000).ok()
    }

    pub(super) fn start_time(pid: u32) -> Option<u64> {
        bsd_info(pid)
            .and_then(|info| bsd_start_time(&info))
            .or_else(|| {
                let pid = libc::pid_t::try_from(pid).ok()?;
                start_time_from_kinfo(&kinfo_proc_bytes(pid)?)
            })
    }

    fn bsd_start_time(info: &libc::proc_bsdinfo) -> Option<u64> {
        info.pbi_start_tvsec
            .checked_mul(1_000_000)?
            .checked_add(info.pbi_start_tvusec)
    }

    pub(super) fn start_time_and_exit(pid: u32) -> Option<(u64, bool)> {
        let info = bsd_info_with(pid, ZOMBIES_TOO)?;
        Some((bsd_start_time(&info)?, info.pbi_status == libc::SZOMB))
    }

    /// One pid-hash lookup, zombies included, for any user's process. XNU
    /// (`bsd/kern/proc_info.c`, `proc_pidinfo`): `PROC_PIDT_SHORTBSDINFO` is
    /// in the "no privileges" list (no same-user check), and a nonzero `arg`
    /// sets `findzomb`, so a pid `proc_find` misses is looked up with
    /// `proc_find_zombref` (`phash_find_locked`). `proc_pidshortbsdinfo` fills
    /// `pbsi_status` and `pbsi_pgid` for a zombie too. Not `KERN_PROC_PID`:
    /// XNU answers that sysctl by iterating every process.
    fn short_info(pid: u32) -> Result<libc::proc_bsdshortinfo, std::io::Error> {
        let raw = i32::try_from(pid).map_err(|_| std::io::Error::from_raw_os_error(libc::ESRCH))?;
        let size = i32::try_from(size_of::<libc::proc_bsdshortinfo>())
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        let mut info = MaybeUninit::<libc::proc_bsdshortinfo>::zeroed();
        // SAFETY: `info` is a valid, writable buffer of exactly `size` bytes
        // (a zero-initialised plain-data C struct), and `proc_pidinfo` writes
        // at most `size` bytes into it; it retains no pointer past the call.
        let written = unsafe {
            libc::proc_pidinfo(
                raw,
                libc::PROC_PIDT_SHORTBSDINFO,
                ZOMBIES_TOO,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if written != size {
            // 0 sets errno (`ESRCH`: no such process); a short count is
            // unusable.
            let error = std::io::Error::last_os_error();
            return Err(if written == 0 {
                error
            } else {
                std::io::Error::from_raw_os_error(libc::EIO)
            });
        }
        // SAFETY: the buffer started zero-initialised (a valid bit pattern
        // for this all-integer struct) and the kernel filled it completely
        // (`written == size`).
        Ok(unsafe { info.assume_init() })
    }

    pub(super) fn exists(pid: u32) -> Option<bool> {
        match short_info(pid) {
            Ok(_) => Some(true),
            Err(error) if error.raw_os_error() == Some(libc::ESRCH) => Some(false),
            Err(_) => None,
        }
    }

    pub(super) fn parent_pid(pid: u32) -> Option<u32> {
        let pid = libc::pid_t::try_from(pid).ok()?;
        let bytes = kinfo_proc_bytes(pid)?;
        let offset =
            offset_of!(KinfoProcPrefix, eproc).checked_add(offset_of!(EprocPrefix, parent_pid))?;
        let end = offset.checked_add(size_of::<libc::pid_t>())?;
        let parent: [u8; size_of::<libc::pid_t>()] = bytes.get(offset..end)?.try_into().ok()?;
        u32::try_from(libc::pid_t::from_ne_bytes(parent)).ok()
    }
}

#[cfg(windows)]
mod imp {
    use std::collections::HashMap;
    use std::ffi::c_void;
    use std::mem::{MaybeUninit, offset_of, size_of};
    use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
    use std::ptr;

    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER, GetLastError, HANDLE, STILL_ACTIVE,
        WAIT_OBJECT_0, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        WaitForSingleObject,
    };

    #[repr(C)]
    struct ProcessBasicInformation {
        exit_status: i32,
        peb_base_address: *mut c_void,
        affinity_mask: usize,
        base_priority: i32,
        unique_process_id: usize,
        inherited_from_unique_process_id: usize,
    }
    const _: () = assert!(size_of::<ProcessBasicInformation>() == 6 * size_of::<usize>());

    #[repr(C)]
    struct UnicodeString {
        length: u16,
        maximum_length: u16,
        buffer: *mut u16,
    }

    #[repr(C)]
    struct SystemProcessInformationPrefix {
        next_entry_offset: u32,
        number_of_threads: u32,
        working_set_private_size: i64,
        hard_fault_count: u32,
        number_of_threads_high_watermark: u32,
        cycle_time: u64,
        create_time: i64,
        user_time: i64,
        kernel_time: i64,
        image_name: UnicodeString,
        base_priority: i32,
        unique_process_id: usize,
        inherited_from_unique_process_id: usize,
    }
    const _: () = assert!(offset_of!(SystemProcessInformationPrefix, create_time) == 0x20);
    #[cfg(target_pointer_width = "64")]
    const _: () = {
        assert!(offset_of!(SystemProcessInformationPrefix, unique_process_id) == 0x50);
        assert!(
            offset_of!(
                SystemProcessInformationPrefix,
                inherited_from_unique_process_id
            ) == 0x58
        );
    };

    const SYSTEM_PROCESS_INFORMATION_CLASS: u32 = 5;
    const STATUS_INFO_LENGTH_MISMATCH: i32 = i32::from_ne_bytes(0xC000_0004u32.to_ne_bytes());
    const INITIAL_SYS_INFO_BYTES: usize = 256 * 1024;
    const MAX_SYS_INFO_BYTES: usize = 64 * 1024 * 1024;
    const MAX_SYS_INFO_ATTEMPTS: usize = 8;

    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtQueryInformationProcess(p: HANDLE, c: u32, i: *mut c_void, l: u32, r: *mut u32)
        -> i32;
        fn NtQuerySystemInformation(c: u32, i: *mut c_void, l: u32, r: *mut u32) -> i32;
    }

    /// Seconds between the Windows FILETIME epoch (1601-01-01) and the Unix
    /// epoch (1970-01-01).
    const WINDOWS_TO_UNIX_EPOCH_SECS: i64 = 11_644_473_600;
    /// Number of 100-nanosecond FILETIME intervals in one second.
    const TICKS_PER_SEC: u64 = 10_000_000;

    fn open_process(pid: u32, access: u32) -> Result<OwnedHandle, u32> {
        if pid == 0 {
            return Err(ERROR_INVALID_PARAMETER);
        }
        // SAFETY: `OpenProcess` takes integer arguments and returns either null
        // or a fresh owned process handle.
        let raw = unsafe { OpenProcess(access, 0, pid) };
        if raw.is_null() {
            // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
            return Err(unsafe { GetLastError() });
        }
        // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
    }

    pub(super) fn group_members(_pgid: u32) -> Option<Vec<u32>> {
        None
    }

    pub(super) fn start_time(pid: u32) -> Option<u64> {
        let handle = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION).ok()?;
        crate::win_job::process_creation_time(handle.as_handle()).ok()
    }

    pub(super) fn start_time_and_exit(pid: u32) -> Option<(u64, bool)> {
        let handle = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE).ok()?;
        let start = crate::win_job::process_creation_time(handle.as_handle()).ok()?;
        Some((start, !wait_alive(handle.as_handle())?))
    }

    pub(super) fn start_unix_secs(start: u64) -> Option<i64> {
        i64::try_from(start / TICKS_PER_SEC)
            .ok()?
            .checked_sub(WINDOWS_TO_UNIX_EPOCH_SECS)
    }

    pub(super) fn exists(pid: u32) -> Option<bool> {
        if pid == 0 {
            return None;
        }
        // On Windows, system components (such as antivirus or CSRSS) may keep
        // a kernel handle open to a terminated process after exit, so
        // `OpenProcess` alone succeeds on dead processes. Checking
        // `WaitForSingleObject(h, 0)` distinguishes live processes
        // (`WAIT_TIMEOUT`) from exited ones (`WAIT_OBJECT_0`).
        match open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE) {
            Ok(handle) => {
                // SAFETY: `handle` is a valid process handle with `SYNCHRONIZE`.
                let wait = unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), 0) };
                match wait {
                    WAIT_TIMEOUT => Some(true),
                    WAIT_OBJECT_0 => Some(false),
                    _ => None,
                }
            }
            Err(ERROR_INVALID_PARAMETER) => Some(false),
            Err(ERROR_ACCESS_DENIED) => {
                match open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION) {
                    Ok(handle) => {
                        let mut code: u32 = 0;
                        // SAFETY: `handle` is a valid process handle with
                        // `PROCESS_QUERY_LIMITED_INFORMATION` and `code` is a valid local.
                        let ok = unsafe {
                            GetExitCodeProcess(handle.as_raw_handle().cast(), &raw mut code)
                        };
                        if ok == 0 {
                            return None;
                        }
                        // Without `SYNCHRONIZE`, an exited process whose exit code
                        // equals `STILL_ACTIVE` (259) is conservatively treated as
                        // live.
                        let still_active = u32::from_ne_bytes(STILL_ACTIVE.to_ne_bytes());
                        Some(code == still_active)
                    }
                    Err(ERROR_INVALID_PARAMETER) => Some(false),
                    Err(ERROR_ACCESS_DENIED) => Some(true),
                    Err(_) => None,
                }
            }
            Err(_) => None,
        }
    }

    pub(super) fn zombie(pid: u32) -> Option<bool> {
        if pid == 0 {
            return None;
        }
        match open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE) {
            Ok(handle) => {
                // SAFETY: `handle` is a valid process handle with `SYNCHRONIZE`.
                let wait = unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), 0) };
                match wait {
                    WAIT_TIMEOUT => Some(false),
                    WAIT_OBJECT_0 => Some(true),
                    _ => None,
                }
            }
            Err(ERROR_ACCESS_DENIED) => {
                let handle = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION).ok()?;
                let mut code: u32 = 0;
                // SAFETY: `handle` is a valid process handle with
                // `PROCESS_QUERY_LIMITED_INFORMATION` and `code` is a valid local.
                let ok =
                    unsafe { GetExitCodeProcess(handle.as_raw_handle().cast(), &raw mut code) };
                if ok == 0 {
                    return None;
                }
                // Without `SYNCHRONIZE`, an exited process whose exit code
                // equals `STILL_ACTIVE` (259) is conservatively treated as
                // live.
                let still_active = u32::from_ne_bytes(STILL_ACTIVE.to_ne_bytes());
                Some(code != still_active)
            }
            Err(_) => None,
        }
    }

    fn wait_alive(h: BorrowedHandle<'_>) -> Option<bool> {
        // SAFETY: `h` is a valid process handle opened with `SYNCHRONIZE`.
        match unsafe { WaitForSingleObject(h.as_raw_handle().cast(), 0) } {
            WAIT_TIMEOUT => Some(true),
            WAIT_OBJECT_0 => Some(false),
            _ => None,
        }
    }

    pub(super) fn handle_is_alive(handle: BorrowedHandle<'_>) -> bool {
        wait_alive(handle).unwrap_or(false)
    }

    fn query_basic_info_pids(h: BorrowedHandle<'_>) -> Option<(u32, u32)> {
        let (raw, mut pbi, mut ret) = (
            h.as_raw_handle().cast(),
            MaybeUninit::<ProcessBasicInformation>::zeroed(),
            0u32,
        );
        let len = u32::try_from(size_of::<ProcessBasicInformation>()).ok()?;
        // SAFETY: `raw` is a valid process handle, class 0 is `ProcessBasicInformation`, and `pbi` is writable.
        let st = unsafe {
            NtQueryInformationProcess(raw, 0, pbi.as_mut_ptr().cast(), len, &raw mut ret)
        };
        if st < 0 || usize::try_from(ret).ok()? < size_of::<ProcessBasicInformation>() {
            return None;
        }
        // SAFETY: `NtQueryInformationProcess` succeeded and wrote a full `ProcessBasicInformation`.
        let pbi = unsafe { pbi.assume_init() };
        Some((
            u32::try_from(pbi.unique_process_id).ok()?,
            u32::try_from(pbi.inherited_from_unique_process_id).ok()?,
        ))
    }

    pub(super) fn read_handle_info(
        expected: u32,
        h: BorrowedHandle<'_>,
    ) -> Option<(u64, u32, bool)> {
        let start = crate::win_job::process_creation_time(h)
            .ok()
            .filter(|&s| s != 0)?;
        let alive = wait_alive(h)?;
        let (pbi_pid, ppid) = query_basic_info_pids(h)?;
        (pbi_pid == expected).then_some((start, ppid, alive))
    }

    type SnapMap = HashMap<u32, (u64, u32, bool)>;
    pub(super) fn parse_system_process_info(bytes: &[u8]) -> Option<SnapMap> {
        let min_entry = size_of::<SystemProcessInformationPrefix>();
        if bytes.is_empty() {
            return Some(HashMap::new());
        }
        let mut entries = HashMap::new();
        let mut offset = 0usize;
        loop {
            let end = offset.checked_add(min_entry)?;
            if end > bytes.len() {
                return None;
            }
            // SAFETY: `offset + size_of::<SystemProcessInformationPrefix>() <= bytes.len()`
            // and `read_unaligned` handles arbitrary byte offsets without alignment UB.
            let entry = unsafe {
                ptr::read_unaligned(
                    bytes
                        .as_ptr()
                        .add(offset)
                        .cast::<SystemProcessInformationPrefix>(),
                )
            };
            if entry.unique_process_id != 0 {
                let pid = u32::try_from(entry.unique_process_id).ok()?;
                let ppid = u32::try_from(entry.inherited_from_unique_process_id).ok()?;
                let start = u64::try_from(entry.create_time).ok()?;
                let alive = entry.number_of_threads > 0;
                if entries.insert(pid, (start, ppid, alive)).is_some() {
                    return None;
                }
            }
            let next = usize::try_from(entry.next_entry_offset).ok()?;
            if next == 0 {
                break;
            }
            if next < min_entry {
                return None;
            }
            let next_offset = offset.checked_add(next)?;
            if next_offset > bytes.len() {
                return None;
            }
            offset = next_offset;
        }
        Some(entries)
    }

    pub(super) fn query_system_process_info() -> Option<HashMap<u32, (u64, u32, bool)>> {
        let mut buf_bytes = INITIAL_SYS_INFO_BYTES;
        for _ in 0..MAX_SYS_INFO_ATTEMPTS {
            let words = buf_bytes.div_ceil(size_of::<u64>());
            let alloc_bytes = words.checked_mul(size_of::<u64>())?;
            let len = u32::try_from(alloc_bytes).ok()?;
            let mut buf: Vec<u64> = vec![0; words];
            let mut returned = 0u32;
            // SAFETY: `buf` is writable for `len` bytes and aligned to 8 bytes;
            // `returned` is a valid local `u32`.
            let st = unsafe {
                NtQuerySystemInformation(
                    SYSTEM_PROCESS_INFORMATION_CLASS,
                    buf.as_mut_ptr().cast(),
                    len,
                    &raw mut returned,
                )
            };
            if st == STATUS_INFO_LENGTH_MISMATCH {
                let hinted = usize::try_from(returned).ok()?.saturating_add(64 * 1024);
                let next = buf_bytes.saturating_mul(2).max(hinted);
                if next > MAX_SYS_INFO_BYTES {
                    return None;
                }
                buf_bytes = next;
                continue;
            }
            if st < 0 {
                return None;
            }
            let used = usize::try_from(returned).ok()?;
            if used == 0 || used > alloc_bytes {
                return None;
            }
            // SAFETY: `buf` holds `alloc_bytes` initialized bytes and `used <= alloc_bytes`.
            let raw = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), used) };
            return parse_system_process_info(raw);
        }
        None
    }

    #[derive(Default)]
    pub(super) enum ProcessSnapshot {
        #[default]
        Unloaded,
        Loaded(HashMap<u32, (u64, u32, bool)>),
        Unavailable,
    }

    impl ProcessSnapshot {
        #[cfg(test)]
        pub(super) fn from_entries(entries: Option<HashMap<u32, (u64, u32, bool)>>) -> Self {
            match entries {
                Some(map) => Self::Loaded(map),
                None => Self::Unavailable,
            }
        }

        fn get_or_query(&mut self) -> Option<&HashMap<u32, (u64, u32, bool)>> {
            if matches!(self, Self::Unloaded) {
                *self = match query_system_process_info() {
                    Some(map) => Self::Loaded(map),
                    None => Self::Unavailable,
                };
            }
            match self {
                Self::Loaded(map) => Some(map),
                Self::Unloaded | Self::Unavailable => None,
            }
        }
    }

    // Ancestry liveness and identity use kernel handle or thread state.
    pub(super) fn classify_parent_info(
        info: Option<(u64, u32, bool)>,
        cur_start: u64,
    ) -> super::StepResult {
        use super::StepResult::{Gone, Incomplete, Live};
        match info {
            None => Incomplete,
            Some((start, _, _)) if start == 0 || start > cur_start => Incomplete,
            Some((_, _, false)) => Gone,
            Some((start, parent, true)) => Live(start, parent),
        }
    }

    pub(super) fn step_parent_from_snapshot(
        ppid: u32,
        cur_start: u64,
        snapshot: &mut ProcessSnapshot,
    ) -> super::StepResult {
        use super::StepResult::AccessDenied;
        let Some(entries) = snapshot.get_or_query() else {
            return AccessDenied;
        };
        classify_parent_info(entries.get(&ppid).copied(), cur_start)
    }

    pub(super) fn step_parent(
        ppid: u32,
        cur_start: u64,
        snapshot: &mut ProcessSnapshot,
    ) -> super::StepResult {
        use super::StepResult::{Gone, Incomplete};
        let info = match open_process(ppid, PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE) {
            Ok(h) => read_handle_info(ppid, h.as_handle()),
            // `OpenProcess` returns `ERROR_INVALID_PARAMETER` when no kernel process object exists for `ppid`.
            Err(ERROR_INVALID_PARAMETER) => return Gone,
            Err(ERROR_ACCESS_DENIED) => {
                return step_parent_from_snapshot(ppid, cur_start, snapshot);
            }
            Err(_) => return Incomplete,
        };
        classify_parent_info(info, cur_start)
    }

    pub(super) fn walk_current(max_depth: usize) -> Option<(u64, super::ParentChain)> {
        // SAFETY: `GetCurrentProcess` returns a pseudo-handle valid for the lifetime of this process.
        let cur = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().cast()) };
        super::walk_parent_chain_from_handle(std::process::id(), cur, max_depth)
    }

    pub(super) fn live_start_time(pid: u32) -> Option<u64> {
        let h = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE).ok()?;
        let (start, _, alive) = read_handle_info(pid, h.as_handle())?;
        alive.then_some(start)
    }

    pub(super) fn parent_pid(pid: u32) -> Option<u32> {
        let h = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE).ok()?;
        let (_, w) = super::walk_parent_chain_from_handle(pid, h.as_handle(), 1)?;
        w.chain.first().map(|&(p, _)| p)
    }
}

/// How a handle-pinned Windows ancestor walk terminated.
#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentChainStop {
    /// Reached a verified kernel root (`ppid == 0 || ppid == pid`).
    Root,
    /// Encountered an unreadable live parent (`ERROR_ACCESS_DENIED`).
    AccessDenied,
    /// Reached a verified ancestor whose parent is absent or exited.
    ParentGone,
    /// Stopped early due to identity mismatch, zero or reversed start time, cycle, error, or depth cap.
    Incomplete,
}

/// Result of walking verified `(pid, start_time)` ancestors from a pinned handle.
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentChain {
    /// Verified `(pid, start_time)` ancestors starting from the immediate parent.
    pub chain: Vec<(u32, u64)>,
    /// Why the walk terminated.
    pub stop: ParentChainStop,
}

#[cfg(windows)]
enum StepResult {
    Live(u64, u32),
    Gone,
    AccessDenied,
    Incomplete,
}

#[cfg(windows)]
fn walk_with_stepper(
    pid: u32,
    start: u64,
    first_ppid: u32,
    max_depth: usize,
    mut step: impl FnMut(u32, u64) -> StepResult,
) -> ParentChain {
    use ParentChainStop as S;
    let done = |chain, stop| ParentChain { chain, stop };
    let (mut chain, mut cp, mut cs, mut pp) = (Vec::new(), pid, start, first_ppid);
    for _ in 0..max_depth {
        if pp == 0 || pp == cp {
            return done(chain, S::Root);
        }
        if pp == pid || chain.iter().any(|&(p, _)| p == pp) {
            return done(chain, S::Incomplete);
        }
        match step(pp, cs) {
            StepResult::Live(ps, ppid) if ps != 0 && ps <= cs => {
                chain.push((pp, ps));
                (cp, cs, pp) = (pp, ps, ppid);
            }
            StepResult::Live(..) | StepResult::Incomplete => return done(chain, S::Incomplete),
            StepResult::Gone => return done(chain, S::ParentGone),
            StepResult::AccessDenied => return done(chain, S::AccessDenied),
        }
    }
    done(chain, S::Incomplete)
}

/// Returns whether the process pinned by `handle` is still alive.
#[cfg(windows)]
#[must_use]
pub fn handle_is_alive(handle: std::os::windows::io::BorrowedHandle<'_>) -> bool {
    imp::handle_is_alive(handle)
}

/// Returns the handle-verified creation `FILETIME` of live process `pid`.
#[cfg(windows)]
#[must_use]
pub fn live_process_start_time(pid: u32) -> Option<u64> {
    imp::live_start_time(pid)
}

/// Walks up to `max_depth` verified `(pid, start_time)` ancestors from a pinned handle.
#[cfg(windows)]
#[must_use]
pub fn walk_parent_chain_from_handle(
    pid: u32,
    handle: std::os::windows::io::BorrowedHandle<'_>,
    max_depth: usize,
) -> Option<(u64, ParentChain)> {
    let (start, ppid, alive) = imp::read_handle_info(pid, handle)?;
    if !alive {
        return None;
    }
    let mut snapshot = imp::ProcessSnapshot::default();
    Some((
        start,
        walk_with_stepper(pid, start, ppid, max_depth, |p, cs| {
            imp::step_parent(p, cs, &mut snapshot)
        }),
    ))
}

/// Walks up to `max_depth` verified `(pid, start_time)` ancestors for the current process.
#[cfg(windows)]
#[must_use]
pub fn walk_parent_chain_current(max_depth: usize) -> Option<(u64, ParentChain)> {
    imp::walk_current(max_depth)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod imp {
    pub(super) fn group_members(_pgid: u32) -> Option<Vec<u32>> {
        None
    }

    pub(super) fn start_time(_pid: u32) -> Option<u64> {
        None
    }

    pub(super) fn start_unix_secs(_start: u64) -> Option<i64> {
        None
    }

    #[cfg(unix)]
    pub(super) fn process_group(_pid: u32) -> Option<u32> {
        None
    }

    pub(super) fn zombie(_pid: u32) -> Option<bool> {
        None
    }

    pub(super) fn exists(_pid: u32) -> Option<bool> {
        None
    }

    pub(super) fn parent_pid(_pid: u32) -> Option<u32> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_session_id_result() {
        assert_eq!(session_id_from_raw(0), None);
        assert_eq!(session_id_from_raw(-1), None);
        assert_eq!(session_id_from_raw(42), Some(42));
    }

    #[test]
    fn existence_tells_a_live_process_from_an_exited_one() {
        assert_eq!(process_exists(std::process::id()), Some(true));
        // A child this test started, which exits by itself and is reaped:
        // nothing is signalled.
        #[cfg(unix)]
        let mut child = std::process::Command::new("true")
            .spawn()
            .expect("spawn a child");
        #[cfg(windows)]
        let mut child = {
            use std::os::windows::process::CommandExt as _;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            std::process::Command::new(std::env::current_exe().expect("current_exe"))
                .args(["--exact", "identity::tests::converts_session_id_result"])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .expect("spawn a child")
        };
        let pid = child.id();
        child.wait().expect("child exits");
        drop(child);
        assert_eq!(process_exists(pid), Some(false));
    }

    #[test]
    fn parses_stat_with_hostile_comm() {
        // comm contains spaces and a ')' ; starttime is 987654.
        let stat = "123 (we ird) name) S 1 123 123 0 -1 4194560 100 0 0 0 1 2 0 0 20 0 1 0 987654 1000 10 18446744073709551615";
        assert_eq!(parse_proc_stat_starttime(stat), Some(987_654));
        assert_eq!(parse_proc_stat_starttime("garbage"), None);
    }

    #[test]
    fn parses_the_boot_time() {
        let stat = "cpu  1 2 3\nintr 5\nbtime 1763700000\nprocesses 9\n";
        assert_eq!(parse_proc_stat_btime(stat), Some(1_763_700_000));
        assert_eq!(parse_proc_stat_btime("cpu 1 2 3\n"), None);
    }

    /// The wall-clock start of this test process is a recent second.
    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    fn this_processs_start_is_a_recent_wall_clock_second() {
        let start = process_start_time(std::process::id()).expect("own start time");
        let secs = start_time_unix_secs(start).expect("own wall-clock start");
        let now = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("after the epoch")
                .as_secs(),
        )
        .expect("fits");
        assert!((now - 3600..=now).contains(&secs), "{secs} vs {now}");
    }

    #[test]
    fn parses_pgrp_with_hostile_comm() {
        let stat = "123 (we ird) name) S 1 456 123 0 -1 4194560";
        assert_eq!(parse_proc_stat_pgrp(stat), Some(456));
        assert_eq!(parse_proc_stat_pgrp("garbage"), None);
    }

    #[test]
    fn parses_ppid_with_hostile_comm() {
        let stat = "123 (we ird) name) S 42 456 123 0 -1 4194560";
        assert_eq!(parse_proc_stat_ppid(stat), Some(42));
        assert_eq!(parse_proc_stat_ppid("garbage"), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_parent_pid_is_readable_across_users() {
        assert_eq!(parent_pid(1), Some(0));
        // `proc_pidinfo` may be refused for root-owned processes; the kinfo
        // fallback preserves the same microseconds-since-epoch encoding.
        assert!(process_start_time(1).is_some());
        assert_eq!(
            parent_pid(std::process::id()),
            Some(std::os::unix::process::parent_id())
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn own_group_lists_own_pid() {
        let me = std::process::id();
        let pgrp = rustix::process::getpgrp().as_raw_nonzero().get();
        let members = group_members(u32::try_from(pgrp).unwrap()).expect("a complete list");
        assert!(members.contains(&me), "{members:?} should contain {me}");
    }

    #[test]
    fn a_zombie_main_thread_with_live_threads_is_not_an_exited_process() {
        assert_eq!(zombie_from("S", || panic!("not read")), Some(false));
        assert_eq!(zombie_from("R", || panic!("not read")), Some(false));
        assert_eq!(zombie_from("Z", || Some(1)), Some(true));
        assert_eq!(zombie_from("X", || Some(0)), Some(true));
        assert_eq!(
            zombie_from("Z", || Some(3)),
            Some(false),
            "threads still run"
        );
        assert_eq!(zombie_from("Z", || None), None, "unreadable proves nothing");
    }

    /// The gate's group check at a leader's exit reads this for a zombie.
    /// The child exits on its own; nothing is signalled.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_zombie_childs_process_group_is_readable() {
        use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
        use std::os::unix::process::CommandExt as _;

        let mut child = std::process::Command::new("true")
            .process_group(0)
            .spawn()
            .expect("spawn true");
        let pid = child.id();
        let raw = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
        // Wait for the exit without reaping: the child is a zombie now.
        while matches!(
            waitid(
                WaitId::Pid(raw),
                WaitIdOptions::EXITED | WaitIdOptions::NOWAIT
            ),
            Err(rustix::io::Errno::INTR)
        ) {}
        assert_eq!(
            process_group(pid),
            Some(pid),
            "the zombie leads its own group"
        );
        assert_eq!(process_is_zombie(pid), Some(true), "a zombie");
        assert_eq!(
            process_is_zombie(std::process::id()),
            Some(false),
            "running"
        );
        child.wait().unwrap();
    }

    /// Another user's process (pid 1, root's) is readable too: the peer
    /// check reads a person's root-owned session leader this way. Reads only.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn another_users_process_state_is_readable() {
        assert_eq!(process_is_zombie(1), Some(false));
        assert_eq!(process_exists(1), Some(true));
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn own_start_time_is_stable_and_nonzero() {
        let a = process_start_time(std::process::id()).expect("own start time");
        let b = process_start_time(std::process::id()).expect("own start time");
        assert_eq!(a, b);
        assert!(a > 0);
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn missing_pid_has_no_start_time() {
        // pid_max is far below this on every supported OS.
        assert_eq!(process_start_time(0x7fff_fff0), None);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_zombie_and_parent_pid_respect_creation_time() {
        use ParentChainStop as S;
        use StepResult::{AccessDenied, Gone, Incomplete, Live};
        use std::os::windows::io::{AsHandle as _, BorrowedHandle};
        use std::os::windows::process::CommandExt as _;
        use windows_sys::Win32::System::Threading::GetCurrentProcess;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PHASE: &str = "FLEET_PROC_IDENTITY_HELPER";

        if std::env::var(PHASE).as_deref() == Ok("wait-eof") {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf);
            std::process::exit(259);
        }

        let me = std::process::id();
        assert_eq!(process_is_zombie(me), Some(false));

        let mut child = std::process::Command::new(std::env::current_exe().expect("current_exe"))
            .args([
                "--exact",
                "identity::tests::windows_zombie_and_parent_pid_respect_creation_time",
            ])
            .env(PHASE, "wait-eof")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .expect("spawn child");
        let pid = child.id();
        assert_eq!(process_is_zombie(pid), Some(false));
        assert_eq!(parent_pid(pid), Some(me));
        assert_eq!(parent_pid_async(pid).await, Some(me));

        let me_st = process_start_time(me).unwrap();
        let (cst, w) = walk_parent_chain_from_handle(pid, child.as_handle(), 8).unwrap();
        assert_eq!(w.chain.first().copied(), Some((me, me_st)));
        assert_eq!(process_start_time(pid), Some(cst));
        assert!(handle_is_alive(child.as_handle()));
        assert_eq!(walk_parent_chain_current(8).unwrap().0, me_st);

        // Close stdin so the child exits while `child` still holds its OS
        // process handle (Windows equivalent of an unreaped exited process).
        drop(child.stdin.take());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while process_is_zombie(pid) == Some(false) && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(process_is_zombie(pid), Some(true));
        assert_eq!(process_exists(pid), Some(false));
        assert!(!handle_is_alive(child.as_handle()));
        assert_eq!(live_process_start_time(pid), None);
        assert!(walk_parent_chain_from_handle(pid, child.as_handle(), 8).is_none());
        let mut unavailable = imp::ProcessSnapshot::from_entries(None);
        assert!(matches!(
            imp::step_parent_from_snapshot(pid, u64::MAX, &mut unavailable),
            StepResult::AccessDenied
        ));
        let mut live_snap = imp::ProcessSnapshot::default();
        let rev = imp::step_parent(pid, cst - 1, &mut live_snap);
        let gone = imp::step_parent(pid, cst, &mut live_snap);
        assert!(matches!((rev, gone), (Incomplete, Gone)));
        assert!(matches!(
            imp::step_parent_from_snapshot(pid, u64::MAX, &mut live_snap),
            StepResult::Incomplete
        ));

        // Closing the child handle via `wait` + `drop` finishes cleanup; the
        // process remains reported non-existent and never live.
        child.wait().expect("wait");
        drop(child);
        assert_eq!(process_exists(pid), Some(false));
        assert_ne!(process_is_zombie(pid), Some(false));

        let run = |ppid, d, f: fn(u32, u64) -> StepResult| walk_with_stepper(10, 500, ppid, d, f);
        let pc = |chain, stop| ParentChain { chain, stop };
        assert_eq!(run(20, 4, |_, _| Live(600, 0)).stop, S::Incomplete);
        assert_eq!(run(20, 4, |_, _| Live(0, 0)).stop, S::Incomplete);
        assert_eq!(run(0, 4, |_, _| panic!("no step")).stop, S::Root);
        assert_eq!(run(10, 4, |_, _| panic!("no step")).stop, S::Root);
        assert_eq!(run(20, 4, |_, _| AccessDenied).stop, S::AccessDenied);
        assert_eq!(run(20, 4, |_, _| Gone), pc(vec![], S::ParentGone));
        assert_eq!(live_process_start_time(me), Some(me_st));
        assert_eq!(live_process_start_time(0x7fff_fff0), None);
        let descendant_cyc = |p, _| match p {
            20 => Live(400, 30),
            30 => Live(300, 20),
            _ => Incomplete,
        };
        assert_eq!(run(20, 4, descendant_cyc).stop, S::Incomplete);
        let root_descendant_cyc = |p, _| match p {
            20 => Live(400, 10),
            _ => Incomplete,
        };
        assert_eq!(run(20, 4, root_descendant_cyc).stop, S::Incomplete);
        let equal_cyc = |p, _| match p {
            20 => Live(400, 30),
            30 => Live(400, 20),
            _ => Incomplete,
        };
        assert_eq!(run(20, 4, equal_cyc).stop, S::Incomplete);
        assert_eq!(
            run(20, 1, |_, _| Live(400, 30)),
            pc(vec![(20, 400)], S::Incomplete)
        );
        // SAFETY: `GetCurrentProcess` pseudo-handle is valid for the process lifetime.
        let cur = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().cast()) };
        assert!(walk_parent_chain_from_handle(me.wrapping_add(4), cur, 4).is_none());
    }

    #[cfg(windows)]
    #[test]
    fn exited_parent_reversed_creation_time_is_incomplete() {
        use StepResult::{Gone as G, Incomplete as I, Live as L};
        let cls = |info| imp::classify_parent_info(info, 500);
        assert!(matches!((cls(None), cls(Some((0, 4, false)))), (I, I)));
        let (r1, r2) = (cls(Some((600, 4, false))), cls(Some((600, 4, true))));
        let (r3, r4) = (cls(Some((400, 4, false))), cls(Some((400, 4, true))));
        assert!(matches!((r1, r2, r3, r4), (I, I, G, L(400, 4))));
    }

    #[cfg(windows)]
    #[test]
    fn windows_system_process_info_fallback_and_current_walk() {
        use ParentChainStop as S;
        use imp::step_parent_from_snapshot as ss;
        use std::collections::HashMap;

        // Build two valid 96-byte entries plus one zero-thread exited entry.
        const ENTRY_SIZE: usize = 96;
        let write_entry =
            |buf: &mut [u8], next: u32, threads: u32, create: i64, pid: u64, ppid: u64| {
                buf[0..4].copy_from_slice(&next.to_ne_bytes());
                buf[4..8].copy_from_slice(&threads.to_ne_bytes());
                buf[0x20..0x28].copy_from_slice(&create.to_ne_bytes());
                #[cfg(target_pointer_width = "64")]
                {
                    buf[0x50..0x58].copy_from_slice(&pid.to_ne_bytes());
                    buf[0x58..0x60].copy_from_slice(&ppid.to_ne_bytes());
                }
                #[cfg(target_pointer_width = "32")]
                {
                    buf[0x44..0x48].copy_from_slice(&u32::try_from(pid).unwrap().to_ne_bytes());
                    buf[0x48..0x4C].copy_from_slice(&u32::try_from(ppid).unwrap().to_ne_bytes());
                }
            };

        let mut raw = vec![0u8; ENTRY_SIZE * 3];
        write_entry(&mut raw[0..ENTRY_SIZE], 96, 2, 1000, 200, 4);
        write_entry(&mut raw[ENTRY_SIZE..ENTRY_SIZE * 2], 96, 0, 900, 300, 4);
        write_entry(&mut raw[ENTRY_SIZE * 2..ENTRY_SIZE * 3], 0, 8, 500, 4, 0);

        let parsed = imp::parse_system_process_info(&raw).expect("valid buffer");
        assert_eq!(parsed.get(&200), Some(&(1000, 4, true)));
        assert_eq!(parsed.get(&4), Some(&(500, 0, true)));
        assert_eq!(parsed.get(&300), Some(&(900, 4, false)));

        // Reject truncated buffer, short stride, and out-of-bounds NextEntryOffset.
        assert!(imp::parse_system_process_info(&raw[..32]).is_none());
        let mut short_stride = vec![0u8; ENTRY_SIZE * 2];
        write_entry(&mut short_stride[0..ENTRY_SIZE], 16, 1, 1000, 200, 4);
        assert!(imp::parse_system_process_info(&short_stride).is_none());
        let mut oob = vec![0u8; ENTRY_SIZE];
        write_entry(&mut oob[0..ENTRY_SIZE], 256, 1, 1000, 200, 4);
        assert!(imp::parse_system_process_info(&oob).is_none());

        // Reject negative create_time and duplicate live PIDs fail-closed.
        let mut neg_time = vec![0u8; ENTRY_SIZE];
        write_entry(&mut neg_time[0..ENTRY_SIZE], 0, 1, -1, 200, 4);
        assert!(imp::parse_system_process_info(&neg_time).is_none());
        let mut dup_pid = vec![0u8; ENTRY_SIZE * 2];
        write_entry(&mut dup_pid[0..ENTRY_SIZE], 96, 1, 1000, 200, 4);
        write_entry(&mut dup_pid[ENTRY_SIZE..ENTRY_SIZE * 2], 0, 1, 1001, 200, 4);
        assert!(imp::parse_system_process_info(&dup_pid).is_none());

        let mut snap = imp::ProcessSnapshot::from_entries(Some(parsed));
        let walked = walk_with_stepper(500, 1500, 200, 8, |p, cs| {
            imp::step_parent_from_snapshot(p, cs, &mut snap)
        });
        assert_eq!(walked.chain, vec![(200, 1000), (4, 500)]);
        assert_eq!(walked.stop, S::Root);
        assert!(matches!(ss(300, 1500, &mut snap), StepResult::Gone));
        assert!(matches!(ss(300, 800, &mut snap), StepResult::Incomplete));

        let mut reused_snap =
            imp::ProcessSnapshot::from_entries(Some(HashMap::from([(200, (2000, 4, true))])));
        let reused = walk_with_stepper(500, 1500, 200, 8, |p, cs| {
            imp::step_parent_from_snapshot(p, cs, &mut reused_snap)
        });
        assert_eq!(reused.stop, S::Incomplete);

        let mut missing_snap = imp::ProcessSnapshot::from_entries(Some(HashMap::new()));
        let missing = walk_with_stepper(500, 1500, 200, 8, |p, cs| {
            imp::step_parent_from_snapshot(p, cs, &mut missing_snap)
        });
        assert_eq!(missing.stop, S::Incomplete);

        let mut failed_snap = imp::ProcessSnapshot::from_entries(None);
        let failed = walk_with_stepper(500, 1500, 200, 8, |p, cs| {
            imp::step_parent_from_snapshot(p, cs, &mut failed_snap)
        });
        assert_eq!(failed.stop, S::AccessDenied);

        // Live query includes this process with matching creation time.
        let me = std::process::id();
        let me_start = process_start_time(me).expect("own start time");
        let live_entries = imp::query_system_process_info().expect("live system process info");
        let (snap_start, _, snap_alive) = live_entries.get(&me).copied().expect("own entry");
        assert_eq!((snap_start, snap_alive), (me_start, true));

        // Live walk of the current process reaches Root or ParentGone.
        let (walk_start, chain) = walk_parent_chain_current(64).expect("walk current");
        assert_eq!(walk_start, me_start);
        assert!(
            matches!(chain.stop, S::Root | S::ParentGone),
            "unexpected stop: {:?}",
            chain.stop
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_short_lived_parent_grandchild_reports_parent_gone() {
        use std::io::{BufRead as _, BufReader, Read as _, Write as _};
        use std::os::windows::io::{
            AsHandle as _, AsRawHandle as _, FromRawHandle as _, OwnedHandle,
        };
        use std::os::windows::process::CommandExt as _;
        use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, TerminateProcess, WaitForSingleObject,
        };
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PHASE: &str = "FLEET_PROC_GRANDCHILD_HELPER";
        const TEST_NAME: &str =
            "identity::tests::windows_short_lived_parent_grandchild_reports_parent_gone";

        match std::env::var(PHASE).as_deref() {
            Ok("grandchild") => {
                let mut buf = Vec::new();
                let _ = std::io::stdin().read_to_end(&mut buf);
                std::process::exit(0);
            }
            Ok("parent") => {
                let gc = std::process::Command::new(std::env::current_exe().expect("current_exe"))
                    .args(["--exact", TEST_NAME, "--nocapture"])
                    .env(PHASE, "grandchild")
                    .stdin(std::process::Stdio::inherit())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .creation_flags(CREATE_NO_WINDOW)
                    .spawn()
                    .expect("spawn grandchild");
                let mut out = std::io::stdout().lock();
                writeln!(out, "\nGC_PID={}", gc.id()).expect("write grandchild pid");
                out.flush().expect("flush");
                std::process::exit(0);
            }
            _ => {}
        }

        let mut parent = std::process::Command::new(std::env::current_exe().expect("current_exe"))
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env(PHASE, "parent")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .expect("spawn intermediate parent");

        let parent_stdin = parent.stdin.take().expect("parent stdin");
        let parent_stdout = parent.stdout.take().expect("parent stdout");
        let gc_pid: u32 = BufReader::new(parent_stdout)
            .lines()
            .map_while(Result::ok)
            .find_map(|line| {
                line.strip_prefix("GC_PID=")
                    .and_then(|s| s.trim().parse().ok())
            })
            .expect("read grandchild pid");

        let status = parent.wait().expect("wait parent");
        assert!(status.success());
        drop(parent);

        // SAFETY: `OpenProcess` returns null or an owned process handle for `gc_pid`.
        let raw_gc = unsafe {
            OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE | 0x0001,
                0,
                gc_pid,
            )
        };
        assert!(!raw_gc.is_null(), "open live grandchild");
        // SAFETY: `raw_gc` is non-null and owned.
        let gc_handle = unsafe { OwnedHandle::from_raw_handle(raw_gc.cast()) };

        let (_, walked) =
            walk_parent_chain_from_handle(gc_pid, gc_handle.as_handle(), 16).expect("walk gc");
        assert_eq!(walked.chain, Vec::<(u32, u64)>::new());
        assert_eq!(walked.stop, ParentChainStop::ParentGone);

        drop(parent_stdin);
        // SAFETY: `gc_handle` is a valid process handle with `SYNCHRONIZE` and `PROCESS_TERMINATE`.
        let wait = unsafe { WaitForSingleObject(gc_handle.as_raw_handle().cast(), 5_000) };
        if wait != 0 {
            // SAFETY: Fallback termination if grandchild did not exit on stdin EOF.
            let _ = unsafe { TerminateProcess(gc_handle.as_raw_handle().cast(), 1) };
            // SAFETY: Waits for termination completion.
            let _ = unsafe { WaitForSingleObject(gc_handle.as_raw_handle().cast(), 5_000) };
        }
    }
}
