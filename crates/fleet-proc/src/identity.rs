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
//!   1601-01-01 UTC). Parent pids come from `CreateToolhelp32Snapshot` with a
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
/// On Windows this takes a `CreateToolhelp32Snapshot` and enforces
/// `creation_time(parent) <= creation_time(child)` to prevent PID-reuse
/// misattribution. Prefer [`parent_pid_async`] inside async Tokio tasks.
#[must_use]
pub fn parent_pid(pid: u32) -> Option<u32> {
    imp::parent_pid(pid)
}

/// Async version of [`parent_pid`] that offloads blocking OS queries (such as
/// Windows `CreateToolhelp32Snapshot`) onto Tokio's blocking pool.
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
#[cfg(not(windows))]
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
            .and_then(|info| {
                info.pbi_start_tvsec
                    .checked_mul(1_000_000)?
                    .checked_add(info.pbi_start_tvusec)
            })
            .or_else(|| {
                let pid = libc::pid_t::try_from(pid).ok()?;
                start_time_from_kinfo(&kinfo_proc_bytes(pid)?)
            })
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
    use std::mem::size_of;
    use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};

    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER, GetLastError, INVALID_HANDLE_VALUE,
        STILL_ACTIVE, WAIT_OBJECT_0, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
        TH32CS_SNAPPROCESS,
    };
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
    };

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

    pub(super) fn start_time(pid: u32) -> Option<u64> {
        let handle = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION).ok()?;
        crate::win_job::process_creation_time(handle.as_handle()).ok()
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

    #[derive(Debug, Clone, Copy)]
    pub(super) struct SnapshotEntry {
        pub(super) ppid: u32,
        pub(super) child_start: u64,
    }

    pub(super) fn capture_parent_map() -> Option<std::collections::HashMap<u32, SnapshotEntry>> {
        // SAFETY: `CreateToolhelp32Snapshot` takes integer flags and returns
        // either `INVALID_HANDLE_VALUE` or a fresh owned snapshot handle.
        let raw_snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        if raw_snap == INVALID_HANDLE_VALUE {
            return None;
        }
        // SAFETY: `raw_snap` is a valid owned handle returned by Toolhelp32.
        let snap = unsafe { OwnedHandle::from_raw_handle(raw_snap.cast()) };

        let mut entry = PROCESSENTRY32W {
            dwSize: u32::try_from(size_of::<PROCESSENTRY32W>()).ok()?,
            ..Default::default()
        };
        let mut raw_edges = Vec::new();
        // SAFETY: `snap` is a valid Toolhelp32 handle and `entry.dwSize` is set
        // to `size_of::<PROCESSENTRY32W>()`.
        let mut ok = unsafe { Process32FirstW(snap.as_raw_handle().cast(), &raw mut entry) };
        while ok != 0 {
            if entry.th32ProcessID != 0 {
                raw_edges.push((entry.th32ProcessID, entry.th32ParentProcessID));
            }
            // SAFETY: `snap` and `entry` remain valid for the iteration.
            ok = unsafe { Process32NextW(snap.as_raw_handle().cast(), &raw mut entry) };
        }
        drop(snap);

        let mut entries = std::collections::HashMap::with_capacity(raw_edges.len());
        for (pid, ppid) in raw_edges {
            // Fail closed: omit any process whose creation time cannot be
            // captured at snapshot time so lookups never validate against a
            // post-capture incarnation.
            if let Some(child_start) = start_time(pid) {
                entries.insert(pid, SnapshotEntry { ppid, child_start });
            }
        }
        Some(entries)
    }

    pub(super) fn verify_parent_step(
        pid: u32,
        ppid: u32,
        child_start: u64,
        expected_parent_start: Option<u64>,
    ) -> Result<u32, super::ParentChainStop> {
        use super::ParentChainStop::{Incomplete, ParentGone, Root};
        if start_time(pid) != Some(child_start) {
            return Err(Incomplete);
        }
        if ppid == 0 || ppid == pid {
            return Err(Root);
        }
        let handle = match open_process(ppid, PROCESS_QUERY_LIMITED_INFORMATION) {
            Ok(h) => h,
            Err(ERROR_ACCESS_DENIED) => {
                return Err(if start_time(pid) == Some(child_start) {
                    Root
                } else {
                    Incomplete
                });
            }
            Err(ERROR_INVALID_PARAMETER) => {
                return Err(ParentGone {
                    oldest_start: child_start,
                });
            }
            Err(_) => return Err(Incomplete),
        };
        let Ok(parent_start) = crate::win_job::process_creation_time(handle.as_handle()) else {
            return Err(Incomplete);
        };
        if parent_start > child_start {
            return Err(ParentGone {
                oldest_start: child_start,
            });
        }
        // A terminated parent whose kernel handle is still held open (e.g. login
        // launcher) succeeds `OpenProcess` but is absent from Toolhelp32; check
        // exit code on the already-open handle without a second PID lookup.
        let mut exit_code = 0u32;
        // SAFETY: `handle` was opened with `PROCESS_QUERY_LIMITED_INFORMATION`.
        if unsafe { GetExitCodeProcess(handle.as_raw_handle().cast(), &raw mut exit_code) } != 0
            && exit_code != u32::from_ne_bytes(STILL_ACTIVE.to_ne_bytes())
        {
            return Err(ParentGone {
                oldest_start: child_start,
            });
        }
        if expected_parent_start.is_some_and(|expected| parent_start != expected)
            || start_time(pid) != Some(child_start)
            || start_time(ppid) != Some(parent_start)
        {
            return Err(Incomplete);
        }
        Ok(ppid)
    }

    pub(super) fn parent_pid(pid: u32) -> Option<u32> {
        let child_start = start_time(pid)?;
        // SAFETY: `CreateToolhelp32Snapshot` takes integer flags and returns
        // either `INVALID_HANDLE_VALUE` or a fresh owned snapshot handle.
        let raw_snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        if raw_snap == INVALID_HANDLE_VALUE {
            return None;
        }
        // SAFETY: `raw_snap` is a valid owned handle returned by Toolhelp32.
        let snap = unsafe { OwnedHandle::from_raw_handle(raw_snap.cast()) };

        let mut entry = PROCESSENTRY32W {
            dwSize: u32::try_from(size_of::<PROCESSENTRY32W>()).ok()?,
            ..Default::default()
        };
        // SAFETY: `snap` is a valid Toolhelp32 handle and `entry.dwSize` is set
        // to `size_of::<PROCESSENTRY32W>()`.
        let mut ok = unsafe { Process32FirstW(snap.as_raw_handle().cast(), &raw mut entry) };
        let mut found_ppid = None;
        while ok != 0 {
            if entry.th32ProcessID == pid {
                found_ppid = Some(entry.th32ParentProcessID);
                break;
            }
            // SAFETY: `snap` and `entry` remain valid for the iteration.
            ok = unsafe { Process32NextW(snap.as_raw_handle().cast(), &raw mut entry) };
        }
        verify_parent_step(pid, found_ppid?, child_start, None).ok()
    }
}

/// How a [`ProcessSnapshot::parent_chain_with_status`] walk terminated.
#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentChainStop {
    /// Reached a verified kernel root or higher-privileged/other-user ancestor.
    Root,
    /// Reached a verified ancestor whose parent exited or had its PID reused.
    ParentGone {
        /// Win32 creation `FILETIME` of the oldest verified ancestor reached.
        oldest_start: u64,
    },
    /// Stopped early due to missing snapshot entry, identity mismatch, cycle,
    /// or reaching `max_depth`.
    Incomplete,
}

/// Result of walking a process's verified ancestors in a [`ProcessSnapshot`].
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentChain {
    /// Verified ancestor PIDs starting from the immediate parent.
    pub chain: Vec<u32>,
    /// Why the walk terminated.
    pub stop: ParentChainStop,
}

/// Reusable single-snapshot Windows process table for ancestor walks.
#[cfg(windows)]
#[derive(Debug)]
pub struct ProcessSnapshot {
    entries: std::collections::HashMap<u32, imp::SnapshotEntry>,
}

#[cfg(windows)]
impl ProcessSnapshot {
    /// Captures a single Toolhelp32 process snapshot synchronously.
    #[must_use]
    pub fn capture() -> Option<Self> {
        Some(Self {
            entries: imp::capture_parent_map()?,
        })
    }

    /// Captures a single Toolhelp32 process snapshot on Tokio's blocking pool.
    pub async fn capture_async() -> Option<Self> {
        tokio::task::spawn_blocking(Self::capture)
            .await
            .ok()
            .flatten()
    }

    /// Returns the verified parent PID of `pid` from this snapshot.
    #[must_use]
    pub fn parent_pid(&self, pid: u32) -> Option<u32> {
        let entry = self.entries.get(&pid)?;
        let expected_parent_start = self.entries.get(&entry.ppid).map(|p| p.child_start);
        imp::verify_parent_step(pid, entry.ppid, entry.child_start, expected_parent_start).ok()
    }

    /// Walks up to `max_depth` verified ancestors of `pid` using this single
    /// snapshot, reporting whether the walk reached a verified stop condition.
    #[must_use]
    pub fn parent_chain_with_status(&self, pid: u32, max_depth: usize) -> ParentChain {
        let mut chain = Vec::new();
        let mut current = pid;
        for _ in 0..max_depth {
            let Some(entry) = self.entries.get(&current) else {
                return ParentChain {
                    chain,
                    stop: ParentChainStop::Incomplete,
                };
            };
            let expected = self.entries.get(&entry.ppid).map(|p| p.child_start);
            match imp::verify_parent_step(current, entry.ppid, entry.child_start, expected) {
                Ok(parent) if parent != pid && !chain.contains(&parent) => {
                    chain.push(parent);
                    if self.entries.contains_key(&parent) {
                        current = parent;
                    } else {
                        return ParentChain {
                            chain,
                            stop: ParentChainStop::Incomplete,
                        };
                    }
                }
                Ok(_) => {
                    return ParentChain {
                        chain,
                        stop: ParentChainStop::Incomplete,
                    };
                }
                Err(stop) => return ParentChain { chain, stop },
            }
        }
        ParentChain {
            chain,
            stop: ParentChainStop::Incomplete,
        }
    }

    /// Walks up to `max_depth` verified ancestors of `pid` using this single
    /// snapshot, stopping on an unverified hop or cycle.
    #[must_use]
    pub fn parent_chain(&self, pid: u32, max_depth: usize) -> Vec<u32> {
        self.parent_chain_with_status(pid, max_depth).chain
    }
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
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PHASE: &str = "FLEET_PROC_IDENTITY_HELPER";

        if std::env::var(PHASE).as_deref() == Ok("wait-eof") {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf);
            return;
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

        let snap = ProcessSnapshot::capture_async()
            .await
            .expect("capture single snapshot");
        assert_eq!(snap.parent_pid(pid), Some(me));
        assert_eq!(snap.parent_chain(pid, 8).first().copied(), Some(me));

        // Close stdin so the child exits while `child` still holds its OS
        // process handle (Windows equivalent of an unreaped exited process).
        drop(child.stdin.take());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while process_is_zombie(pid) == Some(false) && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(process_is_zombie(pid), Some(true));
        assert_eq!(process_exists(pid), Some(false));

        // Closing the child handle via `wait` + `drop` finishes cleanup; the
        // process remains reported non-existent and never live.
        child.wait().expect("wait");
        drop(child);
        assert_eq!(process_exists(pid), Some(false));
        assert_ne!(process_is_zombie(pid), Some(false));
    }

    #[cfg(windows)]
    #[test]
    fn process_snapshot_rejects_mismatched_captured_start_times() {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PHASE: &str = "FLEET_PROC_SNAPSHOT_STALE_HELPER";

        if std::env::var(PHASE).as_deref() == Ok("wait-eof") {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf);
            return;
        }

        let me = std::process::id();
        let mut child = std::process::Command::new(std::env::current_exe().expect("current_exe"))
            .args([
                "--exact",
                "identity::tests::process_snapshot_rejects_mismatched_captured_start_times",
            ])
            .env(PHASE, "wait-eof")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .expect("spawn child");
        let pid = child.id();

        let snap = ProcessSnapshot::capture().expect("capture snapshot");
        assert_eq!(snap.parent_pid(pid), Some(me));
        assert_eq!(snap.parent_chain(pid, 4).first().copied(), Some(me));

        // Simulate child PID reuse between snapshot capture and lookup: the
        // snapshot holds an earlier creation time for `pid` than the live
        // process now occupying `pid`.
        let mut stale_child_snap = ProcessSnapshot {
            entries: snap.entries.clone(),
        };
        let child_entry = stale_child_snap
            .entries
            .get_mut(&pid)
            .expect("child entry present in snapshot");
        child_entry.child_start = child_entry.child_start.saturating_sub(1);
        assert_eq!(stale_child_snap.parent_pid(pid), None);
        assert_eq!(stale_child_snap.parent_chain(pid, 4), Vec::<u32>::new());

        // Simulate parent PID reuse between snapshot capture and lookup: the
        // snapshot holds a stale creation time for `me`.
        let mut stale_parent_snap = ProcessSnapshot {
            entries: snap.entries,
        };
        let parent_entry = stale_parent_snap
            .entries
            .get_mut(&me)
            .expect("parent entry present in snapshot");
        parent_entry.child_start = parent_entry.child_start.saturating_sub(1);
        assert_eq!(stale_parent_snap.parent_pid(pid), None);
        assert_eq!(stale_parent_snap.parent_chain(pid, 4), Vec::<u32>::new());

        drop(child.stdin.take());
        child.wait().expect("wait child");
    }
}
