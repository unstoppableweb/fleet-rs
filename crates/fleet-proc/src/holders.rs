//! Processes whose working directory or executable is inside a worktree.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::collections::HashSet;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::io;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::path::{Component, Path, PathBuf};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::time::{Duration, Instant};

#[cfg(windows)]
use crate::error::HolderProcess;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use crate::error::ProcError;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::identity::{self, StartTime};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::sys::{self, Sig};

#[cfg(any(target_os = "linux", target_os = "macos"))]
const TERM_GRACE: Duration = Duration::from_secs(2);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const TERM_POLL_INTERVAL: Duration = Duration::from_millis(50);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const KILL_EXIT_GRACE: Duration = Duration::from_millis(500);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const KILL_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Debug, Clone, Copy)]
struct ProcessIdentity {
    pid: u32,
    start_time: StartTime,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn identity_matches(captured: StartTime, current: Option<StartTime>) -> bool {
    current == Some(captured)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn path_is_inside_checkout(path: &Path, checkout: &Path) -> bool {
    path.starts_with(checkout)
}

#[cfg(any(target_os = "linux", all(test, target_os = "macos")))]
fn process_read<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ESRCH) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn canonicalize_path_or_missing_tail(path: &Path) -> io::Result<PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(path) => Ok(path),
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            if !path.is_absolute()
                || path
                    .components()
                    .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
            {
                return Err(source);
            }

            let mut missing = Vec::<std::ffi::OsString>::new();
            let mut probe = path;
            loop {
                match std::fs::canonicalize(probe) {
                    Ok(mut canonical) => {
                        for component in missing.iter().rev() {
                            canonical.push(component);
                        }
                        return Ok(canonical);
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        match std::fs::symlink_metadata(probe) {
                            Ok(_) => return Err(error),
                            Err(metadata_error)
                                if metadata_error.kind() == io::ErrorKind::NotFound => {}
                            Err(metadata_error) => return Err(metadata_error),
                        }
                        let Some(component) = probe.file_name() else {
                            return Err(error);
                        };
                        missing.push(component.to_os_string());
                        let Some(parent) = probe.parent() else {
                            return Err(error);
                        };
                        if parent == probe {
                            return Err(error);
                        }
                        probe = parent;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Err(source) => Err(source),
    }
}

/// Check for or stop same-user processes whose cwd or executable is inside `path`.
///
/// The caller's process, its verified ancestors, and on Unix its process group
/// are excluded. On Unix, paths are canonicalized before component-wise
/// comparison, and matching processes receive SIGTERM, up to two seconds to
/// exit, then SIGKILL, returning [`ProcError::HoldersRemain`] if any remain.
/// On Windows, this function detects same-user processes holding `path` by
/// 128-bit directory file identity without terminating them (Windows processes
/// may hold unrelated console or desktop state), returning
/// [`ProcError::HoldersDetected`] with each holder's process ID and executable
/// image name (Fleet-owned children inside Job Objects are stopped through
/// their Job Object). The call fails if enumeration or ancestor verification
/// fails.
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
pub async fn sweep(path: &Path) -> crate::Result<()> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || sweep_blocking(&path))
        .await
        .map_err(|error| ProcError::Io {
            context: "joining worktree holder sweep",
            source: io::Error::other(error),
        })?
}

/// The holder sweep requires process enumeration and start-time identities.
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
#[expect(
    clippy::unused_async,
    reason = "matches the Unix async signature while non-Unix holder sweeps are unimplemented"
)]
pub async fn sweep(_path: &std::path::Path) -> crate::Result<()> {
    Err(crate::ProcError::Unsupported("worktree holder sweep"))
}

#[cfg(windows)]
fn sweep_blocking(path: &Path) -> crate::Result<()> {
    let checkout_id = platform::checkout_file_id(path)?;
    let excluded = platform::excluded_pids()?;
    let current_identity = platform::current_token_identity()?;
    sweep_windows_with(|| platform::scan_holders(checkout_id, &excluded, &current_identity))
}

#[cfg(windows)]
fn sweep_windows_with(
    mut scan: impl FnMut() -> crate::Result<Vec<HolderProcess>>,
) -> crate::Result<()> {
    let mut holders = scan()?;
    if !holders.is_empty() {
        holders.sort_by(|a, b| {
            a.pid
                .cmp(&b.pid)
                .then_with(|| a.image.is_none().cmp(&b.image.is_none()))
                .then_with(|| a.image.cmp(&b.image))
        });
        holders.dedup_by_key(|holder| holder.pid);
        return Err(ProcError::HoldersDetected { holders });
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn sweep_blocking(path: &Path) -> crate::Result<()> {
    let checkout = std::fs::canonicalize(path).map_err(|source| ProcError::Io {
        context: "canonicalizing worktree checkout",
        source: io::Error::new(source.kind(), format!("{}: {source}", path.display())),
    })?;
    let excluded = ancestor_pids()?;

    let initial = platform::holders(&checkout, &excluded)?;
    for process in &initial {
        signal_if_same(process, Sig::Term)?;
    }

    // A fresh scan catches holders that survived TERM as well as processes
    // that began holding the checkout while the grace period was running.
    let survivors = if initial.is_empty() {
        platform::holders(&checkout, &excluded)?
    } else {
        poll_holders(&checkout, &excluded, TERM_GRACE, TERM_POLL_INTERVAL)?
    };
    for process in &survivors {
        signal_if_same(process, Sig::Kill)?;
    }

    let remaining = if survivors.is_empty() {
        platform::holders(&checkout, &excluded)?
    } else {
        poll_holders(&checkout, &excluded, KILL_EXIT_GRACE, KILL_POLL_INTERVAL)?
    };
    if !remaining.is_empty() {
        let mut pids: Vec<_> = remaining.into_iter().map(|process| process.pid).collect();
        pids.sort_unstable();
        pids.dedup();
        return Err(ProcError::HoldersRemain { pids });
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn poll_holders(
    checkout: &Path,
    excluded: &HashSet<u32>,
    grace: Duration,
    interval: Duration,
) -> crate::Result<Vec<ProcessIdentity>> {
    let deadline = Instant::now() + grace;
    loop {
        let holders = platform::holders(checkout, excluded)?;
        if holders.is_empty() {
            return Ok(holders);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(holders);
        }
        std::thread::sleep(interval.min(remaining));
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn signal_if_same(process: &ProcessIdentity, signal: Sig) -> crate::Result<()> {
    if identity_matches(
        process.start_time,
        identity::process_start_time(process.pid),
    ) {
        sys::kill_pid(process.pid, signal)?;
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn ancestor_pids() -> crate::Result<HashSet<u32>> {
    let mut ancestors = HashSet::new();
    let mut pid = std::process::id();
    loop {
        if !ancestors.insert(pid) {
            break;
        }
        if pid <= 1 {
            break;
        }
        let Some(parent) = platform::parent_pid(pid)? else {
            break;
        };
        if parent == 0 {
            break;
        }
        pid = parent;
    }
    Ok(ancestors)
}

#[cfg(target_os = "linux")]
mod platform {
    use std::collections::HashSet;
    use std::fs;
    use std::io;
    use std::path::{Path, PathBuf};

    use crate::error::{ProcError, Result};
    use crate::identity::{self, StartTime};
    use crate::sys;

    use super::{ProcessIdentity, canonicalize_path_or_missing_tail, process_read};

    #[derive(Debug, Clone, Copy)]
    struct ProcStat {
        state: u8,
        parent_pid: u32,
        process_group: u32,
        start_time: StartTime,
    }

    fn process_stat(
        pid: u32,
        read_to_string: impl FnOnce(&str) -> io::Result<String>,
    ) -> Result<Option<ProcStat>> {
        let path = format!("/proc/{pid}/stat");
        let Some(contents) = process_read(read_to_string(&path))
            .map_err(|source| process_error(pid, "reading stat", &source))?
        else {
            return Ok(None);
        };
        parse_stat(&contents)
            .map(Some)
            .ok_or_else(|| invalid_process_data(pid, "malformed /proc stat"))
    }

    fn parse_stat(stat: &str) -> Option<ProcStat> {
        let rest = &stat[stat.rfind(')')? + 1..];
        let mut fields = rest.split_ascii_whitespace();
        let state = *fields.next()?.as_bytes().first()?;
        let parent_pid = fields.next()?.parse().ok()?;
        let process_group = fields.next()?.parse().ok()?;
        let start_time = fields.nth(16)?.parse().ok()?;
        Some(ProcStat {
            state,
            parent_pid,
            process_group,
            start_time,
        })
    }

    fn process_uids(
        pid: u32,
        read_to_string: impl FnOnce(&str) -> io::Result<String>,
    ) -> Result<Option<(u32, u32)>> {
        let path = format!("/proc/{pid}/status");
        let Some(contents) = process_read(read_to_string(&path))
            .map_err(|source| process_error(pid, "reading status", &source))?
        else {
            return Ok(None);
        };
        let Some(line) = contents.lines().find(|line| line.starts_with("Uid:")) else {
            return Err(invalid_process_data(pid, "missing Uid in /proc status"));
        };
        let mut ids = line[4..].split_ascii_whitespace();
        let real = ids
            .next()
            .and_then(|uid| uid.parse().ok())
            .ok_or_else(|| invalid_process_data(pid, "invalid real uid in /proc status"))?;
        let effective = ids
            .next()
            .and_then(|uid| uid.parse().ok())
            .ok_or_else(|| invalid_process_data(pid, "invalid effective uid in /proc status"))?;
        Ok(Some((real, effective)))
    }

    fn process_path(
        pid: u32,
        name: &str,
        read_link: impl FnOnce(&str) -> io::Result<PathBuf>,
    ) -> Result<Option<PathBuf>> {
        let link_path = format!("/proc/{pid}/{name}");
        let read = read_link(&link_path);
        if let Err(error) = &read {
            // A same-uid process that is not dumpable (ssh-agent, a setuid
            // program's child, `prctl(PR_SET_DUMPABLE, 0)`) hides these
            // links even from its owner. Its location cannot be known, so it
            // is not a holder we can find; refusing would make every reuse
            // on such a machine fail.
            if error.kind() == io::ErrorKind::PermissionDenied {
                tracing::debug!(
                    pid,
                    link = name,
                    "process location is not readable; skipped"
                );
                return Ok(None);
            }
        }
        // A vanished process or a kernel thread may have no cwd/exe link.
        let Some(target) = process_read(read)
            .map_err(|source| process_error(pid, "reading process path", &source))?
        else {
            return Ok(None);
        };
        canonicalize_path_or_missing_tail(&target)
            .map(Some)
            .map_err(|source| process_error(pid, "canonicalizing process path", &source))
    }

    pub(super) fn parent_pid(pid: u32) -> Result<Option<u32>> {
        Ok(process_stat(pid, |path| fs::read_to_string(path))?.map(|stat| stat.parent_pid))
    }

    pub(super) fn holders(
        checkout: &Path,
        excluded: &HashSet<u32>,
    ) -> Result<Vec<ProcessIdentity>> {
        let own_uid = rustix::process::getuid().as_raw();
        let own_euid = rustix::process::geteuid().as_raw();
        let entries = fs::read_dir("/proc").map_err(|source| ProcError::Io {
            context: "enumerating /proc processes",
            source,
        })?;
        let mut holders = Vec::new();

        for entry in entries {
            let entry = entry.map_err(|source| ProcError::Io {
                context: "reading /proc process entry",
                source,
            })?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse().ok())
            else {
                continue;
            };
            if excluded.contains(&pid) {
                continue;
            }

            let Some((real_uid, effective_uid)) =
                process_uids(pid, |path| fs::read_to_string(path))?
            else {
                continue;
            };
            if real_uid != own_uid || effective_uid != own_euid {
                continue;
            }

            let Some(stat) = process_stat(pid, |path| fs::read_to_string(path))? else {
                continue;
            };
            if matches!(stat.state, b'Z' | b'X') || sys::is_own_group(stat.process_group) {
                continue;
            }

            let paths = (|| {
                let cwd = process_path(pid, "cwd", |path| fs::read_link(path))?;
                let executable = process_path(pid, "exe", |path| fs::read_link(path))?;
                Ok((cwd, executable))
            })();
            if identity::process_start_time(pid) != Some(stat.start_time) {
                continue;
            }
            let (cwd, executable) = paths?;
            let holds_checkout = cwd
                .as_deref()
                .is_some_and(|path| super::path_is_inside_checkout(path, checkout))
                || executable
                    .as_deref()
                    .is_some_and(|path| super::path_is_inside_checkout(path, checkout));
            if holds_checkout {
                holders.push(ProcessIdentity {
                    pid,
                    start_time: stat.start_time,
                });
            }
        }
        Ok(holders)
    }

    fn process_error(pid: u32, operation: &str, source: &io::Error) -> ProcError {
        ProcError::Io {
            context: "enumerating /proc process holders",
            source: io::Error::new(source.kind(), format!("pid {pid}: {operation}: {source}")),
        }
    }

    fn invalid_process_data(pid: u32, message: &str) -> ProcError {
        process_error(
            pid,
            message,
            &io::Error::new(io::ErrorKind::InvalidData, message),
        )
    }

    #[cfg(all(test, target_os = "linux"))]
    mod tests {
        use super::{process_path, process_stat, process_uids};
        use std::io;

        const LISTED_PID: u32 = 123;

        #[test]
        fn linux_pid_readers_skip_enoent_and_esrch_but_report_eio() {
            // ENOENT on status models a PID that vanished after /proc readdir.
            for (name, errno) in [("ENOENT", libc::ENOENT), ("ESRCH", libc::ESRCH)] {
                let stat = process_stat(LISTED_PID, |_| Err(io::Error::from_raw_os_error(errno)));
                assert!(matches!(stat, Ok(None)), "{name} stat read: {stat:?}");

                let uids = process_uids(LISTED_PID, |_| Err(io::Error::from_raw_os_error(errno)));
                assert!(matches!(uids, Ok(None)), "{name} status read: {uids:?}");

                let path = process_path(LISTED_PID, "cwd", |_| {
                    Err(io::Error::from_raw_os_error(errno))
                });
                assert!(matches!(path, Ok(None)), "{name} link read: {path:?}");
            }

            let stat = process_stat(LISTED_PID, |_| Err(io::Error::from_raw_os_error(libc::EIO)));
            assert!(stat.is_err(), "EIO stat read must fail");

            let uids = process_uids(LISTED_PID, |_| Err(io::Error::from_raw_os_error(libc::EIO)));
            assert!(uids.is_err(), "EIO status read must fail");

            let path = process_path(LISTED_PID, "cwd", |_| {
                Err(io::Error::from_raw_os_error(libc::EIO))
            });
            assert!(path.is_err(), "EIO link read must fail");

            let denied = process_path(LISTED_PID, "cwd", |_| {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            });
            assert!(matches!(denied, Ok(None)), "PermissionDenied stays skipped");
        }
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod process_read_tests {
    use super::process_read;
    use std::io;

    #[test]
    fn esrch_and_enoent_from_process_reads_skip_but_eio_fails() {
        for errno in [libc::ENOENT, libc::ESRCH] {
            let vanished = process_read::<()>(Err(io::Error::from_raw_os_error(errno)));
            assert!(matches!(vanished, Ok(None)), "errno {errno}: {vanished:?}");
        }

        let other_error = process_read::<()>(Err(io::Error::from_raw_os_error(libc::EIO)));
        assert!(other_error.is_err(), "EIO must remain an error");
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use std::collections::HashSet;
    use std::io;
    use std::mem::{MaybeUninit, size_of};
    use std::os::unix::ffi::OsStringExt;
    use std::path::{Path, PathBuf};

    use crate::error::{ProcError, Result};
    use crate::identity::{self, StartTime};
    use crate::sys;

    use super::{ProcessIdentity, canonicalize_path_or_missing_tail};

    /// `PROC_UID_ONLY` from `<sys/proc_info.h>`.
    const PROC_UID_ONLY: u32 = 4;

    #[expect(
        unsafe_code,
        reason = "proc_pidinfo is a libc syscall wrapper with no safe equivalent in rustix"
    )]
    fn process_info(pid: u32) -> io::Result<libc::proc_bsdinfo> {
        let pid = i32::try_from(pid).map_err(|_| io::Error::from_raw_os_error(libc::ESRCH))?;
        let size = i32::try_from(size_of::<libc::proc_bsdinfo>())
            .map_err(|_| io::Error::other("proc_bsdinfo size exceeds i32"))?;
        let mut info = MaybeUninit::<libc::proc_bsdinfo>::zeroed();
        // SAFETY: `info` is a zero-initialized writable C struct of `size`
        // bytes; `proc_pidinfo` writes at most that many bytes and retains no
        // pointer after the call.
        let written = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if written == size {
            // SAFETY: the buffer began zero-initialized and the syscall filled
            // the complete all-integer struct, as proven by `written == size`.
            return Ok(unsafe { info.assume_init() });
        }
        if written == 0 {
            return Err(io::Error::last_os_error());
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "short proc_pidinfo result",
        ))
    }

    pub(super) fn parent_pid(pid: u32) -> Result<Option<u32>> {
        match process_info(pid) {
            Ok(info) => Ok(Some(info.pbi_ppid)),
            Err(source) if source.raw_os_error() == Some(libc::ESRCH) => Ok(None),
            Err(source) if source.raw_os_error() == Some(libc::EPERM) => identity::parent_pid(pid)
                .map(Some)
                .ok_or_else(|| process_error(pid, "reading BSD process info", &source)),
            Err(source) => Err(process_error(pid, "reading BSD process info", &source)),
        }
    }

    pub(super) fn holders(
        checkout: &Path,
        excluded: &HashSet<u32>,
    ) -> Result<Vec<ProcessIdentity>> {
        let uid_pids = process_ids_by_uid(rustix::process::geteuid().as_raw())?;
        let pids = process_ids()?
            .into_iter()
            .filter(|pid| uid_pids.contains(pid) && !excluded.contains(pid));
        scan(
            checkout,
            pids,
            process_info,
            current_dir_path,
            executable_path,
        )
    }

    fn scan(
        checkout: &Path,
        pids: impl IntoIterator<Item = u32>,
        info_for: impl Fn(u32) -> io::Result<libc::proc_bsdinfo>,
        cwd_for: impl Fn(u32) -> Result<Option<PathBuf>>,
        executable_for: impl Fn(u32) -> Result<Option<PathBuf>>,
    ) -> Result<Vec<ProcessIdentity>> {
        let own_uid = rustix::process::getuid().as_raw();
        let own_euid = rustix::process::geteuid().as_raw();
        let mut holders = Vec::new();
        for pid in pids {
            let holds_checkout = || -> Result<bool> {
                let cwd = canonical_process_path(pid, "cwd", cwd_for(pid)?)?;
                let executable = canonical_process_path(pid, "executable", executable_for(pid)?)?;
                Ok([cwd, executable]
                    .iter()
                    .flatten()
                    .any(|path| super::path_is_inside_checkout(path, checkout)))
            };
            let info = match info_for(pid) {
                Ok(info) => info,
                Err(source) => {
                    if matches!(source.raw_os_error(), Some(libc::EPERM | libc::ESRCH))
                        && !holds_checkout()?
                    {
                        continue;
                    }
                    return Err(process_error(pid, "reading BSD process info", &source));
                }
            };
            if info.pbi_ruid != own_uid || info.pbi_uid != own_euid {
                continue;
            }
            if info.pbi_status == libc::SZOMB || sys::is_own_group(info.pbi_pgid) {
                continue;
            }
            let captured = start_time(&info)?;
            if !holds_checkout()? {
                continue;
            }
            let current = match info_for(pid) {
                Ok(info) => info,
                Err(source) if source.raw_os_error() == Some(libc::ESRCH) => continue,
                Err(source) => {
                    return Err(process_error(pid, "rechecking BSD process info", &source));
                }
            };
            if start_time(&current)? == captured {
                holders.push(ProcessIdentity {
                    pid,
                    start_time: captured,
                });
            }
        }
        Ok(holders)
    }

    #[expect(
        unsafe_code,
        reason = "proc_listallpids is a libc syscall wrapper with no safe equivalent in rustix"
    )]
    fn process_ids() -> Result<Vec<u32>> {
        for _ in 0..8 {
            // SAFETY: a null buffer with size zero requests only the process
            // count; no memory is read or written and no pointer is retained.
            let needed = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
            if needed < 0 {
                return Err(ProcError::Io {
                    context: "enumerating macOS processes",
                    source: io::Error::last_os_error(),
                });
            }
            let slots = usize::try_from(needed)
                .map_err(|_| invalid_data("invalid proc_listallpids count"))?
                .checked_add(32)
                .ok_or_else(|| invalid_data("process list size overflow"))?;
            let bytes = slots
                .checked_mul(size_of::<libc::pid_t>())
                .ok_or_else(|| invalid_data("process list byte size overflow"))?;
            let bytes_i32 = i32::try_from(bytes)
                .map_err(|_| invalid_data("process list exceeds proc_listallpids limit"))?;
            let mut pids = vec![0 as libc::pid_t; slots];
            // SAFETY: `pids` is a writable allocation of `slots` plain pid
            // integers; `bytes_i32` is its exact byte capacity, and the API
            // retains no pointer after returning.
            let written = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes_i32) };
            if written < 0 {
                return Err(ProcError::Io {
                    context: "enumerating macOS processes",
                    source: io::Error::last_os_error(),
                });
            }
            let count = usize::try_from(written)
                .map_err(|_| invalid_data("invalid proc_listallpids result"))?;
            if count < slots {
                return Ok(pids[..count]
                    .iter()
                    .filter_map(|pid| u32::try_from(*pid).ok())
                    .filter(|pid| *pid != 0)
                    .collect());
            }
        }
        Err(invalid_data("process list kept growing during enumeration"))
    }

    #[expect(
        unsafe_code,
        reason = "proc_listpids is a libc syscall wrapper with no safe equivalent in rustix"
    )]
    fn process_ids_by_uid(uid: u32) -> Result<HashSet<u32>> {
        let pid_size = size_of::<libc::pid_t>();
        for _ in 0..8 {
            // SAFETY: a null buffer with size zero asks only for the number of
            // bytes needed; no memory is read or written and no pointer is retained.
            let needed =
                unsafe { libc::proc_listpids(PROC_UID_ONLY, uid, std::ptr::null_mut(), 0) };
            if needed < 0 {
                return Err(ProcError::Io {
                    context: "enumerating same-uid macOS processes",
                    source: io::Error::last_os_error(),
                });
            }
            let needed = usize::try_from(needed)
                .map_err(|_| invalid_data("invalid same-uid proc_listpids count"))?;
            if needed == 0 || needed % pid_size != 0 {
                return Err(invalid_data("invalid same-uid proc_listpids byte count"));
            }
            let slots = (needed / pid_size)
                .checked_add(32)
                .ok_or_else(|| invalid_data("same-uid process list size overflow"))?;
            let bytes = slots
                .checked_mul(pid_size)
                .ok_or_else(|| invalid_data("same-uid process list byte size overflow"))?;
            let bytes_i32 = i32::try_from(bytes)
                .map_err(|_| invalid_data("same-uid process list exceeds proc_listpids limit"))?;
            let mut pids = vec![0 as libc::pid_t; slots];
            // SAFETY: `pids` is a writable allocation of `slots` plain pid
            // integers; `bytes_i32` is its exact byte capacity, and the API
            // retains no pointer after returning.
            let written = unsafe {
                libc::proc_listpids(PROC_UID_ONLY, uid, pids.as_mut_ptr().cast(), bytes_i32)
            };
            if written < 0 {
                return Err(ProcError::Io {
                    context: "enumerating same-uid macOS processes",
                    source: io::Error::last_os_error(),
                });
            }
            let written = usize::try_from(written)
                .map_err(|_| invalid_data("invalid same-uid proc_listpids result"))?;
            if written > bytes || written % pid_size != 0 {
                return Err(invalid_data("invalid same-uid proc_listpids byte count"));
            }
            let count = written / pid_size;
            if written < bytes {
                return Ok(pids[..count]
                    .iter()
                    .filter_map(|pid| u32::try_from(*pid).ok())
                    .filter(|pid| *pid != 0)
                    .collect());
            }
        }
        Err(invalid_data(
            "same-uid process list kept growing during enumeration",
        ))
    }

    #[expect(
        unsafe_code,
        reason = "PROC_PIDVNODEPATHINFO is a libc syscall wrapper with no safe equivalent in rustix"
    )]
    fn current_dir_path(pid: u32) -> Result<Option<PathBuf>> {
        let Ok(pid_raw) = i32::try_from(pid) else {
            return Ok(None);
        };
        let size = i32::try_from(size_of::<libc::proc_vnodepathinfo>())
            .map_err(|_| invalid_data("proc_vnodepathinfo size exceeds i32"))?;
        let mut info = MaybeUninit::<libc::proc_vnodepathinfo>::zeroed();
        // SAFETY: `info` is a zero-initialized writable C struct of `size`
        // bytes; `proc_pidinfo` writes at most that many bytes and retains no
        // pointer after the call.
        let written = unsafe {
            libc::proc_pidinfo(
                pid_raw,
                libc::PROC_PIDVNODEPATHINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if written == 0 {
            return path_error(pid, "reading process cwd", &io::Error::last_os_error());
        }
        if written != size {
            return Err(process_error(
                pid,
                "reading process cwd",
                &io::Error::new(io::ErrorKind::InvalidData, "short proc_pidinfo result"),
            ));
        }
        // SAFETY: the buffer began zero-initialized and the syscall filled the
        // complete all-integer struct, as proven by `written == size`.
        let info = unsafe { info.assume_init() };
        if info.pvi_cdir.vip_vi.vi_stat.vst_dev == 0 {
            return Ok(None);
        }
        Ok(vnode_path(&info.pvi_cdir.vip_path))
    }

    #[expect(
        unsafe_code,
        reason = "libproc executable path queries have no safe equivalent in rustix"
    )]
    fn executable_path(pid: u32) -> Result<Option<PathBuf>> {
        let Ok(pid_raw) = i32::try_from(pid) else {
            return Ok(None);
        };
        let capacity = usize::try_from(libc::PROC_PIDPATHINFO_MAXSIZE)
            .map_err(|_| invalid_data("invalid PROC_PIDPATHINFO_MAXSIZE"))?;
        let capacity_u32 = u32::try_from(capacity)
            .map_err(|_| invalid_data("PROC_PIDPATHINFO_MAXSIZE exceeds u32"))?;
        let mut buffer = vec![0_u8; capacity];
        // SAFETY: `buffer` is a writable allocation of `capacity` bytes; the
        // function receives that exact capacity and does not retain its pointer.
        let mut written =
            unsafe { libc::proc_pidpath(pid_raw, buffer.as_mut_ptr().cast(), capacity_u32) };
        if written <= 0 && io::Error::last_os_error().raw_os_error() == Some(libc::ENOENT) {
            // An app update can unlink a live executable. The first image's
            // mapped vnode still records its path when proc_pidpath cannot.
            // SAFETY: the same writable byte buffer and exact capacity are
            // passed to libproc; no pointer is retained after the call.
            written = unsafe {
                libc::proc_regionfilename(pid_raw, 0, buffer.as_mut_ptr().cast(), capacity_u32)
            };
        }
        if written <= 0 {
            return path_error(pid, "reading executable path", &io::Error::last_os_error());
        }
        let length =
            usize::try_from(written).map_err(|_| invalid_data("invalid proc_pidpath result"))?;
        if length > buffer.len() {
            return Err(process_error(
                pid,
                "reading executable path",
                &io::Error::new(io::ErrorKind::InvalidData, "proc_pidpath exceeded buffer"),
            ));
        }
        let bytes = buffer[..length]
            .iter()
            .copied()
            .take_while(|byte| *byte != 0)
            .collect();
        Ok(Some(PathBuf::from(std::ffi::OsString::from_vec(bytes))))
    }

    fn vnode_path(chunks: &[[libc::c_char; 32]; 32]) -> Option<PathBuf> {
        let bytes: Vec<u8> = chunks
            .iter()
            .flat_map(|chunk| chunk.iter().copied())
            .take_while(|byte| *byte != 0)
            .map(i8::cast_unsigned)
            .collect();
        (!bytes.is_empty()).then(|| PathBuf::from(std::ffi::OsString::from_vec(bytes)))
    }

    fn canonical_process_path(
        pid: u32,
        kind: &str,
        path: Option<PathBuf>,
    ) -> Result<Option<PathBuf>> {
        let Some(path) = path else {
            return Ok(None);
        };
        canonicalize_path_or_missing_tail(&path)
            .map(Some)
            .map_err(|source| process_error(pid, &format!("canonicalizing {kind} path"), &source))
    }

    fn path_error(pid: u32, operation: &str, source: &io::Error) -> Result<Option<PathBuf>> {
        match source.raw_os_error() {
            Some(libc::EPERM | libc::ESRCH) => Ok(None),
            _ => Err(process_error(pid, operation, source)),
        }
    }

    fn start_time(info: &libc::proc_bsdinfo) -> Result<StartTime> {
        info.pbi_start_tvsec
            .checked_mul(1_000_000)
            .and_then(|micros| micros.checked_add(info.pbi_start_tvusec))
            .ok_or_else(|| {
                process_error(
                    info.pbi_pid,
                    "reading process start time",
                    &io::Error::new(io::ErrorKind::InvalidData, "invalid BSD start time"),
                )
            })
    }

    fn process_error(pid: u32, operation: &str, source: &io::Error) -> ProcError {
        ProcError::Io {
            context: "enumerating macOS process holders",
            source: io::Error::new(source.kind(), format!("pid {pid}: {operation}: {source}")),
        }
    }

    fn invalid_data(message: &str) -> ProcError {
        ProcError::Io {
            context: "enumerating macOS processes",
            source: io::Error::new(io::ErrorKind::InvalidData, message),
        }
    }

    #[cfg(test)]
    mod probe_tests {
        use super::*;

        fn readable() -> libc::proc_bsdinfo {
            libc::proc_bsdinfo {
                pbi_status: 1,
                pbi_pid: 42,
                pbi_uid: rustix::process::geteuid().as_raw(),
                pbi_ruid: rustix::process::getuid().as_raw(),
                pbi_start_tvsec: 1,
                ..libc::proc_bsdinfo::default()
            }
        }

        fn with_neighbor(errno: i32) -> Result<Vec<ProcessIdentity>> {
            let dir = tempfile::tempdir().unwrap();
            let checkout: &Path = &dir.path().canonicalize().unwrap();
            scan(
                checkout,
                [41, 42],
                |pid| match pid {
                    41 => Err(io::Error::from_raw_os_error(errno)),
                    _ => Ok(readable()),
                },
                |pid| Ok((pid == 42).then(|| checkout.to_path_buf())),
                |_| Ok(Some(PathBuf::from("/"))),
            )
        }

        #[test]
        fn denied_pid_keeps_readable_holder() {
            let found =
                with_neighbor(libc::EPERM).expect("unrelated EPERM must not abort the scan");
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].pid, 42);
            assert_eq!(found[0].start_time, 1_000_000);
        }

        #[test]
        fn exited_pid_keeps_readable_holder() {
            let found = with_neighbor(libc::ESRCH).unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].pid, 42);
        }

        #[test]
        fn partial_evidence_and_unexpected_errors() {
            let dir = tempfile::tempdir().unwrap();
            let checkout: &Path = &dir.path().canonicalize().unwrap();
            let denied = |pid| path_error(pid, "path", &io::Error::from_raw_os_error(libc::EPERM));
            let inside = |_| Ok(Some(checkout.join("bin")));
            let info = |_| Ok(readable());
            for found in [
                scan(checkout, [42], info, denied, inside),
                scan(checkout, [42], info, inside, denied),
            ] {
                let found = found.unwrap();
                assert_eq!(found.len(), 1);
                assert_eq!(found[0].pid, 42);
            }
            for errno in [libc::EPERM, libc::ESRCH] {
                let no_info = |_| Err(io::Error::from_raw_os_error(errno));
                for blocked in [
                    scan(checkout, [41], no_info, denied, inside),
                    scan(checkout, [41], no_info, inside, denied),
                ] {
                    let error = blocked.unwrap_err().to_string();
                    assert!(error.contains("pid 41: reading BSD process info"));
                }
            }
            for errno in [libc::EIO, libc::ENOMEM] {
                assert!(with_neighbor(errno).is_err());
                let failed = |pid| path_error(pid, "path", &io::Error::from_raw_os_error(errno));
                assert!(scan(checkout, [42], info, failed, inside).is_err());
                assert!(scan(checkout, [42], info, inside, failed).is_err());
            }
        }
    }
}

#[cfg(windows)]
mod platform {
    use std::collections::HashSet;
    use std::ffi::{OsString, c_void};
    use std::io;
    use std::mem::{MaybeUninit, size_of};
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::windows::io::{
        AsHandle as _, AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle,
    };
    use std::path::{Path, PathBuf};
    use std::ptr;

    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_FILE_NOT_FOUND, ERROR_INSUFFICIENT_BUFFER, ERROR_INVALID_DATA,
        ERROR_INVALID_PARAMETER, ERROR_NO_MORE_FILES, ERROR_PATH_NOT_FOUND, GetLastError, HANDLE,
        INVALID_HANDLE_VALUE, LUID, STILL_ACTIVE,
    };
    #[cfg(test)]
    use windows_sys::Win32::Security::{CreateWellKnownSid, SECURITY_MAX_SID_SIZE, WinWorldSid};
    use windows_sys::Win32::Security::{
        EqualSid, GetTokenInformation, IsValidSid, PSID, TOKEN_ELEVATION, TOKEN_LINKED_TOKEN,
        TOKEN_QUERY, TOKEN_STATISTICS, TOKEN_USER, TokenElevation, TokenLinkedToken,
        TokenStatistics, TokenUser,
    };
    #[cfg(test)]
    use windows_sys::Win32::Storage::FileSystem::FILE_ID_128;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_ID_INFO, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FileIdInfo,
        GetDriveTypeW, GetFileInformationByHandle, GetFileInformationByHandleEx, OPEN_EXISTING,
        SYNCHRONIZE,
    };
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Diagnostics::Debug::ReadProcessMemory;
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
        TH32CS_SNAPPROCESS,
    };
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Threading::PROCESS_VM_READ;
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetExitCodeProcess, OpenProcess, OpenProcessToken, PROCESS_NAME_NATIVE,
        PROCESS_QUERY_LIMITED_INFORMATION, QueryFullProcessImageNameW,
    };

    use crate::error::{HolderProcess, ProcError, Result};
    use crate::identity::{self, ParentChain, ParentChainStop, StartTime};
    use crate::win_job;

    use super::canonicalize_path_or_missing_tail;

    const SYSTEM_PID: u32 = 4;
    const ANCESTOR_WALK_DEPTH: usize = 64;
    const INITIAL_IMAGE_NAME_CAP: usize = 1024;
    const MAX_IMAGE_NAME_CAP: usize = 32_768;
    const DRIVE_REMOVABLE: u32 = 2;
    const DRIVE_FIXED: u32 = 3;
    #[cfg(test)]
    const DRIVE_REMOTE: u32 = 4;
    const DRIVE_RAMDISK: u32 = 6;

    #[cfg(target_pointer_width = "64")]
    const PROCESS_BASIC_INFORMATION_CLASS: u32 = 0;
    #[cfg(target_pointer_width = "64")]
    const PROCESS_WOW64_INFORMATION_CLASS: u32 = 26;
    #[cfg(target_pointer_width = "64")]
    const PEB64_PROCESS_PARAMETERS_OFFSET: usize = 0x20;
    #[cfg(target_pointer_width = "64")]
    const PEB32_PROCESS_PARAMETERS_OFFSET: usize = 0x10;
    #[cfg(target_pointer_width = "64")]
    const PARAMS_FLAGS_OFFSET: usize = 0x08;
    #[cfg(target_pointer_width = "64")]
    const PARAMS64_CURRENT_DIRECTORY_DOS_PATH_OFFSET: usize = 0x38;
    #[cfg(target_pointer_width = "64")]
    const PARAMS32_CURRENT_DIRECTORY_DOS_PATH_OFFSET: usize = 0x24;
    #[cfg(target_pointer_width = "64")]
    const RTL_USER_PROC_PARAMS_NORMALIZED: u32 = 0x01;
    #[cfg(target_pointer_width = "64")]
    const MAX_UNICODE_STRING_BYTES: u16 = 65_534;

    #[cfg(target_pointer_width = "64")]
    #[repr(C)]
    struct ProcessBasicInformation {
        exit_status: i32,
        peb_base_address: usize,
        affinity_mask: usize,
        base_priority: i32,
        unique_process_id: usize,
        inherited_from_unique_process_id: usize,
    }
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<ProcessBasicInformation>() == 6 * size_of::<usize>());

    #[cfg(target_pointer_width = "64")]
    #[repr(C)]
    struct UnicodeString64 {
        length: u16,
        maximum_length: u16,
        _pad: u32,
        buffer: usize,
    }
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<UnicodeString64>() == 16);

    #[cfg(target_pointer_width = "64")]
    #[repr(C)]
    struct UnicodeString32 {
        length: u16,
        maximum_length: u16,
        buffer: u32,
    }
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<UnicodeString32>() == 8);

    #[cfg(target_pointer_width = "64")]
    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtQueryInformationProcess(
            process_handle: HANDLE,
            process_information_class: u32,
            process_information: *mut c_void,
            process_information_length: u32,
            return_length: *mut u32,
        ) -> i32;
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(super) struct FileId {
        volume_serial: u64,
        file_id: [u8; 16],
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum HolderDecision {
        Detected,
        Clear,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Containment {
        Inside,
        Outside,
        Unknown,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct LogonId {
        low: u32,
        high: i32,
    }

    impl LogonId {
        fn from_luid(luid: LUID) -> Self {
            Self {
                low: luid.LowPart,
                high: luid.HighPart,
            }
        }
    }

    enum UserSid {
        // Backing buffer aligned for `TOKEN_USER`; `User.Sid` points inside it.
        Token(Vec<usize>),
        #[cfg(test)]
        Raw(Vec<u8>),
    }

    impl UserSid {
        fn psid(&self) -> PSID {
            match self {
                // SAFETY: `Token` buffers are validated on construction to hold a
                // complete `TOKEN_USER` with a non-null valid `User.Sid`.
                Self::Token(buf) => unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid },
                #[cfg(test)]
                Self::Raw(buf) => buf.as_ptr().cast::<c_void>().cast_mut(),
            }
        }

        fn equals(&self, other: &Self) -> bool {
            // SAFETY: Both `UserSid` values hold validated non-null Win32 SIDs
            // alive for the duration of this call.
            unsafe { EqualSid(self.psid(), other.psid()) != 0 }
        }
    }

    pub(super) struct TokenIdentity {
        user_sid: UserSid,
        logon_id: LogonId,
        linked_elevated_logon_id: Option<LogonId>,
    }

    enum CwdRead {
        Path(PathBuf),
        Exited,
        AccessDenied,
        Unverified,
    }

    pub(super) fn excluded_pids() -> Result<HashSet<u32>> {
        excluded_pids_from(
            std::process::id(),
            identity::walk_parent_chain_current(ANCESTOR_WALK_DEPTH),
        )
    }

    fn excluded_pids_from(
        self_pid: u32,
        walked: Option<(u64, ParentChain)>,
    ) -> Result<HashSet<u32>> {
        let Some((_, chain)) = walked else {
            return Err(ProcError::Io {
                context: "walking Windows ancestor chain",
                source: io::Error::other("current process ancestor chain unavailable"),
            });
        };
        if !matches!(
            chain.stop,
            ParentChainStop::Root | ParentChainStop::ParentGone
        ) {
            return Err(ProcError::Io {
                context: "walking Windows ancestor chain",
                source: io::Error::other(format!(
                    "current process ancestor chain incomplete ({:?})",
                    chain.stop
                )),
            });
        }
        let mut excluded = HashSet::with_capacity(chain.chain.len() + 3);
        excluded.insert(0);
        excluded.insert(SYSTEM_PID);
        excluded.insert(self_pid);
        for (pid, _) in chain.chain {
            excluded.insert(pid);
        }
        Ok(excluded)
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum LocalPathKind {
        Drive(u8),
        LocalHarddiskVolume,
    }

    const fn is_local_drive_type(drive_type: u32) -> bool {
        matches!(drive_type, DRIVE_REMOVABLE | DRIVE_FIXED | DRIVE_RAMDISK)
    }

    fn starts_with_ascii_ignore_case(wide: &[u16], prefix: &[u8]) -> bool {
        wide.len() >= prefix.len()
            && wide.iter().zip(prefix.iter()).all(|(&unit, &byte)| {
                u8::try_from(unit).is_ok_and(|b| b.eq_ignore_ascii_case(&byte))
            })
    }

    /// Classifies a Windows path before any filesystem open: accepts local
    /// drive-rooted paths (`C:\...`, `\\?\C:\...`) and local NT disk volume
    /// paths (`\\?\GLOBALROOT\Device\HarddiskVolume<N>\...`), rejecting UNC,
    /// `\\?\UNC\`, `\\.\`, `\\?\Volume{...}`, `\\?\GLOBALROOT\Device\Mup\`,
    /// and non-drive-rooted paths.
    fn local_path_kind(path: &Path) -> Option<LocalPathKind> {
        const GLOBAL_HARDDISK: &[u8] = br"\\?\GLOBALROOT\Device\HarddiskVolume";
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if starts_with_ascii_ignore_case(&wide, GLOBAL_HARDDISK) {
            let tail = &wide[GLOBAL_HARDDISK.len()..];
            let digits = tail
                .iter()
                .take_while(|&&u| u8::try_from(u).is_ok_and(|b| b.is_ascii_digit()))
                .count();
            if digits > 0 && (digits == tail.len() || tail[digits] == u16::from(b'\\')) {
                return Some(LocalPathKind::LocalHarddiskVolume);
            }
            return None;
        }
        let rest = if wide.len() >= 4
            && wide[0] == u16::from(b'\\')
            && wide[1] == u16::from(b'\\')
            && wide[2] == u16::from(b'?')
            && wide[3] == u16::from(b'\\')
        {
            &wide[4..]
        } else if wide.len() >= 2
            && matches!(wide[0], 0x5C | 0x2F)
            && matches!(wide[1], 0x5C | 0x2F)
        {
            return None;
        } else {
            &wide[..]
        };
        if rest.len() < 3 {
            return None;
        }
        let drive = u8::try_from(rest[0]).ok()?;
        if drive.is_ascii_alphabetic()
            && rest[1] == u16::from(b':')
            && (rest[2] == u16::from(b'\\') || rest[2] == u16::from(b'/'))
        {
            Some(LocalPathKind::Drive(drive.to_ascii_uppercase()))
        } else {
            None
        }
    }

    fn drive_type_for_letter(drive: u8) -> u32 {
        let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
        // SAFETY: `root` is a null-terminated UTF-16 drive root path.
        unsafe { GetDriveTypeW(root.as_ptr()) }
    }

    fn open_path_handle(
        path: &Path,
        open_reparse_point: bool,
    ) -> std::result::Result<OwnedHandle, u32> {
        let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.is_empty() || wide.contains(&0) {
            return Err(ERROR_INVALID_PARAMETER);
        }
        wide.push(0);
        let mut flags = FILE_FLAG_BACKUP_SEMANTICS;
        if open_reparse_point {
            flags |= FILE_FLAG_OPEN_REPARSE_POINT;
        }
        let share = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
        // SAFETY: `wide` is null-terminated UTF-16 alive for this call; access
        // `0` requests metadata-only handle open with no data sharing lock.
        let raw = unsafe {
            CreateFileW(
                wide.as_ptr(),
                0,
                share,
                ptr::null(),
                OPEN_EXISTING,
                flags,
                ptr::null_mut(),
            )
        };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            // SAFETY: Reads the thread-local Win32 error set by `CreateFileW`.
            return Err(unsafe { GetLastError() });
        }
        // SAFETY: `CreateFileW` succeeded and returned an owned kernel handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
    }

    fn file_id_from_file_id_info(info: &FILE_ID_INFO) -> std::result::Result<FileId, u32> {
        if info.VolumeSerialNumber == 0 || info.FileId.Identifier == [0u8; 16] {
            return Err(ERROR_INVALID_DATA);
        }
        Ok(FileId {
            volume_serial: info.VolumeSerialNumber,
            file_id: info.FileId.Identifier,
        })
    }

    fn file_id_for_handle(handle: BorrowedHandle<'_>) -> std::result::Result<FileId, u32> {
        let mut info = MaybeUninit::<FILE_ID_INFO>::zeroed();
        let Ok(len) = u32::try_from(size_of::<FILE_ID_INFO>()) else {
            return Err(ERROR_INVALID_PARAMETER);
        };
        // SAFETY: `handle` is a valid open handle and `info` is writable `FILE_ID_INFO` storage.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                handle.as_raw_handle().cast(),
                FileIdInfo,
                info.as_mut_ptr().cast(),
                len,
            )
        };
        if ok == 0 {
            // SAFETY: Reads the thread-local Win32 error set by `GetFileInformationByHandleEx`.
            return Err(unsafe { GetLastError() });
        }
        // SAFETY: `GetFileInformationByHandleEx(FileIdInfo)` succeeded and initialized `info`.
        let info = unsafe { info.assume_init() };
        file_id_from_file_id_info(&info)
    }

    fn file_id_for_path(path: &Path, open_reparse_point: bool) -> std::result::Result<FileId, u32> {
        let handle = open_path_handle(path, open_reparse_point)?;
        file_id_for_handle(handle.as_handle())
    }

    pub(super) fn checkout_file_id(path: &Path) -> Result<FileId> {
        let canonical = std::fs::canonicalize(path).map_err(|source| ProcError::Io {
            context: "canonicalizing worktree checkout",
            source: io::Error::new(source.kind(), format!("{}: {source}", path.display())),
        })?;
        let handle = open_path_handle(&canonical, true).map_err(|code| ProcError::Io {
            context: "querying checkout directory identity",
            source: io::Error::from_raw_os_error(code.cast_signed()),
        })?;
        let mut info = MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::zeroed();
        // SAFETY: `handle` is a valid open handle and `info` is writable storage.
        let ok =
            unsafe { GetFileInformationByHandle(handle.as_raw_handle().cast(), info.as_mut_ptr()) };
        if ok == 0 {
            // SAFETY: Reads the thread-local Win32 error set by `GetFileInformationByHandle`.
            let code = unsafe { GetLastError() };
            return Err(ProcError::Io {
                context: "querying checkout directory identity",
                source: io::Error::from_raw_os_error(code.cast_signed()),
            });
        }
        // SAFETY: `GetFileInformationByHandle` succeeded and initialized `info`.
        let info = unsafe { info.assume_init() };
        if (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0 {
            return Err(ProcError::Io {
                context: "querying checkout directory identity",
                source: io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{}: not a directory", path.display()),
                ),
            });
        }
        if (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(ProcError::Io {
                context: "querying checkout directory identity",
                source: io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{}: checkout path is a reparse point", path.display()),
                ),
            });
        }
        file_id_for_handle(handle.as_handle()).map_err(|code| ProcError::Io {
            context: "querying checkout directory identity",
            source: io::Error::from_raw_os_error(code.cast_signed()),
        })
    }

    fn classify_path_against_checkout(path: &Path, checkout_id: FileId) -> Containment {
        classify_path_against_checkout_with(
            path,
            checkout_id,
            drive_type_for_letter,
            canonicalize_path_or_missing_tail,
            file_id_for_path,
        )
    }

    fn classify_path_against_checkout_with(
        path: &Path,
        checkout_id: FileId,
        drive_type: impl Fn(u8) -> u32,
        resolve: impl Fn(&Path) -> io::Result<PathBuf>,
        open_id: impl Fn(&Path, bool) -> std::result::Result<FileId, u32>,
    ) -> Containment {
        let Some(kind) = local_path_kind(path) else {
            return Containment::Unknown;
        };
        if let LocalPathKind::Drive(drive) = kind
            && !is_local_drive_type(drive_type(drive))
        {
            return Containment::Unknown;
        }
        let Ok(resolved) = resolve(path) else {
            return Containment::Unknown;
        };
        let Some(resolved_kind) = local_path_kind(&resolved) else {
            return Containment::Unknown;
        };
        if let LocalPathKind::Drive(resolved_drive) = resolved_kind
            && kind != LocalPathKind::Drive(resolved_drive)
            && !is_local_drive_type(drive_type(resolved_drive))
        {
            return Containment::Unknown;
        }
        let mut probe = resolved.as_path();
        let mut saw_existing = false;
        loop {
            match open_id(probe, false) {
                Ok(id) => {
                    if id == checkout_id {
                        return Containment::Inside;
                    }
                    saw_existing = true;
                }
                Err(ERROR_FILE_NOT_FOUND | ERROR_PATH_NOT_FOUND) if !saw_existing => {}
                Err(ERROR_ACCESS_DENIED) if saw_existing => {
                    // `resolved` is canonical and `checkout_id` was opened
                    // successfully by this process, so an unreadable ancestor
                    // above an already-opened node cannot equal `checkout_id`.
                }
                Err(_) => return Containment::Unknown,
            }
            let Some(parent) = probe.parent() else {
                break;
            };
            if parent == probe {
                break;
            }
            probe = parent;
        }
        if saw_existing {
            Containment::Outside
        } else {
            Containment::Unknown
        }
    }

    fn open_process_raw(pid: u32, access: u32) -> std::result::Result<OwnedHandle, u32> {
        if pid == 0 {
            return Err(ERROR_INVALID_PARAMETER);
        }
        // SAFETY: `OpenProcess` accepts integer flags and PID and returns either
        // null or a fresh owned kernel handle.
        let raw = unsafe { OpenProcess(access, 0, pid) };
        if raw.is_null() {
            // SAFETY: Reads the thread-local Win32 error set by `OpenProcess`.
            return Err(unsafe { GetLastError() });
        }
        // SAFETY: `OpenProcess` succeeded and returned a valid non-null owned handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
    }

    fn open_process_with_sync_fallback(
        pid: u32,
        base_access: u32,
    ) -> std::result::Result<(OwnedHandle, bool), u32> {
        match open_process_raw(pid, base_access | SYNCHRONIZE) {
            Ok(handle) => Ok((handle, true)),
            Err(ERROR_ACCESS_DENIED) => {
                open_process_raw(pid, base_access).map(|handle| (handle, false))
            }
            Err(code) => Err(code),
        }
    }

    fn handle_is_running(handle: BorrowedHandle<'_>, has_sync: bool) -> bool {
        if has_sync && !identity::handle_is_alive(handle) {
            return false;
        }
        let mut code: u32 = 0;
        // SAFETY: `handle` is a valid process handle with
        // `PROCESS_QUERY_LIMITED_INFORMATION` and `code` is a valid stack local.
        let ok = unsafe { GetExitCodeProcess(handle.as_raw_handle().cast(), &raw mut code) };
        if ok == 0 {
            return false;
        }
        let still_active = u32::from_ne_bytes(STILL_ACTIVE.to_ne_bytes());
        code == still_active
    }

    fn token_logon_id(token: BorrowedHandle<'_>) -> std::result::Result<LogonId, u32> {
        let mut stats = MaybeUninit::<TOKEN_STATISTICS>::zeroed();
        let stats_len =
            u32::try_from(size_of::<TOKEN_STATISTICS>()).map_err(|_| ERROR_INVALID_DATA)?;
        let mut stats_returned: u32 = 0;
        // SAFETY: `token` is a valid `TOKEN_QUERY` handle and `stats` is writable
        // for `stats_len` bytes.
        let ok = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenStatistics,
                stats.as_mut_ptr().cast(),
                stats_len,
                &raw mut stats_returned,
            )
        };
        if ok == 0 {
            // SAFETY: Reads the thread-local Win32 error set by `GetTokenInformation`.
            return Err(unsafe { GetLastError() });
        }
        if usize::try_from(stats_returned).unwrap_or(0) < size_of::<TOKEN_STATISTICS>() {
            return Err(ERROR_INVALID_DATA);
        }
        // SAFETY: `GetTokenInformation` succeeded and initialized `TOKEN_STATISTICS`.
        let stats = unsafe { stats.assume_init() };
        Ok(LogonId::from_luid(stats.AuthenticationId))
    }

    fn linked_elevated_logon_id(token: BorrowedHandle<'_>) -> Option<LogonId> {
        let mut elev = MaybeUninit::<TOKEN_ELEVATION>::zeroed();
        let elev_len = u32::try_from(size_of::<TOKEN_ELEVATION>()).ok()?;
        let mut ret = 0u32;
        // SAFETY: `token` is a valid `TOKEN_QUERY` handle and `elev` is writable.
        let ok = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenElevation,
                elev.as_mut_ptr().cast(),
                elev_len,
                &raw mut ret,
            )
        };
        if ok == 0 || usize::try_from(ret).unwrap_or(0) < size_of::<TOKEN_ELEVATION>() {
            return None;
        }
        // SAFETY: `GetTokenInformation(TokenElevation)` succeeded and initialized `elev`.
        let elev = unsafe { elev.assume_init() };
        if elev.TokenIsElevated != 0 {
            return None;
        }
        let mut linked = MaybeUninit::<TOKEN_LINKED_TOKEN>::zeroed();
        let linked_len = u32::try_from(size_of::<TOKEN_LINKED_TOKEN>()).ok()?;
        let mut linked_ret = 0u32;
        // SAFETY: `token` is a valid `TOKEN_QUERY` handle and `linked` is writable.
        let ok = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenLinkedToken,
                linked.as_mut_ptr().cast(),
                linked_len,
                &raw mut linked_ret,
            )
        };
        if ok == 0 || usize::try_from(linked_ret).unwrap_or(0) < size_of::<TOKEN_LINKED_TOKEN>() {
            return None;
        }
        // SAFETY: `GetTokenInformation(TokenLinkedToken)` succeeded and initialized `linked`.
        let linked = unsafe { linked.assume_init() };
        if linked.LinkedToken.is_null() {
            return None;
        }
        // SAFETY: `TokenLinkedToken` returned a fresh owned token handle.
        let linked_handle = unsafe { OwnedHandle::from_raw_handle(linked.LinkedToken.cast()) };
        token_logon_id(linked_handle.as_handle()).ok()
    }

    fn query_token_identity(
        process: HANDLE,
        query_linked: bool,
    ) -> std::result::Result<TokenIdentity, u32> {
        let mut raw_token: HANDLE = ptr::null_mut();
        // SAFETY: `process` is a valid process handle (or pseudo-handle) and
        // `raw_token` is a valid stack local receiving an owned token handle.
        let ok = unsafe { OpenProcessToken(process, TOKEN_QUERY, &raw mut raw_token) };
        if ok == 0 {
            // SAFETY: Reads the thread-local Win32 error set by `OpenProcessToken`.
            return Err(unsafe { GetLastError() });
        }
        // SAFETY: `OpenProcessToken` succeeded and returned a valid owned token handle.
        let token = unsafe { OwnedHandle::from_raw_handle(raw_token.cast()) };

        let mut needed: u32 = 0;
        // SAFETY: A null buffer with length 0 queries only the required byte count.
        let probe = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUser,
                ptr::null_mut(),
                0,
                &raw mut needed,
            )
        };
        if probe != 0 {
            return Err(ERROR_INVALID_DATA);
        }
        // SAFETY: Reads the thread-local Win32 error set by `GetTokenInformation`.
        let err = unsafe { GetLastError() };
        if err != ERROR_INSUFFICIENT_BUFFER {
            return Err(err);
        }
        if usize::try_from(needed).unwrap_or(0) < size_of::<TOKEN_USER>() {
            return Err(ERROR_INVALID_DATA);
        }
        let needed_usize = usize::try_from(needed).map_err(|_| ERROR_INVALID_DATA)?;
        let words = needed_usize.div_ceil(size_of::<usize>());
        let mut buf = vec![0usize; words];
        let mut returned: u32 = 0;
        // SAFETY: `buf` is aligned for `TOKEN_USER` and writable for `needed` bytes.
        let ok = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUser,
                buf.as_mut_ptr().cast(),
                needed,
                &raw mut returned,
            )
        };
        if ok == 0 {
            // SAFETY: Reads the thread-local Win32 error set by `GetTokenInformation`.
            return Err(unsafe { GetLastError() });
        }
        if usize::try_from(returned).unwrap_or(0) < size_of::<TOKEN_USER>() {
            return Err(ERROR_INVALID_DATA);
        }
        // SAFETY: `GetTokenInformation` succeeded and initialized `TOKEN_USER` at `buf`.
        let sid = unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid };
        // SAFETY: `sid` points into `buf` (or is null, which is rejected first).
        if sid.is_null() || unsafe { IsValidSid(sid) == 0 } {
            return Err(ERROR_INVALID_DATA);
        }

        let logon_id = token_logon_id(token.as_handle())?;
        let linked_elevated_logon_id = if query_linked {
            linked_elevated_logon_id(token.as_handle())
        } else {
            None
        };

        Ok(TokenIdentity {
            user_sid: UserSid::Token(buf),
            logon_id,
            linked_elevated_logon_id,
        })
    }

    pub(super) fn current_token_identity() -> Result<TokenIdentity> {
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for the current process.
        let current = unsafe { GetCurrentProcess() };
        query_token_identity(current, true).map_err(|code| ProcError::Io {
            context: "querying current Windows token identity",
            source: io::Error::from_raw_os_error(code.cast_signed()),
        })
    }

    fn process_token_identity(
        handle: BorrowedHandle<'_>,
    ) -> std::result::Result<Option<TokenIdentity>, u32> {
        match query_token_identity(handle.as_raw_handle().cast(), false) {
            Ok(identity) => Ok(Some(identity)),
            Err(ERROR_ACCESS_DENIED | ERROR_INVALID_PARAMETER) => Ok(None),
            Err(code) => Err(code),
        }
    }

    fn image_basename(path: &Path) -> Option<String> {
        let name = path.file_name()?.to_string_lossy();
        (!name.is_empty()).then(|| name.into_owned())
    }

    fn snapshot_image_name(entry: &PROCESSENTRY32W) -> Option<String> {
        let end = entry
            .szExeFile
            .iter()
            .position(|&unit| unit == 0)
            .unwrap_or(entry.szExeFile.len());
        if end == 0 {
            return None;
        }
        let name = OsString::from_wide(&entry.szExeFile[..end])
            .to_string_lossy()
            .into_owned();
        (!name.is_empty()).then_some(name)
    }

    fn snapshot_processes() -> Result<Vec<(u32, Option<String>)>> {
        // SAFETY: `CreateToolhelp32Snapshot` accepts integer flags and returns
        // either null, `INVALID_HANDLE_VALUE`, or a fresh owned snapshot handle.
        let raw = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(ProcError::Io {
                context: "creating Windows process snapshot",
                source: io::Error::last_os_error(),
            });
        }
        // SAFETY: `CreateToolhelp32Snapshot` succeeded with a valid owned handle.
        let snap = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };

        let struct_size =
            u32::try_from(size_of::<PROCESSENTRY32W>()).map_err(|_| ProcError::Io {
                context: "sizing PROCESSENTRY32W",
                source: io::Error::other("PROCESSENTRY32W size overflow"),
            })?;
        // SAFETY: `PROCESSENTRY32W` is a plain-data C struct valid when zeroed.
        let mut entry: PROCESSENTRY32W = unsafe { MaybeUninit::zeroed().assume_init() };
        entry.dwSize = struct_size;

        // SAFETY: `snap` is a valid Toolhelp32 snapshot handle and `entry.dwSize` is set.
        let first_ok = unsafe { Process32FirstW(snap.as_raw_handle().cast(), &raw mut entry) };
        if first_ok == 0 {
            // SAFETY: Reads the thread-local Win32 error set by `Process32FirstW`.
            let err = unsafe { GetLastError() };
            if err == ERROR_NO_MORE_FILES {
                return Ok(Vec::new());
            }
            return Err(ProcError::Io {
                context: "reading first Windows process snapshot entry",
                source: io::Error::from_raw_os_error(err.cast_signed()),
            });
        }

        let mut processes = Vec::new();
        let mut seen = HashSet::new();
        loop {
            if seen.insert(entry.th32ProcessID) {
                processes.push((entry.th32ProcessID, snapshot_image_name(&entry)));
            }
            entry.dwSize = struct_size;
            // SAFETY: `snap` and `entry` remain valid for the iteration.
            let next_ok = unsafe { Process32NextW(snap.as_raw_handle().cast(), &raw mut entry) };
            if next_ok == 0 {
                // SAFETY: Reads the thread-local Win32 error set by `Process32NextW`.
                let err = unsafe { GetLastError() };
                if err == ERROR_NO_MORE_FILES {
                    break;
                }
                return Err(ProcError::Io {
                    context: "reading next Windows process snapshot entry",
                    source: io::Error::from_raw_os_error(err.cast_signed()),
                });
            }
        }
        Ok(processes)
    }

    fn query_process_image_path(handle: BorrowedHandle<'_>, native: bool) -> Option<PathBuf> {
        let flags = if native { PROCESS_NAME_NATIVE } else { 0 };
        let mut cap = INITIAL_IMAGE_NAME_CAP;
        while cap <= MAX_IMAGE_NAME_CAP {
            let mut buf = vec![0u16; cap];
            let Ok(mut len) = u32::try_from(buf.len()) else {
                return None;
            };
            // SAFETY: `handle` is a valid process handle and `buf` is writable for `len` UTF-16 units.
            let ok = unsafe {
                QueryFullProcessImageNameW(
                    handle.as_raw_handle().cast(),
                    flags,
                    buf.as_mut_ptr(),
                    &raw mut len,
                )
            };
            if ok != 0 {
                let written = usize::try_from(len).ok()?;
                if written == 0 || written > buf.len() {
                    return None;
                }
                let raw = OsString::from_wide(&buf[..written]);
                if native {
                    let mut global = OsString::from(r"\\?\GLOBALROOT");
                    global.push(raw);
                    return Some(PathBuf::from(global));
                }
                return Some(PathBuf::from(raw));
            }
            // SAFETY: Reads the thread-local Win32 error set by `QueryFullProcessImageNameW`.
            let err = unsafe { GetLastError() };
            if err == ERROR_INSUFFICIENT_BUFFER {
                cap = cap.saturating_mul(2);
                continue;
            }
            return None;
        }
        None
    }

    #[cfg(target_pointer_width = "64")]
    fn read_remote_bytes(handle: BorrowedHandle<'_>, addr: usize, dst: &mut [u8]) -> bool {
        if addr == 0 || dst.is_empty() {
            return false;
        }
        let mut read = 0usize;
        // SAFETY: `handle` is a valid process handle with `PROCESS_VM_READ`,
        // `dst` is writable for `dst.len()` bytes, and `read` is a stack local.
        let ok = unsafe {
            ReadProcessMemory(
                handle.as_raw_handle().cast(),
                addr as *const c_void,
                dst.as_mut_ptr().cast(),
                dst.len(),
                &raw mut read,
            )
        };
        ok != 0 && read == dst.len()
    }

    #[cfg(target_pointer_width = "64")]
    fn read_remote_u32(handle: BorrowedHandle<'_>, addr: usize) -> Option<u32> {
        let mut bytes = [0u8; size_of::<u32>()];
        read_remote_bytes(handle, addr, &mut bytes).then(|| u32::from_ne_bytes(bytes))
    }

    #[cfg(target_pointer_width = "64")]
    fn read_remote_usize(handle: BorrowedHandle<'_>, addr: usize) -> Option<usize> {
        let mut bytes = [0u8; size_of::<usize>()];
        read_remote_bytes(handle, addr, &mut bytes).then(|| usize::from_ne_bytes(bytes))
    }

    #[cfg(target_pointer_width = "64")]
    fn read_remote_wide_string(
        handle: BorrowedHandle<'_>,
        length_bytes: u16,
        max_bytes: u16,
        buffer_addr: usize,
    ) -> Option<PathBuf> {
        if length_bytes == 0
            || !length_bytes.is_multiple_of(2)
            || length_bytes > MAX_UNICODE_STRING_BYTES
            || length_bytes > max_bytes
            || buffer_addr == 0
        {
            return None;
        }
        let byte_len = usize::from(length_bytes);
        let mut raw = vec![0u8; byte_len];
        if !read_remote_bytes(handle, buffer_addr, &mut raw) {
            return None;
        }
        let mut wide: Vec<u16> = raw
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&pair| u16::from_ne_bytes(pair))
            .collect();
        while wide.last() == Some(&0) {
            wide.pop();
        }
        (!wide.is_empty()).then(|| PathBuf::from(OsString::from_wide(&wide)))
    }

    #[cfg(target_pointer_width = "64")]
    #[derive(Debug, PartialEq, Eq)]
    enum Wow64CwdRead {
        Path(PathBuf),
        NotBootstrapped,
        Unverified,
    }

    #[cfg(target_pointer_width = "64")]
    fn resolve_wow64_cwd(
        wow64_read: Wow64CwdRead,
        read_peb64: impl FnOnce() -> Option<PathBuf>,
    ) -> Option<PathBuf> {
        match wow64_read {
            Wow64CwdRead::Path(path) => Some(path),
            Wow64CwdRead::NotBootstrapped => read_peb64(),
            Wow64CwdRead::Unverified => None,
        }
    }

    #[cfg(target_pointer_width = "64")]
    fn read_wow64_peb_cwd(handle: BorrowedHandle<'_>, peb32: usize) -> Wow64CwdRead {
        let Some(params_addr) = peb32.checked_add(PEB32_PROCESS_PARAMETERS_OFFSET) else {
            return Wow64CwdRead::Unverified;
        };
        let Some(raw_params_ptr) = read_remote_u32(handle, params_addr) else {
            return Wow64CwdRead::Unverified;
        };
        let Ok(params_ptr) = usize::try_from(raw_params_ptr) else {
            return Wow64CwdRead::Unverified;
        };
        if params_ptr == 0 {
            return Wow64CwdRead::NotBootstrapped;
        }
        let Some(flags_addr) = params_ptr.checked_add(PARAMS_FLAGS_OFFSET) else {
            return Wow64CwdRead::Unverified;
        };
        let Some(flags) = read_remote_u32(handle, flags_addr) else {
            return Wow64CwdRead::Unverified;
        };
        if (flags & RTL_USER_PROC_PARAMS_NORMALIZED) == 0 {
            return Wow64CwdRead::Unverified;
        }
        let mut us_bytes = [0u8; size_of::<UnicodeString32>()];
        let Some(dos_path_addr) =
            params_ptr.checked_add(PARAMS32_CURRENT_DIRECTORY_DOS_PATH_OFFSET)
        else {
            return Wow64CwdRead::Unverified;
        };
        if !read_remote_bytes(handle, dos_path_addr, &mut us_bytes) {
            return Wow64CwdRead::Unverified;
        }
        let length = u16::from_ne_bytes([us_bytes[0], us_bytes[1]]);
        let maximum_length = u16::from_ne_bytes([us_bytes[2], us_bytes[3]]);
        let buffer = u32::from_ne_bytes([us_bytes[4], us_bytes[5], us_bytes[6], us_bytes[7]]);
        let Ok(buffer_addr) = usize::try_from(buffer) else {
            return Wow64CwdRead::Unverified;
        };
        match read_remote_wide_string(handle, length, maximum_length, buffer_addr) {
            Some(path) => Wow64CwdRead::Path(path),
            None => Wow64CwdRead::Unverified,
        }
    }

    #[cfg(target_pointer_width = "64")]
    fn read_native64_peb_cwd(handle: BorrowedHandle<'_>) -> Option<PathBuf> {
        let mut pbi = MaybeUninit::<ProcessBasicInformation>::zeroed();
        let mut ret_len = 0u32;
        let pbi_len = u32::try_from(size_of::<ProcessBasicInformation>()).ok()?;
        // SAFETY: `handle` is a valid process handle, class 0 is
        // `ProcessBasicInformation`, and `pbi` is writable for `pbi_len` bytes.
        let status = unsafe {
            NtQueryInformationProcess(
                handle.as_raw_handle().cast(),
                PROCESS_BASIC_INFORMATION_CLASS,
                pbi.as_mut_ptr().cast(),
                pbi_len,
                &raw mut ret_len,
            )
        };
        if status < 0 || usize::try_from(ret_len).ok()? < size_of::<ProcessBasicInformation>() {
            return None;
        }
        // SAFETY: `NtQueryInformationProcess` succeeded and wrote the full struct.
        let pbi = unsafe { pbi.assume_init() };
        if pbi.peb_base_address == 0 {
            return None;
        }
        let params_addr = pbi
            .peb_base_address
            .checked_add(PEB64_PROCESS_PARAMETERS_OFFSET)?;
        let params_ptr = read_remote_usize(handle, params_addr)?;
        if params_ptr == 0 {
            return None;
        }
        let flags = read_remote_u32(handle, params_ptr.checked_add(PARAMS_FLAGS_OFFSET)?)?;
        if (flags & RTL_USER_PROC_PARAMS_NORMALIZED) == 0 {
            return None;
        }
        let mut us_bytes = [0u8; size_of::<UnicodeString64>()];
        let dos_path_addr = params_ptr.checked_add(PARAMS64_CURRENT_DIRECTORY_DOS_PATH_OFFSET)?;
        if !read_remote_bytes(handle, dos_path_addr, &mut us_bytes) {
            return None;
        }
        let length = u16::from_ne_bytes([us_bytes[0], us_bytes[1]]);
        let maximum_length = u16::from_ne_bytes([us_bytes[2], us_bytes[3]]);
        let buffer = usize::from_ne_bytes(us_bytes[8..16].try_into().ok()?);
        read_remote_wide_string(handle, length, maximum_length, buffer)
    }

    #[cfg(target_pointer_width = "64")]
    fn read_process_cwd(
        pid: u32,
        expected_start: StartTime,
        current_identity: &TokenIdentity,
    ) -> Result<CwdRead> {
        let base_access = PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ;
        let (handle, has_sync) = match open_process_with_sync_fallback(pid, base_access) {
            Ok(opened) => opened,
            Err(ERROR_INVALID_PARAMETER) => return Ok(CwdRead::Exited),
            Err(ERROR_ACCESS_DENIED) => return Ok(CwdRead::AccessDenied),
            Err(code) => {
                return Err(ProcError::Io {
                    context: "opening Windows process for CWD inspection",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                });
            }
        };
        if !handle_is_running(handle.as_handle(), has_sync)
            || win_job::process_creation_time(handle.as_handle()).ok() != Some(expected_start)
        {
            return Ok(CwdRead::Exited);
        }
        let proc_identity = match process_token_identity(handle.as_handle()) {
            Ok(Some(identity)) => identity,
            Ok(None) => return Ok(CwdRead::AccessDenied),
            Err(code) => {
                return Err(ProcError::Io {
                    context: "querying Windows process token identity",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                });
            }
        };
        if !proc_identity.user_sid.equals(&current_identity.user_sid) {
            return Ok(CwdRead::Exited);
        }
        if proc_identity.logon_id != current_identity.logon_id {
            return Ok(CwdRead::Unverified);
        }

        let mut wow64_peb: usize = 0;
        let mut ret_len = 0u32;
        let Ok(wow64_len) = u32::try_from(size_of::<usize>()) else {
            return Ok(CwdRead::Unverified);
        };
        // SAFETY: `handle` is a valid process handle, class 26 is
        // `ProcessWow64Information`, and `wow64_peb` is a valid writable `usize`.
        let wow64_status = unsafe {
            NtQueryInformationProcess(
                handle.as_raw_handle().cast(),
                PROCESS_WOW64_INFORMATION_CLASS,
                (&raw mut wow64_peb).cast(),
                wow64_len,
                &raw mut ret_len,
            )
        };
        let cwd = if wow64_status < 0 || usize::try_from(ret_len).ok() != Some(size_of::<usize>()) {
            None
        } else if wow64_peb != 0 {
            // Fall back to `PEB64` only while `PEB32` has not yet populated
            // `ProcessParameters` during early WOW64 startup.
            resolve_wow64_cwd(read_wow64_peb_cwd(handle.as_handle(), wow64_peb), || {
                read_native64_peb_cwd(handle.as_handle())
            })
        } else {
            read_native64_peb_cwd(handle.as_handle())
        };

        if !handle_is_running(handle.as_handle(), has_sync)
            || win_job::process_creation_time(handle.as_handle()).ok() != Some(expected_start)
        {
            return Ok(CwdRead::Exited);
        }
        Ok(match cwd {
            Some(path) => CwdRead::Path(path),
            None => CwdRead::Unverified,
        })
    }

    #[cfg(not(target_pointer_width = "64"))]
    fn read_process_cwd(
        _pid: u32,
        _expected_start: StartTime,
        _current_identity: &TokenIdentity,
    ) -> Result<CwdRead> {
        Ok(CwdRead::Unverified)
    }

    fn decide_cwd_holder(
        pid: u32,
        same_logon: bool,
        linked_elevated: bool,
        still_running_other_logon: bool,
        read_cwd: impl FnOnce() -> Result<CwdRead>,
        classify_cwd: impl FnOnce(&Path) -> Containment,
    ) -> Result<HolderDecision> {
        if !same_logon && !linked_elevated {
            // A same-user process in another logon session (outside this
            // process's own UAC linked elevated logon) cannot be cleared by
            // reading its CWD and fails closed before attempting `PROCESS_VM_READ`.
            return Ok(if still_running_other_logon {
                HolderDecision::Detected
            } else {
                HolderDecision::Clear
            });
        }
        match read_cwd()? {
            CwdRead::Exited => Ok(HolderDecision::Clear),
            CwdRead::AccessDenied => {
                // A same-user process in the current logon session (or its
                // UAC-linked elevated token) with a stricter DACL or higher
                // integrity level denies `PROCESS_VM_READ`. Its executable was
                // already checked above; refusing here would block every
                // checkout reuse on a desktop workstation.
                tracing::debug!(pid, "process CWD is not readable; skipped");
                Ok(HolderDecision::Clear)
            }
            CwdRead::Unverified => Ok(HolderDecision::Detected),
            CwdRead::Path(cwd) => Ok(match classify_cwd(&cwd) {
                Containment::Inside | Containment::Unknown => HolderDecision::Detected,
                Containment::Outside => HolderDecision::Clear,
            }),
        }
    }

    pub(super) fn scan_holders(
        checkout_id: FileId,
        excluded: &HashSet<u32>,
        current_identity: &TokenIdentity,
    ) -> Result<Vec<HolderProcess>> {
        let processes = snapshot_processes()?;
        let mut holders = Vec::new();
        for (pid, snapshot_image) in processes {
            if excluded.contains(&pid) {
                continue;
            }
            let (handle, has_sync) =
                match open_process_with_sync_fallback(pid, PROCESS_QUERY_LIMITED_INFORMATION) {
                    Ok(opened) => opened,
                    Err(ERROR_INVALID_PARAMETER | ERROR_ACCESS_DENIED) => continue,
                    Err(code) => {
                        return Err(ProcError::Io {
                            context: "opening Windows process for holder scan",
                            source: io::Error::from_raw_os_error(code.cast_signed()),
                        });
                    }
                };
            if !handle_is_running(handle.as_handle(), has_sync) {
                continue;
            }
            let Ok(start_time) = win_job::process_creation_time(handle.as_handle()) else {
                continue;
            };
            if start_time == 0 {
                continue;
            }
            let proc_identity = match process_token_identity(handle.as_handle()) {
                Ok(Some(identity)) => identity,
                Ok(None) => continue,
                Err(code) => {
                    return Err(ProcError::Io {
                        context: "querying Windows process token identity",
                        source: io::Error::from_raw_os_error(code.cast_signed()),
                    });
                }
            };
            if !proc_identity.user_sid.equals(&current_identity.user_sid) {
                continue;
            }

            let same_logon = proc_identity.logon_id == current_identity.logon_id;
            let linked_elevated = !same_logon
                && current_identity.linked_elevated_logon_id == Some(proc_identity.logon_id);
            let exe_path = query_process_image_path(handle.as_handle(), !same_logon);
            let image = exe_path
                .as_deref()
                .and_then(image_basename)
                .or(snapshot_image);
            let exe_state = exe_path.as_deref().map_or(Containment::Unknown, |exe| {
                classify_path_against_checkout(exe, checkout_id)
            });
            if matches!(exe_state, Containment::Inside | Containment::Unknown) {
                if handle_is_running(handle.as_handle(), has_sync)
                    && win_job::process_creation_time(handle.as_handle()).ok() == Some(start_time)
                {
                    holders.push(HolderProcess { pid, image });
                }
                continue;
            }

            let still_running_other_logon = !same_logon
                && !linked_elevated
                && handle_is_running(handle.as_handle(), has_sync)
                && win_job::process_creation_time(handle.as_handle()).ok() == Some(start_time);
            drop(handle);

            match decide_cwd_holder(
                pid,
                same_logon,
                linked_elevated,
                still_running_other_logon,
                || read_process_cwd(pid, start_time, current_identity),
                |cwd| classify_path_against_checkout(cwd, checkout_id),
            )? {
                HolderDecision::Detected => holders.push(HolderProcess { pid, image }),
                HolderDecision::Clear => {}
            }
        }
        Ok(holders)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::os::windows::process::CommandExt as _;
        use std::process::{Child, Command, Stdio};
        use windows_sys::Win32::System::Threading::DETACHED_PROCESS;

        struct ChildGuard(Option<Child>);

        impl ChildGuard {
            fn new(child: Child) -> Self {
                Self(Some(child))
            }

            fn id(&self) -> u32 {
                self.0.as_ref().expect("child present").id()
            }

            fn try_wait(&mut self) -> io::Result<Option<std::process::ExitStatus>> {
                self.0.as_mut().expect("child present").try_wait()
            }

            fn stop(&mut self) {
                if let Some(mut child) = self.0.take() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }

        impl Drop for ChildGuard {
            fn drop(&mut self) {
                self.stop();
            }
        }

        fn system_findstr_path() -> PathBuf {
            let root = std::env::var_os("SystemRoot")
                .map_or_else(|| PathBuf::from(r"C:\Windows"), PathBuf::from);
            root.join("System32").join("findstr.exe")
        }

        fn syswow64_findstr_path() -> PathBuf {
            let root = std::env::var_os("SystemRoot")
                .map_or_else(|| PathBuf::from(r"C:\Windows"), PathBuf::from);
            root.join("SysWOW64").join("findstr.exe")
        }

        fn spawn_waiter(program: &Path, cwd: &Path) -> ChildGuard {
            let child = Command::new(program)
                .arg("$^")
                .current_dir(cwd)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(DETACHED_PROCESS)
                .spawn()
                .expect("spawn waiting helper");
            ChildGuard::new(child)
        }

        fn world_sid() -> UserSid {
            let mut buf = vec![0u8; usize::try_from(SECURITY_MAX_SID_SIZE).unwrap_or(68)];
            let mut size = u32::try_from(buf.len()).expect("sid size fits u32");
            // SAFETY: `buf` has capacity `SECURITY_MAX_SID_SIZE` for `CreateWellKnownSid`.
            let ok = unsafe {
                CreateWellKnownSid(
                    WinWorldSid,
                    ptr::null_mut(),
                    buf.as_mut_ptr().cast(),
                    &raw mut size,
                )
            };
            assert_ne!(ok, 0, "CreateWellKnownSid failed");
            buf.truncate(usize::try_from(size).expect("sid length fits usize"));
            UserSid::Raw(buf)
        }

        #[test]
        fn windows_file_id_containment_distinguishes_siblings_and_follows_ancestors() {
            let parent = tempfile::tempdir().expect("parent tempdir");
            let checkout = parent.path().join("wt");
            let nested = checkout.join("sub").join("deep");
            let sibling = parent.path().join("wt2");
            let sibling_nested = sibling.join("sub");
            std::fs::create_dir_all(&nested).expect("create nested dir");
            std::fs::create_dir_all(&sibling_nested).expect("create sibling dir");

            let checkout_id = checkout_file_id(&checkout).expect("checkout file id");
            let sibling_id = checkout_file_id(&sibling).expect("sibling file id");
            assert_ne!(checkout_id, sibling_id);

            assert_eq!(
                classify_path_against_checkout(&checkout, checkout_id),
                Containment::Inside
            );
            assert_eq!(
                classify_path_against_checkout(&nested, checkout_id),
                Containment::Inside
            );
            assert_eq!(
                classify_path_against_checkout(
                    &checkout.join("deleted_sub").join("nested"),
                    checkout_id
                ),
                Containment::Inside
            );
            assert_eq!(
                classify_path_against_checkout(&sibling, checkout_id),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout(&sibling_nested, checkout_id),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout(parent.path(), checkout_id),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout(Path::new("relative_nonexistent_path"), checkout_id),
                Containment::Unknown
            );

            let regular_file = parent.path().join("marker.txt");
            std::fs::write(&regular_file, b"x").expect("write marker file");
            assert!(
                checkout_file_id(&regular_file).is_err(),
                "regular file must not qualify as checkout directory"
            );

            let zero_info = FILE_ID_INFO::default();
            assert_eq!(
                file_id_from_file_id_info(&zero_info),
                Err(ERROR_INVALID_DATA)
            );

            let mut zero_vol = zero_info;
            zero_vol.FileId.Identifier[0] = 1;
            assert_eq!(
                file_id_from_file_id_info(&zero_vol),
                Err(ERROR_INVALID_DATA)
            );

            let mut zero_index = zero_info;
            zero_index.VolumeSerialNumber = 1;
            assert_eq!(
                file_id_from_file_id_info(&zero_index),
                Err(ERROR_INVALID_DATA)
            );

            let mut valid_info = zero_info;
            valid_info.VolumeSerialNumber = 1;
            valid_info.FileId.Identifier[0] = 1;
            assert_eq!(
                file_id_from_file_id_info(&valid_info),
                Ok(FileId {
                    volume_serial: 1,
                    file_id: [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                })
            );
        }

        #[cfg(target_pointer_width = "64")]
        #[test]
        fn windows_wow64_cwd_fallback_only_before_peb32_bootstrap() {
            let peb32_path = PathBuf::from(r"C:\work\peb32");
            let peb64_path = PathBuf::from(r"C:\work\peb64");

            assert_eq!(
                resolve_wow64_cwd(Wow64CwdRead::Path(peb32_path.clone()), || {
                    panic!("PEB64 fallback must not run when PEB32 returned a path")
                }),
                Some(peb32_path)
            );
            assert_eq!(
                resolve_wow64_cwd(Wow64CwdRead::NotBootstrapped, || Some(peb64_path.clone())),
                Some(peb64_path)
            );
            assert_eq!(
                resolve_wow64_cwd(Wow64CwdRead::Unverified, || {
                    panic!("PEB64 fallback must not run after PEB32 bootstrap fails")
                }),
                None
            );
        }

        #[tokio::test]
        async fn windows_cwd_holder_detect_refuses_without_terminating_and_names_pid_and_image() {
            let checkout_dir = tempfile::tempdir().expect("checkout tempdir");
            let outside_dir = tempfile::tempdir().expect("outside tempdir");
            let findstr = system_findstr_path();

            let mut holder = spawn_waiter(&findstr, checkout_dir.path());
            let holder_pid = holder.id();
            let wow64_path = syswow64_findstr_path();
            let mut wow64_holder = wow64_path
                .is_file()
                .then(|| spawn_waiter(&wow64_path, checkout_dir.path()));
            let wow64_pid = wow64_holder.as_ref().map(ChildGuard::id);
            let mut bystander = spawn_waiter(&findstr, outside_dir.path());
            let bystander_pid = bystander.id();
            let mut wow64_bystander = wow64_path
                .is_file()
                .then(|| spawn_waiter(&wow64_path, outside_dir.path()));
            let wow64_bystander_pid = wow64_bystander.as_ref().map(ChildGuard::id);

            let err = super::super::sweep(checkout_dir.path())
                .await
                .expect_err("active holders must refuse removal");
            let rendered = err.to_string();
            match &err {
                ProcError::HoldersDetected { holders } => {
                    assert!(
                        holders.iter().any(|entry| {
                            entry.pid == holder_pid
                                && entry
                                    .image
                                    .as_deref()
                                    .is_some_and(|name| name.eq_ignore_ascii_case("findstr.exe"))
                        }),
                        "missing 64-bit holder {holder_pid} in {holders:?}"
                    );
                    if let Some(pid) = wow64_pid {
                        assert!(
                            holders.iter().any(|entry| {
                                entry.pid == pid
                                    && entry.image.as_deref().is_some_and(|name| {
                                        name.eq_ignore_ascii_case("findstr.exe")
                                    })
                            }),
                            "missing WOW64 holder {pid} in {holders:?}"
                        );
                        assert!(
                            rendered.contains(&pid.to_string()),
                            "rendered error missing WOW64 pid {pid}: {rendered}"
                        );
                    }
                    assert!(
                        holders.iter().all(|entry| entry.pid != bystander_pid),
                        "outside sibling {bystander_pid} must not be reported: {holders:?}"
                    );
                    if let Some(pid) = wow64_bystander_pid {
                        assert!(
                            holders.iter().all(|entry| entry.pid != pid),
                            "outside WOW64 bystander {pid} must not be reported: {holders:?}"
                        );
                    }
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
            assert!(
                rendered.contains(&holder_pid.to_string()),
                "rendered error missing holder pid {holder_pid}: {rendered}"
            );
            assert!(
                rendered.to_ascii_lowercase().contains("findstr.exe"),
                "rendered error missing image name: {rendered}"
            );

            assert!(
                holder.try_wait().expect("poll 64-bit holder").is_none(),
                "64-bit holder must stay alive after detect-and-refuse"
            );
            if let Some(wow64) = wow64_holder.as_mut() {
                assert!(
                    wow64.try_wait().expect("poll WOW64 holder").is_none(),
                    "WOW64 holder must stay alive after detect-and-refuse"
                );
            }
            assert!(
                bystander.try_wait().expect("poll bystander").is_none(),
                "outside sibling must stay alive"
            );
            if let Some(wow64) = wow64_bystander.as_mut() {
                assert!(
                    wow64.try_wait().expect("poll WOW64 bystander").is_none(),
                    "outside WOW64 bystander must stay alive"
                );
            }

            holder.stop();
            if let Some(mut wow64) = wow64_holder.take() {
                wow64.stop();
            }

            super::super::sweep(checkout_dir.path())
                .await
                .expect("sweep with only outside siblings must succeed");
            assert!(
                bystander
                    .try_wait()
                    .expect("poll bystander after clear")
                    .is_none(),
                "outside sibling must remain alive"
            );
            if let Some(wow64) = wow64_bystander.as_mut() {
                assert!(
                    wow64
                        .try_wait()
                        .expect("poll WOW64 bystander after clear")
                        .is_none(),
                    "outside WOW64 bystander must remain alive"
                );
            }
        }

        #[test]
        fn non_local_and_remote_paths_return_unknown_without_filesystem_open() {
            let checkout_id = FileId {
                volume_serial: 0x1122_3344_5566_7788,
                file_id: [1; 16],
            };
            let panic_resolve = |p: &Path| -> io::Result<PathBuf> {
                panic!(
                    "canonicalize must not run on non-local path: {}",
                    p.display()
                )
            };
            let panic_open = |p: &Path, _: bool| -> std::result::Result<FileId, u32> {
                panic!(
                    "CreateFileW must not run on non-local path: {}",
                    p.display()
                )
            };

            for non_local in [
                r"\\192.0.2.1\share\dir",
                r"\\?\UNC\192.0.2.1\share\dir",
                r"\\.\PhysicalDrive0",
                r"\\?\Volume{00000000-0000-0000-0000-000000000000}\dir",
                r"\\?\GLOBALROOT\Device\Mup\192.0.2.1\share\dir",
                r"\\?\GLOBALROOT\Device\LanmanRedirector\192.0.2.1\share\dir",
                r"\Device\HarddiskVolume1\dir",
                "relative\\dir",
            ] {
                assert_eq!(
                    classify_path_against_checkout_with(
                        Path::new(non_local),
                        checkout_id,
                        |_| DRIVE_FIXED,
                        panic_resolve,
                        panic_open,
                    ),
                    Containment::Unknown,
                    "{non_local}"
                );
            }

            // A mapped network drive (`DRIVE_REMOTE`) is classified Unknown before
            // canonicalize or CreateFileW is invoked.
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"Z:\mapped\dir"),
                    checkout_id,
                    |drive| {
                        assert_eq!(drive, b'Z');
                        DRIVE_REMOTE
                    },
                    panic_resolve,
                    panic_open,
                ),
                Containment::Unknown
            );
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"\\?\Z:\mapped\dir"),
                    checkout_id,
                    |_| DRIVE_REMOTE,
                    panic_resolve,
                    panic_open,
                ),
                Containment::Unknown
            );
        }

        #[test]
        fn cross_logon_process_fails_closed_before_vm_read_access_denied() {
            let decision = decide_cwd_holder(
                4242,
                false,
                false,
                true,
                || Ok(CwdRead::AccessDenied),
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(decision, HolderDecision::Detected);

            let skipped_vm_read = decide_cwd_holder(
                4242,
                false,
                false,
                true,
                || panic!("cross-logon holder must fail closed before PROCESS_VM_READ"),
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(skipped_vm_read, HolderDecision::Detected);

            let exited = decide_cwd_holder(
                4242,
                false,
                false,
                false,
                || panic!("exited cross-logon process must not attempt PROCESS_VM_READ"),
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(exited, HolderDecision::Clear);

            let same_logon_denied = decide_cwd_holder(
                4243,
                true,
                false,
                false,
                || Ok(CwdRead::AccessDenied),
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(same_logon_denied, HolderDecision::Clear);

            let linked_elevated_denied = decide_cwd_holder(
                4244,
                false,
                true,
                false,
                || Ok(CwdRead::AccessDenied),
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(linked_elevated_denied, HolderDecision::Clear);
        }

        #[test]
        fn file_id_128_distinguishes_upper_64_bits_and_rejects_zero() {
            let a = FILE_ID_INFO {
                VolumeSerialNumber: 0xAABB_CCDD_EEFF_0011,
                FileId: FILE_ID_128 {
                    Identifier: [1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0, 0, 0, 0, 1],
                },
            };

            let mut b = a;
            b.FileId.Identifier[15] = 2;

            let id_a = file_id_from_file_id_info(&a).expect("valid 128-bit id A");
            let id_b = file_id_from_file_id_info(&b).expect("valid 128-bit id B");
            assert_ne!(
                id_a, id_b,
                "128-bit FileIdInfo values sharing the lower 64 bits must remain distinct"
            );

            let mut zero_vol = a;
            zero_vol.VolumeSerialNumber = 0;
            assert_eq!(
                file_id_from_file_id_info(&zero_vol),
                Err(ERROR_INVALID_DATA)
            );

            let mut zero_id = a;
            zero_id.FileId.Identifier = [0u8; 16];
            assert_eq!(file_id_from_file_id_info(&zero_id), Err(ERROR_INVALID_DATA));
        }

        #[tokio::test]
        async fn windows_executable_inside_checkout_refuses_without_terminating() {
            let checkout_dir = tempfile::tempdir().expect("checkout tempdir");
            let outside_dir = tempfile::tempdir().expect("outside tempdir");
            let copied_exe = checkout_dir.path().join("findstr.exe");
            std::fs::copy(system_findstr_path(), &copied_exe).expect("copy findstr.exe");

            let mut exe_holder = spawn_waiter(&copied_exe, outside_dir.path());
            let exe_pid = exe_holder.id();
            let mut bystander = spawn_waiter(&system_findstr_path(), outside_dir.path());
            let bystander_pid = bystander.id();

            let err = super::super::sweep(checkout_dir.path())
                .await
                .expect_err("executable inside checkout must refuse removal");
            match &err {
                ProcError::HoldersDetected { holders } => {
                    assert!(
                        holders.iter().any(|entry| {
                            entry.pid == exe_pid
                                && entry
                                    .image
                                    .as_deref()
                                    .is_some_and(|name| name.eq_ignore_ascii_case("findstr.exe"))
                        }),
                        "missing executable holder {exe_pid} in {holders:?}"
                    );
                    assert!(
                        holders.iter().all(|entry| entry.pid != bystander_pid),
                        "outside bystander {bystander_pid} must not be reported: {holders:?}"
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
            assert!(
                exe_holder.try_wait().expect("poll exe holder").is_none(),
                "executable holder must stay alive after detect-and-refuse"
            );
            assert!(
                bystander.try_wait().expect("poll bystander").is_none(),
                "outside bystander must stay alive"
            );

            exe_holder.stop();
            super::super::sweep(checkout_dir.path())
                .await
                .expect("sweep after stopping exe holder must succeed");
        }

        #[test]
        fn windows_mismatched_sid_ignored_and_mismatched_logon_session_fails_closed() {
            let checkout_dir = tempfile::tempdir().expect("checkout tempdir");
            let outside_dir = tempfile::tempdir().expect("outside tempdir");
            let checkout_id = checkout_file_id(checkout_dir.path()).expect("checkout file id");
            let mut holder = spawn_waiter(&system_findstr_path(), checkout_dir.path());
            let mut outside = spawn_waiter(&system_findstr_path(), outside_dir.path());
            let holder_pid = holder.id();
            let outside_pid = outside.id();
            let excluded = excluded_pids().expect("excluded pids");
            let current = current_token_identity().expect("current token identity");

            let other_user = TokenIdentity {
                user_sid: world_sid(),
                logon_id: current.logon_id,
                linked_elevated_logon_id: None,
            };
            let found_other_user =
                scan_holders(checkout_id, &excluded, &other_user).expect("scan other SID");
            assert!(
                found_other_user.iter().all(|entry| entry.pid != holder_pid),
                "mismatched SID must not report holder"
            );

            let other_session = TokenIdentity {
                user_sid: current.user_sid,
                logon_id: LogonId {
                    low: current.logon_id.low.wrapping_add(1),
                    high: current.logon_id.high,
                },
                linked_elevated_logon_id: None,
            };
            let found_other_session = scan_holders(checkout_id, &excluded, &other_session)
                .expect("scan mismatched logon session");
            assert!(
                found_other_session.iter().any(|entry| {
                    entry.pid == outside_pid
                        && entry
                            .image
                            .as_deref()
                            .is_some_and(|name| name.eq_ignore_ascii_case("findstr.exe"))
                }),
                "same-user different-logon process {outside_pid} must fail closed: {found_other_session:?}"
            );

            assert!(
                holder.try_wait().expect("poll holder").is_none(),
                "holder must remain alive"
            );
            assert!(
                outside.try_wait().expect("poll outside").is_none(),
                "outside child must remain alive"
            );
        }

        #[test]
        fn windows_caller_and_ancestors_excluded_and_incomplete_chain_fails_closed() {
            let self_pid = std::process::id();
            let err_none = excluded_pids_from(self_pid, None).unwrap_err();
            assert!(matches!(err_none, ProcError::Io { .. }), "{err_none:?}");

            let err_incomplete = excluded_pids_from(
                self_pid,
                Some((
                    1,
                    ParentChain {
                        chain: vec![(10, 1)],
                        stop: ParentChainStop::Incomplete,
                    },
                )),
            )
            .unwrap_err();
            assert!(
                matches!(err_incomplete, ProcError::Io { .. }),
                "{err_incomplete:?}"
            );

            let err_denied = excluded_pids_from(
                self_pid,
                Some((
                    1,
                    ParentChain {
                        chain: vec![(10, 1)],
                        stop: ParentChainStop::AccessDenied,
                    },
                )),
            )
            .unwrap_err();
            assert!(matches!(err_denied, ProcError::Io { .. }), "{err_denied:?}");

            let complete = excluded_pids_from(
                self_pid,
                Some((
                    1,
                    ParentChain {
                        chain: vec![(10, 1)],
                        stop: ParentChainStop::Root,
                    },
                )),
            )
            .expect("root-terminated chain must succeed");
            assert!(complete.contains(&0));
            assert!(complete.contains(&SYSTEM_PID));
            assert!(complete.contains(&self_pid));
            assert!(complete.contains(&10));

            let walked = identity::walk_parent_chain_current(ANCESTOR_WALK_DEPTH)
                .expect("walk current parent chain");
            let excluded = excluded_pids().expect("excluded pids");
            assert!(excluded.contains(&0));
            assert!(excluded.contains(&SYSTEM_PID));
            assert!(excluded.contains(&self_pid));
            for (ancestor_pid, _) in walked.1.chain {
                assert!(excluded.contains(&ancestor_pid));
            }

            let cwd = std::env::current_dir().expect("current dir");
            let checkout_id = checkout_file_id(&cwd).expect("checkout file id");
            let current = current_token_identity().expect("current token identity");
            let holders = scan_holders(checkout_id, &excluded, &current).expect("scan cwd");
            assert!(
                holders.iter().all(|entry| !excluded.contains(&entry.pid)),
                "excluded caller or ancestor appeared in scan"
            );
        }

        #[test]
        fn windows_holders_detected_returns_sorted_deduped_holders_with_names() {
            let mut scans = 0usize;
            let err = super::super::sweep_windows_with(|| {
                scans += 1;
                Ok(vec![
                    HolderProcess {
                        pid: 420,
                        image: None,
                    },
                    HolderProcess {
                        pid: 105,
                        image: None,
                    },
                    HolderProcess {
                        pid: 420,
                        image: Some("tool.exe".to_owned()),
                    },
                ])
            })
            .unwrap_err();

            assert_eq!(scans, 1);
            assert_eq!(
                err.to_string(),
                "worktree has active process holders: 105 (unknown), 420 (tool.exe)"
            );
            match err {
                ProcError::HoldersDetected { holders } => {
                    assert_eq!(
                        holders,
                        vec![
                            HolderProcess {
                                pid: 105,
                                image: None,
                            },
                            HolderProcess {
                                pid: 420,
                                image: Some("tool.exe".to_owned()),
                            },
                        ]
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
        }
    }
}
