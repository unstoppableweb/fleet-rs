//! Processes whose working directory or executable is inside a worktree.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::collections::HashSet;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::io;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::path::{Component, Path, PathBuf};
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::time::Duration;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::time::Instant;

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use crate::error::ProcError;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::identity;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use crate::identity::StartTime;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::sys::{self, Sig};

#[cfg(any(target_os = "linux", target_os = "macos"))]
const TERM_GRACE: Duration = Duration::from_secs(2);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const TERM_POLL_INTERVAL: Duration = Duration::from_millis(50);
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
const KILL_EXIT_GRACE: Duration = Duration::from_millis(500);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const KILL_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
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

/// Stop same-user processes whose cwd or executable is inside `path`.
///
/// The checkout and each process path are canonicalized before component-wise
/// comparison. The caller's process, its ancestors, and on Unix its process
/// group are excluded. On Unix, matching processes receive SIGTERM, up to two
/// seconds to exit, then SIGKILL. On Windows, matching same-SID processes are
/// terminated after handle-verified creation-time and SID checks and waited
/// under a shared exit grace deadline. Every termination is guarded by a fresh
/// identity check, and the sweep fails if enumeration fails or any holder
/// remains afterward.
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
    let checkout = std::fs::canonicalize(path).map_err(|source| ProcError::Io {
        context: "canonicalizing worktree checkout",
        source: io::Error::new(source.kind(), format!("{}: {source}", path.display())),
    })?;
    let excluded = platform::excluded_pids()?;
    let current_user = platform::current_user_sid()?;
    sweep_windows_with(
        || platform::scan_holders(&checkout, &excluded, &current_user),
        |process| platform::terminate_if_same(process, &current_user),
        |handles| platform::wait_handles_shared_deadline(handles, KILL_EXIT_GRACE),
    )
}

#[cfg(windows)]
fn sweep_windows_with<H>(
    mut scan: impl FnMut() -> crate::Result<Vec<ProcessIdentity>>,
    mut terminate: impl FnMut(&ProcessIdentity) -> Option<H>,
    mut wait: impl FnMut(&[H]),
) -> crate::Result<()> {
    let initial = scan()?;
    if !initial.is_empty() {
        let mut terminated = Vec::with_capacity(initial.len());
        for process in &initial {
            if let Some(handle) = terminate(process) {
                terminated.push(handle);
            }
        }
        if !terminated.is_empty() {
            wait(&terminated);
        }
    }

    let remaining = scan()?;
    if !remaining.is_empty() {
        let mut pids: Vec<_> = remaining.into_iter().map(|process| process.pid).collect();
        pids.sort_unstable();
        pids.dedup();
        return Err(ProcError::HoldersRemain { pids });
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
    use std::time::{Duration, Instant};

    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INSUFFICIENT_BUFFER, ERROR_INVALID_PARAMETER,
        ERROR_NO_MORE_FILES, GetLastError, HANDLE, INVALID_HANDLE_VALUE, STILL_ACTIVE,
    };
    use windows_sys::Win32::Globalization::{CSTR_EQUAL, CompareStringOrdinal};
    #[cfg(test)]
    use windows_sys::Win32::Security::{CreateWellKnownSid, SECURITY_MAX_SID_SIZE, WinWorldSid};
    use windows_sys::Win32::Security::{
        EqualSid, GetTokenInformation, IsValidSid, PSID, TOKEN_QUERY, TOKEN_USER, TokenUser,
    };
    use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Diagnostics::Debug::ReadProcessMemory;
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
        TH32CS_SNAPPROCESS,
    };
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Threading::PROCESS_VM_READ;
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetExitCodeProcess, OpenProcess, OpenProcessToken,
        PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_TERMINATE, QueryFullProcessImageNameW,
        TerminateProcess, WaitForSingleObject,
    };

    use crate::error::{ProcError, Result};
    use crate::identity::{self, ParentChain, StartTime};
    use crate::win_job;

    use super::{ProcessIdentity, canonicalize_path_or_missing_tail};

    const SYSTEM_PID: u32 = 4;
    const ANCESTOR_WALK_DEPTH: usize = 64;
    const INITIAL_IMAGE_NAME_CAP: usize = 1024;
    const MAX_IMAGE_NAME_CAP: usize = 32_768;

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

    pub(super) enum UserSid {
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
        let mut excluded = HashSet::with_capacity(chain.chain.len() + 3);
        excluded.insert(0);
        excluded.insert(SYSTEM_PID);
        excluded.insert(self_pid);
        for (pid, _) in chain.chain {
            excluded.insert(pid);
        }
        Ok(excluded)
    }

    fn eq_wide_ci(a: &[u16], b: &[u16]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        if a.is_empty() {
            return true;
        }
        let Ok(len) = i32::try_from(a.len()) else {
            return false;
        };
        // SAFETY: `a` and `b` both hold `len` valid UTF-16 code units for this call.
        unsafe { CompareStringOrdinal(a.as_ptr(), len, b.as_ptr(), len, 1) == CSTR_EQUAL }
    }

    fn normalize_windows_wide(path: &Path) -> Vec<u16> {
        let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
        let sep = u16::from(b'\\');
        let is_sep = |u: u16| u == sep || u == u16::from(b'/');
        let eq_ascii = |slice: &[u16], lit: &[u8]| {
            slice.len() == lit.len()
                && slice
                    .iter()
                    .zip(lit)
                    .all(|(&w, &b)| u8::try_from(w).is_ok_and(|c| c.eq_ignore_ascii_case(&b)))
        };
        let is_drive = |slice: &[u16]| {
            slice.len() >= 2
                && u8::try_from(slice[0]).is_ok_and(|c| c.is_ascii_alphabetic())
                && slice[1] == u16::from(b':')
        };

        let mut wide = if raw.len() >= 8 && eq_ascii(&raw[..8], br"\\?\UNC\") {
            let mut out = Vec::with_capacity(raw.len() - 6);
            out.extend_from_slice(&[sep, sep]);
            out.extend_from_slice(&raw[8..]);
            out
        } else if raw.len() >= 7
            && eq_ascii(&raw[..4], br"\\?\")
            && is_drive(&raw[4..])
            && is_sep(raw[6])
        {
            raw[4..].to_vec()
        } else {
            raw
        };

        for unit in &mut wide {
            if *unit == u16::from(b'/') {
                *unit = sep;
            }
        }

        // Collapse duplicate internal separators while keeping a leading `\\` UNC prefix.
        let mut collapsed = Vec::with_capacity(wide.len());
        let is_unc = wide.len() >= 2 && wide[0] == sep && wide[1] == sep;
        let start = if is_unc {
            collapsed.push(sep);
            collapsed.push(sep);
            2
        } else {
            0
        };
        for &unit in &wide[start..] {
            if unit == sep && collapsed.last() == Some(&sep) {
                continue;
            }
            collapsed.push(unit);
        }

        let keep_trailing_sep = |s: &[u16]| {
            (s.len() == 3 && is_drive(s) && s[2] == sep) || (s.len() == 1 && s[0] == sep)
        };
        while collapsed.len() > 1
            && collapsed.last() == Some(&sep)
            && !keep_trailing_sep(&collapsed)
        {
            collapsed.pop();
        }
        collapsed
    }

    pub(super) fn path_is_inside_checkout(path: &Path, checkout: &Path) -> bool {
        let candidate = normalize_windows_wide(path);
        let root = normalize_windows_wide(checkout);
        if root.is_empty() || candidate.len() < root.len() {
            return false;
        }
        let sep = u16::from(b'\\');
        if root.last() == Some(&sep) {
            return eq_wide_ci(&candidate[..root.len()], &root);
        }
        eq_wide_ci(&candidate[..root.len()], &root)
            && (candidate.len() == root.len() || candidate[root.len()] == sep)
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
        if has_sync {
            return identity::handle_is_alive(handle);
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

    fn query_token_user_sid(process: HANDLE) -> std::result::Result<UserSid, u32> {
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
            return Err(ERROR_INVALID_PARAMETER);
        }
        // SAFETY: Reads the thread-local Win32 error set by `GetTokenInformation`.
        let err = unsafe { GetLastError() };
        if err != ERROR_INSUFFICIENT_BUFFER
            || usize::try_from(needed).unwrap_or(0) < size_of::<TOKEN_USER>()
        {
            return Err(err);
        }
        let needed_usize = usize::try_from(needed).map_err(|_| ERROR_INVALID_PARAMETER)?;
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
            return Err(ERROR_INVALID_PARAMETER);
        }
        // SAFETY: `GetTokenInformation` succeeded and initialized `TOKEN_USER` at `buf`.
        let sid = unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid };
        // SAFETY: `sid` points into `buf` (or is null, which is rejected first).
        if sid.is_null() || unsafe { IsValidSid(sid) == 0 } {
            return Err(ERROR_INVALID_PARAMETER);
        }
        Ok(UserSid::Token(buf))
    }

    pub(super) fn current_user_sid() -> Result<UserSid> {
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for the current process.
        let current = unsafe { GetCurrentProcess() };
        query_token_user_sid(current).map_err(|code| ProcError::Io {
            context: "querying current Windows user SID",
            source: io::Error::from_raw_os_error(code.cast_signed()),
        })
    }

    fn process_user_sid(handle: BorrowedHandle<'_>) -> std::result::Result<Option<UserSid>, u32> {
        match query_token_user_sid(handle.as_raw_handle().cast()) {
            Ok(sid) => Ok(Some(sid)),
            Err(ERROR_ACCESS_DENIED | ERROR_INVALID_PARAMETER) => Ok(None),
            Err(code) => Err(code),
        }
    }

    fn snapshot_pids() -> Result<Vec<u32>> {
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

        let mut pids = Vec::new();
        let mut seen = HashSet::new();
        loop {
            if seen.insert(entry.th32ProcessID) {
                pids.push(entry.th32ProcessID);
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
        Ok(pids)
    }

    fn query_process_image_path(handle: BorrowedHandle<'_>) -> Option<PathBuf> {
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
                    0,
                    buf.as_mut_ptr(),
                    &raw mut len,
                )
            };
            if ok != 0 {
                let written = usize::try_from(len).ok()?;
                if written == 0 || written > buf.len() {
                    return None;
                }
                return Some(PathBuf::from(OsString::from_wide(&buf[..written])));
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
    fn read_wow64_peb_cwd(handle: BorrowedHandle<'_>, peb32: usize) -> Option<PathBuf> {
        let params_addr = peb32.checked_add(PEB32_PROCESS_PARAMETERS_OFFSET)?;
        let params_ptr = usize::try_from(read_remote_u32(handle, params_addr)?).ok()?;
        if params_ptr == 0 {
            return None;
        }
        let flags = read_remote_u32(handle, params_ptr.checked_add(PARAMS_FLAGS_OFFSET)?)?;
        if (flags & RTL_USER_PROC_PARAMS_NORMALIZED) == 0 {
            return None;
        }
        let mut us_bytes = [0u8; size_of::<UnicodeString32>()];
        let dos_path_addr = params_ptr.checked_add(PARAMS32_CURRENT_DIRECTORY_DOS_PATH_OFFSET)?;
        if !read_remote_bytes(handle, dos_path_addr, &mut us_bytes) {
            return None;
        }
        let length = u16::from_ne_bytes([us_bytes[0], us_bytes[1]]);
        let maximum_length = u16::from_ne_bytes([us_bytes[2], us_bytes[3]]);
        let buffer = u32::from_ne_bytes([us_bytes[4], us_bytes[5], us_bytes[6], us_bytes[7]]);
        read_remote_wide_string(
            handle,
            length,
            maximum_length,
            usize::try_from(buffer).ok()?,
        )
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
        current_user: &UserSid,
    ) -> Option<PathBuf> {
        let base_access = PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ;
        let (handle, has_sync) = open_process_with_sync_fallback(pid, base_access).ok()?;
        if !handle_is_running(handle.as_handle(), has_sync) {
            return None;
        }
        if win_job::process_creation_time(handle.as_handle()).ok() != Some(expected_start) {
            return None;
        }
        let sid = process_user_sid(handle.as_handle()).ok().flatten()?;
        if !sid.equals(current_user) {
            return None;
        }

        let mut wow64_peb: usize = 0;
        let mut ret_len = 0u32;
        let wow64_len = u32::try_from(size_of::<usize>()).ok()?;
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
        if wow64_status < 0 {
            return None;
        }
        let cwd = if wow64_peb != 0 {
            read_wow64_peb_cwd(handle.as_handle(), wow64_peb)?
        } else {
            read_native64_peb_cwd(handle.as_handle())?
        };

        if !handle_is_running(handle.as_handle(), has_sync) {
            return None;
        }
        if win_job::process_creation_time(handle.as_handle()).ok() != Some(expected_start) {
            return None;
        }
        Some(cwd)
    }

    #[cfg(not(target_pointer_width = "64"))]
    fn read_process_cwd(
        _pid: u32,
        _expected_start: StartTime,
        _current_user: &UserSid,
    ) -> Option<PathBuf> {
        None
    }

    fn canonicalize_candidate_path(path: PathBuf) -> PathBuf {
        canonicalize_path_or_missing_tail(&path).unwrap_or(path)
    }

    pub(super) fn scan_holders(
        checkout: &Path,
        excluded: &HashSet<u32>,
        current_user: &UserSid,
    ) -> Result<Vec<ProcessIdentity>> {
        let pids = snapshot_pids()?;
        let mut holders = Vec::new();
        for pid in pids {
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
            let Ok(Some(proc_sid)) = process_user_sid(handle.as_handle()) else {
                continue;
            };
            if !proc_sid.equals(current_user) {
                continue;
            }

            let exe_matches = query_process_image_path(handle.as_handle())
                .map(canonicalize_candidate_path)
                .is_some_and(|exe| path_is_inside_checkout(&exe, checkout));
            if exe_matches {
                if handle_is_running(handle.as_handle(), has_sync)
                    && win_job::process_creation_time(handle.as_handle()).ok() == Some(start_time)
                {
                    holders.push(ProcessIdentity { pid, start_time });
                }
                continue;
            }

            drop(handle);

            let cwd_matches = read_process_cwd(pid, start_time, current_user)
                .map(canonicalize_candidate_path)
                .is_some_and(|cwd| path_is_inside_checkout(&cwd, checkout));
            if cwd_matches {
                holders.push(ProcessIdentity { pid, start_time });
            }
        }
        Ok(holders)
    }

    pub(super) fn terminate_if_same(
        process: &ProcessIdentity,
        current_user: &UserSid,
    ) -> Option<OwnedHandle> {
        let access = PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_TERMINATE | SYNCHRONIZE;
        let handle = open_process_raw(process.pid, access).ok()?;
        if !identity::handle_is_alive(handle.as_handle()) {
            return None;
        }
        if win_job::process_creation_time(handle.as_handle()).ok() != Some(process.start_time) {
            return None;
        }
        let sid = process_user_sid(handle.as_handle()).ok().flatten()?;
        if !sid.equals(current_user) {
            return None;
        }
        // SAFETY: `handle` is an owned process handle with `PROCESS_TERMINATE`
        // verified for liveness, creation time, and user SID immediately above.
        let _ = unsafe { TerminateProcess(handle.as_raw_handle().cast(), 1) };
        Some(handle)
    }

    pub(super) fn wait_handles_shared_deadline(handles: &[OwnedHandle], grace: Duration) {
        let deadline = Instant::now() + grace;
        for handle in handles {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let timeout_ms = u32::try_from(remaining.as_millis()).unwrap_or(u32::MAX);
            // SAFETY: `handle` is a valid owned process handle opened with `SYNCHRONIZE`.
            let _ = unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), timeout_ms) };
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::os::windows::process::CommandExt as _;
        use std::process::{Child, Command, Stdio};
        use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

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

            fn wait(&mut self) -> io::Result<std::process::ExitStatus> {
                self.0.as_mut().expect("child present").wait()
            }
        }

        impl Drop for ChildGuard {
            fn drop(&mut self) {
                if let Some(mut child) = self.0.take() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }

        fn system_findstr_path() -> PathBuf {
            let root = std::env::var_os("SystemRoot")
                .map_or_else(|| PathBuf::from(r"C:\Windows"), PathBuf::from);
            root.join("System32").join("findstr.exe")
        }

        fn spawn_blocker(program: &Path, cwd: &Path) -> ChildGuard {
            let child = Command::new(program)
                .arg("$^")
                .current_dir(cwd)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .expect("spawn blocking helper");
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
        fn windows_path_containment_matrix() {
            let checkout = Path::new("\\\\?\\C:\\Work\\Caf\u{00e9}\\wt");
            assert!(path_is_inside_checkout(
                Path::new("C:\\Work\\Caf\u{00e9}\\wt"),
                checkout
            ));
            assert!(path_is_inside_checkout(
                Path::new("c:/WORK/CAF\u{00c9}/WT/sub/file.exe"),
                checkout
            ));
            assert!(path_is_inside_checkout(
                Path::new("\\\\?\\c:\\work\\caf\u{00c9}\\wt\\"),
                checkout
            ));
            assert!(!path_is_inside_checkout(
                Path::new("C:\\Work\\Caf\u{00e9}\\wt2"),
                checkout
            ));
            assert!(!path_is_inside_checkout(
                Path::new("C:\\Work\\Caf\u{00e9}\\wt2\\sub"),
                checkout
            ));

            let drive_root = Path::new(r"\\?\C:\");
            assert!(path_is_inside_checkout(Path::new(r"c:\"), drive_root));
            assert!(path_is_inside_checkout(
                Path::new(r"C:\any\sub"),
                drive_root
            ));
            assert!(!path_is_inside_checkout(Path::new(r"D:\any"), drive_root));

            let unc_checkout = Path::new(r"\\?\UNC\server\share\wt");
            assert!(path_is_inside_checkout(
                Path::new(r"\\SERVER\SHARE\WT\nested"),
                unc_checkout
            ));
            assert!(!path_is_inside_checkout(
                Path::new(r"\\SERVER\SHARE\WT2\nested"),
                unc_checkout
            ));
            assert!(path_is_inside_checkout(
                Path::new(r"\\SERVER\SHARE\nested"),
                Path::new(r"\\?\UNC\server\share\")
            ));
            assert!(path_is_inside_checkout(
                Path::new(r"\\server\share"),
                Path::new(r"\\?\UNC\server\share\")
            ));
            assert!(path_is_inside_checkout(
                Path::new(r"\\?\UNC\server\share\"),
                Path::new(r"\\server\share")
            ));
            assert!(!path_is_inside_checkout(
                Path::new(r"\\SERVER\SHARE2\nested"),
                Path::new(r"\\?\UNC\server\share\")
            ));
            assert!(!path_is_inside_checkout(
                Path::new(r"\\server\share2\nested"),
                Path::new(r"\\server\share")
            ));

            // Canonicalizing a path whose tail no longer exists keeps containment.
            let dir = tempfile::tempdir().expect("tempdir");
            let canon_root = dir.path().canonicalize().expect("canonicalize tempdir");
            let missing_tail = dir.path().join("deleted_sub").join("nested");
            let resolved =
                canonicalize_path_or_missing_tail(&missing_tail).expect("resolve missing tail");
            assert!(path_is_inside_checkout(&resolved, &canon_root));
        }

        fn syswow64_findstr_path() -> PathBuf {
            let root = std::env::var_os("SystemRoot")
                .map_or_else(|| PathBuf::from(r"C:\Windows"), PathBuf::from);
            root.join("SysWOW64").join("findstr.exe")
        }

        #[tokio::test]
        async fn windows_cwd_holder_sweep_stops_holder_and_keeps_outside_sibling() {
            let checkout_dir = tempfile::tempdir().expect("checkout tempdir");
            let outside_dir = tempfile::tempdir().expect("outside tempdir");
            let findstr = system_findstr_path();

            let mut holder = spawn_blocker(&findstr, checkout_dir.path());
            let wow64_path = syswow64_findstr_path();
            let mut wow64_holder = wow64_path
                .is_file()
                .then(|| spawn_blocker(&wow64_path, checkout_dir.path()));
            let mut bystander = spawn_blocker(&findstr, outside_dir.path());

            super::super::sweep(checkout_dir.path())
                .await
                .expect("sweep checkout");

            let holder_status = holder.wait().expect("wait terminated holder");
            assert!(!holder_status.success());
            if let Some(mut wow64) = wow64_holder.take() {
                let wow64_status = wow64.wait().expect("wait terminated WOW64 holder");
                assert!(!wow64_status.success());
            }
            assert!(
                bystander.try_wait().expect("poll bystander").is_none(),
                "outside sibling must stay alive"
            );
        }

        #[tokio::test]
        async fn windows_executable_inside_checkout_holder_sweep() {
            let checkout_dir = tempfile::tempdir().expect("checkout tempdir");
            let outside_dir = tempfile::tempdir().expect("outside tempdir");
            let copied_exe = checkout_dir.path().join("findstr.exe");
            std::fs::copy(system_findstr_path(), &copied_exe).expect("copy findstr.exe");

            let mut exe_holder = spawn_blocker(&copied_exe, outside_dir.path());
            let mut bystander = spawn_blocker(&system_findstr_path(), outside_dir.path());

            super::super::sweep(checkout_dir.path())
                .await
                .expect("sweep exe holder");

            let status = exe_holder.wait().expect("wait terminated exe holder");
            assert!(!status.success());
            assert!(
                bystander.try_wait().expect("poll bystander").is_none(),
                "outside bystander must stay alive"
            );
        }

        #[test]
        fn windows_mismatched_sid_never_discovers_or_terminates_child() {
            let checkout_dir = tempfile::tempdir().expect("checkout tempdir");
            let checkout = checkout_dir.path().canonicalize().expect("canonicalize");
            let mut child = spawn_blocker(&system_findstr_path(), checkout_dir.path());
            let pid = child.id();
            let start_time = identity::process_start_time(pid).expect("child start time");
            let excluded = excluded_pids().expect("excluded pids");
            let other_sid = world_sid();

            let found =
                scan_holders(&checkout, &excluded, &other_sid).expect("scan with mismatched SID");
            assert!(
                found.iter().all(|proc| proc.pid != pid),
                "mismatched SID must not discover owned child"
            );
            assert!(
                terminate_if_same(&ProcessIdentity { pid, start_time }, &other_sid).is_none(),
                "mismatched SID must refuse termination"
            );
            assert!(
                child.try_wait().expect("poll child").is_none(),
                "child must remain alive after mismatched-SID check"
            );
        }

        #[test]
        fn windows_reused_pid_creation_time_mismatch_refuses_and_match_terminates() {
            let checkout_dir = tempfile::tempdir().expect("checkout tempdir");
            let mut child = spawn_blocker(&system_findstr_path(), checkout_dir.path());
            let pid = child.id();
            let real_start = identity::process_start_time(pid).expect("child start time");
            let current_user = current_user_sid().expect("current user SID");

            let wrong_identity = ProcessIdentity {
                pid,
                start_time: real_start.wrapping_add(1),
            };
            assert!(
                terminate_if_same(&wrong_identity, &current_user).is_none(),
                "creation-time mismatch must refuse termination"
            );
            assert!(
                child
                    .try_wait()
                    .expect("poll child after mismatch")
                    .is_none(),
                "child must remain alive after creation-time mismatch"
            );

            let right_identity = ProcessIdentity {
                pid,
                start_time: real_start,
            };
            let handle = terminate_if_same(&right_identity, &current_user)
                .expect("matching identity must terminate child");
            wait_handles_shared_deadline(&[handle], super::super::KILL_EXIT_GRACE);
            let status = child.wait().expect("wait terminated child");
            assert!(!status.success());
        }

        #[test]
        fn windows_caller_and_ancestors_excluded_and_missing_chain_fails_closed() {
            let err = excluded_pids_from(std::process::id(), None).unwrap_err();
            assert!(matches!(err, ProcError::Io { .. }), "{err:?}");

            let walked = identity::walk_parent_chain_current(ANCESTOR_WALK_DEPTH)
                .expect("walk current parent chain");
            let excluded = excluded_pids().expect("excluded pids");
            assert!(excluded.contains(&0));
            assert!(excluded.contains(&SYSTEM_PID));
            assert!(excluded.contains(&std::process::id()));
            for (ancestor_pid, _) in walked.1.chain {
                assert!(excluded.contains(&ancestor_pid));
            }

            let cwd = std::env::current_dir().expect("current dir");
            let checkout = cwd.canonicalize().expect("canonicalize cwd");
            let current_user = current_user_sid().expect("current user SID");
            let holders = scan_holders(&checkout, &excluded, &current_user).expect("scan cwd");
            assert!(
                holders.iter().all(|proc| !excluded.contains(&proc.pid)),
                "excluded caller or ancestor appeared in scan"
            );
        }

        #[test]
        fn windows_holders_remain_returns_sorted_deduped_pids() {
            let mut scans = 0usize;
            let mut terminated_pids = Vec::new();
            let mut waited_count = 0usize;

            let err = super::super::sweep_windows_with(
                || {
                    scans += 1;
                    Ok(vec![
                        ProcessIdentity {
                            pid: 420,
                            start_time: 10,
                        },
                        ProcessIdentity {
                            pid: 105,
                            start_time: 20,
                        },
                        ProcessIdentity {
                            pid: 420,
                            start_time: 10,
                        },
                    ])
                },
                |process| {
                    terminated_pids.push(process.pid);
                    Some(process.pid)
                },
                |handles| {
                    waited_count = handles.len();
                },
            )
            .unwrap_err();

            assert_eq!(scans, 2);
            assert_eq!(terminated_pids, vec![420, 105, 420]);
            assert_eq!(waited_count, 3);
            match err {
                ProcError::HoldersRemain { pids } => assert_eq!(pids, vec![105, 420]),
                other => panic!("expected HoldersRemain, got {other:?}"),
            }
        }
    }
}
