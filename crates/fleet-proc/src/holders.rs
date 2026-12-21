//! Processes whose working directory or executable is inside a worktree.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::collections::HashSet;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::io;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::path::Path;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::{Component, PathBuf};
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

#[cfg(any(target_os = "linux", target_os = "macos"))]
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
/// On Windows, this function detects active or unverifiable same-user processes
/// holding `path` by walking local disk paths component by component and
/// matching 128-bit directory file identity without terminating processes,
/// returning [`ProcError::HoldersDetected`] with each process ID and executable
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
    use std::mem::{MaybeUninit, align_of, offset_of, size_of};
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::windows::io::{
        AsHandle as _, AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle,
    };
    use std::path::{Path, PathBuf};
    use std::ptr;

    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INSUFFICIENT_BUFFER, ERROR_INVALID_DATA,
        ERROR_INVALID_PARAMETER, ERROR_NO_MORE_FILES, GetLastError, HANDLE, INVALID_HANDLE_VALUE,
        LUID, STILL_ACTIVE,
    };
    #[cfg(test)]
    use windows_sys::Win32::Security::{CreateWellKnownSid, SECURITY_MAX_SID_SIZE, WinWorldSid};
    use windows_sys::Win32::Security::{
        EqualSid, GetTokenInformation, IsValidSid, PSID, TOKEN_ELEVATION, TOKEN_QUERY,
        TOKEN_STATISTICS, TOKEN_USER, TokenElevation, TokenStatistics, TokenUIAccess, TokenUser,
    };
    #[cfg(test)]
    use windows_sys::Win32::Storage::FileSystem::FILE_ID_128;
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_ATTRIBUTE_TAG_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_ID_INFO, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FileAttributeTagInfo,
        FileIdInfo, GetDriveTypeW, GetFileInformationByHandleEx, OPEN_EXISTING, QueryDosDeviceW,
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

    const SYSTEM_PID: u32 = 4;
    const ANCESTOR_WALK_DEPTH: usize = 64;
    const INITIAL_IMAGE_NAME_CAP: usize = 1024;
    const MAX_IMAGE_NAME_CAP: usize = 32_768;
    const INITIAL_DOS_DEVICE_CAP: usize = 1024;
    const MAX_DOS_DEVICE_CAP: usize = 32_768;
    const MAX_REPARSE_HOPS: usize = 16;

    const DRIVE_REMOVABLE: u32 = 2;
    const DRIVE_FIXED: u32 = 3;
    #[cfg(test)]
    const DRIVE_REMOTE: u32 = 4;
    const DRIVE_RAMDISK: u32 = 6;

    const FILE_LIST_DIRECTORY: u32 = 0x0000_0001;
    const FILE_TRAVERSE: u32 = 0x0000_0020;
    const FILE_READ_ATTRIBUTES: u32 = 0x0000_0080;
    const FILE_OPEN: u32 = 0x0000_0001;
    const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
    const FILE_SYNCHRONOUS_IO_NONALERT: u32 = 0x0000_0020;
    const FILE_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const OBJ_CASE_INSENSITIVE: u32 = 0x0000_0040;

    const FILE_FS_DEVICE_INFORMATION_CLASS: u32 = 4;
    const FILE_ID_EXTD_DIRECTORY_INFORMATION_CLASS: u32 = 60;
    const FILE_DEVICE_DISK: u32 = 0x0000_0007;
    const FILE_REMOTE_DEVICE: u32 = 0x0000_0010;

    const FSCTL_GET_REPARSE_POINT: u32 = 0x0009_00A8;
    const MAXIMUM_REPARSE_DATA_BUFFER_SIZE: usize = 16 * 1024;
    const IO_REPARSE_TAG_MOUNT_POINT: u32 = 0xA000_0003;
    const IO_REPARSE_TAG_SYMLINK: u32 = 0xA000_000C;
    const IO_REPARSE_TAG_WOF: u32 = 0x8000_0017;
    const SYMLINK_FLAG_RELATIVE: u32 = 0x0000_0001;

    const STATUS_SUCCESS: i32 = 0;
    const STATUS_ACCESS_DENIED: i32 = 0xC000_0022_u32.cast_signed();
    const STATUS_OBJECT_NAME_NOT_FOUND: i32 = 0xC000_0034_u32.cast_signed();
    const STATUS_OBJECT_PATH_NOT_FOUND: i32 = 0xC000_003A_u32.cast_signed();
    const STATUS_NAME_TOO_LONG: i32 = 0xC000_0106_u32.cast_signed();

    const PROCESS_PROTECTION_INFORMATION_CLASS: u32 = 61;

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

    #[repr(C)]
    struct NtUnicodeString {
        length: u16,
        maximum_length: u16,
        buffer: *mut u16,
    }
    const _: () = assert!(size_of::<NtUnicodeString>() == 2 * size_of::<usize>());

    #[repr(C)]
    struct ObjectAttributes {
        length: u32,
        root_directory: HANDLE,
        object_name: *mut NtUnicodeString,
        attributes: u32,
        security_descriptor: *mut c_void,
        security_quality_of_service: *mut c_void,
    }
    const _: () = assert!(size_of::<ObjectAttributes>() == 6 * size_of::<usize>());

    #[repr(C)]
    struct IoStatusBlock {
        status_or_pointer: usize,
        information: usize,
    }
    const _: () = assert!(size_of::<IoStatusBlock>() == 2 * size_of::<usize>());

    #[repr(C)]
    struct FileFsDeviceInformation {
        device_type: u32,
        characteristics: u32,
    }
    const _: () = assert!(size_of::<FileFsDeviceInformation>() == 8);

    #[repr(C)]
    struct FileIdExtdDirInfoHeader {
        next_entry_offset: u32,
        file_index: u32,
        creation_time: i64,
        last_access_time: i64,
        last_write_time: i64,
        change_time: i64,
        end_of_file: i64,
        allocation_size: i64,
        file_attributes: u32,
        file_name_length: u32,
        ea_size: u32,
        reparse_point_tag: u32,
        file_id: [u8; 16],
    }
    const _: () = assert!(size_of::<FileIdExtdDirInfoHeader>() == 88);
    const _: () = assert!(offset_of!(FileIdExtdDirInfoHeader, file_attributes) == 56);
    const _: () = assert!(offset_of!(FileIdExtdDirInfoHeader, file_name_length) == 60);
    const _: () = assert!(offset_of!(FileIdExtdDirInfoHeader, reparse_point_tag) == 68);
    const _: () = assert!(offset_of!(FileIdExtdDirInfoHeader, file_id) == 72);

    #[repr(C)]
    struct ReparseDataHeader {
        reparse_tag: u32,
        reparse_data_length: u16,
        reserved: u16,
    }
    const _: () = assert!(size_of::<ReparseDataHeader>() == 8);
    const _: () = assert!(offset_of!(ReparseDataHeader, reparse_tag) == 0);
    const _: () = assert!(offset_of!(ReparseDataHeader, reparse_data_length) == 4);

    #[repr(C)]
    struct SymbolicLinkReparseHeader {
        substitute_name_offset: u16,
        substitute_name_length: u16,
        print_name_offset: u16,
        print_name_length: u16,
        flags: u32,
    }
    const _: () = assert!(size_of::<SymbolicLinkReparseHeader>() == 12);
    const _: () = assert!(offset_of!(SymbolicLinkReparseHeader, flags) == 8);

    #[repr(C)]
    struct MountPointReparseHeader {
        substitute_name_offset: u16,
        substitute_name_length: u16,
        print_name_offset: u16,
        print_name_length: u16,
    }
    const _: () = assert!(size_of::<MountPointReparseHeader>() == 8);
    const _: () = assert!(offset_of!(MountPointReparseHeader, substitute_name_length) == 2);

    #[repr(transparent)]
    struct PsProtection(u8);
    const _: () = assert!(size_of::<PsProtection>() == 1);
    const _: () = assert!(align_of::<PsProtection>() == 1);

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

    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtCreateFile(
            file_handle: *mut HANDLE,
            desired_access: u32,
            object_attributes: *mut ObjectAttributes,
            io_status_block: *mut IoStatusBlock,
            allocation_size: *mut i64,
            file_attributes: u32,
            share_access: u32,
            create_disposition: u32,
            create_options: u32,
            ea_buffer: *mut c_void,
            ea_length: u32,
        ) -> i32;

        fn NtQueryVolumeInformationFile(
            file_handle: HANDLE,
            io_status_block: *mut IoStatusBlock,
            fs_information: *mut c_void,
            length: u32,
            fs_information_class: u32,
        ) -> i32;

        fn NtQueryDirectoryFile(
            file_handle: HANDLE,
            event: HANDLE,
            apc_routine: *mut c_void,
            apc_context: *mut c_void,
            io_status_block: *mut IoStatusBlock,
            file_information: *mut c_void,
            length: u32,
            file_information_class: u32,
            return_single_entry: u8,
            file_name: *mut NtUnicodeString,
            restart_scan: u8,
        ) -> i32;

        fn NtQueryInformationProcess(
            process_handle: HANDLE,
            process_information_class: u32,
            process_information: *mut c_void,
            process_information_length: u32,
            return_length: *mut u32,
        ) -> i32;
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn DeviceIoControl(
            device: HANDLE,
            io_control_code: u32,
            in_buffer: *const c_void,
            in_buffer_size: u32,
            out_buffer: *mut c_void,
            out_buffer_size: u32,
            bytes_returned: *mut u32,
            overlapped: *mut c_void,
        ) -> i32;
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(super) struct FileId {
        volume_serial: u64,
        file_id: [u8; 16],
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum HolderState {
        Clear,
        Holder,
        Unknown,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct ProtectedHelperTraits {
        same_logon: bool,
        elevated: bool,
        exe_outside: bool,
        kernel_protected: bool,
        ui_access: bool,
    }

    /// Returns `true` only for a non-elevated, same-logon Windows OS helper
    /// whose executable is verified outside the checkout and whose kernel
    /// protection (`ProcessProtectionInformation`) or `TokenUIAccess` denies
    /// `PROCESS_VM_READ`.
    ///
    /// Elevated processes (`TokenElevation != 0`), cross-logon processes,
    /// processes without an outside executable, and non-protected processes
    /// return `false` so unreadable working directories stay
    /// [`HolderState::Unknown`].
    const fn is_non_elevated_os_protected_helper(traits: ProtectedHelperTraits) -> bool {
        traits.same_logon
            && !traits.elevated
            && traits.exe_outside
            && (traits.kernel_protected || traits.ui_access)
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
    }

    enum CwdRead {
        Path(PathBuf),
        Exited,
        AccessDenied,
        Unverified,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct CwdDecisionContext {
        pid: u32,
        same_logon: bool,
        still_running_other_logon: bool,
        exe_state: Containment,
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

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum LocalRoot {
        Drive(u8),
        HarddiskVolume(Vec<u16>),
    }

    impl LocalRoot {
        fn root_wide_nul(&self) -> Vec<u16> {
            match self {
                Self::Drive(drive) => vec![
                    u16::from(b'\\'),
                    u16::from(b'\\'),
                    u16::from(b'?'),
                    u16::from(b'\\'),
                    u16::from(*drive),
                    u16::from(b':'),
                    u16::from(b'\\'),
                    0,
                ],
                Self::HarddiskVolume(digits) => {
                    const PREFIX: &[u8] = br"\\?\GLOBALROOT\Device\HarddiskVolume";
                    let mut out = Vec::with_capacity(PREFIX.len() + digits.len() + 2);
                    out.extend(PREFIX.iter().map(|&b| u16::from(b)));
                    out.extend_from_slice(digits);
                    out.push(u16::from(b'\\'));
                    out.push(0);
                    out
                }
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ParsedLocalPath {
        root: LocalRoot,
        comps: Vec<Vec<u16>>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct HandleAttrTag {
        file_attributes: u32,
        reparse_tag: u32,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct DirEntryIdentity {
        file_attributes: u32,
        file_id: [u8; 16],
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum ReparseTarget {
        RelativeSymlink(Vec<u16>),
        Absolute(Vec<u16>),
    }

    trait WalkOps {
        type Handle;

        fn drive_type(&self, drive: u8) -> u32;
        fn query_dos_device(&self, drive: u8) -> Option<Vec<u16>>;
        fn open_root(&self, root: &LocalRoot) -> std::result::Result<Self::Handle, u32>;
        fn is_local_disk_volume(&self, handle: &Self::Handle) -> bool;
        fn open_relative(
            &self,
            parent: &Self::Handle,
            name: &[u16],
            desired_access: u32,
            create_options: u32,
        ) -> std::result::Result<Self::Handle, i32>;
        fn query_dir_entry(
            &self,
            list_handle: &Self::Handle,
            comp: &[u16],
        ) -> std::result::Result<DirEntryIdentity, i32>;
        fn attr_tag(&self, handle: &Self::Handle) -> std::result::Result<HandleAttrTag, u32>;
        fn file_id(&self, handle: &Self::Handle) -> std::result::Result<FileId, u32>;
        fn read_reparse_target(
            &self,
            handle: &Self::Handle,
            expected_tag: u32,
        ) -> Option<ReparseTarget>;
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

    fn is_dot_or_dotdot(seg: &[u16]) -> bool {
        seg == [u16::from(b'.')] || seg == [u16::from(b'.'), u16::from(b'.')]
    }

    fn contains_wildcard(seg: &[u16]) -> bool {
        seg.iter().any(|&u| {
            matches!(
                u,
                0x002A /* '*' */
                    | 0x003F /* '?' */
                    | 0x003C /* '<' */
                    | 0x003E /* '>' */
                    | 0x0022 /* '"' */
            )
        })
    }

    fn split_strict_components(tail: &[u16], allow_forward_slash: bool) -> Option<Vec<Vec<u16>>> {
        let is_sep =
            |u: u16| u == u16::from(b'\\') || (allow_forward_slash && u == u16::from(b'/'));
        if !allow_forward_slash && tail.contains(&u16::from(b'/')) {
            return None;
        }
        let mut end = tail.len();
        while end > 0 && is_sep(tail[end - 1]) {
            end -= 1;
        }
        let trimmed = &tail[..end];
        if trimmed.is_empty() {
            return Some(Vec::new());
        }
        let mut comps = Vec::new();
        for seg in trimmed.split(|&u| is_sep(u)) {
            if seg.is_empty() {
                if allow_forward_slash {
                    continue;
                }
                return None;
            }
            if seg.contains(&0) || seg.contains(&u16::from(b':')) || is_dot_or_dotdot(seg) {
                return None;
            }
            comps.push(seg.to_vec());
        }
        Some(comps)
    }

    fn parse_harddisk_volume_tail(tail: &[u16]) -> Option<(Vec<u16>, &[u16])> {
        let digits = tail
            .iter()
            .take_while(|&&u| u8::try_from(u).is_ok_and(|b| b.is_ascii_digit()))
            .count();
        if digits == 0 {
            return None;
        }
        let rest = &tail[digits..];
        if rest.is_empty() {
            Some((tail[..digits].to_vec(), &[]))
        } else if rest[0] == u16::from(b'\\') {
            Some((tail[..digits].to_vec(), &rest[1..]))
        } else {
            None
        }
    }

    /// Parses a Windows input path before any filesystem open, accepting only
    /// local drive-rooted paths (`C:\...`, `\\?\C:\...`) and local NT disk
    /// volume paths (`\\?\GLOBALROOT\Device\HarddiskVolume<N>\...`).
    fn parse_input_local_path(path: &Path) -> Option<ParsedLocalPath> {
        const GLOBAL_HARDDISK: &[u8] = br"\\?\GLOBALROOT\Device\HarddiskVolume";
        const VERBATIM_PREFIX: &[u8] = br"\\?\";

        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.is_empty() || wide.contains(&0) {
            return None;
        }

        if starts_with_ascii_ignore_case(&wide, GLOBAL_HARDDISK) {
            let (digits, rest) = parse_harddisk_volume_tail(&wide[GLOBAL_HARDDISK.len()..])?;
            let comps = split_strict_components(rest, false)?;
            return Some(ParsedLocalPath {
                root: LocalRoot::HarddiskVolume(digits),
                comps,
            });
        }

        let (rest, allow_forward_slash) = if starts_with_ascii_ignore_case(&wide, VERBATIM_PREFIX) {
            (&wide[VERBATIM_PREFIX.len()..], false)
        } else if wide.len() >= 2
            && matches!(wide[0], 0x5C | 0x2F)
            && matches!(wide[1], 0x5C | 0x2F)
        {
            return None;
        } else {
            (&wide[..], true)
        };

        if rest.len() < 3 {
            return None;
        }
        let drive = u8::try_from(rest[0]).ok()?;
        let sep_ok =
            rest[2] == u16::from(b'\\') || (allow_forward_slash && rest[2] == u16::from(b'/'));
        if !drive.is_ascii_alphabetic() || rest[1] != u16::from(b':') || !sep_ok {
            return None;
        }
        let comps = split_strict_components(&rest[3..], allow_forward_slash)?;
        Some(ParsedLocalPath {
            root: LocalRoot::Drive(drive.to_ascii_uppercase()),
            comps,
        })
    }

    fn parse_dos_device_harddisk_volume(target: &[u16]) -> Option<Vec<u16>> {
        const DEVICE_HARDDISK: &[u8] = br"\Device\HarddiskVolume";
        if !starts_with_ascii_ignore_case(target, DEVICE_HARDDISK) {
            return None;
        }
        let digits = &target[DEVICE_HARDDISK.len()..];
        if digits.is_empty()
            || !digits
                .iter()
                .all(|&u| u8::try_from(u).is_ok_and(|b| b.is_ascii_digit()))
        {
            return None;
        }
        Some(digits.to_vec())
    }

    fn parse_subst_dos_target(target: &[u16]) -> Option<(u8, Vec<Vec<u16>>)> {
        const NT_DOS_PREFIX: &[u8] = br"\??\";
        if target.contains(&0) || !starts_with_ascii_ignore_case(target, NT_DOS_PREFIX) {
            return None;
        }
        let rest = &target[NT_DOS_PREFIX.len()..];
        if rest.len() < 3 {
            return None;
        }
        let drive = u8::try_from(rest[0]).ok()?;
        if !drive.is_ascii_alphabetic() || rest[1] != u16::from(b':') || rest[2] != u16::from(b'\\')
        {
            return None;
        }
        let base_comps = split_strict_components(&rest[3..], false)?;
        Some((drive.to_ascii_uppercase(), base_comps))
    }

    fn parse_reparse_absolute_target(target: &[u16]) -> Option<ParsedLocalPath> {
        const NT_GLOBAL_HARDDISK: &[u8] = br"\??\GLOBALROOT\Device\HarddiskVolume";
        const DEVICE_HARDDISK: &[u8] = br"\Device\HarddiskVolume";
        const NT_DOS_PREFIX: &[u8] = br"\??\";
        const VERBATIM_PREFIX: &[u8] = br"\\?\";

        if target.is_empty() || target.contains(&0) {
            return None;
        }
        if starts_with_ascii_ignore_case(target, NT_GLOBAL_HARDDISK) {
            let (digits, rest) = parse_harddisk_volume_tail(&target[NT_GLOBAL_HARDDISK.len()..])?;
            let comps = split_strict_components(rest, false)?;
            return Some(ParsedLocalPath {
                root: LocalRoot::HarddiskVolume(digits),
                comps,
            });
        }
        if starts_with_ascii_ignore_case(target, DEVICE_HARDDISK) {
            let (digits, rest) = parse_harddisk_volume_tail(&target[DEVICE_HARDDISK.len()..])?;
            let comps = split_strict_components(rest, false)?;
            return Some(ParsedLocalPath {
                root: LocalRoot::HarddiskVolume(digits),
                comps,
            });
        }
        let rest = if starts_with_ascii_ignore_case(target, NT_DOS_PREFIX) {
            &target[NT_DOS_PREFIX.len()..]
        } else if starts_with_ascii_ignore_case(target, VERBATIM_PREFIX) {
            &target[VERBATIM_PREFIX.len()..]
        } else {
            target
        };
        if rest.len() < 3 {
            return None;
        }
        let drive = u8::try_from(rest[0]).ok()?;
        if !drive.is_ascii_alphabetic() || rest[1] != u16::from(b':') || rest[2] != u16::from(b'\\')
        {
            return None;
        }
        let comps = split_strict_components(&rest[3..], false)?;
        Some(ParsedLocalPath {
            root: LocalRoot::Drive(drive.to_ascii_uppercase()),
            comps,
        })
    }

    fn validate_and_resolve_local_root<O: WalkOps>(
        mut parsed: ParsedLocalPath,
        hops: &mut usize,
        ops: &O,
    ) -> Option<ParsedLocalPath> {
        loop {
            match parsed.root {
                LocalRoot::HarddiskVolume(_) => return Some(parsed),
                LocalRoot::Drive(drive) => {
                    if !is_local_drive_type(ops.drive_type(drive)) {
                        return None;
                    }
                    let dos_target = ops.query_dos_device(drive)?;
                    if parse_dos_device_harddisk_volume(&dos_target).is_some() {
                        return Some(parsed);
                    }
                    let (target_drive, mut base_comps) = parse_subst_dos_target(&dos_target)?;
                    *hops = hops.saturating_add(1);
                    if *hops > MAX_REPARSE_HOPS {
                        return None;
                    }
                    base_comps.extend(parsed.comps);
                    parsed = ParsedLocalPath {
                        root: LocalRoot::Drive(target_drive),
                        comps: base_comps,
                    };
                }
            }
        }
    }

    fn parse_reparse_data_buffer(buf: &[u8], expected_tag: u32) -> Option<ReparseTarget> {
        if buf.len() < size_of::<ReparseDataHeader>() {
            return None;
        }
        let tag = u32::from_ne_bytes(buf[0..4].try_into().ok()?);
        if tag != expected_tag {
            return None;
        }
        let data_len = usize::from(u16::from_ne_bytes(buf[4..6].try_into().ok()?));
        let total = size_of::<ReparseDataHeader>().checked_add(data_len)?;
        if total > buf.len() {
            return None;
        }
        let payload = &buf[size_of::<ReparseDataHeader>()..total];
        match tag {
            IO_REPARSE_TAG_SYMLINK => {
                if payload.len() < size_of::<SymbolicLinkReparseHeader>() {
                    return None;
                }
                let sub_off = usize::from(u16::from_ne_bytes(payload[0..2].try_into().ok()?));
                let sub_len = usize::from(u16::from_ne_bytes(payload[2..4].try_into().ok()?));
                let flags = u32::from_ne_bytes(payload[8..12].try_into().ok()?);
                let path_buf = &payload[size_of::<SymbolicLinkReparseHeader>()..];
                let sub_wide = decode_reparse_utf16_slice(path_buf, sub_off, sub_len)?;
                match flags {
                    0 => Some(ReparseTarget::Absolute(sub_wide)),
                    SYMLINK_FLAG_RELATIVE => Some(ReparseTarget::RelativeSymlink(sub_wide)),
                    _ => None,
                }
            }
            IO_REPARSE_TAG_MOUNT_POINT => {
                if payload.len() < size_of::<MountPointReparseHeader>() {
                    return None;
                }
                let sub_off = usize::from(u16::from_ne_bytes(payload[0..2].try_into().ok()?));
                let sub_len = usize::from(u16::from_ne_bytes(payload[2..4].try_into().ok()?));
                let path_buf = &payload[size_of::<MountPointReparseHeader>()..];
                let sub_wide = decode_reparse_utf16_slice(path_buf, sub_off, sub_len)?;
                Some(ReparseTarget::Absolute(sub_wide))
            }
            _ => None,
        }
    }

    fn decode_reparse_utf16_slice(
        path_buf: &[u8],
        byte_offset: usize,
        byte_len: usize,
    ) -> Option<Vec<u16>> {
        if byte_len == 0 || !byte_len.is_multiple_of(2) || !byte_offset.is_multiple_of(2) {
            return None;
        }
        let byte_end = byte_offset.checked_add(byte_len)?;
        if byte_end > path_buf.len() {
            return None;
        }
        let wide: Vec<u16> = path_buf[byte_offset..byte_end]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&pair| u16::from_ne_bytes(pair))
            .collect();
        (!wide.is_empty() && !wide.contains(&0)).then_some(wide)
    }

    fn resolve_reparse_path<O: WalkOps>(
        current: &ParsedLocalPath,
        idx: usize,
        target: ReparseTarget,
        hops: &mut usize,
        ops: &O,
    ) -> Option<ParsedLocalPath> {
        let remaining_tail = &current.comps[idx + 1..];
        match target {
            ReparseTarget::RelativeSymlink(sub_wide) => {
                if sub_wide.is_empty()
                    || sub_wide.contains(&0)
                    || matches!(sub_wide.first(), Some(&0x5C | &0x2F))
                {
                    return None;
                }
                let mut stack: Vec<Vec<u16>> = current.comps[..idx].to_vec();
                for seg in sub_wide.split(|&u| u == u16::from(b'\\') || u == u16::from(b'/')) {
                    if seg.is_empty() || seg == [u16::from(b'.')] {
                        continue;
                    }
                    if seg == [u16::from(b'.'), u16::from(b'.')] {
                        stack.pop()?;
                        continue;
                    }
                    if seg.contains(&0) || seg.contains(&u16::from(b':')) {
                        return None;
                    }
                    stack.push(seg.to_vec());
                }
                stack.extend(remaining_tail.iter().cloned());
                Some(ParsedLocalPath {
                    root: current.root.clone(),
                    comps: stack,
                })
            }
            ReparseTarget::Absolute(sub_wide) => {
                let mut next = parse_reparse_absolute_target(&sub_wide)?;
                next.comps.extend(remaining_tail.iter().cloned());
                validate_and_resolve_local_root(next, hops, ops)
            }
        }
    }

    fn drive_type_for_letter(drive: u8) -> u32 {
        let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
        // SAFETY: `root` is a null-terminated UTF-16 drive root path.
        unsafe { GetDriveTypeW(root.as_ptr()) }
    }

    fn query_dos_device_first(drive: u8) -> Option<Vec<u16>> {
        let device = [u16::from(drive), u16::from(b':'), 0];
        let mut cap = INITIAL_DOS_DEVICE_CAP;
        while cap <= MAX_DOS_DEVICE_CAP {
            let mut buf = vec![0u16; cap];
            let cap_u32 = u32::try_from(buf.len()).ok()?;
            // SAFETY: `device` is null-terminated UTF-16 and `buf` is writable for `cap_u32` units.
            let written = unsafe { QueryDosDeviceW(device.as_ptr(), buf.as_mut_ptr(), cap_u32) };
            if written != 0 {
                let len = usize::try_from(written).ok()?.min(buf.len());
                let slice = &buf[..len];
                let end = slice.iter().position(|&u| u == 0).unwrap_or(slice.len());
                return (end > 0).then(|| slice[..end].to_vec());
            }
            // SAFETY: Reads the thread-local Win32 error set by `QueryDosDeviceW`.
            let err = unsafe { GetLastError() };
            if err == ERROR_INSUFFICIENT_BUFFER {
                cap = cap.saturating_mul(2);
                continue;
            }
            return None;
        }
        None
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

    #[repr(C, align(8))]
    struct AlignedDirBuf([u8; 2048]);

    fn parse_file_id_extd_dir_info(buf: &[u8]) -> Option<DirEntryIdentity> {
        let header_len = size_of::<FileIdExtdDirInfoHeader>();
        if buf.len() < header_len {
            return None;
        }
        let attr_off = offset_of!(FileIdExtdDirInfoHeader, file_attributes);
        let name_len_off = offset_of!(FileIdExtdDirInfoHeader, file_name_length);
        let file_id_off = offset_of!(FileIdExtdDirInfoHeader, file_id);

        let file_attributes = u32::from_ne_bytes(buf[attr_off..attr_off + 4].try_into().ok()?);
        let file_name_len = usize::try_from(u32::from_ne_bytes(
            buf[name_len_off..name_len_off + 4].try_into().ok()?,
        ))
        .ok()?;
        let file_id: [u8; 16] = buf[file_id_off..file_id_off + 16].try_into().ok()?;
        if file_id == [0u8; 16] || file_name_len == 0 || !file_name_len.is_multiple_of(2) {
            return None;
        }
        let name_end = header_len.checked_add(file_name_len)?;
        if name_end > buf.len() {
            return None;
        }
        let returned_name: Vec<u16> = buf[header_len..name_end]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&pair| u16::from_ne_bytes(pair))
            .collect();
        if returned_name.contains(&0) || is_dot_or_dotdot(&returned_name) {
            return None;
        }
        Some(DirEntryIdentity {
            file_attributes,
            file_id,
        })
    }

    struct WinFsOps;

    impl WalkOps for WinFsOps {
        type Handle = OwnedHandle;

        fn drive_type(&self, drive: u8) -> u32 {
            drive_type_for_letter(drive)
        }

        fn query_dos_device(&self, drive: u8) -> Option<Vec<u16>> {
            query_dos_device_first(drive)
        }

        fn open_root(&self, root: &LocalRoot) -> std::result::Result<Self::Handle, u32> {
            let wide = root.root_wide_nul();
            let access = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
            let share = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
            let flags = FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT;
            // SAFETY: `wide` is null-terminated UTF-16 alive for this call.
            let raw = unsafe {
                CreateFileW(
                    wide.as_ptr(),
                    access,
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

        fn is_local_disk_volume(&self, handle: &Self::Handle) -> bool {
            let mut iosb = IoStatusBlock {
                status_or_pointer: 0,
                information: 0,
            };
            let mut info = MaybeUninit::<FileFsDeviceInformation>::zeroed();
            let Ok(len) = u32::try_from(size_of::<FileFsDeviceInformation>()) else {
                return false;
            };
            // SAFETY: `handle` is a valid open handle and `info` is writable for `len` bytes.
            let status = unsafe {
                NtQueryVolumeInformationFile(
                    handle.as_raw_handle().cast(),
                    &raw mut iosb,
                    info.as_mut_ptr().cast(),
                    len,
                    FILE_FS_DEVICE_INFORMATION_CLASS,
                )
            };
            if status < 0 {
                return false;
            }
            // SAFETY: `NtQueryVolumeInformationFile` succeeded and initialized `info`.
            let info = unsafe { info.assume_init() };
            info.device_type == FILE_DEVICE_DISK && (info.characteristics & FILE_REMOTE_DEVICE) == 0
        }

        fn open_relative(
            &self,
            parent: &Self::Handle,
            name: &[u16],
            desired_access: u32,
            create_options: u32,
        ) -> std::result::Result<Self::Handle, i32> {
            let Some(byte_len) = name
                .len()
                .checked_mul(2)
                .and_then(|n| u16::try_from(n).ok())
            else {
                return Err(STATUS_NAME_TOO_LONG);
            };
            let mut name_buf = name.to_vec();
            let mut us = NtUnicodeString {
                length: byte_len,
                maximum_length: byte_len,
                buffer: if name_buf.is_empty() {
                    ptr::null_mut()
                } else {
                    name_buf.as_mut_ptr()
                },
            };
            let Ok(oa_len) = u32::try_from(size_of::<ObjectAttributes>()) else {
                return Err(STATUS_ACCESS_DENIED);
            };
            let mut oa = ObjectAttributes {
                length: oa_len,
                root_directory: parent.as_raw_handle().cast(),
                object_name: &raw mut us,
                attributes: OBJ_CASE_INSENSITIVE,
                security_descriptor: ptr::null_mut(),
                security_quality_of_service: ptr::null_mut(),
            };
            let mut iosb = IoStatusBlock {
                status_or_pointer: 0,
                information: 0,
            };
            let mut raw: HANDLE = ptr::null_mut();
            let share = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
            // SAFETY: `parent` is a valid directory handle, `oa` points to live `us` and
            // `name_buf`, and `raw`/`iosb` are stack locals.
            let status = unsafe {
                NtCreateFile(
                    &raw mut raw,
                    desired_access,
                    &raw mut oa,
                    &raw mut iosb,
                    ptr::null_mut(),
                    0,
                    share,
                    FILE_OPEN,
                    create_options,
                    ptr::null_mut(),
                    0,
                )
            };
            if status < 0 {
                return Err(status);
            }
            if raw.is_null() || raw == INVALID_HANDLE_VALUE {
                return Err(STATUS_ACCESS_DENIED);
            }
            // SAFETY: `NtCreateFile` succeeded and returned an owned kernel handle.
            Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
        }

        fn query_dir_entry(
            &self,
            list_handle: &Self::Handle,
            comp: &[u16],
        ) -> std::result::Result<DirEntryIdentity, i32> {
            if comp.is_empty() || comp.contains(&0) || contains_wildcard(comp) {
                return Err(STATUS_OBJECT_NAME_NOT_FOUND);
            }
            let Some(byte_len) = comp
                .len()
                .checked_mul(2)
                .and_then(|n| u16::try_from(n).ok())
            else {
                return Err(STATUS_NAME_TOO_LONG);
            };
            let mut name_buf = comp.to_vec();
            let mut us = NtUnicodeString {
                length: byte_len,
                maximum_length: byte_len,
                buffer: name_buf.as_mut_ptr(),
            };
            let mut iosb = IoStatusBlock {
                status_or_pointer: 0,
                information: 0,
            };
            let mut raw_buf = AlignedDirBuf([0u8; 2048]);
            let buf_bytes = raw_buf.0.len();
            let Ok(buf_len) = u32::try_from(buf_bytes) else {
                return Err(STATUS_ACCESS_DENIED);
            };
            // SAFETY: `list_handle` is a valid directory handle with `FILE_LIST_DIRECTORY`,
            // `raw_buf` is 8-byte aligned and writable for `buf_len` bytes, and `us` points
            // to live `name_buf`.
            let status = unsafe {
                NtQueryDirectoryFile(
                    list_handle.as_raw_handle().cast(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    &raw mut iosb,
                    raw_buf.0.as_mut_ptr().cast(),
                    buf_len,
                    FILE_ID_EXTD_DIRECTORY_INFORMATION_CLASS,
                    1,
                    &raw mut us,
                    1,
                )
            };
            if status != STATUS_SUCCESS {
                return Err(status);
            }
            if iosb.information > buf_bytes {
                return Err(STATUS_OBJECT_NAME_NOT_FOUND);
            }
            parse_file_id_extd_dir_info(&raw_buf.0[..iosb.information])
                .ok_or(STATUS_OBJECT_NAME_NOT_FOUND)
        }

        fn attr_tag(&self, handle: &Self::Handle) -> std::result::Result<HandleAttrTag, u32> {
            let mut info = MaybeUninit::<FILE_ATTRIBUTE_TAG_INFO>::zeroed();
            let Ok(len) = u32::try_from(size_of::<FILE_ATTRIBUTE_TAG_INFO>()) else {
                return Err(ERROR_INVALID_PARAMETER);
            };
            // SAFETY: `handle` is a valid open handle and `info` is writable for `len` bytes.
            let ok = unsafe {
                GetFileInformationByHandleEx(
                    handle.as_raw_handle().cast(),
                    FileAttributeTagInfo,
                    info.as_mut_ptr().cast(),
                    len,
                )
            };
            if ok == 0 {
                // SAFETY: Reads the thread-local Win32 error set by `GetFileInformationByHandleEx`.
                return Err(unsafe { GetLastError() });
            }
            // SAFETY: `GetFileInformationByHandleEx(FileAttributeTagInfo)` succeeded.
            let info = unsafe { info.assume_init() };
            Ok(HandleAttrTag {
                file_attributes: info.FileAttributes,
                reparse_tag: info.ReparseTag,
            })
        }

        fn file_id(&self, handle: &Self::Handle) -> std::result::Result<FileId, u32> {
            file_id_for_handle(handle.as_handle())
        }

        fn read_reparse_target(
            &self,
            handle: &Self::Handle,
            expected_tag: u32,
        ) -> Option<ReparseTarget> {
            let mut buf = vec![0u8; MAXIMUM_REPARSE_DATA_BUFFER_SIZE];
            let buf_len = u32::try_from(buf.len()).ok()?;
            let mut returned = 0u32;
            // SAFETY: `handle` is a valid local reparse-point handle opened with
            // `FILE_OPEN_REPARSE_POINT`, and `buf` is writable for `buf_len` bytes.
            let ok = unsafe {
                DeviceIoControl(
                    handle.as_raw_handle().cast(),
                    FSCTL_GET_REPARSE_POINT,
                    ptr::null(),
                    0,
                    buf.as_mut_ptr().cast(),
                    buf_len,
                    &raw mut returned,
                    ptr::null_mut(),
                )
            };
            if ok == 0 {
                return None;
            }
            let returned_usize = usize::try_from(returned).ok()?;
            if returned_usize > buf.len() {
                return None;
            }
            parse_reparse_data_buffer(&buf[..returned_usize], expected_tag)
        }
    }

    fn checkout_file_id_with<O: WalkOps>(path: &Path, ops: &O) -> Result<FileId> {
        let invalid = |msg: String| ProcError::Io {
            context: "querying checkout directory identity",
            source: io::Error::new(io::ErrorKind::InvalidInput, msg),
        };
        let mut hops = 0usize;
        let Some(parsed) = parse_input_local_path(path)
            .and_then(|p| validate_and_resolve_local_root(p, &mut hops, ops))
        else {
            return Err(invalid(format!(
                "{}: checkout path is not a local disk path",
                path.display()
            )));
        };

        let mut current = parsed;
        'restart: loop {
            let mut cur_handle = ops.open_root(&current.root).map_err(|code| ProcError::Io {
                context: "querying checkout directory identity",
                source: io::Error::from_raw_os_error(code.cast_signed()),
            })?;
            if !ops.is_local_disk_volume(&cur_handle) {
                return Err(invalid(format!(
                    "{}: checkout volume is not a local disk",
                    path.display()
                )));
            }
            if current.comps.is_empty() {
                let tag = ops.attr_tag(&cur_handle).map_err(|code| ProcError::Io {
                    context: "querying checkout directory identity",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                })?;
                if (tag.file_attributes & FILE_ATTRIBUTE_DIRECTORY) == 0 {
                    return Err(invalid(format!("{}: not a directory", path.display())));
                }
                if (tag.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                    return Err(invalid(format!(
                        "{}: checkout path is a reparse point",
                        path.display()
                    )));
                }
                return ops.file_id(&cur_handle).map_err(|code| ProcError::Io {
                    context: "querying checkout directory identity",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                });
            }

            let mut idx = 0usize;
            while idx < current.comps.len() {
                let is_leaf = idx + 1 == current.comps.len();
                let next_handle =
                    open_relative_step(ops, &cur_handle, &current.comps[idx], is_leaf).map_err(
                        |status| ProcError::Io {
                            context: "querying checkout directory identity",
                            source: io::Error::other(format!(
                                "{}: NT status 0x{:08X}",
                                path.display(),
                                status.cast_unsigned()
                            )),
                        },
                    )?;
                let tag = ops.attr_tag(&next_handle).map_err(|code| ProcError::Io {
                    context: "querying checkout directory identity",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                })?;
                if (tag.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                    if is_leaf {
                        return Err(invalid(format!(
                            "{}: checkout path is a reparse point",
                            path.display()
                        )));
                    }
                    if !matches!(
                        tag.reparse_tag,
                        IO_REPARSE_TAG_SYMLINK | IO_REPARSE_TAG_MOUNT_POINT
                    ) {
                        return Err(invalid(format!(
                            "{}: unsupported ancestor reparse point",
                            path.display()
                        )));
                    }
                    hops = hops.saturating_add(1);
                    if hops > MAX_REPARSE_HOPS {
                        return Err(invalid(format!(
                            "{}: reparse hop limit exceeded",
                            path.display()
                        )));
                    }
                    let Some(target) = ops.read_reparse_target(&next_handle, tag.reparse_tag)
                    else {
                        return Err(invalid(format!(
                            "{}: unreadable ancestor reparse point",
                            path.display()
                        )));
                    };
                    let Some(next_path) =
                        resolve_reparse_path(&current, idx, target, &mut hops, ops)
                    else {
                        return Err(invalid(format!(
                            "{}: ancestor reparse target is not local",
                            path.display()
                        )));
                    };
                    current = next_path;
                    continue 'restart;
                }
                if (tag.file_attributes & FILE_ATTRIBUTE_DIRECTORY) == 0 {
                    return Err(invalid(format!("{}: not a directory", path.display())));
                }
                if is_leaf {
                    if !ops.is_local_disk_volume(&next_handle) {
                        return Err(invalid(format!(
                            "{}: checkout volume is not a local disk",
                            path.display()
                        )));
                    }
                    return ops.file_id(&next_handle).map_err(|code| ProcError::Io {
                        context: "querying checkout directory identity",
                        source: io::Error::from_raw_os_error(code.cast_signed()),
                    });
                }
                cur_handle = next_handle;
                idx += 1;
            }
        }
    }

    pub(super) fn checkout_file_id(path: &Path) -> Result<FileId> {
        checkout_file_id_with(path, &WinFsOps)
    }

    fn open_relative_step<O: WalkOps>(
        ops: &O,
        parent: &O::Handle,
        name: &[u16],
        is_leaf: bool,
    ) -> std::result::Result<O::Handle, i32> {
        let options = FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT;
        let attr_access = FILE_READ_ATTRIBUTES | SYNCHRONIZE;
        if is_leaf {
            return ops.open_relative(parent, name, attr_access, options);
        }
        match ops.open_relative(parent, name, FILE_TRAVERSE | attr_access, options) {
            Err(STATUS_ACCESS_DENIED) => ops.open_relative(parent, name, attr_access, options),
            other => other,
        }
    }

    fn classify_path_against_checkout(path: &Path, checkout_id: FileId) -> Containment {
        classify_path_against_checkout_with(path, checkout_id, &WinFsOps)
    }

    fn classify_path_against_checkout_with<O: WalkOps>(
        path: &Path,
        checkout_id: FileId,
        ops: &O,
    ) -> Containment {
        let mut hops = 0usize;
        let Some(mut current) = parse_input_local_path(path)
            .and_then(|p| validate_and_resolve_local_root(p, &mut hops, ops))
        else {
            return Containment::Unknown;
        };

        'restart: loop {
            let Ok(mut cur_handle) = ops.open_root(&current.root) else {
                return Containment::Unknown;
            };
            if !ops.is_local_disk_volume(&cur_handle) {
                return Containment::Unknown;
            }
            let Ok(root_id) = ops.file_id(&cur_handle) else {
                return Containment::Unknown;
            };
            if root_id == checkout_id {
                return Containment::Inside;
            }
            if current.comps.is_empty() {
                return Containment::Outside;
            }
            let mut cur_vol_serial = root_id.volume_serial;

            let mut idx = 0usize;
            while idx < current.comps.len() {
                let is_leaf = idx + 1 == current.comps.len();
                let step_handle =
                    match open_relative_step(ops, &cur_handle, &current.comps[idx], is_leaf) {
                        Ok(handle) => handle,
                        Err(STATUS_OBJECT_NAME_NOT_FOUND | STATUS_OBJECT_PATH_NOT_FOUND) => {
                            return Containment::Outside;
                        }
                        Err(STATUS_ACCESS_DENIED) if is_leaf => return Containment::Unknown,
                        Err(STATUS_ACCESS_DENIED) => {
                            let Ok(list_handle) = ops.open_relative(
                                &cur_handle,
                                &[],
                                FILE_LIST_DIRECTORY | SYNCHRONIZE,
                                FILE_DIRECTORY_FILE
                                    | FILE_OPEN_REPARSE_POINT
                                    | FILE_SYNCHRONOUS_IO_NONALERT,
                            ) else {
                                return Containment::Unknown;
                            };
                            let comp = &current.comps[idx];
                            let Ok(dir_entry) = ops.query_dir_entry(&list_handle, comp) else {
                                return Containment::Unknown;
                            };
                            if (dir_entry.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
                                || (dir_entry.file_attributes & FILE_ATTRIBUTE_DIRECTORY) == 0
                                || cur_vol_serial == 0
                                || dir_entry.file_id == [0u8; 16]
                            {
                                return Containment::Unknown;
                            }
                            let dir_id = FileId {
                                volume_serial: cur_vol_serial,
                                file_id: dir_entry.file_id,
                            };
                            if dir_id == checkout_id {
                                return Containment::Inside;
                            }

                            let next_idx = idx + 1;
                            let next_is_leaf = next_idx + 1 == current.comps.len();
                            let mut combined =
                                Vec::with_capacity(comp.len() + 1 + current.comps[next_idx].len());
                            combined.extend_from_slice(comp);
                            combined.push(u16::from(b'\\'));
                            combined.extend_from_slice(&current.comps[next_idx]);

                            let child_handle =
                                match open_relative_step(ops, &cur_handle, &combined, next_is_leaf)
                                {
                                    Ok(handle) => handle,
                                    Err(
                                        STATUS_OBJECT_NAME_NOT_FOUND | STATUS_OBJECT_PATH_NOT_FOUND,
                                    ) => {
                                        let Ok(rechecked) = ops.query_dir_entry(&list_handle, comp)
                                        else {
                                            return Containment::Unknown;
                                        };
                                        if (rechecked.file_attributes
                                            & FILE_ATTRIBUTE_REPARSE_POINT)
                                            == 0
                                            && (rechecked.file_attributes
                                                & FILE_ATTRIBUTE_DIRECTORY)
                                                != 0
                                            && rechecked.file_id == dir_entry.file_id
                                        {
                                            return Containment::Outside;
                                        }
                                        return Containment::Unknown;
                                    }
                                    Err(_) => return Containment::Unknown,
                                };
                            if !ops.is_local_disk_volume(&child_handle) {
                                return Containment::Unknown;
                            }
                            let Ok(rechecked) = ops.query_dir_entry(&list_handle, comp) else {
                                return Containment::Unknown;
                            };
                            if (rechecked.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
                                || (rechecked.file_attributes & FILE_ATTRIBUTE_DIRECTORY) == 0
                                || rechecked.file_id != dir_entry.file_id
                            {
                                return Containment::Unknown;
                            }
                            idx = next_idx;
                            child_handle
                        }
                        Err(_) => return Containment::Unknown,
                    };

                let step_is_leaf = idx + 1 == current.comps.len();
                let Ok(attr_tag) = ops.attr_tag(&step_handle) else {
                    return Containment::Unknown;
                };
                if (attr_tag.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) == 0 {
                    let Ok(id) = ops.file_id(&step_handle) else {
                        return Containment::Unknown;
                    };
                    if id == checkout_id {
                        return Containment::Inside;
                    }
                    if !step_is_leaf {
                        if (attr_tag.file_attributes & FILE_ATTRIBUTE_DIRECTORY) == 0 {
                            return Containment::Unknown;
                        }
                        cur_vol_serial = id.volume_serial;
                        cur_handle = step_handle;
                        idx += 1;
                        continue;
                    }
                    return Containment::Outside;
                }

                match attr_tag.reparse_tag {
                    IO_REPARSE_TAG_WOF => {
                        if !step_is_leaf
                            || (attr_tag.file_attributes & FILE_ATTRIBUTE_DIRECTORY) != 0
                        {
                            return Containment::Unknown;
                        }
                        let Ok(id) = ops.file_id(&step_handle) else {
                            return Containment::Unknown;
                        };
                        return if id == checkout_id {
                            Containment::Inside
                        } else {
                            Containment::Outside
                        };
                    }
                    IO_REPARSE_TAG_SYMLINK | IO_REPARSE_TAG_MOUNT_POINT => {
                        hops = hops.saturating_add(1);
                        if hops > MAX_REPARSE_HOPS {
                            return Containment::Unknown;
                        }
                        let Some(target) =
                            ops.read_reparse_target(&step_handle, attr_tag.reparse_tag)
                        else {
                            return Containment::Unknown;
                        };
                        let Some(next_path) =
                            resolve_reparse_path(&current, idx, target, &mut hops, ops)
                        else {
                            return Containment::Unknown;
                        };
                        current = next_path;
                        continue 'restart;
                    }
                    _ => return Containment::Unknown,
                }
            }
            return Containment::Outside;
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

    fn token_is_elevated(token: BorrowedHandle<'_>) -> Option<bool> {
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
        if ok == 0 || usize::try_from(ret).ok()? < size_of::<TOKEN_ELEVATION>() {
            return None;
        }
        // SAFETY: `GetTokenInformation(TokenElevation)` succeeded and initialized `elev`.
        let elev = unsafe { elev.assume_init() };
        Some(elev.TokenIsElevated != 0)
    }

    fn token_has_ui_access(token: BorrowedHandle<'_>) -> Option<bool> {
        let mut ui_access: u32 = 0;
        let len = u32::try_from(size_of::<u32>()).ok()?;
        let mut ret = 0u32;
        // SAFETY: `token` is a valid `TOKEN_QUERY` handle and `ui_access` is writable `u32`.
        let ok = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUIAccess,
                (&raw mut ui_access).cast(),
                len,
                &raw mut ret,
            )
        };
        if ok == 0 || usize::try_from(ret).ok()? < size_of::<u32>() {
            return None;
        }
        Some(ui_access != 0)
    }

    fn process_is_kernel_protected(handle: BorrowedHandle<'_>) -> Option<bool> {
        let mut protection = PsProtection(0);
        let len = u32::try_from(size_of::<PsProtection>()).ok()?;
        let mut ret = 0u32;
        // SAFETY: `handle` is a valid process handle with
        // `PROCESS_QUERY_LIMITED_INFORMATION`, class 61 is
        // `ProcessProtectionInformation`, and `protection` is a 1-byte `PS_PROTECTION`.
        let status = unsafe {
            NtQueryInformationProcess(
                handle.as_raw_handle().cast(),
                PROCESS_PROTECTION_INFORMATION_CLASS,
                (&raw mut protection).cast(),
                len,
                &raw mut ret,
            )
        };
        if status < 0 || usize::try_from(ret).ok()? != size_of::<PsProtection>() {
            return None;
        }
        Some(protection.0 != 0)
    }

    fn query_protected_helper_traits(
        handle: BorrowedHandle<'_>,
        same_logon: bool,
        exe_outside: bool,
    ) -> Option<ProtectedHelperTraits> {
        let mut raw_token: HANDLE = ptr::null_mut();
        // SAFETY: `handle` is a valid process handle and `raw_token` receives an owned token handle.
        let ok = unsafe {
            OpenProcessToken(
                handle.as_raw_handle().cast(),
                TOKEN_QUERY,
                &raw mut raw_token,
            )
        };
        if ok == 0 {
            return None;
        }
        // SAFETY: `OpenProcessToken` succeeded and returned a valid owned token handle.
        let token = unsafe { OwnedHandle::from_raw_handle(raw_token.cast()) };

        let elevated = token_is_elevated(token.as_handle())?;
        let ui_access = token_has_ui_access(token.as_handle())?;
        let kernel_protected = process_is_kernel_protected(handle)?;

        Some(ProtectedHelperTraits {
            same_logon,
            elevated,
            exe_outside,
            kernel_protected,
            ui_access,
        })
    }

    fn query_token_identity(process: HANDLE) -> std::result::Result<TokenIdentity, u32> {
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

        Ok(TokenIdentity {
            user_sid: UserSid::Token(buf),
            logon_id,
        })
    }

    pub(super) fn current_token_identity() -> Result<TokenIdentity> {
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for the current process.
        let current = unsafe { GetCurrentProcess() };
        query_token_identity(current).map_err(|code| ProcError::Io {
            context: "querying current Windows token identity",
            source: io::Error::from_raw_os_error(code.cast_signed()),
        })
    }

    fn process_token_identity(
        handle: BorrowedHandle<'_>,
    ) -> std::result::Result<Option<TokenIdentity>, u32> {
        match query_token_identity(handle.as_raw_handle().cast()) {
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
        ctx: CwdDecisionContext,
        read_cwd: impl FnOnce() -> Result<CwdRead>,
        query_helper_traits: impl FnOnce() -> Option<ProtectedHelperTraits>,
        still_running_after_denied: impl FnOnce() -> bool,
        classify_cwd: impl FnOnce(&Path) -> Containment,
    ) -> Result<HolderState> {
        match ctx.exe_state {
            Containment::Inside => return Ok(HolderState::Holder),
            Containment::Unknown => return Ok(HolderState::Unknown),
            Containment::Outside => {}
        }
        if !ctx.same_logon {
            // A same-user process in another logon session cannot be cleared by
            // reading its CWD and returns `Unknown` before attempting `PROCESS_VM_READ`.
            return Ok(if ctx.still_running_other_logon {
                HolderState::Unknown
            } else {
                HolderState::Clear
            });
        }
        match read_cwd()? {
            CwdRead::Exited => Ok(HolderState::Clear),
            CwdRead::AccessDenied => {
                if !still_running_after_denied() {
                    return Ok(HolderState::Clear);
                }
                if query_helper_traits().is_some_and(is_non_elevated_os_protected_helper) {
                    tracing::debug!(pid = ctx.pid, "non-elevated OS-protected helper skipped");
                    Ok(HolderState::Clear)
                } else {
                    Ok(HolderState::Unknown)
                }
            }
            CwdRead::Unverified => Ok(HolderState::Unknown),
            CwdRead::Path(cwd) => Ok(match classify_cwd(&cwd) {
                Containment::Inside => HolderState::Holder,
                Containment::Unknown => HolderState::Unknown,
                Containment::Outside => HolderState::Clear,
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
            let exe_path = query_process_image_path(handle.as_handle(), !same_logon);
            let image = exe_path
                .as_deref()
                .and_then(image_basename)
                .or(snapshot_image);
            let exe_state = exe_path.as_deref().map_or(Containment::Unknown, |exe| {
                classify_path_against_checkout(exe, checkout_id)
            });
            let is_pinned_running = || {
                handle_is_running(handle.as_handle(), has_sync)
                    && win_job::process_creation_time(handle.as_handle()).ok() == Some(start_time)
            };
            if matches!(exe_state, Containment::Inside | Containment::Unknown) {
                if is_pinned_running() {
                    holders.push(HolderProcess { pid, image });
                }
                continue;
            }

            let still_running_other_logon = !same_logon && is_pinned_running();
            let state = decide_cwd_holder(
                CwdDecisionContext {
                    pid,
                    same_logon,
                    still_running_other_logon,
                    exe_state,
                },
                || read_process_cwd(pid, start_time, current_identity),
                || {
                    query_protected_helper_traits(
                        handle.as_handle(),
                        same_logon,
                        exe_state == Containment::Outside,
                    )
                },
                is_pinned_running,
                |cwd| classify_path_against_checkout(cwd, checkout_id),
            )?;
            drop(handle);

            match state {
                HolderState::Holder | HolderState::Unknown => {
                    holders.push(HolderProcess { pid, image });
                }
                HolderState::Clear => {}
            }
        }
        Ok(holders)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::cell::Cell;
        use std::collections::HashMap;
        use std::os::windows::process::CommandExt as _;
        use std::process::{Child, Command, Stdio};
        use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

        const FSCTL_SET_REPARSE_POINT: u32 = 0x0009_00A4;
        const GENERIC_WRITE: u32 = 0x4000_0000;
        const IO_REPARSE_TAG_APPEXECLINK: u32 = 0x8000_001B;
        const IO_REPARSE_TAG_CLOUD: u32 = 0x9000_001A;
        const IO_REPARSE_TAG_CLOUD_4: u32 = 0x9000_401A;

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

        struct JunctionGuard(PathBuf);

        impl Drop for JunctionGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir(&self.0);
            }
        }

        fn create_ntfs_junction(link_dir: &Path, substitute_target: &str) -> JunctionGuard {
            std::fs::create_dir(link_dir).expect("create junction directory");
            let mut wide_link: Vec<u16> = link_dir.as_os_str().encode_wide().collect();
            wide_link.push(0);
            // SAFETY: `wide_link` is null-terminated UTF-16 for the freshly created directory.
            let raw = unsafe {
                CreateFileW(
                    wide_link.as_ptr(),
                    GENERIC_WRITE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    ptr::null(),
                    OPEN_EXISTING,
                    FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                    ptr::null_mut(),
                )
            };
            assert!(
                !raw.is_null() && raw != INVALID_HANDLE_VALUE,
                "open junction dir for FSCTL_SET_REPARSE_POINT failed: {}",
                io::Error::last_os_error()
            );
            // SAFETY: `CreateFileW` succeeded and returned an owned handle.
            let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };

            let sub_utf16: Vec<u16> = substitute_target.encode_utf16().collect();
            let sub_byte_len =
                u16::try_from(sub_utf16.len() * 2).expect("substitute target fits u16");
            let print_offset = u16::try_from((sub_utf16.len() + 1) * 2).expect("print offset");
            let data_len = u16::try_from(8 + (sub_utf16.len() + 2) * 2).expect("data len fits u16");

            let mut buf = Vec::with_capacity(8 + usize::from(data_len));
            buf.extend_from_slice(&IO_REPARSE_TAG_MOUNT_POINT.to_ne_bytes());
            buf.extend_from_slice(&data_len.to_ne_bytes());
            buf.extend_from_slice(&0u16.to_ne_bytes());
            buf.extend_from_slice(&0u16.to_ne_bytes());
            buf.extend_from_slice(&sub_byte_len.to_ne_bytes());
            buf.extend_from_slice(&print_offset.to_ne_bytes());
            buf.extend_from_slice(&0u16.to_ne_bytes());
            for unit in &sub_utf16 {
                buf.extend_from_slice(&unit.to_ne_bytes());
            }
            buf.extend_from_slice(&0u16.to_ne_bytes());
            buf.extend_from_slice(&0u16.to_ne_bytes());

            let mut returned = 0u32;
            let buf_len = u32::try_from(buf.len()).expect("buffer fits u32");
            // SAFETY: `handle` is an open directory handle and `buf` holds a valid
            // `IO_REPARSE_TAG_MOUNT_POINT` `REPARSE_DATA_BUFFER`.
            let ok = unsafe {
                DeviceIoControl(
                    handle.as_raw_handle().cast(),
                    FSCTL_SET_REPARSE_POINT,
                    buf.as_ptr().cast(),
                    buf_len,
                    ptr::null_mut(),
                    0,
                    &raw mut returned,
                    ptr::null_mut(),
                )
            };
            assert_ne!(
                ok,
                0,
                "FSCTL_SET_REPARSE_POINT failed: {}",
                io::Error::last_os_error()
            );
            JunctionGuard(link_dir.to_path_buf())
        }

        fn wide(s: &str) -> Vec<u16> {
            s.encode_utf16().collect()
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
                .creation_flags(CREATE_NO_WINDOW)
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

        fn is_os_service_or_protected_helper_image(image: Option<&str>) -> bool {
            let Some(name) = image else {
                return false;
            };
            [
                "system",
                "svchost.exe",
                "lsass.exe",
                "csrss.exe",
                "services.exe",
                "ctfmon.exe",
                "defendersessionhelper.exe",
            ]
            .iter()
            .any(|expected| name.eq_ignore_ascii_case(expected))
        }

        fn assert_os_and_protected_helpers_absent(holders: &[HolderProcess]) {
            for entry in holders {
                assert!(
                    !is_os_service_or_protected_helper_image(entry.image.as_deref()),
                    "OS service or protected OS helper must not appear in holders: {entry:?}"
                );
            }
        }

        fn pid_is_elevated_or_other_logon(pid: u32, current: &TokenIdentity) -> bool {
            let Ok((handle, _)) =
                open_process_with_sync_fallback(pid, PROCESS_QUERY_LIMITED_INFORMATION)
            else {
                return false;
            };
            let Ok(Some(identity)) = process_token_identity(handle.as_handle()) else {
                return false;
            };
            if !identity.user_sid.equals(&current.user_sid) {
                return false;
            }
            if identity.logon_id != current.logon_id {
                return true;
            }
            query_protected_helper_traits(handle.as_handle(), true, true)
                .is_some_and(|traits| traits.elevated)
        }

        async fn assert_sweep_clear_of_test_and_standard_processes(
            checkout: &Path,
            forbidden_pids: &[u32],
        ) {
            let current = current_token_identity().expect("current token identity");
            match super::super::sweep(checkout).await {
                Ok(()) => {}
                Err(ProcError::HoldersDetected { holders }) => {
                    assert_os_and_protected_helpers_absent(&holders);
                    for entry in &holders {
                        assert!(
                            !forbidden_pids.contains(&entry.pid),
                            "unexpected test process {} in holders: {holders:?}",
                            entry.pid
                        );
                        assert!(
                            pid_is_elevated_or_other_logon(entry.pid, &current),
                            "unexpected non-elevated same-logon process in holders after stopping test holders: {entry:?}"
                        );
                    }
                }
                Err(other) => panic!("unexpected sweep error: {other:?}"),
            }
        }

        struct CountingWinFsOps {
            root_opens: Cell<usize>,
        }

        impl CountingWinFsOps {
            fn new() -> Self {
                Self {
                    root_opens: Cell::new(0),
                }
            }
        }

        impl WalkOps for CountingWinFsOps {
            type Handle = OwnedHandle;

            fn drive_type(&self, drive: u8) -> u32 {
                WinFsOps.drive_type(drive)
            }

            fn query_dos_device(&self, drive: u8) -> Option<Vec<u16>> {
                WinFsOps.query_dos_device(drive)
            }

            fn open_root(&self, root: &LocalRoot) -> std::result::Result<Self::Handle, u32> {
                self.root_opens.set(self.root_opens.get() + 1);
                WinFsOps.open_root(root)
            }

            fn is_local_disk_volume(&self, handle: &Self::Handle) -> bool {
                WinFsOps.is_local_disk_volume(handle)
            }

            fn open_relative(
                &self,
                parent: &Self::Handle,
                name: &[u16],
                desired_access: u32,
                create_options: u32,
            ) -> std::result::Result<Self::Handle, i32> {
                WinFsOps.open_relative(parent, name, desired_access, create_options)
            }

            fn query_dir_entry(
                &self,
                list_handle: &Self::Handle,
                comp: &[u16],
            ) -> std::result::Result<DirEntryIdentity, i32> {
                WinFsOps.query_dir_entry(list_handle, comp)
            }

            fn attr_tag(&self, handle: &Self::Handle) -> std::result::Result<HandleAttrTag, u32> {
                WinFsOps.attr_tag(handle)
            }

            fn file_id(&self, handle: &Self::Handle) -> std::result::Result<FileId, u32> {
                WinFsOps.file_id(handle)
            }

            fn read_reparse_target(
                &self,
                handle: &Self::Handle,
                expected_tag: u32,
            ) -> Option<ReparseTarget> {
                WinFsOps.read_reparse_target(handle, expected_tag)
            }
        }

        #[derive(Clone)]
        struct MockNode {
            id: FileId,
            attrs: u32,
            reparse_tag: u32,
            reparse_target: Option<ReparseTarget>,
            local_volume: bool,
            open_err: Option<i32>,
            deny_traverse_access: bool,
            dir_entry_override: Option<DirEntryIdentity>,
            dir_entry_second_override: Option<DirEntryIdentity>,
        }

        impl MockNode {
            fn dir(id_byte: u8) -> Self {
                Self {
                    id: FileId {
                        volume_serial: 0x1122_3344_5566_7788,
                        file_id: [id_byte; 16],
                    },
                    attrs: FILE_ATTRIBUTE_DIRECTORY,
                    reparse_tag: 0,
                    reparse_target: None,
                    local_volume: true,
                    open_err: None,
                    deny_traverse_access: false,
                    dir_entry_override: None,
                    dir_entry_second_override: None,
                }
            }

            fn file(id_byte: u8) -> Self {
                Self {
                    attrs: 0x0080,
                    ..Self::dir(id_byte)
                }
            }

            fn reparse(id_byte: u8, attrs: u32, tag: u32, target: Option<ReparseTarget>) -> Self {
                Self {
                    attrs: attrs | FILE_ATTRIBUTE_REPARSE_POINT,
                    reparse_tag: tag,
                    reparse_target: target,
                    ..Self::dir(id_byte)
                }
            }
        }

        struct MockFsOps {
            drive_types: HashMap<u8, u32>,
            dos_devices: HashMap<u8, Vec<u16>>,
            nodes: HashMap<String, MockNode>,
            root_opens: Cell<usize>,
            relative_opens: Cell<usize>,
            reparse_reads: Cell<usize>,
            dir_queries: Cell<usize>,
        }

        impl MockFsOps {
            fn new() -> Self {
                let mut drive_types = HashMap::new();
                drive_types.insert(b'C', DRIVE_FIXED);
                let mut dos_devices = HashMap::new();
                dos_devices.insert(b'C', wide(r"\Device\HarddiskVolume3"));
                let mut nodes = HashMap::new();
                nodes.insert("C:".to_owned(), MockNode::dir(1));
                Self {
                    drive_types,
                    dos_devices,
                    nodes,
                    root_opens: Cell::new(0),
                    relative_opens: Cell::new(0),
                    reparse_reads: Cell::new(0),
                    dir_queries: Cell::new(0),
                }
            }

            fn add_node(&mut self, key: &str, node: MockNode) {
                self.nodes.insert(key.to_ascii_uppercase(), node);
            }

            fn root_key(root: &LocalRoot) -> String {
                match root {
                    LocalRoot::Drive(d) => format!("{}:", char::from(*d)),
                    LocalRoot::HarddiskVolume(digits) => {
                        format!(
                            "HV:{}",
                            OsString::from_wide(digits)
                                .to_string_lossy()
                                .to_ascii_uppercase()
                        )
                    }
                }
            }
        }

        impl WalkOps for MockFsOps {
            type Handle = String;

            fn drive_type(&self, drive: u8) -> u32 {
                self.drive_types.get(&drive).copied().unwrap_or(0)
            }

            fn query_dos_device(&self, drive: u8) -> Option<Vec<u16>> {
                self.dos_devices.get(&drive).cloned()
            }

            fn open_root(&self, root: &LocalRoot) -> std::result::Result<Self::Handle, u32> {
                self.root_opens.set(self.root_opens.get() + 1);
                let key = Self::root_key(root);
                if self.nodes.contains_key(&key) {
                    Ok(key)
                } else {
                    Err(ERROR_INVALID_PARAMETER)
                }
            }

            fn is_local_disk_volume(&self, handle: &Self::Handle) -> bool {
                self.nodes.get(handle).is_some_and(|node| node.local_volume)
            }

            fn open_relative(
                &self,
                parent: &Self::Handle,
                name: &[u16],
                desired_access: u32,
                _create_options: u32,
            ) -> std::result::Result<Self::Handle, i32> {
                self.relative_opens.set(self.relative_opens.get() + 1);
                if name.is_empty() {
                    return Ok(parent.clone());
                }
                let name_str = OsString::from_wide(name)
                    .to_string_lossy()
                    .to_ascii_uppercase();
                let key = format!("{parent}\\{name_str}");
                let Some(node) = self.nodes.get(&key) else {
                    return Err(STATUS_OBJECT_NAME_NOT_FOUND);
                };
                if node.deny_traverse_access && (desired_access & FILE_TRAVERSE) != 0 {
                    return Err(STATUS_ACCESS_DENIED);
                }
                if let Some(err) = node.open_err {
                    return Err(err);
                }
                Ok(key)
            }

            fn query_dir_entry(
                &self,
                list_handle: &Self::Handle,
                comp: &[u16],
            ) -> std::result::Result<DirEntryIdentity, i32> {
                let count = self.dir_queries.get() + 1;
                self.dir_queries.set(count);
                let comp_str = OsString::from_wide(comp)
                    .to_string_lossy()
                    .to_ascii_uppercase();
                let key = format!("{list_handle}\\{comp_str}");
                let Some(node) = self.nodes.get(&key) else {
                    return Err(STATUS_OBJECT_NAME_NOT_FOUND);
                };
                if count >= 2
                    && let Some(second) = node.dir_entry_second_override
                {
                    return Ok(second);
                }
                if let Some(first) = node.dir_entry_override {
                    return Ok(first);
                }
                Ok(DirEntryIdentity {
                    file_attributes: node.attrs,
                    file_id: node.id.file_id,
                })
            }

            fn attr_tag(&self, handle: &Self::Handle) -> std::result::Result<HandleAttrTag, u32> {
                let Some(node) = self.nodes.get(handle) else {
                    return Err(ERROR_INVALID_DATA);
                };
                Ok(HandleAttrTag {
                    file_attributes: node.attrs,
                    reparse_tag: node.reparse_tag,
                })
            }

            fn file_id(&self, handle: &Self::Handle) -> std::result::Result<FileId, u32> {
                self.nodes
                    .get(handle)
                    .map(|node| node.id)
                    .ok_or(ERROR_INVALID_DATA)
            }

            fn read_reparse_target(
                &self,
                handle: &Self::Handle,
                expected_tag: u32,
            ) -> Option<ReparseTarget> {
                self.reparse_reads.set(self.reparse_reads.get() + 1);
                let node = self.nodes.get(handle)?;
                (node.reparse_tag == expected_tag)
                    .then(|| node.reparse_target.clone())
                    .flatten()
            }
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

        #[test]
        fn remote_reparse_targets_and_mapped_drives_return_unknown_with_zero_target_opens() {
            let checkout_id = FileId {
                volume_serial: 0x1122_3344_5566_7788,
                file_id: [9; 16],
            };
            let mut ops = MockFsOps::new();
            ops.drive_types.insert(b'Z', DRIVE_REMOTE);
            ops.drive_types.insert(b'R', DRIVE_FIXED);
            ops.dos_devices
                .insert(b'R', wide(r"\Device\LanmanRedirector\;R:0000\srv\share"));

            for non_local in [
                "",
                r"\\192.0.2.1\share\dir",
                r"\\?\UNC\192.0.2.1\share\dir",
                r"\\.\PhysicalDrive0",
                r"\??\C:\dir",
                r"\\?\Volume{00000000-0000-0000-0000-000000000000}\dir",
                r"\\?\GLOBALROOT\Device\Mup\192.0.2.1\share\dir",
                r"\\?\GLOBALROOT\Device\LanmanRedirector\192.0.2.1\share\dir",
                r"\Device\HarddiskVolume1\dir",
                "relative\\dir",
                "C:drive_relative",
                r"\root_relative",
                r"C:\dir\file:ads",
                r"C:\a\..\b",
                r"\\?\C:\a\.\b",
                r"Z:\mapped\dir",
                r"\\?\Z:\mapped\dir",
                r"R:\redirector\dir",
            ] {
                assert_eq!(
                    classify_path_against_checkout_with(Path::new(non_local), checkout_id, &ops),
                    Containment::Unknown,
                    "{non_local}"
                );
                assert_eq!(
                    ops.root_opens.get(),
                    0,
                    "must not open root for {non_local}"
                );
                assert_eq!(
                    ops.relative_opens.get(),
                    0,
                    "must not open components for {non_local}"
                );
            }

            // Symlink and junction pointing to remote targets must never open the target root.
            ops.add_node("C:\\WORK", MockNode::dir(2));
            for (name, tag, target) in [
                (
                    "UNC_JUNC",
                    IO_REPARSE_TAG_MOUNT_POINT,
                    r"\??\UNC\192.0.2.1\share",
                ),
                (
                    "UNC_LINK",
                    IO_REPARSE_TAG_SYMLINK,
                    r"\??\UNC\192.0.2.1\share\sub",
                ),
                ("MUP_LINK", IO_REPARSE_TAG_SYMLINK, r"\Device\Mup\srv\share"),
                (
                    "VOL_LINK",
                    IO_REPARSE_TAG_MOUNT_POINT,
                    r"\??\Volume{00000000-0000-0000-0000-000000000000}\dir",
                ),
                ("MAPPED_LINK", IO_REPARSE_TAG_SYMLINK, r"\??\Z:\mapped\dir"),
            ] {
                ops.add_node(
                    &format!("C:\\WORK\\{name}"),
                    MockNode::reparse(
                        3,
                        FILE_ATTRIBUTE_DIRECTORY,
                        tag,
                        Some(ReparseTarget::Absolute(wide(target))),
                    ),
                );
                ops.root_opens.set(0);
                let res = classify_path_against_checkout_with(
                    Path::new(&format!(r"C:\work\{name}\child")),
                    checkout_id,
                    &ops,
                );
                assert_eq!(res, Containment::Unknown, "{name} -> {target}");
                assert_eq!(
                    ops.root_opens.get(),
                    1,
                    "only initial local C: root may open for {name}; target must have 0 opens"
                );
            }

            // Real NTFS junction on local disk targeting `\??\UNC\192.0.2.1\share`.
            let parent = tempfile::tempdir().expect("tempdir");
            let checkout = parent.path().join("wt");
            std::fs::create_dir(&checkout).expect("create checkout");
            let real_checkout_id = checkout_file_id(&checkout).expect("checkout id");
            let remote_junc_path = parent.path().join("remote_junc");
            let _guard = create_ntfs_junction(&remote_junc_path, r"\??\UNC\192.0.2.1\share");
            let counting = CountingWinFsOps::new();
            assert_eq!(
                classify_path_against_checkout_with(
                    &remote_junc_path.join("sub"),
                    real_checkout_id,
                    &counting,
                ),
                Containment::Unknown
            );
            assert_eq!(
                counting.root_opens.get(),
                1,
                "real NTFS junction to UNC must stop before opening target root"
            );
            assert!(
                checkout_file_id_with(&remote_junc_path, &counting).is_err(),
                "checkout_file_id must reject junction to UNC"
            );
        }

        #[test]
        fn local_junction_and_symlink_targets_resolve_inside_outside_and_reject_root_escape() {
            let parent = tempfile::tempdir().expect("tempdir");
            let checkout = parent.path().join("wt");
            let outside = parent.path().join("other");
            std::fs::create_dir(&checkout).expect("create checkout");
            std::fs::create_dir(&outside).expect("create outside");
            let real_checkout_id = checkout_file_id(&checkout).expect("checkout id");

            let junc_in_path = parent.path().join("junc_in");
            let junc_out_path = parent.path().join("junc_out");
            let junc_parent_path = parent.path().join("junc_parent");
            let _g1 = create_ntfs_junction(&junc_in_path, &format!(r"\??\{}", checkout.display()));
            let _g2 = create_ntfs_junction(&junc_out_path, &format!(r"\??\{}", outside.display()));
            let _g3 = create_ntfs_junction(
                &junc_parent_path,
                &format!(r"\??\{}", parent.path().display()),
            );

            assert_eq!(
                classify_path_against_checkout(&junc_in_path, real_checkout_id),
                Containment::Inside
            );
            assert_eq!(
                classify_path_against_checkout(&junc_in_path.join("missing"), real_checkout_id),
                Containment::Inside
            );
            assert_eq!(
                classify_path_against_checkout(&junc_out_path, real_checkout_id),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout(&junc_out_path.join("missing"), real_checkout_id),
                Containment::Outside
            );
            assert!(
                checkout_file_id(&junc_in_path).is_err(),
                "leaf reparse point must not qualify as checkout directory"
            );
            assert_eq!(
                checkout_file_id(&junc_parent_path.join("wt"))
                    .expect("intermediate local junction"),
                real_checkout_id
            );

            let mut ops = MockFsOps::new();
            let wt_node = MockNode::dir(10);
            let wt_id = wt_node.id;
            ops.add_node("C:\\A", MockNode::dir(2));
            ops.add_node("C:\\WT", wt_node);
            ops.add_node("C:\\WT\\SUB", MockNode::dir(11));
            ops.add_node("C:\\OUT", MockNode::dir(12));
            ops.add_node(
                "C:\\A\\REL_IN",
                MockNode::reparse(
                    20,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_SYMLINK,
                    Some(ReparseTarget::RelativeSymlink(wide(r"..\wt"))),
                ),
            );
            ops.add_node(
                "C:\\A\\REL_OUT",
                MockNode::reparse(
                    21,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_SYMLINK,
                    Some(ReparseTarget::RelativeSymlink(wide(r"..\out"))),
                ),
            );
            ops.add_node(
                "C:\\A\\REL_ESCAPE",
                MockNode::reparse(
                    22,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_SYMLINK,
                    Some(ReparseTarget::RelativeSymlink(wide(r"..\..\wt"))),
                ),
            );
            ops.add_node(
                "C:\\A\\REL_ADS",
                MockNode::reparse(
                    23,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_SYMLINK,
                    Some(ReparseTarget::RelativeSymlink(wide(r"..\out:ads"))),
                ),
            );

            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\a\rel_in\sub"), wt_id, &ops),
                Containment::Inside
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\a\rel_out"), wt_id, &ops),
                Containment::Outside
            );
            ops.root_opens.set(0);
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\a\rel_escape"), wt_id, &ops),
                Containment::Unknown
            );
            assert_eq!(ops.root_opens.get(), 1);
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\a\rel_ads"), wt_id, &ops),
                Containment::Unknown
            );
        }

        #[test]
        fn reparse_and_subst_loops_and_unknown_tags_return_unknown_with_zero_target_opens() {
            let mut ops = MockFsOps::new();
            let wt_node = MockNode::dir(10);
            let wt_id = wt_node.id;
            ops.add_node("C:\\WT", wt_node);
            ops.add_node("C:\\WT\\INNER", MockNode::dir(11));

            // Subst cycle X: -> Y:\a, Y: -> X:\b must stop at MAX_REPARSE_HOPS with 0 opens.
            ops.drive_types.insert(b'X', DRIVE_FIXED);
            ops.drive_types.insert(b'Y', DRIVE_FIXED);
            ops.dos_devices.insert(b'X', wide(r"\??\Y:\a"));
            ops.dos_devices.insert(b'Y', wide(r"\??\X:\b"));
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"X:\dir"), wt_id, &ops),
                Containment::Unknown
            );
            assert_eq!(ops.root_opens.get(), 0);

            // Subst -> UNC must fail closed with 0 opens.
            ops.drive_types.insert(b'U', DRIVE_FIXED);
            ops.dos_devices
                .insert(b'U', wide(r"\??\UNC\192.0.2.1\share"));
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"U:\dir"), wt_id, &ops),
                Containment::Unknown
            );
            assert_eq!(ops.root_opens.get(), 0);

            // Valid local subst S: -> C:\wt resolves inside checkout.
            ops.drive_types.insert(b'S', DRIVE_FIXED);
            ops.dos_devices.insert(b'S', wide(r"\??\C:\wt"));
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"S:\inner"), wt_id, &ops),
                Containment::Inside
            );

            // Symlink self-loop stops after MAX_REPARSE_HOPS.
            ops.add_node(
                "C:\\LOOP",
                MockNode::reparse(
                    30,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_SYMLINK,
                    Some(ReparseTarget::Absolute(wide(r"\??\C:\loop"))),
                ),
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\loop"), wt_id, &ops),
                Containment::Unknown
            );

            // AppExecLink, Cloud*, and unknown tags return Unknown without reading reparse target.
            for (name, tag) in [
                ("APPEXEC", IO_REPARSE_TAG_APPEXECLINK),
                ("CLOUD0", IO_REPARSE_TAG_CLOUD),
                ("CLOUD4", IO_REPARSE_TAG_CLOUD_4),
                ("CUSTOM", 0x8000_9999),
            ] {
                ops.add_node(
                    &format!("C:\\{name}"),
                    MockNode::reparse(31, 0x0080, tag, None),
                );
                ops.reparse_reads.set(0);
                ops.root_opens.set(0);
                assert_eq!(
                    classify_path_against_checkout_with(
                        Path::new(&format!(r"C:\{name}")),
                        wt_id,
                        &ops,
                    ),
                    Containment::Unknown,
                    "{name}"
                );
                assert_eq!(
                    ops.reparse_reads.get(),
                    0,
                    "{name} must not query reparse data"
                );
                assert_eq!(ops.root_opens.get(), 1, "{name} must not open any target");
            }

            // Malformed REPARSE_DATA_BUFFER inputs fail closed.
            assert!(parse_reparse_data_buffer(&[], IO_REPARSE_TAG_SYMLINK).is_none());
            assert!(parse_reparse_data_buffer(&[0u8; 8], IO_REPARSE_TAG_SYMLINK).is_none());
        }

        #[test]
        fn wof_leaf_vs_dir_and_traverse_only_intermediate_dir_walk() {
            let mut ops = MockFsOps::new();
            let wt_node = MockNode::dir(10);
            let wt_id = wt_node.id;
            ops.add_node("C:\\SYS", MockNode::dir(2));
            ops.add_node(
                "C:\\SYS\\TOOL.EXE",
                MockNode::reparse(3, 0x0080, IO_REPARSE_TAG_WOF, None),
            );
            ops.add_node(
                "C:\\SYS\\WOFDIR",
                MockNode::reparse(4, FILE_ATTRIBUTE_DIRECTORY, IO_REPARSE_TAG_WOF, None),
            );
            ops.add_node("C:\\SYS\\WOFDIR\\CHILD.EXE", MockNode::file(5));

            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\sys\tool.exe"), wt_id, &ops),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\sys\wofdir"), wt_id, &ops),
                Containment::Unknown
            );
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\sys\wofdir\child.exe"),
                    wt_id,
                    &ops,
                ),
                Containment::Unknown
            );

            // Traverse-only intermediate directory (WindowsApps-style) with a package
            // directory that denies `FILE_TRAVERSE` while allowing `FILE_READ_ATTRIBUTES`.
            ops.add_node("C:\\PF", MockNode::dir(20));
            let mut winapps = MockNode::dir(21);
            winapps.open_err = Some(STATUS_ACCESS_DENIED);
            ops.add_node("C:\\PF\\WINAPPS", winapps);
            let mut pkg = MockNode::dir(22);
            pkg.deny_traverse_access = true;
            ops.add_node("C:\\PF\\WINAPPS\\PKG", pkg);
            ops.add_node("C:\\PF\\WINAPPS\\PKG\\APP.EXE", MockNode::file(23));

            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\pf\winapps\pkg\app.exe"),
                    wt_id,
                    &ops,
                ),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\pf\winapps\missing_pkg"),
                    wt_id,
                    &ops,
                ),
                Containment::Outside
            );
            // Traverse-only dir matching checkout_id itself returns Inside.
            let winapps_id = FileId {
                volume_serial: 0x1122_3344_5566_7788,
                file_id: [21; 16],
            };
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\pf\winapps\pkg\app.exe"),
                    winapps_id,
                    &ops,
                ),
                Containment::Inside
            );

            // Swap TOCTOU on second query_dir_entry fails closed to Unknown.
            let mut swapped = MockNode::dir(40);
            swapped.open_err = Some(STATUS_ACCESS_DENIED);
            swapped.dir_entry_second_override = Some(DirEntryIdentity {
                file_attributes: FILE_ATTRIBUTE_DIRECTORY,
                file_id: [41; 16],
            });
            ops.add_node("C:\\PF\\SWAP", swapped);
            ops.add_node("C:\\PF\\SWAP\\PKG", MockNode::dir(42));
            ops.dir_queries.set(0);
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\pf\swap\pkg"), wt_id, &ops),
                Containment::Unknown
            );

            // Two traverse-only dirs in a row fail closed to Unknown.
            let mut inner_denied = MockNode::dir(43);
            inner_denied.open_err = Some(STATUS_ACCESS_DENIED);
            ops.add_node("C:\\PF\\WINAPPS\\DENIED2", inner_denied);
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\pf\winapps\denied2\app.exe"),
                    wt_id,
                    &ops,
                ),
                Containment::Unknown
            );

            // Traverse-only dir that is a reparse point fails closed to Unknown.
            let mut rep_denied = MockNode::reparse(
                44,
                FILE_ATTRIBUTE_DIRECTORY,
                IO_REPARSE_TAG_MOUNT_POINT,
                None,
            );
            rep_denied.open_err = Some(STATUS_ACCESS_DENIED);
            ops.add_node("C:\\PF\\REPDENIED", rep_denied);
            ops.add_node("C:\\PF\\REPDENIED\\PKG", MockNode::dir(45));
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\pf\repdenied\pkg"), wt_id, &ops,),
                Containment::Unknown
            );

            // Live NTFS verification of `NtQueryDirectoryFile(FileIdExtdDirectoryInformation)`
            // including repeated `RestartScan = 1` queries and 128-bit ID equality.
            let parent = tempfile::tempdir().expect("tempdir");
            let child = parent.path().join("entry_dir");
            std::fs::create_dir(&child).expect("create child dir");
            let expected_id = checkout_file_id(&child).expect("child file id");
            let mut parent_wide: Vec<u16> = parent.path().as_os_str().encode_wide().collect();
            parent_wide.push(0);
            // SAFETY: `parent_wide` is null-terminated UTF-16 for the live tempdir.
            let raw_parent = unsafe {
                CreateFileW(
                    parent_wide.as_ptr(),
                    FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    ptr::null(),
                    OPEN_EXISTING,
                    FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                    ptr::null_mut(),
                )
            };
            assert!(!raw_parent.is_null() && raw_parent != INVALID_HANDLE_VALUE);
            // SAFETY: `CreateFileW` succeeded.
            let parent_handle = unsafe { OwnedHandle::from_raw_handle(raw_parent.cast()) };
            let list_handle = WinFsOps
                .open_relative(
                    &parent_handle,
                    &[],
                    FILE_LIST_DIRECTORY | SYNCHRONIZE,
                    FILE_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
                )
                .expect("reopen parent with FILE_LIST_DIRECTORY");
            let comp = wide("entry_dir");
            let first = WinFsOps
                .query_dir_entry(&list_handle, &comp)
                .expect("first NtQueryDirectoryFile");
            let second = WinFsOps
                .query_dir_entry(&list_handle, &comp)
                .expect("second NtQueryDirectoryFile with RestartScan");
            assert_eq!(first, second);
            assert_eq!(first.file_id, expected_id.file_id);
            assert_ne!(first.file_attributes & FILE_ATTRIBUTE_DIRECTORY, 0);
            assert_eq!(first.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT, 0);

            // Live `WindowsApps` traversal check when present on Windows 11.
            let winapps_dir = Path::new(r"C:\Program Files\WindowsApps");
            if winapps_dir.exists() {
                assert_eq!(
                    classify_path_against_checkout(
                        &winapps_dir.join("nonexistent_pkg_probe").join("app.exe"),
                        expected_id,
                    ),
                    Containment::Outside
                );
            }
        }

        #[test]
        fn holder_state_and_protected_helper_matrix_fails_closed_for_elevated_and_non_protected() {
            // Exhaustive 32-row truth table for `is_non_elevated_os_protected_helper`.
            for same_logon in [false, true] {
                for elevated in [false, true] {
                    for exe_outside in [false, true] {
                        for kernel_protected in [false, true] {
                            for ui_access in [false, true] {
                                let traits = ProtectedHelperTraits {
                                    same_logon,
                                    elevated,
                                    exe_outside,
                                    kernel_protected,
                                    ui_access,
                                };
                                let expected_clear = same_logon
                                    && !elevated
                                    && exe_outside
                                    && (kernel_protected || ui_access);
                                assert_eq!(
                                    is_non_elevated_os_protected_helper(traits),
                                    expected_clear,
                                    "traits={traits:?}"
                                );
                                let exe_state = if exe_outside {
                                    Containment::Outside
                                } else {
                                    Containment::Unknown
                                };
                                let decision = decide_cwd_holder(
                                    CwdDecisionContext {
                                        pid: 4242,
                                        same_logon,
                                        still_running_other_logon: !same_logon,
                                        exe_state,
                                    },
                                    || Ok(CwdRead::AccessDenied),
                                    || Some(traits),
                                    || true,
                                    |_| Containment::Outside,
                                )
                                .unwrap();
                                assert_eq!(
                                    decision,
                                    if expected_clear {
                                        HolderState::Clear
                                    } else {
                                        HolderState::Unknown
                                    },
                                    "decide_cwd_holder mismatch for traits={traits:?}"
                                );
                            }
                        }
                    }
                }
            }

            // Elevated processes with kernel protection or UIAccess return Unknown.
            let elevated_protected = decide_cwd_holder(
                CwdDecisionContext {
                    pid: 5001,
                    same_logon: true,
                    still_running_other_logon: false,
                    exe_state: Containment::Outside,
                },
                || Ok(CwdRead::AccessDenied),
                || {
                    Some(ProtectedHelperTraits {
                        same_logon: true,
                        elevated: true,
                        exe_outside: true,
                        kernel_protected: true,
                        ui_access: true,
                    })
                },
                || true,
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(elevated_protected, HolderState::Unknown);

            // Non-elevated, non-protected process denying PROCESS_VM_READ -> Unknown.
            let ordinary_denied = decide_cwd_holder(
                CwdDecisionContext {
                    pid: 5002,
                    same_logon: true,
                    still_running_other_logon: false,
                    exe_state: Containment::Outside,
                },
                || Ok(CwdRead::AccessDenied),
                || {
                    Some(ProtectedHelperTraits {
                        same_logon: true,
                        elevated: false,
                        exe_outside: true,
                        kernel_protected: false,
                        ui_access: false,
                    })
                },
                || true,
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(ordinary_denied, HolderState::Unknown);

            // Failed token/protection query fails closed -> Unknown.
            let query_failed = decide_cwd_holder(
                CwdDecisionContext {
                    pid: 5003,
                    same_logon: true,
                    still_running_other_logon: false,
                    exe_state: Containment::Outside,
                },
                || Ok(CwdRead::AccessDenied),
                || None,
                || true,
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(query_failed, HolderState::Unknown);

            // Cross-logon running skips PROCESS_VM_READ and returns Unknown; exited returns Clear.
            let cross_logon_running = decide_cwd_holder(
                CwdDecisionContext {
                    pid: 5004,
                    same_logon: false,
                    still_running_other_logon: true,
                    exe_state: Containment::Outside,
                },
                || panic!("cross-logon holder must fail closed before PROCESS_VM_READ"),
                || None,
                || true,
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(cross_logon_running, HolderState::Unknown);

            let cross_logon_exited = decide_cwd_holder(
                CwdDecisionContext {
                    pid: 5005,
                    same_logon: false,
                    still_running_other_logon: false,
                    exe_state: Containment::Outside,
                },
                || panic!("exited cross-logon process must not attempt PROCESS_VM_READ"),
                || None,
                || false,
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(cross_logon_exited, HolderState::Clear);

            // Exited after AccessDenied returns Clear.
            let denied_after_exit = decide_cwd_holder(
                CwdDecisionContext {
                    pid: 5006,
                    same_logon: true,
                    still_running_other_logon: false,
                    exe_state: Containment::Outside,
                },
                || Ok(CwdRead::AccessDenied),
                || None,
                || false,
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(denied_after_exit, HolderState::Clear);

            // Executable inside checkout yields Holder even with protected traits.
            let exe_inside = decide_cwd_holder(
                CwdDecisionContext {
                    pid: 5007,
                    same_logon: true,
                    still_running_other_logon: false,
                    exe_state: Containment::Inside,
                },
                || panic!("inside executable must return Holder before reading CWD"),
                || None,
                || true,
                |_| Containment::Outside,
            )
            .unwrap();
            assert_eq!(exe_inside, HolderState::Holder);
        }

        #[test]
        fn missing_tail_leaf_access_denied_and_root_only_paths() {
            let mut ops = MockFsOps::new();
            let wt_node = MockNode::dir(10);
            let wt_id = wt_node.id;
            ops.add_node("C:\\WT", wt_node);
            ops.add_node("C:\\OUT", MockNode::dir(11));
            let mut denied_leaf = MockNode::file(12);
            denied_leaf.open_err = Some(STATUS_ACCESS_DENIED);
            ops.add_node("C:\\OUT\\LOCKED.EXE", denied_leaf);

            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\wt\missing\sub"), wt_id, &ops,),
                Containment::Inside
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\out\missing\sub"), wt_id, &ops,),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\out\locked.exe"), wt_id, &ops,),
                Containment::Unknown
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\"), wt_id, &ops),
                Containment::Outside
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"\\?\C:\"), wt_id, &ops),
                Containment::Outside
            );
        }

        #[test]
        fn oversized_component_fails_closed_with_name_too_long_and_unknown() {
            let parent = tempfile::tempdir().expect("tempdir");
            let checkout = parent.path().join("wt");
            std::fs::create_dir(&checkout).expect("create checkout");
            let checkout_id = checkout_file_id(&checkout).expect("checkout id");

            let oversized = "a".repeat(32_768);
            let oversized_wide = wide(&oversized);
            let root = parse_input_local_path(parent.path())
                .expect("parse tempdir")
                .root;
            let root_handle = WinFsOps.open_root(&root).expect("open root");
            assert_eq!(
                WinFsOps
                    .open_relative(
                        &root_handle,
                        &oversized_wide,
                        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                        FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
                    )
                    .unwrap_err(),
                STATUS_NAME_TOO_LONG
            );
            assert_eq!(
                classify_path_against_checkout(&parent.path().join(&oversized), checkout_id),
                Containment::Unknown
            );
        }

        #[test]
        fn parse_file_id_extd_dir_info_rejects_empty_and_dot_names_and_keeps_short_names() {
            fn make_dir_info_buf(attrs: u32, file_id: [u8; 16], name_units: &[u16]) -> Vec<u8> {
                let header_len = size_of::<FileIdExtdDirInfoHeader>();
                let name_bytes = name_units.len() * 2;
                let mut buf = vec![0u8; header_len + name_bytes];
                let attr_off = offset_of!(FileIdExtdDirInfoHeader, file_attributes);
                let name_len_off = offset_of!(FileIdExtdDirInfoHeader, file_name_length);
                let file_id_off = offset_of!(FileIdExtdDirInfoHeader, file_id);
                buf[attr_off..attr_off + 4].copy_from_slice(&attrs.to_ne_bytes());
                buf[name_len_off..name_len_off + 4]
                    .copy_from_slice(&u32::try_from(name_bytes).expect("fits u32").to_ne_bytes());
                buf[file_id_off..file_id_off + 16].copy_from_slice(&file_id);
                for (i, &unit) in name_units.iter().enumerate() {
                    let off = header_len + i * 2;
                    buf[off..off + 2].copy_from_slice(&unit.to_ne_bytes());
                }
                buf
            }

            let valid_id = [7u8; 16];
            let expected = DirEntryIdentity {
                file_attributes: FILE_ATTRIBUTE_DIRECTORY,
                file_id: valid_id,
            };

            assert_eq!(
                parse_file_id_extd_dir_info(&make_dir_info_buf(
                    FILE_ATTRIBUTE_DIRECTORY,
                    valid_id,
                    &wide("WindowsApps"),
                )),
                Some(expected)
            );
            assert_eq!(
                parse_file_id_extd_dir_info(&make_dir_info_buf(
                    FILE_ATTRIBUTE_DIRECTORY,
                    valid_id,
                    &wide("PROGRA~1"),
                )),
                Some(expected)
            );
            for rejected in [&[][..], &wide("."), &wide(".."), &wide("a\0b")] {
                assert_eq!(
                    parse_file_id_extd_dir_info(&make_dir_info_buf(
                        FILE_ATTRIBUTE_DIRECTORY,
                        valid_id,
                        rejected,
                    )),
                    None
                );
            }
            assert_eq!(
                parse_file_id_extd_dir_info(&make_dir_info_buf(
                    FILE_ATTRIBUTE_DIRECTORY,
                    [0u8; 16],
                    &wide("WindowsApps"),
                )),
                None
            );
            let mut truncated =
                make_dir_info_buf(FILE_ATTRIBUTE_DIRECTORY, valid_id, &wide("WindowsApps"));
            truncated.pop();
            assert_eq!(parse_file_id_extd_dir_info(&truncated), None);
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
                    assert_os_and_protected_helpers_absent(holders);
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

            let mut forbidden = vec![holder_pid, bystander_pid];
            if let Some(pid) = wow64_pid {
                forbidden.push(pid);
            }
            if let Some(pid) = wow64_bystander_pid {
                forbidden.push(pid);
            }
            assert_sweep_clear_of_test_and_standard_processes(checkout_dir.path(), &forbidden)
                .await;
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
                    assert_os_and_protected_helpers_absent(holders);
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
            assert_sweep_clear_of_test_and_standard_processes(
                checkout_dir.path(),
                &[exe_pid, bystander_pid],
            )
            .await;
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
