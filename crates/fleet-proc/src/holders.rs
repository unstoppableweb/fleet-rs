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

#[cfg(windows)]
fn normalize_windows_path(path: &Path) -> String {
    let text = path.to_string_lossy();
    let stripped = if text
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(r"\\?\UNC\"))
    {
        format!(r"\\{}", &text[8..])
    } else if let Some(rest) = text.strip_prefix(r"\\?\") {
        rest.to_owned()
    } else {
        text.into_owned()
    };
    let normalized = stripped.replace('/', r"\");
    let bytes = normalized.as_bytes();
    if bytes.len() == 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && bytes[2] == b'\\' {
        normalized.to_ascii_lowercase()
    } else {
        normalized.trim_end_matches('\\').to_ascii_lowercase()
    }
}

#[cfg(windows)]
fn path_is_inside_checkout(path: &Path, checkout: &Path) -> bool {
    let candidate = normalize_windows_path(path);
    let root = normalize_windows_path(checkout);
    if root.is_empty() {
        return false;
    }
    if root.ends_with('\\') {
        return candidate.starts_with(&root);
    }
    candidate == root
        || candidate
            .strip_prefix(&root)
            .is_some_and(|tail| tail.starts_with('\\'))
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
/// comparison. The caller's process and its ancestors are excluded (along with
/// the caller's process group on Unix). On Unix, matching processes receive
/// SIGTERM, up to two seconds to exit, then SIGKILL. On Windows, matching
/// same-SID processes are terminated after re-verifying PID, creation time, and
/// user SID on the termination handle, then waited within a shared grace period
/// before a fresh rescan. The sweep fails if enumeration fails or any holder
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
    reason = "matches the platform async signature while holder sweeps are unimplemented here"
)]
pub async fn sweep(_path: &std::path::Path) -> crate::Result<()> {
    Err(crate::ProcError::Unsupported("worktree holder sweep"))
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
    fn process_info(pid: u32) -> Result<Option<libc::proc_bsdinfo>> {
        let Ok(pid) = i32::try_from(pid) else {
            return Ok(None);
        };
        let size = i32::try_from(size_of::<libc::proc_bsdinfo>())
            .map_err(|_| invalid_data("proc_bsdinfo size exceeds i32"))?;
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
            return Ok(Some(unsafe { info.assume_init() }));
        }
        if written == 0 {
            let source = io::Error::last_os_error();
            if source.raw_os_error() == Some(libc::ESRCH) {
                return Ok(None);
            }
            return Err(process_error(
                pid.cast_unsigned(),
                "reading BSD process info",
                &source,
            ));
        }
        Err(process_error(
            pid.cast_unsigned(),
            "reading BSD process info",
            &io::Error::new(io::ErrorKind::InvalidData, "short proc_pidinfo result"),
        ))
    }

    pub(super) fn parent_pid(pid: u32) -> Result<Option<u32>> {
        Ok(process_info(pid)?.map(|info| info.pbi_ppid))
    }

    pub(super) fn holders(
        checkout: &Path,
        excluded: &HashSet<u32>,
    ) -> Result<Vec<ProcessIdentity>> {
        let own_uid = rustix::process::getuid().as_raw();
        let own_euid = rustix::process::geteuid().as_raw();
        let mut holders = Vec::new();
        let uid_pids = process_ids_by_uid(own_euid)?;

        for pid in process_ids()?
            .into_iter()
            .filter(|pid| uid_pids.contains(pid))
        {
            if excluded.contains(&pid) {
                continue;
            }
            let Some(info) = process_info(pid)? else {
                continue;
            };
            if info.pbi_ruid != own_uid || info.pbi_uid != own_euid {
                continue;
            }
            if info.pbi_status == libc::SZOMB || sys::is_own_group(info.pbi_pgid) {
                continue;
            }
            let Some(start_time) = start_time(&info) else {
                return Err(process_error(
                    pid,
                    "reading process start time",
                    &io::Error::new(io::ErrorKind::InvalidData, "invalid BSD start time"),
                ));
            };

            let paths = (|| {
                let cwd = canonical_process_path(pid, "cwd", current_dir_path(pid)?)?;
                let executable = canonical_process_path(pid, "executable", executable_path(pid)?)?;
                Ok((cwd, executable))
            })();
            if identity::process_start_time(pid) != Some(start_time) {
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
                holders.push(ProcessIdentity { pid, start_time });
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
            let source = io::Error::last_os_error();
            if source.raw_os_error() == Some(libc::ESRCH) {
                return Ok(None);
            }
            return Err(process_error(pid, "reading process cwd", &source));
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
            let source = io::Error::last_os_error();
            if source.raw_os_error() == Some(libc::ESRCH) {
                return Ok(None);
            }
            return Err(process_error(pid, "reading executable path", &source));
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

    fn start_time(info: &libc::proc_bsdinfo) -> Option<StartTime> {
        info.pbi_start_tvsec
            .checked_mul(1_000_000)?
            .checked_add(info.pbi_start_tvusec)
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
}

#[cfg(windows)]
fn sweep_blocking(path: &Path) -> crate::Result<()> {
    let checkout = std::fs::canonicalize(path).map_err(|source| ProcError::Io {
        context: "canonicalizing worktree checkout",
        source: io::Error::new(source.kind(), "failed to canonicalize worktree checkout"),
    })?;
    let current_user = platform::current_user_sid()?;

    let initial = platform::scan_holders(&checkout, &current_user)?;
    if !initial.is_empty() {
        let mut terminated = Vec::with_capacity(initial.len());
        for process in &initial {
            if let Some(handle) = platform::terminate_if_same(process, &current_user) {
                terminated.push(handle);
            }
        }
        platform::wait_handles_shared_deadline(&terminated, KILL_EXIT_GRACE);
    }

    let remaining = platform::scan_holders(&checkout, &current_user)?;
    if !remaining.is_empty() {
        let mut pids: Vec<_> = remaining.into_iter().map(|process| process.pid).collect();
        pids.sort_unstable();
        pids.dedup();
        return Err(ProcError::HoldersRemain { pids });
    }
    Ok(())
}

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "Windows worktree holder discovery and termination require Win32 process, token, and PEB memory APIs"
)]
mod platform {
    use std::collections::HashSet;
    use std::ffi::{OsString, c_void};
    use std::io;
    use std::mem::size_of;
    use std::os::windows::ffi::OsStringExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::path::{Path, PathBuf};
    use std::ptr;
    use std::time::{Duration, Instant};

    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INSUFFICIENT_BUFFER, ERROR_INVALID_PARAMETER, FILETIME,
        GetLastError, HANDLE, WAIT_OBJECT_0,
    };
    #[cfg(test)]
    use windows_sys::Win32::Security::{CreateWellKnownSid, SECURITY_MAX_SID_SIZE, WinWorldSid};
    use windows_sys::Win32::Security::{
        EqualSid, GetTokenInformation, IsValidSid, PSID, TOKEN_QUERY, TOKEN_USER, TokenUser,
    };
    use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Diagnostics::Debug::ReadProcessMemory;
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetProcessTimes, OpenProcess, OpenProcessToken,
        PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_TERMINATE, QueryFullProcessImageNameW,
        TerminateProcess, WaitForSingleObject,
    };
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Threading::{IsWow64Process, PROCESS_VM_READ};

    use crate::error::{ProcError, Result};
    use crate::identity::{ProcessSnapshot, StartTime};

    use super::{ProcessIdentity, canonicalize_path_or_missing_tail, path_is_inside_checkout};

    const SYSTEM_PID: u32 = 4;
    const ANCESTOR_WALK_DEPTH: usize = 64;
    #[cfg(target_pointer_width = "64")]
    const PROCESS_BASIC_INFORMATION_CLASS: u32 = 0;
    #[cfg(target_pointer_width = "64")]
    const PEB_PROCESS_PARAMETERS_OFFSET: usize = 0x20;
    #[cfg(target_pointer_width = "64")]
    const PARAMS_FLAGS_OFFSET: usize = 0x08;
    #[cfg(target_pointer_width = "64")]
    const PARAMS_CURRENT_DIRECTORY_DOS_PATH_OFFSET: usize = 0x38;
    #[cfg(target_pointer_width = "64")]
    const RTL_USER_PROC_PARAMS_NORMALIZED: u32 = 0x01;
    #[cfg(target_pointer_width = "64")]
    const MAX_UNICODE_STRING_BYTES: u16 = 65_534;

    #[cfg(target_pointer_width = "64")]
    #[repr(C)]
    struct ProcessBasicInformation {
        reserved1: usize,
        peb_base_address: usize,
        reserved2: [usize; 2],
        unique_process_id: usize,
        reserved3: usize,
    }

    #[cfg(target_pointer_width = "64")]
    #[repr(C)]
    struct UnicodeString64 {
        length: u16,
        maximum_length: u16,
        _pad: u32,
        buffer: usize,
    }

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
        // Backing buffer aligned for `TOKEN_USER`; the SID pointer points inside it.
        Token(Vec<usize>),
        #[cfg(test)]
        Raw(Vec<u8>),
    }

    impl UserSid {
        fn psid(&self) -> PSID {
            match self {
                // SAFETY: `buf` was validated to contain a complete `TOKEN_USER`
                // with a non-null, valid `User.Sid` when constructed.
                Self::Token(buf) => unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid },
                #[cfg(test)]
                Self::Raw(raw) => raw.as_ptr().cast_mut().cast(),
            }
        }

        #[cfg(test)]
        pub(super) fn other_sid_for_test() -> io::Result<Self> {
            let cap = usize::try_from(SECURITY_MAX_SID_SIZE).unwrap_or(68);
            let mut raw = vec![0u8; cap];
            let mut len = u32::try_from(raw.len()).unwrap_or(68);
            // SAFETY: `raw` is writable for `len` bytes and `WinWorldSid` is a valid well-known SID type.
            if unsafe {
                CreateWellKnownSid(
                    WinWorldSid,
                    ptr::null_mut(),
                    raw.as_mut_ptr().cast(),
                    &raw mut len,
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            let used = usize::try_from(len).unwrap_or(0).min(raw.len());
            raw.truncate(used);
            // SAFETY: `raw` was initialized by `CreateWellKnownSid`.
            if raw.is_empty() || unsafe { IsValidSid(raw.as_ptr().cast_mut().cast()) } == 0 {
                return Err(io::Error::other("invalid test SID"));
            }
            Ok(Self::Raw(raw))
        }
    }

    fn open_process_handle(pid: u32, access: u32) -> std::result::Result<OwnedHandle, u32> {
        // SAFETY: `OpenProcess` takes integer arguments and returns null or a
        // fresh owned process handle.
        let raw = unsafe { OpenProcess(access, 0, pid) };
        if raw.is_null() {
            // SAFETY: Reads the thread-local Win32 error set by `OpenProcess`.
            return Err(unsafe { GetLastError() });
        }
        // SAFETY: `OpenProcess` succeeded and returned an owned handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
    }

    fn token_user_sid(token: HANDLE) -> io::Result<UserSid> {
        let mut needed: u32 = 0;
        // SAFETY: Null buffer with length 0 queries the required byte length.
        let _ =
            unsafe { GetTokenInformation(token, TokenUser, ptr::null_mut(), 0, &raw mut needed) };
        let min_bytes = size_of::<TOKEN_USER>();
        let needed_usize = usize::try_from(needed).unwrap_or(0);
        if needed_usize < min_bytes {
            return Err(io::Error::last_os_error());
        }
        let words = needed_usize.div_ceil(size_of::<usize>());
        let mut buf = vec![0usize; words];
        let cap_u32 = u32::try_from(buf.len() * size_of::<usize>())
            .map_err(|_| io::Error::other("token user buffer overflow"))?;
        let mut got: u32 = 0;
        // SAFETY: `buf` is aligned for `TOKEN_USER` and writable for `cap_u32` bytes.
        let ok = unsafe {
            GetTokenInformation(
                token,
                TokenUser,
                buf.as_mut_ptr().cast(),
                cap_u32,
                &raw mut got,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        if usize::try_from(got).unwrap_or(0) < min_bytes {
            return Err(io::Error::other("short TOKEN_USER response"));
        }
        // SAFETY: `got >= size_of::<TOKEN_USER>()` and `buf` is aligned for `TOKEN_USER`.
        let sid = unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid };
        if sid.is_null() {
            return Err(io::Error::other("null TOKEN_USER SID"));
        }
        // SAFETY: `sid` is a non-null SID pointer returned inside the validated `TOKEN_USER` buffer.
        if unsafe { IsValidSid(sid) } == 0 {
            return Err(io::Error::other("invalid TOKEN_USER SID"));
        }
        Ok(UserSid::Token(buf))
    }

    fn process_user_sid(process: HANDLE) -> io::Result<UserSid> {
        let mut raw_token: HANDLE = ptr::null_mut();
        // SAFETY: `process` is a valid process handle and `raw_token` receives an owned token handle.
        if unsafe { OpenProcessToken(process, TOKEN_QUERY, &raw mut raw_token) } == 0
            || raw_token.is_null()
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
        let token = unsafe { OwnedHandle::from_raw_handle(raw_token.cast()) };
        token_user_sid(token.as_raw_handle().cast())
    }

    pub(super) fn current_user_sid() -> Result<UserSid> {
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for the calling process.
        let current = unsafe { GetCurrentProcess() };
        process_user_sid(current).map_err(|source| ProcError::Io {
            context: "reading current Windows user SID",
            source,
        })
    }

    fn handle_matches_user(handle: &OwnedHandle, current_user: &UserSid) -> bool {
        let Ok(proc_user) = process_user_sid(handle.as_raw_handle().cast()) else {
            return false;
        };
        // SAFETY: Both `UserSid` values hold valid non-null SID pointers inside live buffers.
        unsafe { EqualSid(proc_user.psid(), current_user.psid()) != 0 }
    }

    fn filetime_to_u64(ft: FILETIME) -> u64 {
        (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime)
    }

    /// Returns `Some((start_time, is_running))` for `handle`.
    fn process_times(handle: &OwnedHandle) -> Option<(StartTime, bool)> {
        let mut creation = FILETIME {
            dwLowDateTime: 0,
            dwHighDateTime: 0,
        };
        let mut exit = FILETIME {
            dwLowDateTime: 0,
            dwHighDateTime: 0,
        };
        let mut kernel = FILETIME {
            dwLowDateTime: 0,
            dwHighDateTime: 0,
        };
        let mut user = FILETIME {
            dwLowDateTime: 0,
            dwHighDateTime: 0,
        };
        // SAFETY: `handle` has `PROCESS_QUERY_LIMITED_INFORMATION` and all four
        // `FILETIME` outputs are valid writable locals.
        let ok = unsafe {
            GetProcessTimes(
                handle.as_raw_handle().cast(),
                &raw mut creation,
                &raw mut exit,
                &raw mut kernel,
                &raw mut user,
            )
        };
        if ok == 0 {
            return None;
        }
        let running = exit.dwLowDateTime == 0 && exit.dwHighDateTime == 0;
        Some((filetime_to_u64(creation), running))
    }

    fn query_exe_path(handle: &OwnedHandle) -> Option<PathBuf> {
        for cap in [1024usize, 32_768usize] {
            let mut buf = vec![0u16; cap];
            let mut len = u32::try_from(buf.len()).ok()?;
            // SAFETY: `handle` has `PROCESS_QUERY_LIMITED_INFORMATION` and `buf`
            // holds `len` writable UTF-16 code units.
            let ok = unsafe {
                QueryFullProcessImageNameW(
                    handle.as_raw_handle().cast(),
                    0,
                    buf.as_mut_ptr(),
                    &raw mut len,
                )
            };
            if ok != 0 {
                let end = usize::try_from(len).unwrap_or(0).min(buf.len());
                if end == 0 {
                    return None;
                }
                return Some(PathBuf::from(OsString::from_wide(&buf[..end])));
            }
            // SAFETY: Reads thread-local Win32 error set by `QueryFullProcessImageNameW`.
            if unsafe { GetLastError() } != ERROR_INSUFFICIENT_BUFFER {
                return None;
            }
        }
        None
    }

    #[cfg(target_pointer_width = "64")]
    fn read_remote_bytes(handle: &OwnedHandle, addr: usize, dst: &mut [u8]) -> bool {
        if addr == 0 || dst.is_empty() {
            return false;
        }
        let mut bytes_read: usize = 0;
        // SAFETY: `handle` has `PROCESS_VM_READ`, `dst` is writable for `dst.len()`
        // bytes, and the kernel validates `addr` in the target address space.
        let ok = unsafe {
            ReadProcessMemory(
                handle.as_raw_handle().cast(),
                addr as *const c_void,
                dst.as_mut_ptr().cast(),
                dst.len(),
                &raw mut bytes_read,
            )
        };
        ok != 0 && bytes_read == dst.len()
    }

    #[cfg(target_pointer_width = "64")]
    fn query_cwd_path(
        pid: u32,
        query_handle: &OwnedHandle,
        captured_start: StartTime,
    ) -> Option<PathBuf> {
        let mut is_wow64: i32 = 0;
        // SAFETY: `query_handle` has `PROCESS_QUERY_LIMITED_INFORMATION` and
        // `is_wow64` is a valid writable local.
        if unsafe { IsWow64Process(query_handle.as_raw_handle().cast(), &raw mut is_wow64) } == 0
            || is_wow64 != 0
        {
            return None;
        }

        // Stage B: open `PROCESS_VM_READ` only for non-WOW64 same-user targets.
        let vm_handle =
            open_process_handle(pid, PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ).ok()?;
        let (vm_start, running) = process_times(&vm_handle)?;
        if !running || vm_start != captured_start {
            return None;
        }

        let mut pbi = ProcessBasicInformation {
            reserved1: 0,
            peb_base_address: 0,
            reserved2: [0; 2],
            unique_process_id: 0,
            reserved3: 0,
        };
        let mut ret_len: u32 = 0;
        let pbi_len = u32::try_from(size_of::<ProcessBasicInformation>()).ok()?;
        // SAFETY: `vm_handle` has `PROCESS_QUERY_LIMITED_INFORMATION`, and `pbi`
        // is writable for `pbi_len` bytes.
        let status = unsafe {
            NtQueryInformationProcess(
                vm_handle.as_raw_handle().cast(),
                PROCESS_BASIC_INFORMATION_CLASS,
                (&raw mut pbi).cast(),
                pbi_len,
                &raw mut ret_len,
            )
        };
        if status < 0 || pbi.peb_base_address == 0 {
            return None;
        }

        let mut params_bytes = [0u8; size_of::<usize>()];
        let params_addr = pbi
            .peb_base_address
            .checked_add(PEB_PROCESS_PARAMETERS_OFFSET)?;
        if !read_remote_bytes(&vm_handle, params_addr, &mut params_bytes) {
            return None;
        }
        let params_ptr = usize::from_ne_bytes(params_bytes);
        if params_ptr == 0 {
            return None;
        }

        let mut flags_bytes = [0u8; size_of::<u32>()];
        let flags_addr = params_ptr.checked_add(PARAMS_FLAGS_OFFSET)?;
        if !read_remote_bytes(&vm_handle, flags_addr, &mut flags_bytes) {
            return None;
        }
        if (u32::from_ne_bytes(flags_bytes) & RTL_USER_PROC_PARAMS_NORMALIZED) == 0 {
            return None;
        }

        // Read strictly `CurrentDirectory.DosPath` (`+0x38`); never touch
        // `CommandLine` (`+0x70`) or `Environment` (`+0x80`).
        let mut us_bytes = [0u8; size_of::<UnicodeString64>()];
        let dos_path_addr = params_ptr.checked_add(PARAMS_CURRENT_DIRECTORY_DOS_PATH_OFFSET)?;
        if !read_remote_bytes(&vm_handle, dos_path_addr, &mut us_bytes) {
            return None;
        }
        let us = UnicodeString64 {
            length: u16::from_ne_bytes([us_bytes[0], us_bytes[1]]),
            maximum_length: u16::from_ne_bytes([us_bytes[2], us_bytes[3]]),
            _pad: u32::from_ne_bytes([us_bytes[4], us_bytes[5], us_bytes[6], us_bytes[7]]),
            buffer: usize::from_ne_bytes([
                us_bytes[8],
                us_bytes[9],
                us_bytes[10],
                us_bytes[11],
                us_bytes[12],
                us_bytes[13],
                us_bytes[14],
                us_bytes[15],
            ]),
        };
        if us.length == 0
            || !us.length.is_multiple_of(2)
            || us.length > us.maximum_length
            || us.length > MAX_UNICODE_STRING_BYTES
            || us.buffer == 0
        {
            return None;
        }

        let byte_len = usize::from(us.length);
        let mut raw_utf16 = vec![0u8; byte_len];
        if !read_remote_bytes(&vm_handle, us.buffer, &mut raw_utf16) {
            return None;
        }
        let (after_start, after_running) = process_times(&vm_handle)?;
        if !after_running || after_start != captured_start {
            return None;
        }

        let mut wide: Vec<u16> = raw_utf16
            .as_chunks::<2>()
            .0
            .iter()
            .copied()
            .map(u16::from_ne_bytes)
            .collect();
        while wide.last() == Some(&0) {
            wide.pop();
        }
        if wide.is_empty() {
            return None;
        }
        Some(PathBuf::from(OsString::from_wide(&wide)))
    }

    #[cfg(not(target_pointer_width = "64"))]
    fn query_cwd_path(
        _pid: u32,
        _query_handle: &OwnedHandle,
        _captured_start: StartTime,
    ) -> Option<PathBuf> {
        None
    }

    fn canonicalize_candidate(path: PathBuf) -> PathBuf {
        canonicalize_path_or_missing_tail(&path).unwrap_or(path)
    }

    pub(super) fn inspect_holder(
        pid: u32,
        checkout: &Path,
        current_user: &UserSid,
    ) -> Option<ProcessIdentity> {
        // Stage A: least-privilege query handle + same-user SID gate.
        let query_handle = match open_process_handle(pid, PROCESS_QUERY_LIMITED_INFORMATION) {
            Ok(handle) => handle,
            Err(ERROR_INVALID_PARAMETER | ERROR_ACCESS_DENIED) => return None,
            Err(err) => {
                tracing::debug!(pid, err, "skipping unreadable Windows process");
                return None;
            }
        };
        let (start_time, running) = process_times(&query_handle)?;
        if !running {
            return None;
        }
        if !handle_matches_user(&query_handle, current_user) {
            return None;
        }

        let exe_match = query_exe_path(&query_handle)
            .map(canonicalize_candidate)
            .is_some_and(|exe| path_is_inside_checkout(&exe, checkout));

        let holds_checkout = exe_match
            || query_cwd_path(pid, &query_handle, start_time)
                .map(canonicalize_candidate)
                .is_some_and(|cwd| path_is_inside_checkout(&cwd, checkout));

        if !holds_checkout {
            return None;
        }
        let (final_start, still_running) = process_times(&query_handle)?;
        (still_running && final_start == start_time).then_some(ProcessIdentity { pid, start_time })
    }

    pub(super) fn excluded_pids(snapshot: &ProcessSnapshot, self_pid: u32) -> HashSet<u32> {
        let mut excluded: HashSet<u32> = HashSet::new();
        excluded.insert(0);
        excluded.insert(SYSTEM_PID);
        excluded.insert(self_pid);
        excluded.extend(snapshot.parent_chain(self_pid, ANCESTOR_WALK_DEPTH));
        excluded
    }

    pub(super) fn scan_holders(
        checkout: &Path,
        current_user: &UserSid,
    ) -> Result<Vec<ProcessIdentity>> {
        let snapshot = ProcessSnapshot::capture().ok_or_else(|| ProcError::Io {
            context: "enumerating Windows processes",
            source: io::Error::other("failed to capture Windows process snapshot"),
        })?;
        let excluded = excluded_pids(&snapshot, std::process::id());

        let mut holders = Vec::new();
        for pid in snapshot.pids() {
            if excluded.contains(&pid) {
                continue;
            }
            if let Some(identity) = inspect_holder(pid, checkout, current_user) {
                holders.push(identity);
            }
        }
        Ok(holders)
    }

    pub(super) fn terminate_if_same(
        process: &ProcessIdentity,
        current_user: &UserSid,
    ) -> Option<OwnedHandle> {
        let handle = open_process_handle(
            process.pid,
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_TERMINATE | SYNCHRONIZE,
        )
        .ok()?;
        // SAFETY: `handle` has `SYNCHRONIZE`.
        if unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), 0) } == WAIT_OBJECT_0 {
            return None;
        }
        let (current_start, running) = process_times(&handle)?;
        if !running
            || current_start != process.start_time
            || !handle_matches_user(&handle, current_user)
        {
            return None;
        }
        // SAFETY: `handle` has `PROCESS_TERMINATE`, and PID, creation time, and
        // user SID were re-verified on this exact handle.
        let _ = unsafe { TerminateProcess(handle.as_raw_handle().cast(), 1) };
        Some(handle)
    }

    pub(super) fn wait_handles_shared_deadline(handles: &[OwnedHandle], grace: Duration) {
        let deadline = Instant::now() + grace;
        for handle in handles {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let ms = u32::try_from(remaining.as_millis()).unwrap_or(u32::MAX - 1);
            // SAFETY: Each `handle` is a valid process handle with `SYNCHRONIZE`.
            let _ = unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), ms) };
            if remaining.is_zero() {
                break;
            }
        }
    }
}

#[cfg(all(test, windows))]
mod win_tests {
    use std::os::windows::process::CommandExt as _;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};

    use super::{
        KILL_EXIT_GRACE, ProcessIdentity, canonicalize_path_or_missing_tail,
        path_is_inside_checkout, platform, sweep,
    };
    use crate::identity::{ProcessSnapshot, process_start_time};

    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    struct ChildGuard(Child);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn spawn_hidden_holder(cwd: &Path) -> std::io::Result<ChildGuard> {
        let child = Command::new("findstr.exe")
            .arg("$^")
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()?;
        Ok(ChildGuard(child))
    }

    #[test]
    fn windows_path_is_inside_checkout_handles_case_slashes_verbatim_and_siblings() {
        let checkout = Path::new(r"C:\Work\wt");
        assert!(path_is_inside_checkout(Path::new(r"C:\Work\wt"), checkout));
        assert!(path_is_inside_checkout(
            Path::new(r"c:/WORK/WT/sub\nested"),
            checkout
        ));
        assert!(path_is_inside_checkout(
            Path::new(r"\\?\C:\Work\wt\"),
            checkout
        ));
        assert!(path_is_inside_checkout(
            Path::new(r"C:\Work\wt\sub"),
            Path::new(r"\\?\C:\Work\wt\")
        ));
        assert!(!path_is_inside_checkout(
            Path::new(r"C:\Work\wt2"),
            checkout
        ));
        assert!(!path_is_inside_checkout(
            Path::new(r"C:\Work\wt2\sub"),
            checkout
        ));
        assert!(path_is_inside_checkout(
            Path::new(r"\\?\UNC\srv\share\wt\sub"),
            Path::new(r"\\SRV\SHARE\WT")
        ));
        assert!(!path_is_inside_checkout(
            Path::new(r"\\srv\share\wt2"),
            Path::new(r"\\srv\share\wt")
        ));

        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let missing_sub = tmp.path().join("deleted-branch").join("nested");
        let resolved = canonicalize_path_or_missing_tail(&missing_sub).unwrap();
        assert!(path_is_inside_checkout(&resolved, &root));
        assert!(!path_is_inside_checkout(
            &PathBuf::from(format!("{}-sibling", root.display())),
            &root
        ));
    }

    #[tokio::test]
    async fn windows_sweep_terminates_checkout_holder_and_leaves_sibling_alive() {
        let checkout_dir = tempfile::tempdir().unwrap();
        let sibling_dir = tempfile::tempdir().unwrap();

        let mut holder = spawn_hidden_holder(checkout_dir.path()).unwrap();
        let mut sibling = spawn_hidden_holder(sibling_dir.path()).unwrap();
        let holder_pid = holder.0.id();
        let sibling_pid = sibling.0.id();

        let checkout_canon = std::fs::canonicalize(checkout_dir.path()).unwrap();
        let user = platform::current_user_sid().unwrap();
        let discovered = platform::scan_holders(&checkout_canon, &user).unwrap();
        let discovered_pids: Vec<u32> = discovered.iter().map(|p| p.pid).collect();
        assert!(
            discovered_pids.contains(&holder_pid),
            "expected holder pid {holder_pid} in {discovered_pids:?}"
        );
        assert!(
            !discovered_pids.contains(&sibling_pid),
            "sibling pid {sibling_pid} must not match checkout"
        );
        assert!(
            !discovered_pids.contains(&std::process::id()),
            "current process must be excluded"
        );

        sweep(checkout_dir.path()).await.unwrap();

        let holder_status = holder.0.try_wait().unwrap();
        assert!(
            holder_status.is_some(),
            "checkout holder pid {holder_pid} must have exited after sweep"
        );
        assert!(
            sibling.0.try_wait().unwrap().is_none(),
            "sibling pid {sibling_pid} outside checkout must stay alive"
        );
    }

    #[test]
    fn windows_mismatched_sid_never_terminates_owned_child() {
        let checkout_dir = tempfile::tempdir().unwrap();
        let checkout_canon = std::fs::canonicalize(checkout_dir.path()).unwrap();

        let mut child = spawn_hidden_holder(checkout_dir.path()).unwrap();
        let pid = child.0.id();
        let actual_start = process_start_time(pid).unwrap();
        let other_sid = platform::UserSid::other_sid_for_test().unwrap();

        assert!(
            platform::inspect_holder(pid, &checkout_canon, &other_sid).is_none(),
            "holder discovery must skip a process whose user SID does not match"
        );
        let mismatched = platform::terminate_if_same(
            &ProcessIdentity {
                pid,
                start_time: actual_start,
            },
            &other_sid,
        );
        assert!(
            mismatched.is_none(),
            "terminate_if_same must refuse when token SID does not match"
        );
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "owned child pid {pid} must stay alive after mismatched-SID check"
        );
    }

    #[test]
    fn windows_reused_pid_creation_time_mismatch_is_not_terminated() {
        let checkout_dir = tempfile::tempdir().unwrap();
        let mut child = spawn_hidden_holder(checkout_dir.path()).unwrap();
        let pid = child.0.id();
        let actual_start = process_start_time(pid).unwrap();
        let current_user = platform::current_user_sid().unwrap();

        let reused = platform::terminate_if_same(
            &ProcessIdentity {
                pid,
                start_time: actual_start.saturating_add(1),
            },
            &current_user,
        );
        assert!(
            reused.is_none(),
            "terminate_if_same must refuse when creation time differs"
        );
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "owned child pid {pid} must stay alive when creation time mismatches"
        );

        let terminated = platform::terminate_if_same(
            &ProcessIdentity {
                pid,
                start_time: actual_start,
            },
            &current_user,
        );
        let handle = terminated.expect("matching pid, creation time, and SID must terminate");
        platform::wait_handles_shared_deadline(&[handle], KILL_EXIT_GRACE);
        assert!(
            child.0.try_wait().unwrap().is_some(),
            "owned child pid {pid} must exit after verified termination"
        );
    }

    #[test]
    fn windows_caller_and_ancestors_are_excluded_from_holder_scan() {
        let snapshot = ProcessSnapshot::capture().unwrap();
        let self_pid = std::process::id();
        let chain = snapshot.parent_chain(self_pid, 64);
        assert!(
            !chain.is_empty(),
            "test process should have at least one verified ancestor"
        );

        let excluded = platform::excluded_pids(&snapshot, self_pid);
        assert!(excluded.contains(&0));
        assert!(excluded.contains(&4));
        assert!(excluded.contains(&self_pid));
        for &ancestor in &chain {
            assert!(
                excluded.contains(&ancestor),
                "ancestor pid {ancestor} must be excluded"
            );
        }

        let current_user = platform::current_user_sid().unwrap();
        let exe_dir =
            std::fs::canonicalize(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
        let cwd_dir = std::fs::canonicalize(std::env::current_dir().unwrap()).unwrap();
        for dir in [exe_dir, cwd_dir] {
            let scanned = platform::scan_holders(&dir, &current_user).unwrap();
            let pids: Vec<u32> = scanned.iter().map(|p| p.pid).collect();
            assert!(
                !pids.contains(&self_pid),
                "caller pid {self_pid} must never appear in holder scan"
            );
            for &ancestor in &chain {
                assert!(
                    !pids.contains(&ancestor),
                    "ancestor pid {ancestor} must never appear in holder scan"
                );
            }
        }
    }
}
