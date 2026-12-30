//! Processes whose working directory or executable is inside a worktree.
//!
//! On all platforms, this sweep inspects process working directories and
//! executables only; processes holding only open file handles or non-cwd
//! directory handles are outside the sweep scope.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::collections::HashSet;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::io;
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
use std::path::Path;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::{Component, PathBuf};
use std::sync::Arc;
#[cfg(windows)]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::time::Duration;
use std::time::Instant;

#[cfg(not(windows))]
use parking_lot::Mutex;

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

/// A process that works in a checkout, as one scan read it.
#[derive(Debug, Clone)]
pub struct ProcessIdentity {
    pub pid: u32,
    /// With the pid, the identity of the process.
    pub start_time: crate::identity::StartTime,
    pub parent: u32,
    /// File name of its executable, never its command line.
    pub program: String,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn program_name(executable: Option<&Path>) -> String {
    let name = executable.and_then(Path::file_name);
    let name = name.unwrap_or("unknown program".as_ref());
    name.to_string_lossy().escape_debug().to_string()
}

/// Looks once for processes of this user whose cwd or executable is inside `path`
/// and signals none. Skips this process, its ancestors, its group and its direct
/// children (a running Git). Blocking. Linux and macOS only: else it finds none.
pub fn look(path: &std::path::Path) -> crate::Result<Vec<ProcessIdentity>> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let checkout = canonicalize_path_or_missing_tail(path).map_err(|source| ProcError::Io {
            context: "canonicalizing worktree checkout",
            source,
        })?;
        let mut found = platform::holders(&checkout, &ancestor_pids()?)?;
        found.retain(|process| process.parent != std::process::id());
        Ok(found)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = path;
        Ok(Vec::new())
    }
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
/// are excluded. On all platforms, the sweep checks process working directories
/// and executables only (open file handles and non-cwd directory handles are
/// outside the sweep scope). On Unix, paths are canonicalized before component-wise
/// comparison, and matching processes receive SIGTERM, up to two seconds to
/// exit, then SIGKILL, returning [`ProcError::HoldersRemain`] if any remain.
/// On Windows, this function detects active or unverifiable processes holding
/// `path` by resolving validated local volume roots, pinning and re-verifying
/// checkout root identity (dropping the pin before returning), walking
/// handle-relative components without following reparse points under an overall
/// sweep deadline and loop bounds, and matching 128-bit directory file identity
/// without terminating processes, returning [`ProcError::HoldersDetected`] with
/// each process ID, executable image name, and static refusal reason when
/// unverified (Fleet-owned children inside Job Objects are stopped through
/// their Job Object). Reuse clears only when every process on the host is
/// proven exited, another user account, a verified `(pid, start_time)` ancestor
/// (plus kernel PIDs `0` and `4`), or outside the checkout across a converged
/// rescan; any other access-denied, unreadable, or unproven process, network or
/// directory-mounted volume path, duplicate or unrepresentable snapshot PID,
/// timeout or cancellation, or failed enumeration or ancestor verification
/// refuses reuse.
#[cfg(windows)]
pub async fn sweep(path: &Path) -> crate::Result<()> {
    let path = path.to_path_buf();
    sweep_windows_with(Arc::new(Instant::now), move |deadline, now, cancelled| {
        sweep_blocking(&path, deadline, now.as_ref(), &cancelled)
    })
    .await
}

#[cfg(windows)]
async fn sweep_windows_with<W>(
    now: Arc<dyn Fn() -> Instant + Send + Sync>,
    worker: W,
) -> crate::Result<()>
where
    W: FnOnce(
            Instant,
            Arc<dyn Fn() -> Instant + Send + Sync>,
            Arc<AtomicBool>,
        ) -> crate::Result<()>
        + Send
        + 'static,
{
    struct CancelOnDrop(Arc<AtomicBool>);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let deadline = now() + platform::SWEEP_DEADLINE;
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel = CancelOnDrop(Arc::clone(&cancelled));
    let task_cancelled = Arc::clone(&cancelled);
    let task_now = Arc::clone(&now);
    let outer = platform::SWEEP_DEADLINE + platform::ASYNC_SWEEP_GRACE;
    let result = match tokio::time::timeout(
        outer,
        tokio::task::spawn_blocking(move || {
            platform::SweepDeadline::new(deadline, task_now.as_ref(), &task_cancelled)
                .check("blocking worker dispatch")?;
            worker(deadline, task_now, task_cancelled)
        }),
    )
    .await
    {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(ProcError::Io {
            context: "joining worktree holder sweep",
            source: io::Error::other(error),
        }),
        Err(_) => {
            cancelled.store(true, Ordering::Release);
            tracing::warn!("Windows worktree holder sweep exceeded outer timeout");
            Err(ProcError::Io {
                context: "scanning Windows process holders",
                source: io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Windows holder sweep exceeded outer timeout",
                ),
            })
        }
    };
    if result.is_ok() {
        platform::SweepDeadline::new(deadline, now.as_ref(), &cancelled)
            .check("async completion")?;
    }
    result
}

/// The holder sweep requires process enumeration and start-time identities.
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn stop_in<S>(_: &std::path::Path, _: S, _: &Mutex<Instant>) -> crate::Result<()> {
    Err(crate::ProcError::Unsupported("worktree holder sweep"))
}

#[cfg(windows)]
fn sweep_blocking(
    path: &Path,
    deadline: Instant,
    now: &(dyn Fn() -> Instant + Sync),
    cancelled: &AtomicBool,
) -> crate::Result<()> {
    let deadline = platform::SweepDeadline::new(deadline, now, cancelled);
    deadline.check("checkout root resolution")?;
    let (checkout_id, pinned_root) = platform::pin_checkout_dir(path, &deadline)?;
    deadline.check("ancestor walk")?;
    let excluded = platform::excluded_processes()?;
    deadline.check("token identity")?;
    let current_identity = platform::current_token_identity()?;
    deadline.check("process scan")?;
    let result =
        platform::sweep_converged(checkout_id, &excluded, &current_identity, &deadline, || {
            platform::verify_pinned_checkout_root(path, checkout_id, &pinned_root, &deadline)
        });
    drop(pinned_root);
    if result.is_ok() {
        deadline.check("sweep completion")?;
    }
    result
}

#[cfg(windows)]
fn sort_and_dedup_holders(mut holders: Vec<HolderProcess>) -> Vec<HolderProcess> {
    holders.sort_by(|a, b| {
        a.pid
            .cmp(&b.pid)
            .then_with(|| a.reason.is_some().cmp(&b.reason.is_some()))
            .then_with(|| a.image.is_none().cmp(&b.image.is_none()))
            .then_with(|| a.image.cmp(&b.image))
            .then_with(|| a.reason.cmp(&b.reason))
    });
    holders.dedup_by_key(|holder| holder.pid);
    holders
}

/// Lets a [`sweep`] signal. The drop ends that: at a time-out, a cancel or the end of the runtime.
#[cfg(not(windows))]
#[derive(Debug)]
pub struct MaySignal(Arc<Mutex<Instant>>);

#[cfg(not(windows))]
impl Drop for MaySignal {
    fn drop(&mut self) {
        *self.0.lock() = Instant::now();
    }
}

/// Stops same-user processes whose cwd or executable is inside `path`: SIGTERM, up to two seconds
/// to exit, then SIGKILL, none after `end` or when `same` refuses the canonical `path`. It leaves
/// out this process, its ancestors and its group. The work blocks, and a path that does not
/// answer can hold it: run it on its own thread with a limit, and keep [`MaySignal`] meanwhile.
#[cfg(not(windows))]
pub fn sweep(
    path: std::path::PathBuf,
    end: Instant,
    same: impl Fn(&std::path::Path) -> bool + Send,
) -> (MaySignal, impl FnOnce() -> crate::Result<()> + Send) {
    let end = Arc::new(Mutex::new(end));
    let may_signal = MaySignal(Arc::clone(&end));
    (may_signal, move || stop_in(&path, same, &end))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn stop_in(path: &Path, same: impl Fn(&Path) -> bool, end: &Mutex<Instant>) -> crate::Result<()> {
    let excluded = ancestor_pids()?;
    // `path` is not resolved again, and the look comes after the scan: right before the signals.
    let scan = || {
        let found = platform::holders(path, &excluded)?;
        same(path).then_some(found).ok_or(ProcError::FolderReplaced)
    };
    let initial = scan()?;
    for process in &initial {
        signal_if_same(process, Sig::Term, end)?;
    }

    // A fresh scan catches holders that survived TERM as well as processes
    // that began holding the checkout while the grace period was running.
    let survivors = if initial.is_empty() {
        scan()?
    } else {
        poll_holders(&scan, TERM_GRACE, TERM_POLL_INTERVAL)?
    };
    for process in &survivors {
        signal_if_same(process, Sig::Kill, end)?;
    }

    let remaining = if survivors.is_empty() {
        scan()?
    } else {
        poll_holders(&scan, KILL_EXIT_GRACE, KILL_POLL_INTERVAL)?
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
    scan: &impl Fn() -> crate::Result<Vec<ProcessIdentity>>,
    grace: Duration,
    interval: Duration,
) -> crate::Result<Vec<ProcessIdentity>> {
    let deadline = Instant::now() + grace;
    loop {
        let holders = scan()?;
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
fn signal_if_same(process: &ProcessIdentity, sig: Sig, end: &Mutex<Instant>) -> crate::Result<()> {
    if identity_matches(
        process.start_time,
        identity::process_start_time(process.pid),
    ) {
        // Locked until the signal is sent, and nothing in between can hang.
        let end = end.lock();
        if Instant::now() >= *end {
            let pids = vec![process.pid];
            return Err(ProcError::HoldersRemain { pids });
        }
        sys::kill_pid(process.pid, sig)?;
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
        // The kernel gives -1 as the group of a process that has already ended.
        let fields = contents.rsplit(')').next().unwrap_or_default();
        if fields.split_ascii_whitespace().nth(2) == Some("-1") {
            return Ok(None);
        }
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
        let mut unreadable = 0_u32;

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
            unreadable += u32::from(cwd.is_none() && executable.is_none());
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
                    parent: stat.parent_pid,
                    program: super::program_name(executable.as_deref()),
                });
            }
        }
        tracing::debug!(unreadable, "processes whose folder cannot be read");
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

        /// A process that has ended has no group any more: the kernel writes
        /// `-1` for it, with no parent and no session.
        #[test]
        fn an_ended_process_is_skipped_and_a_cut_stat_is_an_error() {
            let rest = "0 -1 4194564 0 0 0 0 0 0 0 0 20 0 0 0 7310 0 0";
            let read = |text: String| process_stat(LISTED_PID, |_| Ok(text));
            let ended = read(format!("123 (a) b) X 0 -1 -1 {rest}"));
            assert!(matches!(ended, Ok(None)), "{ended:?}");
            let runs = read(format!("123 (a) b) S 1 77 77 {rest}"));
            assert!(matches!(runs, Ok(Some(stat)) if stat.process_group == 77));
            for cut in ["", "123 (a) b) S 1 77 77"] {
                assert!(read(cut.into()).is_err(), "{cut:?}");
            }
        }
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod late_sweep_tests {
    use super::*;
    use std::io::Read as _;
    use std::os::unix::{fs::MetadataExt as _, process::CommandExt as _};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;

    #[test]
    fn a_late_sweep_and_one_of_a_replaced_folder_signal_nothing() {
        // The sweep hangs right before TERM, or (late) between TERM and KILL.
        for event in ["drop", "late drop", "limit", "link", "late folder"] {
            let late = usize::from(event.starts_with("late"));
            let trap = ["", "trap '' TERM; "][late];
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            let [folder, other, aside] = ["folder", "other", "aside"].map(|name| root.join(name));
            let programs = [(&folder, trap), (&other, "")].map(|(at, trap)| {
                std::fs::create_dir(at).unwrap();
                let mut sh = Command::new("/bin/sh");
                sh.args(["-c", &format!("{trap}echo; read x; exit 7")]);
                sh.current_dir(at).process_group(0);
                sh.stdin(Stdio::piped()).stdout(Stdio::piped());
                let mut sh = sh.spawn().unwrap();
                let started = sh.stdout.as_mut().unwrap();
                started.read_exact(&mut [0]).unwrap();
                sh
            });
            let proved = std::fs::symlink_metadata(&folder).unwrap().ino();
            let (hung, hangs) = mpsc::channel();
            let (wake, wait) = mpsc::channel::<()>();
            let same = move |now: &Path| {
                let _ = (hung.send(()), wait.recv());
                std::fs::symlink_metadata(now).unwrap().ino() == proved
            };
            let limit = Duration::from_secs(if event == "limit" { 0 } else { 600 });
            let (may_signal, work) = sweep(folder.clone(), Instant::now() + limit, same);
            if event == "link" {
                std::fs::rename(&folder, &aside).unwrap();
                std::os::unix::fs::symlink(&other, &folder).unwrap();
            }
            let sweep = std::thread::spawn(work);
            for _ in 0..late {
                hangs.recv().unwrap();
                wake.send(()).unwrap();
            }
            hangs.recv().unwrap();
            let _may_signal = (!event.ends_with("drop")).then_some(may_signal);
            if event == "late folder" {
                std::fs::rename(&folder, &aside).unwrap();
                std::fs::rename(&other, &folder).unwrap();
            }
            drop(wake);
            assert!(sweep.join().unwrap().is_err(), "{event}");
            for mut program in programs {
                // Its input ends here. It gives 7 only if no signal came before.
                let ended = program.wait().unwrap();
                assert_eq!(ended.code(), Some(7), "{event}: {ended}");
            }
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
pub(crate) use platform::process_ids;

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
        let mut unreadable = 0_u32;
        for pid in pids {
            // The program, if it works in the checkout.
            let mut holds_checkout = || -> Result<Option<String>> {
                let cwd = canonical_process_path(pid, "cwd", cwd_for(pid)?)?;
                let executable = canonical_process_path(pid, "executable", executable_for(pid)?)?;
                unreadable += u32::from(cwd.is_none() && executable.is_none());
                let holds = [&cwd, &executable]
                    .into_iter()
                    .flatten()
                    .any(|path| super::path_is_inside_checkout(path, checkout));
                Ok(holds.then(|| super::program_name(executable.as_deref())))
            };
            let info = match info_for(pid) {
                Ok(info) => info,
                Err(source) => {
                    if matches!(source.raw_os_error(), Some(libc::EPERM | libc::ESRCH))
                        && holds_checkout()?.is_none()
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
            let Some(program) = holds_checkout()? else {
                continue;
            };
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
                    parent: info.pbi_ppid,
                    program,
                });
            }
        }
        tracing::debug!(unreadable, "processes whose folder cannot be read");
        Ok(holders)
    }

    #[expect(
        unsafe_code,
        reason = "proc_listallpids is a libc syscall wrapper with no safe equivalent in rustix"
    )]
    pub(crate) fn process_ids() -> Result<Vec<u32>> {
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
pub(crate) use platform::{query_process_image_path, same_sid, user_sid};

#[cfg(windows)]
mod platform {
    use std::collections::{HashMap, HashSet};
    use std::ffi::{OsString, c_void};
    use std::io;
    use std::mem::{MaybeUninit, align_of, offset_of, size_of};
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::windows::io::{
        AsHandle as _, AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle,
    };
    use std::path::{Path, PathBuf};
    use std::ptr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    #[cfg(not(target_pointer_width = "64"))]
    use windows_sys::Win32::Foundation::ERROR_NO_MORE_FILES;
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle};
    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INSUFFICIENT_BUFFER, ERROR_INVALID_DATA,
        ERROR_INVALID_PARAMETER, ERROR_MORE_DATA, GetLastError, HANDLE, INVALID_HANDLE_VALUE, LUID,
        STILL_ACTIVE, WAIT_OBJECT_0, WAIT_TIMEOUT,
    };
    #[cfg(test)]
    use windows_sys::Win32::Security::{CreateWellKnownSid, SECURITY_MAX_SID_SIZE, WinWorldSid};
    use windows_sys::Win32::Security::{
        EqualSid, GetTokenInformation, IsValidSid, PSID, TOKEN_QUERY, TOKEN_STATISTICS, TOKEN_USER,
        TokenStatistics, TokenUser,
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
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_STANDARD_INFO, FileStandardInfo, GetFinalPathNameByHandleW,
    };
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Diagnostics::Debug::ReadProcessMemory;
    #[cfg(not(target_pointer_width = "64"))]
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
        TH32CS_SNAPPROCESS,
    };
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetExitCodeProcess, OpenProcess, OpenProcessToken, PROCESS_NAME_NATIVE,
        PROCESS_QUERY_LIMITED_INFORMATION, QueryFullProcessImageNameW, WaitForSingleObject,
    };
    #[cfg(target_pointer_width = "64")]
    use windows_sys::Win32::System::Threading::{PROCESS_DUP_HANDLE, PROCESS_VM_READ};

    use crate::error::{HolderProcess, ProcError, Result};
    use crate::identity::{self, ParentChain, ParentChainStop, StartTime};
    use crate::win_job;

    pub(super) const SWEEP_DEADLINE: Duration = Duration::from_secs(10);
    pub(super) const ASYNC_SWEEP_GRACE: Duration = Duration::from_secs(1);
    const SYSTEM_PID: u32 = 4;
    const ANCESTOR_WALK_DEPTH: usize = 64;
    const MAX_SCAN_PASSES: usize = 5;
    #[cfg(target_pointer_width = "64")]
    const MAX_SNAPSHOT_ATTEMPTS: usize = 8;
    const MAX_SNAPSHOT_PROCESSES: usize = 65_536;
    const MAX_PATH_WALK_STEPS: usize = 256;
    const INITIAL_IMAGE_NAME_CAP: usize = 1024;
    const MAX_IMAGE_NAME_CAP: usize = 32_768;
    const INITIAL_DOS_DEVICE_CAP: usize = 1024;
    const MAX_DOS_DEVICE_CAP: usize = 32_768;
    const INITIAL_VOLUME_MOUNT_CAP: usize = 512;
    const MAX_VOLUME_MOUNT_CAP: usize = 32_768;
    const MAX_REPARSE_HOPS: usize = 16;
    #[cfg(target_pointer_width = "64")]
    const INITIAL_SPI_BUFFER_BYTES: usize = 512 * 1024;
    #[cfg(target_pointer_width = "64")]
    const MAX_SPI_BUFFER_BYTES: usize = 64 * 1024 * 1024;
    #[cfg(target_pointer_width = "64")]
    const SYSTEM_PROCESS_INFORMATION_CLASS: u32 = 5;
    #[cfg(target_pointer_width = "64")]
    const SPI_FIXED_STRUCT_SIZE: usize = 0x100;
    #[cfg(target_pointer_width = "64")]
    const STI_STRUCT_SIZE: usize = 0x50;
    #[cfg(target_pointer_width = "64")]
    const STATUS_INFO_LENGTH_MISMATCH: i32 = 0xC000_0004_u32.cast_signed();
    #[cfg(target_pointer_width = "64")]
    const VOLUME_NAME_DOS: u32 = 0x0;
    #[cfg(target_pointer_width = "64")]
    const VOLUME_NAME_GUID: u32 = 0x1;
    #[cfg(target_pointer_width = "64")]
    const VOLUME_NAME_NT: u32 = 0x2;
    #[cfg(target_pointer_width = "64")]
    const OBJECT_TYPE_INFORMATION_CLASS: u32 = 2;

    const DRIVE_REMOVABLE: u32 = 2;
    const DRIVE_FIXED: u32 = 3;
    #[cfg(test)]
    const DRIVE_REMOTE: u32 = 4;
    const DRIVE_RAMDISK: u32 = 6;

    const FILE_TRAVERSE: u32 = 0x0000_0020;
    const FILE_READ_ATTRIBUTES: u32 = 0x0000_0080;
    const FILE_OPEN: u32 = 0x0000_0001;
    const FILE_SYNCHRONOUS_IO_NONALERT: u32 = 0x0000_0020;
    const FILE_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const OBJ_CASE_INSENSITIVE: u32 = 0x0000_0040;

    const FILE_FS_DEVICE_INFORMATION_CLASS: u32 = 4;
    const FILE_DEVICE_DISK: u32 = 0x0000_0007;
    const FILE_REMOTE_DEVICE: u32 = 0x0000_0010;

    const FSCTL_GET_REPARSE_POINT: u32 = 0x0009_00A8;
    const MAXIMUM_REPARSE_DATA_BUFFER_SIZE: usize = 16 * 1024;
    const IO_REPARSE_TAG_MOUNT_POINT: u32 = 0xA000_0003;
    const IO_REPARSE_TAG_SYMLINK: u32 = 0xA000_000C;
    const IO_REPARSE_TAG_WOF: u32 = 0x8000_0017;
    const SYMLINK_FLAG_RELATIVE: u32 = 0x0000_0001;

    const STATUS_ACCESS_DENIED: i32 = 0xC000_0022_u32.cast_signed();
    const STATUS_OBJECT_NAME_INVALID: i32 = 0xC000_0033_u32.cast_signed();
    const STATUS_OBJECT_NAME_NOT_FOUND: i32 = 0xC000_0034_u32.cast_signed();
    const STATUS_OBJECT_PATH_NOT_FOUND: i32 = 0xC000_003A_u32.cast_signed();
    const STATUS_NAME_TOO_LONG: i32 = 0xC000_0106_u32.cast_signed();

    const REASON_PROCESS_ACCESS_DENIED: &str = "process access denied";
    const REASON_PROCESS_IDENTITY_UNAVAILABLE: &str = "process identity unavailable";
    const REASON_TOKEN_IDENTITY_UNAVAILABLE: &str = "process token unavailable";
    const REASON_EXECUTABLE_UNVERIFIED: &str = "process executable unverified";
    const REASON_CROSS_LOGON_PROCESS: &str = "cross-logon process";
    const REASON_CWD_ACCESS_DENIED: &str = "process working directory access denied";
    const REASON_CWD_UNREADABLE: &str = "process working directory unreadable";
    const REASON_CWD_UNVERIFIED: &str = "process working directory unverified";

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
    const PARAMS64_CURRENT_DIRECTORY_OFFSET: usize = 0x38;
    #[cfg(target_pointer_width = "64")]
    const PARAMS32_CURRENT_DIRECTORY_OFFSET: usize = 0x24;
    #[cfg(target_pointer_width = "64")]
    const RTL_USER_PROC_PARAMS_NORMALIZED: u32 = 0x01;
    #[cfg(target_pointer_width = "64")]
    const MAX_PEB_CWD_BYTES: usize = 65_534;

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
    struct SystemProcessInformationHeader {
        next_entry_offset: u32,
        number_of_threads: u32,
        working_set_private_size: i64,
        hard_fault_count: u32,
        number_of_threads_high_watermark: u32,
        cycle_time: u64,
        create_time: i64,
        user_time: i64,
        kernel_time: i64,
        image_name: NtUnicodeString,
        base_priority: i32,
        _pad0: u32,
        unique_process_id: usize,
        inherited_from_unique_process_id: usize,
        handle_count: u32,
        session_id: u32,
    }
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<SystemProcessInformationHeader>() == 0x68);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<SystemProcessInformationHeader>() <= SPI_FIXED_STRUCT_SIZE);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(align_of::<SystemProcessInformationHeader>() == 8);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(offset_of!(SystemProcessInformationHeader, number_of_threads) == 0x04);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(offset_of!(SystemProcessInformationHeader, create_time) == 0x20);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(offset_of!(SystemProcessInformationHeader, image_name) == 0x38);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(offset_of!(SystemProcessInformationHeader, unique_process_id) == 0x50);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(offset_of!(SystemProcessInformationHeader, session_id) == 0x64);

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

        #[cfg(target_pointer_width = "64")]
        fn NtQueryInformationProcess(
            process_handle: HANDLE,
            process_information_class: u32,
            process_information: *mut c_void,
            process_information_length: u32,
            return_length: *mut u32,
        ) -> i32;

        #[cfg(target_pointer_width = "64")]
        fn NtQueryObject(
            handle: HANDLE,
            object_information_class: u32,
            object_information: *mut c_void,
            object_information_length: u32,
            return_length: *mut u32,
        ) -> i32;

        #[cfg(target_pointer_width = "64")]
        fn NtQuerySystemInformation(
            system_information_class: u32,
            system_information: *mut c_void,
            system_information_length: u32,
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

        fn GetVolumePathNamesForVolumeNameW(
            volume_name: *const u16,
            volume_path_names: *mut u16,
            buffer_length: u32,
            return_length: *mut u32,
        ) -> i32;
    }

    pub(super) struct SweepDeadline<'a> {
        deadline: Instant,
        now: &'a dyn Fn() -> Instant,
        cancelled: &'a AtomicBool,
    }

    impl<'a> SweepDeadline<'a> {
        pub(super) fn new(
            deadline: Instant,
            now: &'a dyn Fn() -> Instant,
            cancelled: &'a AtomicBool,
        ) -> Self {
            Self {
                deadline,
                now,
                cancelled,
            }
        }

        pub(super) fn check(&self, stage: &'static str) -> Result<()> {
            if self.cancelled.load(Ordering::Acquire) || (self.now)() >= self.deadline {
                return Err(ProcError::Io {
                    context: "scanning Windows process holders",
                    source: io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("Windows holder sweep timed out during {stage}"),
                    ),
                });
            }
            Ok(())
        }
    }

    #[cfg(test)]
    static NEVER_CANCELLED: AtomicBool = AtomicBool::new(false);

    #[cfg(test)]
    fn test_deadline() -> SweepDeadline<'static> {
        SweepDeadline::new(
            Instant::now() + Duration::from_secs(60),
            &Instant::now,
            &NEVER_CANCELLED,
        )
    }

    fn insert_unique_pid(seen: &mut HashSet<u32>, pid: u32, context: &'static str) -> Result<()> {
        if !seen.insert(pid) {
            return Err(ProcError::Io {
                context,
                source: io::Error::other("duplicate Windows process ID in snapshot"),
            });
        }
        Ok(())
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
        Unknown(&'static str),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ProcessLiveness {
        Running,
        Exited,
        Unknown,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Containment {
        Inside,
        Outside,
        Unknown,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum WalkContainment {
        Inside,
        Outside {
            leaf_id: Option<FileId>,
            leaf_is_dir: bool,
        },
        Unknown,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct SnapshotProcess {
        pid: u32,
        image: Option<String>,
        session_id: Option<u32>,
        create_time: Option<u64>,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct LiveCwdObject {
        file_id: FileId,
        local_disk_volume: bool,
        live_nt_path: Option<PathBuf>,
        live_guid_path: Option<PathBuf>,
        live_dos_path: Option<PathBuf>,
        peb_dos_path: PathBuf,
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

    pub(crate) struct TokenIdentity {
        user_sid: UserSid,
        logon_id: LogonId,
    }

    enum CwdRead {
        Live(LiveCwdObject),
        Exited,
        DifferentUser,
        AccessDenied,
        TokenUnavailable,
        IdentityUnproven,
        CrossLogon,
        Unverified,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct CwdDecisionContext {
        same_logon: bool,
        exe_state: Containment,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(super) struct ExcludedProcesses {
        self_id: (u32, StartTime),
        ancestors: HashSet<(u32, StartTime)>,
    }

    impl ExcludedProcesses {
        const fn self_id(&self) -> (u32, StartTime) {
            self.self_id
        }

        fn contains_identity(&self, pid: u32, start_time: StartTime) -> bool {
            self.ancestors.contains(&(pid, start_time))
        }
    }

    pub(super) fn excluded_processes() -> Result<ExcludedProcesses> {
        excluded_processes_from(
            std::process::id(),
            identity::walk_parent_chain_current(ANCESTOR_WALK_DEPTH),
        )
    }

    fn excluded_processes_from(
        self_pid: u32,
        walked: Option<(u64, ParentChain)>,
    ) -> Result<ExcludedProcesses> {
        let Some((self_start, chain)) = walked else {
            return Err(ProcError::Io {
                context: "walking Windows ancestor chain",
                source: io::Error::other("current process ancestor chain unavailable"),
            });
        };
        if self_pid == 0 || self_start == 0 {
            return Err(ProcError::Io {
                context: "walking Windows ancestor chain",
                source: io::Error::other("current process identity unavailable"),
            });
        }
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
        let mut ancestors = HashSet::with_capacity(chain.chain.len() + 1);
        ancestors.insert((self_pid, self_start));
        for (pid, start) in chain.chain {
            if pid == 0 || start == 0 {
                return Err(ProcError::Io {
                    context: "walking Windows ancestor chain",
                    source: io::Error::other("ancestor process identity unavailable"),
                });
            }
            ancestors.insert((pid, start));
        }
        Ok(ExcludedProcesses {
            self_id: (self_pid, self_start),
            ancestors,
        })
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum LocalRoot {
        Drive(u8),
        HarddiskVolume(Vec<u16>),
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ValidatedVolumeRoot(Vec<u16>);

    impl ValidatedVolumeRoot {
        fn root_wide_nul(&self) -> Vec<u16> {
            const PREFIX: &[u8] = br"\\?\GLOBALROOT\Device\HarddiskVolume";
            let mut out = Vec::with_capacity(PREFIX.len() + self.0.len() + 2);
            out.extend(PREFIX.iter().map(|&b| u16::from(b)));
            out.extend_from_slice(&self.0);
            out.push(u16::from(b'\\'));
            out.push(0);
            out
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ParsedLocalPath {
        root: LocalRoot,
        comps: Vec<Vec<u16>>,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ValidatedLocalPath {
        root: ValidatedVolumeRoot,
        comps: Vec<Vec<u16>>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct HandleAttrTag {
        file_attributes: u32,
        reparse_tag: u32,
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
        fn volume_mount_paths(&self, volume_guid: &str) -> Option<Vec<PathBuf>>;
        fn open_root(&self, root: &ValidatedVolumeRoot) -> std::result::Result<Self::Handle, u32>;
        fn is_local_disk_volume(&self, handle: &Self::Handle) -> bool;
        fn open_relative(
            &self,
            parent: &Self::Handle,
            name: &[u16],
            desired_access: u32,
            create_options: u32,
        ) -> std::result::Result<Self::Handle, i32>;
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
    ) -> Option<ValidatedLocalPath> {
        loop {
            match parsed.root {
                LocalRoot::HarddiskVolume(digits) => {
                    return Some(ValidatedLocalPath {
                        root: ValidatedVolumeRoot(digits),
                        comps: parsed.comps,
                    });
                }
                LocalRoot::Drive(drive) => {
                    if !is_local_drive_type(ops.drive_type(drive)) {
                        return None;
                    }
                    let dos_target = ops.query_dos_device(drive)?;
                    if let Some(digits) = parse_dos_device_harddisk_volume(&dos_target) {
                        return Some(ValidatedLocalPath {
                            root: ValidatedVolumeRoot(digits),
                            comps: parsed.comps,
                        });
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
        current: &ValidatedLocalPath,
        idx: usize,
        target: ReparseTarget,
        hops: &mut usize,
        ops: &O,
    ) -> Option<ValidatedLocalPath> {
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
                Some(ValidatedLocalPath {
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

    fn query_volume_mount_paths(volume_guid: &str) -> Option<Vec<PathBuf>> {
        let mut wide_vol: Vec<u16> = volume_guid.encode_utf16().collect();
        if wide_vol.is_empty() || wide_vol.contains(&0) {
            return None;
        }
        wide_vol.push(0);
        let mut cap = INITIAL_VOLUME_MOUNT_CAP;
        while cap <= MAX_VOLUME_MOUNT_CAP {
            let mut buf = vec![0u16; cap];
            let cap_u32 = u32::try_from(buf.len()).ok()?;
            let mut ret_len: u32 = 0;
            // SAFETY: `wide_vol` is null-terminated UTF-16 and `buf` is writable for `cap_u32` units.
            let ok = unsafe {
                GetVolumePathNamesForVolumeNameW(
                    wide_vol.as_ptr(),
                    buf.as_mut_ptr(),
                    cap_u32,
                    &raw mut ret_len,
                )
            };
            if ok != 0 {
                let len = usize::try_from(ret_len).ok()?.min(buf.len());
                return Some(
                    buf[..len]
                        .split(|&u| u == 0)
                        .take_while(|s| !s.is_empty())
                        .map(|s| PathBuf::from(OsString::from_wide(s)))
                        .collect(),
                );
            }
            // SAFETY: Reads the thread-local Win32 error set by `GetVolumePathNamesForVolumeNameW`.
            if unsafe { GetLastError() } != ERROR_MORE_DATA {
                return None;
            }
            cap = cap.saturating_mul(2).max(usize::try_from(ret_len).ok()?);
        }
        None
    }

    fn extract_volume_guid_prefix(path: &Path) -> Option<String> {
        const PREFIX: &str = r"\\?\Volume{";
        let text = path.to_str()?;
        let rest = text.get(PREFIX.len()..)?;
        if !text[..PREFIX.len()].eq_ignore_ascii_case(PREFIX) {
            return None;
        }
        let (guid, after) = rest.split_once('}')?;
        if guid.is_empty()
            || !guid.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
            || (!after.is_empty() && !after.starts_with('\\'))
        {
            return None;
        }
        Some(format!(r"\\?\Volume{{{guid}}}\"))
    }

    fn is_plain_drive_root_mount(path: &Path) -> bool {
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        matches!(wide.as_slice(), [d, 0x3A, 0x5C] if u8::try_from(*d).is_ok_and(|b| b.is_ascii_alphabetic()))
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

        fn volume_mount_paths(&self, volume_guid: &str) -> Option<Vec<PathBuf>> {
            query_volume_mount_paths(volume_guid)
        }

        fn open_root(&self, root: &ValidatedVolumeRoot) -> std::result::Result<Self::Handle, u32> {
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
            if name.is_empty()
                || name.contains(&0)
                || name.contains(&u16::from(b'\\'))
                || name.contains(&u16::from(b'/'))
            {
                return Err(STATUS_OBJECT_NAME_INVALID);
            }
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
                buffer: name_buf.as_mut_ptr(),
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

    fn pin_checkout_dir_with<O: WalkOps>(
        path: &Path,
        ops: &O,
        deadline: &SweepDeadline<'_>,
    ) -> Result<(FileId, O::Handle)> {
        let invalid = |msg: String| ProcError::Io {
            context: "querying checkout directory identity",
            source: io::Error::new(io::ErrorKind::InvalidInput, msg),
        };
        deadline.check("checkout root resolution")?;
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

        let mut steps = 0usize;
        'restart: loop {
            deadline.check("checkout root resolution")?;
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
                let id = ops.file_id(&cur_handle).map_err(|code| ProcError::Io {
                    context: "querying checkout directory identity",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                })?;
                return Ok((id, cur_handle));
            }

            let mut idx = 0usize;
            while idx < current.comps.len() {
                deadline.check("checkout root resolution")?;
                steps = steps.saturating_add(1);
                if steps > MAX_PATH_WALK_STEPS {
                    return Err(invalid(format!(
                        "{}: path walk step limit exceeded",
                        path.display()
                    )));
                }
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
                    let id = ops.file_id(&next_handle).map_err(|code| ProcError::Io {
                        context: "querying checkout directory identity",
                        source: io::Error::from_raw_os_error(code.cast_signed()),
                    })?;
                    return Ok((id, next_handle));
                }
                cur_handle = next_handle;
                idx += 1;
            }
        }
    }

    pub(super) fn pin_checkout_dir(
        path: &Path,
        deadline: &SweepDeadline<'_>,
    ) -> Result<(FileId, OwnedHandle)> {
        pin_checkout_dir_with(path, &WinFsOps, deadline)
    }

    fn verify_pinned_checkout_root_with<O: WalkOps>(
        path: &Path,
        expected_id: FileId,
        pinned: &O::Handle,
        ops: &O,
        deadline: &SweepDeadline<'_>,
    ) -> Result<()> {
        deadline.check("checkout root verification")?;
        let pinned_id = ops.file_id(pinned).map_err(|code| ProcError::Io {
            context: "verifying checkout directory identity",
            source: io::Error::from_raw_os_error(code.cast_signed()),
        })?;
        let (recheck_id, recheck_handle) = pin_checkout_dir_with(path, ops, deadline)?;
        drop(recheck_handle);
        if pinned_id != expected_id || recheck_id != expected_id {
            return Err(ProcError::Io {
                context: "verifying checkout directory identity",
                source: io::Error::other("checkout directory identity changed during sweep"),
            });
        }
        deadline.check("checkout root verification")
    }

    pub(super) fn verify_pinned_checkout_root(
        path: &Path,
        expected_id: FileId,
        pinned: &OwnedHandle,
        deadline: &SweepDeadline<'_>,
    ) -> Result<()> {
        verify_pinned_checkout_root_with(path, expected_id, pinned, &WinFsOps, deadline)
    }

    #[cfg(test)]
    fn checkout_file_id_with<O: WalkOps>(path: &Path, ops: &O) -> Result<FileId> {
        pin_checkout_dir_with(path, ops, &test_deadline()).map(|(id, _)| id)
    }

    #[cfg(test)]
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

    #[cfg(test)]
    fn classify_path_against_checkout(path: &Path, checkout_id: FileId) -> Containment {
        classify_path_against_checkout_with(path, checkout_id, &WinFsOps)
    }

    fn classify_path_against_checkout_bounded<O: WalkOps>(
        path: &Path,
        checkout_id: FileId,
        ops: &O,
        deadline: &SweepDeadline<'_>,
    ) -> Result<Containment> {
        Ok(
            match walk_path_against_checkout_with(path, checkout_id, ops, deadline)? {
                WalkContainment::Inside => Containment::Inside,
                WalkContainment::Outside { .. } => Containment::Outside,
                WalkContainment::Unknown => Containment::Unknown,
            },
        )
    }

    #[cfg(test)]
    fn classify_path_against_checkout_with<O: WalkOps>(
        path: &Path,
        checkout_id: FileId,
        ops: &O,
    ) -> Containment {
        classify_path_against_checkout_bounded(path, checkout_id, ops, &test_deadline())
            .expect("unbounded test deadline")
    }

    fn classify_live_cwd(
        live: &LiveCwdObject,
        checkout_id: FileId,
        deadline: &SweepDeadline<'_>,
    ) -> Result<Containment> {
        classify_live_cwd_bounded(live, checkout_id, &WinFsOps, deadline)
    }

    fn classify_live_cwd_bounded<O: WalkOps>(
        live: &LiveCwdObject,
        checkout_id: FileId,
        ops: &O,
        deadline: &SweepDeadline<'_>,
    ) -> Result<Containment> {
        deadline.check("classifying live working directory")?;
        if !live.local_disk_volume {
            return Ok(Containment::Unknown);
        }
        if live.file_id == checkout_id {
            return Ok(Containment::Inside);
        }
        if live.peb_dos_path.as_os_str().is_empty() {
            return Ok(Containment::Unknown);
        }
        let matches_leaf = |walk: WalkContainment| {
            matches!(
                walk,
                WalkContainment::Outside {
                    leaf_id: Some(id),
                    leaf_is_dir: true,
                } if id == live.file_id
            )
        };
        if live.file_id.volume_serial == checkout_id.volume_serial {
            let Some(nt_path) = live.live_nt_path.as_deref() else {
                return Ok(Containment::Unknown);
            };
            let nt_walk = walk_path_against_checkout_with(nt_path, checkout_id, ops, deadline)?;
            if matches!(nt_walk, WalkContainment::Inside) {
                return Ok(Containment::Inside);
            }
            if !matches_leaf(nt_walk) {
                return Ok(Containment::Unknown);
            }
            let peb_walk =
                walk_path_against_checkout_with(&live.peb_dos_path, checkout_id, ops, deadline)?;
            if matches!(peb_walk, WalkContainment::Inside) {
                return Ok(Containment::Inside);
            }
            return Ok(if matches_leaf(peb_walk) {
                Containment::Outside
            } else {
                Containment::Unknown
            });
        }

        // Different volume: never fall back to `live_nt_path`. Check positive
        // `Inside` containment on DOS and PEB paths before gating `Outside` on
        // MountMgr volume mount paths.
        let dos_walk = match live.live_dos_path.as_deref() {
            Some(p) => Some(walk_path_against_checkout_with(
                p,
                checkout_id,
                ops,
                deadline,
            )?),
            None => None,
        };
        if matches!(dos_walk, Some(WalkContainment::Inside)) {
            return Ok(Containment::Inside);
        }
        let peb_walk =
            walk_path_against_checkout_with(&live.peb_dos_path, checkout_id, ops, deadline)?;
        if matches!(peb_walk, WalkContainment::Inside) {
            return Ok(Containment::Inside);
        }
        let Some(dos_walk) = dos_walk else {
            return Ok(Containment::Unknown);
        };
        if !matches_leaf(dos_walk) || !matches_leaf(peb_walk) {
            return Ok(Containment::Unknown);
        }
        let Some(vol_guid) = live
            .live_guid_path
            .as_deref()
            .and_then(extract_volume_guid_prefix)
        else {
            return Ok(Containment::Unknown);
        };
        deadline.check("querying volume mount paths")?;
        let Some(mounts) = ops.volume_mount_paths(&vol_guid) else {
            return Ok(Containment::Unknown);
        };
        Ok(
            if !mounts.is_empty() && mounts.iter().all(|mp| is_plain_drive_root_mount(mp)) {
                Containment::Outside
            } else {
                Containment::Unknown
            },
        )
    }

    #[cfg(test)]
    fn classify_live_cwd_with<O: WalkOps>(
        live: &LiveCwdObject,
        checkout_id: FileId,
        ops: &O,
    ) -> Containment {
        classify_live_cwd_bounded(live, checkout_id, ops, &test_deadline())
            .expect("unbounded test deadline")
    }

    fn walk_path_against_checkout_with<O: WalkOps>(
        path: &Path,
        checkout_id: FileId,
        ops: &O,
        deadline: &SweepDeadline<'_>,
    ) -> Result<WalkContainment> {
        deadline.check("path containment walk")?;
        let mut hops = 0usize;
        let Some(mut current) = parse_input_local_path(path)
            .and_then(|p| validate_and_resolve_local_root(p, &mut hops, ops))
        else {
            return Ok(WalkContainment::Unknown);
        };

        let mut steps = 0usize;
        'restart: loop {
            deadline.check("path containment walk")?;
            let Ok(mut cur_handle) = ops.open_root(&current.root) else {
                return Ok(WalkContainment::Unknown);
            };
            if !ops.is_local_disk_volume(&cur_handle) {
                return Ok(WalkContainment::Unknown);
            }
            let Ok(root_id) = ops.file_id(&cur_handle) else {
                return Ok(WalkContainment::Unknown);
            };
            if root_id == checkout_id {
                return Ok(WalkContainment::Inside);
            }
            if current.comps.is_empty() {
                return Ok(WalkContainment::Outside {
                    leaf_id: Some(root_id),
                    leaf_is_dir: true,
                });
            }

            let mut idx = 0usize;
            while idx < current.comps.len() {
                deadline.check("path containment walk")?;
                steps = steps.saturating_add(1);
                if steps > MAX_PATH_WALK_STEPS {
                    return Err(ProcError::Io {
                        context: "walking Windows process path",
                        source: io::Error::other("Windows path walk exceeded step limit"),
                    });
                }
                let is_leaf = idx + 1 == current.comps.len();
                let step_handle =
                    match open_relative_step(ops, &cur_handle, &current.comps[idx], is_leaf) {
                        Ok(handle) => handle,
                        Err(STATUS_OBJECT_NAME_NOT_FOUND | STATUS_OBJECT_PATH_NOT_FOUND) => {
                            return Ok(WalkContainment::Outside {
                                leaf_id: None,
                                leaf_is_dir: false,
                            });
                        }
                        Err(_) => return Ok(WalkContainment::Unknown),
                    };

                let Ok(attr_tag) = ops.attr_tag(&step_handle) else {
                    return Ok(WalkContainment::Unknown);
                };
                if (attr_tag.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) == 0 {
                    let Ok(id) = ops.file_id(&step_handle) else {
                        return Ok(WalkContainment::Unknown);
                    };
                    if id == checkout_id {
                        return Ok(WalkContainment::Inside);
                    }
                    let is_dir = (attr_tag.file_attributes & FILE_ATTRIBUTE_DIRECTORY) != 0;
                    if !is_leaf {
                        if !is_dir {
                            return Ok(WalkContainment::Unknown);
                        }
                        cur_handle = step_handle;
                        idx += 1;
                        continue;
                    }
                    return Ok(WalkContainment::Outside {
                        leaf_id: Some(id),
                        leaf_is_dir: is_dir,
                    });
                }

                match attr_tag.reparse_tag {
                    IO_REPARSE_TAG_WOF => {
                        if !is_leaf || (attr_tag.file_attributes & FILE_ATTRIBUTE_DIRECTORY) != 0 {
                            return Ok(WalkContainment::Unknown);
                        }
                        let Ok(id) = ops.file_id(&step_handle) else {
                            return Ok(WalkContainment::Unknown);
                        };
                        return Ok(if id == checkout_id {
                            WalkContainment::Inside
                        } else {
                            WalkContainment::Outside {
                                leaf_id: Some(id),
                                leaf_is_dir: false,
                            }
                        });
                    }
                    IO_REPARSE_TAG_SYMLINK | IO_REPARSE_TAG_MOUNT_POINT => {
                        hops = hops.saturating_add(1);
                        if hops > MAX_REPARSE_HOPS {
                            return Ok(WalkContainment::Unknown);
                        }
                        let Some(target) =
                            ops.read_reparse_target(&step_handle, attr_tag.reparse_tag)
                        else {
                            return Ok(WalkContainment::Unknown);
                        };
                        let Some(next_path) =
                            resolve_reparse_path(&current, idx, target, &mut hops, ops)
                        else {
                            return Ok(WalkContainment::Unknown);
                        };
                        current = next_path;
                        continue 'restart;
                    }
                    _ => return Ok(WalkContainment::Unknown),
                }
            }
            return Ok(WalkContainment::Outside {
                leaf_id: None,
                leaf_is_dir: false,
            });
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

    fn handle_liveness(handle: BorrowedHandle<'_>, has_sync: bool) -> ProcessLiveness {
        if has_sync {
            // SAFETY: `handle` is a valid process handle opened with `SYNCHRONIZE`.
            return match unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), 0) } {
                WAIT_TIMEOUT => ProcessLiveness::Running,
                WAIT_OBJECT_0 => ProcessLiveness::Exited,
                _ => ProcessLiveness::Unknown,
            };
        }
        let mut code: u32 = 0;
        // SAFETY: `handle` is a valid process handle with
        // `PROCESS_QUERY_LIMITED_INFORMATION` and `code` is a valid stack local.
        let ok = unsafe { GetExitCodeProcess(handle.as_raw_handle().cast(), &raw mut code) };
        if ok == 0 {
            return ProcessLiveness::Unknown;
        }
        let still_active = u32::from_ne_bytes(STILL_ACTIVE.to_ne_bytes());
        if code == still_active {
            ProcessLiveness::Running
        } else {
            ProcessLiveness::Exited
        }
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

    pub(crate) fn user_sid() -> io::Result<(TokenIdentity, PSID)> {
        let id = current_token_identity().map_err(|e| io::Error::other(e.to_string()))?;
        let sid = id.user_sid.psid();
        Ok((id, sid))
    }
    pub(crate) fn same_sid(own: &TokenIdentity, h: BorrowedHandle<'_>) -> Option<bool> {
        let r = query_token_identity(h.as_raw_handle().cast()).ok()?;
        Some(r.user_sid.equals(&own.user_sid))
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

    #[cfg(target_pointer_width = "64")]
    fn snapshot_spi_with(
        initial_cap_bytes: usize,
        deadline: &SweepDeadline<'_>,
        mut query: impl FnMut(&mut [u64], &mut u32) -> i32,
    ) -> Result<Vec<SnapshotProcess>> {
        let mut cap_bytes = initial_cap_bytes;
        let mut attempts = 0usize;
        let (buf, valid_len) = loop {
            deadline.check("process snapshot query")?;
            attempts = attempts.saturating_add(1);
            let words = cap_bytes.div_ceil(size_of::<u64>());
            let mut buf = vec![0u64; words];
            let byte_len = buf.len().saturating_mul(size_of::<u64>());
            let mut ret_len: u32 = 0;
            let status = query(&mut buf, &mut ret_len);
            if status == STATUS_INFO_LENGTH_MISMATCH {
                if attempts >= MAX_SNAPSHOT_ATTEMPTS {
                    return Err(ProcError::Io {
                        context: "querying Windows process snapshot",
                        source: io::Error::other("Windows process snapshot exceeded retry limit"),
                    });
                }
                let needed = usize::try_from(ret_len).unwrap_or(0).saturating_add(65_536);
                let next_cap = cap_bytes.saturating_mul(2).max(needed);
                if next_cap > MAX_SPI_BUFFER_BYTES {
                    return Err(ProcError::Io {
                        context: "querying Windows process snapshot",
                        source: io::Error::other("process snapshot exceeds maximum buffer size"),
                    });
                }
                cap_bytes = next_cap;
                continue;
            }
            if status < 0 {
                return Err(ProcError::Io {
                    context: "querying Windows process snapshot",
                    source: io::Error::other(format!(
                        "NtQuerySystemInformation failed: 0x{:08X}",
                        status.cast_unsigned()
                    )),
                });
            }
            let valid_len = usize::try_from(ret_len)
                .ok()
                .filter(|&n| n <= byte_len)
                .ok_or_else(|| ProcError::Io {
                    context: "querying Windows process snapshot",
                    source: io::Error::other("invalid process snapshot length"),
                })?;
            break (buf, valid_len);
        };
        parse_spi_snapshot(&buf, valid_len, deadline)
    }

    #[cfg(target_pointer_width = "64")]
    fn snapshot_processes(deadline: &SweepDeadline<'_>) -> Result<Vec<SnapshotProcess>> {
        snapshot_spi_with(INITIAL_SPI_BUFFER_BYTES, deadline, |buf, ret_len| {
            let byte_len = buf.len().saturating_mul(size_of::<u64>());
            let Ok(buf_len_u32) = u32::try_from(byte_len) else {
                return STATUS_INFO_LENGTH_MISMATCH;
            };
            // SAFETY: `buf` is 8-byte aligned and writable for `buf_len_u32` bytes.
            unsafe {
                NtQuerySystemInformation(
                    SYSTEM_PROCESS_INFORMATION_CLASS,
                    buf.as_mut_ptr().cast(),
                    buf_len_u32,
                    ret_len,
                )
            }
        })
    }

    #[cfg(target_pointer_width = "64")]
    fn parse_spi_snapshot(
        buf: &[u64],
        valid_len: usize,
        deadline: &SweepDeadline<'_>,
    ) -> Result<Vec<SnapshotProcess>> {
        let spi_err = |msg| ProcError::Io {
            context: "querying Windows process snapshot",
            source: io::Error::other(msg),
        };
        let byte_len = buf.len().saturating_mul(size_of::<u64>());
        if valid_len < SPI_FIXED_STRUCT_SIZE || valid_len > byte_len {
            return Err(spi_err("invalid process snapshot length"));
        }
        let buf_start = buf.as_ptr() as usize;
        let Some(buf_end) = buf_start.checked_add(valid_len) else {
            return Err(spi_err("process snapshot address overflow"));
        };
        let mut processes = Vec::new();
        let mut seen = HashSet::new();
        let mut offset = 0usize;
        loop {
            if processes.len() >= MAX_SNAPSHOT_PROCESSES {
                return Err(spi_err("Windows process snapshot exceeded process limit"));
            }
            if processes.len().is_multiple_of(256) {
                deadline.check("parsing process snapshot")?;
            }
            if offset
                .checked_add(SPI_FIXED_STRUCT_SIZE)
                .is_none_or(|end| end > valid_len)
            {
                return Err(spi_err("truncated Windows process snapshot"));
            }
            // SAFETY: `offset + SPI_FIXED_STRUCT_SIZE <= valid_len <= buf.len() * 8` and
            // `size_of::<SystemProcessInformationHeader>() <= SPI_FIXED_STRUCT_SIZE`.
            let header = unsafe {
                let ptr = buf.as_ptr().cast::<u8>().add(offset);
                ptr::read_unaligned(ptr.cast::<SystemProcessInformationHeader>())
            };
            let record_min = usize::try_from(header.number_of_threads)
                .ok()
                .and_then(|n| n.checked_mul(STI_STRUCT_SIZE))
                .and_then(|bytes| SPI_FIXED_STRUCT_SIZE.checked_add(bytes))
                .ok_or_else(|| spi_err("truncated Windows process snapshot"))?;
            if offset
                .checked_add(record_min)
                .is_none_or(|end| end > valid_len)
            {
                return Err(spi_err("truncated Windows process snapshot"));
            }
            let pid = u32::try_from(header.unique_process_id)
                .map_err(|_| spi_err("unrepresentable Windows process ID in snapshot"))?;
            insert_unique_pid(&mut seen, pid, "querying Windows process snapshot")?;
            let image = if header.image_name.length > 0
                && header.image_name.length.is_multiple_of(2)
                && !header.image_name.buffer.is_null()
            {
                let img_start = header.image_name.buffer as usize;
                let img_bytes = usize::from(header.image_name.length);
                if img_start >= buf_start
                    && img_start
                        .checked_add(img_bytes)
                        .is_some_and(|end| end <= buf_end)
                {
                    let units = img_bytes / 2;
                    // SAFETY: `img_start..img_start+img_bytes` lies within `buf[..valid_len]`.
                    let wide: Vec<u16> = (0..units)
                        .map(|i| unsafe { ptr::read_unaligned(header.image_name.buffer.add(i)) })
                        .collect();
                    let name = OsString::from_wide(&wide).to_string_lossy().into_owned();
                    (!name.is_empty()).then_some(name)
                } else {
                    None
                }
            } else {
                None
            };
            let create_time = u64::try_from(header.create_time).ok().filter(|&t| t > 0);
            processes.push(SnapshotProcess {
                pid,
                image,
                session_id: Some(header.session_id),
                create_time,
            });
            if header.next_entry_offset == 0 {
                break;
            }
            let next = usize::try_from(header.next_entry_offset)
                .ok()
                .filter(|&step| step >= record_min)
                .and_then(|step| offset.checked_add(step))
                .ok_or_else(|| spi_err("truncated Windows process snapshot"))?;
            offset = next;
        }
        if processes.is_empty() {
            return Err(spi_err("empty Windows process snapshot"));
        }
        Ok(processes)
    }

    #[cfg(not(target_pointer_width = "64"))]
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

    #[cfg(not(target_pointer_width = "64"))]
    fn snapshot_processes(deadline: &SweepDeadline<'_>) -> Result<Vec<SnapshotProcess>> {
        deadline.check("creating process snapshot")?;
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
            return Err(ProcError::Io {
                context: "reading first Windows process snapshot entry",
                source: io::Error::from_raw_os_error(err.cast_signed()),
            });
        }

        let mut processes = Vec::new();
        let mut seen = HashSet::new();
        loop {
            if processes.len() >= MAX_SNAPSHOT_PROCESSES {
                return Err(ProcError::Io {
                    context: "reading Windows process snapshot",
                    source: io::Error::other("Windows process snapshot exceeded process limit"),
                });
            }
            if processes.len().is_multiple_of(256) {
                deadline.check("reading process snapshot")?;
            }
            insert_unique_pid(
                &mut seen,
                entry.th32ProcessID,
                "reading Windows process snapshot",
            )?;
            processes.push(SnapshotProcess {
                pid: entry.th32ProcessID,
                image: snapshot_image_name(&entry),
                session_id: None,
                create_time: None,
            });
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

    pub(crate) fn query_process_image_path(handle: BorrowedHandle<'_>) -> Option<PathBuf> {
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
                    PROCESS_NAME_NATIVE,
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
                let mut global = OsString::from(r"\\?\GLOBALROOT");
                global.push(raw);
                return Some(PathBuf::from(global));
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
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct PebCurrentDir {
        handle_val: usize,
        dos_path: Vec<u16>,
    }

    #[cfg(target_pointer_width = "64")]
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Wow64CwdRead {
        CurrentDir(PebCurrentDir),
        NotBootstrapped,
        Unverified,
    }

    #[cfg(target_pointer_width = "64")]
    fn resolve_wow64_cwd(
        wow64_read: Wow64CwdRead,
        read_peb64: impl FnOnce() -> Option<PebCurrentDir>,
    ) -> Option<PebCurrentDir> {
        match wow64_read {
            Wow64CwdRead::CurrentDir(cur) => Some(cur),
            Wow64CwdRead::NotBootstrapped => read_peb64(),
            Wow64CwdRead::Unverified => None,
        }
    }

    #[cfg(target_pointer_width = "64")]
    fn validate_peb_dos_path(units: &[u16]) -> bool {
        !units.is_empty()
            && !units.contains(&0)
            && units
                .iter()
                .any(|&u| !u8::try_from(u).is_ok_and(|b| b.is_ascii_whitespace()))
    }

    #[cfg(target_pointer_width = "64")]
    fn read_remote_peb_dos_path(
        handle: BorrowedHandle<'_>,
        buf_addr: usize,
        byte_len: u16,
        max_len: u16,
    ) -> Option<Vec<u16>> {
        let len = usize::from(byte_len);
        if len == 0
            || !len.is_multiple_of(2)
            || byte_len > max_len
            || len > MAX_PEB_CWD_BYTES
            || buf_addr == 0
        {
            return None;
        }
        let mut raw = vec![0u8; len];
        if !read_remote_bytes(handle, buf_addr, &mut raw) {
            return None;
        }
        let wide: Vec<u16> = raw
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&pair| u16::from_ne_bytes(pair))
            .collect();
        validate_peb_dos_path(&wide).then_some(wide)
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
        let Some(curdir_addr) = params_ptr.checked_add(PARAMS32_CURRENT_DIRECTORY_OFFSET) else {
            return Wow64CwdRead::Unverified;
        };
        let mut raw = [0u8; 12];
        if !read_remote_bytes(handle, curdir_addr, &mut raw) {
            return Wow64CwdRead::Unverified;
        }
        let byte_len = u16::from_ne_bytes([raw[0], raw[1]]);
        let max_len = u16::from_ne_bytes([raw[2], raw[3]]);
        let Ok(buf_addr) = usize::try_from(u32::from_ne_bytes([raw[4], raw[5], raw[6], raw[7]]))
        else {
            return Wow64CwdRead::Unverified;
        };
        let raw_handle = u32::from_ne_bytes([raw[8], raw[9], raw[10], raw[11]]);
        let Ok(handle_val) = usize::try_from(raw_handle) else {
            return Wow64CwdRead::Unverified;
        };
        if handle_val == 0 || raw_handle == u32::MAX {
            return Wow64CwdRead::Unverified;
        }
        let Some(dos_path) = read_remote_peb_dos_path(handle, buf_addr, byte_len, max_len) else {
            return Wow64CwdRead::Unverified;
        };
        Wow64CwdRead::CurrentDir(PebCurrentDir {
            handle_val,
            dos_path,
        })
    }

    #[cfg(target_pointer_width = "64")]
    fn read_native64_peb_cwd(handle: BorrowedHandle<'_>) -> Option<PebCurrentDir> {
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
        let curdir_addr = params_ptr.checked_add(PARAMS64_CURRENT_DIRECTORY_OFFSET)?;
        let mut raw = [0u8; 24];
        if !read_remote_bytes(handle, curdir_addr, &mut raw) {
            return None;
        }
        let byte_len = u16::from_ne_bytes([raw[0], raw[1]]);
        let max_len = u16::from_ne_bytes([raw[2], raw[3]]);
        let buf_addr = usize::from_ne_bytes(raw[8..16].try_into().ok()?);
        let handle_val = usize::from_ne_bytes(raw[16..24].try_into().ok()?);
        if handle_val == 0 || handle_val == usize::MAX {
            return None;
        }
        let dos_path = read_remote_peb_dos_path(handle, buf_addr, byte_len, max_len)?;
        Some(PebCurrentDir {
            handle_val,
            dos_path,
        })
    }

    #[cfg(target_pointer_width = "64")]
    fn read_target_peb_cwd(handle: BorrowedHandle<'_>, wow64_peb: usize) -> Option<PebCurrentDir> {
        if wow64_peb != 0 {
            resolve_wow64_cwd(read_wow64_peb_cwd(handle, wow64_peb), || {
                read_native64_peb_cwd(handle)
            })
        } else {
            read_native64_peb_cwd(handle)
        }
    }

    #[cfg(target_pointer_width = "64")]
    fn is_file_object_handle(handle: BorrowedHandle<'_>) -> bool {
        const FILE_WIDE: [u16; 4] = [0x46, 0x69, 0x6C, 0x65];
        let mut buf = [0u64; 128];
        let byte_len = buf.len() * size_of::<u64>();
        let Ok(buf_len) = u32::try_from(byte_len) else {
            return false;
        };
        let mut ret_len = 0u32;
        // SAFETY: `handle` is a valid kernel handle and `buf` is 8-byte aligned and writable.
        let st = unsafe {
            NtQueryObject(
                handle.as_raw_handle().cast(),
                OBJECT_TYPE_INFORMATION_CLASS,
                buf.as_mut_ptr().cast(),
                buf_len,
                &raw mut ret_len,
            )
        };
        let Ok(valid) = usize::try_from(ret_len) else {
            return false;
        };
        if st < 0 || valid < size_of::<NtUnicodeString>() || valid > byte_len {
            return false;
        }
        // SAFETY: `NtQueryObject` initialized the leading `NtUnicodeString`.
        let name = unsafe { ptr::read_unaligned(buf.as_ptr().cast::<NtUnicodeString>()) };
        let start = buf.as_ptr() as usize;
        let ptr_addr = name.buffer as usize;
        if usize::from(name.length) != 8
            || name.buffer.is_null()
            || ptr_addr < start
            || start
                .checked_add(valid)
                .is_none_or(|end| ptr_addr.checked_add(8).is_none_or(|e| e > end))
        {
            return false;
        }
        // SAFETY: `name.buffer` points to 4 UTF-16 units inside `buf[..valid]`.
        let wide = [0, 1, 2, 3].map(|i| unsafe { ptr::read_unaligned(name.buffer.add(i)) });
        wide == FILE_WIDE
    }

    #[cfg(target_pointer_width = "64")]
    fn is_directory_handle(handle: BorrowedHandle<'_>) -> bool {
        let mut info = MaybeUninit::<FILE_STANDARD_INFO>::zeroed();
        let Ok(len) = u32::try_from(size_of::<FILE_STANDARD_INFO>()) else {
            return false;
        };
        // SAFETY: `handle` is a valid file handle and `info` is writable for `len` bytes.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                handle.as_raw_handle().cast(),
                FileStandardInfo,
                info.as_mut_ptr().cast(),
                len,
            )
        };
        // SAFETY: Initialized when `ok != 0`.
        ok != 0 && unsafe { info.assume_init() }.Directory
    }

    #[cfg(target_pointer_width = "64")]
    struct DupHandleCheck {
        is_file_object: bool,
        is_directory: bool,
        live_obj: Option<LiveCwdObject>,
    }

    #[cfg(target_pointer_width = "64")]
    fn probe_dup_cwd_handle(
        is_file_object: impl FnOnce() -> bool,
        is_local_disk: impl FnOnce() -> bool,
        is_directory: impl FnOnce() -> bool,
        inspect_local: impl FnOnce() -> Option<LiveCwdObject>,
    ) -> Option<DupHandleCheck> {
        if !is_file_object() {
            return Some(DupHandleCheck {
                is_file_object: false,
                is_directory: false,
                live_obj: None,
            });
        }
        // Check kernel device locality before any file metadata query so a
        // remote SMB working directory returns Unknown without blocking.
        if !is_local_disk() {
            return None;
        }
        let is_dir = is_directory();
        let live_obj = is_dir.then(inspect_local).flatten();
        Some(DupHandleCheck {
            is_file_object: true,
            is_directory: is_dir,
            live_obj,
        })
    }

    #[cfg(target_pointer_width = "64")]
    fn bind_cwd_snapshot(
        pre: Option<PebCurrentDir>,
        dup_check: Option<DupHandleCheck>,
        post: Option<PebCurrentDir>,
        liveness_after: ProcessLiveness,
        start_matches_after: bool,
    ) -> CwdRead {
        match liveness_after {
            ProcessLiveness::Exited => return CwdRead::Exited,
            ProcessLiveness::Unknown => return CwdRead::IdentityUnproven,
            ProcessLiveness::Running if !start_matches_after => return CwdRead::IdentityUnproven,
            ProcessLiveness::Running => {}
        }
        match (pre, post, dup_check) {
            (Some(p1), Some(p2), Some(c))
                if validate_peb_dos_path(&p1.dos_path)
                    && p1 == p2
                    && c.is_file_object
                    && c.is_directory =>
            {
                c.live_obj.map_or(CwdRead::Unverified, CwdRead::Live)
            }
            _ => CwdRead::Unverified,
        }
    }

    #[cfg(target_pointer_width = "64")]
    fn final_path_by_handle(handle: BorrowedHandle<'_>, flags: u32) -> Option<PathBuf> {
        let mut cap = INITIAL_IMAGE_NAME_CAP;
        while cap <= MAX_IMAGE_NAME_CAP {
            let mut buf = vec![0u16; cap];
            let Ok(cap_u32) = u32::try_from(buf.len()) else {
                return None;
            };
            // SAFETY: `handle` is a valid local disk handle and `buf` is writable for `cap_u32` units.
            let written = unsafe {
                GetFinalPathNameByHandleW(
                    handle.as_raw_handle().cast(),
                    buf.as_mut_ptr(),
                    cap_u32,
                    flags,
                )
            };
            if written == 0 {
                return None;
            }
            let written_usize = usize::try_from(written).ok()?;
            if written_usize < buf.len() {
                let raw = OsString::from_wide(&buf[..written_usize]);
                if flags == VOLUME_NAME_NT {
                    let mut global = OsString::from(r"\\?\GLOBALROOT");
                    global.push(raw);
                    return Some(PathBuf::from(global));
                }
                return Some(PathBuf::from(raw));
            }
            cap = written_usize.saturating_add(1);
        }
        None
    }

    #[cfg(target_pointer_width = "64")]
    fn inspect_live_cwd_handle(dup: &OwnedHandle, peb_dos_path: PathBuf) -> Option<LiveCwdObject> {
        if !WinFsOps.is_local_disk_volume(dup) {
            return Some(LiveCwdObject {
                file_id: FileId {
                    volume_serial: 0,
                    file_id: [0u8; 16],
                },
                local_disk_volume: false,
                live_nt_path: None,
                live_guid_path: None,
                live_dos_path: None,
                peb_dos_path,
            });
        }
        let file_id = WinFsOps.file_id(dup).ok()?;
        let live_nt_path = final_path_by_handle(dup.as_handle(), VOLUME_NAME_NT);
        let live_guid_path = final_path_by_handle(dup.as_handle(), VOLUME_NAME_GUID);
        let live_dos_path = final_path_by_handle(dup.as_handle(), VOLUME_NAME_DOS);
        Some(LiveCwdObject {
            file_id,
            local_disk_volume: true,
            live_nt_path,
            live_guid_path,
            live_dos_path,
            peb_dos_path,
        })
    }

    #[cfg(target_pointer_width = "64")]
    fn read_process_cwd(
        pid: u32,
        expected_start: StartTime,
        current_identity: &TokenIdentity,
    ) -> Result<CwdRead> {
        let base_access = PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ | PROCESS_DUP_HANDLE;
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
        match handle_liveness(handle.as_handle(), has_sync) {
            ProcessLiveness::Exited => return Ok(CwdRead::Exited),
            ProcessLiveness::Unknown => return Ok(CwdRead::IdentityUnproven),
            ProcessLiveness::Running => {}
        }
        if win_job::process_creation_time(handle.as_handle()).ok() != Some(expected_start) {
            return Ok(CwdRead::IdentityUnproven);
        }
        let proc_identity = match process_token_identity(handle.as_handle()) {
            Ok(Some(identity)) => identity,
            Ok(None) => return Ok(CwdRead::TokenUnavailable),
            Err(code) => {
                return Err(ProcError::Io {
                    context: "querying Windows process token identity",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                });
            }
        };
        if !proc_identity.user_sid.equals(&current_identity.user_sid) {
            return Ok(CwdRead::DifferentUser);
        }
        if proc_identity.logon_id != current_identity.logon_id {
            return Ok(CwdRead::CrossLogon);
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
        let wow64_ok =
            wow64_status >= 0 && usize::try_from(ret_len).ok() == Some(size_of::<usize>());
        let pre = wow64_ok
            .then(|| read_target_peb_cwd(handle.as_handle(), wow64_peb))
            .flatten();
        let dup_check = pre.as_ref().and_then(|cur| {
            let mut dup_raw: HANDLE = ptr::null_mut();
            // SAFETY: `handle` has `PROCESS_DUP_HANDLE`, `GetCurrentProcess` returns the
            // current process pseudo-handle, and `dup_raw` receives a fresh owned handle.
            let ok = unsafe {
                DuplicateHandle(
                    handle.as_raw_handle().cast(),
                    cur.handle_val as HANDLE,
                    GetCurrentProcess(),
                    &raw mut dup_raw,
                    0,
                    0,
                    DUPLICATE_SAME_ACCESS,
                )
            };
            if ok == 0 || dup_raw.is_null() || dup_raw == INVALID_HANDLE_VALUE {
                return None;
            }
            // SAFETY: `DuplicateHandle` succeeded with a valid owned kernel handle.
            let dup = unsafe { OwnedHandle::from_raw_handle(dup_raw.cast()) };
            probe_dup_cwd_handle(
                || is_file_object_handle(dup.as_handle()),
                || WinFsOps.is_local_disk_volume(&dup),
                || is_directory_handle(dup.as_handle()),
                || {
                    let peb_path = PathBuf::from(OsString::from_wide(&cur.dos_path));
                    inspect_live_cwd_handle(&dup, peb_path)
                },
            )
        });
        let post = wow64_ok
            .then(|| read_target_peb_cwd(handle.as_handle(), wow64_peb))
            .flatten();
        let liveness_after = handle_liveness(handle.as_handle(), has_sync);
        let start_matches_after =
            win_job::process_creation_time(handle.as_handle()).ok() == Some(expected_start);
        Ok(bind_cwd_snapshot(
            pre,
            dup_check,
            post,
            liveness_after,
            start_matches_after,
        ))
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
        pinned_exited: impl FnOnce() -> bool,
        classify_cwd: impl FnOnce(&LiveCwdObject) -> Result<Containment>,
    ) -> Result<HolderState> {
        match ctx.exe_state {
            Containment::Inside => {
                return Ok(if pinned_exited() {
                    HolderState::Clear
                } else {
                    HolderState::Holder
                });
            }
            Containment::Unknown => {
                return Ok(if pinned_exited() {
                    HolderState::Clear
                } else {
                    HolderState::Unknown(REASON_EXECUTABLE_UNVERIFIED)
                });
            }
            Containment::Outside => {}
        }
        if !ctx.same_logon {
            return Ok(if pinned_exited() {
                HolderState::Clear
            } else {
                HolderState::Unknown(REASON_CROSS_LOGON_PROCESS)
            });
        }
        match read_cwd()? {
            CwdRead::Exited | CwdRead::DifferentUser => Ok(HolderState::Clear),
            CwdRead::AccessDenied => Ok(if pinned_exited() {
                HolderState::Clear
            } else {
                HolderState::Unknown(REASON_CWD_ACCESS_DENIED)
            }),
            CwdRead::TokenUnavailable => Ok(if pinned_exited() {
                HolderState::Clear
            } else {
                HolderState::Unknown(REASON_TOKEN_IDENTITY_UNAVAILABLE)
            }),
            CwdRead::IdentityUnproven => Ok(if pinned_exited() {
                HolderState::Clear
            } else {
                HolderState::Unknown(REASON_PROCESS_IDENTITY_UNAVAILABLE)
            }),
            CwdRead::CrossLogon => Ok(if pinned_exited() {
                HolderState::Clear
            } else {
                HolderState::Unknown(REASON_CROSS_LOGON_PROCESS)
            }),
            CwdRead::Unverified => Ok(if pinned_exited() {
                HolderState::Clear
            } else {
                HolderState::Unknown(REASON_CWD_UNREADABLE)
            }),
            CwdRead::Live(live) => Ok(match classify_cwd(&live)? {
                Containment::Inside => HolderState::Holder,
                Containment::Unknown => HolderState::Unknown(REASON_CWD_UNVERIFIED),
                Containment::Outside => HolderState::Clear,
            }),
        }
    }

    enum LimitedOpen<H> {
        Opened(H),
        Exited,
        AccessDenied,
    }

    enum TokenLookup {
        Identity(TokenIdentity),
        Unavailable,
    }

    trait ProcessScanOps {
        type Handle;

        fn snapshot(&self, deadline: &SweepDeadline<'_>) -> Result<Vec<SnapshotProcess>>;
        fn open_limited(&self, pid: u32) -> Result<LimitedOpen<Self::Handle>>;
        fn liveness(&self, handle: &Self::Handle) -> ProcessLiveness;
        fn creation_time(&self, handle: &Self::Handle) -> Option<StartTime>;
        fn token_identity(&self, handle: &Self::Handle) -> Result<TokenLookup>;
        fn image_path(&self, handle: &Self::Handle) -> Option<PathBuf>;
        fn read_cwd(
            &self,
            pid: u32,
            expected_start: StartTime,
            current_identity: &TokenIdentity,
        ) -> Result<CwdRead>;
        fn classify_path(
            &self,
            path: &Path,
            checkout_id: FileId,
            deadline: &SweepDeadline<'_>,
        ) -> Result<Containment>;
        fn classify_live_cwd(
            &self,
            live: &LiveCwdObject,
            checkout_id: FileId,
            deadline: &SweepDeadline<'_>,
        ) -> Result<Containment>;
    }

    struct WinProcessOps;

    impl ProcessScanOps for WinProcessOps {
        type Handle = (OwnedHandle, bool);

        fn snapshot(&self, deadline: &SweepDeadline<'_>) -> Result<Vec<SnapshotProcess>> {
            snapshot_processes(deadline)
        }

        fn open_limited(&self, pid: u32) -> Result<LimitedOpen<Self::Handle>> {
            match open_process_with_sync_fallback(pid, PROCESS_QUERY_LIMITED_INFORMATION) {
                Ok(opened) => Ok(LimitedOpen::Opened(opened)),
                Err(ERROR_INVALID_PARAMETER) => Ok(LimitedOpen::Exited),
                Err(ERROR_ACCESS_DENIED) => Ok(LimitedOpen::AccessDenied),
                Err(code) => Err(ProcError::Io {
                    context: "opening Windows process for holder scan",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                }),
            }
        }

        fn liveness(&self, handle: &Self::Handle) -> ProcessLiveness {
            handle_liveness(handle.0.as_handle(), handle.1)
        }

        fn creation_time(&self, handle: &Self::Handle) -> Option<StartTime> {
            win_job::process_creation_time(handle.0.as_handle()).ok()
        }

        fn token_identity(&self, handle: &Self::Handle) -> Result<TokenLookup> {
            match process_token_identity(handle.0.as_handle()) {
                Ok(Some(identity)) => Ok(TokenLookup::Identity(identity)),
                Ok(None) => Ok(TokenLookup::Unavailable),
                Err(code) => Err(ProcError::Io {
                    context: "querying Windows process token identity",
                    source: io::Error::from_raw_os_error(code.cast_signed()),
                }),
            }
        }

        fn image_path(&self, handle: &Self::Handle) -> Option<PathBuf> {
            query_process_image_path(handle.0.as_handle())
        }

        fn read_cwd(
            &self,
            pid: u32,
            expected_start: StartTime,
            current_identity: &TokenIdentity,
        ) -> Result<CwdRead> {
            read_process_cwd(pid, expected_start, current_identity)
        }

        fn classify_path(
            &self,
            path: &Path,
            checkout_id: FileId,
            deadline: &SweepDeadline<'_>,
        ) -> Result<Containment> {
            classify_path_against_checkout_bounded(path, checkout_id, &WinFsOps, deadline)
        }

        fn classify_live_cwd(
            &self,
            live: &LiveCwdObject,
            checkout_id: FileId,
            deadline: &SweepDeadline<'_>,
        ) -> Result<Containment> {
            classify_live_cwd(live, checkout_id, deadline)
        }
    }

    type SnapshotIdSet = HashSet<(u32, Option<u64>)>;

    #[derive(Debug)]
    struct PassResult {
        holders: Vec<HolderProcess>,
        start_set: SnapshotIdSet,
        post_set: Option<SnapshotIdSet>,
    }

    struct PendingDenied {
        pid: u32,
        create_time: u64,
        session_id: u32,
        image: Option<String>,
    }

    fn snapshot_identity_set(snapshot: &[SnapshotProcess]) -> SnapshotIdSet {
        snapshot.iter().map(|p| (p.pid, p.create_time)).collect()
    }

    fn validate_snapshot_with<O: ProcessScanOps>(
        snapshot: &[SnapshotProcess],
        self_id: (u32, StartTime),
        ops: &O,
    ) -> Result<()> {
        let err = |msg| ProcError::Io {
            context: "validating Windows process snapshot",
            source: io::Error::other(msg),
        };
        let self_entry = snapshot
            .iter()
            .find(|p| p.pid == self_id.0)
            .ok_or_else(|| err("Windows process snapshot missing current process"))?;
        let verified = match self_entry.create_time {
            Some(ct) => ct == self_id.1,
            None => matches!(
                ops.open_limited(self_id.0)?,
                LimitedOpen::Opened(h)
                    if ops.liveness(&h) == ProcessLiveness::Running
                        && ops.creation_time(&h) == Some(self_id.1)
            ),
        };
        verified
            .then_some(())
            .ok_or_else(|| err("Windows process snapshot current process mismatch"))
    }

    fn scan_pass_with<O: ProcessScanOps>(
        checkout_id: FileId,
        excluded: &ExcludedProcesses,
        current_identity: &TokenIdentity,
        ops: &O,
        deadline: &SweepDeadline<'_>,
    ) -> Result<PassResult> {
        deadline.check("opening snapshot")?;
        let processes = ops.snapshot(deadline)?;
        validate_snapshot_with(&processes, excluded.self_id(), ops)?;
        let start_set = snapshot_identity_set(&processes);
        let mut holders = Vec::new();
        let mut pending_denied = Vec::new();

        for proc_entry in processes {
            deadline.check("process inspection")?;
            let pid = proc_entry.pid;
            let snapshot_image = proc_entry.image;
            if pid == 0 {
                if proc_entry.session_id.is_some_and(|s| s != 0) {
                    holders.push(HolderProcess {
                        pid,
                        image: snapshot_image,
                        reason: Some(REASON_PROCESS_IDENTITY_UNAVAILABLE),
                    });
                }
                continue;
            }
            if pid == SYSTEM_PID && proc_entry.session_id.is_none_or(|s| s == 0) {
                continue;
            }
            if pid == excluded.self_id().0 {
                continue;
            }
            let handle = match ops.open_limited(pid)? {
                LimitedOpen::Opened(handle) => handle,
                LimitedOpen::Exited => continue,
                LimitedOpen::AccessDenied => {
                    if let (Some(pre_ct), Some(pre_sess)) = (
                        proc_entry.create_time.filter(|&t| t > 0),
                        proc_entry.session_id,
                    ) && excluded.contains_identity(pid, pre_ct)
                    {
                        pending_denied.push(PendingDenied {
                            pid,
                            create_time: pre_ct,
                            session_id: pre_sess,
                            image: snapshot_image,
                        });
                    } else {
                        holders.push(HolderProcess {
                            pid,
                            image: snapshot_image,
                            reason: Some(REASON_PROCESS_ACCESS_DENIED),
                        });
                    }
                    continue;
                }
            };
            match ops.liveness(&handle) {
                ProcessLiveness::Exited => continue,
                ProcessLiveness::Unknown => {
                    holders.push(HolderProcess {
                        pid,
                        image: snapshot_image,
                        reason: Some(REASON_PROCESS_IDENTITY_UNAVAILABLE),
                    });
                    continue;
                }
                ProcessLiveness::Running => {}
            }
            let Some(start_time) = ops.creation_time(&handle).filter(|&t| t != 0) else {
                if ops.liveness(&handle) != ProcessLiveness::Exited {
                    holders.push(HolderProcess {
                        pid,
                        image: snapshot_image,
                        reason: Some(REASON_PROCESS_IDENTITY_UNAVAILABLE),
                    });
                }
                continue;
            };
            if excluded.contains_identity(pid, start_time) {
                continue;
            }
            let proc_identity = match ops.token_identity(&handle)? {
                TokenLookup::Identity(identity) => identity,
                TokenLookup::Unavailable => {
                    if ops.liveness(&handle) != ProcessLiveness::Exited {
                        holders.push(HolderProcess {
                            pid,
                            image: snapshot_image,
                            reason: Some(REASON_TOKEN_IDENTITY_UNAVAILABLE),
                        });
                    }
                    continue;
                }
            };
            if !proc_identity.user_sid.equals(&current_identity.user_sid) {
                continue;
            }

            let same_logon = proc_identity.logon_id == current_identity.logon_id;
            let exe_path = ops.image_path(&handle);
            let image = exe_path
                .as_deref()
                .and_then(image_basename)
                .or(snapshot_image);
            let exe_state = match exe_path.as_deref() {
                Some(exe) => ops.classify_path(exe, checkout_id, deadline)?,
                None => Containment::Unknown,
            };
            let pinned_exited = || ops.liveness(&handle) == ProcessLiveness::Exited;

            deadline.check("reading working directory")?;
            let state = decide_cwd_holder(
                CwdDecisionContext {
                    same_logon,
                    exe_state,
                },
                || ops.read_cwd(pid, start_time, current_identity),
                pinned_exited,
                |live| ops.classify_live_cwd(live, checkout_id, deadline),
            )?;
            drop(handle);

            match state {
                HolderState::Holder => holders.push(HolderProcess {
                    pid,
                    image,
                    reason: None,
                }),
                HolderState::Unknown(reason) => holders.push(HolderProcess {
                    pid,
                    image,
                    reason: Some(reason),
                }),
                HolderState::Clear => {}
            }
        }

        let post_set = if pending_denied.is_empty() && !holders.is_empty() {
            None
        } else {
            deadline.check("closing snapshot")?;
            let post_snapshot = ops.snapshot(deadline)?;
            validate_snapshot_with(&post_snapshot, excluded.self_id(), ops)?;
            let post_ids = snapshot_identity_set(&post_snapshot);
            let post_map: HashMap<u32, (Option<u64>, Option<u32>)> = if pending_denied.is_empty() {
                HashMap::new()
            } else {
                post_snapshot
                    .iter()
                    .map(|p| (p.pid, (p.create_time, p.session_id)))
                    .collect()
            };
            deadline.check("denied confirmation")?;
            for cand in pending_denied {
                let bound = post_map.get(&cand.pid).copied()
                    == Some((Some(cand.create_time), Some(cand.session_id)));
                if !bound {
                    holders.push(HolderProcess {
                        pid: cand.pid,
                        image: cand.image,
                        reason: Some(REASON_PROCESS_ACCESS_DENIED),
                    });
                }
            }
            Some(post_ids)
        };

        Ok(PassResult {
            holders,
            start_set,
            post_set,
        })
    }

    fn sweep_converged_checked(
        deadline: &SweepDeadline<'_>,
        mut run_pass: impl FnMut() -> Result<PassResult>,
        mut verify_root: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut prev_set: Option<SnapshotIdSet> = None;
        for pass in 1..=MAX_SCAN_PASSES {
            deadline.check("convergence pass")?;
            let result = run_pass()?;
            if !result.holders.is_empty() {
                return Err(ProcError::HoldersDetected {
                    holders: super::sort_and_dedup_holders(result.holders),
                });
            }
            let start_matches_prev = prev_set.as_ref() == Some(&result.start_set);
            let Some(post) = result.post_set else {
                prev_set = Some(result.start_set);
                continue;
            };
            if pass >= 2 && start_matches_prev && post == result.start_set {
                deadline.check("checkout root verification")?;
                verify_root()?;
                deadline.check("checkout root verification")?;
                return Ok(());
            }
            prev_set = Some(post);
        }
        Err(ProcError::Io {
            context: "scanning Windows process holders",
            source: io::Error::other("Windows process set did not stabilize across rescans"),
        })
    }

    #[cfg(test)]
    fn sweep_converged_with(run_pass: impl FnMut() -> Result<PassResult>) -> Result<()> {
        sweep_converged_checked(&test_deadline(), run_pass, || Ok(()))
    }

    pub(super) fn sweep_converged(
        checkout_id: FileId,
        excluded: &ExcludedProcesses,
        current_identity: &TokenIdentity,
        deadline: &SweepDeadline<'_>,
        verify_root: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        sweep_converged_checked(
            deadline,
            || {
                scan_pass_with(
                    checkout_id,
                    excluded,
                    current_identity,
                    &WinProcessOps,
                    deadline,
                )
            },
            verify_root,
        )
    }

    #[cfg(test)]
    fn scan_holders(
        checkout_id: FileId,
        excluded: &ExcludedProcesses,
        current_identity: &TokenIdentity,
    ) -> Result<Vec<HolderProcess>> {
        let deadline = test_deadline();
        scan_pass_with(
            checkout_id,
            excluded,
            current_identity,
            &WinProcessOps,
            &deadline,
        )
        .map(|pass| pass.holders)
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
            let guard = ChildGuard::new(child);
            // Wait briefly for child initialization so its live `CurrentDirectory.Handle`
            // is populated before tests inspect the process snapshot.
            let current = current_token_identity().expect("current token identity");
            let pid = guard.id();
            if let Ok((handle, _)) =
                open_process_with_sync_fallback(pid, PROCESS_QUERY_LIMITED_INFORMATION)
                && let Ok(start_time) = win_job::process_creation_time(handle.as_handle())
            {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
                while std::time::Instant::now() < deadline {
                    if matches!(
                        read_process_cwd(pid, start_time, &current),
                        Ok(CwdRead::Live(_))
                    ) {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
            guard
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

        async fn assert_sweep_clear_of_test_processes(checkout: &Path, forbidden_pids: &[u32]) {
            match super::super::sweep(checkout).await {
                Ok(()) => {}
                Err(ProcError::HoldersDetected { holders }) => {
                    for entry in &holders {
                        assert!(
                            !forbidden_pids.contains(&entry.pid),
                            "unexpected test process {} in holders: {holders:?}",
                            entry.pid
                        );
                        assert!(
                            entry.reason.is_some(),
                            "unexpected confirmed holder for temp checkout after stopping test holders: {entry:?}"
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

            fn volume_mount_paths(&self, volume_guid: &str) -> Option<Vec<PathBuf>> {
                WinFsOps.volume_mount_paths(volume_guid)
            }

            fn open_root(
                &self,
                root: &ValidatedVolumeRoot,
            ) -> std::result::Result<Self::Handle, u32> {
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
            volume_mounts: HashMap<String, Option<Vec<PathBuf>>>,
            nodes: HashMap<String, MockNode>,
            root_opens: Cell<usize>,
            opened_roots: std::cell::RefCell<Vec<String>>,
            relative_opens: Cell<usize>,
            multi_component_opens: Cell<usize>,
            reparse_reads: Cell<usize>,
        }

        impl MockFsOps {
            fn new() -> Self {
                let mut drive_types = HashMap::new();
                drive_types.insert(b'C', DRIVE_FIXED);
                let mut dos_devices = HashMap::new();
                dos_devices.insert(b'C', wide(r"\Device\HarddiskVolume3"));
                let mut nodes = HashMap::new();
                nodes.insert("HV:3".to_owned(), MockNode::dir(1));
                Self {
                    drive_types,
                    dos_devices,
                    volume_mounts: HashMap::new(),
                    nodes,
                    root_opens: Cell::new(0),
                    opened_roots: std::cell::RefCell::new(Vec::new()),
                    relative_opens: Cell::new(0),
                    multi_component_opens: Cell::new(0),
                    reparse_reads: Cell::new(0),
                }
            }

            fn add_node(&mut self, key: &str, node: MockNode) {
                let upper = key.to_ascii_uppercase();
                let normalized = if let Some(rest) = upper.strip_prefix("C:") {
                    format!("HV:3{rest}")
                } else {
                    upper
                };
                self.nodes.insert(normalized, node);
            }

            fn root_key(root: &ValidatedVolumeRoot) -> String {
                format!(
                    "HV:{}",
                    OsString::from_wide(&root.0)
                        .to_string_lossy()
                        .to_ascii_uppercase()
                )
            }
        }

        impl WalkOps for MockFsOps {
            type Handle = (String, FileId);

            fn drive_type(&self, drive: u8) -> u32 {
                self.drive_types.get(&drive).copied().unwrap_or(0)
            }

            fn query_dos_device(&self, drive: u8) -> Option<Vec<u16>> {
                self.dos_devices.get(&drive).cloned()
            }

            fn volume_mount_paths(&self, volume_guid: &str) -> Option<Vec<PathBuf>> {
                self.volume_mounts
                    .get(&volume_guid.to_ascii_uppercase())
                    .cloned()
                    .flatten()
            }

            fn open_root(
                &self,
                root: &ValidatedVolumeRoot,
            ) -> std::result::Result<Self::Handle, u32> {
                self.root_opens.set(self.root_opens.get() + 1);
                let key = Self::root_key(root);
                self.opened_roots.borrow_mut().push(key.clone());
                self.nodes
                    .get(&key)
                    .map(|node| (key, node.id))
                    .ok_or(ERROR_INVALID_PARAMETER)
            }

            fn is_local_disk_volume(&self, handle: &Self::Handle) -> bool {
                self.nodes
                    .get(&handle.0)
                    .is_some_and(|node| node.local_volume)
            }

            fn open_relative(
                &self,
                parent: &Self::Handle,
                name: &[u16],
                desired_access: u32,
                _create_options: u32,
            ) -> std::result::Result<Self::Handle, i32> {
                self.relative_opens.set(self.relative_opens.get() + 1);
                if name.is_empty()
                    || name.contains(&u16::from(b'\\'))
                    || name.contains(&u16::from(b'/'))
                {
                    self.multi_component_opens
                        .set(self.multi_component_opens.get() + 1);
                    return Err(STATUS_OBJECT_NAME_INVALID);
                }
                let name_str = OsString::from_wide(name)
                    .to_string_lossy()
                    .to_ascii_uppercase();
                let key = format!("{}\\{name_str}", parent.0);
                let Some(node) = self.nodes.get(&key) else {
                    return Err(STATUS_OBJECT_NAME_NOT_FOUND);
                };
                if node.deny_traverse_access && (desired_access & FILE_TRAVERSE) != 0 {
                    return Err(STATUS_ACCESS_DENIED);
                }
                if let Some(err) = node.open_err {
                    return Err(err);
                }
                Ok((key, node.id))
            }

            fn attr_tag(&self, handle: &Self::Handle) -> std::result::Result<HandleAttrTag, u32> {
                let Some(node) = self.nodes.get(&handle.0) else {
                    return Err(ERROR_INVALID_DATA);
                };
                Ok(HandleAttrTag {
                    file_attributes: node.attrs,
                    reparse_tag: node.reparse_tag,
                })
            }

            fn file_id(&self, handle: &Self::Handle) -> std::result::Result<FileId, u32> {
                Ok(handle.1)
            }

            fn read_reparse_target(
                &self,
                handle: &Self::Handle,
                expected_tag: u32,
            ) -> Option<ReparseTarget> {
                self.reparse_reads.set(self.reparse_reads.get() + 1);
                let node = self.nodes.get(&handle.0)?;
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
        fn wof_leaf_vs_dir_and_denied_intermediate_dir_returns_unknown_without_fallback() {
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

            // Intermediate directory denying open returns Unknown with zero multi-component opens.
            ops.add_node("C:\\PF", MockNode::dir(20));
            let mut restricted = MockNode::dir(21);
            restricted.open_err = Some(STATUS_ACCESS_DENIED);
            ops.add_node("C:\\PF\\RESTRICTED", restricted);
            ops.add_node("C:\\PF\\RESTRICTED\\PKG", MockNode::dir(22));
            ops.add_node("C:\\PF\\RESTRICTED\\PKG\\APP.EXE", MockNode::file(23));

            ops.multi_component_opens.set(0);
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\pf\restricted\pkg\app.exe"),
                    wt_id,
                    &ops,
                ),
                Containment::Unknown
            );
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\pf\restricted\missing_pkg"),
                    wt_id,
                    &ops,
                ),
                Containment::Unknown
            );
            assert_eq!(
                ops.multi_component_opens.get(),
                0,
                "must never perform multi-component fallback opens"
            );

            // Single-component open with FILE_READ_ATTRIBUTES succeeds when only FILE_TRAVERSE is denied.
            let mut attr_only = MockNode::dir(24);
            attr_only.deny_traverse_access = true;
            ops.add_node("C:\\PF\\ATTRONLY", attr_only);
            ops.add_node("C:\\PF\\ATTRONLY\\APP.EXE", MockNode::file(25));
            assert_eq!(
                classify_path_against_checkout_with(
                    Path::new(r"C:\pf\attronly\app.exe"),
                    wt_id,
                    &ops,
                ),
                Containment::Outside
            );
            assert_eq!(ops.multi_component_opens.get(), 0);
        }

        struct MockProcessEntry {
            pid: u32,
            snapshot_image: Option<String>,
            session_id: Option<u32>,
            snapshot_create_time: Option<u64>,
            open: MockOpenBehavior,
            liveness: ProcessLiveness,
            liveness_after: Option<ProcessLiveness>,
            creation_time: Option<StartTime>,
            token: MockTokenBehavior,
            image_path: Option<PathBuf>,
            cwd: MockCwdBehavior,
        }

        enum MockOpenBehavior {
            Opened,
            Exited,
            AccessDenied,
        }

        enum MockTokenBehavior {
            SameUserSameLogon,
            SameUserOtherLogon,
            DifferentUser,
            Unavailable,
        }

        enum MockCwdBehavior {
            Live(LiveCwdObject),
            Exited,
            DifferentUser,
            AccessDenied,
            TokenUnavailable,
            IdentityUnproven,
            CrossLogon,
            Unverified,
        }

        fn mock_live_cwd(
            id_byte: u8,
            volume_serial: u64,
            nt_path: Option<&str>,
            dos_path: Option<&str>,
        ) -> LiveCwdObject {
            LiveCwdObject {
                file_id: FileId {
                    volume_serial,
                    file_id: [id_byte; 16],
                },
                local_disk_volume: true,
                live_nt_path: nt_path.map(PathBuf::from),
                live_guid_path: None,
                live_dos_path: dos_path.map(PathBuf::from),
                peb_dos_path: PathBuf::from(dos_path.or(nt_path).unwrap_or(r"C:\out")),
            }
        }

        const MOCK_SELF_ID: (u32, StartTime) = (1, 10);

        fn mock_excluded(extra_ancestors: &[(u32, StartTime)]) -> ExcludedProcesses {
            let mut ancestors = HashSet::with_capacity(extra_ancestors.len() + 1);
            ancestors.insert(MOCK_SELF_ID);
            ancestors.extend(extra_ancestors.iter().copied());
            ExcludedProcesses {
                self_id: MOCK_SELF_ID,
                ancestors,
            }
        }

        fn mock_self_snapshot_entry() -> SnapshotProcess {
            SnapshotProcess {
                pid: MOCK_SELF_ID.0,
                image: Some("fleetd.exe".to_owned()),
                session_id: Some(2),
                create_time: Some(MOCK_SELF_ID.1),
            }
        }

        impl MockProcessEntry {
            fn base(pid: u32, image: &str) -> Self {
                Self {
                    pid,
                    snapshot_image: Some(image.to_owned()),
                    session_id: Some(2),
                    snapshot_create_time: Some(2_000),
                    open: MockOpenBehavior::Opened,
                    liveness: ProcessLiveness::Running,
                    liveness_after: None,
                    creation_time: Some(100),
                    token: MockTokenBehavior::SameUserSameLogon,
                    image_path: Some(PathBuf::from(r"C:\out\tool.exe")),
                    cwd: MockCwdBehavior::Live(mock_live_cwd(
                        11,
                        0x1122_3344_5566_7788,
                        Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\out"),
                        Some(r"\\?\C:\out"),
                    )),
                }
            }
        }

        struct MockProcessOps {
            entries: Vec<MockProcessEntry>,
            fs: MockFsOps,
            snapshot_queue: std::cell::RefCell<std::collections::VecDeque<Vec<SnapshotProcess>>>,
            include_self: bool,
            liveness_calls: std::cell::RefCell<HashMap<u32, usize>>,
        }

        impl MockProcessOps {
            fn with_fs(entries: Vec<MockProcessEntry>, fs: MockFsOps) -> Self {
                Self {
                    entries,
                    fs,
                    snapshot_queue: std::cell::RefCell::new(std::collections::VecDeque::new()),
                    include_self: true,
                    liveness_calls: std::cell::RefCell::new(HashMap::new()),
                }
            }

            fn find(&self, pid: u32) -> &MockProcessEntry {
                self.entries
                    .iter()
                    .find(|entry| entry.pid == pid)
                    .expect("mock process entry present")
            }
        }

        fn mock_current_identity() -> TokenIdentity {
            current_token_identity().expect("current token identity")
        }

        fn sweep_mock(
            wt_id: FileId,
            excluded: &ExcludedProcesses,
            current: &TokenIdentity,
            ops: &MockProcessOps,
        ) -> Result<()> {
            sweep_converged_with(|| scan_pass_with(wt_id, excluded, current, ops, &test_deadline()))
        }

        impl ProcessScanOps for MockProcessOps {
            type Handle = u32;

            fn snapshot(&self, deadline: &SweepDeadline<'_>) -> Result<Vec<SnapshotProcess>> {
                deadline.check("mock snapshot")?;
                if let Some(next) = self.snapshot_queue.borrow_mut().pop_front() {
                    return Ok(next);
                }
                let mut out = Vec::with_capacity(self.entries.len() + 1);
                if self.include_self {
                    out.push(mock_self_snapshot_entry());
                }
                out.extend(self.entries.iter().map(|e| SnapshotProcess {
                    pid: e.pid,
                    image: e.snapshot_image.clone(),
                    session_id: e.session_id,
                    create_time: e.snapshot_create_time,
                }));
                Ok(out)
            }

            fn open_limited(&self, pid: u32) -> Result<LimitedOpen<Self::Handle>> {
                Ok(match self.find(pid).open {
                    MockOpenBehavior::Opened => LimitedOpen::Opened(pid),
                    MockOpenBehavior::Exited => LimitedOpen::Exited,
                    MockOpenBehavior::AccessDenied => LimitedOpen::AccessDenied,
                })
            }

            fn liveness(&self, handle: &Self::Handle) -> ProcessLiveness {
                let entry = self.find(*handle);
                let mut calls = self.liveness_calls.borrow_mut();
                let count = calls.entry(*handle).or_insert(0);
                let current_call = *count;
                *count += 1;
                if current_call > 0
                    && let Some(after) = entry.liveness_after
                {
                    return after;
                }
                entry.liveness
            }

            fn creation_time(&self, handle: &Self::Handle) -> Option<StartTime> {
                self.find(*handle).creation_time
            }

            fn token_identity(&self, handle: &Self::Handle) -> Result<TokenLookup> {
                let current = mock_current_identity();
                Ok(match self.find(*handle).token {
                    MockTokenBehavior::SameUserSameLogon => TokenLookup::Identity(current),
                    MockTokenBehavior::SameUserOtherLogon => TokenLookup::Identity(TokenIdentity {
                        user_sid: current.user_sid,
                        logon_id: LogonId {
                            low: current.logon_id.low.wrapping_add(1),
                            high: current.logon_id.high,
                        },
                    }),
                    MockTokenBehavior::DifferentUser => TokenLookup::Identity(TokenIdentity {
                        user_sid: world_sid(),
                        logon_id: current.logon_id,
                    }),
                    MockTokenBehavior::Unavailable => TokenLookup::Unavailable,
                })
            }

            fn image_path(&self, handle: &Self::Handle) -> Option<PathBuf> {
                self.find(*handle).image_path.clone()
            }

            fn read_cwd(
                &self,
                pid: u32,
                _expected_start: StartTime,
                _current_identity: &TokenIdentity,
            ) -> Result<CwdRead> {
                Ok(match &self.find(pid).cwd {
                    MockCwdBehavior::Live(live) => CwdRead::Live(live.clone()),
                    MockCwdBehavior::Exited => CwdRead::Exited,
                    MockCwdBehavior::DifferentUser => CwdRead::DifferentUser,
                    MockCwdBehavior::AccessDenied => CwdRead::AccessDenied,
                    MockCwdBehavior::TokenUnavailable => CwdRead::TokenUnavailable,
                    MockCwdBehavior::IdentityUnproven => CwdRead::IdentityUnproven,
                    MockCwdBehavior::CrossLogon => CwdRead::CrossLogon,
                    MockCwdBehavior::Unverified => CwdRead::Unverified,
                })
            }

            fn classify_path(
                &self,
                path: &Path,
                checkout_id: FileId,
                deadline: &SweepDeadline<'_>,
            ) -> Result<Containment> {
                classify_path_against_checkout_bounded(path, checkout_id, &self.fs, deadline)
            }

            fn classify_live_cwd(
                &self,
                live: &LiveCwdObject,
                checkout_id: FileId,
                deadline: &SweepDeadline<'_>,
            ) -> Result<Containment> {
                classify_live_cwd_bounded(live, checkout_id, &self.fs, deadline)
            }
        }

        fn mock_fs_with_checkout() -> (MockFsOps, FileId) {
            let mut fs = MockFsOps::new();
            let wt_node = MockNode::dir(10);
            let wt_id = wt_node.id;
            fs.add_node("C:\\WT", wt_node);
            fs.add_node("C:\\OUT", MockNode::dir(11));
            fs.add_node("C:\\OUT\\TOOL.EXE", MockNode::file(12));
            (fs, wt_id)
        }

        #[test]
        fn unknown_access_denied_on_process_open_refuses_reuse_with_static_reason() {
            let (fs, wt_id) = mock_fs_with_checkout();
            let current = mock_current_identity();
            let excluded = mock_excluded(&[]);

            let mut denied = MockProcessEntry::base(6001, "protected.exe");
            denied.open = MockOpenBehavior::AccessDenied;
            let mut exited = MockProcessEntry::base(6002, "gone.exe");
            exited.open = MockOpenBehavior::Exited;
            let ops = MockProcessOps::with_fs(vec![denied, exited], fs);

            let err = sweep_mock(wt_id, &excluded, &current, &ops)
                .expect_err("ERROR_ACCESS_DENIED on process open must refuse reuse");
            assert!(err.to_string().contains(REASON_PROCESS_ACCESS_DENIED));
            match err {
                ProcError::HoldersDetected { holders } => {
                    assert_eq!(
                        holders,
                        vec![HolderProcess {
                            pid: 6001,
                            image: Some("protected.exe".to_owned()),
                            reason: Some(REASON_PROCESS_ACCESS_DENIED),
                        }]
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
        }

        #[test]
        fn unknown_token_identity_unavailable_refuses_reuse_with_static_reason() {
            let (fs, wt_id) = mock_fs_with_checkout();
            let current = mock_current_identity();
            let excluded = mock_excluded(&[]);

            let mut no_token = MockProcessEntry::base(6101, "service.exe");
            no_token.token = MockTokenBehavior::Unavailable;
            let mut cwd_no_token = MockProcessEntry::base(6102, "helper.exe");
            cwd_no_token.cwd = MockCwdBehavior::TokenUnavailable;
            let mut other_user = MockProcessEntry::base(6103, "other.exe");
            other_user.token = MockTokenBehavior::DifferentUser;
            let ops = MockProcessOps::with_fs(vec![no_token, cwd_no_token, other_user], fs);

            let err = sweep_mock(wt_id, &excluded, &current, &ops)
                .expect_err("unavailable token identity must refuse reuse");
            assert!(err.to_string().contains(REASON_TOKEN_IDENTITY_UNAVAILABLE));
            match err {
                ProcError::HoldersDetected { holders } => {
                    assert_eq!(
                        holders,
                        vec![
                            HolderProcess {
                                pid: 6101,
                                image: Some("service.exe".to_owned()),
                                reason: Some(REASON_TOKEN_IDENTITY_UNAVAILABLE),
                            },
                            HolderProcess {
                                pid: 6102,
                                image: Some("tool.exe".to_owned()),
                                reason: Some(REASON_TOKEN_IDENTITY_UNAVAILABLE),
                            },
                        ]
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
        }

        #[test]
        fn unknown_unreadable_cwd_including_protected_and_ui_access_refuses_with_static_reason() {
            let (fs, wt_id) = mock_fs_with_checkout();
            let current = mock_current_identity();
            let excluded = mock_excluded(&[]);

            // Previously-cleared non-elevated/protected/UIAccess helper with exe outside and
            // CWD AccessDenied must now refuse reuse as Unknown with static reason.
            let mut cwd_denied = MockProcessEntry::base(6201, "ctfmon.exe");
            cwd_denied.cwd = MockCwdBehavior::AccessDenied;
            let mut cwd_unverified = MockProcessEntry::base(6202, "unreadable.exe");
            cwd_unverified.cwd = MockCwdBehavior::Unverified;
            let mut other_logon = MockProcessEntry::base(6203, "elevated.exe");
            other_logon.token = MockTokenBehavior::SameUserOtherLogon;
            let mut exited_after_denied = MockProcessEntry::base(6204, "exiting.exe");
            exited_after_denied.cwd = MockCwdBehavior::AccessDenied;
            exited_after_denied.liveness_after = Some(ProcessLiveness::Exited);
            let mut cwd_exited = MockProcessEntry::base(6205, "done.exe");
            cwd_exited.cwd = MockCwdBehavior::Exited;
            let mut cwd_other_user = MockProcessEntry::base(6206, "other_user.exe");
            cwd_other_user.cwd = MockCwdBehavior::DifferentUser;
            let mut cwd_cross_logon = MockProcessEntry::base(6207, "cross_logon.exe");
            cwd_cross_logon.cwd = MockCwdBehavior::CrossLogon;
            let ops = MockProcessOps::with_fs(
                vec![
                    cwd_denied,
                    cwd_unverified,
                    other_logon,
                    exited_after_denied,
                    cwd_exited,
                    cwd_other_user,
                    cwd_cross_logon,
                ],
                fs,
            );

            let err = sweep_mock(wt_id, &excluded, &current, &ops)
                .expect_err("unreadable CWD must refuse reuse");
            let rendered = err.to_string();
            assert!(rendered.contains(REASON_CWD_ACCESS_DENIED));
            assert!(rendered.contains(REASON_CWD_UNREADABLE));
            assert!(rendered.contains(REASON_CROSS_LOGON_PROCESS));
            match err {
                ProcError::HoldersDetected { holders } => {
                    assert_eq!(
                        holders,
                        vec![
                            HolderProcess {
                                pid: 6201,
                                image: Some("tool.exe".to_owned()),
                                reason: Some(REASON_CWD_ACCESS_DENIED),
                            },
                            HolderProcess {
                                pid: 6202,
                                image: Some("tool.exe".to_owned()),
                                reason: Some(REASON_CWD_UNREADABLE),
                            },
                            HolderProcess {
                                pid: 6203,
                                image: Some("tool.exe".to_owned()),
                                reason: Some(REASON_CROSS_LOGON_PROCESS),
                            },
                            HolderProcess {
                                pid: 6207,
                                image: Some("tool.exe".to_owned()),
                                reason: Some(REASON_CROSS_LOGON_PROCESS),
                            },
                        ]
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }

            // Direct unit check on decide_cwd_holder: every unreadable state refuses unless exited.
            assert_eq!(
                decide_cwd_holder(
                    CwdDecisionContext {
                        same_logon: true,
                        exe_state: Containment::Outside,
                    },
                    || Ok(CwdRead::AccessDenied),
                    || false,
                    |_| Ok(Containment::Outside),
                )
                .unwrap(),
                HolderState::Unknown(REASON_CWD_ACCESS_DENIED)
            );
            assert_eq!(
                decide_cwd_holder(
                    CwdDecisionContext {
                        same_logon: false,
                        exe_state: Containment::Outside,
                    },
                    || panic!("cross-logon must fail closed before PROCESS_VM_READ"),
                    || false,
                    |_| Ok(Containment::Outside),
                )
                .unwrap(),
                HolderState::Unknown(REASON_CROSS_LOGON_PROCESS)
            );
            assert_eq!(
                decide_cwd_holder(
                    CwdDecisionContext {
                        same_logon: true,
                        exe_state: Containment::Outside,
                    },
                    || Ok(CwdRead::DifferentUser),
                    || false,
                    |_| Ok(Containment::Outside),
                )
                .unwrap(),
                HolderState::Clear
            );
            assert_eq!(
                decide_cwd_holder(
                    CwdDecisionContext {
                        same_logon: true,
                        exe_state: Containment::Inside,
                    },
                    || panic!("inside exe must return Holder before reading CWD"),
                    || false,
                    |_| Ok(Containment::Outside),
                )
                .unwrap(),
                HolderState::Holder
            );
        }

        #[test]
        fn unknown_unproven_pid_start_time_and_recycled_launcher_pid_refuse_reuse() {
            let (fs, wt_id) = mock_fs_with_checkout();
            let current = mock_current_identity();
            let excluded = mock_excluded(&[]);

            let mut no_start = MockProcessEntry::base(6301, "nostart.exe");
            no_start.creation_time = None;
            let mut zero_start = MockProcessEntry::base(6302, "zerostart.exe");
            zero_start.creation_time = Some(0);
            let mut unknown_liveness = MockProcessEntry::base(6303, "unproven.exe");
            unknown_liveness.liveness = ProcessLiveness::Unknown;
            let mut recycled_during_cwd = MockProcessEntry::base(6304, "recycled.exe");
            recycled_during_cwd.cwd = MockCwdBehavior::IdentityUnproven;
            let ops = MockProcessOps::with_fs(
                vec![no_start, zero_start, unknown_liveness, recycled_during_cwd],
                fs,
            );

            let err = sweep_mock(wt_id, &excluded, &current, &ops)
                .expect_err("unproven PID start time or liveness must refuse reuse");
            assert!(
                err.to_string()
                    .contains(REASON_PROCESS_IDENTITY_UNAVAILABLE)
            );
            match err {
                ProcError::HoldersDetected { holders } => {
                    assert_eq!(
                        holders,
                        vec![
                            HolderProcess {
                                pid: 6301,
                                image: Some("nostart.exe".to_owned()),
                                reason: Some(REASON_PROCESS_IDENTITY_UNAVAILABLE),
                            },
                            HolderProcess {
                                pid: 6302,
                                image: Some("zerostart.exe".to_owned()),
                                reason: Some(REASON_PROCESS_IDENTITY_UNAVAILABLE),
                            },
                            HolderProcess {
                                pid: 6303,
                                image: Some("unproven.exe".to_owned()),
                                reason: Some(REASON_PROCESS_IDENTITY_UNAVAILABLE),
                            },
                            HolderProcess {
                                pid: 6304,
                                image: Some("tool.exe".to_owned()),
                                reason: Some(REASON_PROCESS_IDENTITY_UNAVAILABLE),
                            },
                        ]
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }

            // Recycled launcher PID produces `ParentChainStop::Incomplete` and refuses reuse.
            let incomplete_err = excluded_processes_from(
                std::process::id(),
                Some((
                    100,
                    ParentChain {
                        chain: vec![(999, 50)],
                        stop: ParentChainStop::Incomplete,
                    },
                )),
            )
            .expect_err("incomplete ancestor chain from recycled launcher PID must refuse reuse");
            assert!(matches!(incomplete_err, ProcError::Io { .. }));
        }

        #[test]
        fn unknown_pinned_handle_unavailable_refuses_reuse_without_fallback_or_drive_reopen() {
            let (mut fs, wt_id) = mock_fs_with_checkout();
            fs.add_node("C:\\PF", MockNode::dir(20));
            let mut denied_mid = MockNode::dir(21);
            denied_mid.open_err = Some(STATUS_ACCESS_DENIED);
            fs.add_node("C:\\PF\\LOCKED", denied_mid);
            fs.add_node("C:\\PF\\LOCKED\\SUB", MockNode::dir(22));
            fs.add_node("C:\\PF\\LOCKED\\SUB\\APP.EXE", MockNode::file(23));

            let current = mock_current_identity();
            let excluded = mock_excluded(&[]);

            let mut denied_exe = MockProcessEntry::base(6401, "app.exe");
            denied_exe.image_path = Some(PathBuf::from(r"C:\pf\locked\sub\app.exe"));
            let mut denied_cwd = MockProcessEntry::base(6402, "shell.exe");
            denied_cwd.cwd = MockCwdBehavior::Live(mock_live_cwd(
                22,
                0x1122_3344_5566_7788,
                Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\pf\locked\sub"),
                Some(r"\\?\C:\pf\locked\sub"),
            ));
            let ops = MockProcessOps::with_fs(vec![denied_exe, denied_cwd], fs);

            let err = sweep_mock(wt_id, &excluded, &current, &ops)
                .expect_err("denied intermediate handle open must refuse reuse without fallback");
            assert_eq!(
                ops.fs.multi_component_opens.get(),
                0,
                "zero multi-component fallback opens allowed"
            );
            assert!(
                ops.fs.opened_roots.borrow().iter().all(|r| r == "HV:3"),
                "open_root must only open validated HarddiskVolume targets, never drive letters: {:?}",
                ops.fs.opened_roots.borrow()
            );
            match err {
                ProcError::HoldersDetected { holders } => {
                    assert_eq!(
                        holders,
                        vec![
                            HolderProcess {
                                pid: 6401,
                                image: Some("app.exe".to_owned()),
                                reason: Some(REASON_EXECUTABLE_UNVERIFIED),
                            },
                            HolderProcess {
                                pid: 6402,
                                image: Some("tool.exe".to_owned()),
                                reason: Some(REASON_CWD_UNVERIFIED),
                            },
                        ]
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }

            // Live WinFsOps::open_relative rejects multi-component and empty names outright.
            let parent = tempfile::tempdir().expect("tempdir");
            let mut hops = 0usize;
            let validated = parse_input_local_path(parent.path())
                .and_then(|p| validate_and_resolve_local_root(p, &mut hops, &WinFsOps))
                .expect("validated local root");
            let root_handle = WinFsOps.open_root(&validated.root).expect("open root");
            for bad_name in ["", r"a\b", "a/b"] {
                assert_eq!(
                    WinFsOps
                        .open_relative(
                            &root_handle,
                            &wide(bad_name),
                            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                            FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
                        )
                        .unwrap_err(),
                    STATUS_OBJECT_NAME_INVALID,
                    "bad relative name {bad_name:?} must fail closed"
                );
            }
        }

        #[test]
        fn unknown_network_and_directory_mounted_volume_cwd_refuse_reuse() {
            let (mut fs, wt_id) = mock_fs_with_checkout();
            fs.drive_types.insert(b'Z', DRIVE_REMOTE);
            fs.drive_types.insert(b'R', DRIVE_FIXED);
            fs.dos_devices
                .insert(b'R', wide(r"\Device\LanmanRedirector\;R:0000\srv\share"));
            fs.add_node("C:\\MNT", MockNode::dir(30));
            fs.add_node(
                "C:\\MNT\\VOL",
                MockNode::reparse(
                    31,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_MOUNT_POINT,
                    Some(ReparseTarget::Absolute(wide(
                        r"\??\Volume{11111111-2222-3333-4444-555555555555}\",
                    ))),
                ),
            );
            fs.add_node(
                "C:\\MNT\\NET",
                MockNode::reparse(
                    32,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_MOUNT_POINT,
                    Some(ReparseTarget::Absolute(wide(r"\??\UNC\192.0.2.1\share"))),
                ),
            );

            // Populate a working mounted-volume target `HarddiskVolume9\dir` matching
            // `other_vol` so any native-path fallback would erroneously classify Outside.
            let vol9_guid = r"\\?\Volume{11111111-2222-3333-4444-555555555555}\";
            let other_vol: u64 = 0x9999_0000_0000_0001;
            fs.volume_mounts.insert(
                vol9_guid.to_ascii_uppercase(),
                Some(vec![PathBuf::from(r"D:\")]),
            );
            let mut hv9_root = MockNode::dir(50);
            hv9_root.id.volume_serial = other_vol;
            fs.add_node("HV:9", hv9_root);
            for id_byte in 51..=57 {
                let mut dir = MockNode::dir(id_byte);
                dir.id.volume_serial = other_vol;
                fs.add_node(&format!("HV:9\\DIR{id_byte}"), dir);
            }

            let current = mock_current_identity();
            let excluded = mock_excluded(&[]);

            let nt_for = |id: u8| format!(r"\\?\GLOBALROOT\Device\HarddiskVolume9\dir{id}");
            let mut no_dos_with_guid = mock_live_cwd(52, other_vol, Some(&nt_for(52)), None);
            no_dos_with_guid.live_guid_path = Some(PathBuf::from(format!("{vol9_guid}dir52")));
            let cases = [
                (
                    6501,
                    LiveCwdObject {
                        file_id: FileId {
                            volume_serial: 0,
                            file_id: [0u8; 16],
                        },
                        local_disk_volume: false,
                        live_nt_path: None,
                        live_guid_path: None,
                        live_dos_path: None,
                        peb_dos_path: PathBuf::from(r"\\server\share"),
                    },
                ),
                (
                    6502,
                    mock_live_cwd(
                        51,
                        other_vol,
                        Some(&nt_for(51)),
                        Some(r"\\?\Volume{11111111-2222-3333-4444-555555555555}\dir51"),
                    ),
                ),
                (6503, no_dos_with_guid),
                (
                    6504,
                    mock_live_cwd(53, other_vol, Some(&nt_for(53)), Some(r"Z:\mapped\dir")),
                ),
                (
                    6505,
                    mock_live_cwd(54, other_vol, Some(&nt_for(54)), Some(r"R:\redirector\dir")),
                ),
                (
                    6506,
                    mock_live_cwd(55, other_vol, Some(&nt_for(55)), Some(r"C:\mnt\vol")),
                ),
                (
                    6507,
                    mock_live_cwd(56, other_vol, Some(&nt_for(56)), Some(r"C:\mnt\vol\subdir")),
                ),
                (
                    6508,
                    mock_live_cwd(57, other_vol, Some(&nt_for(57)), Some(r"C:\mnt\net\subdir")),
                ),
            ];
            let entries: Vec<MockProcessEntry> = cases
                .iter()
                .map(|(pid, live)| {
                    let mut entry = MockProcessEntry::base(*pid, "shell.exe");
                    entry.cwd = MockCwdBehavior::Live(live.clone());
                    entry
                })
                .collect();
            let ops = MockProcessOps::with_fs(entries, fs);

            let err = sweep_mock(wt_id, &excluded, &current, &ops)
                .expect_err("network and directory-mounted volume CWDs must refuse reuse");
            assert!(err.to_string().contains(REASON_CWD_UNVERIFIED));
            let expected: Vec<HolderProcess> = cases
                .iter()
                .map(|(pid, _)| HolderProcess {
                    pid: *pid,
                    image: Some("tool.exe".to_owned()),
                    reason: Some(REASON_CWD_UNVERIFIED),
                })
                .collect();
            assert!(matches!(err, ProcError::HoldersDetected { holders } if holders == expected));
        }

        fn assert_access_denied_refusal(res: Result<()>, pid: u32, name: &str) {
            match res.expect_err("expected access-denied refusal") {
                ProcError::HoldersDetected { holders } => assert_eq!(
                    holders,
                    vec![HolderProcess {
                        pid,
                        image: Some(name.to_owned()),
                        reason: Some(REASON_PROCESS_ACCESS_DENIED),
                    }]
                ),
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
        }

        fn mock_snap(pid: u32, name: &str, sess: u32, ct: u64) -> SnapshotProcess {
            SnapshotProcess {
                pid,
                image: Some(name.to_owned()),
                session_id: Some(sess),
                create_time: Some(ct),
            }
        }

        fn mock_denied_entry(pid: u32, name: &str, sess: u32, ct: u64) -> MockProcessEntry {
            let mut e = MockProcessEntry::base(pid, name);
            e.open = MockOpenBehavior::AccessDenied;
            e.session_id = Some(sess);
            e.snapshot_create_time = Some(ct);
            e
        }

        #[test]
        fn denied_open_excludes_only_bound_ancestors_and_kernel_pids() {
            let cur = mock_current_identity();
            let no_anc = mock_excluded(&[]);
            // Session 0, other-session, and same-session non-ancestor denied opens all stay Unknown.
            for (pid, name, sess, ct) in [
                (6601, "service.exe", Some(0), Some(2_000)),
                (6701, "dwm.exe", Some(1), Some(2_000)),
                (6603, "same.exe", Some(2), Some(1)),
                (6901, "csrss.exe", None, Some(500)),
                (6902, "lsass.exe", Some(0), None),
            ] {
                let (fs, wt_id) = mock_fs_with_checkout();
                let mut e = MockProcessEntry::base(pid, name);
                e.open = MockOpenBehavior::AccessDenied;
                e.session_id = sess;
                e.snapshot_create_time = ct;
                let ops = MockProcessOps::with_fs(vec![e], fs);
                assert_access_denied_refusal(sweep_mock(wt_id, &no_anc, &cur, &ops), pid, name);
            }

            // Kernel PIDs 0 and 4 in Session 0 or without a Toolhelp session ID plus a bound
            // denied ancestor clear; non-zero session IDs on kernel PIDs stay Unknown.
            let (fs, wt_id) = mock_fs_with_checkout();
            let excl = mock_excluded(&[(7004, 100)]);
            let ops = MockProcessOps::with_fs(
                vec![
                    mock_denied_entry(0, "System Idle Process", 0, 0),
                    mock_denied_entry(SYSTEM_PID, "System", 0, 10),
                    mock_denied_entry(7004, "parent.exe", 2, 100),
                ],
                fs,
            );
            sweep_mock(wt_id, &excl, &cur, &ops)
                .expect("kernel PIDs 0/4 and bound denied ancestor clear");

            let (fs_th, wt_id_th) = mock_fs_with_checkout();
            let mut idle_th = MockProcessEntry::base(0, "System Idle Process");
            idle_th.session_id = None;
            idle_th.snapshot_create_time = None;
            let mut sys_th = MockProcessEntry::base(SYSTEM_PID, "System");
            sys_th.open = MockOpenBehavior::AccessDenied;
            sys_th.session_id = None;
            sys_th.snapshot_create_time = None;
            sweep_mock(
                wt_id_th,
                &no_anc,
                &cur,
                &MockProcessOps::with_fs(vec![idle_th, sys_th], fs_th),
            )
            .expect("Toolhelp kernel PIDs 0/4 without session_id clear");

            let (fs_bad, wt_id_bad) = mock_fs_with_checkout();
            assert_access_denied_refusal(
                sweep_mock(
                    wt_id_bad,
                    &no_anc,
                    &cur,
                    &MockProcessOps::with_fs(
                        vec![mock_denied_entry(SYSTEM_PID, "System", 1, 10)],
                        fs_bad,
                    ),
                ),
                SYSTEM_PID,
                "System",
            );
        }

        #[test]
        fn denied_ancestor_pid_reuse_and_combined_holder_both_reported() {
            let cur = mock_current_identity();
            // Reused or vanished denied ancestor PID stays Unknown.
            for (pid, post) in [
                (
                    7001,
                    vec![
                        mock_self_snapshot_entry(),
                        mock_snap(7001, "anc.exe", 2, 200),
                    ],
                ),
                (7002, vec![mock_self_snapshot_entry()]),
            ] {
                let (fs, wt_id) = mock_fs_with_checkout();
                let excl = mock_excluded(&[(pid, 100)]);
                let ops =
                    MockProcessOps::with_fs(vec![mock_denied_entry(pid, "anc.exe", 2, 100)], fs);
                ops.snapshot_queue.borrow_mut().extend([
                    vec![
                        mock_self_snapshot_entry(),
                        mock_snap(pid, "anc.exe", 2, 100),
                    ],
                    post,
                ]);
                assert_access_denied_refusal(sweep_mock(wt_id, &excl, &cur, &ops), pid, "anc.exe");
            }

            // Pending denied ancestor still confirms and reports alongside an active holder.
            let (fs, wt_id) = mock_fs_with_checkout();
            let excl = mock_excluded(&[(7021, 60)]);
            let mut holder = MockProcessEntry::base(7020, "holder.exe");
            holder.image_path = Some(PathBuf::from(r"C:\wt\holder.exe"));
            let ops = MockProcessOps::with_fs(
                vec![holder, mock_denied_entry(7021, "anc.exe", 2, 60)],
                fs,
            );
            ops.snapshot_queue.borrow_mut().extend([
                vec![
                    mock_self_snapshot_entry(),
                    mock_snap(7020, "holder.exe", 2, 2_000),
                    mock_snap(7021, "anc.exe", 2, 60),
                ],
                vec![
                    mock_self_snapshot_entry(),
                    mock_snap(7020, "holder.exe", 2, 2_000),
                    mock_snap(7021, "anc.exe", 2, 99),
                ],
            ]);
            match sweep_mock(wt_id, &excl, &cur, &ops).unwrap_err() {
                ProcError::HoldersDetected { holders } => assert_eq!(
                    holders,
                    vec![
                        HolderProcess {
                            pid: 7020,
                            image: Some("holder.exe".to_owned()),
                            reason: None,
                        },
                        HolderProcess {
                            pid: 7021,
                            image: Some("anc.exe".to_owned()),
                            reason: Some(REASON_PROCESS_ACCESS_DENIED),
                        },
                    ]
                ),
                other => panic!("expected HoldersDetected with both entries, got {other:?}"),
            }
        }

        #[test]
        fn empty_truncated_or_self_missing_snapshot_refuses() {
            let (_, wt_id) = mock_fs_with_checkout();
            let (cur, excl) = (mock_current_identity(), mock_excluded(&[]));
            for snap in [
                vec![],
                vec![mock_snap(99, "x.exe", 2, 50)],
                vec![mock_snap(MOCK_SELF_ID.0, "x.exe", 2, MOCK_SELF_ID.1 + 1)],
            ] {
                let ops = MockProcessOps::with_fs(Vec::new(), MockFsOps::new());
                ops.snapshot_queue.borrow_mut().push_back(snap);
                assert!(matches!(
                    sweep_mock(wt_id, &excl, &cur, &ops),
                    Err(ProcError::Io { .. })
                ));
            }
            #[cfg(target_pointer_width = "64")]
            {
                let dl = test_deadline();
                // Buffer shorter than full 0x100 SYSTEM_PROCESS_INFORMATION fails closed.
                assert!(parse_spi_snapshot(&[0u64; 16], 16, &dl).is_err());
                let mut buf = [0u64; 64];
                buf[10] = 42; // unique_process_id at 0x50
                buf[4] = 99; // create_time at 0x20
                assert!(
                    parse_spi_snapshot(&buf, size_of::<SystemProcessInformationHeader>(), &dl)
                        .is_err()
                );
                // Final record missing thread array (1 thread needs 0x150, only 0x100 available).
                buf[0] = 1u64 << 32;
                assert!(parse_spi_snapshot(&buf, SPI_FIXED_STRUCT_SIZE, &dl).is_err());
                // Thread count overflow / exceeds buffer length.
                buf[0] = u64::from(u32::MAX) << 32;
                assert!(parse_spi_snapshot(&buf, buf.len() * 8, &dl).is_err());
                // Non-final next_entry_offset smaller than record_min (0x100 < 0x150).
                buf[0] = (1u64 << 32) | u64::try_from(SPI_FIXED_STRUCT_SIZE).unwrap();
                assert!(parse_spi_snapshot(&buf, buf.len() * 8, &dl).is_err());
                // Valid final record covering 0x100 + 1 * 0x50 succeeds.
                buf[0] = 1u64 << 32;
                let parsed = parse_spi_snapshot(&buf, SPI_FIXED_STRUCT_SIZE + STI_STRUCT_SIZE, &dl)
                    .expect("complete single SPI record parses");
                assert_eq!(parsed.len(), 1);
                assert_eq!(parsed[0].pid, 42);
                assert_eq!(parsed[0].create_time, Some(99));
            }
        }

        #[test]
        fn ancestor_exclusion_requires_matching_start_time() {
            let (cur, excl) = (
                mock_current_identity(),
                mock_excluded(&[(7101, 50), (7102, 60)]),
            );
            let run_exe = |start| {
                let (fs, wt_id) = mock_fs_with_checkout();
                let mut e = MockProcessEntry::base(7101, "p.exe");
                e.creation_time = Some(start);
                e.snapshot_create_time = Some(start);
                e.image_path = Some(PathBuf::from(r"C:\wt\p.exe"));
                sweep_mock(wt_id, &excl, &cur, &MockProcessOps::with_fs(vec![e], fs))
            };
            run_exe(50).expect("matching ancestor clears");
            assert!(matches!(
                run_exe(51),
                Err(ProcError::HoldersDetected { holders })
                    if holders.len() == 1 && holders[0].pid == 7101 && holders[0].reason.is_none()
            ));
            let run_denied = |ct| {
                let (fs, wt_id) = mock_fs_with_checkout();
                sweep_mock(
                    wt_id,
                    &excl,
                    &cur,
                    &MockProcessOps::with_fs(vec![mock_denied_entry(7102, "anc.exe", 2, ct)], fs),
                )
            };
            run_denied(60).expect("bound denied ancestor clears");
            assert_access_denied_refusal(run_denied(61), 7102, "anc.exe");
        }

        #[test]
        fn rescan_converges_on_stable_process_set_and_refuses_churn() {
            let (cur, excl) = (mock_current_identity(), mock_excluded(&[]));
            // Pass 1 and pass 2 opening snapshots match with no denied ancestors, but a
            // new holder first appears in pass 2's closing snapshot -> pass 3 detects it.
            let (fs, wt_id) = mock_fs_with_checkout();
            let mut h = MockProcessEntry::base(7201, "late.exe");
            h.image_path = Some(PathBuf::from(r"C:\wt\late.exe"));
            let ops = MockProcessOps::with_fs(vec![h], fs);
            let s_only_self = vec![mock_self_snapshot_entry()];
            let s_with_late = vec![
                mock_self_snapshot_entry(),
                mock_snap(7201, "late.exe", 2, 200),
            ];
            ops.snapshot_queue.borrow_mut().extend([
                s_only_self.clone(),
                s_only_self.clone(),
                s_only_self,
                s_with_late.clone(),
                s_with_late,
            ]);
            assert!(matches!(
                sweep_mock(wt_id, &excl, &cur, &ops),
                Err(ProcError::HoldersDetected { holders })
                    if holders.len() == 1 && holders[0].pid == 7201 && holders[0].reason.is_none()
            ));
            assert!(ops.snapshot_queue.borrow().is_empty());

            // Pass 2 post_snapshot observes a new process -> requires pass 3 stability.
            let (fs2, wt_id2) = mock_fs_with_checkout();
            let excl_anc = mock_excluded(&[(7202, 100)]);
            let ops2 = MockProcessOps::with_fs(
                vec![
                    mock_denied_entry(7202, "anc.exe", 2, 100),
                    MockProcessEntry::base(7203, "out.exe"),
                ],
                fs2,
            );
            let s_base = vec![
                mock_self_snapshot_entry(),
                mock_snap(7202, "anc.exe", 2, 100),
            ];
            let s_out = vec![
                mock_self_snapshot_entry(),
                mock_snap(7202, "anc.exe", 2, 100),
                mock_snap(7203, "out.exe", 2, 2000),
            ];
            ops2.snapshot_queue.borrow_mut().extend([
                s_base.clone(),
                s_base.clone(),
                s_base,
                s_out.clone(),
                s_out.clone(),
                s_out,
            ]);
            sweep_mock(wt_id2, &excl_anc, &cur, &ops2).expect("converges on pass 3");
            assert!(ops2.snapshot_queue.borrow().is_empty());

            // Continuous churn across MAX_SCAN_PASSES refuses with ProcError::Io.
            let (fs3, wt_id3) = mock_fs_with_checkout();
            let n = u32::try_from(MAX_SCAN_PASSES).unwrap_or(5);
            let entries = (0..(2 * n))
                .map(|i| {
                    let mut e = MockProcessEntry::base(7300 + i, "c.exe");
                    e.open = MockOpenBehavior::Exited;
                    e
                })
                .collect();
            let ops3 = MockProcessOps::with_fs(entries, fs3);
            ops3.snapshot_queue
                .borrow_mut()
                .extend((0..(2 * n)).map(|i| {
                    vec![
                        mock_self_snapshot_entry(),
                        mock_snap(7300 + i, "c.exe", 2, u64::from(i + 1)),
                    ]
                }));
            assert!(matches!(
                sweep_mock(wt_id3, &excl, &cur, &ops3),
                Err(ProcError::Io { .. })
            ));
        }

        #[cfg(target_pointer_width = "64")]
        #[test]
        fn peb_cwd_empty_drifted_and_non_dir_handle_binding_fail_closed() {
            let valid = PebCurrentDir {
                handle_val: 0x44,
                dos_path: wide(r"C:\out"),
            };
            let live_ok = mock_live_cwd(
                11,
                0x1122_3344_5566_7788,
                Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\out"),
                Some(r"\\?\C:\out"),
            );
            let dup = |file, dir| {
                Some(DupHandleCheck {
                    is_file_object: file,
                    is_directory: dir,
                    live_obj: Some(live_ok.clone()),
                })
            };
            assert!(
                !validate_peb_dos_path(&[])
                    && !validate_peb_dos_path(&wide("  "))
                    && !validate_peb_dos_path(&[0x43, 0])
            );
            let empty = PebCurrentDir {
                dos_path: vec![],
                ..valid.clone()
            };
            for (pre, d, post) in [
                (None, dup(true, true), Some(valid.clone())),
                (Some(valid.clone()), dup(true, true), None),
                (Some(empty.clone()), dup(true, true), Some(empty)),
                (
                    Some(valid.clone()),
                    dup(true, true),
                    Some(PebCurrentDir {
                        handle_val: 0x48,
                        ..valid.clone()
                    }),
                ),
                (
                    Some(valid.clone()),
                    dup(true, true),
                    Some(PebCurrentDir {
                        dos_path: wide(r"C:\wt"),
                        ..valid.clone()
                    }),
                ),
                (Some(valid.clone()), dup(false, true), Some(valid.clone())),
                (Some(valid.clone()), dup(true, false), Some(valid.clone())),
            ] {
                assert!(matches!(
                    bind_cwd_snapshot(pre, d, post, ProcessLiveness::Running, true),
                    CwdRead::Unverified
                ));
            }
            assert!(matches!(
                bind_cwd_snapshot(None, None, None, ProcessLiveness::Exited, true),
                CwdRead::Exited
            ));
            assert!(matches!(
                bind_cwd_snapshot(
                    Some(valid.clone()),
                    dup(true, true),
                    Some(valid.clone()),
                    ProcessLiveness::Running,
                    false
                ),
                CwdRead::IdentityUnproven
            ));
            assert!(matches!(
                bind_cwd_snapshot(
                    Some(valid.clone()),
                    dup(true, true),
                    Some(valid),
                    ProcessLiveness::Running,
                    true
                ),
                CwdRead::Live(_)
            ));
            let (mut fs, wt_id) = mock_fs_with_checkout();
            fs.add_node("C:\\OTHER", MockNode::dir(18));
            let mut bad_peb = live_ok;
            bad_peb.peb_dos_path = PathBuf::from(r"C:\other");
            assert_eq!(
                classify_live_cwd_with(&bad_peb, wt_id, &fs),
                Containment::Unknown
            );

            // Remote or unverified handle locality fails closed before querying FileStandardInfo.
            let remote_check = probe_dup_cwd_handle(
                || true,
                || false,
                || panic!("remote handle must not query directory metadata"),
                || panic!("remote handle must not inspect live file metadata"),
            );
            assert!(remote_check.is_none());
            assert!(matches!(
                bind_cwd_snapshot(
                    Some(PebCurrentDir {
                        handle_val: 0x44,
                        dos_path: wide(r"\\srv\share"),
                    }),
                    remote_check,
                    Some(PebCurrentDir {
                        handle_val: 0x44,
                        dos_path: wide(r"\\srv\share"),
                    }),
                    ProcessLiveness::Running,
                    true,
                ),
                CwdRead::Unverified
            ));
        }

        #[test]
        fn cross_volume_dual_mounted_cwd_refuses_even_with_drive_letter() {
            const OTHER_VOL: u64 = 0x7777_8888_9999_0001;
            const VOL_GUID: &str = r"\\?\Volume{11111111-2222-3333-4444-555555555555}\";
            let (mut fs, wt_id) = mock_fs_with_checkout();
            fs.drive_types.insert(b'D', DRIVE_FIXED);
            fs.dos_devices
                .insert(b'D', wide(r"\Device\HarddiskVolume9"));
            let (mut hv9, mut sub) = (MockNode::dir(80), MockNode::dir(81));
            (hv9.id.volume_serial, sub.id.volume_serial) = (OTHER_VOL, OTHER_VOL);
            fs.add_node("HV:9", hv9);
            fs.add_node("HV:9\\SUB", sub);
            fs.add_node(
                "C:\\WT\\MNT",
                MockNode::reparse(
                    82,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_MOUNT_POINT,
                    Some(ReparseTarget::Absolute(wide(
                        r"\??\Volume{11111111-2222-3333-4444-555555555555}\",
                    ))),
                ),
            );
            fs.volume_mounts.insert(
                VOL_GUID.to_ascii_uppercase(),
                Some(vec![PathBuf::from(r"D:\"), PathBuf::from(r"C:\wt\mnt\")]),
            );
            let mut dual = LiveCwdObject {
                file_id: FileId {
                    volume_serial: OTHER_VOL,
                    file_id: [81; 16],
                },
                local_disk_volume: true,
                live_nt_path: Some(PathBuf::from(r"\\?\GLOBALROOT\Device\HarddiskVolume9\sub")),
                live_guid_path: Some(PathBuf::from(format!("{VOL_GUID}sub"))),
                live_dos_path: Some(PathBuf::from(r"\\?\D:\sub")),
                peb_dos_path: PathBuf::from(r"D:\sub"),
            };
            assert_eq!(
                classify_live_cwd_with(&dual, wt_id, &fs),
                Containment::Unknown
            );
            dual.peb_dos_path = PathBuf::from(r"C:\wt\mnt\sub");
            assert_eq!(
                classify_live_cwd_with(&dual, wt_id, &fs),
                Containment::Inside
            );
            dual.peb_dos_path = PathBuf::from(r"D:\sub");
            fs.volume_mounts.insert(
                VOL_GUID.to_ascii_uppercase(),
                Some(vec![PathBuf::from(r"D:\")]),
            );
            assert_eq!(
                classify_live_cwd_with(&dual, wt_id, &fs),
                Containment::Outside
            );
        }

        #[test]
        fn live_cwd_handle_identity_detects_holder_after_mapping_change_and_fails_closed_on_leaf_mismatch()
         {
            const VOL: u64 = 0x1122_3344_5566_7788;
            let (mut fs, wt_id) = mock_fs_with_checkout();
            fs.add_node("C:\\WT\\SUB", MockNode::dir(15));
            fs.add_node("C:\\OUT\\SUB", MockNode::dir(16));
            fs.add_node(
                "C:\\LINK",
                MockNode::reparse(
                    17,
                    FILE_ATTRIBUTE_DIRECTORY,
                    IO_REPARSE_TAG_MOUNT_POINT,
                    Some(ReparseTarget::Absolute(wide(r"\??\C:\out\sub"))),
                ),
            );
            assert_eq!(
                classify_path_against_checkout_with(Path::new(r"C:\link"), wt_id, &fs),
                Containment::Outside
            );

            // Live handle identity still points inside checkout; exact root matches without walk.
            assert_eq!(
                classify_live_cwd_with(
                    &mock_live_cwd(
                        15,
                        VOL,
                        Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\wt\sub"),
                        Some(r"\\?\C:\wt\sub"),
                    ),
                    wt_id,
                    &fs,
                ),
                Containment::Inside
            );
            assert_eq!(
                classify_live_cwd_with(&mock_live_cwd(10, VOL, None, None), wt_id, &fs),
                Containment::Inside
            );

            // Leaf file ID mismatch or missing walked target fails closed to Unknown, never Outside.
            assert_eq!(
                classify_live_cwd_with(
                    &mock_live_cwd(
                        15,
                        VOL,
                        Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\out\sub"),
                        None,
                    ),
                    wt_id,
                    &fs,
                ),
                Containment::Unknown
            );
            assert_eq!(
                classify_live_cwd_with(
                    &mock_live_cwd(
                        15,
                        VOL,
                        Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\out\missing"),
                        None,
                    ),
                    wt_id,
                    &fs,
                ),
                Containment::Unknown
            );

            // Matching outside directory and volume root clear as Outside.
            assert_eq!(
                classify_live_cwd_with(
                    &mock_live_cwd(
                        16,
                        VOL,
                        Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\out\sub"),
                        None,
                    ),
                    wt_id,
                    &fs,
                ),
                Containment::Outside
            );
            assert_eq!(
                classify_live_cwd_with(
                    &mock_live_cwd(
                        1,
                        VOL,
                        Some(r"\\?\GLOBALROOT\Device\HarddiskVolume3\"),
                        None,
                    ),
                    wt_id,
                    &fs,
                ),
                Containment::Outside
            );
        }

        #[tokio::test]
        async fn live_cwd_holder_remains_detected_after_junction_retarget_outside_checkout() {
            let parent = tempfile::tempdir().expect("parent tempdir");
            let checkout = parent.path().join("wt");
            let checkout_sub = checkout.join("sub");
            let outside = parent.path().join("outside");
            std::fs::create_dir_all(&checkout_sub).expect("create checkout sub");
            std::fs::create_dir_all(&outside).expect("create outside");

            let link_path = parent.path().join("mapped_link");
            let link_guard =
                create_ntfs_junction(&link_path, &format!(r"\??\{}", checkout_sub.display()));
            let mut holder = spawn_waiter(&system_findstr_path(), &link_path);
            let holder_pid = holder.id();

            drop(link_guard);
            let _retargeted =
                create_ntfs_junction(&link_path, &format!(r"\??\{}", outside.display()));

            let checkout_id = checkout_file_id(&checkout).expect("checkout id");
            assert_eq!(
                classify_path_against_checkout(&link_path, checkout_id),
                Containment::Outside
            );

            let err = super::super::sweep(&checkout)
                .await
                .expect_err("live CWD holder must still refuse checkout reuse after retarget");
            match err {
                ProcError::HoldersDetected { holders } => assert!(
                    holders.iter().any(|entry| {
                        entry.pid == holder_pid
                            && entry.reason.is_none()
                            && entry
                                .image
                                .as_deref()
                                .is_some_and(|n| n.eq_ignore_ascii_case("findstr.exe"))
                    }),
                    "live holder {holder_pid} missing after junction retarget: {holders:?}"
                ),
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
            holder.stop();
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
            let mut hops = 0usize;
            let validated = parse_input_local_path(parent.path())
                .and_then(|p| validate_and_resolve_local_root(p, &mut hops, &WinFsOps))
                .expect("validate tempdir root");
            let root_handle = WinFsOps.open_root(&validated.root).expect("open root");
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

        #[cfg(target_pointer_width = "64")]
        #[test]
        fn windows_wow64_cwd_fallback_only_before_peb32_bootstrap() {
            let cur32 = PebCurrentDir {
                handle_val: 0x44,
                dos_path: wide(r"C:\out"),
            };
            let cur64 = PebCurrentDir {
                handle_val: 0x88,
                dos_path: wide(r"C:\out"),
            };
            assert_eq!(
                resolve_wow64_cwd(Wow64CwdRead::CurrentDir(cur32.clone()), || {
                    panic!("PEB64 fallback must not run when PEB32 returned a CWD")
                }),
                Some(cur32)
            );
            assert_eq!(
                resolve_wow64_cwd(Wow64CwdRead::NotBootstrapped, || Some(cur64.clone())),
                Some(cur64)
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
                                && entry.reason.is_none()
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
                                    && entry.reason.is_none()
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
            assert_sweep_clear_of_test_processes(checkout_dir.path(), &forbidden).await;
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
                    assert!(
                        holders.iter().any(|entry| {
                            entry.pid == exe_pid
                                && entry.reason.is_none()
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
            assert_sweep_clear_of_test_processes(checkout_dir.path(), &[exe_pid, bystander_pid])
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
            let excluded = excluded_processes().expect("excluded processes");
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
            let err_none = excluded_processes_from(self_pid, None).unwrap_err();
            assert!(matches!(err_none, ProcError::Io { .. }), "{err_none:?}");

            let err_incomplete = excluded_processes_from(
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

            let err_denied = excluded_processes_from(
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

            let complete = excluded_processes_from(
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
            assert!(complete.contains_identity(self_pid, 1));
            assert!(complete.contains_identity(10, 1));
            assert!(!complete.contains_identity(10, 2));

            let walked = identity::walk_parent_chain_current(ANCESTOR_WALK_DEPTH)
                .expect("walk current parent chain");
            let excluded = excluded_processes().expect("excluded processes");
            assert!(excluded.contains_identity(self_pid, walked.0));
            for (ancestor_pid, ancestor_start) in &walked.1.chain {
                assert!(excluded.contains_identity(*ancestor_pid, *ancestor_start));
            }

            let cwd = std::env::current_dir().expect("current dir");
            let checkout_id = checkout_file_id(&cwd).expect("checkout file id");
            let current = current_token_identity().expect("current token identity");
            let holders = scan_holders(checkout_id, &excluded, &current).expect("scan cwd");
            assert!(
                holders.iter().all(|entry| entry.pid != self_pid),
                "excluded caller appeared in scan"
            );
        }

        #[test]
        fn windows_holders_detected_returns_sorted_deduped_holders_with_names() {
            let mut scans = 0usize;
            let err = sweep_converged_with(|| {
                scans += 1;
                Ok(PassResult {
                    holders: vec![
                        HolderProcess {
                            pid: 420,
                            image: None,
                            reason: None,
                        },
                        HolderProcess {
                            pid: 105,
                            image: None,
                            reason: Some(REASON_PROCESS_ACCESS_DENIED),
                        },
                        HolderProcess {
                            pid: 420,
                            image: Some("tool.exe".to_owned()),
                            reason: None,
                        },
                    ],
                    start_set: HashSet::new(),
                    post_set: None,
                })
            })
            .unwrap_err();

            assert_eq!(scans, 1);
            assert_eq!(
                err.to_string(),
                "worktree has active process holders: 105 (unknown: process access denied), 420 (tool.exe)"
            );
            match err {
                ProcError::HoldersDetected { holders } => {
                    assert_eq!(
                        holders,
                        vec![
                            HolderProcess {
                                pid: 105,
                                image: None,
                                reason: Some(REASON_PROCESS_ACCESS_DENIED),
                            },
                            HolderProcess {
                                pid: 420,
                                image: Some("tool.exe".to_owned()),
                                reason: None,
                            },
                        ]
                    );
                }
                other => panic!("expected HoldersDetected, got {other:?}"),
            }
        }

        #[test]
        fn parse_spi_snapshot_rejects_unrepresentable_and_duplicate_pids() {
            let mut seen = HashSet::new();
            insert_unique_pid(&mut seen, 42, "test").expect("first PID inserts");
            assert!(
                insert_unique_pid(&mut seen, 42, "test")
                    .unwrap_err()
                    .to_string()
                    .contains("duplicate Windows process ID")
            );
            #[cfg(target_pointer_width = "64")]
            {
                let dl = test_deadline();
                let mut unrep = [0u64; 32];
                unrep[10] = u64::from(u32::MAX) + 1;
                assert!(
                    parse_spi_snapshot(&unrep, SPI_FIXED_STRUCT_SIZE, &dl)
                        .unwrap_err()
                        .to_string()
                        .contains("unrepresentable Windows process ID")
                );
                let mut dup = [0u64; 64];
                dup[0] = u64::try_from(SPI_FIXED_STRUCT_SIZE).unwrap();
                dup[10] = 77;
                dup[SPI_FIXED_STRUCT_SIZE / 8 + 10] = 77;
                assert!(
                    parse_spi_snapshot(&dup, SPI_FIXED_STRUCT_SIZE * 2, &dl)
                        .unwrap_err()
                        .to_string()
                        .contains("duplicate Windows process ID")
                );
            }
        }

        #[test]
        fn sweep_deadline_and_cancel_fail_closed_at_each_stage() {
            let (fs, wt_id) = mock_fs_with_checkout();
            let (cur, excl) = (mock_current_identity(), mock_excluded(&[]));
            let base = Instant::now();
            let is_timeout = |err: ProcError| matches!(err, ProcError::Io { source, .. } if source.kind() == io::ErrorKind::TimedOut);
            // Pre-pass cancellation fails closed immediately.
            let cancelled = AtomicBool::new(true);
            let now_base = || base;
            let dl_c = SweepDeadline::new(base + Duration::from_secs(10), &now_base, &cancelled);
            assert!(is_timeout(
                sweep_converged_checked(&dl_c, || panic!("pass must not run"), || Ok(()))
                    .unwrap_err()
            ));
            // Expiry after opening one component inside walk_path_against_checkout_with
            // aborts before the second component open and skips remaining processes.
            let mut p1 = MockProcessEntry::base(7301, "a.exe");
            p1.image_path = Some(PathBuf::from(r"C:\OUT\TOOL.EXE"));
            let mut p2 = MockProcessEntry::base(7302, "b.exe");
            p2.open = MockOpenBehavior::AccessDenied;
            let ops = MockProcessOps::with_fs(vec![p1, p2], fs);
            let now_walk = || {
                if ops.fs.relative_opens.get() >= 1 {
                    base + Duration::from_secs(11)
                } else {
                    base
                }
            };
            let not_c = AtomicBool::new(false);
            let dl_w = SweepDeadline::new(base + Duration::from_secs(10), &now_walk, &not_c);
            let walk_err = scan_pass_with(wt_id, &excl, &cur, &ops, &dl_w).unwrap_err();
            assert!(walk_err.to_string().contains("path containment walk"));
            assert!(is_timeout(walk_err));
            assert_eq!(ops.fs.relative_opens.get(), 1);
            assert_eq!(
                ops.liveness_calls.borrow().get(&7302).copied().unwrap_or(0),
                0
            );
            // Expiry before final root verification fails closed instead of returning Ok(()).
            let vcalls = Cell::new(0usize);
            let now_v = || {
                vcalls.set(vcalls.get() + 1);
                if vcalls.get() >= 3 {
                    base + Duration::from_secs(11)
                } else {
                    base
                }
            };
            let dl_v = SweepDeadline::new(base + Duration::from_secs(10), &now_v, &not_c);
            let stable: SnapshotIdSet = [(MOCK_SELF_ID.0, Some(MOCK_SELF_ID.1))].into();
            let make_stable = || {
                Ok(PassResult {
                    holders: Vec::new(),
                    start_set: stable.clone(),
                    post_set: Some(stable.clone()),
                })
            };
            let err = sweep_converged_checked(&dl_v, make_stable, || {
                panic!("verify_root must not run after deadline expiry")
            })
            .unwrap_err();
            assert!(is_timeout(err));
            let expired = Cell::new(false);
            let now_post = || {
                if expired.get() {
                    base + Duration::from_secs(11)
                } else {
                    base
                }
            };
            let dl_post = SweepDeadline::new(base + Duration::from_secs(10), &now_post, &not_c);
            let post_err = sweep_converged_checked(&dl_post, make_stable, || {
                expired.set(true);
                Ok(())
            })
            .unwrap_err();
            assert!(is_timeout(post_err));
        }

        #[test]
        fn path_walk_and_snapshot_caps_fail_closed() {
            let (mut fs, wt_id) = mock_fs_with_checkout();
            let dl = test_deadline();
            let mut deep = String::from(r"C:\OUT");
            for i in 0..=MAX_PATH_WALK_STEPS {
                use std::fmt::Write as _;
                let _ = write!(deep, r"\D{i}");
                fs.add_node(&deep, MockNode::dir(u8::try_from((i % 200) + 20).unwrap()));
            }
            assert!(
                walk_path_against_checkout_with(Path::new(&deep), wt_id, &fs, &dl)
                    .unwrap_err()
                    .to_string()
                    .contains("step limit")
            );
            #[cfg(target_pointer_width = "64")]
            {
                let mut attempts = 0usize;
                let err = snapshot_spi_with(4096, &dl, |_buf, ret_len| {
                    attempts += 1;
                    *ret_len = 4096;
                    STATUS_INFO_LENGTH_MISMATCH
                })
                .unwrap_err();
                assert_eq!(attempts, MAX_SNAPSHOT_ATTEMPTS);
                assert!(err.to_string().contains("retry limit"));
                let count = MAX_SNAPSHOT_PROCESSES + 1;
                let words = SPI_FIXED_STRUCT_SIZE / 8;
                let mut big = vec![0u64; count * words];
                for i in 0..count {
                    if i + 1 < count {
                        big[i * words] = u64::try_from(SPI_FIXED_STRUCT_SIZE).unwrap();
                    }
                    big[i * words + 10] = u64::try_from(i + 1).unwrap();
                }
                assert!(
                    parse_spi_snapshot(&big, big.len() * 8, &dl)
                        .unwrap_err()
                        .to_string()
                        .contains("process limit")
                );
            }
        }

        #[test]
        fn sweep_fails_closed_when_checkout_root_changes_during_scan() {
            let (mut fs, wt_id) = mock_fs_with_checkout();
            let dl = test_deadline();
            let (pinned_id, pinned_handle) =
                pin_checkout_dir_with(Path::new(r"C:\WT"), &fs, &dl).expect("pin checkout");
            assert_eq!(pinned_id, wt_id);
            fs.add_node("C:\\WT", MockNode::dir(250));
            let stable: SnapshotIdSet = [(MOCK_SELF_ID.0, Some(MOCK_SELF_ID.1))].into();
            let err = sweep_converged_checked(
                &dl,
                || {
                    Ok(PassResult {
                        holders: Vec::new(),
                        start_set: stable.clone(),
                        post_set: Some(stable.clone()),
                    })
                },
                || {
                    verify_pinned_checkout_root_with(
                        Path::new(r"C:\WT"),
                        pinned_id,
                        &pinned_handle,
                        &fs,
                        &dl,
                    )
                },
            )
            .unwrap_err();
            assert!(
                err.to_string()
                    .contains("checkout directory identity changed")
            );
            // Live handle drop check: pinning and dropping releases the checkout directory.
            let tmp = tempfile::tempdir().expect("tempdir");
            let dir = tmp.path().join("checkout");
            std::fs::create_dir(&dir).expect("create dir");
            let (live_id, live_pin) = pin_checkout_dir(&dir, &dl).expect("pin live checkout");
            verify_pinned_checkout_root(&dir, live_id, &live_pin, &dl).expect("recheck live pin");
            drop(live_pin);
            std::fs::remove_dir(&dir).expect("remove dir after pinned handle drops");
        }

        #[tokio::test]
        async fn sweep_windows_enforces_single_deadline_across_queue_and_return() {
            use std::sync::Arc;
            use std::sync::atomic::AtomicUsize;

            let base = Instant::now();
            // (a) Queue delay past deadline before worker runs fails with TimedOut.
            let q_calls = Arc::new(AtomicUsize::new(0));
            let q_now: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new({
                let q_calls = Arc::clone(&q_calls);
                move || {
                    if q_calls.fetch_add(1, Ordering::AcqRel) == 0 {
                        base
                    } else {
                        base + SWEEP_DEADLINE + Duration::from_secs(1)
                    }
                }
            });
            let q_err = super::super::sweep_windows_with(q_now, |_, _, _| {
                panic!("worker must not run after queue wait exceeds deadline");
            })
            .await
            .unwrap_err();
            assert!(
                matches!(q_err, ProcError::Io { ref source, .. } if source.kind() == io::ErrorKind::TimedOut),
                "expected TimedOut, got {q_err:?}"
            );
            assert!(q_err.to_string().contains("blocking worker dispatch"));

            // (b) Clock advancing past deadline before async return fails with TimedOut.
            let elapsed = Arc::new(AtomicBool::new(false));
            let r_now: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new({
                let elapsed = Arc::clone(&elapsed);
                move || {
                    if elapsed.load(Ordering::Acquire) {
                        base + SWEEP_DEADLINE + Duration::from_secs(1)
                    } else {
                        base
                    }
                }
            });
            let r_err = super::super::sweep_windows_with(r_now, {
                let elapsed = Arc::clone(&elapsed);
                move |deadline, _, _| {
                    assert_eq!(deadline, base + SWEEP_DEADLINE);
                    elapsed.store(true, Ordering::Release);
                    Ok(())
                }
            })
            .await
            .unwrap_err();
            assert!(
                matches!(r_err, ProcError::Io { ref source, .. } if source.kind() == io::ErrorKind::TimedOut),
                "expected TimedOut, got {r_err:?}"
            );
            assert!(r_err.to_string().contains("async completion"));
        }
    }
}
