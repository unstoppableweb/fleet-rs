//! Starting `fleetd` on demand.
//!
//! # Protocol
//!
//! 1. Try to connect. A daemon answers: done.
//! 2. Otherwise take the **spawn lock** (`run/spawn.lock`, an advisory
//!    `flock`, so it dies with its holder and never goes stale). While
//!    somebody else holds it, keep trying to connect (that somebody is
//!    starting the daemon) and re-trying the lock.
//! 3. Holding the lock, connect once more (the previous holder may have
//!    finished), and check the daemon's instance lock. If it is held, wait
//!    without launching; otherwise spawn `fleetd --home <home>`, detached: its
//!    own process group, stdin/stdout on `/dev/null`, stderr in
//!    `run/fleetd.stderr`. The lock file descriptor is close-on-exec, so the
//!    daemon never inherits it.
//! 4. Poll for the socket with a short, growing delay until the deadline.
//!    If the old owner exits before serving, use the one remaining launch.
//!    If our child already lost the race, return retryable `NotRunning` when
//!    the winner exits, releasing the spawn lock for another attempt.
//!
//! So N concurrent callers start at most one daemon. (`fleetd` has its own
//! single-instance lock as the backstop: a second daemon exits with
//! "already running" and callers just connect to the first.)

use std::ffi::OsString;
use std::fs::File;
#[cfg(not(windows))]
use std::fs::OpenOptions;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;

#[cfg(unix)]
use rustix::fs::{FlockOperation, flock};
use tokio::time::Instant;

use crate::client::{Client, Connector};
use crate::error::{ClientError, Result, SpawnError};
use crate::options::SpawnOptions;
use crate::paths::Paths;

/// Environment variable naming the `fleetd` binary.
pub const FLEETD_BIN_ENV: &str = "FLEETD_BIN";

/// Platform executable filename for `fleetd`.
const FLEETD_BIN_NAME: &str = if cfg!(windows) {
    "fleetd.exe"
} else {
    "fleetd"
};

/// How long a spawned daemon that already exited is given to be replaced by
/// a sibling that is winning the race (or to leave a useful error).
const EXIT_GRACE: Duration = Duration::from_secs(3);
/// Delay bounds while polling for the socket.
const POLL_START: Duration = Duration::from_millis(10);
const POLL_MAX: Duration = Duration::from_millis(100);
/// Bytes of the daemon's stderr quoted in errors.
const LOG_TAIL: u64 = 2048;

/// Finds the `fleetd` binary: `explicit`, else `$FLEETD_BIN`, else a sibling
/// of the current executable (also one directory up when running from a
/// cargo `deps/` directory), else `PATH`.
///
/// Explicit and `$FLEETD_BIN` values are returned as given (a wrong one fails
/// when launched, with a pointed error).
pub fn resolve_fleetd(explicit: Option<&Path>) -> Result<PathBuf, SpawnError> {
    resolve_from(
        explicit,
        std::env::var_os(FLEETD_BIN_ENV),
        std::env::current_exe().ok().as_deref(),
        std::env::var_os("PATH"),
    )
}

fn resolve_from(
    explicit: Option<&Path>,
    env_bin: Option<OsString>,
    exe: Option<&Path>,
    path: Option<OsString>,
) -> Result<PathBuf, SpawnError> {
    if let Some(bin) = explicit {
        return Ok(bin.to_owned());
    }
    let mut tried = Vec::new();
    match env_bin.filter(|v| !v.is_empty()) {
        Some(bin) => return Ok(PathBuf::from(bin)),
        None => tried.push(format!("${FLEETD_BIN_ENV} (unset)")),
    }
    let dir = exe.and_then(Path::parent);
    let in_deps = dir.is_some_and(|d| d.file_name().is_some_and(|n| n == "deps"));
    let siblings = dir
        .into_iter()
        .chain(in_deps.then(|| dir.and_then(Path::parent)).flatten())
        .map(|d| d.join(FLEETD_BIN_NAME));
    for candidate in siblings {
        if is_executable(&candidate) {
            return Ok(candidate);
        }
        tried.push(candidate.display().to_string());
    }
    match path {
        Some(path) => {
            for dir in std::env::split_paths(&path) {
                let candidate = dir.join(FLEETD_BIN_NAME);
                if is_executable(&candidate) {
                    return Ok(candidate);
                }
            }
            tried.push("PATH".into());
        }
        None => tried.push("PATH (unset)".into()),
    }
    Err(SpawnError::NotFound { tried })
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    path.metadata()
        .is_ok_and(|m| m.is_file() && m.mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.metadata().is_ok_and(|m| m.is_file())
}

/// Exclusive advisory lock serializing daemon spawns. Released on drop.
#[derive(Debug)]
struct SpawnLock {
    _file: File,
}

impl SpawnLock {
    /// `Ok(None)` while someone else holds it.
    #[cfg(unix)]
    fn try_acquire(paths: &Paths) -> Result<Option<Self>, SpawnError> {
        let lock_err = |source| SpawnError::Lock {
            path: paths.spawn_lock.clone(),
            source,
        };
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&paths.run_dir)
            .map_err(lock_err)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(&paths.spawn_lock)
            .map_err(lock_err)?;
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(rustix::io::Errno::WOULDBLOCK) => Ok(None),
            Err(errno) => Err(lock_err(errno.into())),
        }
    }

    #[cfg(windows)]
    fn try_acquire(paths: &Paths) -> Result<Option<Self>, SpawnError> {
        use fleet_core::win_ipc_acl as acl;
        let lock_err = |source| SpawnError::Lock {
            path: paths.spawn_lock.clone(),
            source,
        };
        acl::ensure_private_dir(&paths.home).map_err(lock_err)?;
        acl::ensure_private_dir(&paths.run_dir).map_err(lock_err)?;
        let file = acl::open_private_file(&paths.spawn_lock, true).map_err(lock_err)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(error)) => Err(lock_err(error)),
        }
    }

    #[cfg(not(any(unix, windows)))]
    fn try_acquire(paths: &Paths) -> Result<Option<Self>, SpawnError> {
        Err(SpawnError::Lock {
            path: paths.spawn_lock.clone(),
            source: io::Error::new(
                io::ErrorKind::Unsupported,
                "daemon spawn locking is not implemented on this platform",
            ),
        })
    }
}

fn stderr_path(paths: &Paths) -> PathBuf {
    paths.run_dir.join("fleetd.stderr")
}

fn truncate_stderr(paths: &Paths) -> io::Result<()> {
    #[cfg(windows)]
    return fleet_core::win_ipc_acl::open_private_file(&stderr_path(paths), false)?.set_len(0);
    #[cfg(not(windows))]
    OpenOptions::new()
        .append(true)
        .open(stderr_path(paths))
        .and_then(|f| f.set_len(0))
}

/// Opens (and truncates) the daemon's stderr file. Append mode, so a later
/// `set_len(0)` really empties it while the daemon keeps writing.
#[cfg(unix)]
fn open_stderr(paths: &Paths) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(stderr_path(paths))?;
    file.set_len(0)?;
    Ok(file)
}

#[cfg(windows)]
fn open_stderr(paths: &Paths) -> io::Result<File> {
    let path = stderr_path(paths);
    let file = fleet_core::win_ipc_acl::open_private_file(&path, true)?;
    file.set_len(0)?;
    let id = fleet_core::win_fs::file_identity(&file)?.stable_id()?;
    let append = fleet_core::win_ipc_acl::open_private_append(&path)?;
    if fleet_core::win_fs::file_identity(&append)?.stable_id()? != id {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "stderr file changed during open",
        ));
    }
    drop(file);
    Ok(append)
}

#[cfg(not(any(unix, windows)))]
fn open_stderr(_paths: &Paths) -> io::Result<File> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "private stderr files are not implemented on this platform",
    ))
}

fn read_tail(path: &Path) -> String {
    use std::io::{Read as _, Seek as _, SeekFrom};
    #[cfg(windows)]
    let Ok(mut file) = fleet_core::win_ipc_acl::open_private_read_no_retry(path) else {
        return String::new();
    };
    #[cfg(not(windows))]
    let Ok(mut file) = File::open(path) else {
        return String::new();
    };
    let len = file.metadata().map_or(0, |m| m.len());
    if file
        .seek(SeekFrom::Start(len.saturating_sub(LOG_TAIL)))
        .is_err()
    {
        return String::new();
    }
    let mut buf = Vec::new();
    let _ = file.take(LOG_TAIL).read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

async fn read_tail_async(path: PathBuf) -> String {
    tokio::task::spawn_blocking(move || read_tail(&path))
        .await
        .unwrap_or_default()
}

#[cfg(windows)]
#[derive(Debug)]
enum SpawnedChild {
    Std(Child),
    Detached {
        process: std::os::windows::io::OwnedHandle,
        #[cfg(test)]
        pid: u32,
    },
}

#[cfg(not(windows))]
#[derive(Debug)]
struct SpawnedChild(Child);

impl SpawnedChild {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        #[cfg(not(windows))]
        {
            self.0.try_wait()
        }

        #[cfg(windows)]
        match self {
            Self::Std(child) => child.try_wait(),
            Self::Detached { process, .. } => {
                use std::os::windows::io::AsRawHandle as _;
                use std::os::windows::process::ExitStatusExt as _;
                use windows_sys::Win32::Foundation::{WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT};
                use windows_sys::Win32::System::Threading::{
                    GetExitCodeProcess, WaitForSingleObject,
                };
                let raw = process.as_raw_handle().cast();
                // SAFETY: `process` owns a valid Win32 process handle.
                match unsafe { WaitForSingleObject(raw, 0) } {
                    WAIT_TIMEOUT => Ok(None),
                    WAIT_OBJECT_0 => {
                        let mut code = 0u32;
                        // SAFETY: `raw` is a valid process handle and `code` is writable.
                        if unsafe { GetExitCodeProcess(raw, &raw mut code) } == 0 {
                            return Err(io::Error::last_os_error());
                        }
                        Ok(Some(ExitStatus::from_raw(code)))
                    }
                    WAIT_FAILED => Err(io::Error::last_os_error()),
                    status => Err(io::Error::other(format!("unexpected wait status {status}"))),
                }
            }
        }
    }

    fn wait(self) {
        #[cfg(not(windows))]
        {
            let mut child = self.0;
            let _ = child.wait();
        }
        #[cfg(windows)]
        match self {
            Self::Std(mut child) => {
                let _ = child.wait();
            }
            Self::Detached { process, .. } => {
                use std::os::windows::io::AsRawHandle as _;
                use windows_sys::Win32::System::Threading::{INFINITE, WaitForSingleObject};
                // SAFETY: `process` owns a valid Win32 process handle.
                let _ = unsafe { WaitForSingleObject(process.as_raw_handle().cast(), INFINITE) };
            }
        }
    }

    #[cfg(all(test, windows))]
    fn id(&self) -> u32 {
        match self {
            Self::Std(child) => child.id(),
            Self::Detached { pid, .. } => *pid,
        }
    }
}

#[cfg(windows)]
mod win_launch {
    use std::ffi::{OsStr, OsString, c_void};
    use std::io;
    use std::mem::size_of;
    use std::os::windows::ffi::OsStrExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::path::{Path, PathBuf};
    use std::ptr::{self, null, null_mut};

    use super::{FLEETD_BIN_NAME, Paths, SpawnError, SpawnedChild, open_stderr};

    const GENERIC_READ: u32 = 0x8000_0000;
    const GENERIC_WRITE: u32 = 0x4000_0000;
    const FILE_SHARE_READ: u32 = 0x0000_0001;
    const FILE_SHARE_WRITE: u32 = 0x0000_0002;
    const OPEN_EXISTING: u32 = 3;
    const DUPLICATE_SAME_ACCESS: u32 = 2;
    const STARTF_USESTDHANDLES: u32 = 0x0000_0100;
    const CREATE_SUSPENDED: u32 = 0x0000_0004;
    const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
    const EXTENDED_STARTUPINFO_PRESENT: u32 = 0x0008_0000;
    const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const PROC_THREAD_ATTRIBUTE_HANDLE_LIST: usize = 0x0002_0002;
    const INFINITE: u32 = 0xFFFF_FFFF;

    #[repr(C)]
    struct SecurityAttributes {
        n_length: u32,
        lp_security_descriptor: *mut c_void,
        b_inherit_handle: i32,
    }

    #[repr(C)]
    pub(super) struct StartupInfoW {
        cb: u32,
        lp_reserved: *mut u16,
        lp_desktop: *mut u16,
        lp_title: *mut u16,
        dw_x: u32,
        dw_y: u32,
        dw_x_size: u32,
        dw_y_size: u32,
        dw_x_count_chars: u32,
        dw_y_count_chars: u32,
        dw_fill_attribute: u32,
        dw_flags: u32,
        w_show_window: u16,
        cb_reserved2: u16,
        lp_reserved2: *mut u8,
        h_std_input: *mut c_void,
        h_std_output: *mut c_void,
        h_std_error: *mut c_void,
    }

    #[repr(C)]
    pub(super) struct StartupInfoExW {
        startup_info: StartupInfoW,
        lp_attribute_list: *mut c_void,
    }

    #[repr(C)]
    struct ProcessInformation {
        h_process: *mut c_void,
        h_thread: *mut c_void,
        dw_process_id: u32,
        dw_thread_id: u32,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn IsProcessInJob(proc_h: *mut c_void, job: *mut c_void, res: *mut i32) -> i32;
        fn CreateFileW(
            name: *const u16,
            access: u32,
            share: u32,
            sa: *const SecurityAttributes,
            disp: u32,
            flags: u32,
            template: *mut c_void,
        ) -> *mut c_void;
        fn DuplicateHandle(
            src_proc: *mut c_void,
            src_h: *mut c_void,
            dst_proc: *mut c_void,
            dst_h: *mut *mut c_void,
            access: u32,
            inherit: i32,
            options: u32,
        ) -> i32;
        fn InitializeProcThreadAttributeList(
            list: *mut c_void,
            attr_count: u32,
            flags: u32,
            size: *mut usize,
        ) -> i32;
        fn UpdateProcThreadAttribute(
            list: *mut c_void,
            flags: u32,
            attr: usize,
            val: *const c_void,
            size: usize,
            prev: *mut c_void,
            ret_size: *mut usize,
        ) -> i32;
        fn DeleteProcThreadAttributeList(list: *mut c_void);
        fn CreateProcessW(
            app: *const u16,
            cmd: *mut u16,
            proc_sa: *const SecurityAttributes,
            thread_sa: *const SecurityAttributes,
            inherit: i32,
            flags: u32,
            env: *const c_void,
            cwd: *const u16,
            si: *const StartupInfoExW,
            pi: *mut ProcessInformation,
        ) -> i32;
        fn ResumeThread(thread_h: *mut c_void) -> u32;
        fn TerminateProcess(proc_h: *mut c_void, exit_code: u32) -> i32;
        fn WaitForSingleObject(h: *mut c_void, ms: u32) -> u32;
    }

    struct AttrList {
        buf: Vec<usize>,
    }

    impl AttrList {
        fn with_handles(handles: &[*mut c_void]) -> io::Result<Self> {
            let mut size = 0usize;
            // SAFETY: Querying required byte length for a 1-entry attribute list.
            unsafe {
                let _ = InitializeProcThreadAttributeList(null_mut(), 1, 0, &raw mut size);
            }
            if size == 0 {
                return Err(io::Error::last_os_error());
            }
            let mut buf = vec![0usize; size.div_ceil(size_of::<usize>())];
            // SAFETY: `buf` is aligned and holds at least `size` bytes.
            if unsafe {
                InitializeProcThreadAttributeList(buf.as_mut_ptr().cast(), 1, 0, &raw mut size)
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            let mut list = Self { buf };
            let byte_len = handles.len().saturating_mul(size_of::<*mut c_void>());
            // SAFETY: `list.as_mut_ptr()` is initialized and `handles` stays valid during `CreateProcessW`.
            if unsafe {
                UpdateProcThreadAttribute(
                    list.as_mut_ptr(),
                    0,
                    PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
                    handles.as_ptr().cast(),
                    byte_len,
                    null_mut(),
                    null_mut(),
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(list)
        }

        fn as_mut_ptr(&mut self) -> *mut c_void {
            self.buf.as_mut_ptr().cast()
        }
    }

    impl Drop for AttrList {
        fn drop(&mut self) {
            // SAFETY: `self.buf` holds an initialized Win32 proc-thread attribute list.
            unsafe { DeleteProcThreadAttributeList(self.as_mut_ptr()) };
        }
    }

    pub(super) fn current_process_in_job() -> bool {
        let mut in_job = 0i32;
        // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle; null job checks any job.
        let ok = unsafe { IsProcessInJob(GetCurrentProcess(), null_mut(), &raw mut in_job) };
        ok != 0 && in_job != 0
    }

    fn process_in_any_job(proc_h: &OwnedHandle) -> io::Result<bool> {
        let mut in_job = 0i32;
        // SAFETY: `proc_h` owns a valid Win32 process handle; null job checks any job.
        let ok = unsafe { IsProcessInJob(proc_h.as_raw_handle(), null_mut(), &raw mut in_job) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(in_job != 0)
    }

    fn terminate_and_reap(proc_h: &OwnedHandle) {
        let raw = proc_h.as_raw_handle();
        // SAFETY: `proc_h` owns a valid Win32 process handle with terminate and wait rights.
        unsafe {
            if TerminateProcess(raw, 1) != 0 {
                let _ = WaitForSingleObject(raw, INFINITE);
            }
        }
    }

    fn open_inheritable_nul() -> io::Result<OwnedHandle> {
        let nul: [u16; 8] = [
            u16::from(b'\\'),
            u16::from(b'\\'),
            u16::from(b'.'),
            u16::from(b'\\'),
            u16::from(b'N'),
            u16::from(b'U'),
            u16::from(b'L'),
            0,
        ];
        let sa = SecurityAttributes {
            n_length: u32::try_from(size_of::<SecurityAttributes>()).unwrap_or(0),
            lp_security_descriptor: null_mut(),
            b_inherit_handle: 1,
        };
        // SAFETY: `nul` is NUL-terminated UTF-16 and `sa` stays valid for the call.
        let raw = unsafe {
            CreateFileW(
                nul.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                &raw const sa,
                OPEN_EXISTING,
                0,
                null_mut(),
            )
        };
        if raw == ptr::without_provenance_mut(usize::MAX) || raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `CreateFileW` returned a fresh owned handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
    }

    fn dup_inheritable(file: &std::fs::File) -> io::Result<OwnedHandle> {
        let mut out = null_mut();
        // SAFETY: `file` owns a valid handle and `GetCurrentProcess` returns the pseudo-handle.
        let ok = unsafe {
            let cur = GetCurrentProcess();
            DuplicateHandle(
                cur,
                file.as_raw_handle(),
                cur,
                &raw mut out,
                0,
                1,
                DUPLICATE_SAME_ACCESS,
            )
        };
        if ok == 0 || out.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `DuplicateHandle` returned a fresh owned handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(out) })
    }

    pub(super) fn append_win_arg(
        cmd: &mut Vec<u16>,
        arg: &OsStr,
        force_quote: bool,
    ) -> io::Result<()> {
        let units: Vec<u16> = arg.encode_wide().collect();
        if units.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "embedded NUL in command argument",
            ));
        }
        let quote = force_quote
            || units.is_empty()
            || units
                .iter()
                .any(|&u| u == u16::from(b' ') || u == u16::from(b'\t') || u == u16::from(b'"'));
        if quote {
            cmd.push(u16::from(b'"'));
        }
        let mut backslashes = 0usize;
        for &u in &units {
            if u == u16::from(b'\\') {
                backslashes += 1;
            } else if u == u16::from(b'"') {
                cmd.extend(std::iter::repeat_n(u16::from(b'\\'), backslashes * 2 + 1));
                backslashes = 0;
                cmd.push(u);
            } else {
                cmd.extend(std::iter::repeat_n(u16::from(b'\\'), backslashes));
                backslashes = 0;
                cmd.push(u);
            }
        }
        if quote {
            cmd.extend(std::iter::repeat_n(u16::from(b'\\'), backslashes * 2));
            cmd.push(u16::from(b'"'));
        } else {
            cmd.extend(std::iter::repeat_n(u16::from(b'\\'), backslashes));
        }
        Ok(())
    }

    fn build_command_line(bin: &Path, argv: &[OsString]) -> io::Result<Vec<u16>> {
        let mut cmd = Vec::new();
        append_win_arg(&mut cmd, bin.as_os_str(), true)?;
        for arg in argv {
            cmd.push(u16::from(b' '));
            append_win_arg(&mut cmd, arg.as_os_str(), false)?;
        }
        cmd.push(0);
        Ok(cmd)
    }

    pub(super) fn app_name_wide(bin: &Path) -> io::Result<Option<Vec<u16>>> {
        let raw: Vec<u16> = bin.as_os_str().encode_wide().collect();
        if raw.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "embedded NUL in executable path",
            ));
        }
        let has_path_syntax = raw
            .iter()
            .any(|&u| u == u16::from(b'\\') || u == u16::from(b'/') || u == u16::from(b':'));
        if !has_path_syntax {
            if raw.contains(&u16::from(b'"')) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "embedded quote in executable name",
                ));
            }
            return Ok(None);
        }
        if bin.is_file() {
            let mut out = raw;
            out.push(0);
            return Ok(Some(out));
        }
        let mut exe_os = bin.as_os_str().to_os_string();
        exe_os.push(".exe");
        if Path::new(&exe_os).is_file() {
            let mut out: Vec<u16> = exe_os.encode_wide().collect();
            out.push(0);
            return Ok(Some(out));
        }
        if bin.extension().is_some() {
            let mut out = raw;
            out.push(0);
            return Ok(Some(out));
        }
        if raw.contains(&u16::from(b'"')) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "embedded quote in executable path",
            ));
        }
        Ok(None)
    }

    pub(super) fn launch_detached_suspended(
        bin: &Path,
        argv: &[OsString],
        paths: &Paths,
    ) -> Result<SpawnedChild, SpawnError> {
        let err_with_bin = |source| SpawnError::Launch {
            bin: bin.to_owned(),
            source,
        };
        let path_free_err = |source| SpawnError::Launch {
            bin: PathBuf::from(FLEETD_BIN_NAME),
            source,
        };
        let app_w = app_name_wide(bin).map_err(err_with_bin)?;
        let mut cmd_w = build_command_line(bin, argv).map_err(err_with_bin)?;
        let nul = open_inheritable_nul().map_err(err_with_bin)?;
        let stderr_dup = open_stderr(paths)
            .ok()
            .and_then(|file| dup_inheritable(&file).ok());
        let mut handles = vec![nul.as_raw_handle()];
        let h_err = if let Some(ref err_h) = stderr_dup {
            handles.push(err_h.as_raw_handle());
            err_h.as_raw_handle()
        } else {
            nul.as_raw_handle()
        };
        let mut attr_list = AttrList::with_handles(&handles).map_err(err_with_bin)?;
        // SAFETY: Zero-initializing `STARTUPINFOEXW` and `PROCESS_INFORMATION` POD structs.
        let (mut si, mut pi): (StartupInfoExW, ProcessInformation) =
            unsafe { (std::mem::zeroed(), std::mem::zeroed()) };
        si.startup_info.cb = u32::try_from(size_of::<StartupInfoExW>()).unwrap_or(0);
        si.startup_info.dw_flags = STARTF_USESTDHANDLES;
        si.startup_info.h_std_input = nul.as_raw_handle();
        si.startup_info.h_std_output = nul.as_raw_handle();
        si.startup_info.h_std_error = h_err;
        si.lp_attribute_list = attr_list.as_mut_ptr();

        let flags = CREATE_NO_WINDOW
            | CREATE_NEW_PROCESS_GROUP
            | CREATE_BREAKAWAY_FROM_JOB
            | CREATE_SUSPENDED
            | EXTENDED_STARTUPINFO_PRESENT;
        let app_ptr = app_w.as_ref().map_or(null(), Vec::as_ptr);
        // SAFETY: `app_ptr`, `cmd_w`, `si`, `attr_list`, and `handles` remain valid across the call.
        let created = unsafe {
            CreateProcessW(
                app_ptr,
                cmd_w.as_mut_ptr(),
                null(),
                null(),
                1,
                flags,
                null(),
                null(),
                &raw const si,
                &raw mut pi,
            )
        };
        drop(attr_list);
        drop(stderr_dup);
        drop(nul);
        if created == 0 {
            let source = io::Error::last_os_error();
            if source.raw_os_error() == Some(5) && current_process_in_job() {
                return Err(path_free_err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "detached launch with CREATE_BREAKAWAY_FROM_JOB failed \
                         (the current job object may forbid breakaway): {source}"
                    ),
                )));
            }
            return Err(err_with_bin(source));
        }
        // SAFETY: `CreateProcessW` succeeded and returned owned process and thread handles.
        let (proc_h, thread_h) = unsafe {
            (
                OwnedHandle::from_raw_handle(pi.h_process),
                OwnedHandle::from_raw_handle(pi.h_thread),
            )
        };
        match process_in_any_job(&proc_h) {
            Ok(false) => {}
            Ok(true) => {
                terminate_and_reap(&proc_h);
                drop(thread_h);
                drop(proc_h);
                return Err(path_free_err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "detached process remained inside a Windows job object",
                )));
            }
            Err(source) => {
                terminate_and_reap(&proc_h);
                drop(thread_h);
                drop(proc_h);
                return Err(path_free_err(source));
            }
        }
        // SAFETY: `thread_h` owns the suspended primary thread of the newly created process.
        if unsafe { ResumeThread(thread_h.as_raw_handle()) } == u32::MAX {
            let source = io::Error::last_os_error();
            terminate_and_reap(&proc_h);
            drop(thread_h);
            drop(proc_h);
            return Err(path_free_err(source));
        }
        drop(thread_h);
        Ok(SpawnedChild::Detached {
            process: proc_h,
            #[cfg(test)]
            pid: pi.dw_process_id,
        })
    }
}

#[cfg(windows)]
fn launch(
    bin: &Path,
    paths: &Paths,
    args: &[OsString],
    detach: bool,
) -> Result<SpawnedChild, SpawnError> {
    use std::os::windows::process::CommandExt as _;
    const BASE: u32 = 0x0800_0200; // CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP
    if detach {
        let mut argv = Vec::with_capacity(args.len() + 3);
        argv.push(OsString::from("--home"));
        argv.push(paths.home.as_os_str().to_os_string());
        argv.extend(args.iter().cloned());
        argv.push(OsString::from("--detach"));
        return win_launch::launch_detached_suspended(bin, &argv, paths);
    }
    let stderr = open_stderr(paths).map_or_else(|_| Stdio::null(), Stdio::from);
    let mut cmd = Command::new(bin);
    cmd.arg("--home").arg(&paths.home).args(args);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr);
    cmd.creation_flags(BASE)
        .spawn()
        .map(SpawnedChild::Std)
        .map_err(|source| SpawnError::Launch {
            bin: bin.to_owned(),
            source,
        })
}

#[cfg(not(windows))]
fn launch(
    bin: &Path,
    paths: &Paths,
    args: &[OsString],
    detach: bool,
) -> Result<SpawnedChild, SpawnError> {
    let launch_err = |source| SpawnError::Launch {
        bin: bin.to_owned(),
        source,
    };
    let stderr = open_stderr(paths).map_or_else(|_| Stdio::null(), Stdio::from);
    let mut command = Command::new(bin);
    command.arg("--home").arg(&paths.home).args(args);
    if detach {
        command.arg("--detach");
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr)
        // No process group of its own here: with `--detach`, fleetd calls
        // `setsid()` first thing (which a group leader cannot), and so leads a
        // new session and group; Ctrl-C in the caller's terminal does not
        // reach it, and its children share its session id (the caller check,
        // ARCHITECTURE §4 "Callers"). Without it (a daemon an agent starts), it
        // stays in the caller's session on purpose.
        .spawn()
        .map(SpawnedChild)
        .map_err(launch_err)
}

/// Waits for the child on a helper thread so that a daemon exiting while
/// this (long-lived) process still runs does not linger as a zombie.
fn reap(child: SpawnedChild) {
    let _ = std::thread::Builder::new()
        .name("fleetd-reaper".into())
        .spawn(move || {
            child.wait();
        });
}

pub(crate) async fn connect_or_spawn(
    connector: &Connector,
    spawn: &SpawnOptions,
) -> Result<Client> {
    let mut tail_loaded = false;
    let mut result = connect_or_spawn_inner(connector, spawn, &mut tail_loaded).await;
    if !tail_loaded && let Err(ClientError::Spawn(SpawnError::Timeout { log, .. })) = &mut result {
        *log = read_tail_async(stderr_path(connector.paths())).await;
    }
    result
}

async fn connect_or_spawn_inner(
    connector: &Connector,
    spawn: &SpawnOptions,
    tail_loaded: &mut bool,
) -> Result<Client> {
    let paths = connector.paths();
    let deadline = Instant::now() + spawn.timeout;
    let timeout_error = || {
        ClientError::Spawn(SpawnError::Timeout {
            after: spawn.timeout,
            log: String::new(),
        })
    };
    #[cfg(windows)]
    let mut retry_delay = POLL_START;
    #[cfg_attr(
        not(windows),
        expect(clippy::never_loop, reason = "Windows retries stale discovery")
    )]
    loop {
        match tokio::time::timeout_at(deadline, connector.connect()).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(ClientError::NotRunning(path))) if connector.is_session_home() => {
                return Err(ClientError::NotRunningForSessionHome(path));
            }
            Ok(Err(error)) if error.is_not_running() => break,
            #[cfg(windows)]
            Ok(Err(ClientError::Io { source, .. }))
                if source.kind() == io::ErrorKind::ConnectionAborted =>
            {
                if Instant::now() >= deadline {
                    return Err(timeout_error());
                }
                tokio::time::sleep_until((Instant::now() + retry_delay).min(deadline)).await;
                retry_delay = (retry_delay * 3 / 2).min(POLL_MAX);
            }
            Ok(Err(error)) => return Err(error),
        }
    }

    // Serialize spawners; whoever waits keeps an eye out for the daemon.
    let mut delay = POLL_START;
    let lock = loop {
        if let Some(lock) = SpawnLock::try_acquire(paths)? {
            break lock;
        }
        match tokio::time::timeout_at(deadline, connector.connect()).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) if error.is_retryable_connect() => {}
            Ok(Err(error)) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        tokio::time::sleep_until((Instant::now() + delay).min(deadline)).await;
        delay = (delay * 3 / 2).min(POLL_MAX);
    };

    // The previous holder may have finished the job.
    match tokio::time::timeout_at(deadline, connector.connect()).await {
        Err(_) => return Err(timeout_error()),
        Ok(Ok(client)) => return Ok(client),
        Ok(Err(error)) if error.is_retryable_connect() => {}
        Ok(Err(error)) => return Err(error),
    }
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }

    // Keep ownership of any launched child until the attempt ends. None
    // means we still have our one launch available when the old owner exits.
    let mut child = None;
    let mut result = wait_for_daemon(connector, &mut child, spawn, deadline).await;
    if let Err(ClientError::Spawn(SpawnError::Timeout { log, .. })) = &mut result {
        *log = read_tail_async(stderr_path(paths)).await;
        *tail_loaded = true;
    }
    drop(lock);
    if result.is_ok() {
        // Startup chatter is not interesting once we are up.
        let _ = truncate_stderr(paths);
    }
    if let Some(child) = child {
        reap(child);
    }
    result
}

async fn wait_for_daemon(
    connector: &Connector,
    child: &mut Option<SpawnedChild>,
    spawn: &SpawnOptions,
    deadline: Instant,
) -> Result<Client> {
    let timeout_error = || {
        ClientError::Spawn(SpawnError::Timeout {
            after: spawn.timeout,
            log: String::new(),
        })
    };
    let mut delay = POLL_START;
    let mut exited: Option<(ExitStatus, Instant)> = None;
    let mut lost_start_race = false;
    loop {
        match tokio::time::timeout_at(deadline, connector.connect()).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) if error.is_retryable_connect() => {}
            Ok(Err(error)) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        // A shutdown, failed migration or crash can release the lock without
        // ever publishing a socket. We hold spawn.lock and may launch once;
        // retaining Some even after exit prevents any second launch.
        if child.is_none() && !connector.paths().daemon_is_locked()? {
            let bin = resolve_fleetd(spawn.fleetd_bin.as_deref())?;
            tracing::info!(bin = %bin.display(), home = %connector.paths().home.display(), "starting fleetd");
            let detach = crate::client::detach_spawned_daemon(connector.options());
            *child = Some(launch(&bin, connector.paths(), &spawn.args, detach)?);
        }
        if exited.is_none()
            && let Some(child) = child.as_mut()
            && let Ok(Some(status)) = child.try_wait()
        {
            // Backstop for a direct fleetd racing our lock probe. Once it
            // reported AlreadyRunning, wait while the winner owns the lock,
            // including during a long pre-migration backup.
            lost_start_race = connector.paths().daemon_is_locked()?
                || read_tail_async(stderr_path(connector.paths()))
                    .await
                    .contains("another fleetd is already running");
            exited = Some((status, Instant::now()));
        }
        if lost_start_race && !connector.paths().daemon_is_locked()? {
            // Our single launch is spent and the winner is gone. Release
            // spawn.lock via the caller so another attempt can recover.
            return Err(ClientError::NotRunning(connector.paths().socket.clone()));
        }
        // Our daemon died, but a rival may be coming up: allow it a moment,
        // then report what ours said.
        if let Some((status, at)) = exited
            && !lost_start_race
            && at.elapsed() >= EXIT_GRACE
        {
            return Err(ClientError::Spawn(SpawnError::Exited {
                status,
                log: read_tail_async(stderr_path(connector.paths())).await,
            }));
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        tokio::time::sleep_until((Instant::now() + delay).min(deadline)).await;
        delay = (delay * 3 / 2).min(POLL_MAX);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch_exe(path: &Path) {
        std::fs::write(path, b"#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    #[cfg(windows)]
    const EXPECTED_BIN: &str = "fleetd.exe";
    #[cfg(not(windows))]
    const EXPECTED_BIN: &str = "fleetd";

    #[test]
    fn explicit_beats_env_beats_sibling_beats_path() {
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        let path_dir = dir.path().join("pathdir");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::create_dir_all(&path_dir).unwrap();
        touch_exe(&bin_dir.join(EXPECTED_BIN));
        touch_exe(&path_dir.join(EXPECTED_BIN));
        let exe = bin_dir.join("fleet");

        let explicit = Path::new("/x/explicit");
        let got = resolve_from(
            Some(explicit),
            Some("/x/env".into()),
            Some(&exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, explicit);

        let got = resolve_from(
            None,
            Some("/x/env".into()),
            Some(&exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, Path::new("/x/env"));

        let got = resolve_from(
            None,
            None,
            Some(&exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, bin_dir.join(EXPECTED_BIN));

        let other_exe = dir.path().join("elsewhere").join("fleet");
        let got = resolve_from(
            None,
            None,
            Some(&other_exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, path_dir.join(EXPECTED_BIN));
    }

    #[test]
    fn cargo_deps_dir_looks_one_level_up() {
        let dir = tempfile::tempdir().unwrap();
        let deps = dir.path().join("deps");
        std::fs::create_dir_all(&deps).unwrap();
        touch_exe(&dir.path().join(EXPECTED_BIN));
        let got = resolve_from(None, None, Some(&deps.join("test-abc")), None).unwrap();
        assert_eq!(got, dir.path().join(EXPECTED_BIN));
    }

    #[test]
    fn missing_binary_lists_what_was_tried() {
        let dir = tempfile::tempdir().unwrap();
        let err = resolve_from(None, None, Some(&dir.path().join("fleet")), None).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("FLEETD_BIN"), "{text}");
        assert!(text.contains("PATH"), "{text}");
    }

    #[cfg(unix)]
    #[test]
    fn non_executable_files_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("fleetd"), b"").unwrap();
        let err = resolve_from(None, None, Some(&dir.path().join("fleet")), None).unwrap_err();
        assert!(matches!(err, SpawnError::NotFound { .. }));
    }

    #[test]
    fn spawn_lock_is_exclusive_and_released_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let paths = Paths::new(dir.path().join("home"));
        #[cfg(not(windows))]
        let paths = Paths::new(dir.path());
        let first = SpawnLock::try_acquire(&paths).unwrap().expect("first lock");
        assert!(SpawnLock::try_acquire(&paths).unwrap().is_none());
        drop(first);
        assert!(SpawnLock::try_acquire(&paths).unwrap().is_some());

        #[cfg(windows)]
        {
            use std::io::Write as _;

            struct BarrierGuard<'a>(&'a std::sync::Barrier);
            impl Drop for BarrierGuard<'_> {
                fn drop(&mut self) {
                    self.0.wait();
                }
            }

            let pd = io::ErrorKind::PermissionDenied;
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();

            // A plain user-created home is tightened and accepted.
            let plain = Paths::new(dir.path().join("plain-home"));
            std::fs::create_dir(&plain.home).unwrap();
            drop(SpawnLock::try_acquire(&plain).unwrap().expect("plain lock"));
            fleet_core::win_ipc_acl::verify_private_handle(
                &fleet_core::win_fs::open_dir_walk_no_follow(&plain.home).unwrap(),
                true,
            )
            .unwrap();

            // Configured homes with `.` and `..` segments acquire the spawn lock cleanly.
            let dotted = Paths::new(dir.path().join(".").join("sub").join("..").join("dot-home"));
            drop(
                SpawnLock::try_acquire(&dotted)
                    .unwrap()
                    .expect("dotted home lock"),
            );

            // Parallel first-time spawn lock acquisition produces one holder and zero errors.
            let parallel_paths = std::sync::Arc::new(Paths::new(dir.path().join("parallel-home")));
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
            let mut workers = Vec::new();
            for _ in 0..8 {
                let p = std::sync::Arc::clone(&parallel_paths);
                let b = std::sync::Arc::clone(&barrier);
                workers.push(std::thread::spawn(move || {
                    b.wait();
                    let mut held: Option<SpawnLock> = None;
                    let release = BarrierGuard(&b);
                    let res = match SpawnLock::try_acquire(&p) {
                        Ok(Some(lock)) => {
                            held = Some(lock);
                            Ok(true)
                        }
                        Ok(None) => Ok(false),
                        Err(err) => Err(format!("spawn lock error: {err}")),
                    };
                    drop(release);
                    drop(held);
                    res
                }));
            }
            let outcomes: Vec<Result<bool, String>> =
                workers.into_iter().map(|h| h.join().unwrap()).collect();
            for outcome in &outcomes {
                assert!(outcome.is_ok(), "worker failed: {outcome:?}");
            }
            let acquired = outcomes
                .into_iter()
                .filter(|outcome| matches!(outcome, Ok(true)))
                .count();
            assert_eq!(acquired, 1);

            // A home with an untrusted write ACE is refused without creating run_dir or lock.
            let bad = Paths::new(dir.path().join("unsafe-home"));
            let sid = fleet_core::win_ipc_acl::current_user_sid_string().unwrap();
            let sd = fleet_core::win_ipc_acl::OwnerOnlySd::from_dacl_body(&format!(
                "(A;OICI;FA;;;{sid})(A;OICI;FW;;;WD)"
            ))
            .unwrap();
            let (parent, leaf) =
                fleet_core::win_fs::open_parent_and_leaf_no_follow(&bad.home).unwrap();
            // SAFETY: `sd.raw_descriptor()` is a valid self-relative SD alive for the call.
            let bad_dir = unsafe {
                fleet_core::win_fs::open_child_no_follow_sd(
                    parent.dir(),
                    &leaf,
                    fleet_core::win_fs::DIR_READ_ACCESS | fleet_core::win_fs::DELETE,
                    fleet_core::win_fs::SHARE_ALL,
                    fleet_core::win_fs::ChildDisposition::CreateNew,
                    fleet_core::win_fs::ChildKind::Directory,
                    sd.raw_descriptor(),
                )
            }
            .unwrap();
            drop((bad_dir, parent));
            let err = SpawnLock::try_acquire(&bad).unwrap_err();
            assert!(matches!(err, SpawnError::Lock { ref source, .. } if source.kind() == pd));
            assert!(!bad.run_dir.exists() && !bad.spawn_lock.exists());

            // Append-only stderr writes at offset 0 after truncation with zero NUL padding.
            let mut stderr = open_stderr(&paths).unwrap();
            stderr.write_all(b"before\n").unwrap();
            truncate_stderr(&paths).unwrap();
            stderr.write_all(b"after\n").unwrap();
            drop(stderr);
            let sp = stderr_path(&paths);
            assert_eq!(std::fs::read(&sp).unwrap(), b"after\n");
            assert_eq!(read_tail(&sp), "after\n");

            // `read_tail` returns empty string on hard-linked, weak-DACL, and junction paths.
            let hl = paths.run_dir.join("stderr.hl");
            std::fs::hard_link(&sp, &hl).unwrap();
            assert_eq!(read_tail(&sp), "");
            assert_eq!(read_tail(&hl), "");
            std::fs::remove_file(&hl).unwrap();
            let weak_log = dir.path().join("weak.stderr");
            std::fs::write(&weak_log, b"untrusted").unwrap();
            assert_eq!(read_tail(&weak_log), "");
            let junc = dir.path().join("junc-run");
            create_test_junction(&junc, &paths.run_dir);
            assert_eq!(read_tail(&junc.join("fleetd.stderr")), "");
            let _ = std::fs::remove_dir(&junc);

            let chk = |p| {
                assert_eq!(open_stderr(p).unwrap_err().kind(), pd);
                assert_eq!(truncate_stderr(p).unwrap_err().kind(), pd);
            };
            let victim = dir.path().join("victim.txt");
            std::fs::write(&victim, b"keep").unwrap();
            std::fs::remove_file(&sp).unwrap();
            if std::os::windows::fs::symlink_file(&victim, &sp).is_ok() {
                chk(&paths);
                assert_eq!(std::fs::read(&victim).unwrap(), b"keep");
                std::fs::remove_file(&sp).unwrap();
            }
            std::fs::create_dir(&sp).unwrap();
            chk(&paths);
            std::fs::create_dir_all(&bad.run_dir).unwrap();
            let bsp = stderr_path(&bad);
            std::fs::write(&bsp, b"keep").unwrap();
            chk(&bad);
            assert_eq!(std::fs::read(&bsp).unwrap(), b"keep");
        }
    }

    #[cfg(windows)]
    fn create_test_junction(junc: &Path, target: &Path) {
        use std::ffi::c_void;
        use std::fs::OpenOptions;
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::os::windows::io::AsRawHandle as _;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn DeviceIoControl(
                h: *mut c_void,
                code: u32,
                ib: *const u8,
                il: u32,
                ob: *mut c_void,
                ol: u32,
                br: *mut u32,
                ov: *mut c_void,
            ) -> i32;
        }

        std::fs::create_dir(junc).unwrap();
        let fh = OpenOptions::new()
            .write(true)
            .custom_flags(0x0220_0000)
            .open(junc)
            .unwrap();
        let canon = std::fs::canonicalize(target).unwrap();
        let raw = canon.to_string_lossy();
        let tr = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        let enc16 = |s: &str| s.encode_utf16().collect::<Vec<u16>>();
        let (sub, prt) = (enc16(&format!(r"\??\{tr}")), enc16(tr));
        let b2 = |v: &[u16]| u16::try_from(v.len() * 2).unwrap_or(0);
        let (sb, pb) = (b2(&sub), b2(&prt));
        let mut hdr = vec![0x0003u16, 0xA000, 12 + sb + pb, 0, 0, sb, sb + 2, pb];
        hdr.extend(sub.into_iter().chain([0]).chain(prt).chain([0]));
        let buf: Vec<u8> = hdr.into_iter().flat_map(u16::to_le_bytes).collect();
        let (rh, bp, z) = (fh.as_raw_handle(), buf.as_ptr(), std::ptr::null_mut());
        let (len, mut ret) = (u32::try_from(buf.len()).unwrap_or(0), 0u32);
        // SAFETY: `rh` is an open empty dir handle and `bp` holds `IO_REPARSE_TAG_MOUNT_POINT`.
        let ok = unsafe { DeviceIoControl(rh, 0x0009_00A4, bp, len, z, 0, &raw mut ret, z) };
        assert_ne!(ok, 0);
    }

    #[cfg(windows)]
    fn create_test_job(allow_breakaway: bool) -> std::os::windows::io::OwnedHandle {
        use std::ffi::c_void;
        use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};

        #[repr(C)]
        struct BasicLimit {
            per_process_user_time_limit: i64,
            per_job_user_time_limit: i64,
            limit_flags: u32,
            minimum_working_set_size: usize,
            maximum_working_set_size: usize,
            active_process_limit: u32,
            affinity: usize,
            priority_class: u32,
            scheduling_class: u32,
        }
        #[repr(C)]
        struct IoCounters {
            read_op: u64,
            write_op: u64,
            other_op: u64,
            read_tx: u64,
            write_tx: u64,
            other_tx: u64,
        }
        #[repr(C)]
        struct ExtendedLimit {
            basic: BasicLimit,
            io_info: IoCounters,
            process_memory_limit: usize,
            job_memory_limit: usize,
            peak_process_memory_used: usize,
            peak_job_memory_used: usize,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateJobObjectW(sa: *const c_void, name: *const u16) -> *mut c_void;
            fn SetInformationJobObject(
                job: *mut c_void,
                class: u32,
                info: *const c_void,
                len: u32,
            ) -> i32;
        }
        const JOB_OBJECT_LIMIT_BREAKAWAY_OK: u32 = 0x0000_0800;
        const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
        const EXTENDED_LIMIT_CLASS: u32 = 9;

        // SAFETY: Creating an unnamed local job object and setting extended limit flags.
        unsafe {
            let raw = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            assert!(!raw.is_null(), "CreateJobObjectW failed");
            let job = OwnedHandle::from_raw_handle(raw);
            let mut info: ExtendedLimit = std::mem::zeroed();
            info.basic.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                | if allow_breakaway {
                    JOB_OBJECT_LIMIT_BREAKAWAY_OK
                } else {
                    0
                };
            let len = u32::try_from(std::mem::size_of::<ExtendedLimit>()).unwrap();
            assert_ne!(
                SetInformationJobObject(
                    job.as_raw_handle(),
                    EXTENDED_LIMIT_CLASS,
                    (&raw const info).cast(),
                    len,
                ),
                0,
                "SetInformationJobObject failed: {}",
                io::Error::last_os_error()
            );
            job
        }
    }

    #[cfg(windows)]
    fn assign_to_test_job(job: &std::os::windows::io::OwnedHandle, proc_h: *mut std::ffi::c_void) {
        use std::os::windows::io::AsRawHandle as _;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn AssignProcessToJobObject(
                job: *mut std::ffi::c_void,
                proc_h: *mut std::ffi::c_void,
            ) -> i32;
        }
        // SAFETY: Both `job` and `proc_h` are valid handles.
        let ok = unsafe { AssignProcessToJobObject(job.as_raw_handle(), proc_h) };
        assert_ne!(
            ok,
            0,
            "AssignProcessToJobObject failed: {}",
            io::Error::last_os_error()
        );
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "child subprocess invoked by windows_detached_launch_enforces_job_breakaway"]
    fn windows_detached_launch_child_marker() {
        let Some(ran) = std::env::var_os("FLEET_TEST_RAN") else {
            return;
        };
        let _ = std::fs::write(ran, b"ran");
        if let Some(stop) = std::env::var_os("FLEET_TEST_STOP") {
            let stop = PathBuf::from(stop);
            for _ in 0..750 {
                if stop.exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "helper subprocess invoked by windows_detached_launch_enforces_job_breakaway"]
    fn windows_detached_launch_job_helper() {
        use std::io::{Read as _, Write as _};
        use windows_sys::Win32::System::Threading::GetCurrentProcess;

        if std::env::var_os("FLEET_TEST_JOB_ROLE").as_deref()
            != Some(std::ffi::OsStr::new("launcher"))
        {
            return;
        }
        let home = PathBuf::from(std::env::var_os("FLEET_TEST_JOB_HOME").unwrap());
        let bin = PathBuf::from(std::env::var_os("FLEET_TEST_JOB_BIN").unwrap());
        let expect = std::env::var("FLEET_TEST_JOB_EXPECT").unwrap();
        let paths = Paths::new(home);
        let child_argv: Vec<OsString> = [
            "--exact",
            "spawn::tests::windows_detached_launch_child_marker",
            "--ignored",
            "--nocapture",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();

        // Wait until the parent assigns this process to the test job object.
        let mut gate = [0u8; 1];
        io::stdin().read_exact(&mut gate).unwrap();

        let _inner_job = if expect == "nested" {
            let inner = create_test_job(true);
            // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle.
            assign_to_test_job(&inner, unsafe { GetCurrentProcess().cast() });
            Some(inner)
        } else {
            None
        };

        let assert_path_free = |err: SpawnError, needle: &str| {
            let rendered = err.to_string();
            let bin_dir = bin.parent().unwrap().to_string_lossy();
            assert!(
                !rendered.contains(bin_dir.as_ref()),
                "error included binary path: {rendered}"
            );
            let SpawnError::Launch {
                bin: err_bin,
                source,
            } = err
            else {
                panic!("unexpected error variant: {err}");
            };
            assert_eq!(err_bin, Path::new(FLEETD_BIN_NAME));
            assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
            assert!(
                source.to_string().contains(needle),
                "unexpected error: {source}"
            );
        };

        let mut out = io::stdout().lock();
        match expect.as_str() {
            "ok" => {
                let child = win_launch::launch_detached_suspended(&bin, &child_argv, &paths)
                    .expect("detached launch in breakaway-ok job");
                writeln!(out, "FLEET_JOB_RESULT:OK:{}", child.id()).unwrap();
                out.flush().unwrap();
                // Stay alive inside the job until the parent closes the job handle.
                let mut hold = [0u8; 1];
                let _ = io::stdin().read(&mut hold);
            }
            "deny" => {
                let err = launch(&bin, &paths, &[], true).unwrap_err();
                assert_path_free(err, "breakaway");
                writeln!(out, "FLEET_JOB_RESULT:DENY").unwrap();
                out.flush().unwrap();
            }
            "nested" => {
                let err1 =
                    win_launch::launch_detached_suspended(&bin, &child_argv, &paths).unwrap_err();
                assert_path_free(err1, "job object");
                let err2 = launch(&bin, &paths, &[], true).unwrap_err();
                assert_path_free(err2, "job object");
                writeln!(out, "FLEET_JOB_RESULT:NESTED_DENY").unwrap();
                out.flush().unwrap();
            }
            other => panic!("unknown expect mode: {other}"),
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_detached_launch_enforces_job_breakaway() {
        use std::ffi::{OsStr, c_void};
        use std::io::{BufRead as _, BufReader, Write as _};
        use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
        use std::os::windows::process::CommandExt as _;
        use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
        use windows_sys::Win32::System::Threading::{OpenProcess, WaitForSingleObject};

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn IsProcessInJob(proc_h: *mut c_void, job: *mut c_void, res: *mut i32) -> i32;
            fn TerminateProcess(proc_h: *mut c_void, exit_code: u32) -> i32;
        }
        struct TerminateOnDrop(OwnedHandle, PathBuf);
        impl Drop for TerminateOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::write(&self.1, b"stop");
                // SAFETY: `self.0` owns a process handle with `PROCESS_TERMINATE`.
                unsafe {
                    let _ = TerminateProcess(self.0.as_raw_handle(), 1);
                }
            }
        }

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PROC_ACCESS: u32 = 0x0010_1001; // SYNCHRONIZE | QUERY_LIMITED | TERMINATE

        // Verify ABI struct sizes and command-line quoting rules.
        assert_eq!(std::mem::size_of::<win_launch::StartupInfoW>(), 104);
        assert_eq!(std::mem::size_of::<win_launch::StartupInfoExW>(), 112);
        let mut quoted = Vec::new();
        win_launch::append_win_arg(&mut quoted, OsStr::new(r#"a "b"\c\"#), false).unwrap();
        assert_eq!(String::from_utf16(&quoted).unwrap(), r#""a \"b\"\c\\""#);
        let mut nul_arg = Vec::new();
        assert_eq!(
            win_launch::append_win_arg(&mut nul_arg, OsStr::new("a\0b"), false)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );

        let dir = tempfile::tempdir().unwrap();
        let exe = std::env::current_exe().unwrap();

        // Verify `app_name_wide` resolution for bare names, `.exe` paths, and extensionless paths.
        let decode_wide = |w: Vec<u16>| {
            assert_eq!(w.last(), Some(&0));
            String::from_utf16(&w[..w.len() - 1]).unwrap()
        };
        assert!(
            win_launch::app_name_wide(Path::new("fleetd"))
                .unwrap()
                .is_none()
        );
        assert!(
            win_launch::app_name_wide(Path::new("fleetd.exe"))
                .unwrap()
                .is_none()
        );
        let with_exe = dir.path().join("fleetd.exe");
        std::fs::write(&with_exe, b"").unwrap();
        let no_exe = dir.path().join("fleetd");
        assert_eq!(
            decode_wide(win_launch::app_name_wide(&with_exe).unwrap().unwrap()),
            with_exe.to_string_lossy()
        );
        assert_eq!(
            decode_wide(win_launch::app_name_wide(&no_exe).unwrap().unwrap()),
            with_exe.to_string_lossy()
        );
        let dotted_exe = dir.path().join("fleetd.v2.exe");
        std::fs::write(&dotted_exe, b"").unwrap();
        let dotted_stem = dir.path().join("fleetd.v2");
        assert_eq!(
            decode_wide(win_launch::app_name_wide(&dotted_stem).unwrap().unwrap()),
            dotted_exe.to_string_lossy()
        );
        let raw_bin = dir.path().join("rawbin");
        std::fs::write(&raw_bin, b"").unwrap();
        assert_eq!(
            decode_wide(win_launch::app_name_wide(&raw_bin).unwrap().unwrap()),
            raw_bin.to_string_lossy()
        );
        let missing_exe = dir.path().join("missing.exe");
        assert_eq!(
            decode_wide(win_launch::app_name_wide(&missing_exe).unwrap().unwrap()),
            missing_exe.to_string_lossy()
        );
        assert!(
            win_launch::app_name_wide(&dir.path().join("missing"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            win_launch::app_name_wide(Path::new(r#"C:\bad"name"#))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            win_launch::app_name_wide(Path::new("bad\"name"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            win_launch::app_name_wide(Path::new("a\0b"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );

        let run_case = |mode: &str, outer_breakaway: bool| {
            let paths = Paths::new(dir.path().join(format!("home-{mode}")));
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
            let ran = dir.path().join(format!("ran-{mode}.txt"));
            let stop = dir.path().join(format!("stop-{mode}.txt"));

            let mut launcher = Command::new(&exe)
                .args([
                    "--exact",
                    "spawn::tests::windows_detached_launch_job_helper",
                    "--ignored",
                    "--nocapture",
                ])
                .env("FLEET_TEST_JOB_ROLE", "launcher")
                .env("FLEET_TEST_JOB_HOME", &paths.home)
                .env("FLEET_TEST_JOB_BIN", &exe)
                .env("FLEET_TEST_JOB_EXPECT", mode)
                .env("FLEET_TEST_RAN", &ran)
                .env("FLEET_TEST_STOP", &stop)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .unwrap();

            let job = create_test_job(outer_breakaway);
            assign_to_test_job(&job, launcher.as_raw_handle());

            let mut stdin = launcher.stdin.take().unwrap();
            stdin.write_all(b"g").unwrap();
            stdin.flush().unwrap();

            let mut reader = BufReader::new(launcher.stdout.take().unwrap());
            let result_line = loop {
                let mut line = String::new();
                let n = reader.read_line(&mut line).unwrap();
                assert!(n > 0, "helper exited before reporting result");
                if let Some(rest) = line.strip_prefix("FLEET_JOB_RESULT:") {
                    break rest.trim().to_owned();
                }
            };

            match mode {
                "ok" => {
                    let pid: u32 = result_line
                        .strip_prefix("OK:")
                        .unwrap_or_else(|| panic!("expected OK:<pid>, got {result_line}"))
                        .parse()
                        .unwrap();
                    // SAFETY: `pid` is the live child process returned by `launch_detached_suspended`.
                    let child_raw = unsafe { OpenProcess(PROC_ACCESS, 0, pid) };
                    assert!(!child_raw.is_null(), "OpenProcess({pid}) failed");
                    // SAFETY: `OpenProcess` succeeded and returned an owned process handle.
                    let child_guard = TerminateOnDrop(
                        unsafe { OwnedHandle::from_raw_handle(child_raw) },
                        stop.clone(),
                    );
                    let mut in_job = -1i32;
                    // SAFETY: `child_guard.0` is valid; null job checks any job membership.
                    let ok = unsafe {
                        IsProcessInJob(
                            child_guard.0.as_raw_handle(),
                            std::ptr::null_mut(),
                            &raw mut in_job,
                        )
                    };
                    assert_ne!(ok, 0);
                    assert_eq!(in_job, 0, "detached child must not belong to any job");

                    // Closing the job terminates `launcher` and the detached child stays running.
                    drop(job);
                    let _ = launcher.wait().unwrap();
                    drop(stdin);
                    // SAFETY: `child_guard.0` has `SYNCHRONIZE`.
                    let wait =
                        unsafe { WaitForSingleObject(child_guard.0.as_raw_handle().cast(), 100) };
                    assert_eq!(wait, WAIT_TIMEOUT, "detached child exited when job closed");

                    std::fs::write(&stop, b"stop").unwrap();
                    // SAFETY: `child_guard.0` has `SYNCHRONIZE`.
                    let done =
                        unsafe { WaitForSingleObject(child_guard.0.as_raw_handle().cast(), 5_000) };
                    assert_eq!(done, WAIT_OBJECT_0, "detached child did not exit cleanly");
                    assert!(ran.exists(), "detached child did not execute");
                }
                "deny" => {
                    assert_eq!(result_line, "DENY");
                    drop(stdin);
                    let status = launcher.wait().unwrap();
                    assert!(status.success(), "helper failed: {status}");
                    drop(job);
                    assert!(!ran.exists(), "child ran despite breakaway denial");
                }
                "nested" => {
                    assert_eq!(result_line, "NESTED_DENY");
                    drop(stdin);
                    let status = launcher.wait().unwrap();
                    assert!(status.success(), "helper failed: {status}");
                    drop(job);
                    assert!(
                        !ran.exists(),
                        "suspended child executed before nested job check terminated it"
                    );
                }
                other => panic!("unexpected mode: {other}"),
            }
        };

        // Direct non-breakaway job and nested outer-job containment fail closed.
        run_case("deny", false);
        run_case("nested", false);
        // Single-level breakaway survival runs when the test runner has no enclosing job.
        if !win_launch::current_process_in_job() {
            run_case("ok", true);
        }
    }
}
