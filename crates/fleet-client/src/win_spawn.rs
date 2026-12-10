//! Handle-isolated detached process launch on Windows.
//!
//! `std::process::Command::spawn()` sets `bInheritHandles = TRUE` without a
//! `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`, so a detached `fleetd` inherits the
//! caller's stdout/stderr pipes when `fleet` is invoked with captured stdio.
//! Parents reading those pipes then block until `fleetd` exits. Spawning via
//! `CreateProcessW` with `PROC_THREAD_ATTRIBUTE_HANDLE_LIST` limits inheritance
//! strictly to `fleetd`'s own `NUL` stdin/stdout and `fleetd.stderr` handle.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::mem::{size_of, size_of_val};
use std::os::windows::ffi::OsStrExt as _;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::os::windows::process::ExitStatusExt as _;
use std::path::{Component, Path, PathBuf};
use std::process::ExitStatus;
use std::ptr;

use windows_sys::Win32::Foundation::{
    ERROR_INSUFFICIENT_BUFFER, GENERIC_READ, GENERIC_WRITE, HANDLE, HANDLE_FLAG_INHERIT,
    INVALID_HANDLE_VALUE, SetHandleInformation, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
};
use windows_sys::Win32::System::Threading::{
    CreateProcessW, DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT,
    GetExitCodeProcess, INFINITE, InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST,
    PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROCESS_INFORMATION, STARTF_USESTDHANDLES, STARTUPINFOEXW,
    UpdateProcThreadAttribute, WaitForSingleObject,
};

/// Handle to a spawned Windows daemon process.
pub(crate) struct WinChild {
    process: OwnedHandle,
}

impl WinChild {
    pub(crate) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        // SAFETY: `self.process` is a valid process handle; timeout 0 polls without blocking.
        match unsafe { WaitForSingleObject(self.process.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => self.exit_status().map(Some),
            WAIT_TIMEOUT => Ok(None),
            _ => Err(io::Error::last_os_error()),
        }
    }

    pub(crate) fn wait(&mut self) -> io::Result<ExitStatus> {
        // SAFETY: `self.process` is a valid process handle.
        if unsafe { WaitForSingleObject(self.process.as_raw_handle(), INFINITE) } != WAIT_OBJECT_0 {
            return Err(io::Error::last_os_error());
        }
        self.exit_status()
    }

    fn exit_status(&self) -> io::Result<ExitStatus> {
        let mut code = 0u32;
        // SAFETY: `self.process` is a valid process handle and `code` is writable.
        if unsafe { GetExitCodeProcess(self.process.as_raw_handle(), &raw mut code) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(ExitStatus::from_raw(code))
    }
}

struct AttrList {
    _buf: Vec<usize>,
    ptr: LPPROC_THREAD_ATTRIBUTE_LIST,
}

impl AttrList {
    fn new(count: u32) -> io::Result<Self> {
        let mut size = 0usize;
        // SAFETY: Querying required buffer size by passing a null attribute list pointer.
        let ok =
            unsafe { InitializeProcThreadAttributeList(ptr::null_mut(), count, 0, &raw mut size) };
        if ok == 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER.cast_signed()) {
                return Err(err);
            }
        }
        if size == 0 {
            return Err(io::Error::other(
                "InitializeProcThreadAttributeList returned zero size",
            ));
        }
        let words = size.div_ceil(size_of::<usize>());
        let mut buf = vec![0usize; words];
        let ptr: LPPROC_THREAD_ATTRIBUTE_LIST = buf.as_mut_ptr().cast();
        // SAFETY: `buf` is pointer-aligned and at least `size` bytes long.
        if unsafe { InitializeProcThreadAttributeList(ptr, count, 0, &raw mut size) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { _buf: buf, ptr })
    }
}

impl Drop for AttrList {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was initialized by `InitializeProcThreadAttributeList`
        // and `_buf` remains alive until after `Drop::drop` returns.
        unsafe { DeleteProcThreadAttributeList(self.ptr) };
    }
}

fn open_inheritable_nul(access: u32) -> io::Result<OwnedHandle> {
    let nul: [u16; 4] = [u16::from(b'N'), u16::from(b'U'), u16::from(b'L'), 0];
    let sa = SECURITY_ATTRIBUTES {
        nLength: u32::try_from(size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(u32::MAX),
        lpSecurityDescriptor: ptr::null_mut(),
        bInheritHandle: 1,
    };
    // SAFETY: `nul` is NUL-terminated UTF-16 and `sa` is valid for the duration of the call.
    let raw = unsafe {
        CreateFileW(
            nul.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            &raw const sa,
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned kernel handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

fn encode_wide_no_nul(value: &OsStr) -> io::Result<Vec<u16>> {
    let mut wide: Vec<u16> = value.encode_wide().collect();
    if wide.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Windows command argument contains an embedded NUL",
        ));
    }
    wide.push(0);
    Ok(wide)
}

fn append_quoted_arg(out: &mut Vec<u16>, arg: &OsStr) -> io::Result<()> {
    let units: Vec<u16> = arg.encode_wide().collect();
    if units.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Windows command argument contains an embedded NUL",
        ));
    }
    let needs_quotes = units.is_empty()
        || units
            .iter()
            .any(|&u| u == u16::from(b' ') || u == u16::from(b'\t') || u == u16::from(b'"'));
    if !needs_quotes {
        out.extend_from_slice(&units);
        return Ok(());
    }
    out.push(u16::from(b'"'));
    let mut backslashes = 0usize;
    for unit in units {
        if unit == u16::from(b'\\') {
            backslashes += 1;
        } else if unit == u16::from(b'"') {
            for _ in 0..=(backslashes * 2) {
                out.push(u16::from(b'\\'));
            }
            out.push(u16::from(b'"'));
            backslashes = 0;
        } else {
            for _ in 0..backslashes {
                out.push(u16::from(b'\\'));
            }
            backslashes = 0;
            out.push(unit);
        }
    }
    for _ in 0..(backslashes * 2) {
        out.push(u16::from(b'\\'));
    }
    out.push(u16::from(b'"'));
    Ok(())
}

fn is_batch_shim(path: &Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("cmd") || ext.eq_ignore_ascii_case("bat"))
}

fn is_native_exe(path: &Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("exe") || ext.eq_ignore_ascii_case("com"))
}

fn is_bare_name(path: &Path) -> bool {
    let mut components = path.components();
    matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none()
}

fn append_extension(path: &Path, ext: &str) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(ext);
    PathBuf::from(os)
}

/// Resolves `bin` for `CreateProcessW`'s `lpApplicationName`.
///
/// `CreateProcessW` does not search `PATH` when `lpApplicationName` is
/// non-null, so bare single-component names are resolved against `path_env`
/// (probing verbatim native executables plus `.exe`/`.com` and rejecting
/// `.cmd`/`.bat` shims).
fn resolve_application(bin: &Path, path_env: Option<&OsStr>) -> io::Result<PathBuf> {
    if is_batch_shim(bin) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Windows daemon binary cannot be a .cmd or .bat shim",
        ));
    }
    if !is_bare_name(bin) {
        if bin.is_file() {
            return Ok(bin.to_path_buf());
        }
        if !is_native_exe(bin) {
            for ext in [".exe", ".com"] {
                let with_ext = append_extension(bin, ext);
                if with_ext.is_file() {
                    return Ok(with_ext);
                }
            }
        }
        return Ok(bin.to_path_buf());
    }

    let mut saw_batch_shim = false;
    if let Some(path_env) = path_env {
        for dir in std::env::split_paths(path_env) {
            if dir.as_os_str().is_empty() {
                continue;
            }
            let candidate = dir.join(bin);
            if is_native_exe(&candidate) {
                if candidate.is_file() {
                    return Ok(candidate);
                }
                continue;
            }
            for ext in [".exe", ".com"] {
                let with_ext = append_extension(&candidate, ext);
                if with_ext.is_file() {
                    return Ok(with_ext);
                }
            }
            if [".cmd", ".bat"]
                .iter()
                .any(|ext| append_extension(&candidate, ext).is_file())
            {
                saw_batch_shim = true;
            }
        }
    }
    if saw_batch_shim {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Windows daemon binary cannot be a .cmd or .bat shim",
        ));
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "Windows daemon binary `{}` not found on PATH",
            bin.display()
        ),
    ))
}

/// Spawns `bin` with `args`, `stdin`/`stdout` on `NUL`, `stderr` on `stderr`
/// (or `NUL` if `None`), and a `PROC_THREAD_ATTRIBUTE_HANDLE_LIST` that blocks
/// inheritance of every other handle in the calling process.
pub(crate) fn spawn_no_inherit(
    bin: &Path,
    args: &[OsString],
    stderr: Option<File>,
    creation_flags: u32,
) -> io::Result<WinChild> {
    let resolved = resolve_application(bin, std::env::var_os("PATH").as_deref())?;
    let app_name = encode_wide_no_nul(resolved.as_os_str())?;
    let mut cmdline = Vec::new();
    append_quoted_arg(&mut cmdline, bin.as_os_str())?;
    for arg in args {
        cmdline.push(u16::from(b' '));
        append_quoted_arg(&mut cmdline, arg.as_os_str())?;
    }
    cmdline.push(0);

    // Allocate the attribute list before creating or marking any inheritable
    // handles to keep the `HANDLE_FLAG_INHERIT` window as narrow as possible.
    let attr_list = AttrList::new(1)?;

    let stdin_nul = open_inheritable_nul(GENERIC_READ)?;
    let stdout_nul = open_inheritable_nul(GENERIC_WRITE)?;
    let stderr_handle: OwnedHandle = match stderr {
        Some(file) => {
            // SAFETY: `file` is a freshly opened, caller-owned stderr log file handle.
            if unsafe {
                SetHandleInformation(
                    file.as_raw_handle(),
                    HANDLE_FLAG_INHERIT,
                    HANDLE_FLAG_INHERIT,
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            file.into()
        }
        None => open_inheritable_nul(GENERIC_WRITE)?,
    };

    let mut handles: [HANDLE; 3] = [
        stdin_nul.as_raw_handle(),
        stdout_nul.as_raw_handle(),
        stderr_handle.as_raw_handle(),
    ];
    // SAFETY: `attr_list.ptr` is initialized for 1 attribute and `handles` stays
    // alive and unmoved until after `CreateProcessW` returns and `attr_list` drops.
    if unsafe {
        UpdateProcThreadAttribute(
            attr_list.ptr,
            0,
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
            handles.as_mut_ptr().cast(),
            size_of_val(&handles),
            ptr::null_mut(),
            ptr::null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: `STARTUPINFOEXW` is an all-zero-valid Win32 C struct.
    let mut si: STARTUPINFOEXW = unsafe { std::mem::zeroed() };
    si.StartupInfo.cb = u32::try_from(size_of::<STARTUPINFOEXW>()).unwrap_or(u32::MAX);
    si.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    si.StartupInfo.hStdInput = handles[0];
    si.StartupInfo.hStdOutput = handles[1];
    si.StartupInfo.hStdError = handles[2];
    si.lpAttributeList = attr_list.ptr;

    // SAFETY: `PROCESS_INFORMATION` is an all-zero-valid Win32 C struct.
    let mut pi: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: `app_name` and `cmdline` are NUL-terminated UTF-16 buffers, `si`
    // references `attr_list` and `handles` which remain alive across the call,
    // and `pi` is valid writable storage.
    let ok = unsafe {
        CreateProcessW(
            app_name.as_ptr(),
            cmdline.as_mut_ptr(),
            ptr::null(),
            ptr::null(),
            1,
            creation_flags | EXTENDED_STARTUPINFO_PRESENT,
            ptr::null(),
            ptr::null(),
            &raw const si.StartupInfo,
            &raw mut pi,
        )
    };
    drop(attr_list);
    drop(stderr_handle);
    drop(stdout_nul);
    drop(stdin_nul);
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateProcessW` succeeded and returned owned process and thread handles.
    let _thread = unsafe { OwnedHandle::from_raw_handle(pi.hThread) };
    // SAFETY: `CreateProcessW` succeeded and returned an owned process handle.
    let process = unsafe { OwnedHandle::from_raw_handle(pi.hProcess) };
    Ok(WinChild { process })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read as _;
    use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, TerminateProcess};

    #[test]
    fn resolve_application_finds_bare_name_on_path_and_rejects_batch_shims() {
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("my-fleetd.exe");
        let versioned = dir.path().join("my-fleetd-2.1.exe");
        let cmd_shim = dir.path().join("shim.cmd");
        let bat_shim = dir.path().join("only-batch.bat");
        std::fs::write(&exe, b"").unwrap();
        std::fs::write(&versioned, b"").unwrap();
        std::fs::write(&cmd_shim, b"@echo off\r\n").unwrap();
        std::fs::write(&bat_shim, b"@echo off\r\n").unwrap();

        let path_env = std::env::join_paths([dir.path()]).unwrap();
        assert_eq!(
            resolve_application(Path::new("my-fleetd"), Some(path_env.as_os_str())).unwrap(),
            exe
        );
        assert_eq!(
            resolve_application(Path::new("my-fleetd.exe"), Some(path_env.as_os_str())).unwrap(),
            exe
        );
        assert_eq!(
            resolve_application(Path::new("my-fleetd-2.1"), Some(path_env.as_os_str())).unwrap(),
            versioned
        );
        assert_eq!(
            resolve_application(Path::new("shim.cmd"), Some(path_env.as_os_str()))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            resolve_application(Path::new("only-batch"), Some(path_env.as_os_str()))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            resolve_application(&cmd_shim, Some(path_env.as_os_str()))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            resolve_application(Path::new("missing-fleetd"), Some(path_env.as_os_str()))
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn spawned_child_does_not_inherit_caller_pipe_handles() {
        let (mut read_end, write_end) = std::io::pipe().unwrap();
        // Mark the write end inheritable, matching `Command::output()` stdio pipes.
        // SAFETY: `write_end` is a valid pipe handle owned by this test.
        let ok = unsafe {
            SetHandleInformation(
                write_end.as_raw_handle(),
                HANDLE_FLAG_INHERIT,
                HANDLE_FLAG_INHERIT,
            )
        };
        assert_ne!(ok, 0);

        let sort_exe = std::env::var_os("SystemRoot").map_or_else(
            || std::path::PathBuf::from(r"C:\Windows\System32\sort.exe"),
            |root| std::path::PathBuf::from(root).join(r"System32\sort.exe"),
        );
        let ping_exe = std::env::var_os("SystemRoot").map_or_else(
            || std::path::PathBuf::from(r"C:\Windows\System32\PING.EXE"),
            |root| std::path::PathBuf::from(root).join(r"System32\PING.EXE"),
        );
        let program = if ping_exe.is_file() {
            ping_exe
        } else {
            sort_exe
        };
        let args = if program
            .file_name()
            .is_some_and(|n| n.eq_ignore_ascii_case("ping.exe"))
        {
            vec![
                OsString::from("-n"),
                OsString::from("30"),
                OsString::from("127.0.0.1"),
            ]
        } else {
            Vec::new()
        };
        let mut child = spawn_no_inherit(&program, &args, None, CREATE_NO_WINDOW).unwrap();
        // Close the parent's write end while the child is still running.
        // Without `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`, `read_end` would block
        // until the child exited.
        drop(write_end);
        let mut buf = Vec::new();
        let n = read_end.read_to_end(&mut buf).unwrap();
        assert_eq!(n, 0);
        // SAFETY: `child.process` is a valid process handle owned by this test.
        let _ = unsafe { TerminateProcess(child.process.as_raw_handle(), 1) };
        let _ = child.wait();
    }
}
