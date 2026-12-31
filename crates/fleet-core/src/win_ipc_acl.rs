//! Windows owner-only security descriptors, private dirs/files, and pipe-server SID checks.
#![expect(unsafe_code, reason = "isolated Win32 FFI for owner-only IPC ACLs")]

use std::borrow::Cow;
use std::ffi::{OsStr, c_void};
use std::fs::File;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::mem::{offset_of, size_of};
use std::os::windows::ffi::OsStrExt as _;
use std::os::windows::io::{AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle};
use std::{io, path::Path, ptr, time::Instant};

use crate::win_fs;

type Raw = *mut c_void;
type M = *mut Raw;
type P16 = *const u16;
const NOOP: Step<'static> = &|| Ok(());
#[repr(C)]
struct Ace(u8, u8, u16, u32, u32);
#[repr(C)]
struct Overlapped {
    internal: usize,
    internal_high: usize,
    offset: u32,
    offset_high: u32,
    event: Raw,
}
#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetCurrentProcess() -> Raw;
    fn GetFullPathNameW(path: P16, len: u32, buf: *mut u16, file_part: *mut *mut u16) -> u32;
    fn GetProcessTimes(
        p: Raw,
        ct: *mut [u32; 2],
        et: *mut [u32; 2],
        kt: *mut [u32; 2],
        ut: *mut [u32; 2],
    ) -> i32;
    fn LocalFree(mem: Raw) -> Raw;
    fn LockFileEx(h: Raw, flags: u32, res: u32, lo: u32, hi: u32, ov: *mut Overlapped) -> i32;
    fn OpenProcess(access: u32, inherit: i32, pid: u32) -> Raw;
    fn GetNamedPipeServerProcessId(pipe: Raw, pid: *mut u32) -> i32;
    fn ReOpenFile(h: Raw, a: u32, s: u32, f: u32) -> Raw;
    fn UnlockFileEx(h: Raw, res: u32, lo: u32, hi: u32, ov: *mut Overlapped) -> i32;
    fn WaitForSingleObject(h: Raw, ms: u32) -> u32;
}
#[link(name = "advapi32")]
unsafe extern "system" {
    fn OpenProcessToken(proc_h: Raw, access: u32, tok: M) -> i32;
    fn GetTokenInformation(t: Raw, c: u32, i: Raw, l: u32, r: *mut u32) -> i32;
    fn EqualSid(a: Raw, b: Raw) -> i32;
    fn IsValidSid(sid: Raw) -> i32;
    fn IsWellKnownSid(sid: Raw, well_known_sid_type: u32) -> i32;
    fn GetLengthSid(sid: Raw) -> u32;
    fn ConvertSidToStringSidW(sid: Raw, out: *mut *mut u16) -> i32;
    #[link_name = "ConvertStringSecurityDescriptorToSecurityDescriptorW"]
    fn sddl_to_sd(s: P16, r: u32, sd: M, n: *mut u32) -> i32;
    fn GetSecurityInfo(h: Raw, t: u32, i: u32, o: M, g: M, d: M, s: M, sd: M) -> u32;
    fn GetSecurityDescriptorControl(sd: Raw, ctrl: *mut u16, rev: *mut u32) -> i32;
    fn GetAclInformation(acl: Raw, info: Raw, len: u32, class: u32) -> i32;
    fn GetAce(acl: Raw, index: u32, ace: M) -> i32;
    fn SetKernelObjectSecurity(handle: Raw, sec_info: u32, sd: Raw) -> i32;
}
fn os_err(c: u32) -> io::Error {
    io::Error::from_raw_os_error(i32::try_from(c).unwrap_or(0))
}
fn denied(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, msg)
}
fn nz(ok: bool) -> io::Result<()> {
    ok.then_some(()).ok_or_else(io::Error::last_os_error)
}
fn step_nz(step: Step<'_>, op: impl FnOnce() -> i32) -> io::Result<bool> {
    step()?;
    Ok(op() != 0)
}
#[derive(Debug)]
struct LocalMem(Raw);
impl Drop for LocalMem {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was allocated by a Win32 API requiring `LocalFree`.
            unsafe { LocalFree(self.0) };
        }
    }
}
/// Encodes `s` as a NUL-terminated UTF-16 buffer, rejecting embedded NULs.
pub fn encode_wide_nul(s: &OsStr) -> io::Result<Vec<u16>> {
    let mut out: Vec<u16> = s.encode_wide().collect();
    if out.contains(&0) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "embedded NUL"));
    }
    out.push(0);
    Ok(out)
}
unsafe fn decode_wide_nul(p: P16) -> String {
    let mut len = 0usize;
    // SAFETY: Caller guarantees `p` is NUL-terminated.
    while unsafe { *p.add(len) } != 0 {
        len += 1;
    }
    // SAFETY: `p` points to `len` initialized `u16` code units.
    String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(p, len) })
}
// Heap-boxing keeps `TOKEN_USER.User.Sid` valid across moves.
fn token_user_sid(proc_h: Raw) -> io::Result<(Box<[usize; 32]>, Raw)> {
    token_user_sid_checked(proc_h, &|| Ok(()))
}
fn token_user_sid_checked(proc_h: Raw, step: Step<'_>) -> io::Result<(Box<[usize; 32]>, Raw)> {
    let (mut raw, mut buf, mut got) = (ptr::null_mut(), Box::new([0usize; 32]), 0u32);
    step()?;
    // SAFETY: `proc_h` is a valid process handle (`TOKEN_QUERY` = 0x0008).
    nz(unsafe { OpenProcessToken(proc_h, 0x0008, &raw mut raw) } != 0 && !raw.is_null())?;
    // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
    let tok = unsafe { OwnedHandle::from_raw_handle(raw) };
    let cap = u32::try_from(size_of::<[usize; 32]>()).unwrap_or(0);
    let (th, bp) = (tok.as_raw_handle(), buf.as_mut_ptr().cast());
    step()?;
    // SAFETY: `buf` is heap-allocated and word-aligned for `TOKEN_USER` (class 1).
    nz(unsafe { GetTokenInformation(th, 1, bp, cap, &raw mut got) } != 0)?;
    // SAFETY: `buf` holds `TOKEN_USER` whose first word is `User.Sid`.
    let sid = unsafe { *buf.as_ptr().cast::<Raw>() };
    let min = size_of::<Raw>() + size_of::<u32>();
    let ok = usize::try_from(got).unwrap_or(0) >= min && !sid.is_null();
    ok.then_some((buf, sid))
        .ok_or_else(|| io::Error::other("bad TOKEN_USER"))
}
#[cfg(test)]
thread_local! {
    static TEST_USER_SID_OVERRIDE: std::cell::Cell<Raw> =
        const { std::cell::Cell::new(ptr::null_mut()) };
}
fn current_user_sid() -> io::Result<(Box<[usize; 32]>, Raw)> {
    #[cfg(test)]
    {
        let ov = TEST_USER_SID_OVERRIDE.with(std::cell::Cell::get);
        if !ov.is_null() {
            return Ok((Box::new([0usize; 32]), ov));
        }
    }
    current_user_sid_checked(&|| Ok(()))
}
fn current_user_sid_checked(step: Step<'_>) -> io::Result<(Box<[usize; 32]>, Raw)> {
    step()?;
    // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process.
    token_user_sid_checked(unsafe { GetCurrentProcess() }, step)
}
fn current_owner_sid() -> io::Result<(Box<[usize; 32]>, Raw)> {
    let (mut raw, mut buf, mut got) = (ptr::null_mut(), Box::new([0usize; 32]), 0u32);
    // SAFETY: `GetCurrentProcess` returns the pseudo-handle (`TOKEN_QUERY` = 0x0008).
    let opened = unsafe { OpenProcessToken(GetCurrentProcess(), 0x0008, &raw mut raw) };
    nz(opened != 0 && !raw.is_null())?;
    // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
    let tok = unsafe { OwnedHandle::from_raw_handle(raw) };
    let cap = u32::try_from(size_of::<[usize; 32]>()).unwrap_or(0);
    let (th, bp) = (tok.as_raw_handle(), buf.as_mut_ptr().cast());
    // SAFETY: `buf` is heap-allocated and word-aligned for `TOKEN_OWNER` (class 4).
    nz(unsafe { GetTokenInformation(th, 4, bp, cap, &raw mut got) } != 0)?;
    // SAFETY: `buf` holds `TOKEN_OWNER` whose first word is `Owner` (`PSID`).
    let sid = unsafe { *buf.as_ptr().cast::<Raw>() };
    // SAFETY: `IsValidSid` validates the pointer before it is compared.
    let ok = usize::try_from(got).unwrap_or(0) >= size_of::<Raw>()
        && !sid.is_null()
        && unsafe { IsValidSid(sid) } != 0;
    ok.then_some((buf, sid))
        .ok_or_else(|| io::Error::other("bad TOKEN_OWNER"))
}
/// Formats the current process's `TokenUser` SID as an SDDL string.
pub fn current_user_sid_string() -> io::Result<String> {
    let ((_b, sid), mut po) = (current_user_sid()?, ptr::null_mut::<u16>());
    // SAFETY: `sid` is valid inside `_b`; Windows allocates `po` via `LocalAlloc`.
    nz(unsafe { ConvertSidToStringSidW(sid, &raw mut po) } != 0 && !po.is_null())?;
    let _g = LocalMem(po.cast());
    // SAFETY: `ConvertSidToStringSidW` returns a NUL-terminated UTF-16 string.
    Ok(unsafe { decode_wide_nul(po) })
}
#[derive(Debug)]
struct SidMismatch;

impl std::fmt::Display for SidMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SID mismatch")
    }
}

impl std::error::Error for SidMismatch {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutdatedPipeServer {
    ServerExited,
    PidChanged { expected: u32, actual: u32 },
    LockPublishing,
}

impl std::fmt::Display for OutdatedPipeServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ServerExited => f.write_str("named pipe server exited"),
            Self::PidChanged { expected, actual } => {
                write!(
                    f,
                    "named pipe server pid changed (expected {expected}, got {actual})"
                )
            }
            Self::LockPublishing => f.write_str("daemon instance lock is updating"),
        }
    }
}

impl std::error::Error for OutdatedPipeServer {}

/// Reports whether `err` indicates that a named pipe server exited, changed PID,
/// or is updating its lock record.
#[must_use]
pub fn is_outdated_pipe_server(err: &io::Error) -> bool {
    matches!(err.get_ref(), Some(inner) if inner.is::<OutdatedPipeServer>())
}

/// Builds a typed `ConnectionAborted` error when discovery and lock PIDs differ.
#[must_use]
pub fn outdated_pipe_server_pid(expected: u32, actual: u32) -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        OutdatedPipeServer::PidChanged { expected, actual },
    )
}

/// Builds a typed `ConnectionAborted` error while a live daemon updates its lock record.
#[must_use]
pub fn outdated_pipe_server_publishing() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        OutdatedPipeServer::LockPublishing,
    )
}

/// Byte offset of the Windows `fleetd.lock` [`LockHolder`] payload range.
pub const LOCK_HOLDER_OFFSET: u64 = 0;
/// Byte length of the Windows `fleetd.lock` [`LockHolder`] payload range.
pub const LOCK_HOLDER_LEN: u64 = 4096;
/// Byte offset of the 1-byte Windows `fleetd.lock` holder-readiness marker lock.
pub const LOCK_MARKER_OFFSET: u64 = 4096;
/// Byte length of the Windows `fleetd.lock` holder-readiness marker lock.
pub const LOCK_MARKER_LEN: u64 = 1;
/// Byte offset of the 1-byte Windows `fleetd.lock` instance-ownership marker lock.
pub const INSTANCE_MARKER_OFFSET: u64 = 4097;
/// Byte length of the Windows `fleetd.lock` instance-ownership marker lock.
pub const INSTANCE_MARKER_LEN: u64 = 1;
/// Byte offset probed to detect whole-file locks on `fleetd.lock`.
pub const FULL_LOCK_PROBE_OFFSET: u64 = 4098;
/// Byte length probed to detect whole-file locks on `fleetd.lock`.
pub const FULL_LOCK_PROBE_LEN: u64 = 1;
/// Maximum byte length of the serialized [`LockHolder`] record at offset `0`.
pub const MAX_LOCK_HOLDER_BYTES: usize = 4096;
const LOCKFILE_FAIL_IMMEDIATELY: u32 = 0x0000_0001;
const LOCKFILE_EXCLUSIVE_LOCK: u32 = 0x0000_0002;
const WAIT_TIMEOUT: u32 = 0x0000_0102;
const ERROR_LOCK_VIOLATION: i32 = 33;

/// Live Windows daemon identity stored in `run/fleetd.lock` at offset `0`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LockHolder {
    pub pid: u32,
    pub creation_time: u64,
    pub pipe: String,
    pub instance_id: String,
}

impl LockHolder {
    /// Builds a [`LockHolder`] encoding `instance_id` as 64 lowercase hex characters.
    #[must_use]
    pub fn new(pid: u32, creation_time: u64, pipe: String, instance_id: &[u8; 32]) -> Self {
        Self {
            pid,
            creation_time,
            pipe,
            instance_id: data_encoding::HEXLOWER.encode(instance_id),
        }
    }

    /// Parses and validates a serialized [`LockHolder`] record.
    #[must_use]
    pub fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() || bytes.len() > MAX_LOCK_HOLDER_BYTES {
            return None;
        }
        let holder: Self = serde_json::from_slice(bytes).ok()?;
        (holder.pid != 0
            && holder.creation_time != 0
            && !holder.pipe.is_empty()
            && holder.instance_id_bytes().is_some())
        .then_some(holder)
    }

    /// Decodes the 32-byte lowercase hex `instance_id`.
    #[must_use]
    pub fn instance_id_bytes(&self) -> Option<[u8; 32]> {
        if self.instance_id.len() != 64 {
            return None;
        }
        let raw = data_encoding::HEXLOWER
            .decode(self.instance_id.as_bytes())
            .ok()?;
        raw.try_into().ok()
    }

    /// Overwrites offset `0` of `file`, truncates to the record length, and flushes.
    pub fn write_to_file(&self, mut file: &File) -> io::Result<()> {
        let bytes = serde_json::to_vec(self).map_err(io::Error::other)?;
        if bytes.len() > MAX_LOCK_HOLDER_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "lock holder record exceeds size limit",
            ));
        }
        let len = u64::try_from(bytes.len()).map_err(io::Error::other)?;
        let res = (|| -> io::Result<()> {
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&bytes)?;
            file.set_len(len)?;
            file.flush()?;
            file.sync_data()
        })();
        if res.is_err() {
            let _ = file.set_len(0);
            let _ = file.flush();
            let _ = file.sync_data();
        }
        res
    }
}

fn overlapped_at(offset: u64) -> Overlapped {
    Overlapped {
        internal: 0,
        internal_high: 0,
        offset: u32::try_from(offset & 0xFFFF_FFFF).unwrap_or(0),
        offset_high: u32::try_from(offset >> 32).unwrap_or(0),
        event: ptr::null_mut(),
    }
}

/// Non-blocking Win32 `LockFileEx` on `[offset, offset + len)`.
/// Returns `Ok(true)` when acquired and `Ok(false)` on `ERROR_LOCK_VIOLATION`.
pub fn try_lock_range(file: &File, offset: u64, len: u64, exclusive: bool) -> io::Result<bool> {
    let mut ov = overlapped_at(offset);
    let flags = LOCKFILE_FAIL_IMMEDIATELY
        | if exclusive {
            LOCKFILE_EXCLUSIVE_LOCK
        } else {
            0
        };
    let lo = u32::try_from(len & 0xFFFF_FFFF).unwrap_or(0);
    let hi = u32::try_from(len >> 32).unwrap_or(0);
    // SAFETY: `file` owns a valid handle and `ov` is an initialized `OVERLAPPED`.
    if unsafe { LockFileEx(file.as_raw_handle(), flags, 0, lo, hi, &raw mut ov) } != 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION) {
        Ok(false)
    } else {
        Err(err)
    }
}

/// Win32 `UnlockFileEx` on `[offset, offset + len)`.
pub fn unlock_range(file: &File, offset: u64, len: u64) -> io::Result<()> {
    let mut ov = overlapped_at(offset);
    let lo = u32::try_from(len & 0xFFFF_FFFF).unwrap_or(0);
    let hi = u32::try_from(len >> 32).unwrap_or(0);
    // SAFETY: `file` owns a valid handle and `ov` is an initialized `OVERLAPPED`.
    nz(unsafe { UnlockFileEx(file.as_raw_handle(), 0, lo, hi, &raw mut ov) } != 0)
}

/// Reads at most `MAX_LOCK_HOLDER_BYTES` from offset `0` of `file`.
pub fn read_lock_holder_bytes(file: &File) -> io::Result<Option<Vec<u8>>> {
    read_lock_holder_bytes_checked(file, &|| true)
}

/// Reads at most `MAX_LOCK_HOLDER_BYTES` from offset `0` of `file`, checking
/// `active` before seeking and before each read call.
pub fn read_lock_holder_bytes_checked(
    mut file: &File,
    active: &dyn Fn() -> bool,
) -> io::Result<Option<Vec<u8>>> {
    let check = || {
        active()
            .then_some(())
            .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "runtime file read timed out"))
    };
    check()?;
    let Ok(len) = usize::try_from(file.metadata()?.len()) else {
        return Ok(None);
    };
    if len > MAX_LOCK_HOLDER_BYTES {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(0))?;
    let (mut buf, mut chunk) = (Vec::with_capacity(len), [0u8; 1024]);
    while buf.len() < len {
        check()?;
        let rem = (len - buf.len()).min(chunk.len());
        match file.read(&mut chunk[..rem])? {
            0 => break,
            n => buf.extend_from_slice(&chunk[..n]),
        }
    }
    Ok(Some(buf))
}

/// Returns the 64-bit `FILETIME` creation time of `proc_handle` via `GetProcessTimes`.
pub fn process_creation_time(proc_handle: BorrowedHandle<'_>) -> io::Result<u64> {
    let (mut ct, mut et, mut kt, mut ut) = ([0u32; 2], [0u32; 2], [0u32; 2], [0u32; 2]);
    // SAFETY: `proc_handle` is a valid process handle and all four outputs are 8-byte `FILETIME`s.
    nz(unsafe {
        GetProcessTimes(
            proc_handle.as_raw_handle(),
            &raw mut ct,
            &raw mut et,
            &raw mut kt,
            &raw mut ut,
        )
    } != 0)?;
    Ok((u64::from(ct[1]) << 32) | u64::from(ct[0]))
}

/// Returns the current process's 64-bit `FILETIME` creation time.
pub fn current_process_creation_time() -> io::Result<u64> {
    // SAFETY: `GetCurrentProcess` returns the valid pseudo-handle for this process.
    let h = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess()) };
    process_creation_time(h)
}

/// Reports whether `proc_handle` is still alive (`WaitForSingleObject(_, 0) == WAIT_TIMEOUT`).
#[must_use]
pub fn is_process_handle_alive(proc_handle: BorrowedHandle<'_>) -> bool {
    // SAFETY: `proc_handle` is a valid process handle with `SYNCHRONIZE` access.
    unsafe { WaitForSingleObject(proc_handle.as_raw_handle(), 0) == WAIT_TIMEOUT }
}

/// Waits up to `timeout` for `proc_handle` to signal exit (`Ok(true)` if exited, `Ok(false)` on timeout).
pub fn wait_process_handle_exit(
    proc_handle: BorrowedHandle<'_>,
    timeout: std::time::Duration,
) -> io::Result<bool> {
    const WAIT_OBJECT_0: u32 = 0;
    let ms = u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX - 1);
    // SAFETY: `proc_handle` is a valid process handle with `SYNCHRONIZE` access.
    match unsafe { WaitForSingleObject(proc_handle.as_raw_handle(), ms) } {
        WAIT_OBJECT_0 => Ok(true),
        WAIT_TIMEOUT => Ok(false),
        _ => Err(io::Error::last_os_error()),
    }
}

/// Verifies `pid` runs under the current user's `TokenUser` SID, opening it with `access | 0x1000`.
pub fn verify_process_same_user_access(pid: u32, access: u32) -> io::Result<OwnedHandle> {
    if pid == 0 {
        return Err(denied("invalid peer pid 0"));
    }
    let (_ob, own) = current_user_sid()?;
    // SAFETY: `OpenProcess` returns null or an owned handle (`QUERY_LIMITED` = 0x1000).
    let raw = unsafe { OpenProcess(access | 0x1000, 0, pid) };
    nz(!raw.is_null())?;
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let ph = unsafe { OwnedHandle::from_raw_handle(raw) };
    let (_pb, peer) = token_user_sid(ph.as_raw_handle())?;
    // SAFETY: Both SID pointers remain valid inside `_pb` and `_ob`.
    let same = unsafe { EqualSid(peer, own) } != 0;
    same.then_some(ph)
        .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, SidMismatch))
}
fn map_server_sid_err(err: &io::Error) -> io::Error {
    if err.raw_os_error() == Some(87) {
        io::Error::new(
            io::ErrorKind::ConnectionAborted,
            OutdatedPipeServer::ServerExited,
        )
    } else if matches!(err.get_ref(), Some(inner) if inner.is::<SidMismatch>()) {
        denied("named pipe server belongs to another user")
    } else if err.raw_os_error() == Some(5) {
        denied("cannot query named pipe server process (different user or elevation level)")
    } else {
        denied("could not verify named pipe server process")
    }
}
fn verify_server_pid_and_sid(pid: u32, expected: Option<u32>) -> io::Result<(u32, OwnedHandle)> {
    if pid == 0 || expected == Some(0) {
        return Err(denied("invalid named pipe server process id 0"));
    }
    let h =
        verify_process_same_user_access(pid, 0x0010_1000).map_err(|e| map_server_sid_err(&e))?;
    match expected {
        Some(exp) if pid != exp => Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            OutdatedPipeServer::PidChanged {
                expected: exp,
                actual: pid,
            },
        )),
        _ => Ok((pid, h)),
    }
}
/// Verifies `pipe_handle`'s server SID and optional `expected_pid`, returning `(pid, proc_handle)`.
pub fn verify_pipe_server_same_user(
    pipe_handle: BorrowedHandle<'_>,
    expected_pid: Option<u32>,
) -> io::Result<(u32, OwnedHandle)> {
    if expected_pid == Some(0) {
        return Err(denied("invalid named pipe server process id 0"));
    }
    let (mut pid, h) = (0u32, pipe_handle.as_raw_handle());
    // SAFETY: `h` is a valid open named-pipe handle and `pid` is writable.
    if unsafe { GetNamedPipeServerProcessId(h, &raw mut pid) } == 0 || pid == 0 {
        return Err(denied("could not determine named pipe server PID"));
    }
    verify_server_pid_and_sid(pid, expected_pid)
}
/// Owned self-relative Win32 security descriptor (`O:{sid}D:P(...)`).
#[derive(Debug)]
pub struct OwnerOnlySd(LocalMem);
// SAFETY: Self-relative security descriptors are immutable heap buffers freed once on drop.
unsafe impl Send for OwnerOnlySd {}
// SAFETY: `OwnerOnlySd` is immutable after construction.
unsafe impl Sync for OwnerOnlySd {}
impl OwnerOnlySd {
    /// Builds `O:{sid}D:P({ace_prefix};;;{sid})` for the current user's `TokenUser` SID.
    pub fn for_user_ace(ace_prefix: &str) -> io::Result<Self> {
        let sid = current_user_sid_string()?;
        Self::from_sddl(&format!("O:{sid}D:P({ace_prefix};;;{sid})"))
    }
    /// Builds `O:{sid}D:P{body}` for the current user's `TokenUser` SID.
    pub fn from_dacl_body(body: &str) -> io::Result<Self> {
        let sid = current_user_sid_string()?;
        Self::from_sddl(&format!("O:{sid}D:P{body}"))
    }
    fn from_sddl(sddl: &str) -> io::Result<Self> {
        let (wide, mut raw) = (encode_wide_nul(OsStr::new(sddl))?, ptr::null_mut());
        // SAFETY: `wide` is NUL-terminated UTF-16 (`SDDL_REVISION_1` = 1); freed by `LocalMem`.
        let ok = unsafe { sddl_to_sd(wide.as_ptr(), 1, &raw mut raw, ptr::null_mut()) } != 0;
        nz(ok && !raw.is_null()).map(|()| Self(LocalMem(raw)))
    }
    /// Raw pointer to the underlying Win32 self-relative security descriptor.
    #[must_use]
    pub fn raw_descriptor(&self) -> Raw {
        self.0.0
    }
}

const DACL_SECURITY_INFORMATION: u32 = 0x0000_0004;
pub const WRITE_DAC: u32 = 0x0004_0000;
const WRITE_OWNER: u32 = 0x0008_0000;
const FILE_ALL_ACCESS: u32 = 0x001F_01FF;
const FILE_GENERIC_WRITE: u32 = 0x0012_0116;
const FILE_GENERIC_EXECUTE: u32 = 0x0012_00A0;
const GENERIC_ALL: u32 = 0x1000_0000;
const GENERIC_EXECUTE: u32 = 0x2000_0000;
const GENERIC_WRITE: u32 = 0x4000_0000;
const GENERIC_READ: u32 = 0x8000_0000;
const FILE_WRITE_DATA: u32 = 0x0000_0002;
const FILE_APPEND_DATA: u32 = 0x0000_0004;
const FILE_WRITE_EA: u32 = 0x0000_0010;
const FILE_DELETE_CHILD: u32 = 0x0000_0040;
const FILE_WRITE_ATTRIBUTES: u32 = 0x0000_0100;
const SEALED_ALLOWED_MASK: u32 =
    win_fs::FILE_GENERIC_READ | FILE_GENERIC_EXECUTE | WRITE_DAC | GENERIC_READ | GENERIC_EXECUTE;
const UNTRUSTED_WRITE_MASK: u32 = WRITE_DAC
    | WRITE_OWNER
    | win_fs::DELETE
    | GENERIC_WRITE
    | GENERIC_ALL
    | FILE_WRITE_DATA
    | FILE_APPEND_DATA
    | FILE_WRITE_EA
    | FILE_DELETE_CHILD
    | FILE_WRITE_ATTRIBUTES;
const WIN_LOCAL_SYSTEM_SID: u32 = 22;
const WIN_BUILTIN_ADMINISTRATORS_SID: u32 = 26;
const PRIVATE_RW_ACCESS: u32 = GENERIC_READ | GENERIC_WRITE | win_fs::READ_CONTROL;
const PRIVATE_CREATE_ACCESS: u32 =
    GENERIC_WRITE | win_fs::READ_CONTROL | win_fs::FILE_READ_ATTRIBUTES;
const PRIVATE_APPEND_ACCESS: u32 =
    FILE_APPEND_DATA | win_fs::SYNCHRONIZE | win_fs::READ_CONTROL | win_fs::FILE_READ_ATTRIBUTES;

fn query_owner_and_dacl(file: &File) -> io::Result<(Raw, Raw, Raw, LocalMem)> {
    query_owner_dacl_chk(file, NOOP)
}
fn query_owner_dacl_chk(file: &File, step: Step<'_>) -> io::Result<(Raw, Raw, Raw, LocalMem)> {
    let (z, mp): (Raw, M) = (ptr::null_mut(), ptr::null_mut());
    let (mut ow, mut dc, mut sd) = (z, z, z);
    step()?;
    // SAFETY: `SE_FILE_OBJECT` = 1, `OWNER | DACL` = 0x5; `sd` is freed by `LocalMem`.
    let st = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            1,
            5,
            &raw mut ow,
            mp,
            &raw mut dc,
            mp,
            &raw mut sd,
        )
    };
    if st != 0 || sd.is_null() {
        return Err(os_err(st));
    }
    Ok((sd, ow, dc, LocalMem(sd)))
}

fn acl_ace_count(dacl: Raw, step: Step<'_>) -> io::Result<u32> {
    let mut info = [0u32; 3];
    step()?;
    // SAFETY: `ACL_SIZE_INFORMATION` is 12 bytes (`[u32; 3]`, class 2); element 0 is `AceCount`.
    nz(unsafe { GetAclInformation(dacl, info.as_mut_ptr().cast(), 12, 2) } != 0)?;
    Ok(info[0])
}

fn read_allowed_ace(dacl: Raw, idx: u32, step: Step<'_>) -> io::Result<(u8, u32, Raw)> {
    let mut ace: Raw = ptr::null_mut();
    step()?;
    // SAFETY: `idx < AceCount` and `dacl` points inside a valid security descriptor.
    if unsafe { GetAce(dacl, idx, &raw mut ace) } == 0 || ace.is_null() {
        return Err(denied("bad ACE"));
    }
    // SAFETY: Every Win32 ACE begins with the 4-byte `ACE_HEADER` (`kind`, `flags`, `size`).
    let (kind, flags, sz) = unsafe {
        let b = ace.cast::<u8>();
        (*b, *b.add(1), usize::from(*ace.cast::<u16>().add(1)))
    };
    match kind {
        1 | 6 => Err(denied("deny ACE not permitted")),
        0 => {
            let off = offset_of!(Ace, 4);
            if sz < size_of::<Ace>() || sz < off + 8 {
                return Err(denied("truncated ACE"));
            }
            // SAFETY: `ace` holds `Ace` with an 8-byte SID header; `GetLengthSid` runs only if valid.
            let (mask, sid, sid_ok) = unsafe {
                let aa = &*ace.cast::<Ace>();
                let sp: Raw = (&raw const aa.4).cast_mut().cast();
                let valid = step_nz(step, || IsValidSid(sp))? && {
                    step()?;
                    let len = usize::try_from(GetLengthSid(sp)).unwrap_or(usize::MAX);
                    off.checked_add(len).is_some_and(|end| end <= sz)
                };
                (aa.3, sp, valid)
            };
            if !sid_ok {
                return Err(denied("invalid SID in ACE"));
            }
            Ok((flags, mask, sid))
        }
        _ => Err(denied("unsupported ACE type")),
    }
}

fn verify_strict_owner(owner: Raw, usid: Raw) -> io::Result<()> {
    // SAFETY: `owner` and `usid` are valid SID pointers when non-null.
    if owner.is_null() || unsafe { EqualSid(owner, usid) } == 0 {
        return Err(denied("owned by another principal"));
    }
    Ok(())
}

fn verify_user_or_default_owner(owner: Raw, user_sid: Raw, token_owner_sid: Raw) -> io::Result<()> {
    // SAFETY: `owner`, `user_sid`, and `token_owner_sid` are valid SID pointers when non-null.
    let ok = !owner.is_null()
        && unsafe {
            IsValidSid(owner) != 0
                && (EqualSid(owner, user_sid) != 0
                    || EqualSid(owner, token_owner_sid) != 0
                    || IsWellKnownSid(owner, WIN_BUILTIN_ADMINISTRATORS_SID) != 0)
        };
    ok.then_some(())
        .ok_or_else(|| denied("owned by another principal"))
}

fn verify_handle_owner_against(file: &File, user_sid: Raw, token_owner_sid: Raw) -> io::Result<()> {
    let (z, mp): (Raw, M) = (ptr::null_mut(), ptr::null_mut());
    let (mut ow, mut sd) = (z, z);
    // SAFETY: `SE_FILE_OBJECT` = 1, `OWNER_SECURITY_INFORMATION` = 1; `sd` is freed by `LocalMem`.
    let st = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            1,
            1,
            &raw mut ow,
            mp,
            mp,
            mp,
            &raw mut sd,
        )
    };
    if st != 0 || sd.is_null() {
        return Err(os_err(st));
    }
    let _guard = LocalMem(sd);
    verify_user_or_default_owner(ow, user_sid, token_owner_sid)
}

/// Verifies `file` is owned by `TokenUser`, default `TokenOwner`, or `BUILTIN\Administrators`.
pub fn verify_handle_owner_current_user(file: &File) -> io::Result<()> {
    let (_ub, usid) = current_user_sid()?;
    let (_ob, osid) = current_owner_sid()?;
    verify_handle_owner_against(file, usid, osid)
}

fn is_system_or_admin_sid(sid: Raw) -> bool {
    // SAFETY: `sid` was validated by `IsValidSid` inside `read_allowed_ace`.
    unsafe {
        IsWellKnownSid(sid, WIN_LOCAL_SYSTEM_SID) != 0
            || IsWellKnownSid(sid, WIN_BUILTIN_ADMINISTRATORS_SID) != 0
    }
}
fn is_sys_or_admin_chk(sid: Raw, step: Step<'_>) -> io::Result<bool> {
    // SAFETY: `sid` was validated by `IsValidSid` inside `read_allowed_ace`.
    let wk = |k| step_nz(step, || unsafe { IsWellKnownSid(sid, k) });
    Ok(wk(WIN_LOCAL_SYSTEM_SID)? || wk(WIN_BUILTIN_ADMINISTRATORS_SID)?)
}

fn expand_file_access(mask: u32) -> u32 {
    let mut out = mask & FILE_ALL_ACCESS;
    if (mask & GENERIC_ALL) != 0 {
        out |= FILE_ALL_ACCESS;
    }
    if (mask & GENERIC_READ) != 0 {
        out |= win_fs::FILE_GENERIC_READ;
    }
    if (mask & GENERIC_WRITE) != 0 {
        out |= FILE_GENERIC_WRITE;
    }
    if (mask & GENERIC_EXECUTE) != 0 {
        out |= FILE_GENERIC_EXECUTE;
    }
    out
}

fn verify_no_untrusted_write(dacl: Raw, usid: Raw, step: Step<'_>) -> io::Result<()> {
    if dacl.is_null() {
        return Err(denied("null DACL grants untrusted access"));
    }
    for idx in 0..acl_ace_count(dacl, step)? {
        let (_, mask, sid) = read_allowed_ace(dacl, idx, step)?;
        // SAFETY: `sid` is validated within ACE bounds and `usid` is valid.
        let trusted =
            step_nz(step, || unsafe { EqualSid(sid, usid) })? || is_sys_or_admin_chk(sid, step)?;
        if !trusted && (mask & UNTRUSTED_WRITE_MASK) != 0 {
            return Err(denied(
                "existing directory grants untrusted write or permission rights",
            ));
        }
    }
    Ok(())
}

fn verify_safe_to_tighten(dacl: Raw, usid: Raw) -> io::Result<()> {
    if dacl.is_null() {
        return Err(denied("null DACL grants untrusted access"));
    }
    let (mut dir_mask, mut oi_mask, mut ci_mask) = (0u32, 0u32, 0u32);
    for idx in 0..acl_ace_count(dacl, NOOP)? {
        let (flags, mask, sid) = read_allowed_ace(dacl, idx, NOOP)?;
        // SAFETY: `sid` is validated within ACE bounds and `usid` is valid.
        if unsafe { EqualSid(sid, usid) != 0 } {
            let eff = expand_file_access(mask);
            if (flags & 0x08) == 0 {
                dir_mask |= eff;
            }
            if (flags & 0x04) == 0 {
                if (flags & 0x01) != 0 {
                    oi_mask |= eff;
                }
                if (flags & 0x02) != 0 {
                    ci_mask |= eff;
                }
            }
        } else if !is_system_or_admin_sid(sid) {
            return Err(denied(
                "existing directory grants access to an unexpected principal",
            ));
        }
    }
    if dir_mask != FILE_ALL_ACCESS || oi_mask != FILE_ALL_ACCESS || ci_mask != FILE_ALL_ACCESS {
        return Err(denied(
            "existing directory lacks full inheritable owner access",
        ));
    }
    Ok(())
}

fn verify_safe_to_narrow_empty(dacl: Raw, usid: Raw) -> io::Result<()> {
    if dacl.is_null() {
        return Err(denied("null DACL grants untrusted access"));
    }
    let mut dir_mask = 0u32;
    for idx in 0..acl_ace_count(dacl, NOOP)? {
        let (flags, mask, sid) = read_allowed_ace(dacl, idx, NOOP)?;
        // SAFETY: `sid` is validated within ACE bounds and `usid` is valid.
        if unsafe { EqualSid(sid, usid) != 0 } {
            if (flags & 0x08) == 0 {
                dir_mask |= expand_file_access(mask);
            }
        } else if !is_system_or_admin_sid(sid) && (mask & UNTRUSTED_WRITE_MASK) != 0 {
            return Err(denied(
                "existing directory grants untrusted write or permission rights",
            ));
        }
    }
    if dir_mask != FILE_ALL_ACCESS {
        return Err(denied("existing directory lacks full owner access"));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileSecurityState {
    Private,
    Upgradeable,
    Invalid(&'static str),
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExistingFileStage {
    BeforeInitialClassify,
    AfterSnapshot,
    BeforeReopenClassify,
    BeforeApplyDacl,
}

#[cfg(test)]
type ExistingFileStageHook = Box<dyn FnMut(ExistingFileStage)>;

#[cfg(test)]
thread_local! {
    static ON_EXISTING_FILE_STAGE: std::cell::RefCell<Option<ExistingFileStageHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn fire_existing_file_stage(stage: ExistingFileStage) {
    ON_EXISTING_FILE_STAGE.with(|slot| {
        let cb = slot.borrow_mut().take();
        if let Some(mut f) = cb {
            f(stage);
            let mut cur = slot.borrow_mut();
            if cur.is_none() {
                *cur = Some(f);
            }
        }
    });
}

fn classify_existing_file_dacl(file: &File, usid: Raw) -> io::Result<FileSecurityState> {
    let (sd, owner, dacl, _guard) = query_owner_and_dacl(file)?;
    #[cfg(test)]
    fire_existing_file_stage(ExistingFileStage::AfterSnapshot);
    // SAFETY: `owner` and `usid` are valid SID pointers when non-null.
    if owner.is_null() || unsafe { EqualSid(owner, usid) } == 0 {
        return Ok(FileSecurityState::Invalid("owned by another principal"));
    }
    if dacl.is_null() {
        return Ok(FileSecurityState::Invalid(
            "null DACL grants untrusted access",
        ));
    }
    let (mut ctrl, mut rev) = (0u16, 0u32);
    // SAFETY: `sd` is a valid descriptor kept alive by `_guard`.
    nz(unsafe { GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) } != 0)?;
    let count = acl_ace_count(dacl, NOOP)?;
    if (ctrl & 0x1000) != 0 {
        let mut has_owner = false;
        for idx in 0..count {
            let (flags, mask, sid) = read_allowed_ace(dacl, idx, NOOP)?;
            // SAFETY: `sid` is validated within ACE bounds and `usid` is valid.
            if unsafe { EqualSid(sid, usid) } == 0 {
                return Ok(FileSecurityState::Invalid("foreign ACE SID"));
            }
            let full = (mask & FILE_ALL_ACCESS) == FILE_ALL_ACCESS || (mask & GENERIC_ALL) != 0;
            has_owner |= full && (flags & 0x08) == 0;
        }
        return if has_owner {
            Ok(FileSecurityState::Private)
        } else {
            Ok(FileSecurityState::Invalid("DACL missing full owner access"))
        };
    }
    let mut owner_mask = 0u32;
    for idx in 0..count {
        let (flags, mask, sid) = read_allowed_ace(dacl, idx, NOOP)?;
        // SAFETY: `sid` is validated within ACE bounds and `usid` is valid.
        if unsafe { EqualSid(sid, usid) } != 0 {
            if (flags & 0x08) == 0 {
                owner_mask |= expand_file_access(mask);
            }
        } else if !is_system_or_admin_sid(sid) {
            return Ok(FileSecurityState::Invalid(
                "existing file grants access to an unexpected principal",
            ));
        }
    }
    if owner_mask != FILE_ALL_ACCESS {
        return Ok(FileSecurityState::Invalid(
            "existing file lacks full owner access",
        ));
    }
    Ok(FileSecurityState::Upgradeable)
}

fn reopen_file_for_dacl_update(file: &File) -> io::Result<File> {
    let acc = WRITE_DAC | win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE;
    // SAFETY: `file` owns a valid handle (`0x0020_0000` = `FILE_FLAG_OPEN_REPARSE_POINT`).
    let raw = unsafe {
        ReOpenFile(
            file.as_raw_handle(),
            acc,
            win_fs::SHARE_NO_DELETE,
            0x0020_0000,
        )
    };
    if raw == ptr::without_provenance_mut(usize::MAX) || raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `ReOpenFile` succeeded and returned an owned handle.
    Ok(unsafe { File::from_raw_handle(raw) })
}

fn apply_protected_dacl(file: &File, sd: Raw) -> io::Result<()> {
    // SAFETY: `file` has `WRITE_DAC` and `sd` is a valid self-relative security descriptor.
    nz(
        unsafe { SetKernelObjectSecurity(file.as_raw_handle(), DACL_SECURITY_INFORMATION, sd) }
            != 0,
    )
}

type Step<'a> = &'a dyn Fn() -> io::Result<()>;
/// Strictly verifies `file` is a non-reparse file/dir owned by the current user with a protected
/// owner-only full-control DACL.
pub fn verify_private_handle(file: &File, expect_dir: bool) -> io::Result<()> {
    verify_private_handle_step(file, expect_dir, &|| Ok(()))
}
fn verify_private_handle_step(file: &File, expect_dir: bool, step: Step<'_>) -> io::Result<()> {
    let chk = |ok: bool, msg| ok.then_some(()).ok_or_else(|| denied(msg));
    let id = win_fs::file_identity_checked(file, step)?;
    let t_ok = !id.is_reparse_point() && id.is_dir() == expect_dir;
    chk(
        t_ok && (expect_dir || id.links == 1),
        "bad type or hard link",
    )?;
    let _ = id.stable_id()?;
    let (_ub, usid) = current_user_sid_checked(step)?;
    let (sd, ow, dc, _guard) = query_owner_dacl_chk(file, step)?;
    let (mut ctrl, mut rev) = (0u16, 0u32);
    let (cp, rp) = (&raw mut ctrl, &raw mut rev);
    // SAFETY: `ow`, `usid`, and `sd` are valid inside `_guard` (`SE_DACL_PROTECTED` = 0x1000).
    let ok = !ow.is_null()
        && !dc.is_null()
        && step_nz(step, || unsafe { EqualSid(ow, usid) })?
        && step_nz(step, || unsafe { GetSecurityDescriptorControl(sd, cp, rp) })?
        && (ctrl & 0x1000) != 0;
    chk(ok, "non-owner, unprotected, or null DACL")?;
    let mut has_owner = false;
    for idx in 0..acl_ace_count(dc, step)? {
        let (flags, mask, sid) = read_allowed_ace(dc, idx, step)?;
        // SAFETY: `sid` and `usid` are valid SIDs.
        let eq = step_nz(step, || unsafe { EqualSid(sid, usid) })?;
        chk(eq, "foreign ACE SID")?;
        let full = (mask & 0x001F_01FF) == 0x001F_01FF || (mask & GENERIC_ALL) != 0;
        let dir_ok = !expect_dir || ((flags & 0x03) == 0x03 && (flags & 0x04) == 0);
        has_owner |= full && (flags & 0x08) == 0 && dir_ok;
    }
    chk(has_owner, "DACL missing full owner access")
}

fn verify_sealed_handle(handle: &File, expect_dir: bool) -> io::Result<()> {
    let chk = |ok: bool, msg| ok.then_some(()).ok_or_else(|| denied(msg));
    let id = win_fs::file_identity(handle)?;
    let t_ok = !id.is_reparse_point() && id.is_dir() == expect_dir;
    chk(
        t_ok && (expect_dir || id.links == 1),
        "bad type or hard link",
    )?;
    let _ = id.stable_id()?;
    let (_ub, usid) = current_user_sid()?;
    let (sd, ow, dc, _guard) = query_owner_and_dacl(handle)?;
    let (mut ctrl, mut rev) = (0u16, 0u32);
    let (cp, rp) = (&raw mut ctrl, &raw mut rev);
    // SAFETY: `ow`, `usid`, and `sd` are valid inside `_guard` (`SE_DACL_PROTECTED` = 0x1000).
    let ok = !ow.is_null()
        && !dc.is_null()
        && unsafe { EqualSid(ow, usid) != 0 }
        && unsafe { GetSecurityDescriptorControl(sd, cp, rp) != 0 }
        && (ctrl & 0x1000) != 0;
    chk(ok, "non-owner, unprotected, or null DACL")?;
    let req = if expect_dir {
        win_fs::DIR_READ_ACCESS
    } else {
        win_fs::FILE_GENERIC_READ
    };
    let mut has_owner_read = false;
    for idx in 0..acl_ace_count(dc, NOOP)? {
        let (flags, mask, sid) = read_allowed_ace(dc, idx, NOOP)?;
        // SAFETY: `sid` and `usid` are valid SIDs.
        chk(unsafe { EqualSid(sid, usid) != 0 }, "foreign ACE SID")?;
        let eff = expand_file_access(mask);
        chk(
            (mask & !SEALED_ALLOWED_MASK) == 0 && (eff & !SEALED_ALLOWED_MASK) == 0,
            "sealed DACL grants write or delete rights",
        )?;
        has_owner_read |= (flags & 0x08) == 0 && (eff & req) == req;
    }
    chk(has_owner_read, "sealed DACL missing owner read access")
}

/// Verifies `handle` is a non-reparse entry of the expected kind owned by the current user
/// (and single-link when expecting a file).
pub fn verify_seal_target_handle(handle: &File, expect_dir: bool) -> io::Result<()> {
    let id = win_fs::file_identity(handle)?;
    if id.is_reparse_point() || id.is_dir() != expect_dir || (!expect_dir && id.links != 1) {
        return Err(denied("bad type or hard link"));
    }
    let _ = id.stable_id()?;
    let (_ub, usid) = current_user_sid()?;
    let (_, owner, _, _guard) = query_owner_and_dacl(handle)?;
    verify_strict_owner(owner, usid)
}

fn seal_private_handle(handle: &File, expect_dir: bool) -> io::Result<()> {
    verify_seal_target_handle(handle, expect_dir)?;
    let sd = OwnerOnlySd::for_user_ace("A;;0x001600a9")?;
    apply_protected_dacl(handle, sd.raw_descriptor())?;
    verify_sealed_handle(handle, expect_dir)
}

fn unseal_private_handle(handle: &File, expect_dir: bool) -> io::Result<()> {
    verify_seal_target_handle(handle, expect_dir)?;
    let ace = if expect_dir { "A;OICI;FA" } else { "A;;FA" };
    let sd = OwnerOnlySd::for_user_ace(ace)?;
    apply_protected_dacl(handle, sd.raw_descriptor())?;
    verify_private_handle(handle, expect_dir)
}

/// Verifies `dir` is a non-reparse directory owned by the current user with a protected
/// owner-only read/traverse DACL granting no write, child-creation, or delete rights.
pub fn verify_sealed_dir_handle(dir: &File) -> io::Result<()> {
    verify_sealed_handle(dir, true)
}

/// Applies a protected owner-only read/traverse DACL (`WRITE_DAC` retained for cleanup) to `dir`.
pub fn seal_private_dir_handle(dir: &File) -> io::Result<()> {
    seal_private_handle(dir, true)
}

/// Applies the protected owner-only full-control DACL (`O:{sid}D:P(A;OICI;FA;;;{sid})`) to `dir`.
pub fn unseal_private_dir_handle(dir: &File) -> io::Result<()> {
    unseal_private_handle(dir, true)
}

/// Verifies `file` is a single-link non-reparse file owned by the current user with a protected
/// owner-only read/execute DACL granting no write or delete rights.
pub fn verify_sealed_file_handle(file: &File) -> io::Result<()> {
    verify_sealed_handle(file, false)
}

/// Applies a protected owner-only read/execute DACL (`WRITE_DAC` retained for cleanup) to `file`.
pub fn seal_private_file_handle(file: &File) -> io::Result<()> {
    seal_private_handle(file, false)
}

/// Applies the protected owner-only full-control DACL (`O:{sid}D:P(A;;FA;;;{sid})`) to `file`.
pub fn unseal_private_file_handle(file: &File) -> io::Result<()> {
    unseal_private_handle(file, false)
}

/// Creates a new private child directory relative to `parent`, failing if the entry already
/// exists.
pub fn create_private_child_dir_new(parent: &File, name: &OsStr) -> io::Result<File> {
    create_private_child_dir_new_with(parent, name, 0)
}

/// Creates a new private child directory relative to `parent` with attribute and DACL
/// modification rights for staging trees sealed on the returned handle.
pub fn create_sealable_private_child_dir_new(parent: &File, name: &OsStr) -> io::Result<File> {
    create_private_child_dir_new_with(parent, name, FILE_WRITE_ATTRIBUTES | WRITE_DAC)
}

fn create_private_child_dir_new_with(
    parent: &File,
    name: &OsStr,
    extra_access: u32,
) -> io::Result<File> {
    let sd = OwnerOnlySd::for_user_ace("A;OICI;FA")?;
    let acc = win_fs::DIR_READ_ACCESS | win_fs::DELETE | extra_access;
    // SAFETY: `sd.raw_descriptor()` is a valid self-relative SD alive for the call.
    let dir = unsafe {
        win_fs::open_child_no_follow_sd(
            parent,
            name,
            acc,
            0,
            win_fs::ChildDisposition::CreateNew,
            win_fs::ChildKind::Directory,
            sd.raw_descriptor(),
        )
    }?;
    if let Err(err) = verify_private_handle(&dir, true) {
        return Err(win_fs::delete_handle_on_error(&dir, err));
    }
    Ok(dir)
}

/// Creates a new private child directory relative to `parent`, or verifies an existing child
/// directory without modifying its DACL.
pub fn create_or_verify_private_child_dir(parent: &File, name: &OsStr) -> io::Result<File> {
    let acc = win_fs::DIR_READ_ACCESS;
    let deadline = Instant::now() + SHARING_RETRY_BUDGET;
    match create_private_child_dir_new(parent, name) {
        Ok(dir) => Ok(dir),
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            let existing = retry_sharing_until(deadline, || {
                win_fs::open_child_no_follow(
                    parent,
                    name,
                    acc,
                    win_fs::SHARE_ALL,
                    win_fs::ChildDisposition::OpenExisting,
                    win_fs::ChildKind::Directory,
                )
            })?;
            verify_private_handle(&existing, true)?;
            Ok(existing)
        }
        Err(err) => Err(err),
    }
}

/// Creates or verifies a private child directory relative to `parent`,
/// returning a handle with `DIR_READ_ACCESS` and `SHARE_NO_DELETE`.
pub fn create_or_verify_private_child_dir_pinned(parent: &File, name: &OsStr) -> io::Result<File> {
    use win_fs as w;
    let deadline = Instant::now() + SHARING_RETRY_BUDGET;
    match create_private_child_dir_new(parent, name) {
        Ok(dir) => drop(dir),
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }
    let (d, k) = (w::ChildDisposition::OpenExisting, w::ChildKind::Directory);
    let existing = retry_sharing_until(deadline, || {
        w::open_child_no_follow(parent, name, w::DIR_READ_ACCESS, w::SHARE_NO_DELETE, d, k)
    })?;
    verify_private_handle(&existing, true)?;
    Ok(existing)
}

fn is_verbatim_or_device(path: &Path) -> bool {
    let mut wide = path.as_os_str().encode_wide();
    let is_sep = |unit: u16| unit == u16::from(b'\\') || unit == u16::from(b'/');
    matches!(
        (wide.next(), wide.next(), wide.next(), wide.next()),
        (Some(s0), Some(s1), Some(kind), Some(s2))
            if is_sep(s0)
                && is_sep(s1)
                && (kind == u16::from(b'?') || kind == u16::from(b'.'))
                && is_sep(s2)
    )
}

fn full_path_cap(path: &Path, mut cap: usize, step: Step<'_>) -> io::Result<std::path::PathBuf> {
    use std::{ffi::OsString, os::windows::ffi::OsStringExt as _, path::PathBuf};
    let wide = (!path.as_os_str().is_empty())
        .then(|| encode_wide_nul(path.as_os_str()))
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))??;
    for _ in 0..4 {
        let mut buf = vec![0u16; cap.max(1)];
        let c = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        step()?;
        // SAFETY: `wide` is NUL-terminated UTF-16 and `buf` holds `c` writable `u16`s.
        let len = unsafe { GetFullPathNameW(wide.as_ptr(), c, buf.as_mut_ptr(), ptr::null_mut()) };
        match usize::try_from(len).unwrap_or(usize::MAX) {
            0 => return Err(io::Error::last_os_error()),
            n if n < buf.len() => return Ok(PathBuf::from(OsString::from_wide(&buf[..n]))),
            n => cap = n.saturating_add(16),
        }
    }
    Err(io::Error::other("full path grew"))
}

fn resolve_walk_path(path: &Path) -> io::Result<Cow<'_, Path>> {
    resolve_walk_path_checked(path, NOOP)
}
fn resolve_walk_path_checked<'a>(path: &'a Path, step: Step<'_>) -> io::Result<Cow<'a, Path>> {
    if is_verbatim_or_device(path) {
        Ok(Cow::Borrowed(path))
    } else {
        Ok(Cow::Owned(full_path_cap(path, 260, step)?))
    }
}

/// Default retry budget for transient Windows sharing violations.
pub const SHARING_RETRY_BUDGET: std::time::Duration = std::time::Duration::from_millis(250);

fn retry_sharing_until<T>(
    deadline: std::time::Instant,
    mut op: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut delay_ms = 0u64;
    loop {
        match op() {
            Err(err) if err.raw_os_error() == Some(32) => {
                let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                    return Err(err);
                };
                if rem.is_zero() {
                    return Err(err);
                }
                if delay_ms == 0 {
                    std::thread::yield_now();
                    delay_ms = 1;
                } else {
                    let sleep = std::time::Duration::from_millis(delay_ms);
                    if sleep >= rem {
                        return Err(err);
                    }
                    std::thread::sleep(sleep);
                    delay_ms = (delay_ms * 2).min(25);
                }
                if std::time::Instant::now() >= deadline {
                    return Err(err);
                }
            }
            res => return res,
        }
    }
}

/// Verifies `parent_dir` is a regular non-reparse directory owned by the current user with no
/// untrusted write or permission ACEs, leaving its DACL unchanged.
pub fn verify_trusted_parent_dir(parent_dir: &File) -> io::Result<()> {
    verify_trusted_parent_step(parent_dir, &|| Ok(()))
}
fn verify_trusted_parent_step(parent_dir: &File, step: Step<'_>) -> io::Result<()> {
    let expected = win_fs::file_identity_checked(parent_dir, step)?.stable_id()?;
    let acc = win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE;
    let sp = (acc, win_fs::SHARE_ALL, win_fs::ChildKind::Directory, false);
    let dir = win_fs::open_rel_checked(parent_dir, None, sp, step)?;
    let id = win_fs::file_identity_checked(&dir, step)?;
    if id.is_reparse_point() || !id.is_dir() || id.stable_id()? != expected {
        return Err(denied("parent is not a regular directory"));
    }
    let (_ub, usid) = current_user_sid_checked(step)?;
    let (_, owner, dacl, _guard) = query_owner_dacl_chk(&dir, step)?;
    // SAFETY: `owner` and `usid` are valid SID pointers when non-null.
    if owner.is_null() || !step_nz(step, || unsafe { EqualSid(owner, usid) })? {
        return Err(denied("owned by another principal"));
    }
    verify_no_untrusted_write(dacl, usid, step)
}

#[cfg(test)]
thread_local! {
    static ON_CREATE_HOLD: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[derive(Clone, Copy)]
enum ExistingDirPolicy {
    RequirePrivate,
    UpdateLeaf,
    LeaveUnchanged,
}

fn create_private_child_dir(
    parent: &File,
    name: &OsStr,
    existing: ExistingDirPolicy,
    deadline: std::time::Instant,
) -> io::Result<File> {
    let (sd, acc, all) = (
        OwnerOnlySd::for_user_ace("A;OICI;FA")?,
        win_fs::DIR_READ_ACCESS,
        win_fs::SHARE_ALL,
    );
    let (oe, cr, dir_kind) = (
        win_fs::ChildDisposition::OpenExisting,
        win_fs::ChildDisposition::CreateNew,
        win_fs::ChildKind::Directory,
    );
    // SAFETY: `sd.raw_descriptor()` is a valid Win32 SD alive for the call.
    match unsafe {
        win_fs::open_child_no_follow_sd(
            parent,
            name,
            acc | win_fs::DELETE,
            0,
            cr,
            dir_kind,
            sd.raw_descriptor(),
        )
    } {
        Ok(dir) => {
            let initial = match win_fs::file_identity(&dir)
                .and_then(|id| id.stable_id())
                .and_then(|id| verify_private_handle(&dir, true).map(|()| id))
            {
                Ok(id) => id,
                Err(err) => return Err(win_fs::delete_handle_on_error(&dir, err)),
            };
            let meta = win_fs::reopen_dir_handle_no_follow(
                &dir,
                win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                all,
            )?;
            if win_fs::file_identity(&meta)?.stable_id()? != initial {
                return Err(denied("directory id changed"));
            }
            drop(dir);
            let share = if matches!(existing, ExistingDirPolicy::UpdateLeaf) {
                all
            } else {
                win_fs::SHARE_NO_DELETE
            };
            let ro = retry_sharing_until(deadline, || {
                win_fs::open_child_no_follow(parent, name, acc, share, oe, dir_kind)
            })?;
            if win_fs::file_identity(&ro)?.stable_id()? != initial {
                return Err(denied("directory changed after creation"));
            }
            verify_private_handle(&ro, true)?;
            drop(meta);
            return Ok(ro);
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }
    match existing {
        ExistingDirPolicy::LeaveUnchanged => {
            return retry_sharing_until(deadline, || {
                win_fs::open_child_no_follow(
                    parent,
                    name,
                    acc,
                    win_fs::SHARE_NO_DELETE,
                    oe,
                    dir_kind,
                )
            });
        }
        ExistingDirPolicy::RequirePrivate => {
            let ro = retry_sharing_until(deadline, || {
                win_fs::open_child_no_follow(
                    parent,
                    name,
                    acc,
                    win_fs::SHARE_NO_DELETE,
                    oe,
                    dir_kind,
                )
            })?;
            verify_private_handle(&ro, true)?;
            return Ok(ro);
        }
        ExistingDirPolicy::UpdateLeaf => {}
    }
    let ro = retry_sharing_until(deadline, || {
        win_fs::open_child_no_follow(parent, name, acc, all, oe, dir_kind)
    })?;
    let initial = win_fs::file_identity(&ro)?.stable_id()?;
    if verify_private_handle(&ro, true).is_ok() {
        return Ok(ro);
    }
    let (_ub, usid) = current_user_sid()?;
    let (_, ro_owner, ro_dacl, _g1) = query_owner_and_dacl(&ro)?;
    verify_strict_owner(ro_owner, usid)?;
    verify_safe_to_tighten(ro_dacl, usid)?;

    let rw = retry_sharing_until(deadline, || {
        win_fs::open_child_no_follow(
            parent,
            name,
            WRITE_DAC | acc,
            win_fs::SHARE_NO_DELETE,
            oe,
            dir_kind,
        )
    })?;
    if win_fs::file_identity(&rw)?.stable_id()? != initial {
        return Err(denied("directory changed before ACL update"));
    }
    let (_, rw_owner, rw_dacl, _g2) = query_owner_and_dacl(&rw)?;
    verify_strict_owner(rw_owner, usid)?;
    verify_safe_to_tighten(rw_dacl, usid)?;
    apply_protected_dacl(&rw, sd.raw_descriptor())?;
    verify_private_handle(&rw, true)?;
    let final_ro = win_fs::open_child_no_follow(parent, name, acc, all, oe, dir_kind)?;
    if win_fs::file_identity(&final_ro)?.stable_id()? != initial {
        return Err(denied("directory changed after ACL update"));
    }
    verify_private_handle(&final_ro, true)?;
    drop(rw);
    Ok(final_ro)
}

/// Ensures `dir` exists as a non-reparse owner-only directory (`O:{sid}D:P(A;OICI;FA;;;{sid})`).
///
/// Walks existing ancestors without following reparse points, creates missing components with
/// a protected owner-only DACL, and tightens an existing user-owned leaf directory whose DACL
/// contains no deny ACEs, grants full inheritable owner access, and lists only the current
/// user, `SYSTEM`, or `BUILTIN\Administrators`.
pub fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    ensure_private_dir_until(dir, std::time::Instant::now() + SHARING_RETRY_BUDGET)
}

/// Like [`ensure_private_dir`], sharing `deadline` across all internal sharing retries.
pub fn ensure_private_dir_until(dir: &Path, deadline: std::time::Instant) -> io::Result<()> {
    let abs = resolve_walk_path(dir)?;
    let (mut pinned, tail) = retry_sharing_until(deadline, || {
        win_fs::walk_existing_prefix_pinned_no_follow_no_retry(&abs)
    })?;
    let Some((leaf, intermediates)) = tail.split_last() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path has no leaf",
        ));
    };
    for comp in intermediates {
        let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
        pinned.push(create_private_child_dir(
            parent,
            comp,
            ExistingDirPolicy::RequirePrivate,
            deadline,
        )?);
    }
    let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
    let _leaf = create_private_child_dir(parent, leaf, ExistingDirPolicy::UpdateLeaf, deadline)?;
    drop(pinned);
    Ok(())
}

/// Creates missing directory components under `dir` with an owner-only protected DACL
/// (`O:{sid}D:P(A;OICI;FA;;;{sid})`) without modifying any existing or concurrently created
/// directory's DACL.
pub fn create_missing_private_dirs(dir: &Path) -> io::Result<()> {
    let deadline = std::time::Instant::now() + SHARING_RETRY_BUDGET;
    let abs = resolve_walk_path(dir)?;
    let (mut pinned, tail) = retry_sharing_until(deadline, || {
        win_fs::walk_existing_prefix_pinned_no_follow_no_retry(&abs)
    })?;
    for comp in &tail {
        let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
        pinned.push(create_private_child_dir(
            parent,
            comp,
            ExistingDirPolicy::LeaveUnchanged,
            deadline,
        )?);
    }
    drop(pinned);
    Ok(())
}

struct DaclRollback<'a>(&'a File, Raw, bool);

impl DaclRollback<'_> {
    fn commit(mut self) {
        self.2 = false;
    }

    fn rollback_with(mut self, err: io::Error) -> io::Error {
        self.2 = false;
        let _ = apply_protected_dacl(self.0, self.1);
        err
    }
}

impl Drop for DaclRollback<'_> {
    fn drop(&mut self) {
        if self.2 {
            let _ = apply_protected_dacl(self.0, self.1);
        }
    }
}

fn create_private_empty_child_dir(
    parent: &File,
    name: &OsStr,
    deadline: std::time::Instant,
) -> io::Result<File> {
    let (sd, acc, all) = (
        OwnerOnlySd::for_user_ace("A;OICI;FA")?,
        win_fs::DIR_READ_ACCESS,
        win_fs::SHARE_ALL,
    );
    let (oe, cr, dir_kind) = (
        win_fs::ChildDisposition::OpenExisting,
        win_fs::ChildDisposition::CreateNew,
        win_fs::ChildKind::Directory,
    );
    // SAFETY: `sd.raw_descriptor()` is a valid Win32 descriptor alive for the call.
    match unsafe {
        win_fs::open_child_no_follow_sd(
            parent,
            name,
            acc | win_fs::DELETE,
            0,
            cr,
            dir_kind,
            sd.raw_descriptor(),
        )
    } {
        Ok(dir) => {
            let initial = match win_fs::file_identity(&dir)
                .and_then(|id| id.stable_id())
                .and_then(|id| verify_private_handle(&dir, true).map(|()| id))
            {
                Ok(id) => id,
                Err(err) => return Err(win_fs::delete_handle_on_error(&dir, err)),
            };
            let meta = win_fs::reopen_dir_handle_no_follow(
                &dir,
                win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                all,
            )?;
            if win_fs::file_identity(&meta)?.stable_id()? != initial {
                return Err(denied("directory id changed"));
            }
            drop(dir);
            let ro = retry_sharing_until(deadline, || {
                win_fs::open_child_no_follow(parent, name, acc, all, oe, dir_kind)
            })?;
            if win_fs::file_identity(&ro)?.stable_id()? != initial {
                return Err(denied("directory changed after creation"));
            }
            verify_private_handle(&ro, true)?;
            drop(meta);
            return Ok(ro);
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }

    let ro = retry_sharing_until(deadline, || {
        win_fs::open_child_no_follow(parent, name, acc, all, oe, dir_kind)
    })?;
    let initial = win_fs::file_identity(&ro)?.stable_id()?;
    if !win_fs::dir_is_empty(&ro)? {
        return Err(io::Error::new(
            io::ErrorKind::DirectoryNotEmpty,
            "directory is not empty",
        ));
    }
    if verify_private_handle(&ro, true).is_ok() {
        return Ok(ro);
    }
    let (_ub, usid) = current_user_sid()?;
    let (_, ro_owner, ro_dacl, g1) = query_owner_and_dacl(&ro)?;
    verify_strict_owner(ro_owner, usid)?;
    verify_safe_to_narrow_empty(ro_dacl, usid)?;
    drop((g1, ro));

    let rw = retry_sharing_until(deadline, || {
        win_fs::open_child_no_follow(parent, name, WRITE_DAC | acc, 0, oe, dir_kind)
    })?;
    if win_fs::file_identity(&rw)?.stable_id()? != initial {
        return Err(denied("directory changed before ACL update"));
    }
    let (rw_sd, rw_owner, rw_dacl, g2) = query_owner_and_dacl(&rw)?;
    verify_strict_owner(rw_owner, usid)?;
    verify_safe_to_narrow_empty(rw_dacl, usid)?;
    if !win_fs::dir_is_empty(&rw)? {
        return Err(io::Error::new(
            io::ErrorKind::DirectoryNotEmpty,
            "directory is not empty",
        ));
    }
    apply_protected_dacl(&rw, sd.raw_descriptor())?;
    let guard = DaclRollback(&rw, rw_sd, true);
    let post = (|| -> io::Result<File> {
        if !win_fs::dir_is_empty(&rw)? {
            return Err(denied("directory became non-empty during ACL update"));
        }
        verify_private_handle(&rw, true)?;
        if win_fs::file_identity(&rw)?.stable_id()? != initial {
            return Err(denied("directory changed during ACL update"));
        }
        let final_ro = win_fs::reopen_dir_handle_no_follow(
            &rw,
            win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE,
            all,
        )?;
        verify_private_handle(&final_ro, true)?;
        if win_fs::file_identity(&final_ro)?.stable_id()? != initial {
            return Err(denied("directory id changed"));
        }
        Ok(final_ro)
    })();
    let final_ro = match post {
        Ok(final_ro) => final_ro,
        Err(err) => return Err(guard.rollback_with(err)),
    };
    guard.commit();
    drop((g2, rw));
    let listed = retry_sharing_until(deadline, || {
        win_fs::reopen_dir_handle_no_follow(&final_ro, acc, all)
    })?;
    verify_private_handle(&listed, true)?;
    if win_fs::file_identity(&listed)?.stable_id()? != initial {
        return Err(denied("directory id changed"));
    }
    Ok(listed)
}

fn ensure_local_drive_path(abs: &Path) -> io::Result<()> {
    let raw: Vec<u16> = abs.as_os_str().encode_wide().collect();
    if raw.is_empty() || raw.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty or NUL path",
        ));
    }
    let is_sep = |u: u16| u == u16::from(b'\\') || u == u16::from(b'/');
    let rest = if raw.len() >= 4
        && raw[0] == u16::from(b'\\')
        && raw[1] == u16::from(b'\\')
        && raw[2] == u16::from(b'?')
        && raw[3] == u16::from(b'\\')
    {
        &raw[4..]
    } else {
        &raw[..]
    };
    if rest.len() >= 3
        && let Ok(drive) = u8::try_from(rest[0])
        && drive.is_ascii_alphabetic()
        && rest[1] == u16::from(b':')
        && is_sep(rest[2])
    {
        return win_fs::ensure_local_drive_letter(drive);
    }
    Err(denied("non-local path"))
}

/// Verifies `dir` resolves to an existing non-reparse directory on a local disk volume.
pub fn ensure_local_existing_dir(dir: &Path) -> io::Result<()> {
    let abs = resolve_walk_path(dir)?;
    ensure_local_drive_path(&abs)?;
    let pinned = win_fs::open_dir_walk_pinned_no_follow(&abs)?;
    win_fs::ensure_handle_on_local_disk(pinned.dir())?;
    Ok(())
}

/// Ensures `dir` is a new or empty non-reparse owner-only directory (`O:{sid}D:P(A;OICI;FA;;;{sid})`)
/// on a local disk volume.
///
/// Rejects non-local drives and UNC paths before opening handles, walks existing ancestors
/// without following reparse points, creates missing components with a protected owner-only DACL,
/// and narrows an existing empty user-owned leaf directory that grants no deny ACEs and no
/// foreign write or permission rights.
pub fn ensure_private_empty_dir(dir: &Path) -> io::Result<()> {
    ensure_private_empty_dir_until(dir, std::time::Instant::now() + SHARING_RETRY_BUDGET)
}

/// Like [`ensure_private_empty_dir`], sharing `deadline` across internal sharing retries.
pub fn ensure_private_empty_dir_until(dir: &Path, deadline: std::time::Instant) -> io::Result<()> {
    let abs = resolve_walk_path(dir)?;
    ensure_local_drive_path(&abs)?;
    let (mut pinned, tail) = retry_sharing_until(deadline, || {
        win_fs::walk_existing_prefix_pinned_no_follow_no_retry(&abs)
    })?;
    for ancestor in &pinned {
        win_fs::ensure_handle_on_local_disk(ancestor)?;
    }
    let Some((leaf, intermediates)) = tail.split_last() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path has no leaf",
        ));
    };
    for comp in intermediates {
        let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
        let created =
            create_private_child_dir(parent, comp, ExistingDirPolicy::RequirePrivate, deadline)?;
        win_fs::ensure_handle_on_local_disk(&created)?;
        pinned.push(created);
    }
    let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
    let leaf_h = create_private_empty_child_dir(parent, leaf, deadline)?;
    win_fs::ensure_handle_on_local_disk(&leaf_h)?;
    drop(pinned);
    Ok(())
}

fn map_dir_as_denied(err: io::Error) -> io::Error {
    if err.kind() == io::ErrorKind::IsADirectory {
        denied("path is a directory")
    } else {
        err
    }
}

fn open_private_existing_checked(
    path: &Path,
    access: u32,
    share: u32,
    deadline: std::time::Instant,
    active: Option<&dyn Fn() -> bool>,
) -> io::Result<File> {
    let chk = || match active {
        Some(f) if !f() => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "runtime file read timed out",
        )),
        _ => Ok(()),
    };
    let abs = resolve_walk_path_checked(path, &chk)?;
    let (parent, leaf) = retry_sharing_until(deadline, || win_fs::open_parent_chk(&abs, &chk))?;
    verify_trusted_parent_step(parent.dir(), &chk)?;
    let sp = (access, share, win_fs::ChildKind::Any, true);
    let file = retry_sharing_until(deadline, || {
        win_fs::open_rel_checked(parent.dir(), Some(&leaf), sp, &chk)
    })
    .map_err(map_dir_as_denied)?;
    verify_private_handle_step(&file, false, &chk)?;
    drop(parent);
    Ok(file)
}

/// Creates or opens a strict private child directory relative to `parent` with `SHARE_NO_DELETE`,
/// refusing non-private existing directories without altering their DACL.
pub fn create_private_child_dir_pinned(
    parent: &File,
    name: &OsStr,
    deadline: Instant,
) -> io::Result<File> {
    verify_trusted_parent_dir(parent)?;
    create_private_child_dir(parent, name, ExistingDirPolicy::RequirePrivate, deadline)
}

/// Atomically creates a new private file inside `parent` (`O:{sid}D:P(A;;FA;;;{sid})`) and
/// returns a `DELETE`-free handle reopened directly from the created object.
pub fn create_private_child_file_in(
    parent: &File,
    leaf: &OsStr,
    access: u32,
    share: u32,
) -> io::Result<File> {
    if (access & win_fs::DELETE) != 0 || (share & !win_fs::SHARE_ALL) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid child access or share",
        ));
    }
    let created = create_private_file_new_in(parent, leaf)?;
    let initial = win_fs::file_identity(&created)?.stable_id()?;
    let inv = ptr::without_provenance_mut(usize::MAX);
    let macc = win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE;
    // SAFETY: `created` is valid (`0x0020_0000` = `FILE_FLAG_OPEN_REPARSE_POINT`).
    let mraw = unsafe {
        ReOpenFile(
            created.as_raw_handle(),
            macc,
            win_fs::SHARE_ALL,
            0x0020_0000,
        )
    };
    if mraw == inv || mraw.is_null() {
        return Err(win_fs::delete_handle_on_error(
            &created,
            io::Error::last_os_error(),
        ));
    }
    // SAFETY: `ReOpenFile` returned an owned handle.
    let meta = unsafe { File::from_raw_handle(mraw) };
    drop(created);
    let cleanup = |err: io::Error| -> io::Error {
        let dacc = win_fs::DELETE | macc;
        // SAFETY: `meta` pins the created object; reopen with `DELETE` to unlink on failure.
        let draw =
            unsafe { ReOpenFile(meta.as_raw_handle(), dacc, win_fs::SHARE_ALL, 0x0020_0000) };
        if draw == inv || draw.is_null() {
            return err;
        }
        // SAFETY: `ReOpenFile` returned an owned handle.
        let del = unsafe { File::from_raw_handle(draw) };
        win_fs::delete_handle_on_error(&del, err)
    };
    let racc = access | win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE;
    // SAFETY: `meta` pins the created object without a second name lookup.
    let rraw = unsafe { ReOpenFile(meta.as_raw_handle(), racc, share, 0x0020_0000) };
    if rraw == inv || rraw.is_null() {
        return Err(cleanup(io::Error::last_os_error()));
    }
    // SAFETY: `ReOpenFile` returned an owned handle.
    let file = unsafe { File::from_raw_handle(rraw) };
    let checked = win_fs::file_identity(&file)
        .and_then(|id| id.stable_id())
        .and_then(|sid| {
            if sid != initial {
                return Err(denied("file id changed after creation"));
            }
            verify_private_handle(&file, false)
        });
    if let Err(err) = checked {
        drop(file);
        return Err(cleanup(err));
    }
    drop(meta);
    Ok(file)
}

/// Atomically creates a new file inside `parent` with an owner-only protected DACL
/// (`O:{sid}D:P(A;;FA;;;{sid})`) after verifying `parent` is a trusted private directory.
///
/// # Errors
/// Fails if `parent` is untrusted, `leaf` is invalid or already exists, or OS creation fails.
pub fn create_private_file_new_in(parent: &File, leaf: &OsStr) -> io::Result<File> {
    create_private_file_new_in_with(parent, leaf, 0)
}

/// Like [`create_private_file_new_in`], also granting `WRITE_DAC` on the returned handle
/// for staging files sealed on that handle.
pub fn create_sealable_private_file_new_in(parent: &File, leaf: &OsStr) -> io::Result<File> {
    create_private_file_new_in_with(parent, leaf, WRITE_DAC)
}

fn create_private_file_new_in_with(
    parent: &File,
    leaf: &OsStr,
    extra_access: u32,
) -> io::Result<File> {
    verify_trusted_parent_dir(parent)?;
    let sd = OwnerOnlySd::for_user_ace("A;;FA")?;
    // SAFETY: `sd.raw_descriptor()` is a valid self-relative SD alive for the call.
    let file = unsafe {
        win_fs::open_child_no_follow_sd(
            parent,
            leaf,
            PRIVATE_CREATE_ACCESS | win_fs::DELETE | extra_access,
            0,
            win_fs::ChildDisposition::CreateNew,
            win_fs::ChildKind::File,
            sd.raw_descriptor(),
        )
    }?;
    if let Err(err) = verify_private_handle(&file, false) {
        return Err(win_fs::delete_handle_on_error(&file, err));
    }
    Ok(file)
}

/// Atomically creates a new file with an owner-only protected DACL (`O:{sid}D:P(A;;FA;;;{sid})`).
pub fn create_private_file_new(path: &Path) -> io::Result<File> {
    let deadline = std::time::Instant::now() + SHARING_RETRY_BUDGET;
    let abs = resolve_walk_path(path)?;
    let (parent, leaf) =
        retry_sharing_until(deadline, || win_fs::open_parent_and_leaf_no_follow(&abs))?;
    let file = create_private_file_new_in(parent.dir(), &leaf)?;
    drop(parent);
    Ok(file)
}

/// Verifies an existing single-link regular file at `path` inside a trusted parent directory,
/// applying a protected owner-only DACL (`O:{sid}D:P(A;;FA;;;{sid})`) directly on the open
/// handle when the file currently carries an inherited DACL from the current user, `SYSTEM`,
/// or `BUILTIN\Administrators`.
///
/// Returns `Ok(None)` when `path` does not exist. Leaves the parent directory DACL unchanged.
pub fn ensure_private_existing_file(path: &Path) -> io::Result<Option<win_fs::StableFileId>> {
    ensure_private_existing_file_until(path, Instant::now() + SHARING_RETRY_BUDGET)
}

/// Like [`ensure_private_existing_file`], sharing `deadline` across internal sharing retries.
pub fn ensure_private_existing_file_until(
    path: &Path,
    deadline: Instant,
) -> io::Result<Option<win_fs::StableFileId>> {
    let abs = resolve_walk_path(path)?;
    let (parent, leaf) =
        retry_sharing_until(deadline, || win_fs::open_parent_and_leaf_no_follow(&abs))?;
    verify_trusted_parent_dir(parent.dir())?;
    let probe_acc = win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE;
    let ro = match retry_sharing_until(deadline, || {
        win_fs::open_child_no_follow(
            parent.dir(),
            &leaf,
            probe_acc,
            win_fs::SHARE_ALL,
            win_fs::ChildDisposition::OpenExisting,
            win_fs::ChildKind::Any,
        )
    }) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(map_dir_as_denied(err)),
    };
    let id = win_fs::file_identity(&ro)?;
    if id.is_reparse_point() || id.is_dir() || id.links != 1 {
        return Err(denied("bad type or hard link"));
    }
    let initial = id.stable_id()?;
    let (_ub, usid) = current_user_sid()?;
    #[cfg(test)]
    fire_existing_file_stage(ExistingFileStage::BeforeInitialClassify);
    match classify_existing_file_dacl(&ro, usid)? {
        FileSecurityState::Private => {
            drop((ro, parent));
            return Ok(Some(initial));
        }
        FileSecurityState::Upgradeable => {}
        FileSecurityState::Invalid(msg) => return Err(denied(msg)),
    }

    let sd = OwnerOnlySd::for_user_ace("A;;FA")?;
    let dac_h = retry_sharing_until(deadline, || reopen_file_for_dacl_update(&ro))?;
    let dac_id = win_fs::file_identity(&dac_h)?;
    if dac_id.is_reparse_point()
        || dac_id.is_dir()
        || dac_id.links != 1
        || dac_id.stable_id()? != initial
    {
        return Err(denied("file identity changed before ACL update"));
    }
    #[cfg(test)]
    fire_existing_file_stage(ExistingFileStage::BeforeReopenClassify);
    match classify_existing_file_dacl(&dac_h, usid)? {
        FileSecurityState::Private => {}
        FileSecurityState::Upgradeable => {
            #[cfg(test)]
            fire_existing_file_stage(ExistingFileStage::BeforeApplyDacl);
            apply_protected_dacl(&dac_h, sd.raw_descriptor())?;
            verify_private_handle(&dac_h, false)?;
        }
        FileSecurityState::Invalid(msg) => return Err(denied(msg)),
    }
    let after = win_fs::file_identity(&dac_h)?;
    if after.is_reparse_point()
        || after.is_dir()
        || after.links != 1
        || after.stable_id()? != initial
    {
        return Err(denied("file identity changed after ACL update"));
    }
    drop((dac_h, ro, parent));
    Ok(Some(initial))
}

/// Opens (or creates when `create` is true) a non-reparse owner-only file without delete sharing.
pub fn open_private_file(path: &Path, create: bool) -> io::Result<File> {
    open_private_file_until(
        path,
        create,
        std::time::Instant::now() + SHARING_RETRY_BUDGET,
    )
}

/// Like [`open_private_file`], sharing `deadline` across all internal sharing retries.
pub fn open_private_file_until(
    path: &Path,
    create: bool,
    deadline: std::time::Instant,
) -> io::Result<File> {
    let abs = resolve_walk_path(path)?;
    let (parent, leaf) =
        retry_sharing_until(deadline, || win_fs::open_parent_and_leaf_no_follow(&abs))?;
    open_in_dir_share(
        parent.dir(),
        &leaf,
        create,
        win_fs::SHARE_NO_DELETE,
        deadline,
    )
}

/// Opens or creates a private file relative to an open directory handle.
pub fn open_private_file_in_dir(parent: &File, leaf: &OsStr, create: bool) -> io::Result<File> {
    open_in_dir_share(
        parent,
        leaf,
        create,
        win_fs::SHARE_NO_DELETE,
        Instant::now() + SHARING_RETRY_BUDGET,
    )
}

/// Opens or creates a private lock file relative to `parent` with `FILE_SHARE_READ` only.
pub fn open_exclusive_lock_file_in_dir(
    parent: &File,
    leaf: &OsStr,
    deadline: Instant,
) -> io::Result<File> {
    open_in_dir_share(parent, leaf, true, win_fs::SHARE_READ, deadline)
}

/// Opens an existing private file relative to `parent` for reading with `share`.
pub fn open_private_read_in_dir(
    parent: &File,
    leaf: &OsStr,
    share: u32,
    deadline: Instant,
) -> io::Result<File> {
    verify_trusted_parent_dir(parent)?;
    let acc = win_fs::FILE_GENERIC_READ | win_fs::READ_CONTROL;
    let file = retry_sharing_until(deadline, || {
        win_fs::open_child_no_follow(
            parent,
            leaf,
            acc,
            share,
            win_fs::ChildDisposition::OpenExisting,
            win_fs::ChildKind::Any,
        )
    })
    .map_err(map_dir_as_denied)?;
    verify_private_handle(&file, false)?;
    Ok(file)
}

fn open_in_dir_share(
    dir: &File,
    leaf: &OsStr,
    create: bool,
    share: u32,
    deadline: Instant,
) -> io::Result<File> {
    verify_trusted_parent_dir(dir)?;
    if create {
        let sd = OwnerOnlySd::for_user_ace("A;;FA")?;
        // SAFETY: `sd.raw_descriptor()` is a valid self-relative SD alive for the call.
        match unsafe {
            win_fs::open_child_no_follow_sd(
                dir,
                leaf,
                PRIVATE_RW_ACCESS | win_fs::DELETE,
                0,
                win_fs::ChildDisposition::CreateNew,
                win_fs::ChildKind::File,
                sd.raw_descriptor(),
            )
        } {
            Ok(created) => {
                let initial = match win_fs::file_identity(&created)
                    .and_then(|id| id.stable_id())
                    .and_then(|id| verify_private_handle(&created, false).map(|()| id))
                {
                    Ok(id) => id,
                    Err(err) => return Err(win_fs::delete_handle_on_error(&created, err)),
                };
                // SAFETY: `created` is a valid open handle (`0x0020_0000` = `FILE_FLAG_OPEN_REPARSE_POINT`).
                let meta_raw = unsafe {
                    ReOpenFile(
                        created.as_raw_handle(),
                        win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                        win_fs::SHARE_ALL,
                        0x0020_0000,
                    )
                };
                if meta_raw == ptr::without_provenance_mut(usize::MAX) || meta_raw.is_null() {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: `ReOpenFile` succeeded and returned an owned handle.
                let meta = unsafe { File::from_raw_handle(meta_raw) };
                if win_fs::file_identity(&meta)?.stable_id()? != initial {
                    return Err(denied("file id changed"));
                }
                #[cfg(test)]
                {
                    let hook = ON_CREATE_HOLD.with(|slot| slot.borrow_mut().take());
                    if let Some(f) = hook {
                        f();
                    }
                }
                drop(created);
                let file = retry_sharing_until(deadline, || {
                    win_fs::open_child_no_follow(
                        dir,
                        leaf,
                        PRIVATE_RW_ACCESS,
                        share,
                        win_fs::ChildDisposition::OpenExisting,
                        win_fs::ChildKind::Any,
                    )
                })
                .map_err(map_dir_as_denied)?;
                if win_fs::file_identity(&file)?.stable_id()? != initial {
                    return Err(denied("file changed after creation"));
                }
                verify_private_handle(&file, false)?;
                drop(meta);
                return Ok(file);
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                ) => {}
            Err(err) => return Err(err),
        }
    }
    let file = retry_sharing_until(deadline, || {
        win_fs::open_child_no_follow(
            dir,
            leaf,
            PRIVATE_RW_ACCESS,
            share,
            win_fs::ChildDisposition::OpenExisting,
            win_fs::ChildKind::Any,
        )
    })
    .map_err(map_dir_as_denied)?;
    verify_private_handle(&file, false)?;
    Ok(file)
}

/// Opens an existing non-reparse owner-only file for reading without following ancestor reparse
/// points.
pub fn open_private_read(path: &Path) -> io::Result<File> {
    open_private_read_until(path, Instant::now() + SHARING_RETRY_BUDGET)
}

/// Like [`open_private_read`], sharing `deadline` across all internal sharing retries.
pub fn open_private_read_until(path: &Path, deadline: Instant) -> io::Result<File> {
    let acc = win_fs::FILE_GENERIC_READ | win_fs::READ_CONTROL;
    open_private_existing_checked(path, acc, win_fs::SHARE_ALL, deadline, None)
}

/// Opens an existing non-reparse owner-only file for reading with a single attempt and zero
/// sharing retries.
pub fn open_private_read_no_retry(path: &Path) -> io::Result<File> {
    let acc = win_fs::FILE_GENERIC_READ | win_fs::READ_CONTROL;
    open_private_existing_checked(path, acc, win_fs::SHARE_ALL, Instant::now(), None)
}

/// Opens an existing non-reparse owner-only file for reading with zero sharing retries,
/// checking `active` before each Win32 step.
pub fn open_private_read_no_retry_checked(
    path: &Path,
    active: &dyn Fn() -> bool,
) -> io::Result<File> {
    let acc = win_fs::FILE_GENERIC_READ | win_fs::READ_CONTROL;
    open_private_existing_checked(path, acc, win_fs::SHARE_ALL, Instant::now(), Some(active))
}

/// Reports whether `path` is currently held by a writer that denies `FILE_SHARE_WRITE`.
/// Uses a non-truncating existing-file write-access probe with zero sharing retries.
pub fn is_private_file_write_exclusive_checked(
    path: &Path,
    active: Option<&dyn Fn() -> bool>,
) -> io::Result<bool> {
    match open_private_existing_checked(
        path,
        PRIVATE_RW_ACCESS,
        win_fs::SHARE_ALL,
        Instant::now(),
        active,
    ) {
        Ok(_file) => Ok(false),
        Err(e) if e.raw_os_error() == Some(32) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Opens an existing non-reparse owner-only file for append-only writes without following
/// ancestor reparse points or allowing delete sharing.
pub fn open_private_append(path: &Path) -> io::Result<File> {
    open_private_append_until(path, std::time::Instant::now() + SHARING_RETRY_BUDGET)
}

/// Like [`open_private_append`], sharing `deadline` across all internal sharing retries.
pub fn open_private_append_until(path: &Path, deadline: std::time::Instant) -> io::Result<File> {
    open_private_existing_checked(
        path,
        PRIVATE_APPEND_ACCESS,
        win_fs::SHARE_NO_DELETE,
        deadline,
        None,
    )
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::ErrorKind as K;
    use std::os::windows::fs::OpenOptionsExt as _;

    use super::*;

    type P8 = *const u8;
    type U = *mut u32;
    #[link(name = "advapi32")]
    unsafe extern "system" {
        #[link_name = "ConvertSecurityDescriptorToStringSecurityDescriptorW"]
        fn sd_to_sddl(sd: Raw, r: u32, si: u32, o: *mut *mut u16, l: U) -> i32;
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn DeviceIoControl(h: Raw, c: u32, i: P8, n: u32, o: Raw, m: u32, r: U, v: Raw) -> i32;
    }

    fn create_junction(junc: &Path, target: &Path) -> io::Result<()> {
        std::fs::create_dir(junc)?;
        let fh = OpenOptions::new()
            .write(true)
            .custom_flags(0x0220_0000)
            .open(junc)?;
        let canon = std::fs::canonicalize(target)?;
        let raw = canon.to_string_lossy();
        let tr = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        let enc16 = |s: &str| s.encode_utf16().collect::<Vec<u16>>();
        let (sub, prt) = (enc16(&format!(r"\??\{tr}")), enc16(tr));
        let b2 = |v: &[u16]| u16::try_from(v.len() * 2).unwrap_or(0);
        let (sb, pb) = (b2(&sub), b2(&prt));
        let mut hdr = vec![0x0003u16, 0xA000, 12 + sb + pb, 0, 0, sb, sb + 2, pb];
        hdr.extend(sub.into_iter().chain([0]).chain(prt).chain([0]));
        let mut buf: Vec<u8> = hdr.into_iter().flat_map(u16::to_le_bytes).collect();
        let (rh, bp, z) = (fh.as_raw_handle(), buf.as_mut_ptr(), ptr::null_mut());
        let (len, mut ret) = (u32::try_from(buf.len()).unwrap_or(0), 0u32);
        // SAFETY: `rh` is an open empty dir handle and `bp` holds `IO_REPARSE_TAG_MOUNT_POINT`.
        nz(unsafe { DeviceIoControl(rh, 0x0009_00A4, bp, len, z, 0, &raw mut ret, z) } != 0)
    }

    fn create_dir_with_sddl(dir: &Path, sddl: &str) -> File {
        let abs = resolve_walk_path(dir).unwrap();
        let (parent, leaf) = win_fs::open_parent_and_leaf_no_follow(&abs).unwrap();
        let sd = OwnerOnlySd::from_sddl(sddl).unwrap();
        // SAFETY: `sd.raw_descriptor()` is a valid Win32 security descriptor alive for the call.
        unsafe {
            win_fs::open_child_no_follow_sd(
                parent.dir(),
                &leaf,
                win_fs::DIR_READ_ACCESS | win_fs::DELETE,
                win_fs::SHARE_ALL,
                win_fs::ChildDisposition::CreateNew,
                win_fs::ChildKind::Directory,
                sd.raw_descriptor(),
            )
        }
        .unwrap()
    }

    #[test]
    fn server_pid_zero_mixed_elevation_and_outdated_classification() {
        let (me, pd, ab) = (
            std::process::id(),
            K::PermissionDenied,
            K::ConnectionAborted,
        );
        let nx = me.wrapping_add(4);

        // Expected PID 0 fails with PermissionDenied before OpenProcess runs.
        let z_me = verify_server_pid_and_sid(me, Some(0)).unwrap_err();
        let z_missing = verify_server_pid_and_sid(0x7fff_fff0, Some(0)).unwrap_err();
        let z_actual = verify_server_pid_and_sid(0, None).unwrap_err();
        for err in [&z_me, &z_missing, &z_actual] {
            assert_eq!(err.kind(), pd);
            assert!(!is_outdated_pipe_server(err));
        }

        // Exited server (ERROR_INVALID_PARAMETER = 87) and changed PID emit typed outdated errors.
        let exited = verify_server_pid_and_sid(0x7fff_fff0, None).unwrap_err();
        let changed = verify_server_pid_and_sid(me, Some(nx)).unwrap_err();
        assert_eq!((exited.kind(), changed.kind()), (ab, ab));
        assert!(is_outdated_pipe_server(&exited));
        assert!(is_outdated_pipe_server(&changed));

        // Generic ConnectionAborted is not classified as outdated.
        let plain_ab = io::Error::new(ab, "generic abort");
        assert!(!is_outdated_pipe_server(&plain_ab));

        // Split diagnostics: OS error 5 vs explicit EqualSid mismatch vs other failures.
        let access_denied = map_server_sid_err(&os_err(5));
        assert_eq!(access_denied.kind(), pd);
        assert!(
            access_denied
                .to_string()
                .contains("different user or elevation level"),
            "{access_denied}"
        );
        assert!(!is_outdated_pipe_server(&access_denied));

        let sid_mismatch = map_server_sid_err(&io::Error::new(pd, SidMismatch));
        assert_eq!(sid_mismatch.kind(), pd);
        assert_eq!(
            sid_mismatch.to_string(),
            "named pipe server belongs to another user"
        );
        assert!(!is_outdated_pipe_server(&sid_mismatch));

        let other = map_server_sid_err(&denied("m"));
        assert_eq!(other.kind(), pd);
        assert!(!other.to_string().contains("belongs to another user"));
        assert!(!is_outdated_pipe_server(&other));
    }

    #[test]
    fn owner_only_sd_and_private_dir_enforce_strict_owner_dacl() {
        let sid = current_user_sid_string().unwrap();
        let sd = OwnerOnlySd::for_user_ace("A;;GA").unwrap();
        let (mut po, mut len, rsd) = (ptr::null_mut::<u16>(), 0u32, sd.raw_descriptor());
        // SAFETY: `rsd` is valid (`SDDL_REVISION_1` = 1, `OWNER | DACL` = 5).
        let ok = unsafe { sd_to_sddl(rsd, 1, 5, &raw mut po, &raw mut len) };
        assert_ne!(ok, 0);
        let _guard = LocalMem(po.cast());
        // SAFETY: `sd_to_sddl` returns NUL-terminated UTF-16.
        let got = unsafe { decode_wide_nul(po) };
        assert_eq!(got, format!("O:{sid}D:P(A;;GA;;;{sid})"));
        let (me, pd) = (std::process::id(), K::PermissionDenied);
        let base_dir = tempfile::tempdir().unwrap();
        let base = base_dir.path();
        let nested = base.join("fresh-home").join("run");
        ensure_private_dir(&nested).unwrap();
        ensure_private_dir(&nested).unwrap();
        let tok_path = nested.join("token");
        let mut tok = create_private_file_new(&tok_path).unwrap();
        tok.write_all(b"tok").unwrap();
        verify_private_handle(&tok, false).unwrap();
        let lock_path = nested.join("fleetd.lock");
        let lk = open_private_file(&lock_path, true).unwrap();
        lk.try_lock().unwrap();
        // Held lock rejects rename and unlink while another private open can still probe it.
        assert_eq!(
            std::fs::rename(&lock_path, nested.join("moved.lock"))
                .unwrap_err()
                .raw_os_error(),
            Some(32)
        );
        assert_eq!(
            std::fs::remove_file(&lock_path).unwrap_err().raw_os_error(),
            Some(32)
        );
        let probe = open_private_file(&lock_path, false).unwrap();
        assert!(matches!(
            probe.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(probe);
        let hl = nested.join("token.hl");
        std::fs::hard_link(&tok_path, &hl).unwrap();
        drop((tok, lk));
        let lk_err = |p: &Path, c| open_private_file(p, c).unwrap_err().kind();
        let sp_err = |pid, exp| verify_server_pid_and_sid(pid, exp).unwrap_err().kind();
        let (ab, mp) = (K::ConnectionAborted, |e| map_server_sid_err(&e).kind());
        let (no, nx) = (nested.join("no"), me.wrapping_add(4));
        assert_eq!((lk_err(&hl, false), lk_err(&no, false)), (pd, K::NotFound));
        assert_eq!(open_private_read(&hl).unwrap_err().kind(), pd);
        assert_eq!(open_private_append(&hl).unwrap_err().kind(), pd);
        std::fs::remove_file(&hl).unwrap();
        let mut rd = open_private_read(&tok_path).unwrap();
        let mut buf = Vec::new();
        rd.read_to_end(&mut buf).unwrap();
        assert_eq!(buf, b"tok");
        drop(rd);
        assert_eq!((sp_err(0x7fff_fff0, None), sp_err(me, Some(0))), (ab, pd));
        assert_eq!((sp_err(me, Some(nx)), sp_err(0, None)), (ab, pd));
        assert_eq!((mp(os_err(5)), mp(denied("m"))), (pd, pd));
        assert_eq!(verify_server_pid_and_sid(me, Some(me)).unwrap().0, me);
        let bad_lk = base.join("unsafe.lock");
        std::fs::write(&bad_lk, b"").unwrap();
        assert_eq!((lk_err(&bad_lk, true), lk_err(&bad_lk, false)), (pd, pd));
        assert_eq!(open_private_read(&bad_lk).unwrap_err().kind(), pd);
        assert_eq!(open_private_append(&bad_lk).unwrap_err().kind(), pd);
        if Path::new("../../target").is_dir() {
            let rr = Path::new("../../target").join(format!("fleet-acl-{me}"));
            let _ = std::fs::remove_dir_all(&rr);
            let rel = rr.join("run");
            assert!(!rel.is_absolute());
            ensure_private_dir(&rel).unwrap();
            ensure_private_dir(&rel).unwrap();
            let _ = std::fs::remove_dir_all(&rr);
        }
        let deny = |p: &Path| assert_eq!(ensure_private_dir(p).unwrap_err().kind(), pd);
        let (target, junc, inh) = (base.join("jt"), base.join("junc"), base.join("inh"));
        std::fs::create_dir_all(target.join("sub")).unwrap();
        ensure_private_dir(&target.join("priv")).unwrap();
        drop(create_private_file_new(&target.join("priv").join("f")).unwrap());
        create_junction(&junc, &target).unwrap();
        for s in ["", "c", r"sub\c", "priv"] {
            deny(&junc.join(s));
        }
        let jfile = junc.join("priv").join("f");
        assert_eq!(lk_err(&junc, false), pd);
        assert_eq!(lk_err(&jfile, false), pd);
        assert_eq!(lk_err(&jfile, true), pd);
        assert_eq!(open_private_read(&jfile).unwrap_err().kind(), pd);
        assert_eq!(open_private_append(&jfile).unwrap_err().kind(), pd);
        assert_eq!(
            create_private_file_new(&junc.join("priv").join("new"))
                .unwrap_err()
                .kind(),
            pd
        );
        let _ = std::fs::remove_dir(&junc);

        // Plain user-created directory is tightened to a protected owner-only DACL.
        std::fs::create_dir(&inh).unwrap();
        assert_eq!(
            verify_private_handle(&win_fs::open_dir_walk_no_follow(&inh).unwrap(), true)
                .unwrap_err()
                .kind(),
            pd
        );
        ensure_private_dir(&inh).unwrap();
        verify_private_handle(&win_fs::open_dir_walk_no_follow(&inh).unwrap(), true).unwrap();

        // Strict handle check rejects deny, no-propagate, and admin ACEs.
        for (nm, ac) in [
            ("deny", format!("(D;;FR;;;WD)(A;OICI;FA;;;{sid})")),
            ("np", format!("(A;OICINP;FA;;;{sid})")),
            ("ba", format!("(A;OICI;FA;;;{sid})(A;OICI;FA;;;BA)")),
        ] {
            let dir_h = create_dir_with_sddl(&base.join(nm), &format!("O:{sid}D:P{ac}"));
            assert_eq!(verify_private_handle(&dir_h, true).unwrap_err().kind(), pd);
        }

        // Directories with untrusted write/permission ACEs or a null DACL are refused.
        for (nm, sddl) in [
            (
                "wd_write",
                format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;FW;;;WD)"),
            ),
            (
                "bu_write",
                format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;FW;;;BU)"),
            ),
            (
                "wd_wdac",
                format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;WD;;;WD)"),
            ),
            ("null_dacl", format!("O:{sid}D:NO_ACCESS_CONTROL")),
        ] {
            let dir = base.join(nm);
            let dir_h = create_dir_with_sddl(&dir, &sddl);
            drop(dir_h);
            deny(&dir);
        }

        // Append-only handle writes at offset 0 after external truncation with zero NULs.
        let app_path = nested.join("append.log");
        drop(open_private_file(&app_path, true).unwrap());
        let mut app = open_private_append(&app_path).unwrap();
        app.write_all(b"before\n").unwrap();
        open_private_file(&app_path, false)
            .unwrap()
            .set_len(0)
            .unwrap();
        app.write_all(b"after\n").unwrap();
        drop(app);
        assert_eq!(std::fs::read(&app_path).unwrap(), b"after\n");
    }

    fn handle_sddl(file: &File) -> String {
        let (sd, _, _, _guard) = query_owner_and_dacl(file).unwrap();
        let (mut po, mut len) = (ptr::null_mut::<u16>(), 0u32);
        // SAFETY: `sd` is valid inside `_guard` (`SDDL_REVISION_1` = 1, `OWNER | DACL` = 5).
        let ok = unsafe { sd_to_sddl(sd, 1, 5, &raw mut po, &raw mut len) };
        assert_ne!(ok, 0);
        let _sddl_guard = LocalMem(po.cast());
        // SAFETY: `sd_to_sddl` returns NUL-terminated UTF-16.
        unsafe { decode_wide_nul(po) }
    }

    #[test]
    fn dot_segments_in_absolute_paths_and_prefix_rejections() {
        let base_dir = tempfile::tempdir().unwrap();
        let base = base_dir.path();
        let dotted_home = base.join(".").join("sub").join("..").join("dot-home");
        assert!(dotted_home.is_absolute());
        let dotted_run = dotted_home.join(".").join("run");
        ensure_private_dir(&dotted_home).unwrap();
        ensure_private_dir(&dotted_run).unwrap();

        let new_file = dotted_run.join(".").join("created.dat");
        let mut f = create_private_file_new(&new_file).unwrap();
        f.write_all(b"ok").unwrap();
        drop(f);
        let mut rd = open_private_read(&new_file).unwrap();
        let mut buf = Vec::new();
        rd.read_to_end(&mut buf).unwrap();
        assert_eq!(buf, b"ok");
        drop(rd);

        let lk_path = dotted_run.join("sub").join("..").join("dot.lock");
        let lk = open_private_file(&lk_path, true).unwrap();
        lk.try_lock().unwrap();
        drop(lk);
        let mut app = open_private_append(&lk_path).unwrap();
        app.write_all(b"x").unwrap();
        drop(app);

        let raw = base.to_string_lossy();
        let plain = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        let plain_fwd = plain.replace('\\', "/");
        for rejected in [
            std::path::PathBuf::from(format!(r"\\?\{plain}\sub\..\bad")),
            std::path::PathBuf::from(format!("//?/{plain_fwd}/sub/../bad")),
            std::path::PathBuf::from(r"\\.\NUL"),
            std::path::PathBuf::from("//./NUL"),
        ] {
            assert_eq!(
                ensure_private_dir(&rejected).unwrap_err().kind(),
                K::InvalidInput
            );
        }
    }

    #[test]
    fn ensure_private_dir_refuses_explicit_deny_ace_and_leaves_dacl_unchanged() {
        let sid = current_user_sid_string().unwrap();
        let base_dir = tempfile::tempdir().unwrap();
        let base = base_dir.path();
        for (nm, ac) in [
            ("deny_wd", format!("(D;;0x2;;;WD)(A;OICI;FA;;;{sid})")),
            ("deny_owner", format!("(D;;0x2;;;{sid})(A;OICI;FA;;;{sid})")),
        ] {
            let dir = base.join(nm);
            let dir_h = create_dir_with_sddl(&dir, &format!("O:{sid}D:P{ac}"));
            let before = handle_sddl(&dir_h);
            drop(dir_h);
            assert_eq!(
                ensure_private_dir(&dir).unwrap_err().kind(),
                K::PermissionDenied
            );
            let after_h = win_fs::open_dir_walk_no_follow(&dir).unwrap();
            assert_eq!(handle_sddl(&after_h), before);
        }
    }

    #[test]
    fn private_file_opens_reject_parent_with_untrusted_delete_child_ace() {
        let sid = current_user_sid_string().unwrap();
        let base_dir = tempfile::tempdir().unwrap();
        let dir = base_dir.path().join("shared_parent");
        // Grant `Everyone` `FILE_DELETE_CHILD` (0x40) on the parent directory.
        let dir_h = create_dir_with_sddl(
            &dir,
            &format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;;0x40;;;WD)"),
        );
        let file_sd = OwnerOnlySd::for_user_ace("A;;FA").unwrap();
        // SAFETY: `file_sd.raw_descriptor()` is a valid self-relative SD alive for the call.
        let existing = unsafe {
            win_fs::open_child_no_follow_sd(
                &dir_h,
                OsStr::new("existing.dat"),
                PRIVATE_CREATE_ACCESS | win_fs::DELETE,
                0,
                win_fs::ChildDisposition::CreateNew,
                win_fs::ChildKind::File,
                file_sd.raw_descriptor(),
            )
        }
        .unwrap();
        drop((existing, dir_h));

        let pd = K::PermissionDenied;
        let existing_path = dir.join("existing.dat");
        assert_eq!(
            create_private_file_new(&dir.join("new.dat"))
                .unwrap_err()
                .kind(),
            pd
        );
        assert_eq!(
            open_private_file(&existing_path, false).unwrap_err().kind(),
            pd
        );
        assert_eq!(
            open_private_file(&existing_path, true).unwrap_err().kind(),
            pd
        );
        assert_eq!(open_private_read(&existing_path).unwrap_err().kind(), pd);
        assert_eq!(open_private_append(&existing_path).unwrap_err().kind(), pd);
    }

    #[test]
    fn parallel_first_time_lock_creation_retries_sharing_contention() {
        struct BarrierGuard<'a>(&'a Barrier);
        impl Drop for BarrierGuard<'_> {
            fn drop(&mut self) {
                self.0.wait();
            }
        }
        use std::sync::{Arc, Barrier, mpsc};
        use std::time::Duration;

        let base_dir = tempfile::tempdir().unwrap();
        let run_dir = base_dir.path().join("run");
        ensure_private_dir(&run_dir).unwrap();

        // Deterministic hold during exclusive first-time creation.
        let lock_a = run_dir.join("hold.lock");
        let (tx, rx) = mpsc::channel();
        let lock_a_creator = lock_a.clone();
        let creator = std::thread::spawn(move || {
            ON_CREATE_HOLD.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    tx.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(40));
                }));
            });
            open_private_file(&lock_a_creator, true)
        });
        rx.recv().unwrap();
        let lock_a_probe = lock_a.clone();
        let prober = std::thread::spawn(move || open_private_file(&lock_a_probe, false));
        let opener = open_private_file(&lock_a, true);
        drop((
            creator.join().unwrap().unwrap(),
            prober.join().unwrap().unwrap(),
            opener.unwrap(),
        ));

        // Multi-thread first-time lock creation storm with zero sharing errors.
        let lock_b = Arc::new(run_dir.join("storm.lock"));
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let p = Arc::clone(&lock_b);
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                let mut held: Option<File> = None;
                let release = BarrierGuard(&b);
                let res: Result<bool, String> = match open_private_file(&p, true) {
                    Ok(f) => match f.try_lock() {
                        Ok(()) => {
                            held = Some(f);
                            Ok(true)
                        }
                        Err(std::fs::TryLockError::WouldBlock) => {
                            held = Some(f);
                            Ok(false)
                        }
                        Err(std::fs::TryLockError::Error(err)) => Err(format!("lock error: {err}")),
                    },
                    Err(err) => Err(format!("open error: {err}")),
                };
                drop(release);
                drop(held);
                res
            }));
        }
        let outcomes: Vec<Result<bool, String>> =
            handles.into_iter().map(|h| h.join().unwrap()).collect();
        for outcome in &outcomes {
            assert!(outcome.is_ok(), "worker failed: {outcome:?}");
        }
        let locked_count = outcomes
            .into_iter()
            .filter(|outcome| matches!(outcome, Ok(true)))
            .count();
        assert_eq!(locked_count, 1);
    }

    #[test]
    fn ensure_private_dir_refuses_restricted_owner_dacl_without_widening() {
        let sid = current_user_sid_string().unwrap();
        let base_dir = tempfile::tempdir().unwrap();
        let base = base_dir.path();
        for (nm, sddl) in [
            ("ro_owner", format!("O:{sid}D:P(A;OICI;FR;;;{sid})")),
            ("empty_dacl", format!("O:{sid}D:P")),
            ("no_inherit", format!("O:{sid}D:P(A;;FA;;;{sid})")),
            ("no_prop", format!("O:{sid}D:P(A;OICINP;FA;;;{sid})")),
            ("oi_only", format!("O:{sid}D:P(A;OI;FA;;;{sid})")),
        ] {
            let dir = base.join(nm);
            let dir_h = create_dir_with_sddl(&dir, &sddl);
            let before = handle_sddl(&dir_h);
            assert_eq!(
                ensure_private_dir(&dir).unwrap_err().kind(),
                K::PermissionDenied,
                "case {nm} should be refused"
            );
            assert_eq!(handle_sddl(&dir_h), before, "case {nm} DACL mutated");
            win_fs::delete_handle(&dir_h).unwrap();
        }
        // Unexpected principal with read-only ACE (e.g. OWNER RIGHTS `OW`) must not be stripped.
        let ow_dir = base.join("owner_rights");
        let ow_h = create_dir_with_sddl(
            &ow_dir,
            &format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;FR;;;OW)"),
        );
        let ow_before = handle_sddl(&ow_h);
        drop(ow_h);
        assert_eq!(
            ensure_private_dir(&ow_dir).unwrap_err().kind(),
            K::PermissionDenied,
            "case owner_rights should be refused"
        );
        let ow_after = handle_sddl(&win_fs::open_dir_walk_no_follow(&ow_dir).unwrap());
        assert_eq!(ow_after, ow_before, "case owner_rights DACL mutated");
    }

    #[test]
    fn retry_sharing_until_respects_deadline_and_no_retry_read_fails_immediately() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        use std::time::{Duration, Instant};

        // Expired deadline runs one attempt and zero retries.
        let mut attempts = 0usize;
        let err = retry_sharing_until(Instant::now(), || {
            attempts += 1;
            Err::<(), _>(io::Error::from_raw_os_error(32))
        })
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32));
        assert_eq!(attempts, 1);

        // Attempt crossing the deadline starts zero further retries.
        let mut crossed_attempts = 0usize;
        let err = retry_sharing_until(Instant::now() + Duration::from_millis(10), || {
            crossed_attempts += 1;
            std::thread::sleep(Duration::from_millis(20));
            Err::<(), _>(io::Error::from_raw_os_error(32))
        })
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32));
        assert_eq!(crossed_attempts, 1);

        // Short budget bounds total retries and finishes well below the default 250ms budget.
        let budget_start = Instant::now();
        let mut short_attempts = 0usize;
        let err = retry_sharing_until(budget_start + Duration::from_millis(25), || {
            short_attempts += 1;
            Err::<(), _>(io::Error::from_raw_os_error(32))
        })
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32));
        assert!((1..=7).contains(&short_attempts));
        assert!(budget_start.elapsed() < Duration::from_millis(150));

        // Single-attempt private read fails on an exclusive handle without sleeping.
        let base_dir = tempfile::tempdir().unwrap();
        let run_dir = base_dir.path().join("run");
        ensure_private_dir(&run_dir).unwrap();
        let excl_path = run_dir.join("excl.stderr");
        let excl = create_private_file_new(&excl_path).unwrap();
        let start = Instant::now();
        let err = open_private_read_no_retry(&excl_path).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32));
        assert!(start.elapsed() < Duration::from_millis(100));
        drop(excl);
        let (n, d) = (AtomicUsize::new(0), run_dir.ancestors().count() - 1);
        let run = |f: &dyn Fn() -> bool| open_private_read_no_retry_checked(&excl_path, f);
        drop(run(&|| n.fetch_add(1, Relaxed) < usize::MAX).unwrap());
        // 1 full_path + 4 root + 6*d dir walk + 17 parent verify + 3 leaf open + 13 leaf verify.
        assert_eq!(n.load(Relaxed), 38 + 6 * d);
        for stop in 0..n.load(Relaxed) {
            let c = AtomicUsize::new(0);
            let k = run(&|| c.fetch_add(1, Relaxed) < stop).unwrap_err().kind();
            assert!(k == io::ErrorKind::TimedOut && c.load(Relaxed) == stop + 1);
        }
        let check_at = |stop, f: &dyn Fn(Step<'_>) -> io::Result<()>| {
            let c = AtomicUsize::new(0);
            let r = f(&|| {
                (c.fetch_add(1, Relaxed) < stop)
                    .then_some(())
                    .ok_or_else(|| io::Error::from(K::TimedOut))
            });
            (r, c.load(Relaxed))
        };
        let sid_f = |s: Step<'_>| current_user_sid_checked(s).map(|_| ());
        for stop in 0..3 {
            let (r, cnt) = check_at(stop, &sid_f);
            assert!(r.unwrap_err().kind() == K::TimedOut && cnt == stop + 1);
        }
        assert!(check_at(3, &sid_f).0.is_ok() && check_at(3, &sid_f).1 == 3);
        for bad in [Path::new(""), Path::new("a\0b")] {
            let (r, _) = check_at(2, &|s| full_path_cap(bad, 4, s).map(|_| ()));
            assert_eq!(r.unwrap_err().kind(), K::InvalidInput);
        }
        let excl_fp = |s: Step<'_>| full_path_cap(&excl_path, 4, s).map(|_| ());
        for stop in 0..2 {
            let (r, cnt) = check_at(stop, &excl_fp);
            assert!(r.unwrap_err().kind() == K::TimedOut && cnt == stop + 1);
        }
        assert!(check_at(2, &excl_fp).0.is_ok() && check_at(2, &excl_fp).1 == 2);
        let sid = current_user_sid_string().unwrap();
        let ba_dir = base_dir.path().join("ba_parent");
        let sddl = format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;;FR;;;BA)");
        drop(create_dir_with_sddl(&ba_dir, &sddl));
        let ba_file = ba_dir.join("leaf.dat");
        drop(create_private_file_new(&ba_file).unwrap());
        let (bn, ba_run) = (AtomicUsize::new(0), |f: &dyn Fn() -> bool| {
            open_private_read_no_retry_checked(&ba_file, f)
        });
        drop(ba_run(&|| bn.fetch_add(1, Relaxed) < usize::MAX).unwrap());
        assert_eq!(bn.load(Relaxed), 44 + 6 * d);
        for stop in (bn.load(Relaxed) - 18)..bn.load(Relaxed) {
            let c = AtomicUsize::new(0);
            let k = ba_run(&|| c.fetch_add(1, Relaxed) < stop)
                .unwrap_err()
                .kind();
            assert!(k == K::TimedOut && c.load(Relaxed) == stop + 1);
        }
        let _ = (
            std::fs::remove_file(&ba_file).unwrap(),
            std::fs::remove_dir(&ba_dir).unwrap(),
            std::fs::remove_file(&excl_path).unwrap(),
            std::fs::remove_dir(&run_dir).unwrap(),
        );
    }

    #[test]
    fn lock_holder_range_locks_and_process_creation_time_contract() {
        use std::os::windows::io::AsHandle as _;
        let base = tempfile::tempdir().unwrap();
        let run = base.path().join("run");
        ensure_private_dir(&run).unwrap();
        let dir = win_fs::open_dir_walk_no_follow(&run).unwrap();
        let lp = run.join("fleetd.lock");

        let now = Instant::now();
        let lk = open_exclusive_lock_file_in_dir(&dir, OsStr::new("fleetd.lock"), now).unwrap();
        let err =
            open_exclusive_lock_file_in_dir(&dir, OsStr::new("fleetd.lock"), now).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32));

        let ct = current_process_creation_time().unwrap();
        assert_ne!(ct, 0);
        let me = verify_process_same_user_access(std::process::id(), 0x0010_1000).unwrap();
        assert_eq!(process_creation_time(me.as_handle()).unwrap(), ct);
        assert!(is_process_handle_alive(me.as_handle()));

        let h1 = LockHolder {
            pid: std::process::id(),
            creation_time: ct,
            pipe: r"\\.\pipe\fleetd-0123456789abcdef0123456789abcdef".into(),
            instance_id: "ab".repeat(32),
        };
        assert!(try_lock_range(&lk, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, true).unwrap());
        assert!(try_lock_range(&lk, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, true).unwrap());
        h1.write_to_file(&lk).unwrap();
        assert!(try_lock_range(&lk, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, true).unwrap());
        unlock_range(&lk, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();

        let rd = open_private_read_until(&lp, Instant::now() + SHARING_RETRY_BUDGET).unwrap();
        assert!(!try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap());
        assert!(!try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap());
        assert!(try_lock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN, false).unwrap());
        unlock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN).unwrap();
        assert!(try_lock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false).unwrap());
        assert!(!try_lock_range(&lk, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, true).unwrap());
        let raw = read_lock_holder_bytes(&rd).unwrap().unwrap();
        assert_eq!(LockHolder::parse(&raw), Some(h1.clone()));
        unlock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();

        let h2 = LockHolder {
            pipe: r"\\.\pipe\fleetd-fedcba9876543210fedcba9876543210".into(),
            ..h1
        };
        assert!(try_lock_range(&lk, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, true).unwrap());
        h2.write_to_file(&lk).unwrap();
        unlock_range(&lk, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();
        let raw2 = read_lock_holder_bytes(&rd).unwrap().unwrap();
        assert_eq!(LockHolder::parse(&raw2), Some(h2));
        assert_eq!(
            read_lock_holder_bytes_checked(&rd, &|| false)
                .unwrap_err()
                .kind(),
            K::TimedOut
        );

        unlock_range(&lk, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN).unwrap();
        unlock_range(&lk, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN).unwrap();
        assert!(try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap());
        unlock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN).unwrap();
        assert!(try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap());
        unlock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN).unwrap();
        assert!(LockHolder::parse(b"").is_none());
        assert!(
            LockHolder::parse(br#"{"pid":0,"creation_time":1,"pipe":"p","instance_id":"00"}"#)
                .is_none()
        );
        let out = outdated_pipe_server_pid(1, 2);
        assert_eq!(out.kind(), K::ConnectionAborted);
        assert!(is_outdated_pipe_server(&out));
        let pub_err = outdated_pipe_server_publishing();
        assert_eq!(pub_err.kind(), K::ConnectionAborted);
        assert!(is_outdated_pipe_server(&pub_err));

        // Full 4096-byte record reads strictly within [0, 4096) while markers 4096/4097 are locked.
        assert!(try_lock_range(&lk, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, true).unwrap());
        assert!(try_lock_range(&lk, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, true).unwrap());
        (&lk).seek(SeekFrom::Start(0)).unwrap();
        (&lk).write_all(&vec![b'x'; MAX_LOCK_HOLDER_BYTES]).unwrap();
        lk.set_len(MAX_LOCK_HOLDER_BYTES as u64).unwrap();
        assert!(try_lock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false).unwrap());
        let full = read_lock_holder_bytes(&rd).unwrap().unwrap();
        assert_eq!(full.len(), MAX_LOCK_HOLDER_BYTES);
        unlock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();
        lk.set_len((MAX_LOCK_HOLDER_BYTES + 1) as u64).unwrap();
        assert!(read_lock_holder_bytes(&rd).unwrap().is_none());
        unlock_range(&lk, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN).unwrap();
        unlock_range(&lk, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN).unwrap();
    }

    #[test]
    fn create_private_file_new_in_uses_pinned_parent_and_rejects_existing() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("pinned");
        ensure_private_dir(&dir).unwrap();
        let target = dir.join("entry.dat");
        let (parent, leaf) = win_fs::open_parent_and_leaf_no_follow(&target).unwrap();
        let file = create_private_file_new_in(parent.dir(), &leaf).unwrap();
        verify_private_handle(&file, false).unwrap();
        let dup = create_private_file_new_in(parent.dir(), &leaf).unwrap_err();
        assert_eq!(dup.kind(), io::ErrorKind::AlreadyExists);
    }

    fn create_file_with_sddl(path: &Path, sddl: &str) {
        let abs = resolve_walk_path(path).unwrap();
        let (parent, leaf) = win_fs::open_parent_and_leaf_no_follow(&abs).unwrap();
        let sd = OwnerOnlySd::from_sddl(sddl).unwrap();
        // SAFETY: `sd.raw_descriptor()` is a valid descriptor alive for the call.
        drop(
            unsafe {
                win_fs::open_child_no_follow_sd(
                    parent.dir(),
                    &leaf,
                    PRIVATE_CREATE_ACCESS | win_fs::DELETE,
                    win_fs::SHARE_ALL,
                    win_fs::ChildDisposition::CreateNew,
                    win_fs::ChildKind::File,
                    sd.raw_descriptor(),
                )
            }
            .unwrap(),
        );
    }

    #[test]
    fn ensure_private_existing_file_updates_inherited_and_rejects_foreign_acls() {
        let sid = current_user_sid_string().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        std::fs::create_dir(&store_dir).unwrap();
        assert_eq!(
            ensure_private_existing_file(&store_dir.join("absent.lock")).unwrap(),
            None
        );

        let inherited = store_dir.join("inherited.lock");
        std::fs::write(&inherited, b"keep").unwrap();
        let before_id = win_fs::file_identity(
            &win_fs::open_file_walk_no_follow(
                &inherited,
                win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                win_fs::SHARE_ALL,
            )
            .unwrap(),
        )
        .unwrap()
        .stable_id()
        .unwrap();
        assert_eq!(
            ensure_private_existing_file(&inherited).unwrap(),
            Some(before_id)
        );
        let opened = open_private_file(&inherited, false).unwrap();
        verify_private_handle(&opened, false).unwrap();
        assert_eq!(
            win_fs::file_identity(&opened).unwrap().stable_id().unwrap(),
            before_id
        );
        drop(opened);
        assert_eq!(std::fs::read(&inherited).unwrap(), b"keep");
        // Parent directory keeps its inherited DACL.
        assert!(
            verify_private_handle(&win_fs::open_dir_walk_no_follow(&store_dir).unwrap(), true)
                .is_err()
        );
        // Repeated call on already-private file is idempotent.
        assert_eq!(
            ensure_private_existing_file(&inherited).unwrap(),
            Some(before_id)
        );

        // Multi-link inherited file is refused and keeps its original ACL.
        let linked = store_dir.join("linked.lock");
        let alias = store_dir.join("linked.alias");
        std::fs::write(&linked, b"hl").unwrap();
        std::fs::hard_link(&linked, &alias).unwrap();
        assert_eq!(
            ensure_private_existing_file(&linked).unwrap_err().kind(),
            K::PermissionDenied
        );
        std::fs::remove_file(&alias).unwrap();

        // Files with foreign ACEs, deny ACEs, null DACL, or non-owner protected DACL are refused.
        for (name, sddl) in [
            ("wd", format!("O:{sid}D:(A;;FA;;;{sid})(A;;FR;;;WD)")),
            ("bu", format!("O:{sid}D:(A;;FA;;;{sid})(A;;FW;;;BU)")),
            ("deny", format!("O:{sid}D:(D;;FR;;;WD)(A;;FA;;;{sid})")),
            ("null", format!("O:{sid}D:NO_ACCESS_CONTROL")),
            ("prot_ba", format!("O:{sid}D:P(A;;FA;;;{sid})(A;;FA;;;BA)")),
        ] {
            let p = store_dir.join(format!("{name}.lock"));
            create_file_with_sddl(&p, &sddl);
            assert_eq!(
                ensure_private_existing_file(&p).unwrap_err().kind(),
                K::PermissionDenied,
                "{name}"
            );
        }

        // Inherited file inside an untrusted writable parent directory is refused.
        let untrusted_dir = dir.path().join("untrusted");
        drop(create_dir_with_sddl(
            &untrusted_dir,
            &format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;FW;;;WD)"),
        ));
        let in_untrusted = untrusted_dir.join("lock");
        std::fs::write(&in_untrusted, b"x").unwrap();
        assert_eq!(
            ensure_private_existing_file(&in_untrusted)
                .unwrap_err()
                .kind(),
            K::PermissionDenied
        );
    }

    #[test]
    fn ensure_private_existing_file_handles_concurrent_acl_upgrade_interleavings() {
        use std::cell::Cell;
        use std::rc::Rc;

        struct StageHookGuard;
        impl Drop for StageHookGuard {
            fn drop(&mut self) {
                ON_EXISTING_FILE_STAGE.with(|slot| *slot.borrow_mut() = None);
            }
        }

        fn run_with_stage_hook(
            path: &Path,
            cb: impl FnMut(ExistingFileStage) + 'static,
        ) -> io::Result<Option<win_fs::StableFileId>> {
            let _guard = StageHookGuard;
            ON_EXISTING_FILE_STAGE.with(|slot| *slot.borrow_mut() = Some(Box::new(cb)));
            ensure_private_existing_file(path)
        }

        fn make_inherited(dir: &Path, name: &str) -> (std::path::PathBuf, win_fs::StableFileId) {
            let path = dir.join(name);
            std::fs::write(&path, b"lock").unwrap();
            let id = win_fs::file_identity(
                &win_fs::open_file_walk_no_follow(
                    &path,
                    win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                    win_fs::SHARE_ALL,
                )
                .unwrap(),
            )
            .unwrap()
            .stable_id()
            .unwrap();
            (path, id)
        }

        let sid = current_user_sid_string().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("concurrent");
        std::fs::create_dir(&store_dir).unwrap();

        // Another opener upgrades the file before the initial snapshot runs.
        let (before_init, before_init_id) = make_inherited(&store_dir, "before-init.lock");
        let (snaps, reopened, applied) = (
            Rc::new(Cell::new(0usize)),
            Rc::new(Cell::new(false)),
            Rc::new(Cell::new(false)),
        );
        let (p1, s1, r1, a1) = (
            before_init.clone(),
            Rc::clone(&snaps),
            Rc::clone(&reopened),
            Rc::clone(&applied),
        );
        let res = run_with_stage_hook(&before_init, move |stage| match stage {
            ExistingFileStage::BeforeInitialClassify => {
                assert_eq!(
                    ensure_private_existing_file(&p1).unwrap(),
                    Some(before_init_id)
                );
            }
            ExistingFileStage::AfterSnapshot => s1.set(s1.get() + 1),
            ExistingFileStage::BeforeReopenClassify => r1.set(true),
            ExistingFileStage::BeforeApplyDacl => a1.set(true),
        })
        .unwrap();
        assert_eq!(res, Some(before_init_id));
        assert_eq!(snaps.get(), 1);
        assert!(!reopened.get());
        assert!(!applied.get());
        verify_private_handle(&open_private_file(&before_init, false).unwrap(), false).unwrap();

        // Another opener upgrades the file right after the initial snapshot is read.
        let (after_init, after_init_id) = make_inherited(&store_dir, "after-init.lock");
        let (snaps, reopened, applied) = (
            Rc::new(Cell::new(0usize)),
            Rc::new(Cell::new(false)),
            Rc::new(Cell::new(false)),
        );
        let (p2, s2, r2, a2) = (
            after_init.clone(),
            Rc::clone(&snaps),
            Rc::clone(&reopened),
            Rc::clone(&applied),
        );
        let res = run_with_stage_hook(&after_init, move |stage| match stage {
            ExistingFileStage::AfterSnapshot => {
                let n = s2.get() + 1;
                s2.set(n);
                if n == 1 {
                    assert_eq!(
                        ensure_private_existing_file(&p2).unwrap(),
                        Some(after_init_id)
                    );
                }
            }
            ExistingFileStage::BeforeReopenClassify => r2.set(true),
            ExistingFileStage::BeforeApplyDacl => a2.set(true),
            ExistingFileStage::BeforeInitialClassify => {}
        })
        .unwrap();
        assert_eq!(res, Some(after_init_id));
        assert_eq!(snaps.get(), 2);
        assert!(reopened.get());
        assert!(!applied.get());
        verify_private_handle(&open_private_file(&after_init, false).unwrap(), false).unwrap();

        // Another opener upgrades the file between initial classification and WRITE_DAC inspection.
        let (before_reopen, before_reopen_id) = make_inherited(&store_dir, "before-reopen.lock");
        let (snaps, reopened, applied) = (
            Rc::new(Cell::new(0usize)),
            Rc::new(Cell::new(false)),
            Rc::new(Cell::new(false)),
        );
        let (p3, s3, r3, a3) = (
            before_reopen.clone(),
            Rc::clone(&snaps),
            Rc::clone(&reopened),
            Rc::clone(&applied),
        );
        let res = run_with_stage_hook(&before_reopen, move |stage| match stage {
            ExistingFileStage::BeforeReopenClassify => {
                r3.set(true);
                assert_eq!(
                    ensure_private_existing_file(&p3).unwrap(),
                    Some(before_reopen_id)
                );
            }
            ExistingFileStage::AfterSnapshot => s3.set(s3.get() + 1),
            ExistingFileStage::BeforeApplyDacl => a3.set(true),
            ExistingFileStage::BeforeInitialClassify => {}
        })
        .unwrap();
        assert_eq!(res, Some(before_reopen_id));
        assert_eq!(snaps.get(), 2);
        assert!(reopened.get());
        assert!(!applied.get());
        verify_private_handle(&open_private_file(&before_reopen, false).unwrap(), false).unwrap();

        // Another opener upgrades the file right after the WRITE_DAC snapshot is read.
        let (after_reopen, after_reopen_id) = make_inherited(&store_dir, "after-reopen.lock");
        let (snaps, applied) = (Rc::new(Cell::new(0usize)), Rc::new(Cell::new(false)));
        let (p4, s4, a4) = (after_reopen.clone(), Rc::clone(&snaps), Rc::clone(&applied));
        let res = run_with_stage_hook(&after_reopen, move |stage| match stage {
            ExistingFileStage::AfterSnapshot => {
                let n = s4.get() + 1;
                s4.set(n);
                if n == 2 {
                    assert_eq!(
                        ensure_private_existing_file(&p4).unwrap(),
                        Some(after_reopen_id)
                    );
                }
            }
            ExistingFileStage::BeforeApplyDacl => a4.set(true),
            ExistingFileStage::BeforeInitialClassify | ExistingFileStage::BeforeReopenClassify => {}
        })
        .unwrap();
        assert_eq!(res, Some(after_reopen_id));
        assert_eq!(snaps.get(), 2);
        assert!(applied.get());
        verify_private_handle(&open_private_file(&after_reopen, false).unwrap(), false).unwrap();

        // A foreign protected DACL installed before WRITE_DAC inspection is refused unchanged.
        let (foreign_reopen, _) = make_inherited(&store_dir, "foreign-reopen.lock");
        let foreign_sddl = format!("O:{sid}D:P(A;;FA;;;{sid})(A;;FA;;;BA)");
        let applied = Rc::new(Cell::new(false));
        let (p5, a5, sddl5) = (
            foreign_reopen.clone(),
            Rc::clone(&applied),
            foreign_sddl.clone(),
        );
        let err = run_with_stage_hook(&foreign_reopen, move |stage| match stage {
            ExistingFileStage::BeforeReopenClassify => {
                let h = win_fs::open_file_walk_no_follow(
                    &p5,
                    WRITE_DAC | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE,
                    win_fs::SHARE_ALL,
                )
                .unwrap();
                let sd = OwnerOnlySd::from_sddl(&sddl5).unwrap();
                apply_protected_dacl(&h, sd.raw_descriptor()).unwrap();
            }
            ExistingFileStage::BeforeApplyDacl => a5.set(true),
            ExistingFileStage::BeforeInitialClassify | ExistingFileStage::AfterSnapshot => {}
        })
        .unwrap_err();
        assert_eq!(err.kind(), K::PermissionDenied);
        assert!(!applied.get());
        let check_h = win_fs::open_file_walk_no_follow(
            &foreign_reopen,
            win_fs::READ_CONTROL | win_fs::SYNCHRONIZE,
            win_fs::SHARE_ALL,
        )
        .unwrap();
        assert_eq!(handle_sddl(&check_h), foreign_sddl);
    }

    #[test]
    fn ensure_private_empty_dir_narrows_inherited_foreign_read_and_rejects_unsafe_cases() {
        let sid = current_user_sid_string().unwrap();
        let base_dir = tempfile::tempdir().unwrap();
        let base = base_dir.path();

        // Parent with foreign read; empty child inherits foreign read ACE.
        let parent = base.join("shared_parent");
        drop(create_dir_with_sddl(
            &parent,
            &format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;FR;;;WD)"),
        ));
        let inherited = parent.join("bench_home");
        std::fs::create_dir(&inherited).unwrap();
        ensure_private_empty_dir(&inherited).unwrap();
        let secured = win_fs::open_dir_walk_no_follow(&inherited).unwrap();
        verify_private_handle(&secured, true).unwrap();
        drop(secured);

        // Non-empty directory with foreign read is rejected without mutating DACL.
        let nonempty = parent.join("nonempty");
        std::fs::create_dir(&nonempty).unwrap();
        std::fs::write(nonempty.join("existing.txt"), b"keep").unwrap();
        let before_nonempty = handle_sddl(&win_fs::open_dir_walk_no_follow(&nonempty).unwrap());
        assert_eq!(
            ensure_private_empty_dir(&nonempty).unwrap_err().kind(),
            K::DirectoryNotEmpty
        );
        assert_eq!(
            handle_sddl(&win_fs::open_dir_walk_no_follow(&nonempty).unwrap()),
            before_nonempty
        );

        // Empty directory with foreign write or restricted owner is rejected without mutating DACL.
        for (nm, sddl) in [
            (
                "foreign_write",
                format!("O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;FW;;;WD)"),
            ),
            ("ro_owner", format!("O:{sid}D:P(A;OICI;FR;;;{sid})")),
        ] {
            let dir = base.join(nm);
            let h = create_dir_with_sddl(&dir, &sddl);
            let before = handle_sddl(&h);
            assert_eq!(
                ensure_private_empty_dir(&dir).unwrap_err().kind(),
                K::PermissionDenied,
                "case {nm} should be refused"
            );
            assert_eq!(handle_sddl(&h), before, "case {nm} DACL changed");
            win_fs::delete_handle(&h).unwrap();
        }

        // Non-local UNC paths are refused before opening handles or creating directories.
        for unc in [
            Path::new(r"\\127.0.0.1\nonexistent_fleet_share\bench"),
            Path::new(r"\\?\UNC\127.0.0.1\nonexistent_fleet_share\bench"),
        ] {
            assert_eq!(
                ensure_private_empty_dir(unc).unwrap_err().kind(),
                K::PermissionDenied,
                "case {unc:?} should be refused as non-local"
            );
            assert_eq!(
                ensure_local_existing_dir(unc).unwrap_err().kind(),
                K::PermissionDenied,
                "case {unc:?} should be refused as non-local temp parent"
            );
        }
        ensure_local_existing_dir(base).unwrap();
    }

    #[test]
    fn create_or_verify_private_child_dir_opens_and_releases_handle() {
        let tmp = tempfile::tempdir().unwrap();
        let parent_path = tmp.path().join("parent");
        ensure_private_dir(&parent_path).unwrap();
        let parent = win_fs::open_dir_walk_no_follow(&parent_path).unwrap();

        let created = create_or_verify_private_child_dir(&parent, OsStr::new("child")).unwrap();
        verify_private_handle(&created, true).unwrap();
        // While held exclusively by create_private_child_dir_new, delete is denied.
        let child_path = parent_path.join("child");
        assert!(std::fs::remove_dir(&child_path).is_err());
        drop(created);

        // Existing private directory verifies cleanly and releases on drop.
        let verified = create_or_verify_private_child_dir(&parent, OsStr::new("child")).unwrap();
        verify_private_handle(&verified, true).unwrap();
        drop(verified);
        drop(parent);

        let moved = parent_path.join("child-moved");
        std::fs::rename(&child_path, &moved).expect("child handle must release on drop");
        std::fs::remove_dir(&moved).expect("moved child must remove cleanly");
    }

    #[test]
    fn verify_handle_owner_current_user_accepts_own_and_rejects_system_file() {
        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn ConvertStringSidToSidW(string_sid: P16, sid: M) -> i32;
        }
        let sid_from_str = |s: &str| -> (LocalMem, Raw) {
            let wide: Vec<u16> = s.encode_utf16().chain([0]).collect();
            let mut raw: Raw = ptr::null_mut();
            // SAFETY: `wide` is NUL-terminated; Windows allocates `raw` via `LocalAlloc`.
            let ok = unsafe { ConvertStringSidToSidW(wide.as_ptr(), &raw mut raw) };
            nz(ok != 0 && !raw.is_null()).unwrap();
            (LocalMem(raw), raw)
        };

        let dir = tempfile::tempdir().unwrap();
        let acc = win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE;
        for name in ["own.db", "own.db-wal"] {
            let path = dir.path().join(name);
            std::fs::write(&path, b"db").unwrap();
            let h = win_fs::open_file_walk_no_follow(&path, acc, win_fs::SHARE_ALL).unwrap();
            verify_handle_owner_current_user(&h).unwrap();
        }

        // Owner check ignores inherited or explicit deny ACEs on user-owned files.
        let sid = current_user_sid_string().unwrap();
        let deny_p = dir.path().join("deny-ace.db");
        create_file_with_sddl(&deny_p, &format!("O:{sid}D:(D;;FW;;;BG)(A;;FA;;;{sid})"));
        let deny_h = win_fs::open_file_walk_no_follow(&deny_p, acc, win_fs::SHARE_ALL).unwrap();
        verify_handle_owner_current_user(&deny_h).unwrap();

        // A system-owned binary is rejected with PermissionDenied.
        let sys_p = win_fs::system_executable("kernel32.dll").unwrap();
        let sys_h = win_fs::open_file_walk_no_follow(&sys_p, acc, win_fs::SHARE_ALL).unwrap();
        assert_eq!(
            verify_handle_owner_current_user(&sys_h).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );

        // Accept TokenUser, TokenOwner, or BUILTIN\Administrators (elevated-to-normal open);
        // reject SYSTEM, TrustedInstaller, and unrelated user SIDs.
        let (_ub, usid) = current_user_sid().unwrap();
        let (_ob, osid) = current_owner_sid().unwrap();
        let (_, sys_ow, _, _g) = query_owner_and_dacl(&sys_h).unwrap();
        let (_ab, admin_sid) = sid_from_str("S-1-5-32-544");
        let (_sb, system_sid) = sid_from_str("S-1-5-18");
        let (_ob2, other_user_sid) = sid_from_str("S-1-5-21-1-2-3-1001");

        // Verify public verify_handle_owner_current_user accepts real TokenOwner when TokenUser
        // differs (override TokenUser only; TokenOwner remains real).
        {
            struct UserSidGuard;
            impl Drop for UserSidGuard {
                fn drop(&mut self) {
                    TEST_USER_SID_OVERRIDE.with(|c| c.set(ptr::null_mut()));
                }
            }
            let _ug = UserSidGuard;
            TEST_USER_SID_OVERRIDE.with(|c| c.set(other_user_sid));
            verify_handle_owner_current_user(&deny_h).unwrap();
            assert_eq!(
                verify_handle_owner_current_user(&sys_h).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }

        // Verify real GetSecurityInfo handle owner queries when TokenOwner differs from TokenUser
        // and is not BUILTIN\Administrators (using real kernel32.dll and user-owned handles).
        verify_handle_owner_against(&sys_h, usid, sys_ow).unwrap();
        verify_handle_owner_against(&deny_h, other_user_sid, usid).unwrap();
        let e = verify_handle_owner_against(&sys_h, usid, osid).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
        verify_user_or_default_owner(admin_sid, usid, usid).unwrap();
        verify_user_or_default_owner(usid, usid, sys_ow).unwrap();
        for rejected in [system_sid, other_user_sid, sys_ow] {
            assert_eq!(
                verify_user_or_default_owner(rejected, usid, osid)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::PermissionDenied
            );
        }
    }

    #[test]
    fn sealable_helpers_restrict_write_dac_to_staging_handles() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        ensure_private_dir(&root).unwrap();
        let parent = win_fs::open_dir_walk_no_follow(&root).unwrap();
        let set_ro = |h: &File, ro: bool| {
            let mut perms = h.metadata().unwrap().permissions();
            perms.set_readonly(ro);
            h.set_permissions(perms)
        };

        let plain_dir = create_private_child_dir_new(&parent, OsStr::new("plain-dir")).unwrap();
        assert_eq!(
            set_ro(&plain_dir, true).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            seal_private_dir_handle(&plain_dir).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let plain_file = create_private_file_new_in(&parent, OsStr::new("plain-file")).unwrap();
        assert_eq!(
            seal_private_file_handle(&plain_file).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );

        let stage_dir =
            create_sealable_private_child_dir_new(&parent, OsStr::new("stage-dir")).unwrap();
        set_ro(&stage_dir, true).unwrap();
        seal_private_dir_handle(&stage_dir).unwrap();
        unseal_private_dir_handle(&stage_dir).unwrap();
        set_ro(&stage_dir, false).unwrap();

        let stage_file =
            create_sealable_private_file_new_in(&parent, OsStr::new("stage-file")).unwrap();
        set_ro(&stage_file, true).unwrap();
        seal_private_file_handle(&stage_file).unwrap();
        unseal_private_file_handle(&stage_file).unwrap();
        set_ro(&stage_file, false).unwrap();
    }
}
