//! Windows owner-only security descriptors, private dirs/files, and pipe-server SID checks.
#![expect(unsafe_code, reason = "isolated Win32 FFI for owner-only IPC ACLs")]

use std::ffi::{OsStr, c_void};
use std::fs::{File, Metadata, OpenOptions};
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::ffi::OsStrExt as _;
use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::os::windows::io::{AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle};
use std::{io, path::Path, ptr};

type Raw = *mut c_void;
type M = *mut Raw;
type P16 = *const u16;
#[repr(C)]
struct Sa(u32, Raw, i32);
#[repr(C)]
struct Ace(u8, u8, u16, u32, u32);
#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetCurrentProcess() -> Raw;
    fn GetLastError() -> u32;
    fn LocalFree(mem: Raw) -> Raw;
    fn OpenProcess(access: u32, inherit: i32, pid: u32) -> Raw;
    fn GetNamedPipeServerProcessId(pipe: Raw, pid: *mut u32) -> i32;
    fn GetFileInformationByHandle(handle: Raw, info: *mut [u32; 13]) -> i32;
    fn CreateDirectoryW(path: P16, sa: *const Sa) -> i32;
    fn CreateFileW(p: P16, a: u32, s: u32, sa: *const Sa, c: u32, f: u32, t: Raw) -> Raw;
}
#[link(name = "advapi32")]
unsafe extern "system" {
    fn OpenProcessToken(proc_h: Raw, access: u32, tok: M) -> i32;
    fn GetTokenInformation(t: Raw, c: u32, i: Raw, l: u32, r: *mut u32) -> i32;
    fn EqualSid(a: Raw, b: Raw) -> i32;
    fn IsValidSid(sid: Raw) -> i32;
    fn GetLengthSid(sid: Raw) -> u32;
    fn ConvertSidToStringSidW(sid: Raw, out: *mut *mut u16) -> i32;
    #[link_name = "ConvertStringSecurityDescriptorToSecurityDescriptorW"]
    fn sddl_to_sd(s: P16, r: u32, sd: M, n: *mut u32) -> i32;
    fn GetSecurityInfo(h: Raw, t: u32, i: u32, o: M, g: M, d: M, s: M, sd: M) -> u32;
    fn GetSecurityDescriptorControl(sd: Raw, ctrl: *mut u16, rev: *mut u32) -> i32;
    fn GetAclInformation(acl: Raw, info: Raw, len: u32, class: u32) -> i32;
    fn GetAce(acl: Raw, index: u32, ace: M) -> i32;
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
    let (mut raw, mut buf, mut got) = (ptr::null_mut(), Box::new([0usize; 32]), 0u32);
    // SAFETY: `proc_h` is a valid process handle (`TOKEN_QUERY` = 0x0008).
    nz(unsafe { OpenProcessToken(proc_h, 0x0008, &raw mut raw) } != 0 && !raw.is_null())?;
    // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
    let tok = unsafe { OwnedHandle::from_raw_handle(raw) };
    let cap = u32::try_from(size_of::<[usize; 32]>()).unwrap_or(0);
    let (th, bp) = (tok.as_raw_handle(), buf.as_mut_ptr().cast());
    // SAFETY: `buf` is heap-allocated and word-aligned for `TOKEN_USER` (class 1).
    nz(unsafe { GetTokenInformation(th, 1, bp, cap, &raw mut got) } != 0)?;
    // SAFETY: `buf` holds `TOKEN_USER` whose first word is `User.Sid`.
    let sid = unsafe { *buf.as_ptr().cast::<Raw>() };
    let min = size_of::<Raw>() + size_of::<u32>();
    let ok = usize::try_from(got).unwrap_or(0) >= min && !sid.is_null();
    ok.then_some((buf, sid))
        .ok_or_else(|| io::Error::other("bad TOKEN_USER"))
}
fn current_user_sid() -> io::Result<(Box<[usize; 32]>, Raw)> {
    // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process.
    token_user_sid(unsafe { GetCurrentProcess() })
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
        }
    }
}

impl std::error::Error for OutdatedPipeServer {}

/// Reports whether `err` indicates that a named pipe server exited or changed PID.
#[must_use]
pub fn is_outdated_pipe_server(err: &io::Error) -> bool {
    matches!(err.get_ref(), Some(inner) if inner.is::<OutdatedPipeServer>())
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
    fn sa(&self) -> Sa {
        Sa(u32::try_from(size_of::<Sa>()).unwrap_or(0), self.0.0, 0)
    }
}

/// Strictly verifies `file` is a non-reparse file/dir owned by the current user with a protected
/// owner-only full-control DACL.
pub fn verify_private_handle(file: &File, expect_dir: bool) -> io::Result<()> {
    let chk = |ok: bool, msg| ok.then_some(()).ok_or_else(|| denied(msg));
    let (mut fi, fh) = (MaybeUninit::<[u32; 13]>::zeroed(), file.as_raw_handle());
    // SAFETY: `fh` is valid; `BY_HANDLE_FILE_INFORMATION` is 52 bytes (`[u32; 13]`).
    nz(unsafe { GetFileInformationByHandle(fh, fi.as_mut_ptr()) } != 0)?;
    // SAFETY: `GetFileInformationByHandle` succeeded (`[0]` = attrs, `[10]` = `nNumberOfLinks`).
    let f = unsafe { fi.assume_init() };
    let t_ok = (f[0] & 0x0400) == 0 && ((f[0] & 0x0010) != 0) == expect_dir;
    chk(t_ok && (expect_dir || f[10] == 1), "bad type or hard link")?;
    let ((_ub, usid), z, mp): (_, Raw, M) = (current_user_sid()?, ptr::null_mut(), ptr::null_mut());
    let (mut ow, mut dc, mut sd) = (z, z, z);
    // SAFETY: `SE_FILE_OBJECT` = 1, `OWNER | DACL` = 0x5; `sd` is freed by `LocalMem`.
    let st = unsafe { GetSecurityInfo(fh, 1, 5, &raw mut ow, mp, &raw mut dc, mp, &raw mut sd) };
    (st == 0).then_some(()).ok_or_else(|| os_err(st))?;
    let (_guard, mut ctrl, mut rev, mut info) = (LocalMem(sd), 0u16, 0u32, [0u32; 3]);
    // SAFETY: `ow`, `usid`, and `sd` are valid inside `_guard` (`SE_DACL_PROTECTED` = 0x1000).
    let ok = !ow.is_null()
        && !dc.is_null()
        && unsafe { EqualSid(ow, usid) != 0 }
        && unsafe { GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) != 0 }
        && (ctrl & 0x1000) != 0;
    chk(ok, "non-owner, unprotected, or null DACL")?;
    // SAFETY: `ACL_SIZE_INFORMATION` is 12 bytes (`[u32; 3]`, class 2); element 0 is `AceCount`.
    nz(unsafe { GetAclInformation(dc, info.as_mut_ptr().cast(), 12, 2) } != 0)?;
    let (mut has_owner, off) = (false, offset_of!(Ace, 4));
    for idx in 0..info[0] {
        let mut ace: Raw = ptr::null_mut();
        // SAFETY: `idx < AceCount` and `dc` is valid inside `_guard`.
        let got = unsafe { GetAce(dc, idx, &raw mut ace) } != 0 && !ace.is_null();
        chk(got, "bad ACE")?;
        // SAFETY: Every Win32 ACE begins with the 4-byte `ACE_HEADER` (`kind`, `flags`, `size`).
        let (kind, flags, sz) = unsafe {
            let b = ace.cast::<u8>();
            (*b, *b.add(1), usize::from(*ace.cast::<u16>().add(1)))
        };
        chk(
            kind == 0 && sz >= size_of::<Ace>() && sz >= off + 8,
            "bad ACE",
        )?;
        // SAFETY: `ace` holds `Ace` with an 8-byte SID header; `GetLengthSid` runs only if valid.
        let (mask, sid, sid_ok) = unsafe {
            let aa = &*ace.cast::<Ace>();
            let sp: Raw = (&raw const aa.4).cast_mut().cast();
            let valid = IsValidSid(sp) != 0 && {
                let len = usize::try_from(GetLengthSid(sp)).unwrap_or(usize::MAX);
                off.checked_add(len).is_some_and(|end| end <= sz)
            };
            (aa.3, sp, valid)
        };
        // SAFETY: `sid` and `usid` are valid SIDs when `sid_ok` is true.
        let same = sid_ok && unsafe { EqualSid(sid, usid) != 0 };
        chk(same, "foreign ACE SID")?;
        let full = (mask & 0x001F_01FF) == 0x001F_01FF || (mask & 0x1000_0000) != 0;
        let dir_ok = !expect_dir || ((flags & 0x03) == 0x03 && (flags & 0x04) == 0);
        has_owner |= full && (flags & 0x08) == 0 && dir_ok;
    }
    chk(has_owner, "DACL missing full owner access")
}
fn is_regular_dir(meta: &Metadata) -> bool {
    (meta.file_attributes() & 0x0400) == 0 && meta.file_type().is_dir()
}
fn verify_ancestors_no_reparse(path: &Path) -> io::Result<()> {
    for anc in path.ancestors().skip(1) {
        if !anc.as_os_str().is_empty() && !is_regular_dir(&std::fs::symlink_metadata(anc)?) {
            return Err(denied("ancestor is not a regular directory"));
        }
    }
    Ok(())
}
/// Ensures `dir` exists as a non-reparse owner-only directory (`O:{sid}D:P(A;OICI;FA;;;{sid})`).
pub fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    let (abs, mut opts) = (std::path::absolute(dir)?, OpenOptions::new());
    opts.read(true)
        .access_mode(0x0002_0080)
        .custom_flags(0x0220_0000);
    let (mut missing, mut cur) = (Vec::new(), abs.as_path());
    loop {
        match std::fs::symlink_metadata(cur) {
            Ok(_) if missing.is_empty() => {
                verify_ancestors_no_reparse(&abs)?;
                return verify_private_handle(&opts.open(&abs)?, true);
            }
            Ok(meta) if is_regular_dir(&meta) => break,
            Ok(_) => return Err(denied("ancestor is not a regular directory")),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                missing.push(cur.to_path_buf());
                let Some(p) = cur.parent().filter(|p| !p.as_os_str().is_empty()) else {
                    return Err(err);
                };
                cur = p;
            }
            Err(err) => return Err(err),
        }
    }
    verify_ancestors_no_reparse(cur)?;
    let sa = OwnerOnlySd::for_user_ace("A;OICI;FA")?;
    let attr = sa.sa();
    for comp in missing.into_iter().rev() {
        let wide = encode_wide_nul(comp.as_os_str())?;
        // SAFETY: `wide` is NUL-terminated UTF-16 and `attr` stays valid for the call.
        if unsafe { CreateDirectoryW(wide.as_ptr(), &raw const attr) } == 0 {
            // SAFETY: Reads thread-local Win32 error (`ERROR_ALREADY_EXISTS` = 183).
            let err = unsafe { GetLastError() };
            if err != 183 {
                return Err(os_err(err));
            }
        }
        verify_private_handle(&opts.open(&comp)?, true)?;
    }
    Ok(())
}
fn open_raw(path: &Path, acc: u32, sh: u32, disp: u32, sd_on: bool, rm: bool) -> io::Result<File> {
    let (wide, z) = (encode_wide_nul(path.as_os_str())?, ptr::null_mut());
    let sd = sd_on
        .then(|| OwnerOnlySd::for_user_ace("A;;FA"))
        .transpose()?;
    let sa_buf = sd.as_ref().map(OwnerOnlySd::sa);
    let sa = sa_buf.as_ref().map_or(ptr::null(), |s| &raw const *s);
    // SAFETY: `wide` is NUL-terminated UTF-16 (`OPEN_REPARSE_POINT | NORMAL` = 0x0020_0080).
    let raw = unsafe { CreateFileW(wide.as_ptr(), acc, sh, sa, disp, 0x0020_0080, z) };
    if raw == ptr::without_provenance_mut(usize::MAX) {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned handle.
    let file = unsafe { File::from_raw_handle(raw) };
    if let Err(err) = verify_private_handle(&file, false) {
        drop(file);
        let _ = rm.then(|| std::fs::remove_file(path));
        return Err(err);
    }
    Ok(file)
}
/// Atomically creates a new file with an owner-only protected DACL (`O:{sid}D:P(A;;FA;;;{sid})`).
pub fn create_private_file_new(path: &Path) -> io::Result<File> {
    open_raw(path, 0x4002_0080, 0, 1, true, true)
}
/// Opens (or creates when `create` is true) a non-reparse owner-only file.
pub fn open_private_file(path: &Path, create: bool) -> io::Result<File> {
    let d = if create { 4 } else { 3 };
    open_raw(path, 0xC002_0000, 7, d, create, false)
}

#[cfg(test)]
mod tests {
    use io::ErrorKind as K;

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
        let base = std::env::temp_dir().join(format!("fleet-core-win-acl-{me}"));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let nested = base.join("fresh-home").join("run");
        ensure_private_dir(&nested).unwrap();
        ensure_private_dir(&nested).unwrap();
        let tok = create_private_file_new(&nested.join("token")).unwrap();
        verify_private_handle(&tok, false).unwrap();
        let lk = open_private_file(&nested.join("fleetd.lock"), true).unwrap();
        lk.try_lock().unwrap();
        let hl = nested.join("token.hl");
        std::fs::hard_link(nested.join("token"), &hl).unwrap();
        drop((tok, lk));
        let lk_err = |p: &Path, c| open_private_file(p, c).unwrap_err().kind();
        let sp_err = |pid, exp| verify_server_pid_and_sid(pid, exp).unwrap_err().kind();
        let (ab, mp) = (K::ConnectionAborted, |e| map_server_sid_err(&e).kind());
        let (no, nx) = (nested.join("no"), me.wrapping_add(4));
        assert_eq!((lk_err(&hl, false), lk_err(&no, false)), (pd, K::NotFound));
        std::fs::remove_file(&hl).unwrap();
        assert_eq!((sp_err(0x7fff_fff0, None), sp_err(me, Some(0))), (ab, pd));
        assert_eq!((sp_err(me, Some(nx)), sp_err(0, None)), (ab, pd));
        assert_eq!((mp(os_err(5)), mp(denied("m"))), (pd, pd));
        assert_eq!(verify_server_pid_and_sid(me, Some(me)).unwrap().0, me);
        let bad_lk = base.join("unsafe.lock");
        std::fs::write(&bad_lk, b"").unwrap();
        assert_eq!((lk_err(&bad_lk, true), lk_err(&bad_lk, false)), (pd, pd));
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
        create_junction(&junc, &target).unwrap();
        for s in ["", "c", r"sub\c", "priv"] {
            deny(&junc.join(s));
        }
        assert_eq!(lk_err(&junc, false), pd);
        let _ = std::fs::remove_dir(&junc);
        std::fs::create_dir(&inh).unwrap();
        deny(&inh);
        for (nm, ac) in [
            ("deny", format!("(D;;FR;;;WD)(A;OICI;FA;;;{sid})")),
            ("np", format!("(A;OICINP;FA;;;{sid})")),
            ("ba", format!("(A;OICI;FA;;;{sid})(A;OICI;FA;;;BA)")),
        ] {
            let dir = base.join(nm);
            let bad = OwnerOnlySd::from_sddl(&format!("O:{sid}D:P{ac}")).unwrap();
            let (wide, sa) = (encode_wide_nul(dir.as_os_str()).unwrap(), bad.sa());
            // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` stays valid for the call.
            assert_ne!(unsafe { CreateDirectoryW(wide.as_ptr(), &raw const sa) }, 0);
            deny(&dir);
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}
