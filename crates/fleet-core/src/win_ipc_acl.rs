//! Windows owner-only security descriptors, private directory/file creation,
//! and named-pipe process `TokenUser` SID verification shared by client and daemon.
#![expect(
    unsafe_code,
    reason = "isolated Win32 FFI for owner-only IPC and dir ACLs"
)]

use std::ffi::{OsStr, c_void};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::ffi::OsStrExt as _;
use std::os::windows::fs::OpenOptionsExt as _;
use std::os::windows::io::{AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle};
use std::path::Path;
use std::ptr;

type Raw = *mut c_void;
type M = *mut Raw;
type P16 = *const u16;
type Sa = SecurityAttributes;

#[repr(C)]
struct SecurityAttributes {
    n_length: u32,
    lp_security_descriptor: Raw,
    b_inherit_handle: i32,
}

#[repr(C)]
struct AccessAllowedAce {
    kind: u8,
    flags: u8,
    size: u16,
    mask: u32,
    sid_start: u32,
}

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
    fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
        s: P16,
        r: u32,
        sd: M,
        n: *mut u32,
    ) -> i32;
    fn GetSecurityInfo(h: Raw, t: u32, i: u32, o: M, g: M, d: M, s: M, sd: M) -> u32;
    fn GetSecurityDescriptorControl(sd: Raw, ctrl: *mut u16, rev: *mut u32) -> i32;
    fn GetAclInformation(acl: Raw, info: Raw, len: u32, class: u32) -> i32;
    fn GetAce(acl: Raw, index: u32, ace: M) -> i32;
}

fn os_err(code: u32) -> io::Error {
    io::Error::from_raw_os_error(i32::try_from(code).unwrap_or(0))
}

fn denied(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, msg)
}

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
    let mut out = Vec::new();
    for u in s.encode_wide() {
        if u == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "embedded NUL"));
        }
        out.push(u);
    }
    out.push(0);
    Ok(out)
}

unsafe fn decode_wide_nul(wide_ptr: P16) -> String {
    let mut len = 0usize;
    // SAFETY: Caller guarantees `wide_ptr` is NUL-terminated.
    while unsafe { *wide_ptr.add(len) } != 0 {
        len += 1;
    }
    // SAFETY: `wide_ptr` points to `len` initialized `u16` code units.
    String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(wide_ptr, len) })
}

// `TOKEN_USER` (`SID_AND_ATTRIBUTES` + max 68-byte SID) is at most 84 bytes;
// heap-boxing keeps the internal `User.Sid` pointer valid across moves.
struct UserSid(Box<[usize; 32]>);

impl UserSid {
    fn from_process(proc_h: Raw) -> io::Result<Self> {
        let mut raw = ptr::null_mut();
        // SAFETY: `proc_h` is a valid process handle (`TOKEN_QUERY` = 0x0008).
        if unsafe { OpenProcessToken(proc_h, 0x0008, &raw mut raw) } == 0 || raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
        let tok = unsafe { OwnedHandle::from_raw_handle(raw) };
        let (mut buf, mut got) = (Box::new([0usize; 32]), 0u32);
        let cap = u32::try_from(size_of::<[usize; 32]>()).unwrap_or(0);
        let t = tok.as_raw_handle();
        // SAFETY: `buf` is word-aligned on the heap for `TOKEN_USER` (class 1) and writable for `cap` bytes.
        if unsafe { GetTokenInformation(t, 1, buf.as_mut_ptr().cast(), cap, &raw mut got) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if usize::try_from(got).unwrap_or(0) < size_of::<Raw>() + size_of::<u32>() {
            return Err(io::Error::other("short TOKEN_USER response"));
        }
        // SAFETY: `buf` holds a validated `TOKEN_USER` whose first word is `User.Sid`.
        let sid_ptr = unsafe { *buf.as_ptr().cast::<Raw>() };
        (!sid_ptr.is_null())
            .then_some(Self(buf))
            .ok_or_else(|| io::Error::other("null TOKEN_USER SID"))
    }

    fn current() -> io::Result<Self> {
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process.
        Self::from_process(unsafe { GetCurrentProcess() })
    }

    fn psid(&self) -> Raw {
        // SAFETY: `self.0` holds a validated `TOKEN_USER` whose first word is `User.Sid`.
        unsafe { *self.0.as_ptr().cast::<Raw>() }
    }
}

/// Formats the current process's `TokenUser` SID as an SDDL string.
pub fn current_user_sid_string() -> io::Result<String> {
    let user = UserSid::current()?;
    let mut wide_ptr: *mut u16 = ptr::null_mut();
    // SAFETY: `user.psid()` is valid; Windows allocates `wide_ptr` via `LocalAlloc`.
    if unsafe { ConvertSidToStringSidW(user.psid(), &raw mut wide_ptr) } == 0 || wide_ptr.is_null()
    {
        return Err(io::Error::last_os_error());
    }
    let _guard = LocalMem(wide_ptr.cast());
    // SAFETY: `ConvertSidToStringSidW` returns a NUL-terminated UTF-16 string.
    Ok(unsafe { decode_wide_nul(wide_ptr) })
}

/// Verifies that `pid` runs under the current user's `TokenUser` SID, returning
/// an open process handle that pins `pid` against recycling while held.
pub fn verify_process_same_user(pid: u32) -> io::Result<OwnedHandle> {
    if pid == 0 {
        return Err(denied("invalid peer pid 0"));
    }
    let own = UserSid::current()?;
    // SAFETY: `OpenProcess` (`PROCESS_QUERY_LIMITED_INFORMATION` = 0x1000) returns null or an owned handle.
    let raw = unsafe { OpenProcess(0x1000, 0, pid) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let proc_handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    let peer = UserSid::from_process(proc_handle.as_raw_handle())?;
    // SAFETY: Both SID pointers remain valid inside `peer` and `own`.
    if unsafe { EqualSid(peer.psid(), own.psid()) } == 0 {
        return Err(denied("process user SID does not match current user SID"));
    }
    Ok(proc_handle)
}

/// Verifies that the server hosting `pipe_handle` runs under the current user's
/// `TokenUser` SID and, when `expected_pid` is `Some(p)` with `p != 0`, matches `p`.
pub fn verify_pipe_server_same_user(
    pipe_handle: BorrowedHandle<'_>,
    expected_pid: Option<u32>,
) -> io::Result<u32> {
    let (mut pid, h) = (0u32, pipe_handle.as_raw_handle());
    // SAFETY: `h` is a valid open named-pipe handle and `pid` is writable.
    if unsafe { GetNamedPipeServerProcessId(h, &raw mut pid) } == 0 || pid == 0 {
        return Err(denied("could not determine named pipe server PID"));
    }
    if expected_pid.is_some_and(|exp| exp != 0 && pid != exp) {
        return Err(denied("named pipe server PID does not match discovery"));
    }
    verify_process_same_user(pid)
        .map(|_| pid)
        .map_err(|_| denied("named pipe server belongs to another user"))
}

/// Owned self-relative Win32 security descriptor (`O:{sid}D:P(...)`).
pub struct OwnerOnlySd(LocalMem);

// SAFETY: Self-relative security descriptors are immutable heap buffers freed once on drop.
unsafe impl Send for OwnerOnlySd {}
// SAFETY: `OwnerOnlySd` is immutable after construction.
unsafe impl Sync for OwnerOnlySd {}

impl fmt::Debug for OwnerOnlySd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnerOnlySd(..)")
    }
}

impl OwnerOnlySd {
    /// Builds `O:{sid}D:P({ace_prefix};;;{sid})` for the current user's `TokenUser` SID.
    pub fn for_user_ace(ace_prefix: &str) -> io::Result<Self> {
        let sid = current_user_sid_string()?;
        Self::from_sddl(&format!("O:{sid}D:P({ace_prefix};;;{sid})"))
    }

    fn from_sddl(sddl: &str) -> io::Result<Self> {
        let w = encode_wide_nul(OsStr::new(sddl))?;
        let (mut raw, z) = (ptr::null_mut(), ptr::null_mut());
        // SAFETY: `w` is NUL-terminated UTF-16 (`SDDL_REVISION_1` = 1); freed by `LocalMem`.
        let ok = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(w.as_ptr(), 1, &raw mut raw, z)
        };
        if ok == 0 || raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(LocalMem(raw)))
    }

    /// Raw pointer to the underlying Win32 self-relative security descriptor.
    #[must_use]
    pub fn raw_descriptor(&self) -> Raw {
        self.0.0
    }

    fn security_attributes(&self) -> Sa {
        Sa {
            n_length: u32::try_from(size_of::<Sa>()).unwrap_or(0),
            lp_security_descriptor: self.0.0,
            b_inherit_handle: 0,
        }
    }
}

/// Strictly verifies that `file` is a non-reparse file/directory owned by the
/// current process's `TokenUser` SID with a protected DACL granting full control
/// strictly to that user (rejecting foreign allow ACEs, deny ACEs, and unknown ACEs).
pub fn verify_private_handle(file: &File, expect_dir: bool) -> io::Result<()> {
    let mut fi = MaybeUninit::<[u32; 13]>::zeroed();
    // SAFETY: `file` owns a valid handle; `BY_HANDLE_FILE_INFORMATION` is 52 bytes (`[u32; 13]`).
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), fi.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetFileInformationByHandle` succeeded; element 0 is `dwFileAttributes`.
    let attrs = unsafe { fi.assume_init() }[0];
    if (attrs & 0x0400) != 0 || ((attrs & 0x0010) != 0) != expect_dir {
        return Err(denied("reparse point or unexpected file type"));
    }
    let user = UserSid::current()?;
    let (h, z) = (file.as_raw_handle(), ptr::null_mut());
    let (mut owner_sid, mut dacl, mut sd) = (z, z, z);
    let m: M = ptr::null_mut();
    // SAFETY: `SE_FILE_OBJECT` = 1, `OWNER | DACL` = 0x5; `sd` is freed by `LocalMem`.
    let st = unsafe {
        GetSecurityInfo(
            h,
            1,
            5,
            &raw mut owner_sid,
            m,
            &raw mut dacl,
            m,
            &raw mut sd,
        )
    };
    if st != 0 {
        return Err(os_err(st));
    }
    let _guard = LocalMem(sd);
    // SAFETY: `owner_sid` and `user.psid()` are valid SIDs when `owner_sid` is non-null.
    let owner_ok = !owner_sid.is_null() && unsafe { EqualSid(owner_sid, user.psid()) != 0 };
    let (mut ctrl, mut rev) = (0u16, 0u32);
    // SAFETY: `sd` is valid inside `_guard` (`SE_DACL_PROTECTED` = 0x1000).
    let protected = unsafe { GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) } != 0
        && (ctrl & 0x1000) != 0;
    if !owner_ok || !protected || dacl.is_null() {
        return Err(denied("non-owner, unprotected, or null DACL"));
    }
    let mut info = [0u32; 3];
    // SAFETY: `ACL_SIZE_INFORMATION` is 12 bytes (`[u32; 3]`, class 2); element 0 is `AceCount`.
    if unsafe { GetAclInformation(dacl, info.as_mut_ptr().cast(), 12, 2) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut has_user_allow = false;
    for i in 0..info[0] {
        let mut ace: Raw = ptr::null_mut();
        // SAFETY: `i < AceCount` and `dacl` is valid inside `_guard`.
        if unsafe { GetAce(dacl, i, &raw mut ace) } == 0 || ace.is_null() {
            return Err(denied("unreadable ACE in DACL"));
        }
        // SAFETY: Every Win32 ACE begins with the 4-byte `ACE_HEADER` (`kind`, `flags`, `size`).
        let (kind, flags, sz) = unsafe {
            let b = ace.cast::<u8>();
            (*b, *b.add(1), usize::from(*ace.cast::<u16>().add(1)))
        };
        if kind != 0 {
            return Err(denied("unsupported or deny ACE in DACL"));
        }
        let off = offset_of!(AccessAllowedAce, sid_start);
        if sz < size_of::<AccessAllowedAce>() || sz < off.saturating_add(8) {
            return Err(denied("truncated ACCESS_ALLOWED_ACE"));
        }
        // SAFETY: `ace` holds an `AccessAllowedAce` with an 8-byte SID header;
        // `GetLengthSid` is called only after `IsValidSid` succeeds.
        let (mask, sid, sid_ok) = unsafe {
            let allowed = &*ace.cast::<AccessAllowedAce>();
            let sid: Raw = (&raw const allowed.sid_start).cast_mut().cast();
            let ok = IsValidSid(sid) != 0 && {
                let sid_len = usize::try_from(GetLengthSid(sid)).unwrap_or(usize::MAX);
                off.checked_add(sid_len).is_some_and(|e| e <= sz)
            };
            (allowed.mask, sid, ok)
        };
        if !sid_ok {
            return Err(denied("invalid or out-of-bounds SID in DACL ACE"));
        }
        // SAFETY: `sid` and `user.psid()` are valid SIDs.
        if unsafe { EqualSid(sid, user.psid()) == 0 } {
            return Err(denied("DACL grants access to another principal"));
        }
        let full = (mask & 0x001F_01FF) == 0x001F_01FF || (mask & 0x1000_0000) != 0;
        let active = (flags & 0x08) == 0;
        has_user_allow |=
            full && active && (!expect_dir || ((flags & 0x03) == 0x03 && (flags & 0x04) == 0));
    }
    has_user_allow
        .then_some(())
        .ok_or_else(|| denied("DACL does not grant required full owner access"))
}

fn verify_ancestors_no_reparse(path: &Path) -> io::Result<()> {
    for anc in path.ancestors().skip(1) {
        if anc.as_os_str().is_empty() {
            break;
        }
        if !std::fs::symlink_metadata(anc)?.file_type().is_dir() {
            return Err(denied("ancestor is not a regular directory"));
        }
    }
    Ok(())
}

/// Ensures `dir` exists as a non-reparse directory owned strictly by the current
/// user with a protected owner-only DACL (`O:{sid}D:P(A;OICI;FA;;;{sid})`).
pub fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    let abs = std::path::absolute(dir)?;
    let mut opts = OpenOptions::new();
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
            Ok(meta) if meta.file_type().is_dir() => break,
            Ok(_) => return Err(denied("ancestor is not a regular directory")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                missing.push(cur.to_path_buf());
                let Some(parent) = cur.parent().filter(|p| !p.as_os_str().is_empty()) else {
                    return Err(e);
                };
                cur = parent;
            }
            Err(e) => return Err(e),
        }
    }
    verify_ancestors_no_reparse(cur)?;
    let sd = OwnerOnlySd::for_user_ace("A;OICI;FA")?;
    let sa = sd.security_attributes();
    for component in missing.into_iter().rev() {
        let wide = encode_wide_nul(component.as_os_str())?;
        // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` stays valid for the call.
        if unsafe { CreateDirectoryW(wide.as_ptr(), &raw const sa) } == 0 {
            // SAFETY: Reads thread-local Win32 error (`ERROR_ALREADY_EXISTS` = 183).
            let err = unsafe { GetLastError() };
            if err != 183 {
                return Err(os_err(err));
            }
        }
        verify_private_handle(&opts.open(&component)?, true)?;
    }
    Ok(())
}

/// Atomically creates a new file with an owner-only protected DACL (`O:{sid}D:P(A;;FA;;;{sid})`).
pub fn create_private_file_new(path: &Path) -> io::Result<File> {
    let sd = OwnerOnlySd::for_user_ace("A;;FA")?;
    let w = encode_wide_nul(path.as_os_str())?;
    let (sa, z) = (sd.security_attributes(), ptr::null_mut());
    // SAFETY: `w` is NUL-terminated UTF-16 (`GENERIC_WRITE | READ_CONTROL | FILE_READ_ATTRIBUTES`, `CREATE_NEW`, `NORMAL | OPEN_REPARSE_POINT`).
    let raw = unsafe { CreateFileW(w.as_ptr(), 0x4002_0080, 0, &raw const sa, 1, 0x0020_0080, z) };
    if raw == ptr::without_provenance_mut(usize::MAX) {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned a fresh owned handle.
    let file = unsafe { File::from_raw_handle(raw) };
    if let Err(err) = verify_private_handle(&file, false) {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(err);
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use std::path::{Component, PathBuf};

    use super::*;

    type Out16 = *mut *mut u16;
    type P8 = *const u8;

    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn ConvertSecurityDescriptorToStringSecurityDescriptorW(
            sd: Raw,
            r: u32,
            si: u32,
            o: Out16,
            l: *mut u32,
        ) -> i32;
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn DeviceIoControl(
            h: Raw,
            c: u32,
            i: P8,
            il: u32,
            o: Raw,
            ol: u32,
            r: *mut u32,
            v: Raw,
        ) -> i32;
    }

    fn create_junction(junc: &Path, target: &Path) -> io::Result<()> {
        std::fs::create_dir(junc)?;
        let h = OpenOptions::new()
            .write(true)
            .custom_flags(0x0220_0000)
            .open(junc)?;
        let canon = std::fs::canonicalize(target)?;
        let raw = canon.to_string_lossy();
        let print = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        let sub: Vec<u16> = format!(r"\??\{print}").encode_utf16().collect();
        let prt: Vec<u16> = print.encode_utf16().collect();
        let sb = u16::try_from(sub.len() * 2).unwrap_or(0);
        let pb = u16::try_from(prt.len() * 2).unwrap_or(0);
        let dlen = 12u16.saturating_add(sb).saturating_add(pb);
        let mut buf = Vec::with_capacity(usize::from(dlen) + 8);
        buf.extend_from_slice(&0xA000_0003u32.to_le_bytes());
        for w in [dlen, 0, 0, sb, sb + 2, pb] {
            buf.extend_from_slice(&w.to_le_bytes());
        }
        for u in sub.into_iter().chain([0]).chain(prt).chain([0]) {
            buf.extend_from_slice(&u.to_le_bytes());
        }
        let (mut ret, len, z) = (0u32, u32::try_from(buf.len()).unwrap_or(0), ptr::null_mut());
        let (h, b) = (h.as_raw_handle(), buf.as_ptr());
        // SAFETY: `h` is an open empty dir handle and `b` holds `IO_REPARSE_TAG_MOUNT_POINT`.
        let ok = unsafe { DeviceIoControl(h, 0x0009_00A4, b, len, z, 0, &raw mut ret, z) };
        (ok != 0).then_some(()).ok_or_else(io::Error::last_os_error)
    }

    fn relative_between(from: &Path, to: &Path) -> Option<PathBuf> {
        let (a, b): (Vec<_>, Vec<_>) = (from.components().collect(), to.components().collect());
        if a.first() != b.first() {
            return None;
        }
        let n = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
        let up = a[n..].iter().filter(|c| matches!(c, Component::Normal(_)));
        let rel: PathBuf = up
            .map(|_| OsStr::new(".."))
            .chain(b[n..].iter().map(|c| c.as_os_str()))
            .collect();
        (!rel.is_absolute() && !rel.as_os_str().is_empty()).then_some(rel)
    }

    #[test]
    fn owner_only_sd_and_private_dir_enforce_strict_owner_dacl() {
        let sid = current_user_sid_string().unwrap();
        let sd = OwnerOnlySd::for_user_ace("A;;GA").unwrap();
        let (mut p, mut n, raw_sd) = (ptr::null_mut::<u16>(), 0u32, sd.raw_descriptor());
        // SAFETY: `raw_sd` is valid (`SDDL_REVISION_1` = 1, `OWNER | DACL` = 5).
        let ok = unsafe {
            ConvertSecurityDescriptorToStringSecurityDescriptorW(
                raw_sd, 1, 5, &raw mut p, &raw mut n,
            )
        };
        assert_ne!(ok, 0);
        let _guard = LocalMem(p.cast());
        // SAFETY: `ConvertSecurityDescriptorToStringSecurityDescriptorW` returns NUL-terminated UTF-16.
        let sddl = unsafe { decode_wide_nul(p) };
        assert_eq!(sddl, format!("O:{sid}D:P(A;;GA;;;{sid})"));

        let base = std::env::temp_dir().join(format!("fleet-core-win-acl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let nested = base.join("fresh-home").join("run");
        ensure_private_dir(&nested).unwrap();
        ensure_private_dir(&nested).unwrap();
        let file = create_private_file_new(&nested.join("token")).unwrap();
        verify_private_handle(&file, false).unwrap();
        drop(file);

        let cwd = std::env::current_dir().unwrap();
        if let Some(rel) = relative_between(&cwd, &base.join("rel-home").join("run")) {
            ensure_private_dir(&rel).unwrap();
            ensure_private_dir(&rel).unwrap();
        }

        let must_deny = |path: &Path| {
            let kind = ensure_private_dir(path).unwrap_err().kind();
            assert_eq!(kind, io::ErrorKind::PermissionDenied, "{}", path.display());
        };
        let (target, junc) = (base.join("junc-target"), base.join("junc"));
        std::fs::create_dir_all(target.join("sub")).unwrap();
        ensure_private_dir(&target.join("priv")).unwrap();
        create_junction(&junc, &target).unwrap();
        for suffix in ["", "c", r"sub\c", "priv"] {
            must_deny(&junc.join(suffix));
        }
        let _ = std::fs::remove_dir(&junc);

        let inherited = base.join("inherited");
        std::fs::create_dir(&inherited).unwrap();
        must_deny(&inherited);
        for (name, dacl) in [
            ("deny", format!("(D;;FR;;;WD)(A;OICI;FA;;;{sid})")),
            ("np", format!("(A;OICINP;FA;;;{sid})")),
            ("ba", format!("(A;OICI;FA;;;{sid})(A;OICI;FA;;;BA)")),
        ] {
            let dir = base.join(name);
            let bad = OwnerOnlySd::from_sddl(&format!("O:{sid}D:P{dacl}")).unwrap();
            let w = encode_wide_nul(dir.as_os_str()).unwrap();
            let sa = bad.security_attributes();
            // SAFETY: `w` is NUL-terminated UTF-16 and `sa` stays valid for the call.
            let created = unsafe { CreateDirectoryW(w.as_ptr(), &raw const sa) };
            assert_ne!(created, 0);
            must_deny(&dir);
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}
