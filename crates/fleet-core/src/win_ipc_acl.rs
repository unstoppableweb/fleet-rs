//! Windows owner-only security descriptors, private dirs/files, and pipe-server SID checks.
#![expect(
    unsafe_code,
    reason = "isolated Win32 FFI for owner-only IPC and dir ACLs"
)]

use std::ffi::{OsStr, c_void};
use std::fs::{File, Metadata, OpenOptions};
use std::io;
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::ffi::OsStrExt as _;
use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};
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

// Heap-boxing keeps the internal `TOKEN_USER.User.Sid` pointer valid across moves.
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
        // SAFETY: `buf` is heap-allocated and word-aligned for `TOKEN_USER` (class 1).
        if unsafe { GetTokenInformation(t, 1, buf.as_mut_ptr().cast(), cap, &raw mut got) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `buf` holds `TOKEN_USER` whose first word is `User.Sid` when `got >= min_len`.
        let ok = usize::try_from(got).unwrap_or(0) >= size_of::<Raw>() + size_of::<u32>()
            && !unsafe { *buf.as_ptr().cast::<Raw>() }.is_null();
        if ok {
            Ok(Self(buf))
        } else {
            Err(io::Error::other("invalid TOKEN_USER"))
        }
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
    let (user, mut p) = (UserSid::current()?, ptr::null_mut::<u16>());
    // SAFETY: `user.psid()` is valid; Windows allocates `p` via `LocalAlloc`.
    if unsafe { ConvertSidToStringSidW(user.psid(), &raw mut p) } == 0 || p.is_null() {
        return Err(io::Error::last_os_error());
    }
    let _g = LocalMem(p.cast());
    // SAFETY: `ConvertSidToStringSidW` returns a NUL-terminated UTF-16 string.
    Ok(unsafe { decode_wide_nul(p) })
}

/// Verifies `pid` runs under the current user's `TokenUser` SID, opening it with `access | 0x1000`.
pub fn verify_process_same_user_access(pid: u32, access: u32) -> io::Result<OwnedHandle> {
    if pid == 0 {
        return Err(denied("invalid peer pid 0"));
    }
    let own = UserSid::current()?;
    // SAFETY: `OpenProcess` returns null or an owned handle (`PROCESS_QUERY_LIMITED_INFORMATION` = 0x1000).
    let raw = unsafe { OpenProcess(access | 0x1000, 0, pid) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let h = unsafe { OwnedHandle::from_raw_handle(raw) };
    let peer = UserSid::from_process(h.as_raw_handle())?;
    // SAFETY: Both SID pointers remain valid inside `peer` and `own`.
    (unsafe { EqualSid(peer.psid(), own.psid()) } != 0)
        .then_some(h)
        .ok_or_else(|| denied("process user SID mismatch"))
}

/// Verifies `pipe_handle`'s server SID (terminal `PermissionDenied`) and optional `expected_pid`
/// (retryable `ConnectionAborted`), returning `(pid, proc_handle)` with `QUERY_LIMITED | SYNCHRONIZE`.
pub fn verify_pipe_server_same_user(
    pipe_handle: BorrowedHandle<'_>,
    expected_pid: Option<u32>,
) -> io::Result<(u32, OwnedHandle)> {
    let (mut pid, h) = (0u32, pipe_handle.as_raw_handle());
    // SAFETY: `h` is a valid open named-pipe handle and `pid` is writable.
    if unsafe { GetNamedPipeServerProcessId(h, &raw mut pid) } == 0 || pid == 0 {
        return Err(denied("could not determine named pipe server PID"));
    }
    let proc_handle = verify_process_same_user_access(pid, 0x0010_1000)
        .map_err(|_| denied("named pipe server belongs to another user"))?;
    if expected_pid.is_some_and(|exp| exp != 0 && pid != exp) {
        let k = io::ErrorKind::ConnectionAborted;
        return Err(io::Error::new(k, "daemon pid changed"));
    }
    Ok((pid, proc_handle))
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
    fn from_sddl(sddl: &str) -> io::Result<Self> {
        let (w, mut raw, z) = (
            encode_wide_nul(OsStr::new(sddl))?,
            ptr::null_mut(),
            ptr::null_mut(),
        );
        // SAFETY: `w` is NUL-terminated UTF-16 (`SDDL_REVISION_1` = 1); freed by `LocalMem`.
        let ok = unsafe { sddl_to_sd(w.as_ptr(), 1, &raw mut raw, z) };
        (ok != 0 && !raw.is_null())
            .then(|| Self(LocalMem(raw)))
            .ok_or_else(io::Error::last_os_error)
    }
    /// Raw pointer to the underlying Win32 self-relative security descriptor.
    #[must_use]
    pub fn raw_descriptor(&self) -> Raw {
        self.0.0
    }
    fn sa(&self) -> Sa {
        let n_length = u32::try_from(size_of::<Sa>()).unwrap_or(0);
        Sa {
            n_length,
            lp_security_descriptor: self.0.0,
            b_inherit_handle: 0,
        }
    }
}

/// Strictly verifies `file` is a non-reparse file/dir owned by the current user with a protected
/// owner-only full-control DACL.
pub fn verify_private_handle(file: &File, expect_dir: bool) -> io::Result<()> {
    let (mut fi, h) = (MaybeUninit::<[u32; 13]>::zeroed(), file.as_raw_handle());
    // SAFETY: `h` is valid; `BY_HANDLE_FILE_INFORMATION` is 52 bytes (`[u32; 13]`).
    if unsafe { GetFileInformationByHandle(h, fi.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetFileInformationByHandle` succeeded; element 0 is `dwFileAttributes`.
    let attrs = unsafe { fi.assume_init() }[0];
    if (attrs & 0x0400) != 0 || ((attrs & 0x0010) != 0) != expect_dir {
        return Err(denied("reparse point or unexpected file type"));
    }
    let (user, z, m): (_, Raw, M) = (UserSid::current()?, ptr::null_mut(), ptr::null_mut());
    let (mut owner, mut dacl, mut sd) = (z, z, z);
    // SAFETY: `SE_FILE_OBJECT` = 1, `OWNER | DACL` = 0x5; `sd` is freed by `LocalMem`.
    let st = unsafe { GetSecurityInfo(h, 1, 5, &raw mut owner, m, &raw mut dacl, m, &raw mut sd) };
    if st != 0 {
        return Err(os_err(st));
    }
    let (_g, mut ctrl, mut rev) = (LocalMem(sd), 0u16, 0u32);
    // SAFETY: `owner`, `user.psid()`, and `sd` are valid inside `_g` (`SE_DACL_PROTECTED` = 0x1000).
    let ok = !owner.is_null()
        && !dacl.is_null()
        && unsafe { EqualSid(owner, user.psid()) != 0 }
        && unsafe { GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) != 0 }
        && (ctrl & 0x1000) != 0;
    if !ok {
        return Err(denied("non-owner, unprotected, or null DACL"));
    }
    let mut info = [0u32; 3];
    // SAFETY: `ACL_SIZE_INFORMATION` is 12 bytes (`[u32; 3]`, class 2); element 0 is `AceCount`.
    if unsafe { GetAclInformation(dacl, info.as_mut_ptr().cast(), 12, 2) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let (mut has_owner, off) = (false, offset_of!(AccessAllowedAce, sid_start));
    for i in 0..info[0] {
        let mut ace: Raw = ptr::null_mut();
        // SAFETY: `i < AceCount` and `dacl` is valid inside `_g`.
        if unsafe { GetAce(dacl, i, &raw mut ace) } == 0 || ace.is_null() {
            return Err(denied("unreadable ACE in DACL"));
        }
        // SAFETY: Every Win32 ACE begins with the 4-byte `ACE_HEADER` (`kind`, `flags`, `size`).
        let (kind, flags, sz) = unsafe {
            let b = ace.cast::<u8>();
            (*b, *b.add(1), usize::from(*ace.cast::<u16>().add(1)))
        };
        if kind != 0 || sz < size_of::<AccessAllowedAce>() || sz < off.saturating_add(8) {
            return Err(denied("unsupported, deny, or truncated ACE"));
        }
        // SAFETY: `ace` holds an `AccessAllowedAce` with an 8-byte SID header;
        // `GetLengthSid` is called only after `IsValidSid` succeeds.
        let (mask, sid, sid_ok) = unsafe {
            let aa = &*ace.cast::<AccessAllowedAce>();
            let sp: Raw = (&raw const aa.sid_start).cast_mut().cast();
            let ok = IsValidSid(sp) != 0 && {
                let len = usize::try_from(GetLengthSid(sp)).unwrap_or(usize::MAX);
                off.checked_add(len).is_some_and(|e| e <= sz)
            };
            (aa.mask, sp, ok)
        };
        // SAFETY: `sid` and `user.psid()` are valid SIDs when `sid_ok` is true.
        if !sid_ok || unsafe { EqualSid(sid, user.psid()) == 0 } {
            return Err(denied("invalid or foreign SID in DACL ACE"));
        }
        let full = (mask & 0x001F_01FF) == 0x001F_01FF || (mask & 0x1000_0000) != 0;
        let dir_ok = !expect_dir || ((flags & 0x03) == 0x03 && (flags & 0x04) == 0);
        has_owner |= full && (flags & 0x08) == 0 && dir_ok;
    }
    if has_owner {
        Ok(())
    } else {
        Err(denied("DACL missing full owner access"))
    }
}

fn is_regular_dir(meta: &Metadata) -> bool {
    (meta.file_attributes() & 0x0400) == 0 && meta.file_type().is_dir()
}

fn verify_ancestors_no_reparse(path: &Path) -> io::Result<()> {
    for anc in path
        .ancestors()
        .skip(1)
        .take_while(|a| !a.as_os_str().is_empty())
    {
        if !is_regular_dir(&std::fs::symlink_metadata(anc)?) {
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
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                missing.push(cur.to_path_buf());
                let Some(p) = cur.parent().filter(|p| !p.as_os_str().is_empty()) else {
                    return Err(e);
                };
                cur = p;
            }
            Err(e) => return Err(e),
        }
    }
    verify_ancestors_no_reparse(cur)?;
    let sd = OwnerOnlySd::for_user_ace("A;OICI;FA")?;
    let sa = sd.sa();
    for comp in missing.into_iter().rev() {
        let w = encode_wide_nul(comp.as_os_str())?;
        // SAFETY: `w` is NUL-terminated UTF-16 and `sa` stays valid for the call.
        if unsafe { CreateDirectoryW(w.as_ptr(), &raw const sa) } == 0 {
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

fn open_raw(p: &Path, acc: u32, sh: u32, disp: u32, sd_on: bool, rm: bool) -> io::Result<File> {
    let w = encode_wide_nul(p.as_os_str())?;
    let sd = sd_on
        .then(|| OwnerOnlySd::for_user_ace("A;;FA"))
        .transpose()?;
    let sa_buf = sd.as_ref().map(OwnerOnlySd::sa);
    let sa = sa_buf.as_ref().map_or(ptr::null(), |s| &raw const *s);
    // SAFETY: `w` is NUL-terminated UTF-16 (`OPEN_REPARSE_POINT | NORMAL` = 0x0020_0080) and `sa` is null or valid.
    let raw = unsafe { CreateFileW(w.as_ptr(), acc, sh, sa, disp, 0x0020_0080, ptr::null_mut()) };
    if raw == ptr::without_provenance_mut(usize::MAX) {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned handle.
    let file = unsafe { File::from_raw_handle(raw) };
    if let Err(err) = verify_private_handle(&file, false) {
        drop(file);
        if rm {
            let _ = std::fs::remove_file(p);
        }
        return Err(err);
    }
    Ok(file)
}

/// Atomically creates a new file with an owner-only protected DACL (`O:{sid}D:P(A;;FA;;;{sid})`).
pub fn create_private_file_new(path: &Path) -> io::Result<File> {
    open_raw(path, 0x4002_0080, 0, 1, true, true)
}

/// Opens (or creates when `create` is true) a non-reparse owner-only lock file.
pub fn open_private_lock_file(path: &Path, create: bool) -> io::Result<File> {
    let disp = if create { 4 } else { 3 };
    open_raw(path, 0xC002_0000, 7, disp, create, false)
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
        let mut opts = OpenOptions::new();
        let h = opts.write(true).custom_flags(0x0220_0000).open(junc)?;
        let canon = std::fs::canonicalize(target)?;
        let raw = canon.to_string_lossy();
        let p = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        let sub: Vec<u16> = format!(r"\??\{p}").encode_utf16().collect();
        let prt: Vec<u16> = p.encode_utf16().collect();
        let bl = |v: &[u16]| u16::try_from(v.len() * 2).unwrap_or(0);
        let (sb, pb) = (bl(&sub), bl(&prt));
        let mut buf: Vec<u8> = [0x0003u16, 0xA000, 12 + sb + pb, 0, 0, sb, sb + 2, pb]
            .into_iter()
            .chain(sub)
            .chain([0])
            .chain(prt)
            .chain([0])
            .flat_map(u16::to_le_bytes)
            .collect();
        let (rh, ptr) = (h.as_raw_handle(), buf.as_mut_ptr());
        let (len, mut ret, z) = (u32::try_from(buf.len()).unwrap_or(0), 0u32, ptr::null_mut());
        // SAFETY: `rh` is an open empty dir handle and `ptr` holds `IO_REPARSE_TAG_MOUNT_POINT`.
        let ok = unsafe { DeviceIoControl(rh, 0x0009_00A4, ptr, len, z, 0, &raw mut ret, z) };
        (ok != 0).then_some(()).ok_or_else(io::Error::last_os_error)
    }

    #[test]
    fn owner_only_sd_and_private_dir_enforce_strict_owner_dacl() {
        let (sid, sd) = (
            current_user_sid_string().unwrap(),
            OwnerOnlySd::for_user_ace("A;;GA").unwrap(),
        );
        let (mut p, mut n, rsd) = (ptr::null_mut::<u16>(), 0u32, sd.raw_descriptor());
        // SAFETY: `rsd` is valid (`SDDL_REVISION_1` = 1, `OWNER | DACL` = 5).
        assert_ne!(unsafe { sd_to_sddl(rsd, 1, 5, &raw mut p, &raw mut n) }, 0);
        let _g = LocalMem(p.cast());
        // SAFETY: `sd_to_sddl` returns NUL-terminated UTF-16.
        let got = unsafe { decode_wide_nul(p) };
        assert_eq!(got, format!("O:{sid}D:P(A;;GA;;;{sid})"));

        let base = std::env::temp_dir().join(format!("fleet-core-win-acl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let nested = base.join("fresh-home").join("run");
        ensure_private_dir(&nested).unwrap();
        ensure_private_dir(&nested).unwrap();
        let f = create_private_file_new(&nested.join("token")).unwrap();
        verify_private_handle(&f, false).unwrap();
        drop(f);
        let lk = open_private_lock_file(&nested.join("fleetd.lock"), true).unwrap();
        lk.try_lock().unwrap();
        drop(lk);
        let (pd, lk_err) = (K::PermissionDenied, |x: &Path, c| {
            open_private_lock_file(x, c).unwrap_err().kind()
        });
        assert_eq!(lk_err(&nested.join("no"), false), K::NotFound);
        let bad_lk = base.join("unsafe.lock");
        std::fs::write(&bad_lk, b"").unwrap();
        assert_eq!((lk_err(&bad_lk, true), lk_err(&bad_lk, false)), (pd, pd));
        if Path::new("../../target").is_dir() {
            let rr = Path::new("../../target").join(format!("fleet-acl-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&rr);
            let rel = rr.join("run");
            assert!(!rel.is_absolute());
            ensure_private_dir(&rel).unwrap();
            ensure_private_dir(&rel).unwrap();
            let _ = std::fs::remove_dir_all(&rr);
        }
        let deny = |x: &Path| assert_eq!(ensure_private_dir(x).unwrap_err().kind(), pd);
        let (target, junc) = (base.join("junc-target"), base.join("junc"));
        std::fs::create_dir_all(target.join("sub")).unwrap();
        ensure_private_dir(&target.join("priv")).unwrap();
        create_junction(&junc, &target).unwrap();
        for s in ["", "c", r"sub\c", "priv"] {
            deny(&junc.join(s));
        }
        assert_eq!(lk_err(&junc, false), pd);
        let _ = std::fs::remove_dir(&junc);
        let inh = base.join("inherited");
        std::fs::create_dir(&inh).unwrap();
        deny(&inh);
        for (nm, ac) in [
            ("deny", format!("(D;;FR;;;WD)(A;OICI;FA;;;{sid})")),
            ("np", format!("(A;OICINP;FA;;;{sid})")),
            ("ba", format!("(A;OICI;FA;;;{sid})(A;OICI;FA;;;BA)")),
        ] {
            let dir = base.join(nm);
            let bad = OwnerOnlySd::from_sddl(&format!("O:{sid}D:P{ac}")).unwrap();
            let (w, sa) = (encode_wide_nul(dir.as_os_str()).unwrap(), bad.sa());
            // SAFETY: `w` is NUL-terminated UTF-16 and `sa` stays valid for the call.
            assert_ne!(unsafe { CreateDirectoryW(w.as_ptr(), &raw const sa) }, 0);
            deny(&dir);
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}
