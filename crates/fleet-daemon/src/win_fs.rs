//! Handle-based Windows owner-only protected DACLs, private files/directories,
//! and verified handle rename/unlink operations for `fleetd`.

use std::ffi::{OsStr, c_void};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::io::{
    AsHandle as _, AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle,
};
use std::path::Path;
use std::ptr::null_mut;

use fleet_core::win_fs::{
    DELETE, DIR_READ_ACCESS, FILE_CREATE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN,
    FILE_READ_ATTRIBUTES, READ_CONTROL, SHARE_ALL, SHARE_NO_DELETE, SYNCHRONIZE, StableFileId,
    delete_handle, file_identity, open_child_no_follow, open_child_no_follow_sd,
    open_dir_walk_no_follow, open_parent_and_leaf_no_follow, rename_handle_to,
    walk_existing_prefix_no_follow,
};
use fleet_core::win_ipc_acl::OwnerOnlySd;
use windows_sys::Win32::Foundation as wf;
use windows_sys::Win32::Security as ws;
use windows_sys::Win32::Security::Authorization as wsa;
use windows_sys::Win32::Storage::FileSystem as wfs;
use windows_sys::Win32::System::Threading as wth;

const PRIVATE_FILE_ACCESS: u32 =
    wf::GENERIC_READ | wf::GENERIC_WRITE | DELETE | READ_CONTROL | SYNCHRONIZE;
const OICI_FLAGS: u32 = ws::OBJECT_INHERIT_ACE | ws::CONTAINER_INHERIT_ACE;
const UNTRUSTED_WRITE_MASK: u32 = wfs::WRITE_DAC
    | wfs::WRITE_OWNER
    | DELETE
    | wf::GENERIC_WRITE
    | wf::GENERIC_ALL
    | wfs::FILE_WRITE_DATA
    | wfs::FILE_APPEND_DATA
    | wfs::FILE_WRITE_EA
    | wfs::FILE_DELETE_CHILD
    | wfs::FILE_WRITE_ATTRIBUTES;

fn denied(msg: &'static str) -> io::Error {
    io::Error::new(ErrorKind::PermissionDenied, msg)
}

fn os_err(code: u32) -> io::Error {
    io::Error::from_raw_os_error(i32::try_from(code).unwrap_or(0))
}

struct LocalMem(wf::HLOCAL);

impl Drop for LocalMem {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was allocated by a Win32 API requiring `LocalFree`.
            unsafe { wf::LocalFree(self.0) };
            self.0 = null_mut();
        }
    }
}

struct UserSid(Vec<usize>);

impl UserSid {
    fn from_current_token(class: ws::TOKEN_INFORMATION_CLASS, min: usize) -> io::Result<Self> {
        let mut raw: wf::HANDLE = null_mut();
        // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle.
        if unsafe { wth::OpenProcessToken(wth::GetCurrentProcess(), ws::TOKEN_QUERY, &raw mut raw) }
            == 0
            || raw.is_null()
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `OpenProcessToken` succeeded with an owned handle.
        let tok = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
        let (h, mut need, mut got) = (tok.as_raw_handle().cast(), 0u32, 0u32);
        // SAFETY: Querying required byte length with a null buffer.
        if unsafe { ws::GetTokenInformation(h, class, null_mut(), 0, &raw mut need) } == 0 {
            // SAFETY: Reads thread-local Win32 error set by `GetTokenInformation`.
            let err = unsafe { wf::GetLastError() };
            if err != wf::ERROR_INSUFFICIENT_BUFFER {
                return Err(os_err(err));
            }
        }
        let n = usize::try_from(need).map_err(|_| io::Error::other("token size overflow"))?;
        let mut buf = vec![0usize; n.max(min).div_ceil(size_of::<usize>())];
        let len = u32::try_from(buf.len() * size_of::<usize>())
            .map_err(|_| io::Error::other("token len overflow"))?;
        // SAFETY: `buf` is word-aligned and writable for `len` bytes.
        if unsafe { ws::GetTokenInformation(h, class, buf.as_mut_ptr().cast(), len, &raw mut got) }
            == 0
        {
            return Err(io::Error::last_os_error());
        }
        if usize::try_from(got).unwrap_or(0) < min || buf.first().copied().unwrap_or(0) == 0 {
            return Err(io::Error::other("invalid token SID response"));
        }
        Ok(Self(buf))
    }

    fn psid(&self) -> ws::PSID {
        // SAFETY: `self.0` holds a validated `TOKEN_USER` or `TOKEN_OWNER` (`PSID` at offset 0).
        unsafe { (*self.0.as_ptr().cast::<ws::TOKEN_USER>()).User.Sid }
    }
}

fn current_user_sid() -> io::Result<UserSid> {
    UserSid::from_current_token(ws::TokenUser, size_of::<ws::TOKEN_USER>())
}

fn current_owner_sid() -> io::Result<UserSid> {
    UserSid::from_current_token(
        ws::TokenOwner,
        size_of::<ws::TOKEN_OWNER>().max(size_of::<usize>()),
    )
}

/// Builds a self-relative security descriptor pinning explicit owner and protected DACL.
///
/// # Errors
/// Returns an OS error if the current user SID or SDDL conversion fails.
pub(crate) fn owner_only_sd(is_dir: bool) -> io::Result<OwnerOnlySd> {
    OwnerOnlySd::for_user_ace(if is_dir { "A;OICI;FA" } else { "A;;FA" })
}

fn dacl_ptr(sd: ws::PSECURITY_DESCRIPTOR) -> io::Result<*mut ws::ACL> {
    let (mut p, mut d, mut acl) = (0i32, 0i32, null_mut::<ws::ACL>());
    // SAFETY: `sd` is a valid self-relative security descriptor.
    let ok = unsafe { ws::GetSecurityDescriptorDacl(sd, &raw mut p, &raw mut acl, &raw mut d) };
    (ok != 0 && p != 0 && !acl.is_null())
        .then_some(acl)
        .ok_or_else(|| io::Error::other("missing DACL"))
}

fn apply_protected_dacl(
    handle: BorrowedHandle<'_>,
    sd: ws::PSECURITY_DESCRIPTOR,
) -> io::Result<()> {
    let (acl, h) = (dacl_ptr(sd)?, handle.as_raw_handle().cast());
    let info = ws::DACL_SECURITY_INFORMATION | ws::PROTECTED_DACL_SECURITY_INFORMATION;
    // SAFETY: `h` has `WRITE_DAC` and `acl` stays alive inside `sd`.
    let st = unsafe {
        wsa::SetSecurityInfo(
            h,
            wsa::SE_FILE_OBJECT,
            info,
            null_mut(),
            null_mut(),
            acl,
            null_mut(),
        )
    };
    (st == wf::ERROR_SUCCESS)
        .then_some(())
        .ok_or_else(|| os_err(st))
}

type SecInfo = (ws::PSECURITY_DESCRIPTOR, ws::PSID, *mut ws::ACL, LocalMem);

fn query_security(file: &File) -> io::Result<SecInfo> {
    let (mut own, mut dacl, mut sd) = (null_mut(), null_mut(), null_mut());
    let fl = ws::OWNER_SECURITY_INFORMATION | ws::DACL_SECURITY_INFORMATION;
    let h = file.as_raw_handle().cast();
    // SAFETY: `h` has `READ_CONTROL`; `sd` is freed on drop via `LocalMem`.
    let st = unsafe {
        wsa::GetSecurityInfo(
            h,
            wsa::SE_FILE_OBJECT,
            fl,
            &raw mut own,
            null_mut(),
            &raw mut dacl,
            null_mut(),
            &raw mut sd,
        )
    };
    if st != wf::ERROR_SUCCESS || sd.is_null() {
        return Err(os_err(st));
    }
    Ok((sd, own, dacl, LocalMem(sd)))
}

fn verify_owner_sid(
    owner: ws::PSID,
    user: ws::PSID,
    tok_owner: ws::PSID,
    strict: bool,
) -> io::Result<ws::PSID> {
    if owner.is_null() {
        return Err(denied("missing owner SID"));
    }
    // SAFETY: All three SID pointers remain valid for the duration of the call.
    let ok = unsafe {
        ws::EqualSid(owner, user) != 0
            || (!strict
                && ws::EqualSid(tok_owner, user) == 0
                && ws::EqualSid(owner, tok_owner) != 0)
    };
    ok.then_some(owner)
        .ok_or_else(|| denied("owned by another principal"))
}

fn acl_ace_count(dacl: *mut ws::ACL) -> io::Result<u32> {
    let mut info = MaybeUninit::<ws::ACL_SIZE_INFORMATION>::zeroed();
    let len = u32::try_from(size_of::<ws::ACL_SIZE_INFORMATION>()).unwrap_or(0);
    let (ip, cls) = (info.as_mut_ptr().cast(), ws::AclSizeInformation);
    // SAFETY: `dacl` points inside a valid security descriptor and `info` is writable.
    unsafe {
        if ws::GetAclInformation(dacl, ip, len, cls) == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(info.assume_init().AceCount)
    }
}

fn read_allowed_ace(
    dacl: *mut ws::ACL,
    index: u32,
    allow_deny: bool,
) -> io::Result<Option<(u8, u32, ws::PSID)>> {
    let mut ace: *mut c_void = null_mut();
    // SAFETY: `index < AceCount`, `dacl` is valid, and every ACE begins with `ACE_HEADER`.
    let h = unsafe {
        if ws::GetAce(dacl, index, &raw mut ace) == 0 || ace.is_null() {
            return Err(denied("unreadable ACE"));
        }
        *ace.cast::<ws::ACE_HEADER>()
    };
    match h.AceType {
        1 | 6 if allow_deny => Ok(None),
        1 | 6 => Err(denied("deny ACE not permitted in strict DACL")),
        0 => {
            let off = offset_of!(ws::ACCESS_ALLOWED_ACE, SidStart);
            let sz = usize::from(h.AceSize);
            if sz < size_of::<ws::ACCESS_ALLOWED_ACE>() || sz < off.saturating_add(8) {
                return Err(denied("truncated ACE"));
            }
            // SAFETY: `ace` holds `ACCESS_ALLOWED_ACE` with an 8-byte SID header; `GetLengthSid` requires valid SID.
            let (mask, sid, valid) = unsafe {
                let a = &*ace.cast::<ws::ACCESS_ALLOWED_ACE>();
                let s: ws::PSID = (&raw const a.SidStart).cast_mut().cast();
                let ok = ws::IsValidSid(s) != 0
                    && usize::try_from(ws::GetLengthSid(s))
                        .ok()
                        .and_then(|l| off.checked_add(l))
                        .is_some_and(|end| end <= sz);
                (a.Mask, s, ok)
            };
            if !valid {
                return Err(denied("invalid SID in ACE"));
            }
            Ok(Some((h.AceFlags, mask, sid)))
        }
        _ => Err(denied("unsupported ACE type")),
    }
}

fn is_system_or_admin_sid(sid: ws::PSID) -> bool {
    // SAFETY: `sid` was validated by `IsValidSid` inside `read_allowed_ace`.
    unsafe {
        ws::IsWellKnownSid(sid, ws::WinLocalSystemSid) != 0
            || ws::IsWellKnownSid(sid, ws::WinBuiltinAdministratorsSid) != 0
    }
}

fn verify_safe_to_tighten(dacl: *mut ws::ACL, user: ws::PSID) -> io::Result<()> {
    if dacl.is_null() {
        return Err(denied("null DACL grants untrusted access"));
    }
    for i in 0..acl_ace_count(dacl)? {
        let Some((_, mask, sid)) = read_allowed_ace(dacl, i, true)? else {
            continue;
        };
        // SAFETY: `sid` is validated within ACE bounds and `user` is valid.
        let trusted = unsafe { ws::EqualSid(sid, user) != 0 } || is_system_or_admin_sid(sid);
        if !trusted && (mask & UNTRUSTED_WRITE_MASK) != 0 {
            return Err(denied(
                "existing directory grants untrusted write or permission rights",
            ));
        }
    }
    Ok(())
}

fn verify_private_sd(
    sd: ws::PSECURITY_DESCRIPTOR,
    owner: ws::PSID,
    dacl: *mut ws::ACL,
    user: ws::PSID,
    tok_owner: ws::PSID,
    is_dir: bool,
    strict: bool,
) -> io::Result<()> {
    let verified_owner = verify_owner_sid(owner, user, tok_owner, strict)?;
    if sd.is_null() || dacl.is_null() {
        return Err(denied("missing security descriptor or null DACL"));
    }
    let (mut ctrl, mut rev) = (0u16, 0u32);
    // SAFETY: `sd` is a valid security descriptor.
    if unsafe { ws::GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if strict && (ctrl & ws::SE_DACL_PROTECTED) == 0 {
        return Err(denied("DACL is not protected"));
    }
    let (mut has_owner, mut has_oici) = (false, false);
    for i in 0..acl_ace_count(dacl)? {
        let Some((flags, mask, sid)) = read_allowed_ace(dacl, i, !strict)? else {
            continue;
        };
        // SAFETY: `sid` is validated within ACE bounds; `user` and `verified_owner` are valid.
        let (is_user, is_owner) = unsafe {
            let u = ws::EqualSid(sid, user) != 0;
            (u, u || (!strict && ws::EqualSid(sid, verified_owner) != 0))
        };
        if is_owner {
            let fl = u32::from(flags);
            let full = (mask & wfs::FILE_ALL_ACCESS) == wfs::FILE_ALL_ACCESS
                || (mask & wf::GENERIC_ALL) != 0;
            if (fl & ws::INHERIT_ONLY_ACE) == 0 && (!strict || full) {
                has_owner = true;
            }
            if is_user
                && full
                && (fl & OICI_FLAGS) == OICI_FLAGS
                && (fl & ws::NO_PROPAGATE_INHERIT_ACE) == 0
            {
                has_oici = true;
            }
        } else if strict || !is_system_or_admin_sid(sid) {
            return Err(denied("DACL grants access to another principal"));
        }
    }
    if !has_owner || (is_dir && strict && !has_oici) {
        return Err(denied("missing required owner full-control ACE"));
    }
    Ok(())
}

#[cfg(test)]
fn verify_private_sd_for(
    sd: ws::PSECURITY_DESCRIPTOR,
    is_dir: bool,
    strict: bool,
    user: ws::PSID,
    tok_owner: ws::PSID,
) -> io::Result<()> {
    let (mut owner, mut def) = (null_mut::<c_void>(), 0i32);
    // SAFETY: `sd` is a valid self-relative security descriptor.
    if unsafe { ws::GetSecurityDescriptorOwner(sd, &raw mut owner, &raw mut def) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let dacl = dacl_ptr(sd)?;
    verify_private_sd(sd, owner, dacl, user, tok_owner, is_dir, strict)
}

/// Verifies an open handle is non-reparse, matches `is_dir`, has a valid `StableFileId`, and is private.
///
/// # Errors
/// Returns `PermissionDenied` or an OS error if any identity, owner, or DACL check fails.
pub fn verify_private_handle(file: &File, is_dir: bool, strict: bool) -> io::Result<()> {
    let id = file_identity(file)?;
    if id.is_reparse_point() || id.is_dir() != is_dir {
        return Err(denied("unexpected reparse point or file type"));
    }
    let _ = id.stable_id()?;
    let (user, owner) = (current_user_sid()?, current_owner_sid()?);
    let (sd, osid, dacl, _guard) = query_security(file)?;
    verify_private_sd(sd, osid, dacl, user.psid(), owner.psid(), is_dir, strict)
}

/// Opens an existing private directory read-only without following reparse points. Never mutates.
///
/// # Errors
/// Fails if any component is a reparse point, missing, or fails strict privacy checks.
pub fn open_existing_private_dir(path: &Path) -> io::Result<File> {
    let dir = open_dir_walk_no_follow(path)?;
    verify_private_handle(&dir, true, true)?;
    Ok(dir)
}

/// Opens an existing private child directory read-only relative to `parent`. Never mutates.
///
/// # Errors
/// Fails if missing, a reparse point, not a directory, or fails strict privacy checks.
pub fn open_existing_private_child_dir(parent: &File, name: &OsStr) -> io::Result<File> {
    let (a, s, o, d) = (DIR_READ_ACCESS, SHARE_ALL, FILE_OPEN, FILE_DIRECTORY_FILE);
    let dir = open_child_no_follow(parent, name, a, s, o, d)?;
    verify_private_handle(&dir, true, true)?;
    Ok(dir)
}

fn create_private_child_dir_checked(
    parent: &File,
    name: &OsStr,
    verify_new: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<File> {
    let (sd, a, s, d) = (
        owner_only_sd(true)?,
        DIR_READ_ACCESS,
        SHARE_ALL,
        FILE_DIRECTORY_FILE,
    );
    // SAFETY: `sd.raw_descriptor()` is a valid Win32 security descriptor alive for the call.
    match unsafe {
        open_child_no_follow_sd(
            parent,
            name,
            a | DELETE,
            SHARE_NO_DELETE,
            FILE_CREATE,
            d,
            sd.raw_descriptor(),
        )
    } {
        Ok(dir) => {
            let checked = (|| {
                let initial = file_identity(&dir)?.stable_id()?;
                verify_new(&dir)?;
                let ro = open_existing_private_child_dir(parent, name)?;
                if file_identity(&ro)?.stable_id()? != initial {
                    return Err(denied("directory changed after creation"));
                }
                Ok(ro)
            })();
            return match checked {
                Ok(ro) => Ok(ro),
                Err(err) => {
                    let _ = delete_handle(&dir);
                    Err(err)
                }
            };
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }
    let ro = open_child_no_follow(parent, name, a, s, FILE_OPEN, d)?;
    let initial = file_identity(&ro)?.stable_id()?;
    if verify_private_handle(&ro, true, true).is_ok() {
        return Ok(ro);
    }
    let user = current_user_sid()?;
    let (_, ro_owner, ro_dacl, _g1) = query_security(&ro)?;
    let _ = verify_owner_sid(ro_owner, user.psid(), user.psid(), true)?;
    verify_safe_to_tighten(ro_dacl, user.psid())?;

    let rw = open_child_no_follow(parent, name, wfs::WRITE_DAC | a, s, FILE_OPEN, d)?;
    if file_identity(&rw)?.stable_id()? != initial {
        return Err(denied("directory changed before ACL update"));
    }
    let (_, rw_owner, rw_dacl, _g2) = query_security(&rw)?;
    let _ = verify_owner_sid(rw_owner, user.psid(), user.psid(), true)?;
    verify_safe_to_tighten(rw_dacl, user.psid())?;
    apply_protected_dacl(rw.as_handle(), sd.raw_descriptor())?;
    verify_private_handle(&rw, true, true)?;
    drop(rw);
    let final_ro = open_existing_private_child_dir(parent, name)?;
    if file_identity(&final_ro)?.stable_id()? != initial {
        return Err(denied("directory changed after ACL update"));
    }
    Ok(final_ro)
}

/// Creates a private child directory relative to `parent`, or verifies/tightens an existing one.
///
/// # Errors
/// Fails on reparse points, foreign ownership, identity change during ACL update, or OS errors.
pub fn create_private_child_dir(parent: &File, name: &OsStr) -> io::Result<File> {
    create_private_child_dir_checked(parent, name, |d| verify_private_handle(d, true, true))
}

/// Walks existing ancestors without following reparse points and creates each missing
/// intermediate directory and the leaf with a verified protected owner-only DACL.
///
/// # Errors
/// Fails on reparse points, foreign ownership, invalid paths, or OS errors.
pub fn create_private_dir(path: &Path) -> io::Result<File> {
    let (mut cur, tail) = walk_existing_prefix_no_follow(path)?;
    for comp in tail {
        cur = create_private_child_dir(&cur, &comp)?;
    }
    Ok(cur)
}

fn create_private_file_new_in_checked(
    dir: &File,
    name: &OsStr,
    verify: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<File> {
    let (sd, a, s, f) = (
        owner_only_sd(false)?,
        PRIVATE_FILE_ACCESS,
        SHARE_ALL,
        FILE_NON_DIRECTORY_FILE,
    );
    // SAFETY: `sd.raw_descriptor()` is a valid Win32 security descriptor alive for the call.
    let file =
        unsafe { open_child_no_follow_sd(dir, name, a, s, FILE_CREATE, f, sd.raw_descriptor()) }?;
    if let Err(err) = verify(&file) {
        let _ = delete_handle(&file);
        return Err(err);
    }
    Ok(file)
}

/// Creates a brand-new private regular file inside `dir` with `DELETE` and verified owner-only DACL.
///
/// # Errors
/// Fails if already exists, invalid name, privacy verification fails, or on OS error.
pub fn create_private_file_new_in(dir: &File, name: &OsStr) -> io::Result<File> {
    create_private_file_new_in_checked(dir, name, |f| verify_private_handle(f, false, true))
}

/// Walks parents without following reparse points and creates a brand-new private regular file.
///
/// # Errors
/// Fails on reparse points, existing file, invalid path, privacy failure, or OS error.
pub fn create_private_file_new(path: &Path) -> io::Result<File> {
    let (parent, leaf) = open_parent_and_leaf_no_follow(path)?;
    create_private_file_new_in(&parent, &leaf)
}

/// Verifies `src_file` and `dst_dir` identities and renames `src_file` into `dst_dir`.
///
/// # Errors
/// Fails if `src_file` has no valid `StableFileId`, `dst_dir` is not a non-reparse directory
/// with a valid `StableFileId`, `dst_name` is invalid, or rename fails.
pub fn replace_handle_into(src: &File, dst: &File, name: &OsStr, replace: bool) -> io::Result<()> {
    let _ = file_identity(src)?.stable_id()?;
    let dst_id = file_identity(dst)?;
    if dst_id.is_reparse_point() || !dst_id.is_dir() {
        return Err(denied("destination is not a directory"));
    }
    let _ = dst_id.stable_id()?;
    rename_handle_to(src, dst, name, replace)
}

/// Opens child `name` relative to `dir`, verifies mandatory `StableFileId`, and unlinks via handle.
///
/// # Errors
/// Returns `ResourceBusy` on ID mismatch, `PermissionDenied` on reparse/type mismatch, or OS errors.
pub fn unlink_child_verified(
    dir: &File,
    name: &OsStr,
    is_dir: bool,
    expected: StableFileId,
) -> io::Result<()> {
    let opts = if is_dir {
        FILE_DIRECTORY_FILE
    } else {
        FILE_NON_DIRECTORY_FILE
    };
    let acc = DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let h = open_child_no_follow(dir, name, acc, SHARE_NO_DELETE, FILE_OPEN, opts)?;
    let id = file_identity(&h)?;
    if id.is_reparse_point() || id.is_dir() != is_dir {
        return Err(denied("entry type changed before unlink"));
    }
    if id.stable_id()? != expected {
        return Err(io::Error::new(
            ErrorKind::ResourceBusy,
            "stable id mismatch",
        ));
    }
    delete_handle(&h)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use fleet_core::win_ipc_acl::{current_user_sid_string, encode_wide_nul};

    use super::*;

    fn sd_from_sddl(sddl: &str) -> io::Result<LocalMem> {
        let wide = encode_wide_nul(OsStr::new(sddl))?;
        let mut raw: ws::PSECURITY_DESCRIPTOR = null_mut();
        // SAFETY: `wide` is NUL-terminated UTF-16; `raw` is freed by `LocalMem`.
        let ok = unsafe {
            wsa::ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide.as_ptr(),
                wsa::SDDL_REVISION_1,
                &raw mut raw,
                null_mut(),
            )
        };
        if ok == 0 || raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(LocalMem(raw))
    }

    fn sd_owner(sd: ws::PSECURITY_DESCRIPTOR) -> ws::PSID {
        let (mut owner, mut def) = (null_mut::<c_void>(), 0i32);
        // SAFETY: `sd` is a valid self-relative security descriptor.
        let ok = unsafe { ws::GetSecurityDescriptorOwner(sd, &raw mut owner, &raw mut def) };
        assert_ne!(ok, 0);
        owner
    }

    fn sid_of(f: &File) -> StableFileId {
        file_identity(f).unwrap().stable_id().unwrap()
    }

    #[test]
    fn protected_dacl_and_inheritable_ace_matrix() {
        let user = current_user_sid().unwrap();
        let us = current_user_sid_string().unwrap();
        for is_dir in [true, false] {
            let sd = owner_only_sd(is_dir).unwrap();
            // SAFETY: Both SID pointers remain valid across `EqualSid`.
            let eq = unsafe { ws::EqualSid(sd_owner(sd.raw_descriptor()), user.psid()) };
            assert_ne!(eq, 0);
        }

        let ba_sd = sd_from_sddl("O:BAD:P(A;;FA;;;BA)").unwrap();
        let ba_owner = sd_owner(ba_sd.0);
        let mk = |b: &str| format!("O:{us}D:{b}");
        let chk = |sddl: String, elev: bool, dir: bool, strict: bool, exp: bool| {
            let sd = sd_from_sddl(&sddl).unwrap();
            let u = user.psid();
            let tok = if elev { ba_owner } else { u };
            assert_eq!(
                verify_private_sd_for(sd.0, dir, strict, u, tok).is_ok(),
                exp,
                "{sddl} dir={dir} strict={strict}"
            );
        };
        let fa_dir = format!("(A;OICI;FA;;;{us})");
        let fa_file = format!("(A;;FA;;;{us})");
        let ba_base = format!("O:BAD:P{fa_file}(A;;FA;;;SY)(A;;FA;;;BA)");
        let ba_only = "O:BAD:(A;;FA;;;BA)(A;;FA;;;SY)";
        chk(mk(&format!("P{fa_dir}")), false, true, true, true);
        chk(mk(&fa_dir), false, true, true, false);
        chk(
            mk(&format!("P{fa_dir}(A;IOOI;FR;;;WD)")),
            false,
            true,
            true,
            false,
        );
        chk(
            mk(&format!("P{fa_dir}(A;IOOI;FR;;;WD)")),
            false,
            true,
            false,
            false,
        );
        chk(
            mk(&format!("P{fa_dir}(A;IOOI;FR;;;BA)")),
            false,
            true,
            true,
            false,
        );
        chk(mk(&format!("P{fa_file}")), false, true, true, false);
        chk(
            mk(&format!("P(A;OICINP;FA;;;{us})")),
            false,
            true,
            true,
            false,
        );
        chk(format!("O:BAD:P{fa_dir}"), true, true, true, false);
        chk(format!("O:BAD:P{fa_file}"), true, false, true, false);
        chk(ba_only.to_owned(), true, false, false, true);
        chk(ba_only.to_owned(), true, false, true, false);
        chk(ba_only.to_owned(), false, false, false, false);
        chk(format!("{ba_only}(A;;FR;;;WD)"), true, false, false, false);
        chk(ba_base.clone(), true, false, false, true);
        chk(format!("{ba_base}(A;;FW;;;WD)"), true, false, false, false);
        chk(
            format!("{ba_base}(A;;FA;;;S-1-5-21-0-0-0-1001)"),
            true,
            false,
            false,
            false,
        );
        chk(mk(&format!("P{fa_file}")), false, false, true, true);
        chk(mk(&fa_file), false, false, true, false);
        chk(
            mk(&format!("P(D;;FW;;;{us}){fa_dir}")),
            false,
            true,
            true,
            false,
        );
        chk(
            mk(&format!("P(D;;FW;;;{us}){fa_file}")),
            false,
            false,
            true,
            false,
        );
        chk(
            mk(&format!("P(D;;FW;;;WD){fa_file}")),
            false,
            false,
            false,
            true,
        );

        let root = tempfile::tempdir().unwrap();
        let acc = wfs::WRITE_DAC | READ_CONTROL | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
        let set_dacl = |path: &Path, body: &str| {
            let (p, l) = open_parent_and_leaf_no_follow(path).unwrap();
            let rw = open_child_no_follow(&p, &l, acc, SHARE_ALL, FILE_OPEN, FILE_DIRECTORY_FILE)
                .unwrap();
            let sd = sd_from_sddl(&mk(body)).unwrap();
            apply_protected_dacl(rw.as_handle(), sd.0).unwrap();
        };

        let nested_a = root.path().join("a");
        let nested_b = nested_a.join("b");
        let nested_c = nested_b.join("c");
        let _ = create_private_dir(&nested_c).unwrap();
        open_existing_private_dir(&nested_a).unwrap();
        open_existing_private_dir(&nested_b).unwrap();
        open_existing_private_dir(&nested_c).unwrap();
        assert!(open_existing_private_dir(root.path()).is_err());

        let priv_dir = root.path().join("priv");
        let id1 = sid_of(&create_private_dir(&priv_dir).unwrap());
        assert_eq!(sid_of(&create_private_dir(&priv_dir).unwrap()), id1);
        set_dacl(&priv_dir, &format!("P{fa_dir}(A;OICI;FR;;;WD)"));
        assert!(open_existing_private_dir(&priv_dir).is_err());

        let tightened = create_private_dir(&priv_dir).unwrap();
        assert_eq!(sid_of(&tightened), id1);
        verify_private_handle(&tightened, true, true).unwrap();
        drop(tightened);
        open_existing_private_dir(&priv_dir).unwrap();

        let deny_dir = root.path().join("deny-owner");
        let _ = create_private_dir(&deny_dir).unwrap();
        // Deny write bits without denying `SYNCHRONIZE`/`READ_CONTROL` so the handle opens and
        // `open_existing_private_dir` rejects it specifically in DACL verification.
        set_dacl(&deny_dir, &format!("P(D;;0x00000116;;;{us}){fa_dir}"));
        open_dir_walk_no_follow(&deny_dir).unwrap();
        assert_eq!(
            open_existing_private_dir(&deny_dir).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        let _ = create_private_dir(&deny_dir).unwrap();
        open_existing_private_dir(&deny_dir).unwrap();

        for (tag, extra) in [("wdac", "(A;OICI;WD;;;WD)"), ("gall", "(A;OICI;GA;;;WD)")] {
            let unsafe_dir = root.path().join(format!("unsafe-{tag}"));
            let _ = create_private_dir(&unsafe_dir).unwrap();
            set_dacl(&unsafe_dir, &format!("P{fa_dir}{extra}"));
            let err = create_private_dir(&unsafe_dir).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{tag}");
            assert!(open_existing_private_dir(&unsafe_dir).is_err(), "{tag}");
            let check = open_dir_walk_no_follow(&unsafe_dir).unwrap();
            let (_, _, dacl, _g) = query_security(&check).unwrap();
            assert_eq!(
                verify_safe_to_tighten(dacl, user.psid())
                    .unwrap_err()
                    .kind(),
                ErrorKind::PermissionDenied,
                "{tag} DACL must remain unmutated"
            );
        }
    }

    #[test]
    fn private_file_create_handle_rename_and_verified_unlink() {
        let root = tempfile::tempdir().unwrap();
        let dp = root.path().join("vault");
        let (dir, live, live_p) = (
            create_private_dir(&dp).unwrap(),
            OsStr::new("live.bin"),
            dp.join("live.bin"),
        );

        let mut f1 = create_private_file_new_in(&dir, OsStr::new("tmp-a")).unwrap();
        f1.write_all(b"payload-a").unwrap();
        let id1 = sid_of(&f1);
        verify_private_handle(&f1, false, true).unwrap();
        assert_eq!(
            replace_handle_into(&f1, &f1, live, false)
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );
        replace_handle_into(&f1, &dir, live, false).unwrap();
        drop(f1);
        assert!(!dp.join("tmp-a").exists() && std::fs::read(&live_p).unwrap() == b"payload-a");

        let mut f2 = create_private_file_new_in(&dir, OsStr::new("tmp-b")).unwrap();
        f2.write_all(b"payload-b").unwrap();
        let id2 = sid_of(&f2);
        assert_ne!(id1, id2);
        assert!(replace_handle_into(&f2, &dir, live, false).is_err());
        replace_handle_into(&f2, &dir, live, true).unwrap();
        drop(f2);
        assert_eq!(std::fs::read(&live_p).unwrap(), b"payload-b");

        let err = unlink_child_verified(&dir, live, false, id1).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ResourceBusy);
        assert!(live_p.exists());

        // Holding a `DELETE` handle blocks `unlink_child_verified` (`SHARE_NO_DELETE`).
        let del_acc = DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
        let held_del = open_child_no_follow(
            &dir,
            live,
            del_acc,
            SHARE_NO_DELETE,
            FILE_OPEN,
            FILE_NON_DIRECTORY_FILE,
        )
        .unwrap();
        assert_eq!(
            std::fs::rename(&live_p, dp.join("moved.bin"))
                .unwrap_err()
                .raw_os_error(),
            Some(32)
        );
        assert_eq!(
            unlink_child_verified(&dir, live, false, id2)
                .unwrap_err()
                .raw_os_error(),
            Some(32)
        );
        drop(held_del);

        unlink_child_verified(&dir, live, false, id2).unwrap();
        assert!(!live_p.exists());

        // Post-create verification failure deletes the newly created file/dir through its handle.
        let retry_file = OsStr::new("retry.bin");
        let err = create_private_file_new_in_checked(&dir, retry_file, |_| {
            Err(denied("forced verify fail"))
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!dp.join("retry.bin").exists());
        let ok_file = create_private_file_new_in(&dir, retry_file).unwrap();
        drop(ok_file);
        assert!(dp.join("retry.bin").exists());

        let retry_dir = OsStr::new("retry-dir");
        let err = create_private_child_dir_checked(&dir, retry_dir, |_| {
            Err(denied("forced dir verify fail"))
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!dp.join("retry-dir").exists());
        let ok_dir = create_private_child_dir(&dir, retry_dir).unwrap();
        verify_private_handle(&ok_dir, true, true).unwrap();
    }
}
