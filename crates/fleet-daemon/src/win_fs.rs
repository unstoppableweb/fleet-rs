//! Windows owner-only protected DACLs, private file/directory creation,
//! open-handle ACL inspection, and sharing-violation-safe file moves/unlinks.

use std::ffi::{OsString, c_void};
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::ffi::OsStringExt as _;
use std::os::windows::fs::OpenOptionsExt as _;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle};
use std::path::{Path, PathBuf};
use std::ptr::{self, null_mut};
use std::time::Duration;

use fleet_core::win_fs::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, file_identity};
pub(crate) use fleet_core::win_fs::{open_dir_metadata_no_follow, open_dir_pinned_no_follow};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_SHARING_VIOLATION, ERROR_SUCCESS,
    GENERIC_READ, GENERIC_WRITE, GetLastError, INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::Security::Authorization::{
    GetSecurityInfo, SE_FILE_OBJECT, SetSecurityInfo,
};
use windows_sys::Win32::Security::{
    ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, ACL_SIZE_INFORMATION, AclSizeInformation,
    DACL_SECURITY_INFORMATION, EqualSid, GetAce, GetAclInformation, GetLengthSid,
    GetSecurityDescriptorDacl, IsValidSid, IsWellKnownSid, OWNER_SECURITY_INFORMATION,
    PROTECTED_DACL_SECURITY_INFORMATION, PSID, WinBuiltinAdministratorsSid, WinLocalSystemSid,
};
use windows_sys::Win32::Storage::FileSystem::{
    CREATE_NEW, CreateDirectoryW, CreateFileW, DELETE, FILE_ATTRIBUTE_NORMAL,
    FILE_DISPOSITION_FLAG_DELETE, FILE_DISPOSITION_FLAG_POSIX_SEMANTICS, FILE_DISPOSITION_INFO,
    FILE_DISPOSITION_INFO_EX, FILE_NAME_NORMALIZED, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE,
    FILE_SHARE_READ, FILE_SHARE_WRITE, FileDispositionInfo, FileDispositionInfoEx,
    GetFinalPathNameByHandleW, MoveFileExW, READ_CONTROL, SetFileInformationByHandle, WRITE_DAC,
};

const ACE_TYPE_ACCESS_ALLOWED: u8 = 0;
const ACE_TYPE_ACCESS_DENIED: u8 = 1;
const ACE_TYPE_ACCESS_DENIED_OBJECT: u8 = 6;
const ACE_FLAG_INHERIT_ONLY: u8 = 0x08;

pub(crate) use crate::server::win_pipe::atomic_replace_file;
use crate::server::win_pipe::{
    LocalMem, OwnerOnlySd, current_owner_sid, current_user_sid, encode_wide_nul_os,
};

fn denied(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, msg)
}

fn os_err(code: u32) -> io::Error {
    io::Error::from_raw_os_error(i32::try_from(code).unwrap_or(0))
}

const fn reparse_flags(is_dir: bool) -> u32 {
    if is_dir {
        FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS
    } else {
        FILE_FLAG_OPEN_REPARSE_POINT
    }
}

fn owner_only_sd(is_dir: bool) -> io::Result<OwnerOnlySd> {
    let sid = current_user_sid()?.to_sid_string()?;
    let ace = if is_dir { "OICI" } else { "" };
    OwnerOnlySd::from_sddl(&format!("D:P(A;{ace};FA;;;{sid})"))
}

fn dacl_ptr(sd: &OwnerOnlySd) -> io::Result<*mut ACL> {
    let (mut present, mut def, mut dacl) = (0i32, 0i32, null_mut::<ACL>());
    // SAFETY: `sd.raw()` is a valid self-relative security descriptor.
    let ok = unsafe {
        GetSecurityDescriptorDacl(sd.raw(), &raw mut present, &raw mut dacl, &raw mut def)
    };
    if ok == 0 || present == 0 || dacl.is_null() {
        return Err(io::Error::other("security descriptor has no DACL"));
    }
    Ok(dacl)
}

fn apply_dacl_to_handle(handle: BorrowedHandle<'_>, sd: &OwnerOnlySd) -> io::Result<()> {
    let (dacl, h) = (dacl_ptr(sd)?, handle.as_raw_handle().cast());
    let info = DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION;
    // SAFETY: `h` is open with `WRITE_DAC` and `dacl` stays valid inside `sd`.
    let st = unsafe {
        SetSecurityInfo(
            h,
            SE_FILE_OBJECT,
            info,
            null_mut(),
            null_mut(),
            dacl,
            null_mut(),
        )
    };
    if st == ERROR_SUCCESS {
        Ok(())
    } else {
        Err(os_err(st))
    }
}

fn create_dir_sd(dir: &Path, sd: &OwnerOnlySd) -> io::Result<bool> {
    let (wide, sa) = (
        encode_wide_nul_os(dir.as_os_str())?,
        sd.security_attributes(),
    );
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` remains valid for the call.
    if unsafe { CreateDirectoryW(wide.as_ptr(), &raw const sa) } != 0 {
        return Ok(true);
    }
    // SAFETY: Reads thread-local Win32 error set by `CreateDirectoryW`.
    match unsafe { GetLastError() } {
        ERROR_ALREADY_EXISTS => Ok(false),
        err => Err(os_err(err)),
    }
}

pub(crate) fn create_private_dir(dir: &Path) -> io::Result<()> {
    if let Some(p) = dir.parent()
        && !p.as_os_str().is_empty()
    {
        std::fs::create_dir_all(p)?;
    }
    let sd = owner_only_sd(true)?;
    if create_dir_sd(dir, &sd)? {
        return Ok(());
    }
    let handle = OpenOptions::new()
        .read(true)
        .access_mode(WRITE_DAC | READ_CONTROL)
        .custom_flags(reparse_flags(true))
        .open(dir)?;
    let id = file_identity(&handle)?;
    if id.is_reparse_point() || !id.is_dir() {
        return Err(denied("directory is a reparse point or not a directory"));
    }
    let (user, owner) = (current_user_sid()?, current_owner_sid()?);
    let (owner_sid, _, _sd_guard) = query_security_info(&handle, false)?;
    verify_owner_sid(owner_sid, user.psid(), owner.psid())?;
    apply_dacl_to_handle(handle.as_handle(), &sd)
}

pub(crate) fn create_private_dir_strict(dir: &Path) -> io::Result<()> {
    create_dir_sd(dir, &owner_only_sd(true)?).map(|_| ())
}

/// Creates a brand-new regular file (`CREATE_NEW`) with an owner-only protected DACL.
pub(crate) fn create_private_file_new(path: &Path) -> io::Result<File> {
    let (wide, sd) = (encode_wide_nul_os(path.as_os_str())?, owner_only_sd(false)?);
    let sa = sd.security_attributes();
    let share = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
    let flags = FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT;
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` remains valid for the call.
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            share,
            &raw const sa,
            CREATE_NEW,
            flags,
            null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned a fresh owned file handle.
    Ok(unsafe { File::from_raw_handle(raw.cast()) })
}

fn query_security_info(file: &File, include_dacl: bool) -> io::Result<(PSID, *mut ACL, LocalMem)> {
    let (mut owner, mut dacl, mut sd) = (
        null_mut::<c_void>(),
        null_mut::<ACL>(),
        null_mut::<c_void>(),
    );
    let flags = OWNER_SECURITY_INFORMATION
        | if include_dacl {
            DACL_SECURITY_INFORMATION
        } else {
            0
        };
    let dacl_out = if include_dacl {
        &raw mut dacl
    } else {
        null_mut()
    };
    let h = file.as_raw_handle().cast();
    // SAFETY: `h` is a valid handle; `sd` is allocated by Windows and guarded by `LocalMem`.
    let st = unsafe {
        GetSecurityInfo(
            h,
            SE_FILE_OBJECT,
            flags,
            &raw mut owner,
            null_mut(),
            dacl_out,
            null_mut(),
            &raw mut sd,
        )
    };
    if st == ERROR_SUCCESS {
        Ok((owner, dacl, LocalMem(sd)))
    } else {
        Err(os_err(st))
    }
}

/// Accepts files owned by `token_user`, or by `token_owner` to support elevated
/// tokens whose default owner is Administrators.
fn verify_owner_sid(owner_sid: PSID, token_user: PSID, token_owner: PSID) -> io::Result<()> {
    if owner_sid.is_null() {
        return Err(denied("missing file owner SID"));
    }
    // SAFETY: All three SID pointers are valid for the duration of the call.
    if unsafe { EqualSid(owner_sid, token_user) != 0 } {
        return Ok(());
    }
    // SAFETY: `token_owner`, `token_user`, and `owner_sid` are valid SIDs.
    if unsafe { EqualSid(token_owner, token_user) == 0 && EqualSid(owner_sid, token_owner) != 0 } {
        return Ok(());
    }
    Err(denied("owned by another user"))
}

/// Verifies handle type, owner (`TokenUser` or elevated `TokenOwner`), and DACL.
pub(crate) fn verify_private_handle(file: &File, expect_dir: bool, strict: bool) -> io::Result<()> {
    let id = file_identity(file)?;
    if id.is_reparse_point() {
        return Err(denied("path is a reparse point"));
    }
    if id.is_dir() != expect_dir {
        return Err(denied(if expect_dir {
            "not a directory"
        } else {
            "not a regular file"
        }));
    }
    let (user, owner) = (current_user_sid()?, current_owner_sid()?);
    let (owner_sid, dacl, _guard) = query_security_info(file, true)?;
    verify_private_sd(owner_sid, dacl, user.psid(), owner.psid(), strict)
}

fn verify_private_sd(
    owner_sid: PSID,
    dacl: *mut ACL,
    token_user: PSID,
    token_owner: PSID,
    strict: bool,
) -> io::Result<()> {
    verify_owner_sid(owner_sid, token_user, token_owner)?;
    if dacl.is_null() {
        return Err(denied("unrestricted null DACL"));
    }
    let mut info = MaybeUninit::<ACL_SIZE_INFORMATION>::zeroed();
    let info_len = u32::try_from(size_of::<ACL_SIZE_INFORMATION>()).unwrap_or(0);
    // SAFETY: `dacl` points inside a valid security descriptor, and `info` is writable.
    let ok =
        unsafe { GetAclInformation(dacl, info.as_mut_ptr().cast(), info_len, AclSizeInformation) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetAclInformation` succeeded and initialized `info`.
    let ace_count = unsafe { info.assume_init() }.AceCount;
    let mut has_owner_allow = false;
    for index in 0..ace_count {
        let mut ace_ptr: *mut c_void = null_mut();
        // SAFETY: `index < ace_count` and `dacl` is valid.
        if unsafe { GetAce(dacl, index, &raw mut ace_ptr) } == 0 || ace_ptr.is_null() {
            return Err(denied("unreadable ACE in DACL"));
        }
        // SAFETY: Every ACE begins with an `ACE_HEADER`.
        let h = unsafe { *ace_ptr.cast::<ACE_HEADER>() };
        match h.AceType {
            ACE_TYPE_ACCESS_DENIED | ACE_TYPE_ACCESS_DENIED_OBJECT => {}
            ACE_TYPE_ACCESS_ALLOWED => {
                let (sid_off, sz) = (
                    offset_of!(ACCESS_ALLOWED_ACE, SidStart),
                    usize::from(h.AceSize),
                );
                if sz < size_of::<ACCESS_ALLOWED_ACE>() || sz < sid_off.saturating_add(8) {
                    return Err(denied("truncated ACCESS_ALLOWED_ACE"));
                }
                // SAFETY: `ace_ptr` holds an `ACCESS_ALLOWED_ACE` with at least an 8-byte SID header.
                let sid: PSID = unsafe {
                    (&raw const (*ace_ptr.cast::<ACCESS_ALLOWED_ACE>()).SidStart)
                        .cast_mut()
                        .cast()
                };
                // SAFETY: `sid` points to at least an 8-byte SID header.
                if unsafe { IsValidSid(sid) } == 0 {
                    return Err(denied("invalid SID in DACL ACE"));
                }
                // SAFETY: `IsValidSid(sid)` succeeded above.
                let sid_len = usize::try_from(unsafe { GetLengthSid(sid) }).unwrap_or(usize::MAX);
                if sid_off.checked_add(sid_len).is_none_or(|end| end > sz) {
                    return Err(denied("SID exceeds ACCESS_ALLOWED_ACE bounds"));
                }
                // SAFETY: `sid` is validated within ACE bounds and `token_user` is valid.
                if unsafe { EqualSid(sid, token_user) != 0 } {
                    has_owner_allow |= (h.AceFlags & ACE_FLAG_INHERIT_ONLY) == 0;
                    continue;
                }
                if strict {
                    return Err(denied("DACL grants access to another principal"));
                }
                // SAFETY: `sid` is a valid SID.
                let admin_or_sys = unsafe {
                    IsWellKnownSid(sid, WinLocalSystemSid) != 0
                        || IsWellKnownSid(sid, WinBuiltinAdministratorsSid) != 0
                };
                if !admin_or_sys {
                    return Err(denied("DACL grants access to group or others"));
                }
            }
            _ => return Err(denied("unsupported ACE type in DACL")),
        }
    }
    if has_owner_allow {
        Ok(())
    } else {
        Err(denied("DACL does not grant access to current user"))
    }
}

/// Moves `src` to `dst` refusing to replace an existing entry (`NOREPLACE`).
pub(crate) fn move_no_replace(src: &Path, dst: &Path) -> io::Result<()> {
    let (src_w, dst_w) = (
        encode_wide_nul_os(src.as_os_str())?,
        encode_wide_nul_os(dst.as_os_str())?,
    );
    for attempt in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 strings.
        if unsafe { MoveFileExW(src_w.as_ptr(), dst_w.as_ptr(), 0) } != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        let raw = err.raw_os_error().map(i32::cast_unsigned);
        if attempt < 9 && matches!(raw, Some(ERROR_SHARING_VIOLATION | ERROR_ACCESS_DENIED)) {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        return Err(err);
    }
    Err(io::Error::other("move retries exhausted"))
}

/// Returns the current normalized path of an already-open handle.
pub(crate) fn handle_path(file: &File) -> io::Result<PathBuf> {
    let (h, mut cap) = (file.as_raw_handle().cast(), 260usize);
    for _ in 0..3 {
        let mut buf = vec![0u16; cap];
        let cap_u32 = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: `buf` is writable for `cap_u32` UTF-16 code units.
        let len = unsafe {
            GetFinalPathNameByHandleW(h, buf.as_mut_ptr(), cap_u32, FILE_NAME_NORMALIZED)
        };
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let n = usize::try_from(len).unwrap_or(usize::MAX);
        if n < buf.len() {
            return Ok(PathBuf::from(OsString::from_wide(&buf[..n])));
        }
        cap = n.saturating_add(16);
    }
    Err(io::Error::other("handle path grew repeatedly"))
}

fn set_disp<T>(h: *mut c_void, class: i32, val: &T) -> bool {
    let len = u32::try_from(size_of::<T>()).unwrap_or(0);
    // SAFETY: `h` is open with `DELETE` and `val` is a valid aligned disposition struct.
    unsafe { SetFileInformationByHandle(h, class, ptr::from_ref(val).cast(), len) != 0 }
}

pub(crate) fn unlink_no_follow(
    path: &Path,
    is_dir: bool,
    expected_id: Option<(u64, u64)>,
) -> io::Result<()> {
    let share = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
    let handle = OpenOptions::new()
        .access_mode(DELETE | FILE_READ_ATTRIBUTES)
        .share_mode(share)
        .custom_flags(reparse_flags(is_dir))
        .open(path)?;
    let id = file_identity(&handle)?;
    if id.is_reparse_point() || id.is_dir() != is_dir {
        return Err(denied("entry type changed before unlink"));
    }
    if expected_id.is_some_and(|exp| id.id() != exp) {
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "entry identity changed before unlink",
        ));
    }
    let h = handle.as_raw_handle().cast();
    let ex = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    if set_disp(h, FileDispositionInfoEx, &ex) {
        return Ok(());
    }
    let ex_err = io::Error::last_os_error();
    if ex_err.kind() == io::ErrorKind::DirectoryNotEmpty {
        return Err(ex_err);
    }
    let legacy = FILE_DISPOSITION_INFO { DeleteFile: true };
    if set_disp(h, FileDispositionInfo, &legacy) {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
pub(crate) fn grant_everyone_read_for_test(path: &Path, is_dir: bool) -> io::Result<()> {
    let sid = current_user_sid()?.to_sid_string()?;
    let ace = if is_dir { "OICI" } else { "" };
    let sd = OwnerOnlySd::from_sddl(&format!("D:P(A;{ace};FA;;;{sid})(A;{ace};FR;;;WD)"))?;
    let h = OpenOptions::new()
        .read(true)
        .access_mode(WRITE_DAC | READ_CONTROL)
        .custom_flags(reparse_flags(is_dir))
        .open(path)?;
    apply_dacl_to_handle(h.as_handle(), &sd)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use fleet_core::win_fs::{open_dir_no_follow, open_file_no_follow};
    use windows_sys::Win32::Security::GetSecurityDescriptorOwner;

    use super::*;

    #[test]
    fn private_acl_token_owner_and_identity_unlink() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("priv");
        create_private_dir_strict(&dir).unwrap();
        verify_private_handle(&open_dir_no_follow(&dir).unwrap(), true, true).unwrap();
        let fp = dir.join("s.bin");
        let mut f = create_private_file_new(&fp).unwrap();
        f.write_all(b"top-secret").unwrap();
        let id_f = file_identity(&f).unwrap().id();
        verify_private_handle(&f, false, true).unwrap();
        drop(f);
        grant_everyone_read_for_test(&fp, false).unwrap();
        let re = open_file_no_follow(&fp).unwrap();
        assert!(verify_private_handle(&re, false, true).is_err());
        assert!(verify_private_handle(&re, false, false).is_err());
        drop(re);
        grant_everyone_read_for_test(&dir, true).unwrap();
        assert!(verify_private_handle(&open_dir_no_follow(&dir).unwrap(), true, true).is_err());

        let user = current_user_sid().unwrap();
        let us = user.to_sid_string().unwrap();
        let sd = |s: &str| OwnerOnlySd::from_sddl(s).unwrap();
        let admin = sd(&format!("O:BAD:P(A;;FA;;;{us})"));
        let foreign = sd(&format!("O:BAD:P(A;;FA;;;{us})(A;;FR;;;WD)"));
        let other = sd("O:BAD:P(A;;FA;;;S-1-5-21-0-0-0-1002)");
        let (mut ba, mut def) = (null_mut::<c_void>(), 0i32);
        // SAFETY: `admin.raw()` is a valid self-relative security descriptor.
        let ok = unsafe { GetSecurityDescriptorOwner(admin.raw(), &raw mut ba, &raw mut def) };
        assert_ne!(ok, 0);
        let (ad, fd, od, u) = (
            dacl_ptr(&admin).unwrap(),
            dacl_ptr(&foreign).unwrap(),
            dacl_ptr(&other).unwrap(),
            user.psid(),
        );
        for (d, o, exp) in [
            (ad, u, false),
            (ad, ba, true),
            (fd, ba, false),
            (od, ba, false),
        ] {
            assert_eq!(verify_private_sd(ba, d, u, o, true).is_ok(), exp);
            assert_eq!(verify_private_sd(ba, d, u, o, false).is_ok(), exp);
        }

        let fb = create_private_file_new(&root.path().join("b.bin")).unwrap();
        let id_b = file_identity(&fb).unwrap().id();
        drop(fb);
        assert!(unlink_no_follow(&fp, false, Some(id_b)).is_err() && fp.exists());
        unlink_no_follow(&fp, false, Some(id_f)).unwrap();
        assert!(!fp.exists());
    }
}
