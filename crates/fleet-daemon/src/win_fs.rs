//! Windows owner-only protected DACLs, private file/directory creation,
//! open-handle ACL inspection, and sharing-violation-safe file moves/unlinks.

use std::ffi::c_void;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::fs::OpenOptionsExt as _;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle};
use std::path::Path;
use std::ptr;
use std::time::Duration;

use fleet_core::win_fs::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, file_identity};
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
    PROTECTED_DACL_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID, WinBuiltinAdministratorsSid,
    WinLocalSystemSid,
};
use windows_sys::Win32::Storage::FileSystem::{
    CREATE_NEW, CreateDirectoryW, CreateFileW, DELETE, FILE_ATTRIBUTE_NORMAL,
    FILE_DISPOSITION_FLAG_DELETE, FILE_DISPOSITION_FLAG_POSIX_SEMANTICS, FILE_DISPOSITION_INFO,
    FILE_DISPOSITION_INFO_EX, FILE_NAME_NORMALIZED, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE,
    FILE_SHARE_READ, FILE_SHARE_WRITE, FileDispositionInfo, FileDispositionInfoEx,
    GetFinalPathNameByHandleW, MoveFileExW, READ_CONTROL, SetFileInformationByHandle, WRITE_DAC,
};

/// Win32 `<winnt.h>` ACE type and flag tags (`ACCESS_ALLOWED_ACE_TYPE`, etc.).
const ACE_TYPE_ACCESS_ALLOWED: u8 = 0;
const ACE_TYPE_ACCESS_DENIED: u8 = 1;
const ACE_TYPE_ACCESS_DENIED_OBJECT: u8 = 6;
const ACE_FLAG_INHERIT_ONLY: u8 = 0x08;

pub(crate) use crate::server::win_pipe::atomic_replace_file;
use crate::server::win_pipe::{LocalMem, OwnerOnlySd, current_user_sid, encode_wide_nul_os};

fn owner_only_dir_sd() -> io::Result<OwnerOnlySd> {
    let sid = current_user_sid()?.to_sid_string()?;
    OwnerOnlySd::from_sddl(&format!("D:P(A;OICI;FA;;;{sid})"))
}

fn owner_only_file_sd() -> io::Result<OwnerOnlySd> {
    let sid = current_user_sid()?.to_sid_string()?;
    OwnerOnlySd::from_sddl(&format!("D:P(A;;FA;;;{sid})"))
}

fn dacl_ptr(sd: &OwnerOnlySd) -> io::Result<*mut ACL> {
    let mut present: i32 = 0;
    let mut dacl: *mut ACL = ptr::null_mut();
    let mut defaulted: i32 = 0;
    // SAFETY: `sd.raw()` is a valid self-relative security descriptor.
    let ok = unsafe {
        GetSecurityDescriptorDacl(
            sd.raw(),
            &raw mut present,
            &raw mut dacl,
            &raw mut defaulted,
        )
    };
    if ok == 0 || present == 0 || dacl.is_null() {
        return Err(io::Error::other("security descriptor lacks a DACL"));
    }
    Ok(dacl)
}

/// Applies `sd`'s protected DACL directly to an open file/directory handle.
fn apply_dacl_to_handle(handle: BorrowedHandle<'_>, sd: &OwnerOnlySd) -> io::Result<()> {
    let dacl = dacl_ptr(sd)?;
    // SAFETY: `handle` is an open handle with `WRITE_DAC`, and `dacl` points
    // into `sd`'s live self-relative security descriptor for the call duration.
    let status = unsafe {
        SetSecurityInfo(
            handle.as_raw_handle().cast(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            dacl,
            ptr::null_mut(),
        )
    };
    if status != ERROR_SUCCESS {
        return Err(io::Error::from_raw_os_error(
            i32::try_from(status).unwrap_or(0),
        ));
    }
    Ok(())
}

/// Creates `dir` (and missing parents) with a protected owner-only DACL
/// (`D:P(A;OICI;FA;;;<USER_SID>)`) atomically at creation time; if `dir`
/// already exists, opens its non-reparse handle and tightens its DACL.
pub(crate) fn create_private_dir(dir: &Path) -> io::Result<()> {
    if let Some(parent) = dir.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let sd = owner_only_dir_sd()?;
    let wide = encode_wide_nul_os(dir.as_os_str())?;
    let sa = sd.security_attributes();
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` remains valid for the
    // synchronous `CreateDirectoryW` call.
    let ok = unsafe { CreateDirectoryW(wide.as_ptr(), &raw const sa) };
    if ok != 0 {
        return Ok(());
    }
    // SAFETY: Reads thread-local Win32 error set by `CreateDirectoryW`.
    let err = unsafe { GetLastError() };
    if err != ERROR_ALREADY_EXISTS {
        return Err(io::Error::from_raw_os_error(
            i32::try_from(err).unwrap_or(0),
        ));
    }
    let handle = OpenOptions::new()
        .read(true)
        .access_mode(WRITE_DAC | READ_CONTROL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(dir)?;
    let id = file_identity(&handle)?;
    if id.is_reparse_point() || !id.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "directory is a reparse point or not a directory",
        ));
    }
    apply_dacl_to_handle(handle.as_handle(), &sd)
}

/// Creates `dir` with an owner-only protected DACL at creation time; if `dir`
/// already exists, returns `Ok(())` without modifying its existing ACL so a
/// subsequent [`verify_private_handle`] check catches any weakened permissions.
pub(crate) fn create_private_dir_strict(dir: &Path) -> io::Result<()> {
    let wide = encode_wide_nul_os(dir.as_os_str())?;
    let sd = owner_only_dir_sd()?;
    let sa = sd.security_attributes();
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` remains valid for the
    // synchronous `CreateDirectoryW` call.
    let ok = unsafe { CreateDirectoryW(wide.as_ptr(), &raw const sa) };
    if ok != 0 {
        return Ok(());
    }
    // SAFETY: Reads thread-local Win32 error set by `CreateDirectoryW`.
    let err = unsafe { GetLastError() };
    if err == ERROR_ALREADY_EXISTS {
        return Ok(());
    }
    Err(io::Error::from_raw_os_error(
        i32::try_from(err).unwrap_or(0),
    ))
}

/// Creates a brand-new regular file (`CREATE_NEW`) with an owner-only protected
/// DACL (`D:P(A;;FA;;;<USER_SID>)`) from creation time.
pub(crate) fn create_private_file_new(path: &Path) -> io::Result<File> {
    let wide = encode_wide_nul_os(path.as_os_str())?;
    let sd = owner_only_file_sd()?;
    let sa = sd.security_attributes();
    let share = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
    let flags = FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT;
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` remains valid for the
    // synchronous `CreateFileW` call.
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            share,
            &raw const sa,
            CREATE_NEW,
            flags,
            ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned a fresh owned file handle.
    Ok(unsafe { File::from_raw_handle(raw.cast()) })
}

/// Verifies on an already-open handle that it is not a reparse point, matches
/// `expect_dir`, is owned by the current user SID, has a non-null DACL, and
/// grants access only to permitted SIDs.
///
/// - `strict = true` (Fleet-created vaults and `.operations` workspaces): only
///   the current user SID is allowed in allow ACEs.
/// - `strict = false` (user-provided `file:` secret references): the current
///   user SID, `LocalSystem`, and `Administrators` are allowed; `Everyone`,
///   `Users`, `Authenticated Users`, and other user SIDs are refused.
pub(crate) fn verify_private_handle(file: &File, expect_dir: bool, strict: bool) -> io::Result<()> {
    let id = file_identity(file)?;
    if id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "path is a reparse point",
        ));
    }
    if id.is_dir() != expect_dir {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            if expect_dir {
                "path is not a directory"
            } else {
                "path is not a regular file"
            },
        ));
    }
    let current = current_user_sid()?;
    let mut owner_sid: PSID = ptr::null_mut();
    let mut dacl: *mut ACL = ptr::null_mut();
    let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
    // SAFETY: `file` owns a valid kernel handle; on success Windows allocates
    // `sd` via `LocalAlloc` which we immediately guard with `LocalMem`.
    let status = unsafe {
        GetSecurityInfo(
            file.as_raw_handle().cast(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &raw mut owner_sid,
            ptr::null_mut(),
            &raw mut dacl,
            ptr::null_mut(),
            &raw mut sd,
        )
    };
    if status != ERROR_SUCCESS {
        return Err(io::Error::from_raw_os_error(
            i32::try_from(status).unwrap_or(0),
        ));
    }
    let _guard = LocalMem(sd);
    if owner_sid.is_null() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "missing file owner SID",
        ));
    }
    // SAFETY: Both `owner_sid` (inside guarded `sd`) and `current.psid()` are valid.
    if unsafe { EqualSid(owner_sid, current.psid()) } == 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "owned by another user",
        ));
    }
    if dacl.is_null() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unrestricted null DACL",
        ));
    }
    let mut info = MaybeUninit::<ACL_SIZE_INFORMATION>::zeroed();
    let info_len = u32::try_from(size_of::<ACL_SIZE_INFORMATION>()).unwrap_or(0);
    // SAFETY: `dacl` points inside guarded `sd`, and `info` is writable for `info_len`.
    let ok =
        unsafe { GetAclInformation(dacl, info.as_mut_ptr().cast(), info_len, AclSizeInformation) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetAclInformation` succeeded and initialized `info`.
    let info = unsafe { info.assume_init() };
    let mut has_owner_allow = false;
    for index in 0..info.AceCount {
        let mut ace_ptr: *mut c_void = ptr::null_mut();
        // SAFETY: `index < info.AceCount` and `dacl` is valid inside guarded `sd`.
        let ok = unsafe { GetAce(dacl, index, &raw mut ace_ptr) };
        if ok == 0 || ace_ptr.is_null() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unreadable ACE in DACL",
            ));
        }
        // SAFETY: Every ACE begins with an `ACE_HEADER`.
        let header = unsafe { *ace_ptr.cast::<ACE_HEADER>() };
        match header.AceType {
            ACE_TYPE_ACCESS_DENIED | ACE_TYPE_ACCESS_DENIED_OBJECT => {}
            ACE_TYPE_ACCESS_ALLOWED => {
                let ace_size = usize::from(header.AceSize);
                let sid_offset = offset_of!(ACCESS_ALLOWED_ACE, SidStart);
                // A minimal valid Win32 `SID` header is 8 bytes (`Revision`,
                // `SubAuthorityCount`, 6-byte `IdentifierAuthority`).
                if ace_size < size_of::<ACCESS_ALLOWED_ACE>()
                    || ace_size < sid_offset.saturating_add(8)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "truncated ACCESS_ALLOWED_ACE",
                    ));
                }
                // SAFETY: `ace_ptr` is an `ACCESS_ALLOWED_ACE` with at least 8
                // bytes starting at `SidStart` inside guarded `sd`.
                let sid_ptr: PSID = unsafe {
                    (&raw const (*ace_ptr.cast::<ACCESS_ALLOWED_ACE>()).SidStart)
                        .cast_mut()
                        .cast()
                };
                // SAFETY: `sid_ptr` points to at least an 8-byte SID header in `sd`.
                if unsafe { IsValidSid(sid_ptr) } == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "invalid SID in DACL ACE",
                    ));
                }
                // SAFETY: `IsValidSid(sid_ptr)` just succeeded.
                let sid_len =
                    usize::try_from(unsafe { GetLengthSid(sid_ptr) }).unwrap_or(usize::MAX);
                if sid_offset
                    .checked_add(sid_len)
                    .is_none_or(|end| end > ace_size)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "SID exceeds ACCESS_ALLOWED_ACE bounds",
                    ));
                }
                // SAFETY: `sid_ptr` is validated within ACE bounds and `current.psid()` is valid.
                if unsafe { EqualSid(sid_ptr, current.psid()) != 0 } {
                    if (header.AceFlags & ACE_FLAG_INHERIT_ONLY) == 0 {
                        has_owner_allow = true;
                    }
                    continue;
                }
                if strict {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "DACL grants access to another principal",
                    ));
                }
                // SAFETY: `sid_ptr` is a valid SID inside guarded `sd`.
                let is_admin_or_system = unsafe {
                    IsWellKnownSid(sid_ptr, WinLocalSystemSid) != 0
                        || IsWellKnownSid(sid_ptr, WinBuiltinAdministratorsSid) != 0
                };
                if !is_admin_or_system {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "DACL grants access to group or others",
                    ));
                }
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "unsupported ACE type in DACL",
                ));
            }
        }
    }
    if !has_owner_allow {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "DACL does not grant access to current user",
        ));
    }
    Ok(())
}

/// Moves `src` to `dst` refusing to replace an existing entry (`NOREPLACE`),
/// with bounded retry on transient Windows sharing violations.
pub(crate) fn move_no_replace(src: &Path, dst: &Path) -> io::Result<()> {
    let src_wide = encode_wide_nul_os(src.as_os_str())?;
    let dst_wide = encode_wide_nul_os(dst.as_os_str())?;
    for attempt in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 strings.
        let ok = unsafe { MoveFileExW(src_wide.as_ptr(), dst_wide.as_ptr(), 0) };
        if ok != 0 {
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

/// Opens a directory handle without `FILE_SHARE_DELETE` (pinning the directory
/// against concurrent swap/rename while open) and without following reparse points.
pub(crate) fn open_dir_pinned_no_follow(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES | READ_CONTROL)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let id = file_identity(&file)?;
    if id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "directory is a reparse point",
        ));
    }
    if !id.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    Ok(file)
}

/// Opens a directory handle with minimal metadata/ACL rights (`FILE_READ_ATTRIBUTES | READ_CONTROL`)
/// and full sharing (`READ | WRITE | DELETE`) without following reparse points,
/// allowing concurrent directory renames/moves on Windows NTFS.
pub(crate) fn open_dir_metadata_no_follow(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES | READ_CONTROL)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let id = file_identity(&file)?;
    if id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "directory is a reparse point",
        ));
    }
    if !id.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    Ok(file)
}

/// Resolves the live filesystem path of an open handle via
/// `GetFinalPathNameByHandleW` (tracks moves/renames of the pinned object).
pub(crate) fn handle_path(file: &File) -> io::Result<std::path::PathBuf> {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt as _;

    let mut buf = vec![0u16; 512];
    for _ in 0..4 {
        let cap = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: `file` owns a valid handle and `buf` is writable for `cap` UTF-16 units.
        let len = unsafe {
            GetFinalPathNameByHandleW(
                file.as_raw_handle().cast(),
                buf.as_mut_ptr(),
                cap,
                FILE_NAME_NORMALIZED,
            )
        };
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let len_usize = usize::try_from(len).unwrap_or(0);
        if len_usize < buf.len() {
            let os = OsString::from_wide(&buf[..len_usize]);
            return Ok(std::path::PathBuf::from(os));
        }
        buf.resize(len_usize.saturating_add(16), 0);
    }
    Err(io::Error::other("handle path length grew repeatedly"))
}

/// Unlinks a file or empty directory without following reparse points, using
/// POSIX-semantics disposition (`FileDispositionInfoEx`) so an entry can be
/// unlinked immediately even while the caller still holds an open handle to it.
pub(crate) fn unlink_no_follow(path: &Path, is_dir: bool) -> io::Result<()> {
    let mut flags = FILE_FLAG_OPEN_REPARSE_POINT;
    if is_dir {
        flags |= FILE_FLAG_BACKUP_SEMANTICS;
    }
    let handle = OpenOptions::new()
        .access_mode(DELETE | FILE_READ_ATTRIBUTES)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(flags)
        .open(path)?;
    let id = file_identity(&handle)?;
    if id.is_reparse_point() || id.is_dir() != is_dir {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "entry type changed before unlink",
        ));
    }
    let ex = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    let ex_len = u32::try_from(size_of::<FILE_DISPOSITION_INFO_EX>()).unwrap_or(0);
    // SAFETY: `handle` is open with `DELETE`, and `ex` is a valid stack struct.
    let ok = unsafe {
        SetFileInformationByHandle(
            handle.as_raw_handle().cast(),
            FileDispositionInfoEx,
            (&raw const ex).cast(),
            ex_len,
        )
    };
    if ok != 0 {
        return Ok(());
    }
    let ex_err = io::Error::last_os_error();
    if ex_err.kind() == io::ErrorKind::DirectoryNotEmpty {
        return Err(ex_err);
    }
    let basic = FILE_DISPOSITION_INFO { DeleteFile: true };
    let basic_len = u32::try_from(size_of::<FILE_DISPOSITION_INFO>()).unwrap_or(0);
    // SAFETY: `handle` is open with `DELETE`, and `basic` is a valid stack struct.
    let ok = unsafe {
        SetFileInformationByHandle(
            handle.as_raw_handle().cast(),
            FileDispositionInfo,
            (&raw const basic).cast(),
            basic_len,
        )
    };
    if ok != 0 {
        return Ok(());
    }
    Err(io::Error::last_os_error())
}

/// Test helper that sets a protected DACL granting `Everyone` read access alongside
/// the current user so security tests can prove loosened ACLs fail closed.
#[cfg(test)]
pub(crate) fn grant_everyone_read_for_test(path: &Path, is_dir: bool) -> io::Result<()> {
    let sid = current_user_sid()?.to_sid_string()?;
    let sddl = if is_dir {
        format!("D:P(A;OICI;FA;;;{sid})(A;OICI;FR;;;WD)")
    } else {
        format!("D:P(A;;FA;;;{sid})(A;;FR;;;WD)")
    };
    let sd = OwnerOnlySd::from_sddl(&sddl)?;
    let mut opts = OpenOptions::new();
    opts.read(true).access_mode(WRITE_DAC | READ_CONTROL);
    if is_dir {
        opts.custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
    } else {
        opts.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let handle = opts.open(path)?;
    apply_dacl_to_handle(handle.as_handle(), &sd)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    #[test]
    fn private_dir_and_file_verify_strict_and_reject_everyone_read() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("priv");
        create_private_dir_strict(&dir).unwrap();
        let dh = fleet_core::win_fs::open_dir_no_follow(&dir).unwrap();
        verify_private_handle(&dh, true, true).unwrap();

        let file_path = dir.join("secret.bin");
        let mut f = create_private_file_new(&file_path).unwrap();
        f.write_all(b"top-secret").unwrap();
        verify_private_handle(&f, false, true).unwrap();
        drop(f);

        grant_everyone_read_for_test(&file_path, false).unwrap();
        let reopened = fleet_core::win_fs::open_file_no_follow(&file_path).unwrap();
        assert!(verify_private_handle(&reopened, false, true).is_err());
        assert!(verify_private_handle(&reopened, false, false).is_err());
        drop(reopened);

        grant_everyone_read_for_test(&dir, true).unwrap();
        let reopened_dir = fleet_core::win_fs::open_dir_no_follow(&dir).unwrap();
        assert!(verify_private_handle(&reopened_dir, true, true).is_err());
    }
}
