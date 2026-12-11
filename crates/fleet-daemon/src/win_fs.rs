//! Windows owner-only protected DACLs, private files/dirs, and safe moves/unlinks.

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
use windows_sys::Win32::Foundation as wf;
use windows_sys::Win32::Security as ws;
use windows_sys::Win32::Security::Authorization as wsa;
use windows_sys::Win32::Storage::FileSystem as wfs;

pub(crate) use crate::server::win_pipe::atomic_replace_file;
use crate::server::win_pipe::{
    LocalMem, OwnerOnlySd, current_owner_sid, current_user_sid, encode_wide_nul_os,
};

const SHARE_ALL: u32 = wfs::FILE_SHARE_READ | wfs::FILE_SHARE_WRITE | wfs::FILE_SHARE_DELETE;

fn denied(m: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, m)
}
fn os_err(c: u32) -> io::Error {
    io::Error::from_raw_os_error(i32::try_from(c).unwrap_or(0))
}
const fn nf(dir: bool) -> u32 {
    FILE_FLAG_OPEN_REPARSE_POINT | if dir { FILE_FLAG_BACKUP_SEMANTICS } else { 0 }
}
fn open_h(path: &Path, acc: u32, dir: bool) -> io::Result<File> {
    let mut o = OpenOptions::new();
    o.access_mode(acc)
        .share_mode(SHARE_ALL)
        .custom_flags(nf(dir));
    o.open(path)
}
fn owner_only_sd(dir: bool) -> io::Result<OwnerOnlySd> {
    let sid = current_user_sid()?.to_sid_string()?;
    let a = if dir { "OICI" } else { "" };
    OwnerOnlySd::from_sddl(&format!("O:{sid}D:P(A;{a};FA;;;{sid})"))
}
fn dacl_ptr(sd: &OwnerOnlySd) -> io::Result<*mut ws::ACL> {
    let (mut p, mut d, mut dacl) = (0i32, 0i32, null_mut::<ws::ACL>());
    // SAFETY: `sd.raw()` is a valid self-relative security descriptor.
    let ok =
        unsafe { ws::GetSecurityDescriptorDacl(sd.raw(), &raw mut p, &raw mut dacl, &raw mut d) };
    (ok != 0 && p != 0 && !dacl.is_null())
        .then_some(dacl)
        .ok_or_else(|| io::Error::other("dacl"))
}
fn apply_dacl(handle: BorrowedHandle<'_>, sd: &OwnerOnlySd) -> io::Result<()> {
    let (dacl, h, n) = (dacl_ptr(sd)?, handle.as_raw_handle().cast(), null_mut());
    let fl = ws::DACL_SECURITY_INFORMATION | ws::PROTECTED_DACL_SECURITY_INFORMATION;
    // SAFETY: `h` has `WRITE_DAC` and `dacl` stays valid inside `sd`.
    let st = unsafe { wsa::SetSecurityInfo(h, wsa::SE_FILE_OBJECT, fl, n, n, dacl, null_mut()) };
    (st == wf::ERROR_SUCCESS)
        .then_some(())
        .ok_or_else(|| os_err(st))
}
fn create_dir_sd(dir: &Path, sd: &OwnerOnlySd) -> io::Result<bool> {
    let w = encode_wide_nul_os(dir.as_os_str())?;
    let sa = sd.security_attributes();
    // SAFETY: `w` is NUL-terminated UTF-16 and `sa` remains valid; `GetLastError` is thread-local.
    unsafe {
        if wfs::CreateDirectoryW(w.as_ptr(), &raw const sa) != 0 {
            return Ok(true);
        }
        match wf::GetLastError() {
            wf::ERROR_ALREADY_EXISTS => Ok(false),
            err => Err(os_err(err)),
        }
    }
}
pub(crate) fn create_private_dir(dir: &Path) -> io::Result<()> {
    if let Some(p) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(p)?;
    }
    let sd = owner_only_sd(true)?;
    if create_dir_sd(dir, &sd)? {
        return Ok(());
    }
    let ro = open_h(dir, wfs::READ_CONTROL | wfs::FILE_READ_ATTRIBUTES, true)?;
    let ro_id = file_identity(&ro)?;
    if ro_id.is_reparse_point() || !ro_id.is_dir() {
        return Err(denied("reparse point or not a directory"));
    }
    let initial = ro_id.stable_id()?;
    if verify_private_handle(&ro, true, true).is_ok() {
        return Ok(());
    }
    let acc = wfs::WRITE_DAC | wfs::READ_CONTROL | wfs::FILE_READ_ATTRIBUTES;
    let rw = open_h(dir, acc, true)?;
    let rw_id = file_identity(&rw)?;
    if rw_id.is_reparse_point() || !rw_id.is_dir() || rw_id.stable_id()? != initial {
        return Err(denied("directory changed before ACL update"));
    }
    let (user, owner) = (current_user_sid()?, current_owner_sid()?);
    let (osid, _, _g) = query_sec(&rw, false)?;
    verify_owner_sid(osid, user.psid(), owner.psid())?;
    apply_dacl(rw.as_handle(), &sd)
}
pub(crate) fn create_private_dir_strict(dir: &Path) -> io::Result<()> {
    create_dir_sd(dir, &owner_only_sd(true)?).map(|_| ())
}
pub(crate) fn create_private_file_new(path: &Path) -> io::Result<File> {
    let w = encode_wide_nul_os(path.as_os_str())?;
    let sd = owner_only_sd(false)?;
    let sa = sd.security_attributes();
    let acc = wf::GENERIC_READ | wf::GENERIC_WRITE;
    let fl = wfs::FILE_ATTRIBUTE_NORMAL | nf(false);
    // SAFETY: `w` is NUL-terminated UTF-16 and `sa` remains valid; returns owned handle or invalid.
    unsafe {
        let r = wfs::CreateFileW(
            w.as_ptr(),
            acc,
            SHARE_ALL,
            &raw const sa,
            wfs::CREATE_NEW,
            fl,
            null_mut(),
        );
        if r == wf::INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            Ok(File::from_raw_handle(r.cast()))
        }
    }
}
fn query_sec(file: &File, dacl: bool) -> io::Result<(ws::PSID, *mut ws::ACL, LocalMem)> {
    let (mut o, mut d, mut sd, n) = (null_mut(), null_mut(), null_mut(), null_mut());
    let fl = ws::OWNER_SECURITY_INFORMATION
        | if dacl {
            ws::DACL_SECURITY_INFORMATION
        } else {
            0
        };
    let dp = if dacl { &raw mut d } else { null_mut() };
    let h = file.as_raw_handle().cast();
    // SAFETY: `h` is a valid handle; `sd` is freed by `LocalMem`.
    let st = unsafe {
        wsa::GetSecurityInfo(
            h,
            wsa::SE_FILE_OBJECT,
            fl,
            &raw mut o,
            n,
            dp,
            null_mut(),
            &raw mut sd,
        )
    };
    (st == wf::ERROR_SUCCESS)
        .then_some((o, d, LocalMem(sd)))
        .ok_or_else(|| os_err(st))
}
fn verify_owner_sid(owner: ws::PSID, user: ws::PSID, tok_owner: ws::PSID) -> io::Result<()> {
    if owner.is_null() {
        return Err(denied("missing owner SID"));
    }
    // SAFETY: All three SID pointers are valid for the duration of the call.
    let ok = unsafe {
        ws::EqualSid(owner, user) != 0
            || (ws::EqualSid(tok_owner, user) == 0 && ws::EqualSid(owner, tok_owner) != 0)
    };
    ok.then_some(())
        .ok_or_else(|| denied("owned by another user"))
}
pub(crate) fn verify_private_handle(file: &File, expect_dir: bool, strict: bool) -> io::Result<()> {
    let id = file_identity(file)?;
    if id.is_reparse_point() || id.is_dir() != expect_dir {
        return Err(denied("unexpected reparse point or file type"));
    }
    let (u, to) = (current_user_sid()?, current_owner_sid()?);
    let (o, d, _g) = query_sec(file, true)?;
    verify_private_sd(o, d, u.psid(), to.psid(), strict)
}
fn verify_private_sd(
    o: ws::PSID,
    dacl: *mut ws::ACL,
    u: ws::PSID,
    to: ws::PSID,
    strict: bool,
) -> io::Result<()> {
    verify_owner_sid(o, u, to)?;
    if dacl.is_null() {
        return Err(denied("null DACL"));
    }
    let mut info = MaybeUninit::<ws::ACL_SIZE_INFORMATION>::zeroed();
    let len = u32::try_from(size_of::<ws::ACL_SIZE_INFORMATION>()).unwrap_or(0);
    // SAFETY: `dacl` points inside a valid security descriptor, and `info` is writable.
    let count = unsafe {
        if ws::GetAclInformation(dacl, info.as_mut_ptr().cast(), len, ws::AclSizeInformation) == 0 {
            return Err(io::Error::last_os_error());
        }
        info.assume_init().AceCount
    };
    let mut has_owner = false;
    for i in 0..count {
        let mut ace: *mut c_void = null_mut();
        // SAFETY: `i < count`, `dacl` is valid, and every ACE begins with `ACE_HEADER`.
        let h = unsafe {
            if ws::GetAce(dacl, i, &raw mut ace) == 0 || ace.is_null() {
                return Err(denied("unreadable ACE"));
            }
            *ace.cast::<ws::ACE_HEADER>()
        };
        match h.AceType {
            1 | 6 => {}
            0 => {
                let off = offset_of!(ws::ACCESS_ALLOWED_ACE, SidStart);
                let sz = usize::from(h.AceSize);
                if sz < size_of::<ws::ACCESS_ALLOWED_ACE>() || sz < off.saturating_add(8) {
                    return Err(denied("truncated ACE"));
                }
                // SAFETY: `ace` holds `ACCESS_ALLOWED_ACE` with an 8-byte SID header; `GetLengthSid` requires valid SID.
                let (sid, ok) = unsafe {
                    let s: ws::PSID = (&raw const (*ace.cast::<ws::ACCESS_ALLOWED_ACE>()).SidStart)
                        .cast_mut()
                        .cast();
                    let ok = ws::IsValidSid(s) != 0
                        && usize::try_from(ws::GetLengthSid(s))
                            .ok()
                            .and_then(|l| off.checked_add(l))
                            .is_some_and(|e| e <= sz);
                    (s, ok)
                };
                if !ok {
                    return Err(denied("invalid SID"));
                }
                // SAFETY: `sid` is validated within ACE bounds and `u` is valid.
                if unsafe { ws::EqualSid(sid, u) != 0 } {
                    has_owner |= (h.AceFlags & 0x08) == 0;
                } else if strict
                    // SAFETY: `sid` is a valid SID.
                    || unsafe { ws::IsWellKnownSid(sid, ws::WinLocalSystemSid) == 0 && ws::IsWellKnownSid(sid, ws::WinBuiltinAdministratorsSid) == 0 }
                {
                    return Err(denied("DACL grants another principal"));
                }
            }
            _ => return Err(denied("unsupported ACE")),
        }
    }
    has_owner
        .then_some(())
        .ok_or_else(|| denied("missing owner ACE"))
}
pub(crate) fn move_no_replace(src: &Path, dst: &Path) -> io::Result<()> {
    let sw = encode_wide_nul_os(src.as_os_str())?;
    let dw = encode_wide_nul_os(dst.as_os_str())?;
    for i in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 strings.
        if unsafe { wfs::MoveFileExW(sw.as_ptr(), dw.as_ptr(), 0) } != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        let raw = err.raw_os_error().map(i32::cast_unsigned);
        if i >= 9
            || !matches!(
                raw,
                Some(wf::ERROR_SHARING_VIOLATION | wf::ERROR_ACCESS_DENIED)
            )
        {
            return Err(err);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Err(io::Error::other("move retries exhausted"))
}
pub(crate) fn handle_path(file: &File) -> io::Result<PathBuf> {
    let (h, mut cap) = (file.as_raw_handle().cast(), 260usize);
    for _ in 0..3 {
        let mut buf = vec![0u16; cap];
        let c = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: `buf` is writable for `c` UTF-16 code units.
        let n = usize::try_from(unsafe {
            wfs::GetFinalPathNameByHandleW(h, buf.as_mut_ptr(), c, wfs::FILE_NAME_NORMALIZED)
        })
        .unwrap_or(usize::MAX);
        if n == 0 {
            return Err(io::Error::last_os_error());
        }
        if n < buf.len() {
            return Ok(PathBuf::from(OsString::from_wide(&buf[..n])));
        }
        cap = n.saturating_add(16);
    }
    Err(io::Error::other("handle path grew"))
}
fn set_disp<T>(h: *mut c_void, class: i32, val: &T) -> bool {
    let len = u32::try_from(size_of::<T>()).unwrap_or(0);
    // SAFETY: `h` has `DELETE` and `val` is valid aligned storage for `len` bytes.
    unsafe { wfs::SetFileInformationByHandle(h, class, ptr::from_ref(val).cast(), len) != 0 }
}
pub(crate) fn unlink_no_follow(path: &Path, dir: bool, exp: Option<(u64, u64)>) -> io::Result<()> {
    let f = open_h(path, wfs::DELETE | wfs::FILE_READ_ATTRIBUTES, dir)?;
    let id = file_identity(&f)?;
    if id.is_reparse_point() || id.is_dir() != dir {
        return Err(denied("entry type changed"));
    }
    if exp.is_some_and(|e| id.stable_id().ok() != Some(e)) {
        return Err(io::Error::new(io::ErrorKind::ResourceBusy, "id changed"));
    }
    let h = f.as_raw_handle().cast();
    let fl = wfs::FILE_DISPOSITION_FLAG_DELETE | wfs::FILE_DISPOSITION_FLAG_POSIX_SEMANTICS;
    if set_disp(
        h,
        wfs::FileDispositionInfoEx,
        &wfs::FILE_DISPOSITION_INFO_EX { Flags: fl },
    ) {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if err.kind() == io::ErrorKind::DirectoryNotEmpty {
        return Err(err);
    }
    let leg = wfs::FILE_DISPOSITION_INFO { DeleteFile: true };
    if set_disp(h, wfs::FileDispositionInfo, &leg) {
        return Ok(());
    }
    Err(io::Error::last_os_error())
}
#[cfg(test)]
pub(crate) fn grant_everyone_read_for_test(path: &Path, dir: bool) -> io::Result<()> {
    let sid = current_user_sid()?.to_sid_string()?;
    let a = if dir { "OICI" } else { "" };
    let sd = OwnerOnlySd::from_sddl(&format!("O:{sid}D:P(A;{a};FA;;;{sid})(A;{a};FR;;;WD)"))?;
    let f = open_h(path, wfs::WRITE_DAC | wfs::READ_CONTROL, dir)?;
    apply_dacl(f.as_handle(), &sd)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use fleet_core::win_fs::{open_dir_metadata_no_follow as od, open_file_no_follow as of};

    use super::*;

    fn sd_owner(sd: &OwnerOnlySd) -> ws::PSID {
        let (mut o, mut d) = (null_mut::<c_void>(), 0i32);
        // SAFETY: `sd.raw()` is a valid self-relative security descriptor.
        let ok = unsafe { ws::GetSecurityDescriptorOwner(sd.raw(), &raw mut o, &raw mut d) };
        assert_ne!(ok, 0);
        o
    }

    #[test]
    fn private_object_ownership_and_acl_contract() {
        let user = current_user_sid().unwrap();
        let us = user.to_sid_string().unwrap();
        for dir in [true, false] {
            let sd = owner_only_sd(dir).unwrap();
            // SAFETY: Both SID pointers remain valid across `EqualSid`.
            assert_ne!(unsafe { ws::EqualSid(sd_owner(&sd), user.psid()) }, 0);
        }
        let root = tempfile::tempdir().unwrap();
        let (dir, tok) = (root.path().join("priv"), root.path().join("token"));
        let fp = dir.join("s.bin");
        create_private_dir(&dir).unwrap();
        create_private_dir(&dir).unwrap();
        verify_private_handle(&od(&dir).unwrap(), true, true).unwrap();
        grant_everyone_read_for_test(&dir, true).unwrap();
        assert!(verify_private_handle(&od(&dir).unwrap(), true, true).is_err());
        create_private_dir(&dir).unwrap();
        verify_private_handle(&od(&dir).unwrap(), true, true).unwrap();
        crate::server::write_private_file(&tok, b"first").unwrap();
        crate::server::write_private_file(&tok, b"second").unwrap();
        verify_private_handle(&of(&tok).unwrap(), false, true).unwrap();
        let mut f = create_private_file_new(&fp).unwrap();
        f.write_all(b"top-secret").unwrap();
        let id_f = file_identity(&f).unwrap().stable_id().unwrap();
        verify_private_handle(&f, false, true).unwrap();
        drop(f);
        grant_everyone_read_for_test(&fp, false).unwrap();
        let re = of(&fp).unwrap();
        assert!(verify_private_handle(&re, false, true).is_err());
        assert!(verify_private_handle(&re, false, false).is_err());
        drop(re);
        let adm = OwnerOnlySd::from_sddl(&format!("O:BAD:P(A;;FA;;;{us})")).unwrap();
        let (ba, u, ok_a) = (sd_owner(&adm), user.psid(), format!("(A;;FA;;;{us})"));
        let wd_a = format!("{ok_a}(A;;FR;;;WD)");
        for (os, acl, elev, exp) in [
            (us.as_str(), ok_a.as_str(), false, true),
            (us.as_str(), ok_a.as_str(), true, true),
            ("BA", ok_a.as_str(), false, false),
            ("BA", ok_a.as_str(), true, true),
            ("BA", wd_a.as_str(), true, false),
            ("BA", "(A;;FA;;;S-1-5-21-0-0-0-1002)", true, false),
        ] {
            let sd = OwnerOnlySd::from_sddl(&format!("O:{os}D:P{acl}")).unwrap();
            let (o, d) = (sd_owner(&sd), dacl_ptr(&sd).unwrap());
            let to = if elev { ba } else { u };
            assert_eq!(verify_private_sd(o, d, u, to, true).is_ok(), exp);
            assert_eq!(verify_private_sd(o, d, u, to, false).is_ok(), exp);
        }
        let fb = create_private_file_new(&root.path().join("b.bin")).unwrap();
        let id_b = file_identity(&fb).unwrap().stable_id().unwrap();
        drop(fb);
        assert!(unlink_no_follow(&fp, false, Some(id_b)).is_err() && fp.exists());
        unlink_no_follow(&fp, false, Some(id_f)).unwrap();
        assert!(!fp.exists());
    }
}
